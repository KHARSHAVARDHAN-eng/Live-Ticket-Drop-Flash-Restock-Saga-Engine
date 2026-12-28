package com.kharshavardhan.ticketdrop.restock;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.kharshavardhan.ticketdrop.api.ApiErrorCode;
import com.kharshavardhan.ticketdrop.api.ApiException;
import com.kharshavardhan.ticketdrop.config.HoldProperties;
import com.kharshavardhan.ticketdrop.hold.HoldRedisGuard;
import com.kharshavardhan.ticketdrop.hold.HoldRepository;
import com.kharshavardhan.ticketdrop.hold.HoldRepository.DropRow;
import com.kharshavardhan.ticketdrop.hold.HoldRepository.TierRow;
import com.kharshavardhan.ticketdrop.hold.SeatSummary;
import com.kharshavardhan.ticketdrop.idempotency.CanonicalRequestHasher;
import com.kharshavardhan.ticketdrop.idempotency.IdempotencyRecord;
import com.kharshavardhan.ticketdrop.idempotency.IdempotencyRepository;
import com.kharshavardhan.ticketdrop.observability.TicketDropMetrics;
import com.kharshavardhan.ticketdrop.outbox.OutboxRepository;
import com.kharshavardhan.ticketdrop.saga.SagaOperationResult;
import java.time.Instant;
import java.util.Comparator;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionTemplate;

@Service
public class FlashRestockService {

    public static final String OP_FLASH_RESTOCK = "FLASH_RESTOCK";

    private static final int MAX_IDEMPOTENCY_KEY_LEN = 128;

    private final HoldRepository holdRepository;
    private final RestockRepository restockRepository;
    private final IdempotencyRepository idempotencyRepository;
    private final OutboxRepository outboxRepository;
    private final CanonicalRequestHasher requestHasher;
    private final HoldRedisGuard redisGuard;
    private final HoldProperties holdProperties;
    private final TransactionTemplate transactionTemplate;
    private final ObjectMapper objectMapper;
    private final TicketDropMetrics metrics;

    public FlashRestockService(
            HoldRepository holdRepository,
            RestockRepository restockRepository,
            IdempotencyRepository idempotencyRepository,
            OutboxRepository outboxRepository,
            CanonicalRequestHasher requestHasher,
            HoldRedisGuard redisGuard,
            HoldProperties holdProperties,
            TransactionTemplate transactionTemplate,
            ObjectMapper objectMapper,
            TicketDropMetrics metrics
    ) {
        this.holdRepository = holdRepository;
        this.restockRepository = restockRepository;
        this.idempotencyRepository = idempotencyRepository;
        this.outboxRepository = outboxRepository;
        this.requestHasher = requestHasher;
        this.redisGuard = redisGuard;
        this.holdProperties = holdProperties;
        this.transactionTemplate = transactionTemplate;
        this.objectMapper = objectMapper;
        this.metrics = metrics;
    }

    public SagaOperationResult<FlashRestockResponse> ingestFlashRestock(
            UUID tenantId,
            UUID dropId,
            String rawIdempotencyKey,
            FlashRestockRequest request
    ) {
        String idempotencyKey = validateRequiredIdempotencyKey(rawIdempotencyKey);
        String reason = request.normalizedReason();
        boolean activateDrop = request.shouldActivateDropIfScheduled();
        List<RestockSeatSpec> sortedSeats = normalizeAndValidateSeats(request.seats(), request.quantity());

        String requestHash = hashRequest(
                tenantId,
                dropId,
                request.tierId(),
                request.quantity(),
                sortedSeats,
                reason,
                activateDrop
        );

        Optional<SagaOperationResult<FlashRestockResponse>> preCheckReplay = checkIdempotencyReadOnly(
                tenantId,
                idempotencyKey,
                requestHash
        );
        if (preCheckReplay.isPresent()) {
            SagaOperationResult<FlashRestockResponse> replay = preCheckReplay.get();
            String mode = replay.body().addedSeats().isEmpty() ? "GENERAL_ADMISSION" : "ASSIGNED";
            metrics.recordRestockApplied(mode, 0, true);
            return replay;
        }

        RestockTxOutcome txOutcome = transactionTemplate.execute(status -> executeRestockInTransaction(
                tenantId,
                dropId,
                idempotencyKey,
                requestHash,
                request.tierId(),
                request.quantity(),
                sortedSeats,
                reason,
                activateDrop
        ));
        if (txOutcome == null) {
            throw new IllegalStateException("Flash restock transaction returned null outcome");
        }

        String mode = txOutcome.result().body().addedSeats().isEmpty() ? "GENERAL_ADMISSION" : "ASSIGNED";
        if (!txOutcome.result().replayed() && txOutcome.syncVersion() != null) {
            redisGuard.syncTierState(
                    request.tierId(),
                    txOutcome.syncVersion(),
                    txOutcome.syncAvailable()
            );
        }
        metrics.recordRestockApplied(
                mode,
                txOutcome.result().body().addedQuantity(),
                txOutcome.result().replayed()
        );
        return txOutcome.result();
    }

    private RestockTxOutcome executeRestockInTransaction(
            UUID tenantId,
            UUID dropId,
            String idempotencyKey,
            String requestHash,
            UUID tierId,
            int quantity,
            List<RestockSeatSpec> sortedSeats,
            String reason,
            boolean activateDrop
    ) {
        if (!holdRepository.isActiveTenant(tenantId)) {
            throw ApiException.notFound(ApiErrorCode.TENANT_NOT_FOUND, "Active tenant not found");
        }

        boolean claimed = idempotencyRepository.tryClaim(
                tenantId,
                OP_FLASH_RESTOCK,
                idempotencyKey,
                requestHash,
                holdProperties.idempotencyTtlHours()
        );
        if (!claimed) {
            SagaOperationResult<FlashRestockResponse> replay = resolveLockedIdempotency(
                    tenantId,
                    idempotencyKey,
                    requestHash
            );
            return new RestockTxOutcome(replay, null, 0);
        }

        // Ordered lock discipline: drops -> ticket_tiers -> seat_inventory
        DropRow drop = restockRepository.lockDropForUpdate(tenantId, dropId)
                .orElseThrow(() -> ApiException.notFound(ApiErrorCode.DROP_NOT_FOUND, "Drop not found"));

        if ("CLOSED".equals(drop.status()) || "CANCELLED".equals(drop.status())) {
            throw ApiException.conflict(
                    ApiErrorCode.DROP_CLOSED,
                    "Cannot restock drop in terminal state " + drop.status()
            );
        }

        Instant dbNow = holdRepository.dbNow();
        if (!dbNow.isBefore(drop.closesAt())) {
            throw ApiException.conflict(ApiErrorCode.DROP_CLOSED, "Drop window has already closed");
        }

        if (activateDrop && "SCHEDULED".equals(drop.status())) {
            drop = restockRepository.activateScheduledDrop(tenantId, dropId);
        }

        TierRow lockedTier = holdRepository.lockTierForUpdate(tenantId, dropId, tierId)
                .orElseThrow(() -> ApiException.notFound(ApiErrorCode.TIER_NOT_FOUND, "Ticket tier not found"));

        List<SeatSummary> addedSeats = List.of();
        if ("GENERAL_ADMISSION".equals(lockedTier.seatingMode())) {
            if (!sortedSeats.isEmpty()) {
                throw ApiException.badRequest(
                        ApiErrorCode.INVALID_REQUEST,
                        "seats must not be provided when restocking a GENERAL_ADMISSION tier"
                );
            }
        } else {
            if (sortedSeats.isEmpty()) {
                throw ApiException.badRequest(
                        ApiErrorCode.INVALID_REQUEST,
                        "seats list matching quantity is required when restocking an ASSIGNED tier"
                );
            }
            for (RestockSeatSpec spec : sortedSeats) {
                if (restockRepository.seatCoordinateExists(tierId, spec)) {
                    throw ApiException.conflict(
                            ApiErrorCode.SEAT_ALREADY_EXISTS,
                            "Seat already exists in tier: "
                                    + spec.section() + "-" + spec.rowLabel() + "-" + spec.seatNumber()
                    );
                }
            }
            try {
                addedSeats = restockRepository.insertAvailableSeats(tenantId, tierId, sortedSeats);
            } catch (DataIntegrityViolationException ex) {
                throw ApiException.conflict(
                        ApiErrorCode.SEAT_ALREADY_EXISTS,
                        "One or more restock seat coordinates already exist in tier"
                );
            }
        }

        TierRow updatedTier = restockRepository.incrementTierCapacityAndAvailable(tenantId, tierId, quantity);
        UUID restockSagaId = UUID.randomUUID();
        List<String> addedSeatIds = addedSeats.stream().map(s -> s.seatId().toString()).toList();

        Map<String, Object> sagaPayload = new LinkedHashMap<>();
        sagaPayload.put("restockSagaId", restockSagaId.toString());
        sagaPayload.put("dropId", dropId.toString());
        sagaPayload.put("tierId", tierId.toString());
        sagaPayload.put("dropStatus", drop.status());
        sagaPayload.put("addedQuantity", quantity);
        sagaPayload.put("totalCapacity", updatedTier.totalCapacity());
        sagaPayload.put("availableQuantity", updatedTier.availableQuantity());
        sagaPayload.put("tierVersion", updatedTier.version());
        sagaPayload.put("reason", reason);
        sagaPayload.put("addedSeatIds", addedSeatIds);

        Instant createdAt = restockRepository.recordCompletedRestockSaga(
                restockSagaId,
                tenantId,
                idempotencyKey,
                sagaPayload
        );

        Map<String, Object> headers = new LinkedHashMap<>();
        headers.put("source", "flash-restock-service");
        headers.put("schemaVersion", 1);

        outboxRepository.insertEvent(
                tenantId,
                "DROP",
                dropId,
                "FlashRestockApplied",
                sagaPayload,
                headers
        );

        FlashRestockResponse response = new FlashRestockResponse(
                restockSagaId,
                tenantId,
                dropId,
                tierId,
                drop.status(),
                quantity,
                updatedTier.totalCapacity(),
                updatedTier.availableQuantity(),
                updatedTier.heldQuantity(),
                updatedTier.soldQuantity(),
                updatedTier.version(),
                reason,
                addedSeats,
                createdAt
        );

        idempotencyRepository.markCompleted(
                tenantId,
                OP_FLASH_RESTOCK,
                idempotencyKey,
                HttpStatus.CREATED.value(),
                serializeJson(response),
                restockSagaId
        );

        return new RestockTxOutcome(
                new SagaOperationResult<>(HttpStatus.CREATED.value(), response, false),
                updatedTier.version(),
                updatedTier.availableQuantity()
        );
    }

    private Optional<SagaOperationResult<FlashRestockResponse>> checkIdempotencyReadOnly(
            UUID tenantId,
            String idempotencyKey,
            String requestHash
    ) {
        Optional<IdempotencyRecord> existingOpt = idempotencyRepository.findExisting(
                tenantId,
                OP_FLASH_RESTOCK,
                idempotencyKey
        );
        if (existingOpt.isEmpty()) {
            return Optional.empty();
        }
        IdempotencyRecord existing = existingOpt.get();
        if (!existing.requestHash().equals(requestHash)) {
            throw ApiException.conflict(
                    ApiErrorCode.IDEMPOTENCY_KEY_CONFLICT,
                    "Idempotency-Key was already used with a different restock payload"
            );
        }
        if ("COMPLETED".equals(existing.status()) && existing.responseStatus() != null) {
            FlashRestockResponse body = deserializeJson(existing.responseBodyJson());
            return Optional.of(new SagaOperationResult<>(existing.responseStatus(), body, true));
        }
        return Optional.empty();
    }

    private SagaOperationResult<FlashRestockResponse> resolveLockedIdempotency(
            UUID tenantId,
            String idempotencyKey,
            String requestHash
    ) {
        IdempotencyRecord existing = idempotencyRepository.lockExisting(tenantId, OP_FLASH_RESTOCK, idempotencyKey)
                .orElseThrow(() -> ApiException.conflict(
                        ApiErrorCode.IDEMPOTENCY_IN_PROGRESS,
                        "Concurrent restock request with same Idempotency-Key is still in progress"
                ));
        if (!existing.requestHash().equals(requestHash)) {
            throw ApiException.conflict(
                    ApiErrorCode.IDEMPOTENCY_KEY_CONFLICT,
                    "Idempotency-Key was already used with a different restock payload"
            );
        }
        if ("COMPLETED".equals(existing.status()) && existing.responseStatus() != null) {
            FlashRestockResponse body = deserializeJson(existing.responseBodyJson());
            return new SagaOperationResult<>(existing.responseStatus(), body, true);
        }
        throw ApiException.conflict(
                ApiErrorCode.IDEMPOTENCY_IN_PROGRESS,
                "A restock request with this Idempotency-Key is currently in progress"
        );
    }

    private List<RestockSeatSpec> normalizeAndValidateSeats(List<RestockSeatSpec> seats, int quantity) {
        if (seats == null || seats.isEmpty()) {
            return List.of();
        }
        if (seats.size() != quantity) {
            throw ApiException.badRequest(
                    ApiErrorCode.INVALID_REQUEST,
                    "seats count (" + seats.size() + ") must match quantity (" + quantity + ")"
            );
        }
        List<RestockSeatSpec> normalized = seats.stream()
                .map(RestockSeatSpec::normalized)
                .sorted(Comparator.comparing(RestockSeatSpec::section)
                        .thenComparing(RestockSeatSpec::rowLabel)
                        .thenComparing(RestockSeatSpec::seatNumber))
                .toList();
        Set<RestockSeatSpec> unique = new HashSet<>(normalized);
        if (unique.size() != normalized.size()) {
            throw ApiException.badRequest(
                    ApiErrorCode.INVALID_REQUEST,
                    "seats list must not contain duplicate coordinates"
            );
        }
        return normalized;
    }

    private String validateRequiredIdempotencyKey(String rawKey) {
        if (rawKey == null || rawKey.isBlank()) {
            throw ApiException.badRequest(
                    ApiErrorCode.MISSING_HEADER,
                    "Required header 'Idempotency-Key' must not be blank"
            );
        }
        String trimmed = rawKey.trim();
        if (trimmed.length() > MAX_IDEMPOTENCY_KEY_LEN) {
            throw ApiException.badRequest(
                    ApiErrorCode.INVALID_REQUEST,
                    "Idempotency-Key exceeds maximum length of " + MAX_IDEMPOTENCY_KEY_LEN
            );
        }
        return trimmed;
    }

    private String hashRequest(
            UUID tenantId,
            UUID dropId,
            UUID tierId,
            int quantity,
            List<RestockSeatSpec> sortedSeats,
            String reason,
            boolean activateDrop
    ) {
        Map<String, Object> canonical = new LinkedHashMap<>();
        canonical.put("activateDropIfScheduled", activateDrop);
        canonical.put("dropId", dropId.toString());
        canonical.put("quantity", quantity);
        canonical.put("reason", reason);
        canonical.put("seats", sortedSeats);
        canonical.put("tenantId", tenantId.toString());
        canonical.put("tierId", tierId.toString());
        return requestHasher.sha256Hex(canonical);
    }

    private String serializeJson(FlashRestockResponse response) {
        try {
            return objectMapper.writeValueAsString(response);
        } catch (JsonProcessingException ex) {
            throw new IllegalStateException("Failed to serialize FlashRestockResponse", ex);
        }
    }

    private FlashRestockResponse deserializeJson(String json) {
        try {
            return objectMapper.readValue(json, FlashRestockResponse.class);
        } catch (JsonProcessingException ex) {
            throw new IllegalStateException("Failed to deserialize FlashRestockResponse", ex);
        }
    }

    private record RestockTxOutcome(
            SagaOperationResult<FlashRestockResponse> result,
            Long syncVersion,
            int syncAvailable
    ) {
    }
}
