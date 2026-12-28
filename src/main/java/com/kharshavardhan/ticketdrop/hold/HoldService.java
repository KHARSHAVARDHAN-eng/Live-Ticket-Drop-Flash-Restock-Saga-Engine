package com.kharshavardhan.ticketdrop.hold;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.kharshavardhan.ticketdrop.api.ApiErrorCode;
import com.kharshavardhan.ticketdrop.api.ApiException;
import com.kharshavardhan.ticketdrop.config.HoldProperties;
import com.kharshavardhan.ticketdrop.hold.HoldRedisGuard.FastPathDecision;
import com.kharshavardhan.ticketdrop.hold.HoldRepository.DropRow;
import com.kharshavardhan.ticketdrop.hold.HoldRepository.ReservationRow;
import com.kharshavardhan.ticketdrop.hold.HoldRepository.SeatRow;
import com.kharshavardhan.ticketdrop.hold.HoldRepository.TierRow;
import com.kharshavardhan.ticketdrop.hold.HoldRepository.TierStockUpdate;
import com.kharshavardhan.ticketdrop.idempotency.CanonicalRequestHasher;
import com.kharshavardhan.ticketdrop.idempotency.IdempotencyRecord;
import com.kharshavardhan.ticketdrop.idempotency.IdempotencyRepository;
import com.kharshavardhan.ticketdrop.observability.TicketDropMetrics;
import com.kharshavardhan.ticketdrop.outbox.OutboxRepository;
import java.time.Instant;
import java.util.Comparator;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionTemplate;

@Service
public class HoldService {

    public static final String OP_CREATE_HOLD = "CREATE_HOLD";
    public static final String OP_RELEASE_HOLD = "RELEASE_HOLD";

    private static final int MAX_IDEMPOTENCY_KEY_LEN = 128;

    private final HoldRepository holdRepository;
    private final IdempotencyRepository idempotencyRepository;
    private final OutboxRepository outboxRepository;
    private final CanonicalRequestHasher requestHasher;
    private final HoldRedisGuard redisGuard;
    private final HoldProperties holdProperties;
    private final TransactionTemplate transactionTemplate;
    private final ObjectMapper objectMapper;
    private final TicketDropMetrics metrics;

    public HoldService(
            HoldRepository holdRepository,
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
        this.idempotencyRepository = idempotencyRepository;
        this.outboxRepository = outboxRepository;
        this.requestHasher = requestHasher;
        this.redisGuard = redisGuard;
        this.holdProperties = holdProperties;
        this.transactionTemplate = transactionTemplate;
        this.objectMapper = objectMapper;
        this.metrics = metrics;
    }

    public HoldOperationResult acquireHold(UUID tenantId, String rawIdempotencyKey, CreateHoldRequest request) {
        String idempotencyKey = validateRequiredIdempotencyKey(rawIdempotencyKey);
        String normalizedCustomerId = request.customerId().trim();
        List<UUID> sortedSeatIds = normalizeAndValidateSeatIds(request.seatIds(), request.quantity());

        String requestHash = hashCreateHoldRequest(
                tenantId,
                request.dropId(),
                request.tierId(),
                normalizedCustomerId,
                request.quantity(),
                sortedSeatIds,
                request.holdTtlSeconds()
        );

        // 1. Pre-transaction read-only idempotency check (ensures replay/mismatch takes precedence over fast-path)
        Optional<HoldOperationResult> preCheckReplay = checkExistingIdempotencyReadOnly(
                tenantId,
                OP_CREATE_HOLD,
                idempotencyKey,
                requestHash
        );
        if (preCheckReplay.isPresent()) {
            HoldOperationResult replay = preCheckReplay.get();
            String mode = replay.body().seats().isEmpty() ? "GENERAL_ADMISSION" : "ASSIGNED";
            metrics.recordHoldAcquired(mode, true);
            return replay;
        }

        // 2. Redis fast-path guard (backed by PostgreSQL as authoritative source of truth)
        FastPathDecision fastPath = redisGuard.tryFastPathGuard(
                request.tierId(),
                request.quantity(),
                sortedSeatIds
        );
        if (fastPath == FastPathDecision.SOLD_OUT) {
            metrics.recordHoldRejected("REDIS_FAST_PATH_SOLD_OUT");
            throw ApiException.conflict(
                    ApiErrorCode.INSUFFICIENT_INVENTORY,
                    "Insufficient available inventory for requested tier"
            );
        }
        if (fastPath == FastPathDecision.SEAT_HELD) {
            metrics.recordHoldRejected("REDIS_FAST_PATH_SEAT_HELD");
            throw ApiException.conflict(
                    ApiErrorCode.INSUFFICIENT_INVENTORY,
                    "One or more requested seats are currently held"
            );
        }
        boolean fastPathDecremented = fastPath == FastPathDecision.ALLOWED;

        // 3. Authoritative ACID PostgreSQL transaction
        AcquireTxOutcome txOutcome;
        try {
            txOutcome = transactionTemplate.execute(status -> executeAcquireInTransaction(
                    tenantId,
                    idempotencyKey,
                    requestHash,
                    request.dropId(),
                    request.tierId(),
                    normalizedCustomerId,
                    request.quantity(),
                    sortedSeatIds,
                    request.holdTtlSeconds()
            ));
        } catch (InsufficientInventoryWithTierSnapshot ex) {
            redisGuard.syncTierState(request.tierId(), ex.tierVersion(), ex.availableQuantity());
            metrics.recordHoldRejected(ex.apiException().getCode().name());
            throw ex.apiException();
        } catch (ApiException ex) {
            if (fastPathDecremented) {
                redisGuard.invalidateTierState(request.tierId());
            }
            metrics.recordHoldRejected(ex.getCode().name());
            throw ex;
        } catch (RuntimeException ex) {
            if (fastPathDecremented) {
                redisGuard.invalidateTierState(request.tierId());
            }
            throw ex;
        }

        if (txOutcome == null) {
            throw new IllegalStateException("Hold acquisition transaction returned null outcome");
        }

        // 4. Post-commit Redis synchronization
        String mode = txOutcome.result().body().seats().isEmpty() ? "GENERAL_ADMISSION" : "ASSIGNED";
        if (txOutcome.result().replayed()) {
            if (fastPathDecremented) {
                redisGuard.invalidateTierState(request.tierId());
            }
            metrics.recordHoldAcquired(mode, true);
            return txOutcome.result();
        }

        if (txOutcome.tierStock() != null) {
            redisGuard.syncTierState(
                    request.tierId(),
                    txOutcome.tierStock().version(),
                    txOutcome.tierStock().availableQuantity()
            );
        }
        redisGuard.cacheActiveHold(txOutcome.result().body());
        metrics.recordHoldAcquired(mode, false);
        return txOutcome.result();
    }

    public HoldResponse getHold(UUID tenantId, UUID holdToken) {
        Optional<HoldResponse> cached = redisGuard.getCachedActiveHold(tenantId, holdToken);
        if (cached.isPresent()) {
            return cached.get();
        }

        ReservationRow row = holdRepository.findReservationByHoldToken(tenantId, holdToken)
                .orElseThrow(() -> ApiException.notFound(
                        ApiErrorCode.HOLD_NOT_FOUND,
                        "Hold not found for token " + holdToken
                ));

        boolean hasAttachedSeats = row.status() == HoldStatus.HELD
                || row.status() == HoldStatus.PAYMENT_PENDING
                || row.status() == HoldStatus.CONFIRMED;
        List<SeatSummary> seats = hasAttachedSeats
                ? holdRepository.findSeatsByReservation(tenantId, row.id()).stream()
                        .map(SeatRow::toSummary)
                        .toList()
                : List.of();

        HoldResponse response = toHoldResponse(row, seats);
        if (response.status() == HoldStatus.HELD) {
            redisGuard.cacheActiveHold(response);
        }
        return response;
    }

    public HoldOperationResult releaseHold(
            UUID tenantId,
            UUID holdToken,
            String rawIdempotencyKey,
            ReleaseHoldRequest request
    ) {
        String idempotencyKey = validateOptionalIdempotencyKey(rawIdempotencyKey);
        String reason = request == null ? "MANUAL_RELEASE" : request.normalizedReason();

        String requestHash = null;
        if (idempotencyKey != null) {
            requestHash = hashReleaseHoldRequest(tenantId, holdToken, reason);
            Optional<HoldOperationResult> preCheckReplay = checkExistingIdempotencyReadOnly(
                    tenantId,
                    OP_RELEASE_HOLD,
                    idempotencyKey,
                    requestHash
            );
            if (preCheckReplay.isPresent()) {
                return preCheckReplay.get();
            }
        }

        String finalRequestHash = requestHash;
        ReleaseTxOutcome txOutcome = transactionTemplate.execute(status -> executeReleaseInTransaction(
                tenantId,
                holdToken,
                idempotencyKey,
                finalRequestHash,
                reason
        ));

        if (txOutcome == null) {
            throw new IllegalStateException("Hold release transaction returned null outcome");
        }

        if (!txOutcome.result().replayed() && txOutcome.tierId() != null && txOutcome.tierStock() != null) {
            redisGuard.syncTierState(
                    txOutcome.tierId(),
                    txOutcome.tierStock().version(),
                    txOutcome.tierStock().availableQuantity()
            );
            redisGuard.evictHoldAndSeats(tenantId, holdToken, txOutcome.releasedSeatIds());
            metrics.recordHoldReleased("manual");
        }
        return txOutcome.result();
    }

    private AcquireTxOutcome executeAcquireInTransaction(
            UUID tenantId,
            String idempotencyKey,
            String requestHash,
            UUID dropId,
            UUID tierId,
            String customerId,
            int quantity,
            List<UUID> sortedSeatIds,
            Integer requestedTtlSeconds
    ) {
        if (!holdRepository.isActiveTenant(tenantId)) {
            throw ApiException.notFound(ApiErrorCode.TENANT_NOT_FOUND, "Active tenant not found");
        }

        boolean claimed = idempotencyRepository.tryClaim(
                tenantId,
                OP_CREATE_HOLD,
                idempotencyKey,
                requestHash,
                holdProperties.idempotencyTtlHours()
        );
        if (!claimed) {
            HoldOperationResult replay = resolveExistingIdempotencyLocked(
                    tenantId,
                    OP_CREATE_HOLD,
                    idempotencyKey,
                    requestHash
            );
            return new AcquireTxOutcome(replay, null);
        }

        DropRow drop = holdRepository.findDrop(tenantId, dropId)
                .orElseThrow(() -> ApiException.notFound(ApiErrorCode.DROP_NOT_FOUND, "Drop not found"));

        Instant now = holdRepository.dbNow();
        if (!"LIVE".equals(drop.status())
                || now.isBefore(drop.opensAt())
                || !now.isBefore(drop.closesAt())) {
            throw ApiException.conflict(ApiErrorCode.DROP_NOT_LIVE, "Drop is not currently live");
        }

        int effectiveTtlSeconds = requestedTtlSeconds == null ? drop.holdTtlSeconds() : requestedTtlSeconds;
        if (effectiveTtlSeconds > drop.holdTtlSeconds()) {
            throw ApiException.badRequest(
                    ApiErrorCode.INVALID_REQUEST,
                    "holdTtlSeconds cannot exceed drop hold TTL of " + drop.holdTtlSeconds() + " seconds"
            );
        }

        // Global lock order: customer_advisory_lock -> reservations -> ticket_tiers -> seat_inventory
        holdRepository.acquireCustomerAdvisoryLock(tenantId, dropId, customerId);

        TierRow tier = holdRepository.lockTierForUpdate(tenantId, dropId, tierId)
                .orElseThrow(() -> ApiException.notFound(ApiErrorCode.TIER_NOT_FOUND, "Ticket tier not found"));

        if ("GENERAL_ADMISSION".equals(tier.seatingMode()) && !sortedSeatIds.isEmpty()) {
            throw ApiException.badRequest(
                    ApiErrorCode.INVALID_REQUEST,
                    "seatIds cannot be specified for a GENERAL_ADMISSION tier"
            );
        }

        int existingCustomerQty = holdRepository.sumActiveCustomerQuantity(tenantId, dropId, customerId);
        if (existingCustomerQty + quantity > drop.maxTicketsPerCustomer()) {
            throw ApiException.conflict(
                    ApiErrorCode.CUSTOMER_LIMIT_EXCEEDED,
                    "Customer exceeds maximum allowed tickets (" + drop.maxTicketsPerCustomer() + ") for this drop"
            );
        }

        if (tier.availableQuantity() < quantity) {
            throw new InsufficientInventoryWithTierSnapshot(
                    ApiException.conflict(
                            ApiErrorCode.INSUFFICIENT_INVENTORY,
                            "Insufficient available inventory for tier"
                    ),
                    tier.version(),
                    tier.availableQuantity()
            );
        }

        List<SeatRow> lockedSeats = List.of();
        if ("ASSIGNED".equals(tier.seatingMode())) {
            if (!sortedSeatIds.isEmpty()) {
                lockedSeats = holdRepository.lockSpecificSeatsForUpdate(tenantId, tierId, sortedSeatIds);
                boolean allAvailable = lockedSeats.size() == sortedSeatIds.size()
                        && lockedSeats.stream().allMatch(seat -> "AVAILABLE".equals(seat.status()));
                if (!allAvailable) {
                    throw ApiException.conflict(
                            ApiErrorCode.INSUFFICIENT_INVENTORY,
                            "One or more requested seats are unavailable"
                    );
                }
            } else {
                lockedSeats = holdRepository.lockAvailableSeatsSkipLocked(tenantId, tierId, quantity);
                if (lockedSeats.size() < quantity) {
                    throw new InsufficientInventoryWithTierSnapshot(
                            ApiException.conflict(
                                    ApiErrorCode.INSUFFICIENT_INVENTORY,
                                    "Insufficient available seats for tier"
                            ),
                            tier.version(),
                            tier.availableQuantity()
                    );
                }
            }
        }

        ReservationRow reservation = holdRepository.insertReservation(
                tenantId,
                dropId,
                tierId,
                customerId,
                quantity,
                tier.priceCents(),
                tier.currency(),
                effectiveTtlSeconds
        );

        List<UUID> allocatedSeatIds = lockedSeats.stream().map(SeatRow::id).toList();
        if (!allocatedSeatIds.isEmpty()) {
            int updatedSeats = holdRepository.markSeatsHeld(
                    tenantId,
                    reservation.id(),
                    reservation.holdExpiresAt(),
                    allocatedSeatIds
            );
            if (updatedSeats != allocatedSeatIds.size()) {
                throw ApiException.conflict(
                        ApiErrorCode.INSUFFICIENT_INVENTORY,
                        "Concurrent seat state change detected; please retry"
                );
            }
        }

        TierStockUpdate tierStock = holdRepository.decrementTierAvailable(tenantId, tierId, quantity);

        List<SeatSummary> seatSummaries = lockedSeats.stream()
                .map(SeatRow::toSummary)
                .toList();
        HoldResponse response = toHoldResponse(reservation, seatSummaries);

        emitHoldOutboxEvent(
                tenantId,
                reservation,
                "HoldAcquired",
                allocatedSeatIds,
                "hold-service"
        );

        idempotencyRepository.markCompleted(
                tenantId,
                OP_CREATE_HOLD,
                idempotencyKey,
                HttpStatus.CREATED.value(),
                serializeHoldResponse(response),
                reservation.id()
        );

        return new AcquireTxOutcome(
                new HoldOperationResult(HttpStatus.CREATED.value(), response, false),
                tierStock
        );
    }

    private ReleaseTxOutcome executeReleaseInTransaction(
            UUID tenantId,
            UUID holdToken,
            String idempotencyKey,
            String requestHash,
            String reason
    ) {
        if (!holdRepository.isActiveTenant(tenantId)) {
            throw ApiException.notFound(ApiErrorCode.TENANT_NOT_FOUND, "Active tenant not found");
        }

        if (idempotencyKey != null) {
            boolean claimed = idempotencyRepository.tryClaim(
                    tenantId,
                    OP_RELEASE_HOLD,
                    idempotencyKey,
                    requestHash,
                    holdProperties.idempotencyTtlHours()
            );
            if (!claimed) {
                HoldOperationResult replay = resolveExistingIdempotencyLocked(
                        tenantId,
                        OP_RELEASE_HOLD,
                        idempotencyKey,
                        requestHash
                );
                return new ReleaseTxOutcome(replay, null, null, List.of());
            }
        }

        // Global lock order: reservations -> ticket_tiers -> seat_inventory (ORDER BY id ASC)
        ReservationRow reservation = holdRepository.lockReservationByHoldTokenForUpdate(tenantId, holdToken)
                .orElseThrow(() -> ApiException.notFound(
                        ApiErrorCode.HOLD_NOT_FOUND,
                        "Hold not found for token " + holdToken
                ));

        if (reservation.status() != HoldStatus.HELD) {
            throw ApiException.conflict(
                    ApiErrorCode.INVALID_HOLD_STATE,
                    "Hold " + holdToken + " cannot be released from state " + reservation.status()
            );
        }

        holdRepository.lockTierByIdForUpdate(tenantId, reservation.tierId())
                .orElseThrow(() -> new IllegalStateException(
                        "Tier missing for active reservation " + reservation.id()
                ));

        List<SeatRow> lockedSeats = holdRepository.lockSeatsByReservationOrdered(tenantId, reservation.id());
        List<UUID> releasedSeatIds = lockedSeats.stream().map(SeatRow::id).toList();
        if (!releasedSeatIds.isEmpty()) {
            holdRepository.releaseSeatsForReservation(tenantId, reservation.id());
        }

        TierStockUpdate tierStock = holdRepository.restoreTierAvailable(
                tenantId,
                reservation.tierId(),
                reservation.quantity()
        );

        ReservationRow updated = holdRepository.markReservationReleased(
                tenantId,
                reservation.id(),
                HoldStatus.RELEASED,
                reason
        );

        emitHoldOutboxEvent(
                tenantId,
                updated,
                "HoldReleased",
                releasedSeatIds,
                "hold-service"
        );

        HoldResponse response = toHoldResponse(updated, List.of());

        if (idempotencyKey != null) {
            idempotencyRepository.markCompleted(
                    tenantId,
                    OP_RELEASE_HOLD,
                    idempotencyKey,
                    HttpStatus.OK.value(),
                    serializeHoldResponse(response),
                    updated.id()
            );
        }

        return new ReleaseTxOutcome(
                new HoldOperationResult(HttpStatus.OK.value(), response, false),
                reservation.tierId(),
                tierStock,
                releasedSeatIds
        );
    }

    private Optional<HoldOperationResult> checkExistingIdempotencyReadOnly(
            UUID tenantId,
            String operation,
            String idempotencyKey,
            String requestHash
    ) {
        Optional<IdempotencyRecord> existingOpt = idempotencyRepository.findExisting(
                tenantId,
                operation,
                idempotencyKey
        );
        if (existingOpt.isEmpty()) {
            return Optional.empty();
        }
        IdempotencyRecord existing = existingOpt.get();
        if (!existing.requestHash().equals(requestHash)) {
            throw ApiException.conflict(
                    ApiErrorCode.IDEMPOTENCY_KEY_CONFLICT,
                    "Idempotency-Key was already used with a different request payload"
            );
        }
        if ("COMPLETED".equals(existing.status()) && existing.responseStatus() != null) {
            HoldResponse replayedBody = deserializeHoldResponse(existing.responseBodyJson());
            return Optional.of(new HoldOperationResult(existing.responseStatus(), replayedBody, true));
        }
        return Optional.empty();
    }

    private HoldOperationResult resolveExistingIdempotencyLocked(
            UUID tenantId,
            String operation,
            String idempotencyKey,
            String requestHash
    ) {
        IdempotencyRecord existing = idempotencyRepository.lockExisting(tenantId, operation, idempotencyKey)
                .orElseThrow(() -> ApiException.conflict(
                        ApiErrorCode.IDEMPOTENCY_IN_PROGRESS,
                        "Concurrent request with same Idempotency-Key is still in progress"
                ));
        if (!existing.requestHash().equals(requestHash)) {
            throw ApiException.conflict(
                    ApiErrorCode.IDEMPOTENCY_KEY_CONFLICT,
                    "Idempotency-Key was already used with a different request payload"
            );
        }
        if ("COMPLETED".equals(existing.status()) && existing.responseStatus() != null) {
            HoldResponse replayedBody = deserializeHoldResponse(existing.responseBodyJson());
            return new HoldOperationResult(existing.responseStatus(), replayedBody, true);
        }
        throw ApiException.conflict(
                ApiErrorCode.IDEMPOTENCY_IN_PROGRESS,
                "A request with this Idempotency-Key is currently in progress"
        );
    }

    private void emitHoldOutboxEvent(
            UUID tenantId,
            ReservationRow reservation,
            String eventType,
            List<UUID> seatIds,
            String source
    ) {
        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put("reservationId", reservation.id().toString());
        payload.put("holdToken", reservation.holdToken().toString());
        payload.put("dropId", reservation.dropId().toString());
        payload.put("tierId", reservation.tierId().toString());
        payload.put("customerId", reservation.customerId());
        payload.put("quantity", reservation.quantity());
        payload.put("status", reservation.status().name());
        payload.put("seatIds", seatIds.stream().map(UUID::toString).toList());
        payload.put("holdExpiresAt", reservation.holdExpiresAt().toString());
        if (reservation.releasedAt() != null) {
            payload.put("releasedAt", reservation.releasedAt().toString());
        }
        if (reservation.releaseReason() != null) {
            payload.put("releaseReason", reservation.releaseReason());
        }

        Map<String, Object> headers = new LinkedHashMap<>();
        headers.put("source", source);
        headers.put("schemaVersion", 1);

        outboxRepository.insertEvent(
                tenantId,
                "RESERVATION",
                reservation.id(),
                eventType,
                payload,
                headers
        );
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

    private String validateOptionalIdempotencyKey(String rawKey) {
        if (rawKey == null) {
            return null;
        }
        if (rawKey.isBlank()) {
            throw ApiException.badRequest(
                    ApiErrorCode.INVALID_REQUEST,
                    "Idempotency-Key header must not be blank when provided"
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

    private List<UUID> normalizeAndValidateSeatIds(List<UUID> seatIds, int quantity) {
        if (seatIds == null || seatIds.isEmpty()) {
            return List.of();
        }
        if (seatIds.size() != quantity) {
            throw ApiException.badRequest(
                    ApiErrorCode.INVALID_REQUEST,
                    "seatIds count (" + seatIds.size() + ") must match quantity (" + quantity + ")"
            );
        }
        Set<UUID> unique = new HashSet<>(seatIds);
        if (unique.size() != seatIds.size()) {
            throw ApiException.badRequest(
                    ApiErrorCode.INVALID_REQUEST,
                    "seatIds must not contain duplicates"
            );
        }
        return seatIds.stream()
                .sorted(Comparator.comparing(UUID::toString))
                .toList();
    }

    private String hashCreateHoldRequest(
            UUID tenantId,
            UUID dropId,
            UUID tierId,
            String customerId,
            int quantity,
            List<UUID> sortedSeatIds,
            Integer holdTtlSeconds
    ) {
        Map<String, Object> canonical = new LinkedHashMap<>();
        canonical.put("customerId", customerId);
        canonical.put("dropId", dropId.toString());
        canonical.put("holdTtlSeconds", holdTtlSeconds);
        canonical.put("quantity", quantity);
        canonical.put("seatIds", sortedSeatIds.stream().map(UUID::toString).toList());
        canonical.put("tenantId", tenantId.toString());
        canonical.put("tierId", tierId.toString());
        return requestHasher.sha256Hex(canonical);
    }

    private String hashReleaseHoldRequest(UUID tenantId, UUID holdToken, String reason) {
        Map<String, Object> canonical = new LinkedHashMap<>();
        canonical.put("holdToken", holdToken.toString());
        canonical.put("reason", reason);
        canonical.put("tenantId", tenantId.toString());
        return requestHasher.sha256Hex(canonical);
    }

    private HoldResponse toHoldResponse(ReservationRow row, List<SeatSummary> seats) {
        return new HoldResponse(
                row.id(),
                row.holdToken(),
                row.tenantId(),
                row.dropId(),
                row.tierId(),
                row.customerId(),
                row.quantity(),
                row.unitPriceCents(),
                row.totalPriceCents(),
                row.currency(),
                row.status(),
                row.holdExpiresAt(),
                row.releasedAt(),
                row.releaseReason(),
                seats,
                row.createdAt(),
                row.updatedAt()
        );
    }

    private String serializeHoldResponse(HoldResponse response) {
        try {
            return objectMapper.writeValueAsString(response);
        } catch (JsonProcessingException ex) {
            throw new IllegalStateException("Failed to serialize HoldResponse", ex);
        }
    }

    private HoldResponse deserializeHoldResponse(String json) {
        try {
            return objectMapper.readValue(json, HoldResponse.class);
        } catch (JsonProcessingException ex) {
            throw new IllegalStateException("Failed to deserialize stored HoldResponse", ex);
        }
    }

    private record AcquireTxOutcome(
            HoldOperationResult result,
            TierStockUpdate tierStock
    ) {
    }

    private record ReleaseTxOutcome(
            HoldOperationResult result,
            UUID tierId,
            TierStockUpdate tierStock,
            List<UUID> releasedSeatIds
    ) {
    }

    private static final class InsufficientInventoryWithTierSnapshot extends RuntimeException {
        private static final long serialVersionUID = 1L;

        private final ApiException apiException;
        private final long tierVersion;
        private final int availableQuantity;

        private InsufficientInventoryWithTierSnapshot(
                ApiException apiException,
                long tierVersion,
                int availableQuantity
        ) {
            super(apiException.getMessage(), apiException);
            this.apiException = apiException;
            this.tierVersion = tierVersion;
            this.availableQuantity = availableQuantity;
        }

        private ApiException apiException() {
            return apiException;
        }

        private long tierVersion() {
            return tierVersion;
        }

        private int availableQuantity() {
            return availableQuantity;
        }
    }
}
