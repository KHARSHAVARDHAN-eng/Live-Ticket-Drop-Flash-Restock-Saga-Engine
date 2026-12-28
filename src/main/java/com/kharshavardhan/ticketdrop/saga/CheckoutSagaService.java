package com.kharshavardhan.ticketdrop.saga;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.kharshavardhan.ticketdrop.api.ApiErrorCode;
import com.kharshavardhan.ticketdrop.api.ApiException;
import com.kharshavardhan.ticketdrop.config.HoldProperties;
import com.kharshavardhan.ticketdrop.config.SagaProperties;
import com.kharshavardhan.ticketdrop.hold.HoldRedisGuard;
import com.kharshavardhan.ticketdrop.hold.HoldRepository;
import com.kharshavardhan.ticketdrop.hold.HoldRepository.ReservationRow;
import com.kharshavardhan.ticketdrop.hold.HoldRepository.SeatRow;
import com.kharshavardhan.ticketdrop.hold.HoldRepository.TierStockUpdate;
import com.kharshavardhan.ticketdrop.hold.HoldStatus;
import com.kharshavardhan.ticketdrop.hold.SeatSummary;
import com.kharshavardhan.ticketdrop.idempotency.CanonicalRequestHasher;
import com.kharshavardhan.ticketdrop.idempotency.IdempotencyRecord;
import com.kharshavardhan.ticketdrop.idempotency.IdempotencyRepository;
import com.kharshavardhan.ticketdrop.observability.SensitiveDataRedactor;
import com.kharshavardhan.ticketdrop.observability.TicketDropMetrics;
import com.kharshavardhan.ticketdrop.outbox.OutboxRepository;
import com.kharshavardhan.ticketdrop.saga.SagaRepository.SagaInstanceRow;
import com.kharshavardhan.ticketdrop.saga.SagaRepository.SagaStepRow;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionTemplate;

@Service
public class CheckoutSagaService {

    public static final String OP_CREATE_CHECKOUT = "CREATE_CHECKOUT";
    public static final String OP_PAYMENT_WEBHOOK = "PAYMENT_WEBHOOK";

    private static final int MAX_IDEMPOTENCY_KEY_LEN = 128;

    private final HoldRepository holdRepository;
    private final SagaRepository sagaRepository;
    private final IdempotencyRepository idempotencyRepository;
    private final OutboxRepository outboxRepository;
    private final CanonicalRequestHasher requestHasher;
    private final HoldRedisGuard redisGuard;
    private final HoldProperties holdProperties;
    private final SagaProperties sagaProperties;
    private final TransactionTemplate transactionTemplate;
    private final ObjectMapper objectMapper;
    private final TicketDropMetrics metrics;

    public CheckoutSagaService(
            HoldRepository holdRepository,
            SagaRepository sagaRepository,
            IdempotencyRepository idempotencyRepository,
            OutboxRepository outboxRepository,
            CanonicalRequestHasher requestHasher,
            HoldRedisGuard redisGuard,
            HoldProperties holdProperties,
            SagaProperties sagaProperties,
            TransactionTemplate transactionTemplate,
            ObjectMapper objectMapper,
            TicketDropMetrics metrics
    ) {
        this.holdRepository = holdRepository;
        this.sagaRepository = sagaRepository;
        this.idempotencyRepository = idempotencyRepository;
        this.outboxRepository = outboxRepository;
        this.requestHasher = requestHasher;
        this.redisGuard = redisGuard;
        this.holdProperties = holdProperties;
        this.sagaProperties = sagaProperties;
        this.transactionTemplate = transactionTemplate;
        this.objectMapper = objectMapper;
        this.metrics = metrics;
    }

    public SagaOperationResult<SagaResponse> initiateCheckout(
            UUID tenantId,
            String rawIdempotencyKey,
            CreateCheckoutRequest request
    ) {
        String idempotencyKey = validateRequiredIdempotencyKey(rawIdempotencyKey);
        String paymentMethodToken = request.paymentMethodToken().trim();
        String requestHash = hashCheckoutRequest(
                tenantId,
                request.holdToken(),
                paymentMethodToken,
                request.paymentTimeoutSeconds()
        );

        Optional<SagaOperationResult<SagaResponse>> preCheckReplay = checkIdempotencyReadOnly(
                tenantId,
                OP_CREATE_CHECKOUT,
                idempotencyKey,
                requestHash,
                SagaResponse.class
        );
        if (preCheckReplay.isPresent()) {
            metrics.recordCheckoutInitiated(true);
            return preCheckReplay.get();
        }

        CheckoutTxOutcome txOutcome = transactionTemplate.execute(status -> executeCheckoutInTransaction(
                tenantId,
                idempotencyKey,
                requestHash,
                request.holdToken(),
                paymentMethodToken,
                request.paymentTimeoutSeconds()
        ));
        if (txOutcome == null) {
            throw new IllegalStateException("Checkout transaction returned null outcome");
        }

        if (!txOutcome.result().replayed() && txOutcome.holdTokenToEvict() != null) {
            redisGuard.evictHoldCacheOnly(tenantId, txOutcome.holdTokenToEvict());
        }
        metrics.recordCheckoutInitiated(txOutcome.result().replayed());
        return txOutcome.result();
    }

    public SagaOperationResult<PaymentWebhookResponse> handlePaymentWebhook(
            UUID tenantId,
            String rawIdempotencyKey,
            PaymentWebhookRequest request
    ) {
        String idempotencyKey = validateRequiredIdempotencyKey(rawIdempotencyKey);
        String eventId = request.eventId().trim();
        String paymentIntentId = normalizeOptional(request.paymentIntentId());
        String providerReference = normalizeOptional(request.providerReference());
        String failureReason = normalizeOptional(request.failureReason());

        if (paymentIntentId == null && request.sagaId() == null) {
            throw ApiException.badRequest(
                    ApiErrorCode.INVALID_REQUEST,
                    "Either paymentIntentId or sagaId must be provided"
            );
        }

        String requestHash = hashWebhookRequest(
                tenantId,
                eventId,
                paymentIntentId,
                request.sagaId(),
                request.eventType(),
                providerReference,
                failureReason,
                request.occurredAt()
        );

        Optional<SagaOperationResult<PaymentWebhookResponse>> preCheckReplay = checkIdempotencyReadOnly(
                tenantId,
                OP_PAYMENT_WEBHOOK,
                idempotencyKey,
                requestHash,
                PaymentWebhookResponse.class
        );
        if (preCheckReplay.isPresent()) {
            SagaOperationResult<PaymentWebhookResponse> replay = preCheckReplay.get();
            metrics.recordPaymentWebhook(
                    request.eventType().name(),
                    replay.body().outcome().name(),
                    true
            );
            return replay;
        }

        WebhookTxOutcome txOutcome = transactionTemplate.execute(status -> executeWebhookInTransaction(
                tenantId,
                idempotencyKey,
                requestHash,
                eventId,
                paymentIntentId,
                request.sagaId(),
                request.eventType(),
                providerReference,
                failureReason,
                request.occurredAt()
        ));
        if (txOutcome == null) {
            throw new IllegalStateException("Webhook transaction returned null outcome");
        }

        if (!txOutcome.result().replayed() && txOutcome.postCommitSync() != null) {
            applyPostCommitRedisSync(txOutcome.postCommitSync());
        }
        metrics.recordPaymentWebhook(
                request.eventType().name(),
                txOutcome.result().body().outcome().name(),
                txOutcome.result().replayed()
        );
        return txOutcome.result();
    }

    public SagaResponse getSaga(UUID tenantId, UUID sagaId) {
        if (!holdRepository.isActiveTenant(tenantId)) {
            throw ApiException.notFound(ApiErrorCode.TENANT_NOT_FOUND, "Active tenant not found");
        }
        SagaInstanceRow saga = sagaRepository.findById(tenantId, sagaId)
                .orElseThrow(() -> ApiException.notFound(
                        ApiErrorCode.SAGA_NOT_FOUND,
                        "Saga not found for id " + sagaId
                ));
        List<SagaStepResponse> steps = sagaRepository.findStepsOrdered(tenantId, sagaId).stream()
                .map(SagaStepRow::toResponse)
                .toList();
        if (saga.reservationId() == null) {
            return new SagaResponse(
                    saga.id(),
                    saga.tenantId(),
                    saga.sagaType(),
                    saga.correlationId(),
                    saga.paymentIntentId(),
                    null,
                    null,
                    saga.status(),
                    saga.currentStep(),
                    null,
                    0,
                    0L,
                    null,
                    saga.paymentDeadlineAt(),
                    saga.lastError(),
                    saga.retryCount(),
                    List.of(),
                    steps,
                    saga.startedAt(),
                    saga.completedAt(),
                    saga.updatedAt()
            );
        }
        ReservationRow reservation = holdRepository.findReservationById(tenantId, saga.reservationId())
                .orElseThrow(() -> new IllegalStateException(
                        "Reservation missing for saga " + sagaId
                ));
        List<SeatSummary> seats = loadAttachedSeats(tenantId, reservation);
        return toSagaResponse(saga, reservation, seats, steps);
    }

    CompensationOutcome compensateLockedSagaInTransaction(
            SagaInstanceRow saga,
            ReservationRow lockedReservation,
            HoldStatus targetReservationStatus,
            String releaseReason,
            String failureMessage,
            String source,
            boolean incrementRetry
    ) {
        UUID tenantId = saga.tenantId();
        ReservationRow currentReservation = lockedReservation;
        TierStockUpdate tierStock = null;
        List<UUID> releasedSeatIds = List.of();
        boolean inventoryRestored = false;

        if (currentReservation.status() == HoldStatus.HELD
                || currentReservation.status() == HoldStatus.PAYMENT_PENDING) {
            // Global lock order: saga_instances -> reservations -> ticket_tiers -> seat_inventory
            holdRepository.lockTierByIdForUpdate(tenantId, currentReservation.tierId())
                    .orElseThrow(() -> new IllegalStateException(
                            "Tier missing for reservation " + lockedReservation.id()
                    ));
            List<SeatRow> lockedSeats = holdRepository.lockSeatsByReservationOrdered(tenantId, currentReservation.id());
            releasedSeatIds = lockedSeats.stream().map(SeatRow::id).toList();
            if (!releasedSeatIds.isEmpty()) {
                holdRepository.releaseSeatsForReservation(tenantId, currentReservation.id());
            }
            tierStock = holdRepository.restoreTierAvailable(
                    tenantId,
                    currentReservation.tierId(),
                    currentReservation.quantity()
            );
            currentReservation = holdRepository.markReservationCompensated(
                    tenantId,
                    currentReservation.id(),
                    targetReservationStatus,
                    releaseReason
            );
            inventoryRestored = true;
        }

        Map<String, Object> failurePayload = new LinkedHashMap<>();
        failurePayload.put("reason", releaseReason);
        failurePayload.put("message", failureMessage);
        failurePayload.put("source", source);

        Map<String, Object> compensationPayload = new LinkedHashMap<>();
        compensationPayload.put("reservationId", currentReservation.id().toString());
        compensationPayload.put("reservationStatus", currentReservation.status().name());
        compensationPayload.put("inventoryRestored", inventoryRestored);
        compensationPayload.put("releasedSeatIds", releasedSeatIds.stream().map(UUID::toString).toList());
        compensationPayload.put("releaseReason", releaseReason);

        SagaInstanceRow compensatedSaga = sagaRepository.markSagaCompensated(
                tenantId,
                saga.id(),
                failureMessage,
                failurePayload,
                compensationPayload,
                incrementRetry
        );

        emitSagaOutboxEvent(
                compensatedSaga,
                currentReservation,
                "CheckoutCompensated",
                releasedSeatIds,
                Map.of(
                        "releaseReason", releaseReason,
                        "failureMessage", failureMessage,
                        "inventoryRestored", inventoryRestored
                ),
                source
        );

        PostCommitRedisSync postSync = inventoryRestored
                ? new PostCommitRedisSync(
                        tenantId,
                        currentReservation.holdToken(),
                        currentReservation.tierId(),
                        tierStock,
                        releasedSeatIds
                )
                : new PostCommitRedisSync(
                        tenantId,
                        currentReservation.holdToken(),
                        null,
                        null,
                        List.of()
                );

        return new CompensationOutcome(compensatedSaga, currentReservation, postSync);
    }

    void applyPostCommitRedisSync(PostCommitRedisSync sync) {
        if (sync.tierId() != null && sync.tierStock() != null) {
            redisGuard.syncTierState(
                    sync.tierId(),
                    sync.tierStock().version(),
                    sync.tierStock().availableQuantity()
            );
        }
        redisGuard.evictHoldAndSeats(sync.tenantId(), sync.holdToken(), sync.seatIds());
    }

    private CheckoutTxOutcome executeCheckoutInTransaction(
            UUID tenantId,
            String idempotencyKey,
            String requestHash,
            UUID holdToken,
            String paymentMethodToken,
            Integer requestedTimeoutSeconds
    ) {
        if (!holdRepository.isActiveTenant(tenantId)) {
            throw ApiException.notFound(ApiErrorCode.TENANT_NOT_FOUND, "Active tenant not found");
        }

        boolean claimed = idempotencyRepository.tryClaim(
                tenantId,
                OP_CREATE_CHECKOUT,
                idempotencyKey,
                requestHash,
                holdProperties.idempotencyTtlHours()
        );
        if (!claimed) {
            SagaOperationResult<SagaResponse> replay = resolveLockedIdempotency(
                    tenantId,
                    OP_CREATE_CHECKOUT,
                    idempotencyKey,
                    requestHash,
                    SagaResponse.class
            );
            return new CheckoutTxOutcome(replay, null);
        }

        // Global lock order: reservations -> seat_inventory (saga_instances is newly inserted)
        ReservationRow reservation = holdRepository.lockReservationByHoldTokenForUpdate(tenantId, holdToken)
                .orElseThrow(() -> ApiException.notFound(
                        ApiErrorCode.HOLD_NOT_FOUND,
                        "Hold not found for token " + holdToken
                ));

        if (sagaRepository.existsForReservation(tenantId, reservation.id())) {
            throw ApiException.conflict(
                    ApiErrorCode.CHECKOUT_ALREADY_EXISTS,
                    "Checkout saga already exists for hold " + holdToken
            );
        }

        if (reservation.status() != HoldStatus.HELD) {
            throw ApiException.conflict(
                    ApiErrorCode.INVALID_HOLD_STATE,
                    "Cannot start checkout for hold in state " + reservation.status()
            );
        }

        Instant dbNow = holdRepository.dbNow();
        if (!reservation.holdExpiresAt().isAfter(dbNow)) {
            throw ApiException.conflict(
                    ApiErrorCode.HOLD_EXPIRED,
                    "Hold " + holdToken + " has already expired"
            );
        }

        List<SeatRow> lockedSeats = holdRepository.lockSeatsByReservationOrdered(tenantId, reservation.id());
        List<UUID> seatIds = lockedSeats.stream().map(SeatRow::id).toList();

        int timeoutSeconds = requestedTimeoutSeconds == null
                ? sagaProperties.defaultPaymentTimeoutSeconds()
                : requestedTimeoutSeconds;

        ReservationRow pendingReservation = holdRepository.markReservationPaymentPending(
                tenantId,
                reservation.id(),
                timeoutSeconds
        );
        if (!seatIds.isEmpty()) {
            holdRepository.extendSeatHoldExpiry(tenantId, reservation.id(), pendingReservation.holdExpiresAt());
        }

        UUID sagaId = UUID.randomUUID();
        String paymentIntentId = "pi_" + sagaId.toString().replace("-", "");

        String maskedPaymentMethod = SensitiveDataRedactor.maskToken(paymentMethodToken);
        Map<String, Object> sagaPayload = new LinkedHashMap<>();
        sagaPayload.put("holdToken", pendingReservation.holdToken().toString());
        sagaPayload.put("dropId", pendingReservation.dropId().toString());
        sagaPayload.put("tierId", pendingReservation.tierId().toString());
        sagaPayload.put("customerId", pendingReservation.customerId());
        sagaPayload.put("quantity", pendingReservation.quantity());
        sagaPayload.put("totalPriceCents", pendingReservation.totalPriceCents());
        sagaPayload.put("currency", pendingReservation.currency());
        sagaPayload.put("paymentMethodMasked", maskedPaymentMethod);
        sagaPayload.put("seatIds", seatIds.stream().map(UUID::toString).toList());

        SagaInstanceRow saga = sagaRepository.insertSagaInstance(
                sagaId,
                tenantId,
                pendingReservation.id(),
                paymentIntentId,
                timeoutSeconds,
                sagaPayload
        );

        Map<String, Object> lockHoldStepPayload = Map.of(
                "reservationId", pendingReservation.id().toString(),
                "holdToken", pendingReservation.holdToken().toString(),
                "quantity", pendingReservation.quantity(),
                "seatCount", seatIds.size()
        );
        Map<String, Object> paymentIntentStepPayload = Map.of(
                "paymentIntentId", paymentIntentId,
                "amountCents", pendingReservation.totalPriceCents(),
                "currency", pendingReservation.currency(),
                "paymentMethodMasked", maskedPaymentMethod
        );
        Map<String, Object> awaitStepPayload = Map.of(
                "paymentIntentId", paymentIntentId,
                "paymentDeadlineAt", saga.paymentDeadlineAt().toString()
        );

        sagaRepository.insertInitialSteps(
                tenantId,
                sagaId,
                lockHoldStepPayload,
                paymentIntentStepPayload,
                awaitStepPayload
        );

        emitSagaOutboxEvent(
                saga,
                pendingReservation,
                "CheckoutInitiated",
                seatIds,
                Map.of("paymentDeadlineAt", saga.paymentDeadlineAt().toString()),
                "checkout-saga-service"
        );

        List<SeatSummary> seatSummaries = lockedSeats.stream().map(SeatRow::toSummary).toList();
        List<SagaStepResponse> steps = sagaRepository.findStepsOrdered(tenantId, sagaId).stream()
                .map(SagaStepRow::toResponse)
                .toList();
        SagaResponse response = toSagaResponse(saga, pendingReservation, seatSummaries, steps);

        idempotencyRepository.markCompleted(
                tenantId,
                OP_CREATE_CHECKOUT,
                idempotencyKey,
                HttpStatus.CREATED.value(),
                serializeJson(response),
                sagaId
        );

        return new CheckoutTxOutcome(
                new SagaOperationResult<>(HttpStatus.CREATED.value(), response, false),
                pendingReservation.holdToken()
        );
    }

    private WebhookTxOutcome executeWebhookInTransaction(
            UUID tenantId,
            String idempotencyKey,
            String requestHash,
            String eventId,
            String paymentIntentId,
            UUID sagaId,
            PaymentWebhookEventType eventType,
            String providerReference,
            String failureReason,
            Instant occurredAt
    ) {
        if (!holdRepository.isActiveTenant(tenantId)) {
            throw ApiException.notFound(ApiErrorCode.TENANT_NOT_FOUND, "Active tenant not found");
        }

        boolean claimed = idempotencyRepository.tryClaim(
                tenantId,
                OP_PAYMENT_WEBHOOK,
                idempotencyKey,
                requestHash,
                holdProperties.idempotencyTtlHours()
        );
        if (!claimed) {
            SagaOperationResult<PaymentWebhookResponse> replay = resolveLockedIdempotency(
                    tenantId,
                    OP_PAYMENT_WEBHOOK,
                    idempotencyKey,
                    requestHash,
                    PaymentWebhookResponse.class
            );
            return new WebhookTxOutcome(replay, null);
        }

        // Global lock order: saga_instances -> reservations -> ticket_tiers -> seat_inventory
        SagaInstanceRow saga = lockTargetSaga(tenantId, sagaId, paymentIntentId);
        ReservationRow reservation = holdRepository.lockReservationByIdForUpdate(tenantId, saga.reservationId())
                .orElseThrow(() -> new IllegalStateException("Reservation missing for saga " + saga.id()));

        WebhookDispatchResult dispatch = switch (eventType) {
            case PAYMENT_AUTHORIZED -> handleAuthorized(saga, reservation, eventId, providerReference, occurredAt);
            case PAYMENT_SUCCEEDED -> handleSucceeded(saga, reservation, eventId, providerReference, occurredAt);
            case PAYMENT_FAILED -> handleFailureOrTimeout(
                    saga,
                    reservation,
                    eventId,
                    eventType,
                    HoldStatus.CANCELLED,
                    "PAYMENT_FAILED",
                    failureReason == null ? "Payment declined by provider" : failureReason
            );
            case PAYMENT_TIMED_OUT -> handleFailureOrTimeout(
                    saga,
                    reservation,
                    eventId,
                    eventType,
                    HoldStatus.EXPIRED,
                    "PAYMENT_TIMEOUT",
                    failureReason == null ? "Payment timed out at provider" : failureReason
            );
        };

        List<SeatSummary> seats = loadAttachedSeats(tenantId, dispatch.reservation());
        List<SagaStepResponse> steps = sagaRepository.findStepsOrdered(tenantId, saga.id()).stream()
                .map(SagaStepRow::toResponse)
                .toList();
        SagaResponse sagaResponse = toSagaResponse(dispatch.saga(), dispatch.reservation(), seats, steps);
        PaymentWebhookResponse webhookResponse = new PaymentWebhookResponse(
                eventId,
                eventType,
                dispatch.outcome(),
                dispatch.detail(),
                sagaResponse
        );

        idempotencyRepository.markCompleted(
                tenantId,
                OP_PAYMENT_WEBHOOK,
                idempotencyKey,
                HttpStatus.OK.value(),
                serializeJson(webhookResponse),
                saga.id()
        );

        return new WebhookTxOutcome(
                new SagaOperationResult<>(HttpStatus.OK.value(), webhookResponse, false),
                dispatch.postCommitSync()
        );
    }

    private SagaInstanceRow lockTargetSaga(UUID tenantId, UUID sagaId, String paymentIntentId) {
        SagaInstanceRow saga;
        if (sagaId != null) {
            saga = sagaRepository.lockByIdForUpdate(tenantId, sagaId)
                    .orElseThrow(() -> ApiException.notFound(
                            ApiErrorCode.SAGA_NOT_FOUND,
                            "Saga not found for id " + sagaId
                    ));
            if (paymentIntentId != null && !paymentIntentId.equals(saga.paymentIntentId())) {
                throw ApiException.badRequest(
                        ApiErrorCode.INVALID_REQUEST,
                        "paymentIntentId does not match saga " + sagaId
                );
            }
        } else {
            saga = sagaRepository.lockByPaymentIntentForUpdate(tenantId, paymentIntentId)
                    .orElseThrow(() -> ApiException.notFound(
                            ApiErrorCode.SAGA_NOT_FOUND,
                            "Saga not found for paymentIntentId " + paymentIntentId
                    ));
        }
        return saga;
    }

    private WebhookDispatchResult handleAuthorized(
            SagaInstanceRow saga,
            ReservationRow reservation,
            String eventId,
            String providerReference,
            Instant occurredAt
    ) {
        if (saga.status() == SagaStatus.COMPLETED
                || saga.status() == SagaStatus.COMPENSATED
                || saga.status() == SagaStatus.FAILED) {
            return new WebhookDispatchResult(
                    saga,
                    reservation,
                    WebhookProcessingOutcome.OUT_OF_ORDER_IGNORED,
                    "Ignored out-of-order PAYMENT_AUTHORIZED for terminal saga in state " + saga.status(),
                    null
            );
        }

        Map<String, Object> authPayload = new LinkedHashMap<>();
        authPayload.put("eventId", eventId);
        authPayload.put("eventType", PaymentWebhookEventType.PAYMENT_AUTHORIZED.name());
        if (providerReference != null) {
            authPayload.put("providerReference", providerReference);
        }
        if (occurredAt != null) {
            authPayload.put("occurredAt", occurredAt.toString());
        }
        sagaRepository.recordPaymentAuthorized(saga.tenantId(), saga.id(), authPayload);

        SagaInstanceRow refreshed = sagaRepository.findById(saga.tenantId(), saga.id()).orElse(saga);
        return new WebhookDispatchResult(
                refreshed,
                reservation,
                WebhookProcessingOutcome.AUTHORIZED,
                "Payment authorization recorded; awaiting settlement",
                null
        );
    }

    private WebhookDispatchResult handleSucceeded(
            SagaInstanceRow saga,
            ReservationRow reservation,
            String eventId,
            String providerReference,
            Instant occurredAt
    ) {
        if (saga.status() == SagaStatus.COMPLETED) {
            return new WebhookDispatchResult(
                    saga,
                    reservation,
                    WebhookProcessingOutcome.DUPLICATE_IGNORED,
                    "Saga already COMPLETED; duplicate PAYMENT_SUCCEEDED safely ignored",
                    null
            );
        }

        boolean holdStillClaimable = (saga.status() == SagaStatus.STARTED || saga.status() == SagaStatus.IN_PROGRESS)
                && (reservation.status() == HoldStatus.HELD || reservation.status() == HoldStatus.PAYMENT_PENDING);

        if (!holdStillClaimable) {
            SagaInstanceRow finalSaga = saga;
            ReservationRow finalReservation = reservation;
            PostCommitRedisSync postSync = null;

            if (saga.status() != SagaStatus.COMPENSATED) {
                CompensationOutcome comp = compensateLockedSagaInTransaction(
                        saga,
                        reservation,
                        HoldStatus.EXPIRED,
                        "LATE_SETTLEMENT_HOLD_UNAVAILABLE",
                        "Late PAYMENT_SUCCEEDED arrived after hold was no longer active",
                        "payment-webhook-handler",
                        false
                );
                finalSaga = comp.saga();
                finalReservation = comp.reservation();
                postSync = comp.postCommitSync();
            }

            String refundNote = "Late PAYMENT_SUCCEEDED (" + eventId + ") arrived after compensation; refund required";
            finalSaga = sagaRepository.recordAuditNote(saga.tenantId(), saga.id(), refundNote);

            Map<String, Object> extras = new LinkedHashMap<>();
            extras.put("eventId", eventId);
            if (providerReference != null) {
                extras.put("providerReference", providerReference);
            }
            extras.put("reason", "LATE_SETTLEMENT_AFTER_COMPENSATION");
            emitSagaOutboxEvent(
                    finalSaga,
                    finalReservation,
                    "LatePaymentRefundRequired",
                    List.of(),
                    extras,
                    "payment-webhook-handler"
            );

            return new WebhookDispatchResult(
                    finalSaga,
                    finalReservation,
                    WebhookProcessingOutcome.LATE_SETTLEMENT_REFUND_REQUESTED,
                    refundNote,
                    postSync
            );
        }

        // Atomic confirmation: lock tier -> lock seats -> HELD -> SOLD -> CONFIRMED -> COMPLETED
        UUID tenantId = saga.tenantId();
        holdRepository.lockTierByIdForUpdate(tenantId, reservation.tierId())
                .orElseThrow(() -> new IllegalStateException("Tier missing for reservation " + reservation.id()));

        List<SeatRow> lockedSeats = holdRepository.lockSeatsByReservationOrdered(tenantId, reservation.id());
        List<UUID> soldSeatIds = lockedSeats.stream().map(SeatRow::id).toList();
        if (!soldSeatIds.isEmpty()) {
            int markedSold = holdRepository.markSeatsSold(tenantId, reservation.id());
            if (markedSold != soldSeatIds.size()) {
                throw new IllegalStateException(
                        "Expected to mark " + soldSeatIds.size() + " seats SOLD, marked " + markedSold
                );
            }
        }

        TierStockUpdate tierStock = holdRepository.convertTierHeldToSold(
                tenantId,
                reservation.tierId(),
                reservation.quantity()
        );
        ReservationRow confirmedReservation = holdRepository.markReservationConfirmed(tenantId, reservation.id());

        Map<String, Object> webhookPayload = new LinkedHashMap<>();
        webhookPayload.put("eventId", eventId);
        webhookPayload.put("eventType", PaymentWebhookEventType.PAYMENT_SUCCEEDED.name());
        if (providerReference != null) {
            webhookPayload.put("providerReference", providerReference);
        }
        if (occurredAt != null) {
            webhookPayload.put("occurredAt", occurredAt.toString());
        }

        Map<String, Object> confirmPayload = new LinkedHashMap<>();
        confirmPayload.put("reservationId", confirmedReservation.id().toString());
        confirmPayload.put("status", confirmedReservation.status().name());
        confirmPayload.put("soldSeatIds", soldSeatIds.stream().map(UUID::toString).toList());

        SagaInstanceRow completedSaga = sagaRepository.markSagaCompleted(
                tenantId,
                saga.id(),
                webhookPayload,
                confirmPayload
        );

        Map<String, Object> extras = new LinkedHashMap<>();
        extras.put("eventId", eventId);
        if (providerReference != null) {
            extras.put("providerReference", providerReference);
        }
        emitSagaOutboxEvent(
                completedSaga,
                confirmedReservation,
                "CheckoutConfirmed",
                soldSeatIds,
                extras,
                "payment-webhook-handler"
        );

        PostCommitRedisSync postSync = new PostCommitRedisSync(
                tenantId,
                confirmedReservation.holdToken(),
                confirmedReservation.tierId(),
                tierStock,
                soldSeatIds
        );

        return new WebhookDispatchResult(
                completedSaga,
                confirmedReservation,
                WebhookProcessingOutcome.CONFIRMED,
                "Payment settled; seats transitioned HELD -> SOLD and reservation CONFIRMED",
                postSync
        );
    }

    private WebhookDispatchResult handleFailureOrTimeout(
            SagaInstanceRow saga,
            ReservationRow reservation,
            String eventId,
            PaymentWebhookEventType eventType,
            HoldStatus targetReservationStatus,
            String releaseReason,
            String failureMessage
    ) {
        if (saga.status() == SagaStatus.COMPENSATED) {
            return new WebhookDispatchResult(
                    saga,
                    reservation,
                    WebhookProcessingOutcome.DUPLICATE_IGNORED,
                    "Saga already COMPENSATED; duplicate " + eventType + " safely ignored",
                    null
            );
        }

        if (saga.status() == SagaStatus.COMPLETED) {
            emitSagaOutboxEvent(
                    saga,
                    reservation,
                    "OutOfOrderPaymentWebhookObserved",
                    List.of(),
                    Map.of(
                            "eventId", eventId,
                            "eventType", eventType.name(),
                            "reason", "FAILURE_OR_TIMEOUT_AFTER_SETTLEMENT"
                    ),
                    "payment-webhook-handler"
            );
            return new WebhookDispatchResult(
                    saga,
                    reservation,
                    WebhookProcessingOutcome.OUT_OF_ORDER_IGNORED,
                    "Ignored out-of-order " + eventType + " for already COMPLETED saga",
                    null
            );
        }

        CompensationOutcome comp = compensateLockedSagaInTransaction(
                saga,
                reservation,
                targetReservationStatus,
                releaseReason,
                failureMessage,
                "payment-webhook-handler",
                false
        );

        return new WebhookDispatchResult(
                comp.saga(),
                comp.reservation(),
                WebhookProcessingOutcome.COMPENSATED,
                "Compensating rollback completed; hold released and inventory restored",
                comp.postCommitSync()
        );
    }

    private void emitSagaOutboxEvent(
            SagaInstanceRow saga,
            ReservationRow reservation,
            String eventType,
            List<UUID> seatIds,
            Map<String, Object> extraFields,
            String source
    ) {
        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put("sagaId", saga.id().toString());
        payload.put("sagaStatus", saga.status().name());
        payload.put("paymentIntentId", saga.paymentIntentId());
        payload.put("reservationId", reservation.id().toString());
        payload.put("holdToken", reservation.holdToken().toString());
        payload.put("dropId", reservation.dropId().toString());
        payload.put("tierId", reservation.tierId().toString());
        payload.put("customerId", reservation.customerId());
        payload.put("quantity", reservation.quantity());
        payload.put("totalPriceCents", reservation.totalPriceCents());
        payload.put("currency", reservation.currency());
        payload.put("reservationStatus", reservation.status().name());
        payload.put("seatIds", seatIds.stream().map(UUID::toString).toList());
        payload.putAll(extraFields);

        Map<String, Object> headers = new LinkedHashMap<>();
        headers.put("source", source);
        headers.put("schemaVersion", 1);

        outboxRepository.insertEvent(
                saga.tenantId(),
                "SAGA",
                saga.id(),
                eventType,
                payload,
                headers
        );
    }

    private List<SeatSummary> loadAttachedSeats(UUID tenantId, ReservationRow reservation) {
        boolean hasAttachedSeats = reservation.status() == HoldStatus.HELD
                || reservation.status() == HoldStatus.PAYMENT_PENDING
                || reservation.status() == HoldStatus.CONFIRMED;
        if (!hasAttachedSeats) {
            return List.of();
        }
        return holdRepository.findSeatsByReservation(tenantId, reservation.id()).stream()
                .map(SeatRow::toSummary)
                .toList();
    }

    private <T> Optional<SagaOperationResult<T>> checkIdempotencyReadOnly(
            UUID tenantId,
            String operation,
            String idempotencyKey,
            String requestHash,
            Class<T> responseType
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
            T body = deserializeJson(existing.responseBodyJson(), responseType);
            return Optional.of(new SagaOperationResult<>(existing.responseStatus(), body, true));
        }
        return Optional.empty();
    }

    private <T> SagaOperationResult<T> resolveLockedIdempotency(
            UUID tenantId,
            String operation,
            String idempotencyKey,
            String requestHash,
            Class<T> responseType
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
            T body = deserializeJson(existing.responseBodyJson(), responseType);
            return new SagaOperationResult<>(existing.responseStatus(), body, true);
        }
        throw ApiException.conflict(
                ApiErrorCode.IDEMPOTENCY_IN_PROGRESS,
                "A request with this Idempotency-Key is currently in progress"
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

    private String normalizeOptional(String value) {
        if (value == null || value.isBlank()) {
            return null;
        }
        return value.trim();
    }

    private String hashCheckoutRequest(
            UUID tenantId,
            UUID holdToken,
            String paymentMethodToken,
            Integer paymentTimeoutSeconds
    ) {
        Map<String, Object> canonical = new LinkedHashMap<>();
        canonical.put("holdToken", holdToken.toString());
        canonical.put("paymentMethodToken", paymentMethodToken);
        canonical.put("paymentTimeoutSeconds", paymentTimeoutSeconds);
        canonical.put("tenantId", tenantId.toString());
        return requestHasher.sha256Hex(canonical);
    }

    private String hashWebhookRequest(
            UUID tenantId,
            String eventId,
            String paymentIntentId,
            UUID sagaId,
            PaymentWebhookEventType eventType,
            String providerReference,
            String failureReason,
            Instant occurredAt
    ) {
        Map<String, Object> canonical = new LinkedHashMap<>();
        canonical.put("eventId", eventId);
        canonical.put("eventType", eventType.name());
        canonical.put("failureReason", failureReason);
        canonical.put("occurredAt", occurredAt == null ? null : occurredAt.toString());
        canonical.put("paymentIntentId", paymentIntentId);
        canonical.put("providerReference", providerReference);
        canonical.put("sagaId", sagaId == null ? null : sagaId.toString());
        canonical.put("tenantId", tenantId.toString());
        return requestHasher.sha256Hex(canonical);
    }

    private SagaResponse toSagaResponse(
            SagaInstanceRow saga,
            ReservationRow reservation,
            List<SeatSummary> seats,
            List<SagaStepResponse> steps
    ) {
        return new SagaResponse(
                saga.id(),
                saga.tenantId(),
                saga.sagaType(),
                saga.correlationId(),
                saga.paymentIntentId(),
                reservation.id(),
                reservation.holdToken(),
                saga.status(),
                saga.currentStep(),
                reservation.status(),
                reservation.quantity(),
                reservation.totalPriceCents(),
                reservation.currency(),
                saga.paymentDeadlineAt(),
                saga.lastError(),
                saga.retryCount(),
                seats,
                steps,
                saga.startedAt(),
                saga.completedAt(),
                saga.updatedAt()
        );
    }

    private String serializeJson(Object value) {
        try {
            return objectMapper.writeValueAsString(value);
        } catch (JsonProcessingException ex) {
            throw new IllegalStateException("Failed to serialize saga response", ex);
        }
    }

    private <T> T deserializeJson(String json, Class<T> type) {
        try {
            return objectMapper.readValue(json, type);
        } catch (JsonProcessingException ex) {
            throw new IllegalStateException("Failed to deserialize stored idempotency response", ex);
        }
    }

    record PostCommitRedisSync(
            UUID tenantId,
            UUID holdToken,
            UUID tierId,
            TierStockUpdate tierStock,
            List<UUID> seatIds
    ) {
    }

    record CompensationOutcome(
            SagaInstanceRow saga,
            ReservationRow reservation,
            PostCommitRedisSync postCommitSync
    ) {
    }

    private record CheckoutTxOutcome(
            SagaOperationResult<SagaResponse> result,
            UUID holdTokenToEvict
    ) {
    }

    private record WebhookTxOutcome(
            SagaOperationResult<PaymentWebhookResponse> result,
            PostCommitRedisSync postCommitSync
    ) {
    }

    private record WebhookDispatchResult(
            SagaInstanceRow saga,
            ReservationRow reservation,
            WebhookProcessingOutcome outcome,
            String detail,
            PostCommitRedisSync postCommitSync
    ) {
    }
}
