package com.kharshavardhan.ticketdrop.saga;

import static org.assertj.core.api.Assertions.assertThat;

import com.kharshavardhan.ticketdrop.api.ApiErrorCode;
import com.kharshavardhan.ticketdrop.api.ApiErrorResponse;
import com.kharshavardhan.ticketdrop.hold.CreateHoldRequest;
import com.kharshavardhan.ticketdrop.hold.HoldRedisGuard;
import com.kharshavardhan.ticketdrop.hold.HoldResponse;
import com.kharshavardhan.ticketdrop.hold.HoldStatus;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.TestPropertySource;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@TestPropertySource(properties = {
    "ticketdrop.sweeper.enabled=false",
    "ticketdrop.saga.recovery-enabled=false"
})
class CheckoutSagaLifecycleIT {

    @Autowired
    private TestRestTemplate restTemplate;

    @Autowired
    private JdbcTemplate jdbcTemplate;

    @Autowired
    private StringRedisTemplate redisTemplate;

    @Autowired
    private HoldRedisGuard redisGuard;

    @Autowired
    private SagaRecoverySweeper recoverySweeper;

    private UUID tenantId;
    private UUID eventId;
    private UUID dropId;
    private UUID tierId;
    private List<UUID> seatIds;

    @BeforeEach
    void setUp() {
        tenantId = UUID.randomUUID();
        eventId = UUID.randomUUID();
        dropId = UUID.randomUUID();
        tierId = UUID.randomUUID();

        String suffix = tenantId.toString().substring(0, 8);
        jdbcTemplate.update(
                "INSERT INTO tenants (id, slug, name, status, rate_limit_rps) VALUES (?, ?, ?, 'ACTIVE', 1000)",
                tenantId,
                "saga-it-" + suffix,
                "Saga IT Tenant " + suffix
        );
        jdbcTemplate.update(
                "INSERT INTO events (id, tenant_id, code, title, venue, starts_at, ends_at, status) "
                        + "VALUES (?, ?, ?, 'Saga Concert', 'Saga Arena', "
                        + "NOW() + INTERVAL '10 days', NOW() + INTERVAL '10 days 4 hours', 'PUBLISHED')",
                eventId,
                tenantId,
                "SAGA-EVT-" + suffix
        );
        jdbcTemplate.update(
                "INSERT INTO drops (id, tenant_id, event_id, code, name, drop_type, status, "
                        + "opens_at, closes_at, hold_ttl_seconds, max_tickets_per_customer) "
                        + "VALUES (?, ?, ?, ?, 'Saga Drop', 'INITIAL_DROP', 'LIVE', "
                        + "NOW() - INTERVAL '1 hour', NOW() + INTERVAL '1 day', 300, 5)",
                dropId,
                tenantId,
                eventId,
                "SAGA-DROP-" + suffix
        );
        jdbcTemplate.update(
                "INSERT INTO ticket_tiers (id, tenant_id, drop_id, code, name, price_cents, currency, "
                        + "total_capacity, available_quantity, held_quantity, sold_quantity, seating_mode) "
                        + "VALUES (?, ?, ?, 'VIP', 'VIP Assigned', 20000, 'USD', 5, 5, 0, 0, 'ASSIGNED')",
                tierId,
                tenantId,
                dropId
        );
        jdbcTemplate.update(
                "INSERT INTO seat_inventory (tenant_id, tier_id, section, row_label, seat_number, status) "
                        + "SELECT ?, ?, 'VIP', 'A', lpad(gs::text, 2, '0'), 'AVAILABLE' "
                        + "FROM generate_series(1, 5) AS gs",
                tenantId,
                tierId
        );
        seatIds = jdbcTemplate.queryForList(
                "SELECT id FROM seat_inventory WHERE tenant_id = ? AND tier_id = ? ORDER BY seat_number ASC",
                UUID.class,
                tenantId,
                tierId
        );
    }

    @AfterEach
    void tearDown() {
        redisTemplate.delete(redisGuard.tierStateKey(tierId));
        if (seatIds != null) {
            seatIds.forEach(seatId -> redisTemplate.delete(redisGuard.seatHoldKey(seatId)));
        }
        List<UUID> tokens = jdbcTemplate.queryForList(
                "SELECT hold_token FROM reservations WHERE tenant_id = ?",
                UUID.class,
                tenantId
        );
        tokens.forEach(token -> redisTemplate.delete(redisGuard.holdCacheKey(tenantId, token)));
        redisTemplate.delete("ticketdrop:saga-recovery:lease");

        jdbcTemplate.update("DELETE FROM outbox_events WHERE tenant_id = ?", tenantId);
        jdbcTemplate.update("DELETE FROM idempotency_keys WHERE tenant_id = ?", tenantId);
        jdbcTemplate.update("DELETE FROM saga_steps WHERE tenant_id = ?", tenantId);
        jdbcTemplate.update("DELETE FROM saga_instances WHERE tenant_id = ?", tenantId);
        jdbcTemplate.update("DELETE FROM seat_inventory WHERE tenant_id = ?", tenantId);
        jdbcTemplate.update("DELETE FROM reservations WHERE tenant_id = ?", tenantId);
        jdbcTemplate.update("DELETE FROM ticket_tiers WHERE tenant_id = ?", tenantId);
        jdbcTemplate.update("DELETE FROM drops WHERE tenant_id = ?", tenantId);
        jdbcTemplate.update("DELETE FROM events WHERE tenant_id = ?", tenantId);
        jdbcTemplate.update("DELETE FROM tenants WHERE id = ?", tenantId);
    }

    @Test
    void happyPathCheckoutAndSettlementTransitionsSeatsHeldToSoldWithStrictIdempotency() {
        HoldResponse hold = createHold("hold-happy-1", "cust-1", 2, 120);
        assertTierCounts(3, 2, 0);

        // 1. Initiate checkout
        CreateCheckoutRequest checkoutReq = new CreateCheckoutRequest(hold.holdToken(), "pm_card_4242", 120);
        ResponseEntity<SagaResponse> checkoutResp = postCheckout("chk-happy-1", checkoutReq, SagaResponse.class);
        assertThat(checkoutResp.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        SagaResponse saga = checkoutResp.getBody();
        assertThat(saga).isNotNull();
        assertThat(saga.status()).isEqualTo(SagaStatus.IN_PROGRESS);
        assertThat(saga.reservationStatus()).isEqualTo(HoldStatus.PAYMENT_PENDING);
        assertThat(saga.paymentIntentId()).startsWith("pi_");
        assertThat(saga.steps()).hasSize(4);
        assertThat(saga.steps().get(0).status()).isEqualTo(SagaStepStatus.SUCCEEDED);
        assertThat(saga.steps().get(1).status()).isEqualTo(SagaStepStatus.SUCCEEDED);
        assertThat(saga.steps().get(2).status()).isEqualTo(SagaStepStatus.RUNNING);
        assertThat(saga.steps().get(3).status()).isEqualTo(SagaStepStatus.PENDING);
        assertThat(countOutbox("CheckoutInitiated")).isEqualTo(1);

        // 2. Checkout replay & mismatch (zero writes)
        ResponseEntity<SagaResponse> replayCheckout = postCheckout("chk-happy-1", checkoutReq, SagaResponse.class);
        assertThat(replayCheckout.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        assertThat(replayCheckout.getHeaders().getFirst("X-Idempotency-Replayed")).isEqualTo("true");
        assertThat(replayCheckout.getBody().sagaId()).isEqualTo(saga.sagaId());

        int sagasBeforeMismatch = countSagas();
        int outboxBeforeMismatch = countAllOutbox();
        ResponseEntity<ApiErrorResponse> mismatchCheckout = postCheckout(
                "chk-happy-1",
                new CreateCheckoutRequest(hold.holdToken(), "pm_different_card", 120),
                ApiErrorResponse.class
        );
        assertThat(mismatchCheckout.getStatusCode()).isEqualTo(HttpStatus.CONFLICT);
        assertThat(mismatchCheckout.getBody().code()).isEqualTo(ApiErrorCode.IDEMPOTENCY_KEY_CONFLICT);
        assertThat(countSagas()).isEqualTo(sagasBeforeMismatch);
        assertThat(countAllOutbox()).isEqualTo(outboxBeforeMismatch);

        // 3. Payment settlement webhook -> HELD -> SOLD
        PaymentWebhookRequest settleReq = new PaymentWebhookRequest(
                "evt_settle_1",
                saga.paymentIntentId(),
                null,
                PaymentWebhookEventType.PAYMENT_SUCCEEDED,
                "ch_live_999",
                null,
                Instant.now()
        );
        ResponseEntity<PaymentWebhookResponse> settleResp = postWebhook(
                "wh-settle-1",
                settleReq,
                PaymentWebhookResponse.class
        );
        assertThat(settleResp.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(settleResp.getBody()).isNotNull();
        assertThat(settleResp.getBody().outcome()).isEqualTo(WebhookProcessingOutcome.CONFIRMED);
        assertThat(settleResp.getBody().saga().status()).isEqualTo(SagaStatus.COMPLETED);
        assertThat(settleResp.getBody().saga().reservationStatus()).isEqualTo(HoldStatus.CONFIRMED);
        assertThat(settleResp.getBody().saga().completedAt()).isNotNull();
        assertThat(settleResp.getBody().saga().steps())
                .extracting(SagaStepResponse::status)
                .containsExactly(
                        SagaStepStatus.SUCCEEDED,
                        SagaStepStatus.SUCCEEDED,
                        SagaStepStatus.SUCCEEDED,
                        SagaStepStatus.SUCCEEDED
                );

        // Verify PostgreSQL tier & seat states
        assertTierCounts(3, 0, 2);
        Integer soldSeats = jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM seat_inventory "
                        + "WHERE tenant_id = ? AND current_reservation_id = ? "
                        + "AND status = 'SOLD' AND hold_expires_at IS NULL",
                Integer.class,
                tenantId,
                hold.reservationId()
        );
        assertThat(soldSeats).isEqualTo(2);
        assertThat(countOutbox("CheckoutConfirmed")).isEqualTo(1);

        // 4. GET /v1/sagas/{saga_id}
        ResponseEntity<SagaResponse> inspected = getSaga(saga.sagaId());
        assertThat(inspected.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(inspected.getBody().status()).isEqualTo(SagaStatus.COMPLETED);
        assertThat(inspected.getBody().seats()).hasSize(2);

        // 5. Webhook idempotency replay & mismatch (zero writes)
        ResponseEntity<PaymentWebhookResponse> replayWh = postWebhook(
                "wh-settle-1",
                settleReq,
                PaymentWebhookResponse.class
        );
        assertThat(replayWh.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(replayWh.getHeaders().getFirst("X-Idempotency-Replayed")).isEqualTo("true");

        int outboxBeforeWhMismatch = countAllOutbox();
        ResponseEntity<ApiErrorResponse> mismatchWh = postWebhook(
                "wh-settle-1",
                new PaymentWebhookRequest(
                        "evt_settle_1",
                        saga.paymentIntentId(),
                        null,
                        PaymentWebhookEventType.PAYMENT_FAILED,
                        "ch_live_999",
                        "tampered",
                        settleReq.occurredAt()
                ),
                ApiErrorResponse.class
        );
        assertThat(mismatchWh.getStatusCode()).isEqualTo(HttpStatus.CONFLICT);
        assertThat(mismatchWh.getBody().code()).isEqualTo(ApiErrorCode.IDEMPOTENCY_KEY_CONFLICT);
        assertThat(countAllOutbox()).isEqualTo(outboxBeforeWhMismatch);
    }

    @Test
    void paymentDeclineCompensatesHoldRestoresInventoryAndEmitsOutboxEvent() {
        HoldResponse hold = createHold("hold-decline-1", "cust-decline", 3, 120);
        assertTierCounts(2, 3, 0);

        SagaResponse saga = postCheckout(
                "chk-decline-1",
                new CreateCheckoutRequest(hold.holdToken(), "pm_card_decline", 120),
                SagaResponse.class
        ).getBody();
        assertThat(saga).isNotNull();

        ResponseEntity<PaymentWebhookResponse> failedResp = postWebhook(
                "wh-decline-1",
                new PaymentWebhookRequest(
                        "evt_fail_1",
                        saga.paymentIntentId(),
                        null,
                        PaymentWebhookEventType.PAYMENT_FAILED,
                        "ch_fail_1",
                        "Insufficient funds",
                        Instant.now()
                ),
                PaymentWebhookResponse.class
        );
        assertThat(failedResp.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(failedResp.getBody().outcome()).isEqualTo(WebhookProcessingOutcome.COMPENSATED);
        assertThat(failedResp.getBody().saga().status()).isEqualTo(SagaStatus.COMPENSATED);
        assertThat(failedResp.getBody().saga().reservationStatus()).isEqualTo(HoldStatus.CANCELLED);
        assertThat(failedResp.getBody().saga().lastError()).isEqualTo("Insufficient funds");
        assertThat(failedResp.getBody().saga().steps())
                .extracting(SagaStepResponse::status)
                .containsExactly(
                        SagaStepStatus.COMPENSATED,
                        SagaStepStatus.COMPENSATED,
                        SagaStepStatus.FAILED,
                        SagaStepStatus.SKIPPED
                );
        assertThat(failedResp.getBody().saga().steps().get(0).compensatedAt()).isNotNull();
        assertThat(failedResp.getBody().saga().steps().get(1).compensatedAt()).isNotNull();

        assertTierCounts(5, 0, 0);
        Integer availSeats = jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM seat_inventory "
                        + "WHERE tenant_id = ? AND status = 'AVAILABLE' AND current_reservation_id IS NULL",
                Integer.class,
                tenantId
        );
        assertThat(availSeats).isEqualTo(5);
        assertThat(countOutbox("CheckoutCompensated")).isEqualTo(1);

        // Newly restored seats are immediately claimable (Redis fast-path synced!)
        HoldResponse reacquired = createHold("hold-reacquire-all", "cust-new", 5, 120);
        assertThat(reacquired.seats()).hasSize(5);
        assertTierCounts(0, 5, 0);
    }

    @Test
    void handlesOutOfOrderWebhooksSafelyInBothDirections() {
        // Case A: PAYMENT_SUCCEEDED arrives before PAYMENT_AUTHORIZED and before stale PAYMENT_FAILED
        HoldResponse holdA = createHold("hold-ooo-a", "cust-ooo-a", 2, 120);
        SagaResponse sagaA = postCheckout(
                "chk-ooo-a",
                new CreateCheckoutRequest(holdA.holdToken(), "pm_card_a", 120),
                SagaResponse.class
        ).getBody();

        ResponseEntity<PaymentWebhookResponse> settled = postWebhook(
                "wh-ooo-a-settle",
                new PaymentWebhookRequest("evt_a_1", sagaA.paymentIntentId(), null,
                        PaymentWebhookEventType.PAYMENT_SUCCEEDED, "ch_a", null, Instant.now()),
                PaymentWebhookResponse.class
        );
        assertThat(settled.getBody().outcome()).isEqualTo(WebhookProcessingOutcome.CONFIRMED);

        ResponseEntity<PaymentWebhookResponse> lateAuth = postWebhook(
                "wh-ooo-a-auth",
                new PaymentWebhookRequest("evt_a_2", sagaA.paymentIntentId(), null,
                        PaymentWebhookEventType.PAYMENT_AUTHORIZED, "ch_a", null, Instant.now()),
                PaymentWebhookResponse.class
        );
        assertThat(lateAuth.getBody().outcome()).isEqualTo(WebhookProcessingOutcome.OUT_OF_ORDER_IGNORED);
        assertThat(lateAuth.getBody().saga().status()).isEqualTo(SagaStatus.COMPLETED);

        ResponseEntity<PaymentWebhookResponse> lateFail = postWebhook(
                "wh-ooo-a-fail",
                new PaymentWebhookRequest("evt_a_3", sagaA.paymentIntentId(), null,
                        PaymentWebhookEventType.PAYMENT_FAILED, "ch_a", "stale decline", Instant.now()),
                PaymentWebhookResponse.class
        );
        assertThat(lateFail.getBody().outcome()).isEqualTo(WebhookProcessingOutcome.OUT_OF_ORDER_IGNORED);
        assertThat(lateFail.getBody().saga().status()).isEqualTo(SagaStatus.COMPLETED);
        assertThat(countOutbox("OutOfOrderPaymentWebhookObserved")).isEqualTo(1);
        assertTierCounts(3, 0, 2);

        // Case B: PAYMENT_TIMED_OUT compensates first, another buyer takes seats, THEN late PAYMENT_SUCCEEDED arrives
        HoldResponse holdB = createHold("hold-ooo-b", "cust-ooo-b", 3, 120);
        SagaResponse sagaB = postCheckout(
                "chk-ooo-b",
                new CreateCheckoutRequest(holdB.holdToken(), "pm_card_b", 120),
                SagaResponse.class
        ).getBody();

        ResponseEntity<PaymentWebhookResponse> timedOut = postWebhook(
                "wh-ooo-b-timeout",
                new PaymentWebhookRequest("evt_b_1", sagaB.paymentIntentId(), null,
                        PaymentWebhookEventType.PAYMENT_TIMED_OUT, null, "gateway timeout", Instant.now()),
                PaymentWebhookResponse.class
        );
        assertThat(timedOut.getBody().outcome()).isEqualTo(WebhookProcessingOutcome.COMPENSATED);
        assertTierCounts(3, 0, 2);

        // Another buyer grabs all 3 freed seats
        HoldResponse otherBuyer = createHold("hold-ooo-other", "cust-other", 3, 120);
        assertThat(otherBuyer.seats()).hasSize(3);
        assertTierCounts(0, 3, 2);

        // Late PAYMENT_SUCCEEDED for sagaB must NEVER steal otherBuyer's seats -> requests refund via outbox!
        ResponseEntity<PaymentWebhookResponse> lateSuccess = postWebhook(
                "wh-ooo-b-late-success",
                new PaymentWebhookRequest("evt_b_2", sagaB.paymentIntentId(), null,
                        PaymentWebhookEventType.PAYMENT_SUCCEEDED, "ch_late_b", null, Instant.now()),
                PaymentWebhookResponse.class
        );
        assertThat(lateSuccess.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(lateSuccess.getBody().outcome())
                .isEqualTo(WebhookProcessingOutcome.LATE_SETTLEMENT_REFUND_REQUESTED);
        assertThat(lateSuccess.getBody().saga().status()).isEqualTo(SagaStatus.COMPENSATED);
        assertThat(countOutbox("LatePaymentRefundRequired")).isEqualTo(1);
        assertTierCounts(0, 3, 2);
    }

    @Test
    void recoverySweeperRespectsLeaseCompensatesTimedOutAndCrashedSagas() throws Exception {
        // 1. Timed-out checkout (paymentTimeoutSeconds = 1)
        HoldResponse holdTimeout = createHold("hold-rec-1", "cust-rec-1", 2, 120);
        SagaResponse timedOutSaga = postCheckout(
                "chk-rec-1",
                new CreateCheckoutRequest(holdTimeout.holdToken(), "pm_timeout", 1),
                SagaResponse.class
        ).getBody();

        // 2. Simulated crash mid-compensation (status = COMPENSATING, completed_at = NULL)
        HoldResponse holdCrashed = createHold("hold-rec-2", "cust-rec-2", 2, 120);
        SagaResponse crashedSaga = postCheckout(
                "chk-rec-2",
                new CreateCheckoutRequest(holdCrashed.holdToken(), "pm_crash", 300),
                SagaResponse.class
        ).getBody();
        jdbcTemplate.update(
                "UPDATE saga_instances SET status = 'COMPENSATING', completed_at = NULL WHERE id = ?",
                crashedSaga.sagaId()
        );
        assertTierCounts(1, 4, 0);

        Thread.sleep(1300L);

        // Simulate competing lease held by another instance -> recovery must skip
        redisTemplate.opsForValue().set("ticketdrop:saga-recovery:lease", "other-worker", Duration.ofSeconds(10));
        SagaRecoveryResult skipped = recoverySweeper.recoverStalledOrTimedOutSagas();
        assertThat(skipped.leaseAcquired()).isFalse();
        assertThat(skipped.sagasCompensated()).isZero();
        assertTierCounts(1, 4, 0);

        // Release lease and run recovery -> both sagas compensated cleanly
        redisTemplate.delete("ticketdrop:saga-recovery:lease");
        SagaRecoveryResult recovered = recoverySweeper.recoverStalledOrTimedOutSagas();
        assertThat(recovered.leaseAcquired()).isTrue();
        assertThat(recovered.sagasCompensated()).isGreaterThanOrEqualTo(2);

        SagaResponse inspectedTimeout = getSaga(timedOutSaga.sagaId()).getBody();
        SagaResponse inspectedCrashed = getSaga(crashedSaga.sagaId()).getBody();
        assertThat(inspectedTimeout.status()).isEqualTo(SagaStatus.COMPENSATED);
        assertThat(inspectedTimeout.reservationStatus()).isEqualTo(HoldStatus.EXPIRED);
        assertThat(inspectedTimeout.retryCount()).isEqualTo(1);
        assertThat(inspectedCrashed.status()).isEqualTo(SagaStatus.COMPENSATED);
        assertThat(inspectedCrashed.reservationStatus()).isEqualTo(HoldStatus.CANCELLED);
        assertThat(inspectedCrashed.retryCount()).isEqualTo(1);

        assertTierCounts(5, 0, 0);
        assertThat(countOutbox("CheckoutCompensated")).isEqualTo(2);

        // Running recovery a second time is a no-op (zero double restoration)
        SagaRecoveryResult secondRun = recoverySweeper.recoverStalledOrTimedOutSagas();
        assertThat(secondRun.sagasCompensated()).isZero();
        assertTierCounts(5, 0, 0);
        assertThat(countOutbox("CheckoutCompensated")).isEqualTo(2);
    }

    private HoldResponse createHold(String idemKey, String customerId, int qty, int ttl) {
        HttpHeaders headers = new HttpHeaders();
        headers.setContentType(MediaType.APPLICATION_JSON);
        headers.set("X-Tenant-Id", tenantId.toString());
        headers.set("Idempotency-Key", idemKey);
        ResponseEntity<HoldResponse> resp = restTemplate.exchange(
                "/v1/holds",
                HttpMethod.POST,
                new HttpEntity<>(new CreateHoldRequest(dropId, tierId, customerId, qty, null, ttl), headers),
                HoldResponse.class
        );
        assertThat(resp.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        return resp.getBody();
    }

    private <T> ResponseEntity<T> postCheckout(String idemKey, CreateCheckoutRequest req, Class<T> type) {
        HttpHeaders headers = new HttpHeaders();
        headers.setContentType(MediaType.APPLICATION_JSON);
        headers.set("X-Tenant-Id", tenantId.toString());
        headers.set("Idempotency-Key", idemKey);
        return restTemplate.exchange("/v1/checkouts", HttpMethod.POST, new HttpEntity<>(req, headers), type);
    }

    private <T> ResponseEntity<T> postWebhook(String idemKey, PaymentWebhookRequest req, Class<T> type) {
        HttpHeaders headers = new HttpHeaders();
        headers.setContentType(MediaType.APPLICATION_JSON);
        headers.set("X-Tenant-Id", tenantId.toString());
        headers.set("Idempotency-Key", idemKey);
        return restTemplate.exchange("/v1/webhooks/payments", HttpMethod.POST, new HttpEntity<>(req, headers), type);
    }

    private ResponseEntity<SagaResponse> getSaga(UUID sagaId) {
        HttpHeaders headers = new HttpHeaders();
        headers.set("X-Tenant-Id", tenantId.toString());
        return restTemplate.exchange(
                "/v1/sagas/" + sagaId,
                HttpMethod.GET,
                new HttpEntity<>(headers),
                SagaResponse.class
        );
    }

    private void assertTierCounts(int avail, int held, int sold) {
        var row = jdbcTemplate.queryForMap(
                "SELECT available_quantity, held_quantity, sold_quantity FROM ticket_tiers WHERE id = ?",
                tierId
        );
        assertThat(((Number) row.get("available_quantity")).intValue()).isEqualTo(avail);
        assertThat(((Number) row.get("held_quantity")).intValue()).isEqualTo(held);
        assertThat(((Number) row.get("sold_quantity")).intValue()).isEqualTo(sold);
    }

    private int countSagas() {
        Integer count = jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM saga_instances WHERE tenant_id = ?",
                Integer.class,
                tenantId
        );
        return count == null ? 0 : count;
    }

    private int countAllOutbox() {
        Integer count = jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM outbox_events WHERE tenant_id = ?",
                Integer.class,
                tenantId
        );
        return count == null ? 0 : count;
    }

    private int countOutbox(String eventType) {
        Integer count = jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM outbox_events WHERE tenant_id = ? AND event_type = ?",
                Integer.class,
                tenantId,
                eventType
        );
        return count == null ? 0 : count;
    }
}
