package com.kharshavardhan.ticketdrop.saga;

import static org.assertj.core.api.Assertions.assertThat;

import com.kharshavardhan.ticketdrop.api.ApiErrorCode;
import com.kharshavardhan.ticketdrop.api.ApiException;
import com.kharshavardhan.ticketdrop.hold.CreateHoldRequest;
import com.kharshavardhan.ticketdrop.hold.HoldOperationResult;
import com.kharshavardhan.ticketdrop.hold.HoldRedisGuard;
import com.kharshavardhan.ticketdrop.hold.HoldService;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.TestPropertySource;

@SpringBootTest
@TestPropertySource(properties = {
    "ticketdrop.sweeper.enabled=false",
    "ticketdrop.saga.recovery-enabled=false"
})
class CheckoutSagaFaultConcurrencyIT {

    @Autowired
    private HoldService holdService;

    @Autowired
    private CheckoutSagaService checkoutSagaService;

    @Autowired
    private SagaRecoverySweeper recoverySweeper;

    @Autowired
    private HoldRedisGuard redisGuard;

    @Autowired
    private StringRedisTemplate redisTemplate;

    @Autowired
    private JdbcTemplate jdbcTemplate;

    private UUID tenantId;
    private UUID eventId;
    private UUID dropId;
    private final List<UUID> createdTierIds = new ArrayList<>();

    @BeforeEach
    void setUp() {
        tenantId = UUID.randomUUID();
        eventId = UUID.randomUUID();
        dropId = UUID.randomUUID();
        createdTierIds.clear();

        String suffix = tenantId.toString().substring(0, 8);
        jdbcTemplate.update(
                "INSERT INTO tenants (id, slug, name, status, rate_limit_rps) VALUES (?, ?, ?, 'ACTIVE', 5000)",
                tenantId,
                "saga-stress-" + suffix,
                "Saga Stress " + suffix
        );
        jdbcTemplate.update(
                "INSERT INTO events (id, tenant_id, code, title, venue, starts_at, ends_at, status) "
                        + "VALUES (?, ?, ?, 'Saga Stress Event', 'Dome', "
                        + "NOW() + INTERVAL '5 days', NOW() + INTERVAL '5 days 3 hours', 'PUBLISHED')",
                eventId,
                tenantId,
                "SS-EVT-" + suffix
        );
        jdbcTemplate.update(
                "INSERT INTO drops (id, tenant_id, event_id, code, name, drop_type, status, "
                        + "opens_at, closes_at, hold_ttl_seconds, max_tickets_per_customer) "
                        + "VALUES (?, ?, ?, ?, 'Saga Stress Drop', 'INITIAL_DROP', 'LIVE', "
                        + "NOW() - INTERVAL '1 hour', NOW() + INTERVAL '1 day', 300, 4)",
                dropId,
                tenantId,
                eventId,
                "SS-DROP-" + suffix
        );
    }

    @AfterEach
    void tearDown() {
        for (UUID tierId : createdTierIds) {
            redisTemplate.delete(redisGuard.tierStateKey(tierId));
            List<UUID> seats = jdbcTemplate.queryForList(
                    "SELECT id FROM seat_inventory WHERE tenant_id = ? AND tier_id = ?",
                    UUID.class,
                    tenantId,
                    tierId
            );
            seats.forEach(seatId -> redisTemplate.delete(redisGuard.seatHoldKey(seatId)));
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
    void duplicateWebhookStormAcrossSameAndDistinctIdempotencyKeysSettlesExactlyOnce() throws Exception {
        UUID tierId = createAssignedTier("DUP-WH", 10);
        HoldOperationResult hold = holdService.acquireHold(
                tenantId,
                "dup-wh-hold",
                new CreateHoldRequest(dropId, tierId, "cust-storm", 2, null, 180)
        );
        SagaOperationResult<SagaResponse> checkout = checkoutSagaService.initiateCheckout(
                tenantId,
                "dup-wh-chk",
                new CreateCheckoutRequest(hold.body().holdToken(), "pm_storm", 180)
        );
        String paymentIntentId = checkout.body().paymentIntentId();

        int totalThreads = 30;
        ExecutorService pool = Executors.newFixedThreadPool(totalThreads);
        CountDownLatch startGate = new CountDownLatch(1);
        AtomicInteger freshConfirmed = new AtomicInteger();
        AtomicInteger replayedConfirmed = new AtomicInteger();
        AtomicInteger duplicateIgnored = new AtomicInteger();
        List<Throwable> errors = Collections.synchronizedList(new ArrayList<>());

        Instant sharedOccurredAt = Instant.parse("2026-12-28T07:45:00Z");
        List<Future<?>> futures = new ArrayList<>();
        for (int i = 0; i < totalThreads; i++) {
            final int idx = i;
            // First 15 threads share the exact same Idempotency-Key; next 15 use distinct keys (provider retries)
            final String idemKey = idx < 15 ? "shared-wh-key" : "distinct-wh-key-" + idx;
            final String eventIdVal = idx < 15 ? "evt_shared" : "evt_distinct_" + idx;
            futures.add(pool.submit(() -> {
                try {
                    startGate.await();
                    SagaOperationResult<PaymentWebhookResponse> res = checkoutSagaService.handlePaymentWebhook(
                            tenantId,
                            idemKey,
                            new PaymentWebhookRequest(
                                    eventIdVal,
                                    paymentIntentId,
                                    null,
                                    PaymentWebhookEventType.PAYMENT_SUCCEEDED,
                                    "ch_storm",
                                    null,
                                    sharedOccurredAt
                            )
                    );
                    assertThat(res.httpStatus()).isEqualTo(200);
                    if (res.replayed()) {
                        replayedConfirmed.incrementAndGet();
                    } else if (res.body().outcome() == WebhookProcessingOutcome.CONFIRMED) {
                        freshConfirmed.incrementAndGet();
                    } else if (res.body().outcome() == WebhookProcessingOutcome.DUPLICATE_IGNORED) {
                        duplicateIgnored.incrementAndGet();
                    } else {
                        errors.add(new AssertionError("Unexpected outcome: " + res.body().outcome()));
                    }
                } catch (Throwable t) {
                    errors.add(t);
                }
            }));
        }

        startGate.countDown();
        for (Future<?> f : futures) {
            f.get(30, TimeUnit.SECONDS);
        }
        pool.shutdownNow();

        assertThat(errors).isEmpty();
        assertThat(freshConfirmed.get()).isEqualTo(1);
        assertThat(freshConfirmed.get() + replayedConfirmed.get() + duplicateIgnored.get()).isEqualTo(totalThreads);

        assertStrictInventoryInvariants(tierId, 10);
        Integer soldCount = jdbcTemplate.queryForObject(
                "SELECT sold_quantity FROM ticket_tiers WHERE id = ?",
                Integer.class,
                tierId
        );
        assertThat(soldCount).isEqualTo(2);

        Integer confirmedOutbox = jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM outbox_events WHERE tenant_id = ? AND event_type = 'CheckoutConfirmed'",
                Integer.class,
                tenantId
        );
        assertThat(confirmedOutbox).isEqualTo(1);
    }

    @Test
    void conflictingWebhooksRecoverySweeperAndRacingBuyersPreserveStrictInventoryConservation() throws Exception {
        int totalSeats = 10;
        UUID tierId = createAssignedTier("FAULT-RACE", totalSeats);

        List<SagaResponse> sagas = new ArrayList<>();
        for (int i = 0; i < totalSeats; i++) {
            HoldOperationResult hold = holdService.acquireHold(
                    tenantId,
                    "fr-hold-" + i,
                    new CreateHoldRequest(dropId, tierId, "orig-cust-" + i, 1, null, 120)
            );
            SagaOperationResult<SagaResponse> chk = checkoutSagaService.initiateCheckout(
                    tenantId,
                    "fr-chk-" + i,
                    new CreateCheckoutRequest(hold.body().holdToken(), "pm_race_" + i, 1)
            );
            sagas.add(chk.body());
        }

        // Wait right to the 1s payment deadline so webhooks and recovery sweeper collide directly
        Thread.sleep(1150L);

        ExecutorService pool = Executors.newFixedThreadPool(36);
        CountDownLatch startGate = new CountDownLatch(1);
        List<Throwable> unexpectedErrors = Collections.synchronizedList(new ArrayList<>());
        List<Future<?>> futures = new ArrayList<>();

        // 10 PAYMENT_SUCCEEDED webhooks racing against 10 PAYMENT_FAILED webhooks
        for (int i = 0; i < sagas.size(); i++) {
            final SagaResponse saga = sagas.get(i);
            final int idx = i;
            futures.add(pool.submit(() -> {
                try {
                    startGate.await();
                    checkoutSagaService.handlePaymentWebhook(
                            tenantId,
                            "race-succ-" + idx,
                            new PaymentWebhookRequest(
                                    "evt_succ_" + idx,
                                    saga.paymentIntentId(),
                                    null,
                                    PaymentWebhookEventType.PAYMENT_SUCCEEDED,
                                    "ch_succ_" + idx,
                                    null,
                                    Instant.now()
                            )
                    );
                } catch (Throwable t) {
                    unexpectedErrors.add(t);
                }
            }));

            futures.add(pool.submit(() -> {
                try {
                    startGate.await();
                    checkoutSagaService.handlePaymentWebhook(
                            tenantId,
                            "race-fail-" + idx,
                            new PaymentWebhookRequest(
                                    "evt_fail_" + idx,
                                    saga.paymentIntentId(),
                                    null,
                                    PaymentWebhookEventType.PAYMENT_FAILED,
                                    "ch_fail_" + idx,
                                    "provider declined",
                                    Instant.now()
                            )
                    );
                } catch (Throwable t) {
                    unexpectedErrors.add(t);
                }
            }));
        }

        // 4 concurrent SagaRecoverySweeper workers racing with the webhooks
        for (int s = 0; s < 4; s++) {
            futures.add(pool.submit(() -> {
                try {
                    startGate.await();
                    for (int r = 0; r < 4; r++) {
                        recoverySweeper.recoverStalledOrTimedOutSagas();
                        Thread.sleep(20L);
                    }
                } catch (Throwable t) {
                    unexpectedErrors.add(t);
                }
            }));
        }

        // 20 new buyers trying to acquire any seats freed by compensated sagas
        for (int b = 0; b < 20; b++) {
            final int buyerIdx = b;
            futures.add(pool.submit(() -> {
                try {
                    startGate.await();
                    for (int attempt = 0; attempt < 3; attempt++) {
                        try {
                            holdService.acquireHold(
                                    tenantId,
                                    "new-buyer-" + buyerIdx + "-" + attempt,
                                    new CreateHoldRequest(dropId, tierId, "new-buyer-" + buyerIdx, 1, null, 120)
                            );
                            return;
                        } catch (ApiException ex) {
                            if (ex.getCode() == ApiErrorCode.INSUFFICIENT_INVENTORY) {
                                Thread.sleep(25L);
                            } else {
                                unexpectedErrors.add(ex);
                                return;
                            }
                        }
                    }
                } catch (Throwable t) {
                    unexpectedErrors.add(t);
                }
            }));
        }

        startGate.countDown();
        for (Future<?> f : futures) {
            f.get(30, TimeUnit.SECONDS);
        }
        pool.shutdownNow();

        recoverySweeper.recoverStalledOrTimedOutSagas();

        assertThat(unexpectedErrors).isEmpty();

        int completedCount = 0;
        int compensatedCount = 0;
        for (SagaResponse orig : sagas) {
            SagaResponse current = checkoutSagaService.getSaga(tenantId, orig.sagaId());
            assertThat(current.status()).isIn(SagaStatus.COMPLETED, SagaStatus.COMPENSATED);
            if (current.status() == SagaStatus.COMPLETED) {
                completedCount++;
                assertThat(current.reservationStatus().name()).isEqualTo("CONFIRMED");
                Integer confirmedEvt = jdbcTemplate.queryForObject(
                        "SELECT COUNT(*) FROM outbox_events "
                                + "WHERE aggregate_id = ? AND event_type = 'CheckoutConfirmed'",
                        Integer.class,
                        orig.sagaId()
                );
                assertThat(confirmedEvt).isEqualTo(1);
            } else {
                compensatedCount++;
                assertThat(current.reservationStatus().name()).isIn("CANCELLED", "EXPIRED");
                Integer compEvt = jdbcTemplate.queryForObject(
                        "SELECT COUNT(*) FROM outbox_events "
                                + "WHERE aggregate_id = ? AND event_type = 'CheckoutCompensated'",
                        Integer.class,
                        orig.sagaId()
                );
                assertThat(compEvt).isEqualTo(1);
                // Because a PAYMENT_SUCCEEDED webhook also fired for every saga, compensated ones must request refund
                Integer refundEvt = jdbcTemplate.queryForObject(
                        "SELECT COUNT(*) FROM outbox_events "
                                + "WHERE aggregate_id = ? AND event_type = 'LatePaymentRefundRequired'",
                        Integer.class,
                        orig.sagaId()
                );
                assertThat(refundEvt).isEqualTo(1);
            }
        }

        assertThat(completedCount + compensatedCount).isEqualTo(totalSeats);
        assertStrictInventoryInvariants(tierId, totalSeats);

        Integer soldQty = jdbcTemplate.queryForObject(
                "SELECT sold_quantity FROM ticket_tiers WHERE id = ?",
                Integer.class,
                tierId
        );
        assertThat(soldQty).isEqualTo(completedCount);
    }

    private UUID createAssignedTier(String code, int capacity) {
        UUID tierId = UUID.randomUUID();
        jdbcTemplate.update(
                "INSERT INTO ticket_tiers (id, tenant_id, drop_id, code, name, price_cents, currency, "
                        + "total_capacity, available_quantity, held_quantity, sold_quantity, seating_mode) "
                        + "VALUES (?, ?, ?, ?, ?, 18000, 'USD', ?, ?, 0, 0, 'ASSIGNED')",
                tierId,
                tenantId,
                dropId,
                code,
                "Tier " + code,
                capacity,
                capacity
        );
        jdbcTemplate.update(
                "INSERT INTO seat_inventory (tenant_id, tier_id, section, row_label, seat_number, status) "
                        + "SELECT ?, ?, 'SAGA', 'A', lpad(gs::text, 3, '0'), 'AVAILABLE' "
                        + "FROM generate_series(1, ?) AS gs",
                tenantId,
                tierId,
                capacity
        );
        createdTierIds.add(tierId);
        return tierId;
    }

    private void assertStrictInventoryInvariants(UUID tierId, int totalCapacity) {
        var tier = jdbcTemplate.queryForMap(
                "SELECT available_quantity, held_quantity, sold_quantity FROM ticket_tiers WHERE id = ?",
                tierId
        );
        int avail = ((Number) tier.get("available_quantity")).intValue();
        int held = ((Number) tier.get("held_quantity")).intValue();
        int sold = ((Number) tier.get("sold_quantity")).intValue();

        assertThat(avail).isGreaterThanOrEqualTo(0);
        assertThat(held).isGreaterThanOrEqualTo(0);
        assertThat(sold).isGreaterThanOrEqualTo(0);
        assertThat(avail + held + sold).isEqualTo(totalCapacity);

        Integer availSeats = jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM seat_inventory WHERE tier_id = ? AND status = 'AVAILABLE'",
                Integer.class,
                tierId
        );
        Integer heldSeats = jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM seat_inventory WHERE tier_id = ? AND status = 'HELD'",
                Integer.class,
                tierId
        );
        Integer soldSeats = jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM seat_inventory WHERE tier_id = ? AND status = 'SOLD'",
                Integer.class,
                tierId
        );

        assertThat(availSeats).isEqualTo(avail);
        assertThat(heldSeats).isEqualTo(held);
        assertThat(soldSeats).isEqualTo(sold);
    }
}
