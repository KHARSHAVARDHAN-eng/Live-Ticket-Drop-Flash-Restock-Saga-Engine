package com.kharshavardhan.ticketdrop.restock;

import static org.assertj.core.api.Assertions.assertThat;

import com.kharshavardhan.ticketdrop.api.ApiErrorCode;
import com.kharshavardhan.ticketdrop.api.ApiErrorResponse;
import com.kharshavardhan.ticketdrop.api.ApiException;
import com.kharshavardhan.ticketdrop.hold.CreateHoldRequest;
import com.kharshavardhan.ticketdrop.hold.HoldOperationResult;
import com.kharshavardhan.ticketdrop.hold.HoldRedisGuard;
import com.kharshavardhan.ticketdrop.hold.HoldResponse;
import com.kharshavardhan.ticketdrop.hold.HoldService;
import com.kharshavardhan.ticketdrop.saga.CheckoutSagaService;
import com.kharshavardhan.ticketdrop.saga.CreateCheckoutRequest;
import com.kharshavardhan.ticketdrop.saga.PaymentWebhookEventType;
import com.kharshavardhan.ticketdrop.saga.PaymentWebhookRequest;
import com.kharshavardhan.ticketdrop.saga.SagaOperationResult;
import com.kharshavardhan.ticketdrop.saga.SagaResponse;
import com.kharshavardhan.ticketdrop.saga.SagaStatus;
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
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.core.JdbcTemplate;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class FlashRestockAndConcurrencyIT {

    @Autowired
    private TestRestTemplate restTemplate;

    @Autowired
    private FlashRestockService flashRestockService;

    @Autowired
    private HoldService holdService;

    @Autowired
    private CheckoutSagaService checkoutSagaService;

    @Autowired
    private HoldRedisGuard redisGuard;

    @Autowired
    private StringRedisTemplate redisTemplate;

    @Autowired
    private JdbcTemplate jdbcTemplate;

    private UUID tenantId;
    private UUID eventId;
    private UUID liveDropId;
    private UUID scheduledDropId;
    private UUID assignedTierId;
    private UUID gaTierId;

    @BeforeEach
    void setUp() {
        tenantId = UUID.randomUUID();
        eventId = UUID.randomUUID();
        liveDropId = UUID.randomUUID();
        scheduledDropId = UUID.randomUUID();
        assignedTierId = UUID.randomUUID();
        gaTierId = UUID.randomUUID();

        String suffix = tenantId.toString().substring(0, 8);
        jdbcTemplate.update(
                "INSERT INTO tenants (id, slug, name, status, rate_limit_rps) VALUES (?, ?, ?, 'ACTIVE', 5000)",
                tenantId,
                "rs-it-" + suffix,
                "Restock IT " + suffix
        );
        jdbcTemplate.update(
                "INSERT INTO events (id, tenant_id, code, title, venue, starts_at, ends_at, status) "
                        + "VALUES (?, ?, ?, 'Restock Concert', 'Arena', "
                        + "NOW() + INTERVAL '10 days', NOW() + INTERVAL '10 days 4 hours', 'PUBLISHED')",
                eventId,
                tenantId,
                "RS-EVT-" + suffix
        );
        jdbcTemplate.update(
                "INSERT INTO drops (id, tenant_id, event_id, code, name, drop_type, status, "
                        + "opens_at, closes_at, hold_ttl_seconds, max_tickets_per_customer) "
                        + "VALUES (?, ?, ?, ?, 'Live Drop', 'INITIAL_DROP', 'LIVE', "
                        + "NOW() - INTERVAL '1 hour', NOW() + INTERVAL '1 day', 300, 10)",
                liveDropId,
                tenantId,
                eventId,
                "RS-LIVE-" + suffix
        );
        jdbcTemplate.update(
                "INSERT INTO drops (id, tenant_id, event_id, code, name, drop_type, status, "
                        + "opens_at, closes_at, hold_ttl_seconds, max_tickets_per_customer) "
                        + "VALUES (?, ?, ?, ?, 'Scheduled Restock Drop', 'FLASH_RESTOCK', 'SCHEDULED', "
                        + "NOW() + INTERVAL '2 hours', NOW() + INTERVAL '1 day', 300, 10)",
                scheduledDropId,
                tenantId,
                eventId,
                "RS-SCHED-" + suffix
        );
        jdbcTemplate.update(
                "INSERT INTO ticket_tiers (id, tenant_id, drop_id, code, name, price_cents, currency, "
                        + "total_capacity, available_quantity, held_quantity, sold_quantity, seating_mode) "
                        + "VALUES (?, ?, ?, 'VIP', 'VIP Assigned', 25000, 'USD', 5, 5, 0, 0, 'ASSIGNED')",
                assignedTierId,
                tenantId,
                liveDropId
        );
        jdbcTemplate.update(
                "INSERT INTO ticket_tiers (id, tenant_id, drop_id, code, name, price_cents, currency, "
                        + "total_capacity, available_quantity, held_quantity, sold_quantity, seating_mode) "
                        + "VALUES (?, ?, ?, 'GA', 'Floor GA', 9500, 'USD', 10, 10, 0, 0, 'GENERAL_ADMISSION')",
                gaTierId,
                tenantId,
                scheduledDropId
        );
        jdbcTemplate.update(
                "INSERT INTO seat_inventory (tenant_id, tier_id, section, row_label, seat_number, status) "
                        + "SELECT ?, ?, 'VIP', 'A', lpad(gs::text, 2, '0'), 'AVAILABLE' "
                        + "FROM generate_series(1, 5) AS gs",
                tenantId,
                assignedTierId
        );
    }

    @AfterEach
    void tearDown() {
        redisTemplate.delete(redisGuard.tierStateKey(assignedTierId));
        redisTemplate.delete(redisGuard.tierStateKey(gaTierId));
        List<UUID> seats = jdbcTemplate.queryForList(
                "SELECT id FROM seat_inventory WHERE tenant_id = ?",
                UUID.class,
                tenantId
        );
        seats.forEach(seatId -> redisTemplate.delete(redisGuard.seatHoldKey(seatId)));
        List<UUID> tokens = jdbcTemplate.queryForList(
                "SELECT hold_token FROM reservations WHERE tenant_id = ?",
                UUID.class,
                tenantId
        );
        tokens.forEach(token -> redisTemplate.delete(redisGuard.holdCacheKey(tenantId, token)));

        jdbcTemplate.update("DELETE FROM consumed_stream_events WHERE tenant_id = ?", tenantId);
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
    void flashRestockEnforcesIdempotencySyncsRedisActivatesDropAndRecordsSagaAndOutbox() {
        // Drain all 5 initial seats so tier is sold out in both PG and Redis
        HoldOperationResult initialHold = holdService.acquireHold(
                tenantId,
                "drain-init",
                new CreateHoldRequest(liveDropId, assignedTierId, "cust-init", 5, null, 180)
        );
        assertThat(initialHold.httpStatus()).isEqualTo(201);

        // Restock 3 new seats into the sold-out ASSIGNED tier
        List<RestockSeatSpec> newSeats = List.of(
                new RestockSeatSpec("VIP", "B", "02"),
                new RestockSeatSpec("VIP", "B", "01"),
                new RestockSeatSpec("VIP", "B", "03")
        );
        FlashRestockRequest req = new FlashRestockRequest(assignedTierId, 3, newSeats, "WAVE_2", false);
        ResponseEntity<FlashRestockResponse> created = postRestock(
                liveDropId, "rs-wave-2", req, FlashRestockResponse.class
        );
        assertThat(created.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        FlashRestockResponse body = created.getBody();
        assertThat(body).isNotNull();
        assertThat(body.addedQuantity()).isEqualTo(3);
        assertThat(body.totalCapacity()).isEqualTo(8);
        assertThat(body.availableQuantity()).isEqualTo(3);
        assertThat(body.heldQuantity()).isEqualTo(5);
        assertThat(body.addedSeats()).hasSize(3);

        // Canonical replay with reordered seats list -> 201 + X-Idempotency-Replayed: true
        FlashRestockRequest reordered = new FlashRestockRequest(
                assignedTierId,
                3,
                List.of(
                        new RestockSeatSpec("VIP", "B", "03"),
                        new RestockSeatSpec("VIP", "B", "01"),
                        new RestockSeatSpec("VIP", "B", "02")
                ),
                "  WAVE_2  ",
                false
        );
        ResponseEntity<FlashRestockResponse> replay = postRestock(
                liveDropId, "rs-wave-2", reordered, FlashRestockResponse.class
        );
        assertThat(replay.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        assertThat(replay.getHeaders().getFirst("X-Idempotency-Replayed")).isEqualTo("true");
        assertThat(replay.getBody().restockSagaId()).isEqualTo(body.restockSagaId());

        // Mismatch with same Idempotency-Key -> 409 Conflict with ZERO writes
        int seatCountBefore = countSeats(assignedTierId);
        int outboxBefore = countOutbox("FlashRestockApplied");
        FlashRestockRequest mismatch = new FlashRestockRequest(
                assignedTierId,
                1,
                List.of(new RestockSeatSpec("VIP", "B", "99")),
                "WAVE_2",
                false
        );
        ResponseEntity<ApiErrorResponse> conflict = postRestock(
                liveDropId, "rs-wave-2", mismatch, ApiErrorResponse.class
        );
        assertThat(conflict.getStatusCode()).isEqualTo(HttpStatus.CONFLICT);
        assertThat(conflict.getBody().code()).isEqualTo(ApiErrorCode.IDEMPOTENCY_KEY_CONFLICT);
        assertThat(countSeats(assignedTierId)).isEqualTo(seatCountBefore);
        assertThat(countOutbox("FlashRestockApplied")).isEqualTo(outboxBefore);

        // Duplicate seat coordinate on fresh Idempotency-Key -> 409 SEAT_ALREADY_EXISTS
        ResponseEntity<ApiErrorResponse> dupSeat = postRestock(
                liveDropId,
                "rs-dup-seat",
                new FlashRestockRequest(
                        assignedTierId,
                        1,
                        List.of(new RestockSeatSpec("VIP", "B", "01")),
                        "DUP_TEST",
                        false
                ),
                ApiErrorResponse.class
        );
        assertThat(dupSeat.getStatusCode()).isEqualTo(HttpStatus.CONFLICT);
        assertThat(dupSeat.getBody().code()).isEqualTo(ApiErrorCode.SEAT_ALREADY_EXISTS);

        // Inspect restock saga via GET /v1/sagas/{saga_id}
        HttpHeaders getHeaders = new HttpHeaders();
        getHeaders.set("X-Tenant-Id", tenantId.toString());
        ResponseEntity<SagaResponse> sagaInspect = restTemplate.exchange(
                "/v1/sagas/" + body.restockSagaId(),
                HttpMethod.GET,
                new HttpEntity<>(getHeaders),
                SagaResponse.class
        );
        assertThat(sagaInspect.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(sagaInspect.getBody().sagaType()).isEqualTo("FLASH_RESTOCK");
        assertThat(sagaInspect.getBody().status()).isEqualTo(SagaStatus.COMPLETED);
        assertThat(sagaInspect.getBody().steps()).hasSize(3);

        // Redis fast-path was updated -> new buyer can immediately acquire the 3 restocked seats!
        HoldOperationResult postRestockHold = holdService.acquireHold(
                tenantId,
                "post-restock-buy",
                new CreateHoldRequest(liveDropId, assignedTierId, "cust-wave2", 3, null, 180)
        );
        assertThat(postRestockHold.httpStatus()).isEqualTo(201);
        assertThat(postRestockHold.body().seats()).hasSize(3);

        // Scheduled drop GA restock with activateDropIfScheduled=true transitions drop SCHEDULED -> LIVE
        ResponseEntity<FlashRestockResponse> gaRestock = postRestock(
                scheduledDropId,
                "rs-ga-activate",
                new FlashRestockRequest(gaTierId, 15, null, "OPEN_GA_WAVE", true),
                FlashRestockResponse.class
        );
        assertThat(gaRestock.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        assertThat(gaRestock.getBody().dropStatus()).isEqualTo("LIVE");
        assertThat(gaRestock.getBody().totalCapacity()).isEqualTo(25);
        assertThat(gaRestock.getBody().availableQuantity()).isEqualTo(25);
    }

    @Test
    void flashRestockWavesRacingActiveHoldsAndCheckoutsPreserveZeroOversellAndZeroDeadlocks() throws Exception {
        // Hold all 5 initial seats as 5 distinct buyers and start checkouts on them
        List<SagaResponse> activeCheckouts = new ArrayList<>();
        for (int i = 0; i < 5; i++) {
            HoldResponse hold = holdService.acquireHold(
                    tenantId,
                    "init-h-" + i,
                    new CreateHoldRequest(liveDropId, assignedTierId, "orig-buyer-" + i, 1, null, 180)
            ).body();
            SagaResponse saga = checkoutSagaService.initiateCheckout(
                    tenantId,
                    "init-c-" + i,
                    new CreateCheckoutRequest(hold.holdToken(), "pm_race_" + i, 180)
            ).body();
            activeCheckouts.add(saga);
        }

        // Launch concurrently:
        // - 3 flash restock waves (5 seats each = +15 seats -> total capacity 20)
        // - 5 payment settlement webhooks (HELD -> SOLD for original 5 seats)
        // - 40 racing buyers trying to grab restocked seats
        ExecutorService pool = Executors.newFixedThreadPool(32);
        CountDownLatch startGate = new CountDownLatch(1);
        AtomicInteger restockWins = new AtomicInteger();
        AtomicInteger newBuyerWins = new AtomicInteger();
        List<Throwable> unexpectedErrors = Collections.synchronizedList(new ArrayList<>());
        List<Future<?>> futures = new ArrayList<>();

        for (int w = 0; w < 3; w++) {
            final int wave = w;
            String rowLabel = "W" + (wave + 1);
            List<RestockSeatSpec> waveSeats = new ArrayList<>();
            for (int s = 1; s <= 5; s++) {
                waveSeats.add(new RestockSeatSpec("VIP", rowLabel, String.format("%02d", s)));
            }
            futures.add(pool.submit(() -> {
                try {
                    startGate.await();
                    SagaOperationResult<FlashRestockResponse> res = flashRestockService.ingestFlashRestock(
                            tenantId,
                            liveDropId,
                            "race-restock-wave-" + wave,
                            new FlashRestockRequest(assignedTierId, 5, waveSeats, "RACE_WAVE_" + wave, false)
                    );
                    assertThat(res.httpStatus()).isEqualTo(201);
                    restockWins.incrementAndGet();
                } catch (Throwable t) {
                    unexpectedErrors.add(t);
                }
            }));
        }

        for (int i = 0; i < activeCheckouts.size(); i++) {
            final SagaResponse saga = activeCheckouts.get(i);
            final int idx = i;
            futures.add(pool.submit(() -> {
                try {
                    startGate.await();
                    checkoutSagaService.handlePaymentWebhook(
                            tenantId,
                            "race-settle-" + idx,
                            new PaymentWebhookRequest(
                                    "evt_race_" + idx,
                                    saga.paymentIntentId(),
                                    null,
                                    PaymentWebhookEventType.PAYMENT_SUCCEEDED,
                                    "ch_race_" + idx,
                                    null,
                                    Instant.now()
                            )
                    );
                } catch (Throwable t) {
                    unexpectedErrors.add(t);
                }
            }));
        }

        for (int b = 0; b < 40; b++) {
            final int buyerIdx = b;
            futures.add(pool.submit(() -> {
                try {
                    startGate.await();
                    for (int attempt = 0; attempt < 4; attempt++) {
                        try {
                            HoldOperationResult held = holdService.acquireHold(
                                    tenantId,
                                    "rs-buyer-" + buyerIdx + "-try-" + attempt,
                                    new CreateHoldRequest(
                                            liveDropId, assignedTierId, "rs-buyer-" + buyerIdx, 1, null, 180
                                    )
                            );
                            assertThat(held.httpStatus()).isEqualTo(201);
                            newBuyerWins.incrementAndGet();
                            return;
                        } catch (ApiException ex) {
                            if (ex.getCode() == ApiErrorCode.INSUFFICIENT_INVENTORY) {
                                Thread.sleep(20L);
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

        assertThat(unexpectedErrors).isEmpty();
        assertThat(restockWins.get()).isEqualTo(3);
        assertThat(newBuyerWins.get()).isGreaterThan(0).isLessThanOrEqualTo(15);

        var tier = jdbcTemplate.queryForMap(
                "SELECT total_capacity, available_quantity, held_quantity, sold_quantity "
                        + "FROM ticket_tiers WHERE id = ?",
                assignedTierId
        );
        int totalCap = ((Number) tier.get("total_capacity")).intValue();
        int avail = ((Number) tier.get("available_quantity")).intValue();
        int held = ((Number) tier.get("held_quantity")).intValue();
        int sold = ((Number) tier.get("sold_quantity")).intValue();

        assertThat(totalCap).isEqualTo(20);
        assertThat(sold).isEqualTo(5);
        assertThat(held).isEqualTo(newBuyerWins.get());
        assertThat(avail).isEqualTo(15 - newBuyerWins.get());
        assertThat(avail + held + sold).isEqualTo(totalCap);

        assertThat(countSeatsByStatus(assignedTierId, "SOLD")).isEqualTo(5);
        assertThat(countSeatsByStatus(assignedTierId, "HELD")).isEqualTo(held);
        assertThat(countSeatsByStatus(assignedTierId, "AVAILABLE")).isEqualTo(avail);
        assertThat(countOutbox("FlashRestockApplied")).isEqualTo(3);
    }

    private <T> ResponseEntity<T> postRestock(
            UUID dropId,
            String idempotencyKey,
            FlashRestockRequest body,
            Class<T> responseType
    ) {
        HttpHeaders headers = new HttpHeaders();
        headers.setContentType(MediaType.APPLICATION_JSON);
        headers.set("X-Tenant-Id", tenantId.toString());
        headers.set("Idempotency-Key", idempotencyKey);
        return restTemplate.exchange(
                "/v1/drops/" + dropId + "/restocks",
                HttpMethod.POST,
                new HttpEntity<>(body, headers),
                responseType
        );
    }

    private int countSeats(UUID tierId) {
        Integer count = jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM seat_inventory WHERE tier_id = ?",
                Integer.class,
                tierId
        );
        return count == null ? 0 : count;
    }

    private int countSeatsByStatus(UUID tierId, String status) {
        Integer count = jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM seat_inventory WHERE tier_id = ? AND status = ?",
                Integer.class,
                tierId,
                status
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
