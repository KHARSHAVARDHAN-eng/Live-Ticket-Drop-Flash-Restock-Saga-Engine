package com.kharshavardhan.ticketdrop.hold;

import static org.assertj.core.api.Assertions.assertThat;

import com.kharshavardhan.ticketdrop.api.ApiErrorCode;
import com.kharshavardhan.ticketdrop.api.ApiException;
import com.kharshavardhan.ticketdrop.sweeper.HoldExpirySweeper;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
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
@TestPropertySource(properties = "ticketdrop.sweeper.enabled=false")
class HoldConcurrencyStressIT {

    @Autowired
    private HoldService holdService;

    @Autowired
    private HoldExpirySweeper sweeper;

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
                "stress-" + suffix,
                "Stress Tenant " + suffix
        );
        jdbcTemplate.update(
                "INSERT INTO events (id, tenant_id, code, title, venue, starts_at, ends_at, status) "
                        + "VALUES (?, ?, ?, 'Stress Drop', 'Arena', "
                        + "NOW() + INTERVAL '5 days', NOW() + INTERVAL '5 days 3 hours', 'PUBLISHED')",
                eventId,
                tenantId,
                "STRESS-EVT-" + suffix
        );
        jdbcTemplate.update(
                "INSERT INTO drops (id, tenant_id, event_id, code, name, drop_type, status, "
                        + "opens_at, closes_at, hold_ttl_seconds, max_tickets_per_customer) "
                        + "VALUES (?, ?, ?, ?, 'Stress Live Drop', 'INITIAL_DROP', 'LIVE', "
                        + "NOW() - INTERVAL '1 hour', NOW() + INTERVAL '1 day', 300, 4)",
                dropId,
                tenantId,
                eventId,
                "STRESS-DROP-" + suffix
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
        redisTemplate.delete("ticketdrop:sweeper:lease");

        jdbcTemplate.update("DELETE FROM outbox_events WHERE tenant_id = ?", tenantId);
        jdbcTemplate.update("DELETE FROM idempotency_keys WHERE tenant_id = ?", tenantId);
        jdbcTemplate.update("DELETE FROM seat_inventory WHERE tenant_id = ?", tenantId);
        jdbcTemplate.update("DELETE FROM reservations WHERE tenant_id = ?", tenantId);
        jdbcTemplate.update("DELETE FROM ticket_tiers WHERE tenant_id = ?", tenantId);
        jdbcTemplate.update("DELETE FROM drops WHERE tenant_id = ?", tenantId);
        jdbcTemplate.update("DELETE FROM events WHERE tenant_id = ?", tenantId);
        jdbcTemplate.update("DELETE FROM tenants WHERE id = ?", tenantId);
    }

    @Test
    void hundredTwentyBuyersRacingForTenScarceSeatsProducesZeroOverselling() throws Exception {
        int totalSeats = 10;
        int buyers = 120;
        UUID tierId = createAssignedTier("SCARCE-10", totalSeats);

        ExecutorService pool = Executors.newFixedThreadPool(32);
        CountDownLatch startGate = new CountDownLatch(1);
        AtomicInteger winners = new AtomicInteger();
        AtomicInteger insufficientConflicts = new AtomicInteger();
        List<Throwable> unexpectedErrors = java.util.Collections.synchronizedList(new ArrayList<>());
        Set<UUID> allocatedSeatIds = ConcurrentHashMap.newKeySet();

        List<Future<?>> futures = new ArrayList<>();
        for (int i = 0; i < buyers; i++) {
            final int buyerIdx = i;
            futures.add(pool.submit(() -> {
                try {
                    startGate.await();
                    HoldOperationResult res = holdService.acquireHold(
                            tenantId,
                            "stress-buyer-" + buyerIdx,
                            new CreateHoldRequest(dropId, tierId, "buyer-" + buyerIdx, 1, null, 120)
                    );
                    assertThat(res.httpStatus()).isEqualTo(201);
                    assertThat(res.body().seats()).hasSize(1);
                    boolean added = allocatedSeatIds.add(res.body().seats().getFirst().seatId());
                    assertThat(added).as("Seat must never be double-allocated").isTrue();
                    winners.incrementAndGet();
                } catch (ApiException ex) {
                    if (ex.getCode() == ApiErrorCode.INSUFFICIENT_INVENTORY) {
                        insufficientConflicts.incrementAndGet();
                    } else {
                        unexpectedErrors.add(ex);
                    }
                } catch (Throwable t) {
                    unexpectedErrors.add(t);
                }
            }));
        }

        startGate.countDown();
        for (Future<?> future : futures) {
            future.get(30, TimeUnit.SECONDS);
        }
        pool.shutdownNow();

        assertThat(unexpectedErrors).isEmpty();
        assertThat(winners.get()).isEqualTo(totalSeats);
        assertThat(insufficientConflicts.get()).isEqualTo(buyers - totalSeats);
        assertThat(allocatedSeatIds).hasSize(totalSeats);

        assertStrictTierAndSeatConsistency(tierId, totalSeats, 0, totalSeats);
        Integer acquiredOutbox = jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM outbox_events WHERE tenant_id = ? AND event_type = 'HoldAcquired'",
                Integer.class,
                tenantId
        );
        assertThat(acquiredOutbox).isEqualTo(totalSeats);
    }

    @Test
    void concurrentDuplicateIdempotencyKeyStormCreatesExactlyOneHold() throws Exception {
        int totalSeats = 10;
        int parallelRetries = 25;
        UUID tierId = createAssignedTier("IDEM-STORM", totalSeats);

        ExecutorService pool = Executors.newFixedThreadPool(parallelRetries);
        CountDownLatch startGate = new CountDownLatch(1);
        Set<UUID> returnedReservationIds = ConcurrentHashMap.newKeySet();
        Set<UUID> returnedHoldTokens = ConcurrentHashMap.newKeySet();
        List<Throwable> errors = java.util.Collections.synchronizedList(new ArrayList<>());

        CreateHoldRequest sharedReq = new CreateHoldRequest(dropId, tierId, "same-customer", 2, null, 120);
        String sharedKey = "storm-shared-idem-key";

        List<Future<?>> futures = new ArrayList<>();
        for (int i = 0; i < parallelRetries; i++) {
            futures.add(pool.submit(() -> {
                try {
                    startGate.await();
                    HoldOperationResult result = holdService.acquireHold(tenantId, sharedKey, sharedReq);
                    assertThat(result.httpStatus()).isEqualTo(201);
                    returnedReservationIds.add(result.body().reservationId());
                    returnedHoldTokens.add(result.body().holdToken());
                } catch (Throwable t) {
                    errors.add(t);
                }
            }));
        }

        startGate.countDown();
        for (Future<?> future : futures) {
            future.get(30, TimeUnit.SECONDS);
        }
        pool.shutdownNow();

        assertThat(errors).isEmpty();
        assertThat(returnedReservationIds).hasSize(1);
        assertThat(returnedHoldTokens).hasSize(1);

        assertStrictTierAndSeatConsistency(tierId, totalSeats, 8, 2);
        Integer reservationCount = jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM reservations WHERE tenant_id = ? AND tier_id = ?",
                Integer.class,
                tenantId,
                tierId
        );
        assertThat(reservationCount).isEqualTo(1);
    }

    @Test
    void buyersAndManualReleasesRacingAgainstExpirySweeperMaintainZeroOversellAndZeroDoubleRelease() throws Exception {
        int totalSeats = 12;
        UUID tierId = createAssignedTier("SWEEP-RACE", totalSeats);

        // Acquire all 12 seats with 1-second TTL
        List<HoldResponse> initialHolds = new ArrayList<>();
        for (int i = 0; i < totalSeats; i++) {
            HoldOperationResult acquired = holdService.acquireHold(
                    tenantId,
                    "init-exp-" + i,
                    new CreateHoldRequest(dropId, tierId, "init-buyer-" + i, 1, null, 1)
            );
            initialHolds.add(acquired.body());
        }
        assertStrictTierAndSeatConsistency(tierId, totalSeats, 0, totalSeats);

        // Let all 12 holds expire
        Thread.sleep(1300L);

        int sweeperWorkers = 4;
        int racingBuyers = 60;
        ExecutorService pool = Executors.newFixedThreadPool(36);
        CountDownLatch startGate = new CountDownLatch(1);
        AtomicInteger newHoldWinners = new AtomicInteger();
        List<Throwable> unexpectedErrors = java.util.Collections.synchronizedList(new ArrayList<>());

        List<Future<?>> futures = new ArrayList<>();

        // 4 concurrent sweeper threads racing for lease + expired rows
        for (int s = 0; s < sweeperWorkers; s++) {
            futures.add(pool.submit(() -> {
                try {
                    startGate.await();
                    for (int round = 0; round < 5; round++) {
                        sweeper.sweepExpiredHolds();
                        Thread.sleep(20L);
                    }
                } catch (Throwable t) {
                    unexpectedErrors.add(t);
                }
            }));
        }

        // 12 concurrent manual release threads racing directly against the sweeper on the same holds
        for (int r = 0; r < initialHolds.size(); r++) {
            final UUID token = initialHolds.get(r).holdToken();
            futures.add(pool.submit(() -> {
                try {
                    startGate.await();
                    holdService.releaseHold(tenantId, token, null, new ReleaseHoldRequest("RACE_RELEASE"));
                } catch (ApiException ex) {
                    if (ex.getCode() != ApiErrorCode.INVALID_HOLD_STATE) {
                        unexpectedErrors.add(ex);
                    }
                } catch (Throwable t) {
                    unexpectedErrors.add(t);
                }
            }));
        }

        // 60 racing buyers trying to grab seats as soon as sweeper/releases free them
        for (int b = 0; b < racingBuyers; b++) {
            final int buyerIdx = b;
            futures.add(pool.submit(() -> {
                try {
                    startGate.await();
                    for (int attempt = 0; attempt < 4; attempt++) {
                        try {
                            HoldOperationResult res = holdService.acquireHold(
                                    tenantId,
                                    "race-buyer-" + buyerIdx + "-try-" + attempt,
                                    new CreateHoldRequest(dropId, tierId, "race-buyer-" + buyerIdx, 1, null, 120)
                            );
                            assertThat(res.httpStatus()).isEqualTo(201);
                            newHoldWinners.incrementAndGet();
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
        for (Future<?> future : futures) {
            future.get(30, TimeUnit.SECONDS);
        }
        pool.shutdownNow();

        // Final sweep to settle any remaining initial expired holds
        sweeper.sweepExpiredHolds();

        assertThat(unexpectedErrors).isEmpty();
        assertThat(newHoldWinners.get()).isGreaterThan(0).isLessThanOrEqualTo(totalSeats);

        // Every initial hold must be cleanly EXPIRED or RELEASED, with exactly 1 terminal outbox event each
        List<UUID> initialResIds = initialHolds.stream().map(HoldResponse::reservationId).toList();
        for (UUID initialId : initialResIds) {
            String status = jdbcTemplate.queryForObject(
                    "SELECT status FROM reservations WHERE id = ?",
                    String.class,
                    initialId
            );
            assertThat(status).isIn("EXPIRED", "RELEASED");

            Integer terminalEvents = jdbcTemplate.queryForObject(
                    "SELECT COUNT(*) FROM outbox_events "
                            + "WHERE aggregate_id = ? AND event_type IN ('HoldExpired', 'HoldReleased')",
                    Integer.class,
                    initialId
            );
            assertThat(terminalEvents).isEqualTo(1);
        }

        int expectedHeld = newHoldWinners.get();
        int expectedAvail = totalSeats - expectedHeld;
        assertStrictTierAndSeatConsistency(tierId, totalSeats, expectedAvail, expectedHeld);
    }

    private UUID createAssignedTier(String code, int capacity) {
        UUID tierId = UUID.randomUUID();
        jdbcTemplate.update(
                "INSERT INTO ticket_tiers (id, tenant_id, drop_id, code, name, price_cents, currency, "
                        + "total_capacity, available_quantity, held_quantity, sold_quantity, seating_mode) "
                        + "VALUES (?, ?, ?, ?, ?, 15000, 'USD', ?, ?, 0, 0, 'ASSIGNED')",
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
                        + "SELECT ?, ?, 'SEC', 'A', lpad(gs::text, 3, '0'), 'AVAILABLE' "
                        + "FROM generate_series(1, ?) AS gs",
                tenantId,
                tierId,
                capacity
        );
        createdTierIds.add(tierId);
        return tierId;
    }

    private void assertStrictTierAndSeatConsistency(
            UUID tierId,
            int totalCapacity,
            int expectedAvailable,
            int expectedHeld
    ) {
        var tier = jdbcTemplate.queryForMap(
                "SELECT total_capacity, available_quantity, held_quantity, sold_quantity "
                        + "FROM ticket_tiers WHERE id = ?",
                tierId
        );
        int avail = ((Number) tier.get("available_quantity")).intValue();
        int held = ((Number) tier.get("held_quantity")).intValue();
        int sold = ((Number) tier.get("sold_quantity")).intValue();

        assertThat(avail).isEqualTo(expectedAvailable);
        assertThat(held).isEqualTo(expectedHeld);
        assertThat(sold).isZero();
        assertThat(avail + held + sold).isEqualTo(totalCapacity);

        Integer heldSeats = jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM seat_inventory WHERE tier_id = ? AND status = 'HELD'",
                Integer.class,
                tierId
        );
        Integer availableSeats = jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM seat_inventory WHERE tier_id = ? AND status = 'AVAILABLE'",
                Integer.class,
                tierId
        );
        Integer activeHeldQty = jdbcTemplate.queryForObject(
                "SELECT COALESCE(SUM(quantity), 0) FROM reservations WHERE tier_id = ? AND status = 'HELD'",
                Integer.class,
                tierId
        );

        assertThat(heldSeats).isEqualTo(expectedHeld);
        assertThat(availableSeats).isEqualTo(expectedAvailable);
        assertThat(activeHeldQty).isEqualTo(expectedHeld);
    }
}
