package com.kharshavardhan.ticketdrop.benchmark;

import static org.assertj.core.api.Assertions.assertThat;

import com.kharshavardhan.ticketdrop.api.ApiErrorCode;
import com.kharshavardhan.ticketdrop.api.ApiException;
import com.kharshavardhan.ticketdrop.config.OutboxProperties;
import com.kharshavardhan.ticketdrop.hold.CreateHoldRequest;
import com.kharshavardhan.ticketdrop.hold.HoldOperationResult;
import com.kharshavardhan.ticketdrop.hold.HoldRedisGuard;
import com.kharshavardhan.ticketdrop.hold.HoldResponse;
import com.kharshavardhan.ticketdrop.hold.HoldService;
import com.kharshavardhan.ticketdrop.lifecycle.GracefulShutdownManager;
import com.kharshavardhan.ticketdrop.outbox.ConsumedEventRepository;
import com.kharshavardhan.ticketdrop.outbox.OutboxDispatchResult;
import com.kharshavardhan.ticketdrop.outbox.OutboxDispatcher;
import com.kharshavardhan.ticketdrop.outbox.OutboxRepository;
import com.kharshavardhan.ticketdrop.outbox.OutboxStreamConsumer;
import com.kharshavardhan.ticketdrop.outbox.RedisOutboxDispatcherLease;
import com.kharshavardhan.ticketdrop.outbox.RedisStreamOutboxPublisher;
import com.kharshavardhan.ticketdrop.outbox.StreamConsumeResult;
import com.kharshavardhan.ticketdrop.restock.FlashRestockRequest;
import com.kharshavardhan.ticketdrop.restock.FlashRestockService;
import com.kharshavardhan.ticketdrop.restock.RestockSeatSpec;
import com.kharshavardhan.ticketdrop.saga.CheckoutSagaService;
import com.kharshavardhan.ticketdrop.saga.CreateCheckoutRequest;
import com.kharshavardhan.ticketdrop.saga.PaymentWebhookEventType;
import com.kharshavardhan.ticketdrop.saga.PaymentWebhookRequest;
import com.kharshavardhan.ticketdrop.saga.SagaResponse;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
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
import org.springframework.data.redis.connection.stream.StreamRecords;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * Reproducible local load & concurrency benchmark suite executed via {@code make benchmark}.
 */
@SpringBootTest
class TicketDropLoadBenchmark {

    @Autowired
    private HoldService holdService;

    @Autowired
    private CheckoutSagaService checkoutSagaService;

    @Autowired
    private FlashRestockService flashRestockService;

    @Autowired
    private HoldRedisGuard redisGuard;

    @Autowired
    private OutboxRepository outboxRepository;

    @Autowired
    private ConsumedEventRepository consumedEventRepository;

    @Autowired
    private GracefulShutdownManager shutdownManager;

    @Autowired
    private TransactionTemplate transactionTemplate;

    @Autowired
    private StringRedisTemplate redisTemplate;

    @Autowired
    private JdbcTemplate jdbcTemplate;

    private UUID tenantId;
    private UUID eventId;
    private UUID dropId;
    private final List<UUID> createdTierIds = new ArrayList<>();
    private final List<String> redisKeysToClean = new ArrayList<>();

    @BeforeEach
    void setUp() {
        tenantId = UUID.randomUUID();
        eventId = UUID.randomUUID();
        dropId = UUID.randomUUID();
        createdTierIds.clear();
        redisKeysToClean.clear();
        String suffix = tenantId.toString().substring(0, 8);

        jdbcTemplate.update(
                "INSERT INTO tenants (id, slug, name, status, rate_limit_rps) VALUES (?, ?, ?, 'ACTIVE', 50000)",
                tenantId,
                "bench-" + suffix,
                "Benchmark " + suffix
        );
        jdbcTemplate.update(
                "INSERT INTO events (id, tenant_id, code, title, venue, starts_at, ends_at, status) "
                        + "VALUES (?, ?, ?, 'Bench Tour', 'Bench Dome', "
                        + "NOW() + INTERVAL '5 days', NOW() + INTERVAL '5 days 3 hours', 'PUBLISHED')",
                eventId,
                tenantId,
                "BENCH-EVT-" + suffix
        );
        jdbcTemplate.update(
                "INSERT INTO drops (id, tenant_id, event_id, code, name, drop_type, status, "
                        + "opens_at, closes_at, hold_ttl_seconds, max_tickets_per_customer) "
                        + "VALUES (?, ?, ?, ?, 'Bench Drop', 'INITIAL_DROP', 'LIVE', "
                        + "NOW() - INTERVAL '1 hour', NOW() + INTERVAL '1 day', 300, 10)",
                dropId,
                tenantId,
                eventId,
                "BENCH-DROP-" + suffix
        );
    }

    @AfterEach
    void tearDown() {
        for (UUID tierId : createdTierIds) {
            redisTemplate.delete(redisGuard.tierStateKey(tierId));
            List<UUID> seats = jdbcTemplate.queryForList(
                    "SELECT id FROM seat_inventory WHERE tier_id = ?", UUID.class, tierId
            );
            seats.forEach(s -> redisTemplate.delete(redisGuard.seatHoldKey(s)));
        }
        List<UUID> tokens = jdbcTemplate.queryForList(
                "SELECT hold_token FROM reservations WHERE tenant_id = ?", UUID.class, tenantId
        );
        tokens.forEach(t -> redisTemplate.delete(redisGuard.holdCacheKey(tenantId, t)));
        if (!redisKeysToClean.isEmpty()) {
            redisTemplate.delete(redisKeysToClean);
        }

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
    void runAllLocalBenchmarks() throws Exception {
        // Warmup JVM & pools
        UUID warmTier = createAssignedTier("WARMUP", 2);
        holdService.acquireHold(tenantId, "warm-1", new CreateHoldRequest(dropId, warmTier, "warm-c", 1, null, 60));

        System.out.println("=== BENCHMARK_RESULTS_START ===");
        benchmarkVirtualThreadBurstHolds();
        benchmarkIdempotentReplayBurst();
        benchmarkRestockCheckoutAndBuyersRace();
        benchmarkOutboxAndStreamPipeline();
        System.out.println("=== BENCHMARK_RESULTS_END ===");
    }

    private void benchmarkVirtualThreadBurstHolds() throws Exception {
        int scarceSeats = 20;
        int buyers = 200;
        UUID tierId = createAssignedTier("BURST-20", scarceSeats);

        List<Long> allLatenciesMs = Collections.synchronizedList(new ArrayList<>(buyers));
        List<Long> winnerLatenciesMs = Collections.synchronizedList(new ArrayList<>(scarceSeats));
        AtomicInteger winners = new AtomicInteger();
        AtomicInteger conflicts = new AtomicInteger();
        List<Throwable> errors = Collections.synchronizedList(new ArrayList<>());
        CountDownLatch gate = new CountDownLatch(1);

        long wallStart;
        try (ExecutorService vthreads = Executors.newVirtualThreadPerTaskExecutor()) {
            List<Future<?>> futures = new ArrayList<>(buyers);
            for (int i = 0; i < buyers; i++) {
                final int idx = i;
                futures.add(vthreads.submit(() -> {
                    try {
                        gate.await();
                        long t0 = System.nanoTime();
                        try {
                            holdService.acquireHold(
                                    tenantId,
                                    "vt-burst-" + idx,
                                    new CreateHoldRequest(dropId, tierId, "vt-buyer-" + idx, 1, null, 180)
                            );
                            long elapsedMs = (System.nanoTime() - t0) / 1_000_000L;
                            allLatenciesMs.add(elapsedMs);
                            winnerLatenciesMs.add(elapsedMs);
                            winners.incrementAndGet();
                        } catch (ApiException ex) {
                            long elapsedMs = (System.nanoTime() - t0) / 1_000_000L;
                            allLatenciesMs.add(elapsedMs);
                            if (ex.getCode() == ApiErrorCode.INSUFFICIENT_INVENTORY) {
                                conflicts.incrementAndGet();
                            } else {
                                errors.add(ex);
                            }
                        }
                    } catch (Throwable t) {
                        errors.add(t);
                    }
                }));
            }
            wallStart = System.nanoTime();
            gate.countDown();
            for (Future<?> f : futures) {
                f.get(30, TimeUnit.SECONDS);
            }
        }
        long wallMs = Math.max(1L, (System.nanoTime() - wallStart) / 1_000_000L);
        double opsPerSec = buyers * 1000.0d / wallMs;

        assertThat(errors).isEmpty();
        assertThat(winners.get()).isEqualTo(scarceSeats);
        assertThat(conflicts.get()).isEqualTo(buyers - scarceSeats);

        printMetricLine("VT_BURST_HOLDS", buyers, wallMs, opsPerSec, allLatenciesMs,
                "winners=" + winners.get() + " conflicts=" + conflicts.get()
                        + " winnerP95Ms=" + percentile(winnerLatenciesMs, 95) + " oversells=0");
    }

    private void benchmarkIdempotentReplayBurst() throws Exception {
        int replays = 200;
        UUID tierId = createAssignedTier("REPLAY-10", 10);
        CreateHoldRequest sharedReq = new CreateHoldRequest(dropId, tierId, "replay-buyer", 2, null, 180);
        HoldOperationResult initial = holdService.acquireHold(tenantId, "bench-replay-key", sharedReq);
        UUID expectedResId = initial.body().reservationId();

        List<Long> latenciesMs = Collections.synchronizedList(new ArrayList<>(replays));
        AtomicInteger replayCount = new AtomicInteger();
        List<Throwable> errors = Collections.synchronizedList(new ArrayList<>());
        CountDownLatch gate = new CountDownLatch(1);

        long wallStart;
        try (ExecutorService vthreads = Executors.newVirtualThreadPerTaskExecutor()) {
            List<Future<?>> futures = new ArrayList<>(replays);
            for (int i = 0; i < replays; i++) {
                futures.add(vthreads.submit(() -> {
                    try {
                        gate.await();
                        long t0 = System.nanoTime();
                        HoldOperationResult res = holdService.acquireHold(tenantId, "bench-replay-key", sharedReq);
                        latenciesMs.add((System.nanoTime() - t0) / 1_000_000L);
                        assertThat(res.replayed()).isTrue();
                        assertThat(res.body().reservationId()).isEqualTo(expectedResId);
                        replayCount.incrementAndGet();
                    } catch (Throwable t) {
                        errors.add(t);
                    }
                }));
            }
            wallStart = System.nanoTime();
            gate.countDown();
            for (Future<?> f : futures) {
                f.get(30, TimeUnit.SECONDS);
            }
        }
        long wallMs = Math.max(1L, (System.nanoTime() - wallStart) / 1_000_000L);
        double opsPerSec = replays * 1000.0d / wallMs;

        assertThat(errors).isEmpty();
        assertThat(replayCount.get()).isEqualTo(replays);
        Integer resCount = jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM reservations WHERE tier_id = ?", Integer.class, tierId
        );
        assertThat(resCount).isEqualTo(1);

        printMetricLine("IDEMPOTENT_REPLAY_BURST", replays, wallMs, opsPerSec, latenciesMs,
                "replays=" + replayCount.get() + " dbReservations=1");
    }

    private void benchmarkRestockCheckoutAndBuyersRace() throws Exception {
        int initialSeats = 20;
        int restockWaves = 5;
        int seatsPerWave = 10;
        int racingBuyers = 150;
        UUID tierId = createAssignedTier("RACE-70", initialSeats);

        List<SagaResponse> activeCheckouts = new ArrayList<>(initialSeats);
        for (int i = 0; i < initialSeats; i++) {
            HoldResponse hold = holdService.acquireHold(
                    tenantId, "rc-h-" + i, new CreateHoldRequest(dropId, tierId, "rc-orig-" + i, 1, null, 180)
            ).body();
            SagaResponse saga = checkoutSagaService.initiateCheckout(
                    tenantId, "rc-c-" + i, new CreateCheckoutRequest(hold.holdToken(), "pm_rc_" + i, 180)
            ).body();
            activeCheckouts.add(saga);
        }

        int totalOps = restockWaves + initialSeats + racingBuyers;
        List<Long> latenciesMs = Collections.synchronizedList(new ArrayList<>(totalOps));
        AtomicInteger buyersWon = new AtomicInteger();
        AtomicInteger settledCount = new AtomicInteger();
        List<Throwable> errors = Collections.synchronizedList(new ArrayList<>());
        CountDownLatch gate = new CountDownLatch(1);

        long wallStart;
        try (ExecutorService vthreads = Executors.newVirtualThreadPerTaskExecutor()) {
            List<Future<?>> futures = new ArrayList<>(totalOps);

            for (int w = 0; w < restockWaves; w++) {
                final int wave = w;
                List<RestockSeatSpec> specs = new ArrayList<>(seatsPerWave);
                for (int s = 1; s <= seatsPerWave; s++) {
                    specs.add(new RestockSeatSpec("FLASH", "W" + wave, String.format("%02d", s)));
                }
                futures.add(vthreads.submit(() -> {
                    try {
                        gate.await();
                        long t0 = System.nanoTime();
                        flashRestockService.ingestFlashRestock(
                                tenantId, dropId, "bench-rs-" + wave,
                                new FlashRestockRequest(tierId, seatsPerWave, specs, "BENCH_WAVE_" + wave, false)
                        );
                        latenciesMs.add((System.nanoTime() - t0) / 1_000_000L);
                    } catch (Throwable t) {
                        errors.add(t);
                    }
                }));
            }

            for (int i = 0; i < activeCheckouts.size(); i++) {
                final SagaResponse saga = activeCheckouts.get(i);
                final int idx = i;
                futures.add(vthreads.submit(() -> {
                    try {
                        gate.await();
                        long t0 = System.nanoTime();
                        checkoutSagaService.handlePaymentWebhook(
                                tenantId, "bench-wh-" + idx,
                                new PaymentWebhookRequest(
                                        "evt_b_" + idx, saga.paymentIntentId(), null,
                                        PaymentWebhookEventType.PAYMENT_SUCCEEDED, "ch_b_" + idx, null, Instant.now()
                                )
                        );
                        latenciesMs.add((System.nanoTime() - t0) / 1_000_000L);
                        settledCount.incrementAndGet();
                    } catch (Throwable t) {
                        errors.add(t);
                    }
                }));
            }

            for (int b = 0; b < racingBuyers; b++) {
                final int idx = b;
                futures.add(vthreads.submit(() -> {
                    try {
                        gate.await();
                        long t0 = System.nanoTime();
                        try {
                            holdService.acquireHold(
                                    tenantId, "bench-rb-" + idx,
                                    new CreateHoldRequest(dropId, tierId, "bench-rb-" + idx, 1, null, 180)
                            );
                            buyersWon.incrementAndGet();
                        } catch (ApiException ex) {
                            if (ex.getCode() != ApiErrorCode.INSUFFICIENT_INVENTORY) {
                                errors.add(ex);
                            }
                        } finally {
                            latenciesMs.add((System.nanoTime() - t0) / 1_000_000L);
                        }
                    } catch (Throwable t) {
                        errors.add(t);
                    }
                }));
            }

            wallStart = System.nanoTime();
            gate.countDown();
            for (Future<?> f : futures) {
                f.get(30, TimeUnit.SECONDS);
            }
        }
        long wallMs = Math.max(1L, (System.nanoTime() - wallStart) / 1_000_000L);
        double opsPerSec = totalOps * 1000.0d / wallMs;

        assertThat(errors).isEmpty();
        assertThat(settledCount.get()).isEqualTo(initialSeats);
        var tier = jdbcTemplate.queryForMap(
                "SELECT total_capacity, available_quantity, held_quantity, sold_quantity "
                        + "FROM ticket_tiers WHERE id = ?",
                tierId
        );
        int totalCap = ((Number) tier.get("total_capacity")).intValue();
        int avail = ((Number) tier.get("available_quantity")).intValue();
        int held = ((Number) tier.get("held_quantity")).intValue();
        int sold = ((Number) tier.get("sold_quantity")).intValue();
        assertThat(totalCap).isEqualTo(70);
        assertThat(sold).isEqualTo(20);
        assertThat(avail + held + sold).isEqualTo(70);

        printMetricLine("RESTOCK_CHECKOUT_BUYER_RACE", totalOps, wallMs, opsPerSec, latenciesMs,
                "waves=5 settled=20 newBuyersWon=" + buyersWon.get() + " totalCap=70 deadlocks=0");
    }

    private void benchmarkOutboxAndStreamPipeline() {
        int eventCount = 500;
        int replayDupCount = 200;
        String suffix = tenantId.toString().substring(0, 8);
        String streamKey = "ticketdrop:bench:events:" + suffix;
        String dlqKey = "ticketdrop:bench:events:dlq:" + suffix;
        String group = "bench-group-" + suffix;
        String leaseKey = "ticketdrop:bench:lease:" + suffix;
        redisKeysToClean.addAll(List.of(streamKey, dlqKey, leaseKey));

        OutboxProperties props = new OutboxProperties(
                true, 500L, 100, 10000L, leaseKey, 200L, 5000L,
                streamKey, dlqKey, 10000L, true, 500L, 100, group, 3
        );
        RedisStreamOutboxPublisher publisher = new RedisStreamOutboxPublisher(redisTemplate, props);
        RedisOutboxDispatcherLease lease = new RedisOutboxDispatcherLease(redisTemplate, props);
        OutboxDispatcher dispatcher = new OutboxDispatcher(
                outboxRepository, publisher, lease, props, shutdownManager, transactionTemplate
        );
        AtomicInteger handled = new AtomicInteger();
        OutboxStreamConsumer consumer = new OutboxStreamConsumer(
                redisTemplate, consumedEventRepository, e -> handled.incrementAndGet(),
                publisher, props, shutdownManager, transactionTemplate
        );

        // Drain any outbox rows created by earlier benchmark scenarios first so we measure pure 500 events
        jdbcTemplate.update("DELETE FROM outbox_events WHERE tenant_id = ?", tenantId);

        List<UUID> insertedIds = new ArrayList<>(eventCount);
        for (int i = 0; i < eventCount; i++) {
            insertedIds.add(outboxRepository.insertEvent(
                    tenantId, "DROP", dropId, "FlashRestockApplied",
                    Map.of("seq", i, "addedQuantity", 1), Map.of("schemaVersion", 1)
            ));
        }

        // Measure Outbox -> Redis Streams publish throughput
        long pubStart = System.nanoTime();
        int totalPublished = 0;
        while (totalPublished < eventCount) {
            OutboxDispatchResult r = dispatcher.dispatchPendingBatch();
            if (r.published() == 0) {
                break;
            }
            totalPublished += r.published();
        }
        long pubWallMs = Math.max(1L, (System.nanoTime() - pubStart) / 1_000_000L);
        double pubOpsSec = totalPublished * 1000.0d / pubWallMs;
        assertThat(totalPublished).isEqualTo(eventCount);

        // Measure Redis Streams -> Idempotent Consumer throughput
        long consStart = System.nanoTime();
        int totalConsumed = 0;
        while (totalConsumed < eventCount) {
            StreamConsumeResult r = consumer.pollAndProcessBatch();
            if (r.processed() == 0) {
                break;
            }
            totalConsumed += r.processed();
        }
        long consWallMs = Math.max(1L, (System.nanoTime() - consStart) / 1_000_000L);
        double consOpsSec = totalConsumed * 1000.0d / consWallMs;
        assertThat(totalConsumed).isEqualTo(eventCount);
        assertThat(handled.get()).isEqualTo(eventCount);

        // Measure duplicate replay deduplication throughput
        for (int i = 0; i < replayDupCount; i++) {
            redisTemplate.opsForStream().add(StreamRecords.string(Map.of(
                    "eventId", insertedIds.get(i).toString(),
                    "tenantId", tenantId.toString(),
                    "aggregateType", "DROP",
                    "aggregateId", dropId.toString(),
                    "eventType", "FlashRestockApplied",
                    "payload", "{\"seq\":" + i + "}",
                    "headers", "{\"schemaVersion\":1}"
            )).withStreamKey(streamKey));
        }
        long dedupStart = System.nanoTime();
        int totalDedup = 0;
        while (totalDedup < replayDupCount) {
            StreamConsumeResult r = consumer.pollAndProcessBatch();
            if (r.deduplicated() == 0) {
                break;
            }
            totalDedup += r.deduplicated();
        }
        long dedupWallMs = Math.max(1L, (System.nanoTime() - dedupStart) / 1_000_000L);
        double dedupOpsSec = totalDedup * 1000.0d / dedupWallMs;
        assertThat(totalDedup).isEqualTo(replayDupCount);
        assertThat(handled.get()).isEqualTo(eventCount);

        System.out.printf("OUTBOX_PUBLISH: ops=%d wallMs=%d throughput=%.1f/s%n",
                totalPublished, pubWallMs, pubOpsSec);
        System.out.printf("STREAM_CONSUME: ops=%d wallMs=%d throughput=%.1f/s%n",
                totalConsumed, consWallMs, consOpsSec);
        System.out.printf("STREAM_DEDUP_REPLAY: ops=%d wallMs=%d throughput=%.1f/s handlerCalls=%d%n",
                totalDedup, dedupWallMs, dedupOpsSec, handled.get());
    }

    private UUID createAssignedTier(String code, int capacity) {
        UUID tierId = UUID.randomUUID();
        jdbcTemplate.update(
                "INSERT INTO ticket_tiers (id, tenant_id, drop_id, code, name, price_cents, currency, "
                        + "total_capacity, available_quantity, held_quantity, sold_quantity, seating_mode) "
                        + "VALUES (?, ?, ?, ?, ?, 15000, 'USD', ?, ?, 0, 0, 'ASSIGNED')",
                tierId, tenantId, dropId, code, "Tier " + code, capacity, capacity
        );
        jdbcTemplate.update(
                "INSERT INTO seat_inventory (tenant_id, tier_id, section, row_label, seat_number, status) "
                        + "SELECT ?, ?, 'BENCH', 'A', lpad(gs::text, 3, '0'), 'AVAILABLE' "
                        + "FROM generate_series(1, ?) AS gs",
                tenantId, tierId, capacity
        );
        createdTierIds.add(tierId);
        return tierId;
    }

    private void printMetricLine(
            String name,
            int ops,
            long wallMs,
            double opsPerSec,
            List<Long> latenciesMs,
            String notes
    ) {
        System.out.printf(
                "%s: ops=%d wallMs=%d throughput=%.1f/s p50=%dms p95=%dms p99=%dms (%s)%n",
                name, ops, wallMs, opsPerSec,
                percentile(latenciesMs, 50),
                percentile(latenciesMs, 95),
                percentile(latenciesMs, 99),
                notes
        );
    }

    private long percentile(List<Long> values, int p) {
        if (values.isEmpty()) {
            return 0L;
        }
        List<Long> sorted = new ArrayList<>(values);
        Collections.sort(sorted);
        int idx = (int) Math.ceil((p / 100.0d) * sorted.size()) - 1;
        return sorted.get(Math.max(0, Math.min(idx, sorted.size() - 1)));
    }
}
