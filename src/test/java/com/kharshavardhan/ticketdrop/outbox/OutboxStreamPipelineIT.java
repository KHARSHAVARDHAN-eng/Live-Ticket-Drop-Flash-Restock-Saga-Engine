package com.kharshavardhan.ticketdrop.outbox;

import static org.assertj.core.api.Assertions.assertThat;

import com.kharshavardhan.ticketdrop.config.OutboxProperties;
import com.kharshavardhan.ticketdrop.lifecycle.GracefulShutdownManager;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;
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

@SpringBootTest
class OutboxStreamPipelineIT {

    @Autowired
    private OutboxRepository outboxRepository;

    @Autowired
    private ConsumedEventRepository consumedEventRepository;

    @Autowired
    private StringRedisTemplate redisTemplate;

    @Autowired
    private GracefulShutdownManager shutdownManager;

    @Autowired
    private TransactionTemplate transactionTemplate;

    @Autowired
    private JdbcTemplate jdbcTemplate;

    private UUID tenantId;
    private String streamKey;
    private String dlqStreamKey;
    private String consumerGroup;
    private String leaseKey;
    private OutboxProperties testProps;
    private RedisStreamOutboxPublisher publisher;
    private RedisOutboxDispatcherLease lease;

    @BeforeEach
    void setUp() {
        tenantId = UUID.randomUUID();
        String suffix = tenantId.toString().substring(0, 8);
        streamKey = "ticketdrop:it:events:" + suffix;
        dlqStreamKey = "ticketdrop:it:events:dlq:" + suffix;
        consumerGroup = "it-group-" + suffix;
        leaseKey = "ticketdrop:it:outbox-lease:" + suffix;

        jdbcTemplate.update(
                "INSERT INTO tenants (id, slug, name, status, rate_limit_rps) VALUES (?, ?, ?, 'ACTIVE', 500)",
                tenantId,
                "outbox-it-" + suffix,
                "Outbox IT " + suffix
        );

        testProps = new OutboxProperties(
                true, 500L, 50, 10000L, leaseKey,
                200L, 2000L, streamKey, dlqStreamKey,
                1000L, true, 500L, 50, consumerGroup, 2
        );
        publisher = new RedisStreamOutboxPublisher(redisTemplate, testProps);
        lease = new RedisOutboxDispatcherLease(redisTemplate, testProps);
    }

    @AfterEach
    void tearDown() {
        redisTemplate.delete(List.of(streamKey, dlqStreamKey, leaseKey));
        jdbcTemplate.update("DELETE FROM consumed_stream_events WHERE tenant_id = ?", tenantId);
        jdbcTemplate.update("DELETE FROM outbox_events WHERE tenant_id = ?", tenantId);
        jdbcTemplate.update("DELETE FROM tenants WHERE id = ?", tenantId);
    }

    @Test
    void dispatchesOutboxToRedisStreamConsumesIdempotentlyAndDeduplicatesReplays() {
        UUID aggregateId = UUID.randomUUID();
        UUID eventId1 = outboxRepository.insertEvent(
                tenantId, "DROP", aggregateId, "FlashRestockApplied",
                Map.of("addedQuantity", 5), Map.of("schemaVersion", 1)
        );
        UUID eventId2 = outboxRepository.insertEvent(
                tenantId, "RESERVATION", UUID.randomUUID(), "HoldAcquired",
                Map.of("quantity", 2), Map.of("schemaVersion", 1)
        );

        OutboxDispatcher dispatcher = new OutboxDispatcher(
                outboxRepository, publisher, lease, testProps, shutdownManager, transactionTemplate
        );

        // Competing lease must cause dispatcher to skip cleanly
        redisTemplate.opsForValue().set(leaseKey, "other-dispatcher", Duration.ofSeconds(10));
        OutboxDispatchResult skipped = dispatcher.dispatchPendingBatch();
        assertThat(skipped.leaseAcquired()).isFalse();
        assertThat(skipped.published()).isZero();
        redisTemplate.delete(leaseKey);

        // Dispatch pending events to Redis Stream
        OutboxDispatchResult dispatched = dispatcher.dispatchPendingBatch();
        assertThat(dispatched.leaseAcquired()).isTrue();
        assertThat(dispatched.published()).isGreaterThanOrEqualTo(2);

        String status1 = jdbcTemplate.queryForObject(
                "SELECT status FROM outbox_events WHERE id = ?", String.class, eventId1
        );
        String status2 = jdbcTemplate.queryForObject(
                "SELECT status FROM outbox_events WHERE id = ?", String.class, eventId2
        );
        assertThat(status1).isEqualTo("PUBLISHED");
        assertThat(status2).isEqualTo("PUBLISHED");

        // Consume via idempotent Redis Stream consumer
        AtomicInteger handledCalls = new AtomicInteger();
        OutboxStreamConsumer consumer = new OutboxStreamConsumer(
                redisTemplate,
                consumedEventRepository,
                event -> handledCalls.incrementAndGet(),
                publisher,
                testProps,
                shutdownManager,
                transactionTemplate
        );

        StreamConsumeResult firstConsume = consumer.pollAndProcessBatch();
        assertThat(firstConsume.processed()).isGreaterThanOrEqualTo(2);
        assertThat(firstConsume.deduplicated()).isZero();
        assertThat(handledCalls.get()).isEqualTo(firstConsume.processed());

        // Simulate duplicate replay of eventId1 onto the Redis stream -> MUST deduplicate cleanly!
        redisTemplate.opsForStream().add(StreamRecords.string(Map.of(
                "eventId", eventId1.toString(),
                "tenantId", tenantId.toString(),
                "aggregateType", "DROP",
                "aggregateId", aggregateId.toString(),
                "eventType", "FlashRestockApplied",
                "payload", "{\"addedQuantity\":5}",
                "headers", "{\"schemaVersion\":1}"
        )).withStreamKey(streamKey));

        int callsBeforeReplay = handledCalls.get();
        StreamConsumeResult replayConsume = consumer.pollAndProcessBatch();
        assertThat(replayConsume.fetched()).isEqualTo(1);
        assertThat(replayConsume.deduplicated()).isEqualTo(1);
        assertThat(replayConsume.processed()).isZero();
        assertThat(handledCalls.get()).isEqualTo(callsBeforeReplay);

        Integer consumedRowsForEvent1 = jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM consumed_stream_events WHERE consumer_group = ? AND event_id = ?",
                Integer.class,
                consumerGroup,
                eventId1
        );
        assertThat(consumedRowsForEvent1).isEqualTo(1);
    }

    @Test
    void handlesPublisherExponentialBackoffToDeadLetterAndConsumerPoisonPillToRedisDlq() {
        // 1. Publisher fault injection -> retry with backoff then DEAD_LETTER
        UUID failingOutboxId = outboxRepository.insertEvent(
                tenantId, "DROP", UUID.randomUUID(), "FlashRestockApplied",
                Map.of("addedQuantity", 1), Map.of("schemaVersion", 1)
        );
        jdbcTemplate.update("UPDATE outbox_events SET max_retries = 2 WHERE id = ?", failingOutboxId);

        OutboxStreamPublisher failingPublisher = new OutboxStreamPublisher() {
            @Override
            public String publish(OutboxEventRow event) {
                throw new RuntimeException("Simulated broker outage");
            }

            @Override
            public String publishToDlq(Map<String, String> fields) {
                return publisher.publishToDlq(fields);
            }
        };

        OutboxDispatcher failingDispatcher = new OutboxDispatcher(
                outboxRepository, failingPublisher, lease, testProps, shutdownManager, transactionTemplate
        );

        // Attempt 1 -> stays PENDING with retry_count=1 and future next_attempt_at
        OutboxDispatchResult attempt1 = failingDispatcher.dispatchPendingBatch();
        assertThat(attempt1.retried()).isGreaterThanOrEqualTo(1);
        var afterAttempt1 = jdbcTemplate.queryForMap(
                "SELECT status, retry_count, last_error, (next_attempt_at > NOW()) AS backed_off "
                        + "FROM outbox_events WHERE id = ?",
                failingOutboxId
        );
        assertThat(afterAttempt1.get("status")).isEqualTo("PENDING");
        assertThat(((Number) afterAttempt1.get("retry_count")).intValue()).isEqualTo(1);
        assertThat(afterAttempt1.get("backed_off")).isEqualTo(Boolean.TRUE);
        assertThat((String) afterAttempt1.get("last_error")).contains("Simulated broker outage");

        // Fast-forward backoff window -> Attempt 2 exhausts max_retries=2 -> DEAD_LETTER
        jdbcTemplate.update(
                "UPDATE outbox_events SET next_attempt_at = NOW() - INTERVAL '1 second' WHERE id = ?",
                failingOutboxId
        );
        OutboxDispatchResult attempt2 = failingDispatcher.dispatchPendingBatch();
        assertThat(attempt2.deadLettered()).isGreaterThanOrEqualTo(1);
        var afterAttempt2 = jdbcTemplate.queryForMap(
                "SELECT status, retry_count, published_at FROM outbox_events WHERE id = ?",
                failingOutboxId
        );
        assertThat(afterAttempt2.get("status")).isEqualTo("DEAD_LETTER");
        assertThat(((Number) afterAttempt2.get("retry_count")).intValue()).isEqualTo(2);
        assertThat(afterAttempt2.get("published_at")).isNull();

        // 2. Consumer poison-pill fault injection -> retries in PEL then routes to Redis DLQ
        UUID poisonEventId = UUID.randomUUID();
        OutboxStreamConsumer poisonConsumer = new OutboxStreamConsumer(
                redisTemplate,
                consumedEventRepository,
                event -> {
                    throw new IllegalStateException("Downstream poison pill failure");
                },
                publisher,
                testProps,
                shutdownManager,
                transactionTemplate
        );
        poisonConsumer.ensureConsumerGroup();

        redisTemplate.opsForStream().add(StreamRecords.string(Map.of(
                "eventId", poisonEventId.toString(),
                "tenantId", tenantId.toString(),
                "aggregateType", "SAGA",
                "aggregateId", UUID.randomUUID().toString(),
                "eventType", "CheckoutConfirmed",
                "payload", "{\"poison\":true}",
                "headers", "{}"
        )).withStreamKey(streamKey));

        // Attempt 1 -> fails & rolls back consumed_stream_events, kept pending for retry
        StreamConsumeResult c1 = poisonConsumer.pollAndProcessBatch();
        assertThat(c1.retried()).isEqualTo(1);
        assertThat(c1.deadLettered()).isZero();

        // Attempt 2 (consumerMaxRetries = 2) -> routed to Redis DLQ stream and ACKed
        StreamConsumeResult c2 = poisonConsumer.pollAndProcessBatch();
        assertThat(c2.deadLettered()).isEqualTo(1);

        Long dlqSize = redisTemplate.opsForStream().size(dlqStreamKey);
        assertThat(dlqSize).isEqualTo(1L);

        Integer consumedPoisonRows = jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM consumed_stream_events WHERE event_id = ?",
                Integer.class,
                poisonEventId
        );
        assertThat(consumedPoisonRows).isZero();
    }
}
