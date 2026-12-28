package com.kharshavardhan.ticketdrop.outbox;

import com.kharshavardhan.ticketdrop.config.OutboxProperties;
import com.kharshavardhan.ticketdrop.lifecycle.GracefulShutdownManager;
import com.kharshavardhan.ticketdrop.observability.TicketDropMetrics;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.data.redis.connection.stream.Consumer;
import org.springframework.data.redis.connection.stream.MapRecord;
import org.springframework.data.redis.connection.stream.ReadOffset;
import org.springframework.data.redis.connection.stream.StreamOffset;
import org.springframework.data.redis.connection.stream.StreamReadOptions;
import org.springframework.data.redis.core.RedisCallback;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionTemplate;

@Service
public class OutboxStreamConsumer {

    private static final Logger LOGGER = LoggerFactory.getLogger(OutboxStreamConsumer.class);

    private enum RecordOutcome {
        PROCESSED,
        DEDUPLICATED,
        RETRIED,
        DEAD_LETTERED
    }

    private final StringRedisTemplate redisTemplate;
    private final ConsumedEventRepository consumedEventRepository;
    private final StreamEventHandler eventHandler;
    private final OutboxStreamPublisher streamPublisher;
    private final OutboxProperties outboxProperties;
    private final GracefulShutdownManager shutdownManager;
    private final TransactionTemplate transactionTemplate;
    private final TicketDropMetrics metrics;
    private final String consumerName;

    public OutboxStreamConsumer(
            StringRedisTemplate redisTemplate,
            ConsumedEventRepository consumedEventRepository,
            StreamEventHandler eventHandler,
            OutboxStreamPublisher streamPublisher,
            OutboxProperties outboxProperties,
            GracefulShutdownManager shutdownManager,
            TransactionTemplate transactionTemplate
    ) {
        this(
                redisTemplate,
                consumedEventRepository,
                eventHandler,
                streamPublisher,
                outboxProperties,
                shutdownManager,
                transactionTemplate,
                new TicketDropMetrics(new SimpleMeterRegistry())
        );
    }

    @Autowired
    public OutboxStreamConsumer(
            StringRedisTemplate redisTemplate,
            ConsumedEventRepository consumedEventRepository,
            StreamEventHandler eventHandler,
            OutboxStreamPublisher streamPublisher,
            OutboxProperties outboxProperties,
            GracefulShutdownManager shutdownManager,
            TransactionTemplate transactionTemplate,
            TicketDropMetrics metrics
    ) {
        this.redisTemplate = redisTemplate;
        this.consumedEventRepository = consumedEventRepository;
        this.eventHandler = eventHandler;
        this.streamPublisher = streamPublisher;
        this.outboxProperties = outboxProperties;
        this.shutdownManager = shutdownManager;
        this.transactionTemplate = transactionTemplate;
        this.metrics = metrics;
        this.consumerName = "consumer-" + UUID.randomUUID();
    }

    @Scheduled(fixedDelayString = "${ticketdrop.outbox.consumer-fixed-delay-ms:500}")
    public void scheduledConsume() {
        if (!outboxProperties.consumerEnabled() || shutdownManager.isShuttingDown()) {
            return;
        }
        pollAndProcessBatch();
    }

    public void ensureConsumerGroup() {
        String streamKey = outboxProperties.streamKey();
        String group = outboxProperties.consumerGroup();
        try {
            redisTemplate.execute((RedisCallback<String>) connection -> connection.streamCommands().xGroupCreate(
                    streamKey.getBytes(StandardCharsets.UTF_8),
                    group,
                    ReadOffset.from("0-0"),
                    true
            ));
        } catch (Exception ex) {
            if (!isBusyGroupError(ex)) {
                throw ex;
            }
        }
    }

    public StreamConsumeResult pollAndProcessBatch() {
        if (shutdownManager.isShuttingDown()) {
            return new StreamConsumeResult(0, 0, 0, 0, 0);
        }

        ensureConsumerGroup();
        List<MapRecord<String, Object, Object>> batch = new ArrayList<>();

        // 1. Retry any pending unacknowledged entries owned by this consumer
        List<MapRecord<String, Object, Object>> pending = readFromOffset(ReadOffset.from("0-0"));
        if (pending != null && !pending.isEmpty()) {
            batch.addAll(pending);
        }

        // 2. Read newly arrived stream entries for the consumer group
        int remaining = Math.max(0, outboxProperties.consumerBatchSize() - batch.size());
        if (remaining > 0) {
            List<MapRecord<String, Object, Object>> fresh = readFromOffset(ReadOffset.lastConsumed(), remaining);
            if (fresh != null && !fresh.isEmpty()) {
                batch.addAll(fresh);
            }
        }

        int processed = 0;
        int deduplicated = 0;
        int retried = 0;
        int deadLettered = 0;

        for (MapRecord<String, Object, Object> record : batch) {
            if (shutdownManager.isShuttingDown()) {
                break;
            }
            RecordOutcome outcome = processSingleRecord(record);
            switch (outcome) {
                case PROCESSED -> {
                    processed++;
                    metrics.recordStreamConsume("processed");
                }
                case DEDUPLICATED -> {
                    deduplicated++;
                    metrics.recordStreamConsume("deduplicated");
                }
                case RETRIED -> {
                    retried++;
                    metrics.recordStreamConsume("retried");
                }
                case DEAD_LETTERED -> {
                    deadLettered++;
                    metrics.recordStreamConsume("dead_letter");
                }
                default -> throw new IllegalStateException("Unexpected consume outcome: " + outcome);
            }
        }

        if (processed > 0 || deduplicated > 0 || retried > 0 || deadLettered > 0) {
            LOGGER.info("Stream consumer batch: fetched={}, processed={}, deduplicated={}, retried={}, dlq={}",
                    batch.size(), processed, deduplicated, retried, deadLettered);
        }
        return new StreamConsumeResult(batch.size(), processed, deduplicated, retried, deadLettered);
    }

    private List<MapRecord<String, Object, Object>> readFromOffset(ReadOffset offset) {
        return readFromOffset(offset, outboxProperties.consumerBatchSize());
    }

    @SuppressWarnings("unchecked")
    private List<MapRecord<String, Object, Object>> readFromOffset(ReadOffset offset, int count) {
        return redisTemplate.opsForStream().read(
                Consumer.from(outboxProperties.consumerGroup(), consumerName),
                StreamReadOptions.empty().count(count),
                StreamOffset.create(outboxProperties.streamKey(), offset)
        );
    }

    private RecordOutcome processSingleRecord(MapRecord<String, Object, Object> record) {
        String recordId = record.getId().getValue();
        ConsumedStreamEvent parsed;
        try {
            parsed = parseRecord(record);
        } catch (Exception ex) {
            routeToDlqAndAck(record, 1, "Malformed stream record: " + ex.getMessage());
            return RecordOutcome.DEAD_LETTERED;
        }

        try {
            Boolean newlyProcessed = transactionTemplate.execute(tx -> {
                boolean fresh = consumedEventRepository.tryRecordConsumed(
                        outboxProperties.consumerGroup(),
                        parsed
                );
                if (!fresh) {
                    return Boolean.FALSE;
                }
                eventHandler.handle(parsed);
                return Boolean.TRUE;
            });

            ackRecord(recordId);
            clearRetryKey(recordId);
            return Boolean.TRUE.equals(newlyProcessed) ? RecordOutcome.PROCESSED : RecordOutcome.DEDUPLICATED;
        } catch (Exception ex) {
            long attempts = incrementRetryCount(recordId);
            String errMsg = ex.getClass().getSimpleName() + ": "
                    + (ex.getMessage() == null ? "consumer failure" : ex.getMessage());
            if (attempts >= outboxProperties.consumerMaxRetries()) {
                LOGGER.error("Stream record {} (eventId={}) failed {} time(s); routing to DLQ: {}",
                        recordId, parsed.eventId(), attempts, errMsg);
                routeToDlqAndAck(record, attempts, errMsg);
                clearRetryKey(recordId);
                return RecordOutcome.DEAD_LETTERED;
            }
            LOGGER.warn("Stream record {} (eventId={}) failed on attempt {}/{}; keeping pending for retry: {}",
                    recordId, parsed.eventId(), attempts, outboxProperties.consumerMaxRetries(), errMsg);
            return RecordOutcome.RETRIED;
        }
    }

    private ConsumedStreamEvent parseRecord(MapRecord<String, Object, Object> record) {
        Map<Object, Object> raw = record.getValue();
        String eventIdStr = requireField(raw, "eventId");
        String tenantIdStr = requireField(raw, "tenantId");
        String aggregateType = requireField(raw, "aggregateType");
        String aggregateIdStr = requireField(raw, "aggregateId");
        String eventType = requireField(raw, "eventType");
        String payload = requireField(raw, "payload");
        String headers = raw.get("headers") == null ? "{}" : String.valueOf(raw.get("headers"));

        return new ConsumedStreamEvent(
                record.getId().getValue(),
                UUID.fromString(eventIdStr),
                UUID.fromString(tenantIdStr),
                aggregateType,
                UUID.fromString(aggregateIdStr),
                eventType,
                payload,
                headers
        );
    }

    private String requireField(Map<Object, Object> raw, String name) {
        Object val = raw.get(name);
        if (val == null || String.valueOf(val).isBlank()) {
            throw new IllegalArgumentException("Missing required field '" + name + "'");
        }
        return String.valueOf(val).trim();
    }

    private void routeToDlqAndAck(MapRecord<String, Object, Object> record, long attempts, String error) {
        Map<String, String> dlqFields = new LinkedHashMap<>();
        dlqFields.put("originalStream", outboxProperties.streamKey());
        dlqFields.put("originalRecordId", record.getId().getValue());
        dlqFields.put("consumerGroup", outboxProperties.consumerGroup());
        dlqFields.put("attempts", String.valueOf(attempts));
        dlqFields.put("error", error.length() > 500 ? error.substring(0, 500) : error);
        for (Map.Entry<Object, Object> entry : record.getValue().entrySet()) {
            dlqFields.put("orig_" + entry.getKey(), String.valueOf(entry.getValue()));
        }
        streamPublisher.publishToDlq(dlqFields);
        ackRecord(record.getId().getValue());
    }

    private void ackRecord(String recordId) {
        redisTemplate.opsForStream().acknowledge(
                outboxProperties.streamKey(),
                outboxProperties.consumerGroup(),
                recordId
        );
    }

    private long incrementRetryCount(String recordId) {
        String key = retryKey(recordId);
        Long count = redisTemplate.opsForValue().increment(key);
        redisTemplate.expire(key, Duration.ofHours(1));
        return count == null ? 1L : count;
    }

    private void clearRetryKey(String recordId) {
        redisTemplate.delete(retryKey(recordId));
    }

    private String retryKey(String recordId) {
        return "ticketdrop:consumer:retry:" + outboxProperties.consumerGroup() + ":" + recordId;
    }

    private boolean isBusyGroupError(Throwable ex) {
        Throwable cursor = ex;
        while (cursor != null) {
            String msg = cursor.getMessage();
            if (msg != null && msg.contains("BUSYGROUP")) {
                return true;
            }
            cursor = cursor.getCause();
        }
        return false;
    }
}
