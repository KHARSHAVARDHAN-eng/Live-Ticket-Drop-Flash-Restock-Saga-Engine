package com.kharshavardhan.ticketdrop.outbox;

import com.kharshavardhan.ticketdrop.config.OutboxProperties;
import java.util.LinkedHashMap;
import java.util.Map;
import org.springframework.data.redis.connection.stream.RecordId;
import org.springframework.data.redis.connection.stream.StreamRecords;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Component;

@Component
public class RedisStreamOutboxPublisher implements OutboxStreamPublisher {

    private final StringRedisTemplate redisTemplate;
    private final OutboxProperties outboxProperties;

    public RedisStreamOutboxPublisher(StringRedisTemplate redisTemplate, OutboxProperties outboxProperties) {
        this.redisTemplate = redisTemplate;
        this.outboxProperties = outboxProperties;
    }

    @Override
    public String publish(OutboxEventRow event) {
        Map<String, String> fields = new LinkedHashMap<>();
        fields.put("eventId", event.id().toString());
        fields.put("tenantId", event.tenantId().toString());
        fields.put("aggregateType", event.aggregateType());
        fields.put("aggregateId", event.aggregateId().toString());
        fields.put("eventType", event.eventType());
        fields.put("payload", event.payloadJson());
        fields.put("headers", event.headersJson());
        fields.put("createdAt", event.createdAt().toString());

        RecordId recordId = redisTemplate.opsForStream().add(
                StreamRecords.string(fields).withStreamKey(outboxProperties.streamKey())
        );
        if (recordId == null) {
            throw new IllegalStateException("Redis XADD returned null RecordId for event " + event.id());
        }
        redisTemplate.opsForStream().trim(outboxProperties.streamKey(), outboxProperties.streamMaxLen(), true);
        return recordId.getValue();
    }

    @Override
    public String publishToDlq(Map<String, String> fields) {
        RecordId recordId = redisTemplate.opsForStream().add(
                StreamRecords.string(fields).withStreamKey(outboxProperties.dlqStreamKey())
        );
        if (recordId == null) {
            throw new IllegalStateException("Redis DLQ XADD returned null RecordId");
        }
        redisTemplate.opsForStream().trim(outboxProperties.dlqStreamKey(), outboxProperties.streamMaxLen(), true);
        return recordId.getValue();
    }
}
