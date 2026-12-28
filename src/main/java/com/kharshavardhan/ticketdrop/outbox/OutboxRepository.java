package com.kharshavardhan.ticketdrop.outbox;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.util.Map;
import java.util.UUID;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;

@Repository
public class OutboxRepository {

    private final JdbcTemplate jdbcTemplate;
    private final ObjectMapper objectMapper;

    public OutboxRepository(JdbcTemplate jdbcTemplate, ObjectMapper objectMapper) {
        this.jdbcTemplate = jdbcTemplate;
        this.objectMapper = objectMapper;
    }

    public UUID insertEvent(
            UUID tenantId,
            String aggregateType,
            UUID aggregateId,
            String eventType,
            Map<String, Object> payload,
            Map<String, Object> headers
    ) {
        String payloadJson = toJson(payload);
        String headersJson = toJson(headers);
        UUID eventId = jdbcTemplate.queryForObject(
                "INSERT INTO outbox_events ("
                        + "tenant_id, aggregate_type, aggregate_id, event_type, payload, headers, status"
                        + ") VALUES (?, ?, ?, ?, ?::jsonb, ?::jsonb, 'PENDING') RETURNING id",
                UUID.class,
                tenantId,
                aggregateType,
                aggregateId,
                eventType,
                payloadJson,
                headersJson
        );
        if (eventId == null) {
            throw new IllegalStateException("Failed to insert outbox event");
        }
        return eventId;
    }

    private String toJson(Map<String, Object> map) {
        try {
            return objectMapper.writeValueAsString(map);
        } catch (JsonProcessingException ex) {
            throw new IllegalStateException("Failed to serialize outbox JSON payload", ex);
        }
    }
}
