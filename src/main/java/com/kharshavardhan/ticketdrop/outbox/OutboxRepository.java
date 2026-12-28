package com.kharshavardhan.ticketdrop.outbox;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.util.List;
import java.util.Map;
import java.util.Optional;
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

    public List<UUID> findPendingCandidateIds(int limit) {
        return jdbcTemplate.queryForList(
                "SELECT id FROM outbox_events "
                        + "WHERE status = 'PENDING' AND next_attempt_at <= NOW() "
                        + "ORDER BY next_attempt_at ASC, created_at ASC, id ASC "
                        + "LIMIT ?",
                UUID.class,
                limit
        );
    }

    public Optional<OutboxEventRow> lockPendingEventSkipLocked(UUID eventId) {
        List<OutboxEventRow> rows = jdbcTemplate.query(
                "SELECT id, tenant_id, aggregate_type, aggregate_id, event_type, "
                        + "payload::text AS payload, headers::text AS headers, status, "
                        + "retry_count, max_retries, next_attempt_at, published_at, last_error, created_at "
                        + "FROM outbox_events "
                        + "WHERE id = ? AND status = 'PENDING' AND next_attempt_at <= NOW() "
                        + "FOR UPDATE SKIP LOCKED",
                (rs, rowNum) -> mapRow(rs),
                eventId
        );
        return rows.stream().findFirst();
    }

    public void markPublished(UUID eventId) {
        jdbcTemplate.update(
                "UPDATE outbox_events "
                        + "SET status = 'PUBLISHED', published_at = NOW(), last_error = NULL "
                        + "WHERE id = ?",
                eventId
        );
    }

    public void scheduleRetry(UUID eventId, int retryCount, long backoffMs, String lastError) {
        double backoffSeconds = Math.max(0.05d, backoffMs / 1000.0d);
        jdbcTemplate.update(
                "UPDATE outbox_events "
                        + "SET status = 'PENDING', retry_count = ?, "
                        + "next_attempt_at = NOW() + make_interval(secs => ?), "
                        + "published_at = NULL, last_error = ? "
                        + "WHERE id = ?",
                retryCount,
                backoffSeconds,
                truncateError(lastError),
                eventId
        );
    }

    public void markDeadLetter(UUID eventId, int retryCount, String lastError) {
        jdbcTemplate.update(
                "UPDATE outbox_events "
                        + "SET status = 'DEAD_LETTER', retry_count = ?, published_at = NULL, last_error = ? "
                        + "WHERE id = ?",
                retryCount,
                truncateError(lastError),
                eventId
        );
    }

    private OutboxEventRow mapRow(ResultSet rs) throws SQLException {
        return new OutboxEventRow(
                rs.getObject("id", UUID.class),
                rs.getObject("tenant_id", UUID.class),
                rs.getString("aggregate_type"),
                rs.getObject("aggregate_id", UUID.class),
                rs.getString("event_type"),
                rs.getString("payload"),
                rs.getString("headers"),
                rs.getString("status"),
                rs.getInt("retry_count"),
                rs.getInt("max_retries"),
                toInstant(rs, "next_attempt_at"),
                toInstant(rs, "published_at"),
                rs.getString("last_error"),
                toInstant(rs, "created_at")
        );
    }

    private Instant toInstant(ResultSet rs, String column) throws SQLException {
        OffsetDateTime odt = rs.getObject(column, OffsetDateTime.class);
        return odt == null ? null : odt.toInstant();
    }

    private String truncateError(String message) {
        if (message == null || message.isBlank()) {
            return "Unknown dispatch failure";
        }
        String singleLine = message.replace('\n', ' ').replace('\r', ' ').trim();
        return singleLine.length() > 500 ? singleLine.substring(0, 500) : singleLine;
    }

    private String toJson(Map<String, Object> map) {
        try {
            return objectMapper.writeValueAsString(map);
        } catch (JsonProcessingException ex) {
            throw new IllegalStateException("Failed to serialize outbox JSON payload", ex);
        }
    }
}
