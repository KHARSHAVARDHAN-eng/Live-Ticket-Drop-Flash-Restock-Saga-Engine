package com.kharshavardhan.ticketdrop.idempotency;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;

@Repository
public class IdempotencyRepository {

    private final JdbcTemplate jdbcTemplate;

    public IdempotencyRepository(JdbcTemplate jdbcTemplate) {
        this.jdbcTemplate = jdbcTemplate;
    }

    public Optional<IdempotencyRecord> findExisting(UUID tenantId, String operation, String idempotencyKey) {
        List<IdempotencyRecord> rows = jdbcTemplate.query(
                "SELECT request_hash, status, response_status, response_body::text AS response_body, resource_id "
                        + "FROM idempotency_keys "
                        + "WHERE tenant_id = ? AND operation = ? AND idempotency_key = ?",
                (rs, rowNum) -> mapRow(rs),
                tenantId,
                operation,
                idempotencyKey
        );
        return rows.stream().findFirst();
    }

    public boolean tryClaim(
            UUID tenantId,
            String operation,
            String idempotencyKey,
            String requestHash,
            int ttlHours
    ) {
        int inserted = jdbcTemplate.update(
                "INSERT INTO idempotency_keys ("
                        + "tenant_id, idempotency_key, operation, request_hash, status, locked_until, expires_at"
                        + ") VALUES ("
                        + "?, ?, ?, ?, 'IN_PROGRESS', NOW() + INTERVAL '30 seconds', "
                        + "NOW() + make_interval(hours => ?)"
                        + ") ON CONFLICT (tenant_id, operation, idempotency_key) DO NOTHING",
                tenantId,
                idempotencyKey,
                operation,
                requestHash,
                ttlHours
        );
        return inserted == 1;
    }

    public Optional<IdempotencyRecord> lockExisting(UUID tenantId, String operation, String idempotencyKey) {
        List<IdempotencyRecord> rows = jdbcTemplate.query(
                "SELECT request_hash, status, response_status, response_body::text AS response_body, resource_id "
                        + "FROM idempotency_keys "
                        + "WHERE tenant_id = ? AND operation = ? AND idempotency_key = ? "
                        + "FOR UPDATE",
                (rs, rowNum) -> mapRow(rs),
                tenantId,
                operation,
                idempotencyKey
        );
        return rows.stream().findFirst();
    }

    public void markCompleted(
            UUID tenantId,
            String operation,
            String idempotencyKey,
            int responseStatus,
            String responseBodyJson,
            UUID resourceId
    ) {
        int updated = jdbcTemplate.update(
                "UPDATE idempotency_keys "
                        + "SET status = 'COMPLETED', response_status = ?, response_body = ?::jsonb, "
                        + "resource_id = ?, locked_until = NULL "
                        + "WHERE tenant_id = ? AND operation = ? AND idempotency_key = ?",
                responseStatus,
                responseBodyJson,
                resourceId,
                tenantId,
                operation,
                idempotencyKey
        );
        if (updated != 1) {
            throw new IllegalStateException("Failed to complete idempotency key record");
        }
    }

    public int deleteExpiredBefore(OffsetDateTime cutoffUtc) {
        return jdbcTemplate.update(
                "DELETE FROM idempotency_keys WHERE expires_at <= ?",
                cutoffUtc.withOffsetSameInstant(ZoneOffset.UTC)
        );
    }

    private IdempotencyRecord mapRow(ResultSet rs) throws SQLException {
        Integer responseStatus = rs.getObject("response_status", Integer.class);
        UUID resourceId = rs.getObject("resource_id", UUID.class);
        return new IdempotencyRecord(
                rs.getString("request_hash"),
                rs.getString("status"),
                responseStatus,
                rs.getString("response_body"),
                resourceId
        );
    }
}
