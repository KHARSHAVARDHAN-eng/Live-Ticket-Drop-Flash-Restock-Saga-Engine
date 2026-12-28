package com.kharshavardhan.ticketdrop.reconciliation;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.util.List;
import java.util.UUID;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;

@Repository
public class ReconciliationRepository {

    public record TierAuditSnapshot(
            UUID tierId,
            UUID dropId,
            String tierCode,
            String seatingMode,
            int tierTotalCapacity,
            int tierAvailable,
            int tierHeld,
            int tierSold,
            int seatTotal,
            int seatAvailable,
            int seatHeld,
            int seatSold,
            int activeReservationHeldQty,
            int confirmedReservationSoldQty
    ) {
    }

    public record OutboxBacklogStats(
            long pendingCount,
            long processingCount,
            long publishedCount,
            long deadLetterCount,
            long oldestPendingAgeSeconds,
            long consumedCount
    ) {
    }

    private final JdbcTemplate jdbcTemplate;

    public ReconciliationRepository(JdbcTemplate jdbcTemplate) {
        this.jdbcTemplate = jdbcTemplate;
    }

    public List<TierAuditSnapshot> findTierAuditSnapshots(UUID tenantId) {
        String sql = "WITH seat_agg AS ("
                + "  SELECT tier_id, "
                + "         COUNT(*) AS seat_total, "
                + "         COUNT(*) FILTER (WHERE status = 'AVAILABLE') AS seat_avail, "
                + "         COUNT(*) FILTER (WHERE status = 'HELD') AS seat_held, "
                + "         COUNT(*) FILTER (WHERE status = 'SOLD') AS seat_sold "
                + "  FROM seat_inventory "
                + "  WHERE (?::uuid IS NULL OR tenant_id = ?::uuid) "
                + "  GROUP BY tier_id"
                + "), res_agg AS ("
                + "  SELECT tier_id, "
                + "         COALESCE(SUM(quantity) FILTER (WHERE status IN ('HELD', 'PAYMENT_PENDING')), 0) "
                + "           AS res_held_qty, "
                + "         COALESCE(SUM(quantity) FILTER (WHERE status = 'CONFIRMED'), 0) "
                + "           AS res_sold_qty "
                + "  FROM reservations "
                + "  WHERE (?::uuid IS NULL OR tenant_id = ?::uuid) "
                + "  GROUP BY tier_id"
                + ") "
                + "SELECT t.id AS tier_id, t.drop_id, t.code AS tier_code, t.seating_mode, "
                + "       t.total_capacity, t.available_quantity, t.held_quantity, t.sold_quantity, "
                + "       COALESCE(s.seat_total, 0) AS seat_total, "
                + "       COALESCE(s.seat_avail, 0) AS seat_avail, "
                + "       COALESCE(s.seat_held, 0) AS seat_held, "
                + "       COALESCE(s.seat_sold, 0) AS seat_sold, "
                + "       COALESCE(r.res_held_qty, 0) AS res_held_qty, "
                + "       COALESCE(r.res_sold_qty, 0) AS res_sold_qty "
                + "FROM ticket_tiers t "
                + "LEFT JOIN seat_agg s ON s.tier_id = t.id "
                + "LEFT JOIN res_agg r ON r.tier_id = t.id "
                + "WHERE (?::uuid IS NULL OR t.tenant_id = ?::uuid) "
                + "ORDER BY t.drop_id, t.code";

        return jdbcTemplate.query(
                sql,
                (rs, rowNum) -> new TierAuditSnapshot(
                        rs.getObject("tier_id", UUID.class),
                        rs.getObject("drop_id", UUID.class),
                        rs.getString("tier_code"),
                        rs.getString("seating_mode"),
                        rs.getInt("total_capacity"),
                        rs.getInt("available_quantity"),
                        rs.getInt("held_quantity"),
                        rs.getInt("sold_quantity"),
                        rs.getInt("seat_total"),
                        rs.getInt("seat_avail"),
                        rs.getInt("seat_held"),
                        rs.getInt("seat_sold"),
                        rs.getInt("res_held_qty"),
                        rs.getInt("res_sold_qty")
                ),
                tenantId, tenantId, tenantId, tenantId, tenantId, tenantId
        );
    }

    public long countExpiredUnsweptHolds(UUID tenantId) {
        Long count = jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM reservations "
                        + "WHERE (?::uuid IS NULL OR tenant_id = ?::uuid) "
                        + "  AND status = 'HELD' AND hold_expires_at <= NOW()",
                Long.class,
                tenantId,
                tenantId
        );
        return count == null ? 0L : count;
    }

    public List<StuckSagaAnomaly> findStuckOrOrphanedSagas(UUID tenantId) {
        String sql = "SELECT s.id AS saga_id, s.saga_type, s.status AS saga_status, "
                + "       s.reservation_id, r.status AS reservation_status, "
                + "       s.payment_deadline_at, "
                + "       CASE "
                + "         WHEN s.status = 'COMPENSATING' THEN 'STUCK_COMPENSATING' "
                + "         WHEN s.status IN ('STARTED', 'IN_PROGRESS') "
                + "              AND s.payment_deadline_at IS NOT NULL "
                + "              AND s.payment_deadline_at <= NOW() THEN 'TIMED_OUT_ACTIVE' "
                + "         ELSE 'ORPHANED_RESERVATION_MISMATCH' "
                + "       END AS anomaly_type, "
                + "       s.updated_at "
                + "FROM saga_instances s "
                + "LEFT JOIN reservations r ON r.id = s.reservation_id AND r.tenant_id = s.tenant_id "
                + "WHERE (?::uuid IS NULL OR s.tenant_id = ?::uuid) "
                + "  AND ( "
                + "    s.status = 'COMPENSATING' "
                + "    OR (s.status IN ('STARTED', 'IN_PROGRESS') "
                + "        AND s.payment_deadline_at IS NOT NULL "
                + "        AND s.payment_deadline_at <= NOW()) "
                + "    OR (s.reservation_id IS NOT NULL AND s.status IN ('STARTED', 'IN_PROGRESS') "
                + "        AND r.status NOT IN ('HELD', 'PAYMENT_PENDING')) "
                + "    OR (s.reservation_id IS NOT NULL AND s.status = 'COMPLETED' "
                + "        AND r.status <> 'CONFIRMED') "
                + "  ) "
                + "UNION ALL "
                + "SELECT NULL::uuid AS saga_id, 'TICKET_RESERVATION' AS saga_type, 'MISSING' AS saga_status, "
                + "       r.id AS reservation_id, r.status AS reservation_status, "
                + "       r.hold_expires_at AS payment_deadline_at, "
                + "       'ORPHANED_PAYMENT_PENDING_RESERVATION' AS anomaly_type, "
                + "       r.updated_at "
                + "FROM reservations r "
                + "WHERE (?::uuid IS NULL OR r.tenant_id = ?::uuid) "
                + "  AND r.status = 'PAYMENT_PENDING' "
                + "  AND NOT EXISTS ( "
                + "    SELECT 1 FROM saga_instances s "
                + "    WHERE s.reservation_id = r.id AND s.tenant_id = r.tenant_id "
                + "  ) "
                + "ORDER BY updated_at ASC";

        return jdbcTemplate.query(
                sql,
                (rs, rowNum) -> new StuckSagaAnomaly(
                        rs.getObject("saga_id", UUID.class),
                        rs.getString("saga_type"),
                        rs.getString("saga_status"),
                        rs.getObject("reservation_id", UUID.class),
                        rs.getString("reservation_status"),
                        toInstant(rs, "payment_deadline_at"),
                        rs.getString("anomaly_type"),
                        toInstant(rs, "updated_at")
                ),
                tenantId, tenantId, tenantId, tenantId
        );
    }

    public OutboxBacklogStats getOutboxBacklogStats(UUID tenantId) {
        String sql = "SELECT "
                + "  COUNT(*) FILTER (WHERE status = 'PENDING') AS pending_cnt, "
                + "  COUNT(*) FILTER (WHERE status = 'PROCESSING') AS processing_cnt, "
                + "  COUNT(*) FILTER (WHERE status = 'PUBLISHED') AS published_cnt, "
                + "  COUNT(*) FILTER (WHERE status = 'DEAD_LETTER') AS dlq_cnt, "
                + "  COALESCE(FLOOR(EXTRACT(EPOCH FROM (NOW() - MIN(created_at) "
                + "    FILTER (WHERE status = 'PENDING')))), 0)::bigint AS oldest_pending_sec "
                + "FROM outbox_events "
                + "WHERE (?::uuid IS NULL OR tenant_id = ?::uuid)";

        OutboxBacklogStats partial = jdbcTemplate.queryForObject(
                sql,
                (rs, rowNum) -> new OutboxBacklogStats(
                        rs.getLong("pending_cnt"),
                        rs.getLong("processing_cnt"),
                        rs.getLong("published_cnt"),
                        rs.getLong("dlq_cnt"),
                        Math.max(0L, rs.getLong("oldest_pending_sec")),
                        0L
                ),
                tenantId,
                tenantId
        );

        Long consumed = jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM consumed_stream_events "
                        + "WHERE (?::uuid IS NULL OR tenant_id = ?::uuid)",
                Long.class,
                tenantId,
                tenantId
        );
        long consumedCnt = consumed == null ? 0L : consumed;
        if (partial == null) {
            return new OutboxBacklogStats(0L, 0L, 0L, 0L, 0L, consumedCnt);
        }
        return new OutboxBacklogStats(
                partial.pendingCount(),
                partial.processingCount(),
                partial.publishedCount(),
                partial.deadLetterCount(),
                partial.oldestPendingAgeSeconds(),
                consumedCnt
        );
    }

    public List<OutboxEventAuditItem> findRecentOutboxEvents(UUID tenantId, String statusFilter, int limit) {
        String sql = "SELECT id, aggregate_type, aggregate_id, event_type, status, "
                + "       retry_count, max_retries, last_error, next_attempt_at, published_at, created_at "
                + "FROM outbox_events "
                + "WHERE tenant_id = ? "
                + "  AND (?::text IS NULL OR status = ?::text) "
                + "ORDER BY created_at DESC, id DESC "
                + "LIMIT ?";

        return jdbcTemplate.query(
                sql,
                (rs, rowNum) -> new OutboxEventAuditItem(
                        rs.getObject("id", UUID.class),
                        rs.getString("aggregate_type"),
                        rs.getObject("aggregate_id", UUID.class),
                        rs.getString("event_type"),
                        rs.getString("status"),
                        rs.getInt("retry_count"),
                        rs.getInt("max_retries"),
                        rs.getString("last_error"),
                        toInstant(rs, "next_attempt_at"),
                        toInstant(rs, "published_at"),
                        toInstant(rs, "created_at")
                ),
                tenantId,
                statusFilter,
                statusFilter,
                limit
        );
    }

    private Instant toInstant(ResultSet rs, String column) throws SQLException {
        OffsetDateTime odt = rs.getObject(column, OffsetDateTime.class);
        return odt == null ? null : odt.toInstant();
    }
}
