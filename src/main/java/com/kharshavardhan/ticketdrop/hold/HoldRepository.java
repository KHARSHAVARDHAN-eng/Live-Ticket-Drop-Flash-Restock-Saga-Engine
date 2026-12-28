package com.kharshavardhan.ticketdrop.hold;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.stereotype.Repository;

@Repository
public class HoldRepository {

    public record DropRow(
            UUID id,
            UUID tenantId,
            String status,
            Instant opensAt,
            Instant closesAt,
            int holdTtlSeconds,
            int maxTicketsPerCustomer
    ) {
    }

    public record TierRow(
            UUID id,
            UUID tenantId,
            UUID dropId,
            long priceCents,
            String currency,
            int totalCapacity,
            int availableQuantity,
            int heldQuantity,
            int soldQuantity,
            String seatingMode,
            long version
    ) {
    }

    public record TierStockUpdate(
            int availableQuantity,
            long version
    ) {
    }

    public record SeatRow(
            UUID id,
            String section,
            String rowLabel,
            String seatNumber,
            String status
    ) {
        public SeatSummary toSummary() {
            return new SeatSummary(id, section, rowLabel, seatNumber);
        }
    }

    public record ReservationRow(
            UUID id,
            UUID tenantId,
            UUID dropId,
            UUID tierId,
            String customerId,
            int quantity,
            long unitPriceCents,
            long totalPriceCents,
            String currency,
            HoldStatus status,
            UUID holdToken,
            Instant holdExpiresAt,
            Instant releasedAt,
            String releaseReason,
            Instant createdAt,
            Instant updatedAt
    ) {
    }

    private final JdbcTemplate jdbcTemplate;
    private final NamedParameterJdbcTemplate namedJdbcTemplate;

    public HoldRepository(JdbcTemplate jdbcTemplate, NamedParameterJdbcTemplate namedJdbcTemplate) {
        this.jdbcTemplate = jdbcTemplate;
        this.namedJdbcTemplate = namedJdbcTemplate;
    }

    public boolean isActiveTenant(UUID tenantId) {
        Boolean exists = jdbcTemplate.queryForObject(
                "SELECT EXISTS(SELECT 1 FROM tenants WHERE id = ? AND status = 'ACTIVE')",
                Boolean.class,
                tenantId
        );
        return Boolean.TRUE.equals(exists);
    }

    public Optional<DropRow> findDrop(UUID tenantId, UUID dropId) {
        List<DropRow> rows = jdbcTemplate.query(
                "SELECT id, tenant_id, status, opens_at, closes_at, hold_ttl_seconds, max_tickets_per_customer "
                        + "FROM drops WHERE id = ? AND tenant_id = ?",
                (rs, rowNum) -> new DropRow(
                        rs.getObject("id", UUID.class),
                        rs.getObject("tenant_id", UUID.class),
                        rs.getString("status"),
                        toInstant(rs, "opens_at"),
                        toInstant(rs, "closes_at"),
                        rs.getInt("hold_ttl_seconds"),
                        rs.getInt("max_tickets_per_customer")
                ),
                dropId,
                tenantId
        );
        return rows.stream().findFirst();
    }

    public void acquireCustomerAdvisoryLock(UUID tenantId, UUID dropId, String customerId) {
        String lockKey = tenantId + ":" + dropId + ":" + customerId;
        jdbcTemplate.query(
                "SELECT pg_advisory_xact_lock(hashtextextended(?, 0))",
                rs -> null,
                lockKey
        );
    }

    public Optional<TierRow> lockTierForUpdate(UUID tenantId, UUID dropId, UUID tierId) {
        List<TierRow> rows = jdbcTemplate.query(
                "SELECT id, tenant_id, drop_id, price_cents, currency, total_capacity, "
                        + "available_quantity, held_quantity, sold_quantity, seating_mode, version "
                        + "FROM ticket_tiers WHERE id = ? AND drop_id = ? AND tenant_id = ? "
                        + "FOR UPDATE",
                (rs, rowNum) -> mapTier(rs),
                tierId,
                dropId,
                tenantId
        );
        return rows.stream().findFirst();
    }

    public Optional<TierRow> lockTierByIdForUpdate(UUID tenantId, UUID tierId) {
        List<TierRow> rows = jdbcTemplate.query(
                "SELECT id, tenant_id, drop_id, price_cents, currency, total_capacity, "
                        + "available_quantity, held_quantity, sold_quantity, seating_mode, version "
                        + "FROM ticket_tiers WHERE id = ? AND tenant_id = ? "
                        + "FOR UPDATE",
                (rs, rowNum) -> mapTier(rs),
                tierId,
                tenantId
        );
        return rows.stream().findFirst();
    }

    public int sumActiveCustomerQuantity(UUID tenantId, UUID dropId, String customerId) {
        Integer total = jdbcTemplate.queryForObject(
                "SELECT COALESCE(SUM(quantity), 0) FROM reservations "
                        + "WHERE tenant_id = ? AND drop_id = ? AND customer_id = ? "
                        + "AND status IN ('HELD', 'PAYMENT_PENDING', 'CONFIRMED')",
                Integer.class,
                tenantId,
                dropId,
                customerId
        );
        return total == null ? 0 : total;
    }

    public List<SeatRow> lockSpecificSeatsForUpdate(UUID tenantId, UUID tierId, List<UUID> sortedSeatIds) {
        return namedJdbcTemplate.query(
                "SELECT id, section, row_label, seat_number, status "
                        + "FROM seat_inventory "
                        + "WHERE tenant_id = :tenantId AND tier_id = :tierId AND id IN (:seatIds) "
                        + "ORDER BY id ASC "
                        + "FOR UPDATE",
                Map.of(
                        "tenantId", tenantId,
                        "tierId", tierId,
                        "seatIds", sortedSeatIds
                ),
                (rs, rowNum) -> mapSeat(rs)
        );
    }

    public List<SeatRow> lockAvailableSeatsSkipLocked(UUID tenantId, UUID tierId, int quantity) {
        return jdbcTemplate.query(
                "SELECT id, section, row_label, seat_number, status "
                        + "FROM seat_inventory "
                        + "WHERE tenant_id = ? AND tier_id = ? AND status = 'AVAILABLE' "
                        + "ORDER BY section ASC, row_label ASC, seat_number ASC, id ASC "
                        + "LIMIT ? "
                        + "FOR UPDATE SKIP LOCKED",
                (rs, rowNum) -> mapSeat(rs),
                tenantId,
                tierId,
                quantity
        );
    }

    public ReservationRow insertReservation(
            UUID tenantId,
            UUID dropId,
            UUID tierId,
            String customerId,
            int quantity,
            long unitPriceCents,
            String currency,
            int holdTtlSeconds
    ) {
        long totalPriceCents = Math.multiplyExact(unitPriceCents, (long) quantity);
        return jdbcTemplate.queryForObject(
                "INSERT INTO reservations ("
                        + "tenant_id, drop_id, tier_id, customer_id, quantity, "
                        + "unit_price_cents, total_price_cents, currency, status, hold_expires_at"
                        + ") VALUES ("
                        + "?, ?, ?, ?, ?, ?, ?, ?, 'HELD', NOW() + make_interval(secs => ?)"
                        + ") RETURNING id, tenant_id, drop_id, tier_id, customer_id, quantity, "
                        + "unit_price_cents, total_price_cents, currency, status, hold_token, "
                        + "hold_expires_at, released_at, release_reason, created_at, updated_at",
                (rs, rowNum) -> mapReservation(rs),
                tenantId,
                dropId,
                tierId,
                customerId,
                quantity,
                unitPriceCents,
                totalPriceCents,
                currency,
                holdTtlSeconds
        );
    }

    public int markSeatsHeld(
            UUID tenantId,
            UUID reservationId,
            Instant holdExpiresAt,
            List<UUID> seatIds
    ) {
        return namedJdbcTemplate.update(
                "UPDATE seat_inventory "
                        + "SET status = 'HELD', current_reservation_id = :reservationId, "
                        + "hold_expires_at = :holdExpiresAt, version = version + 1 "
                        + "WHERE tenant_id = :tenantId AND id IN (:seatIds) AND status = 'AVAILABLE'",
                Map.of(
                        "tenantId", tenantId,
                        "reservationId", reservationId,
                        "holdExpiresAt", OffsetDateTime.ofInstant(holdExpiresAt, java.time.ZoneOffset.UTC),
                        "seatIds", seatIds
                )
        );
    }

    public TierStockUpdate decrementTierAvailable(UUID tenantId, UUID tierId, int quantity) {
        return jdbcTemplate.queryForObject(
                "UPDATE ticket_tiers "
                        + "SET available_quantity = available_quantity - ?, "
                        + "held_quantity = held_quantity + ?, "
                        + "version = version + 1 "
                        + "WHERE id = ? AND tenant_id = ? "
                        + "RETURNING available_quantity, version",
                (rs, rowNum) -> new TierStockUpdate(rs.getInt("available_quantity"), rs.getLong("version")),
                quantity,
                quantity,
                tierId,
                tenantId
        );
    }

    public TierStockUpdate restoreTierAvailable(UUID tenantId, UUID tierId, int quantity) {
        return jdbcTemplate.queryForObject(
                "UPDATE ticket_tiers "
                        + "SET available_quantity = available_quantity + ?, "
                        + "held_quantity = held_quantity - ?, "
                        + "version = version + 1 "
                        + "WHERE id = ? AND tenant_id = ? "
                        + "RETURNING available_quantity, version",
                (rs, rowNum) -> new TierStockUpdate(rs.getInt("available_quantity"), rs.getLong("version")),
                quantity,
                quantity,
                tierId,
                tenantId
        );
    }

    public Optional<ReservationRow> findReservationByHoldToken(UUID tenantId, UUID holdToken) {
        List<ReservationRow> rows = jdbcTemplate.query(
                "SELECT id, tenant_id, drop_id, tier_id, customer_id, quantity, "
                        + "unit_price_cents, total_price_cents, currency, status, hold_token, "
                        + "hold_expires_at, released_at, release_reason, created_at, updated_at "
                        + "FROM reservations WHERE tenant_id = ? AND hold_token = ?",
                (rs, rowNum) -> mapReservation(rs),
                tenantId,
                holdToken
        );
        return rows.stream().findFirst();
    }

    public Optional<ReservationRow> lockReservationByHoldTokenForUpdate(UUID tenantId, UUID holdToken) {
        List<ReservationRow> rows = jdbcTemplate.query(
                "SELECT id, tenant_id, drop_id, tier_id, customer_id, quantity, "
                        + "unit_price_cents, total_price_cents, currency, status, hold_token, "
                        + "hold_expires_at, released_at, release_reason, created_at, updated_at "
                        + "FROM reservations WHERE tenant_id = ? AND hold_token = ? "
                        + "FOR UPDATE",
                (rs, rowNum) -> mapReservation(rs),
                tenantId,
                holdToken
        );
        return rows.stream().findFirst();
    }

    public List<UUID> findExpiredHoldCandidateIds(int limit) {
        return jdbcTemplate.queryForList(
                "SELECT id FROM reservations "
                        + "WHERE status = 'HELD' AND hold_expires_at <= NOW() "
                        + "ORDER BY hold_expires_at ASC, id ASC "
                        + "LIMIT ?",
                UUID.class,
                limit
        );
    }

    public Optional<ReservationRow> lockExpiredHoldSkipLocked(UUID reservationId) {
        List<ReservationRow> rows = jdbcTemplate.query(
                "SELECT id, tenant_id, drop_id, tier_id, customer_id, quantity, "
                        + "unit_price_cents, total_price_cents, currency, status, hold_token, "
                        + "hold_expires_at, released_at, release_reason, created_at, updated_at "
                        + "FROM reservations "
                        + "WHERE id = ? AND status = 'HELD' AND hold_expires_at <= NOW() "
                        + "FOR UPDATE SKIP LOCKED",
                (rs, rowNum) -> mapReservation(rs),
                reservationId
        );
        return rows.stream().findFirst();
    }

    public List<SeatRow> findSeatsByReservation(UUID tenantId, UUID reservationId) {
        return jdbcTemplate.query(
                "SELECT id, section, row_label, seat_number, status "
                        + "FROM seat_inventory "
                        + "WHERE tenant_id = ? AND current_reservation_id = ? "
                        + "ORDER BY section ASC, row_label ASC, seat_number ASC, id ASC",
                (rs, rowNum) -> mapSeat(rs),
                tenantId,
                reservationId
        );
    }

    public List<SeatRow> lockSeatsByReservationOrdered(UUID tenantId, UUID reservationId) {
        return jdbcTemplate.query(
                "SELECT id, section, row_label, seat_number, status "
                        + "FROM seat_inventory "
                        + "WHERE tenant_id = ? AND current_reservation_id = ? "
                        + "ORDER BY id ASC "
                        + "FOR UPDATE",
                (rs, rowNum) -> mapSeat(rs),
                tenantId,
                reservationId
        );
    }

    public int releaseSeatsForReservation(UUID tenantId, UUID reservationId) {
        return jdbcTemplate.update(
                "UPDATE seat_inventory "
                        + "SET status = 'AVAILABLE', current_reservation_id = NULL, "
                        + "hold_expires_at = NULL, version = version + 1 "
                        + "WHERE tenant_id = ? AND current_reservation_id = ? AND status = 'HELD'",
                tenantId,
                reservationId
        );
    }

    public ReservationRow markReservationReleased(
            UUID tenantId,
            UUID reservationId,
            HoldStatus targetStatus,
            String releaseReason
    ) {
        return jdbcTemplate.queryForObject(
                "UPDATE reservations "
                        + "SET status = ?, released_at = NOW(), release_reason = ?, version = version + 1 "
                        + "WHERE id = ? AND tenant_id = ? AND status = 'HELD' "
                        + "RETURNING id, tenant_id, drop_id, tier_id, customer_id, quantity, "
                        + "unit_price_cents, total_price_cents, currency, status, hold_token, "
                        + "hold_expires_at, released_at, release_reason, created_at, updated_at",
                (rs, rowNum) -> mapReservation(rs),
                targetStatus.name(),
                releaseReason,
                reservationId,
                tenantId
        );
    }

    public Optional<ReservationRow> findReservationById(UUID tenantId, UUID reservationId) {
        List<ReservationRow> rows = jdbcTemplate.query(
                "SELECT id, tenant_id, drop_id, tier_id, customer_id, quantity, "
                        + "unit_price_cents, total_price_cents, currency, status, hold_token, "
                        + "hold_expires_at, released_at, release_reason, created_at, updated_at "
                        + "FROM reservations WHERE tenant_id = ? AND id = ?",
                (rs, rowNum) -> mapReservation(rs),
                tenantId,
                reservationId
        );
        return rows.stream().findFirst();
    }

    public Optional<ReservationRow> lockReservationByIdForUpdate(UUID tenantId, UUID reservationId) {
        List<ReservationRow> rows = jdbcTemplate.query(
                "SELECT id, tenant_id, drop_id, tier_id, customer_id, quantity, "
                        + "unit_price_cents, total_price_cents, currency, status, hold_token, "
                        + "hold_expires_at, released_at, release_reason, created_at, updated_at "
                        + "FROM reservations WHERE tenant_id = ? AND id = ? "
                        + "FOR UPDATE",
                (rs, rowNum) -> mapReservation(rs),
                tenantId,
                reservationId
        );
        return rows.stream().findFirst();
    }

    public ReservationRow markReservationPaymentPending(
            UUID tenantId,
            UUID reservationId,
            int paymentTimeoutSeconds
    ) {
        return jdbcTemplate.queryForObject(
                "UPDATE reservations "
                        + "SET status = 'PAYMENT_PENDING', "
                        + "hold_expires_at = GREATEST(hold_expires_at, NOW() + make_interval(secs => ?)), "
                        + "version = version + 1 "
                        + "WHERE id = ? AND tenant_id = ? AND status = 'HELD' "
                        + "RETURNING id, tenant_id, drop_id, tier_id, customer_id, quantity, "
                        + "unit_price_cents, total_price_cents, currency, status, hold_token, "
                        + "hold_expires_at, released_at, release_reason, created_at, updated_at",
                (rs, rowNum) -> mapReservation(rs),
                paymentTimeoutSeconds,
                reservationId,
                tenantId
        );
    }

    public int extendSeatHoldExpiry(UUID tenantId, UUID reservationId, Instant holdExpiresAt) {
        return jdbcTemplate.update(
                "UPDATE seat_inventory "
                        + "SET hold_expires_at = ?, version = version + 1 "
                        + "WHERE tenant_id = ? AND current_reservation_id = ? AND status = 'HELD'",
                OffsetDateTime.ofInstant(holdExpiresAt, java.time.ZoneOffset.UTC),
                tenantId,
                reservationId
        );
    }

    public int markSeatsSold(UUID tenantId, UUID reservationId) {
        return jdbcTemplate.update(
                "UPDATE seat_inventory "
                        + "SET status = 'SOLD', hold_expires_at = NULL, version = version + 1 "
                        + "WHERE tenant_id = ? AND current_reservation_id = ? AND status = 'HELD'",
                tenantId,
                reservationId
        );
    }

    public TierStockUpdate convertTierHeldToSold(UUID tenantId, UUID tierId, int quantity) {
        return jdbcTemplate.queryForObject(
                "UPDATE ticket_tiers "
                        + "SET held_quantity = held_quantity - ?, "
                        + "sold_quantity = sold_quantity + ?, "
                        + "version = version + 1 "
                        + "WHERE id = ? AND tenant_id = ? "
                        + "RETURNING available_quantity, version",
                (rs, rowNum) -> new TierStockUpdate(rs.getInt("available_quantity"), rs.getLong("version")),
                quantity,
                quantity,
                tierId,
                tenantId
        );
    }

    public ReservationRow markReservationConfirmed(UUID tenantId, UUID reservationId) {
        return jdbcTemplate.queryForObject(
                "UPDATE reservations "
                        + "SET status = 'CONFIRMED', confirmed_at = NOW(), version = version + 1 "
                        + "WHERE id = ? AND tenant_id = ? AND status IN ('HELD', 'PAYMENT_PENDING') "
                        + "RETURNING id, tenant_id, drop_id, tier_id, customer_id, quantity, "
                        + "unit_price_cents, total_price_cents, currency, status, hold_token, "
                        + "hold_expires_at, released_at, release_reason, created_at, updated_at",
                (rs, rowNum) -> mapReservation(rs),
                reservationId,
                tenantId
        );
    }

    public ReservationRow markReservationCompensated(
            UUID tenantId,
            UUID reservationId,
            HoldStatus targetStatus,
            String releaseReason
    ) {
        return jdbcTemplate.queryForObject(
                "UPDATE reservations "
                        + "SET status = ?, released_at = NOW(), release_reason = ?, version = version + 1 "
                        + "WHERE id = ? AND tenant_id = ? AND status IN ('HELD', 'PAYMENT_PENDING') "
                        + "RETURNING id, tenant_id, drop_id, tier_id, customer_id, quantity, "
                        + "unit_price_cents, total_price_cents, currency, status, hold_token, "
                        + "hold_expires_at, released_at, release_reason, created_at, updated_at",
                (rs, rowNum) -> mapReservation(rs),
                targetStatus.name(),
                releaseReason,
                reservationId,
                tenantId
        );
    }

    public Instant dbNow() {
        OffsetDateTime now = jdbcTemplate.queryForObject("SELECT NOW()", OffsetDateTime.class);
        return now == null ? Instant.now() : now.toInstant();
    }

    private TierRow mapTier(ResultSet rs) throws SQLException {
        return new TierRow(
                rs.getObject("id", UUID.class),
                rs.getObject("tenant_id", UUID.class),
                rs.getObject("drop_id", UUID.class),
                rs.getLong("price_cents"),
                rs.getString("currency").trim(),
                rs.getInt("total_capacity"),
                rs.getInt("available_quantity"),
                rs.getInt("held_quantity"),
                rs.getInt("sold_quantity"),
                rs.getString("seating_mode"),
                rs.getLong("version")
        );
    }

    private SeatRow mapSeat(ResultSet rs) throws SQLException {
        return new SeatRow(
                rs.getObject("id", UUID.class),
                rs.getString("section"),
                rs.getString("row_label"),
                rs.getString("seat_number"),
                rs.getString("status")
        );
    }

    private ReservationRow mapReservation(ResultSet rs) throws SQLException {
        return new ReservationRow(
                rs.getObject("id", UUID.class),
                rs.getObject("tenant_id", UUID.class),
                rs.getObject("drop_id", UUID.class),
                rs.getObject("tier_id", UUID.class),
                rs.getString("customer_id"),
                rs.getInt("quantity"),
                rs.getLong("unit_price_cents"),
                rs.getLong("total_price_cents"),
                rs.getString("currency").trim(),
                HoldStatus.valueOf(rs.getString("status")),
                rs.getObject("hold_token", UUID.class),
                toInstant(rs, "hold_expires_at"),
                toInstant(rs, "released_at"),
                rs.getString("release_reason"),
                toInstant(rs, "created_at"),
                toInstant(rs, "updated_at")
        );
    }

    private Instant toInstant(ResultSet rs, String column) throws SQLException {
        OffsetDateTime odt = rs.getObject(column, OffsetDateTime.class);
        return odt == null ? null : odt.toInstant();
    }
}
