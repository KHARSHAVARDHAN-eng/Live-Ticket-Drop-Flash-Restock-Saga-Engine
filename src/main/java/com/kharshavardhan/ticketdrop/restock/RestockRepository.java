package com.kharshavardhan.ticketdrop.restock;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.kharshavardhan.ticketdrop.hold.HoldRepository.DropRow;
import com.kharshavardhan.ticketdrop.hold.HoldRepository.TierRow;
import com.kharshavardhan.ticketdrop.hold.SeatSummary;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;

@Repository
public class RestockRepository {

    public static final String SAGA_TYPE_FLASH_RESTOCK = "FLASH_RESTOCK";

    private final JdbcTemplate jdbcTemplate;
    private final ObjectMapper objectMapper;

    public RestockRepository(JdbcTemplate jdbcTemplate, ObjectMapper objectMapper) {
        this.jdbcTemplate = jdbcTemplate;
        this.objectMapper = objectMapper;
    }

    public Optional<DropRow> lockDropForUpdate(UUID tenantId, UUID dropId) {
        List<DropRow> rows = jdbcTemplate.query(
                "SELECT id, tenant_id, status, opens_at, closes_at, hold_ttl_seconds, max_tickets_per_customer "
                        + "FROM drops WHERE id = ? AND tenant_id = ? FOR UPDATE",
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

    public DropRow activateScheduledDrop(UUID tenantId, UUID dropId) {
        return jdbcTemplate.queryForObject(
                "UPDATE drops "
                        + "SET status = 'LIVE', opens_at = LEAST(opens_at, NOW()), version = version + 1 "
                        + "WHERE id = ? AND tenant_id = ? "
                        + "RETURNING id, tenant_id, status, opens_at, closes_at, "
                        + "hold_ttl_seconds, max_tickets_per_customer",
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
    }

    public boolean seatCoordinateExists(UUID tierId, RestockSeatSpec seat) {
        Boolean exists = jdbcTemplate.queryForObject(
                "SELECT EXISTS(SELECT 1 FROM seat_inventory "
                        + "WHERE tier_id = ? AND section = ? AND row_label = ? AND seat_number = ?)",
                Boolean.class,
                tierId,
                seat.section(),
                seat.rowLabel(),
                seat.seatNumber()
        );
        return Boolean.TRUE.equals(exists);
    }

    public List<SeatSummary> insertAvailableSeats(UUID tenantId, UUID tierId, List<RestockSeatSpec> sortedSeats) {
        List<SeatSummary> inserted = new ArrayList<>(sortedSeats.size());
        for (RestockSeatSpec spec : sortedSeats) {
            UUID seatId = jdbcTemplate.queryForObject(
                    "INSERT INTO seat_inventory (tenant_id, tier_id, section, row_label, seat_number, status) "
                            + "VALUES (?, ?, ?, ?, ?, 'AVAILABLE') RETURNING id",
                    UUID.class,
                    tenantId,
                    tierId,
                    spec.section(),
                    spec.rowLabel(),
                    spec.seatNumber()
            );
            inserted.add(new SeatSummary(seatId, spec.section(), spec.rowLabel(), spec.seatNumber()));
        }
        return inserted;
    }

    public TierRow incrementTierCapacityAndAvailable(UUID tenantId, UUID tierId, int quantity) {
        return jdbcTemplate.queryForObject(
                "UPDATE ticket_tiers "
                        + "SET total_capacity = total_capacity + ?, "
                        + "available_quantity = available_quantity + ?, "
                        + "version = version + 1 "
                        + "WHERE id = ? AND tenant_id = ? "
                        + "RETURNING id, tenant_id, drop_id, price_cents, currency, total_capacity, "
                        + "available_quantity, held_quantity, sold_quantity, seating_mode, version",
                (rs, rowNum) -> new TierRow(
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
                ),
                quantity,
                quantity,
                tierId,
                tenantId
        );
    }

    public Instant recordCompletedRestockSaga(
            UUID sagaId,
            UUID tenantId,
            String correlationId,
            Map<String, Object> payload
    ) {
        String json = toJson(payload);
        OffsetDateTime created = jdbcTemplate.queryForObject(
                "INSERT INTO saga_instances ("
                        + "id, tenant_id, saga_type, correlation_id, status, current_step, payload, completed_at"
                        + ") VALUES (?, ?, ?, ?, 'COMPLETED', 'EMIT_RESTOCK_OUTBOX', ?::jsonb, NOW()) "
                        + "RETURNING created_at",
                OffsetDateTime.class,
                sagaId,
                tenantId,
                SAGA_TYPE_FLASH_RESTOCK,
                correlationId,
                json
        );
        jdbcTemplate.update(
                "INSERT INTO saga_steps ("
                        + "tenant_id, saga_instance_id, step_order, step_name, status, attempt_count, "
                        + "request_payload, response_payload, started_at, finished_at"
                        + ") VALUES "
                        + "(?, ?, 1, 'VALIDATE_DROP_AND_TIER', 'SUCCEEDED', 1, ?::jsonb, ?::jsonb, NOW(), NOW()), "
                        + "(?, ?, 2, 'APPLY_RESTOCK_INVENTORY', 'SUCCEEDED', 1, ?::jsonb, ?::jsonb, NOW(), NOW()), "
                        + "(?, ?, 3, 'EMIT_RESTOCK_OUTBOX', 'SUCCEEDED', 1, ?::jsonb, ?::jsonb, NOW(), NOW())",
                tenantId, sagaId, json, json,
                tenantId, sagaId, json, json,
                tenantId, sagaId, json, json
        );
        return created == null ? Instant.now() : created.toInstant();
    }

    private Instant toInstant(ResultSet rs, String column) throws SQLException {
        OffsetDateTime odt = rs.getObject(column, OffsetDateTime.class);
        return odt == null ? null : odt.toInstant();
    }

    private String toJson(Map<String, Object> map) {
        try {
            return objectMapper.writeValueAsString(map);
        } catch (JsonProcessingException ex) {
            throw new IllegalStateException("Failed to serialize restock JSON payload", ex);
        }
    }
}
