package com.kharshavardhan.ticketdrop.db;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.nio.file.Path;
import java.sql.Connection;
import java.util.List;
import java.util.UUID;
import javax.sql.DataSource;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.core.io.FileSystemResource;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.init.ScriptUtils;

@SpringBootTest
class SchemaAndSeedIT {

    private static final UUID SEED_TENANT_ID = UUID.fromString("11111111-1111-4111-8111-111111111101");
    private static final UUID SEED_EVENT_ID = UUID.fromString("22222222-2222-4222-8222-222222222201");
    private static final UUID SEED_DROP_ID = UUID.fromString("33333333-3333-4333-8333-333333333301");
    private static final UUID SEED_VIP_TIER_ID = UUID.fromString("44444444-4444-4444-8444-444444444401");

    @Autowired
    private DataSource dataSource;

    @Autowired
    private JdbcTemplate jdbcTemplate;

    @Test
    void allCoreTablesExistAfterFlywayMigrations() {
        List<String> tables = jdbcTemplate.queryForList(
                "SELECT table_name FROM information_schema.tables "
                        + "WHERE table_schema = 'public' AND table_type = 'BASE TABLE'",
                String.class
        );

        assertThat(tables).contains(
                "tenants",
                "events",
                "drops",
                "ticket_tiers",
                "seat_inventory",
                "reservations",
                "saga_instances",
                "saga_steps",
                "idempotency_keys",
                "outbox_events"
        );
    }

    @Test
    void seedScriptIsIdempotentAcrossRepeatedRuns() throws Exception {
        executeSeedScript();
        SeedSnapshot firstRun = captureSeedSnapshot();

        executeSeedScript();
        SeedSnapshot secondRun = captureSeedSnapshot();

        assertThat(firstRun.tenants()).isGreaterThanOrEqualTo(1);
        assertThat(firstRun.events()).isEqualTo(1);
        assertThat(firstRun.drops()).isEqualTo(2);
        assertThat(firstRun.tiers()).isEqualTo(3);
        assertThat(firstRun.seats()).isEqualTo(30);
        assertThat(secondRun).isEqualTo(firstRun);
    }

    @Test
    void enforcesDatabaseLevelConstraints() throws Exception {
        executeSeedScript();

        // 1. Ticket tier inventory conservation check (available + held + sold = total_capacity)
        assertThatThrownBy(() -> jdbcTemplate.update(
                "INSERT INTO ticket_tiers (tenant_id, drop_id, code, name, price_cents, currency, "
                        + "total_capacity, available_quantity, held_quantity, sold_quantity, seating_mode) "
                        + "VALUES (?, ?, 'BAD-BAL', 'Unbalanced Tier', 1000, 'USD', 10, 8, 1, 0, 'GENERAL_ADMISSION')",
                SEED_TENANT_ID,
                SEED_DROP_ID
        )).isInstanceOf(DataIntegrityViolationException.class);

        // 2. Cross-tenant FK isolation (drop cannot link to event belonging to a different tenant)
        UUID foreignTenantId = UUID.randomUUID();
        try {
            jdbcTemplate.update(
                    "INSERT INTO tenants (id, slug, name) VALUES (?, ?, 'Other Tenant')",
                    foreignTenantId,
                    "other-" + foreignTenantId.toString().substring(0, 8)
            );

            assertThatThrownBy(() -> jdbcTemplate.update(
                    "INSERT INTO drops (tenant_id, event_id, code, name, opens_at, closes_at) "
                            + "VALUES (?, ?, 'CROSS-TENANT', 'Invalid Drop', NOW(), NOW() + INTERVAL '1 hour')",
                    foreignTenantId,
                    SEED_EVENT_ID
            )).isInstanceOf(DataIntegrityViolationException.class);
        } finally {
            jdbcTemplate.update("DELETE FROM tenants WHERE id = ?", foreignTenantId);
        }

        // 3. Seat HELD invariant (cannot be HELD without reservation and hold_expires_at)
        assertThatThrownBy(() -> jdbcTemplate.update(
                "INSERT INTO seat_inventory (tenant_id, tier_id, section, row_label, seat_number, status) "
                        + "VALUES (?, ?, 'VIP', 'Z', '99', 'HELD')",
                SEED_TENANT_ID,
                SEED_VIP_TIER_ID
        )).isInstanceOf(DataIntegrityViolationException.class);

        // 4. Reservation arithmetic invariant (total_price_cents != unit_price_cents * quantity)
        assertThatThrownBy(() -> jdbcTemplate.update(
                "INSERT INTO reservations (tenant_id, drop_id, tier_id, customer_id, quantity, "
                        + "unit_price_cents, total_price_cents, hold_expires_at) "
                        + "VALUES (?, ?, ?, 'cust-1', 2, 25000, 10000, NOW() + INTERVAL '5 minutes')",
                SEED_TENANT_ID,
                SEED_DROP_ID,
                SEED_VIP_TIER_ID
        )).isInstanceOf(DataIntegrityViolationException.class);

        // 5. Idempotency key SHA-256 request_hash format check
        assertThatThrownBy(() -> jdbcTemplate.update(
                "INSERT INTO idempotency_keys (tenant_id, idempotency_key, operation, request_hash, expires_at) "
                        + "VALUES (?, 'idem-bad-hash', 'CREATE_HOLD', 'not-a-sha256-hex', NOW() + INTERVAL '1 hour')",
                SEED_TENANT_ID
        )).isInstanceOf(DataIntegrityViolationException.class);

        // 6. Saga retry_count <= max_retries check
        assertThatThrownBy(() -> jdbcTemplate.update(
                "INSERT INTO saga_instances (tenant_id, saga_type, correlation_id, retry_count, max_retries) "
                        + "VALUES (?, 'TICKET_RESERVATION', 'corr-bad-retry', 6, 5)",
                SEED_TENANT_ID
        )).isInstanceOf(DataIntegrityViolationException.class);

        // 7. Outbox PUBLISHED requires published_at timestamp
        assertThatThrownBy(() -> jdbcTemplate.update(
                "INSERT INTO outbox_events (tenant_id, aggregate_type, aggregate_id, event_type, payload, status) "
                        + "VALUES (?, 'RESERVATION', ?, 'ReservationConfirmed', '{}'::jsonb, 'PUBLISHED')",
                SEED_TENANT_ID,
                UUID.randomUUID()
        )).isInstanceOf(DataIntegrityViolationException.class);
    }

    private void executeSeedScript() throws Exception {
        FileSystemResource seedScript = new FileSystemResource(Path.of("db", "seed", "seed.sql"));
        assertThat(seedScript.exists()).as("db/seed/seed.sql must exist").isTrue();
        try (Connection connection = dataSource.getConnection()) {
            ScriptUtils.executeSqlScript(connection, seedScript);
        }
    }

    private SeedSnapshot captureSeedSnapshot() {
        int tenants = queryCount("SELECT COUNT(*) FROM tenants WHERE id = ?", SEED_TENANT_ID);
        int events = queryCount("SELECT COUNT(*) FROM events WHERE tenant_id = ?", SEED_TENANT_ID);
        int drops = queryCount("SELECT COUNT(*) FROM drops WHERE tenant_id = ?", SEED_TENANT_ID);
        int tiers = queryCount("SELECT COUNT(*) FROM ticket_tiers WHERE tenant_id = ?", SEED_TENANT_ID);
        int seats = queryCount("SELECT COUNT(*) FROM seat_inventory WHERE tenant_id = ?", SEED_TENANT_ID);
        return new SeedSnapshot(tenants, events, drops, tiers, seats);
    }

    private int queryCount(String sql, Object... args) {
        Integer count = jdbcTemplate.queryForObject(sql, Integer.class, args);
        return count == null ? 0 : count;
    }

    private record SeedSnapshot(int tenants, int events, int drops, int tiers, int seats) {
    }
}
