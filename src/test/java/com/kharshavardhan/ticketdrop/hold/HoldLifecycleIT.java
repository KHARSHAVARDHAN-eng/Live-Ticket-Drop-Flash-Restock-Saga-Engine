package com.kharshavardhan.ticketdrop.hold;

import static org.assertj.core.api.Assertions.assertThat;

import com.kharshavardhan.ticketdrop.api.ApiErrorCode;
import com.kharshavardhan.ticketdrop.api.ApiErrorResponse;
import com.kharshavardhan.ticketdrop.sweeper.HoldExpirySweeper;
import com.kharshavardhan.ticketdrop.sweeper.SweepResult;
import java.time.Duration;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.TestPropertySource;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@TestPropertySource(properties = "ticketdrop.sweeper.enabled=false")
class HoldLifecycleIT {

    @Autowired
    private TestRestTemplate restTemplate;

    @Autowired
    private JdbcTemplate jdbcTemplate;

    @Autowired
    private StringRedisTemplate redisTemplate;

    @Autowired
    private HoldRedisGuard redisGuard;

    @Autowired
    private HoldExpirySweeper sweeper;

    private UUID tenantId;
    private UUID eventId;
    private UUID dropId;
    private UUID assignedTierId;
    private UUID gaTierId;
    private List<UUID> seatIds;

    @BeforeEach
    void setUpFixture() {
        tenantId = UUID.randomUUID();
        eventId = UUID.randomUUID();
        dropId = UUID.randomUUID();
        assignedTierId = UUID.randomUUID();
        gaTierId = UUID.randomUUID();

        String suffix = tenantId.toString().substring(0, 8);
        jdbcTemplate.update(
                "INSERT INTO tenants (id, slug, name, status, rate_limit_rps) VALUES (?, ?, ?, 'ACTIVE', 500)",
                tenantId,
                "it-tenant-" + suffix,
                "Integration Tenant " + suffix
        );
        jdbcTemplate.update(
                "INSERT INTO events (id, tenant_id, code, title, venue, starts_at, ends_at, status) "
                        + "VALUES (?, ?, ?, 'IT Concert', 'Test Dome', "
                        + "NOW() + INTERVAL '10 days', NOW() + INTERVAL '10 days 4 hours', 'PUBLISHED')",
                eventId,
                tenantId,
                "EVT-" + suffix
        );
        jdbcTemplate.update(
                "INSERT INTO drops (id, tenant_id, event_id, code, name, drop_type, status, "
                        + "opens_at, closes_at, hold_ttl_seconds, max_tickets_per_customer) "
                        + "VALUES (?, ?, ?, ?, 'IT Live Drop', 'INITIAL_DROP', 'LIVE', "
                        + "NOW() - INTERVAL '1 hour', NOW() + INTERVAL '1 day', 300, 4)",
                dropId,
                tenantId,
                eventId,
                "DROP-" + suffix
        );
        jdbcTemplate.update(
                "INSERT INTO ticket_tiers (id, tenant_id, drop_id, code, name, price_cents, currency, "
                        + "total_capacity, available_quantity, held_quantity, sold_quantity, seating_mode) "
                        + "VALUES (?, ?, ?, 'VIP', 'VIP Assigned', 25000, 'USD', 5, 5, 0, 0, 'ASSIGNED')",
                assignedTierId,
                tenantId,
                dropId
        );
        jdbcTemplate.update(
                "INSERT INTO ticket_tiers (id, tenant_id, drop_id, code, name, price_cents, currency, "
                        + "total_capacity, available_quantity, held_quantity, sold_quantity, seating_mode) "
                        + "VALUES (?, ?, ?, 'GA', 'Floor GA', 9500, 'USD', 10, 10, 0, 0, 'GENERAL_ADMISSION')",
                gaTierId,
                tenantId,
                dropId
        );
        jdbcTemplate.update(
                "INSERT INTO seat_inventory (tenant_id, tier_id, section, row_label, seat_number, status) "
                        + "SELECT ?, ?, 'VIP', 'A', lpad(gs::text, 2, '0'), 'AVAILABLE' "
                        + "FROM generate_series(1, 5) AS gs",
                tenantId,
                assignedTierId
        );
        seatIds = jdbcTemplate.queryForList(
                "SELECT id FROM seat_inventory WHERE tenant_id = ? AND tier_id = ? ORDER BY seat_number ASC",
                UUID.class,
                tenantId,
                assignedTierId
        );
    }

    @AfterEach
    void tearDownFixture() {
        redisTemplate.delete(redisGuard.tierStateKey(assignedTierId));
        redisTemplate.delete(redisGuard.tierStateKey(gaTierId));
        if (seatIds != null) {
            seatIds.forEach(seatId -> redisTemplate.delete(redisGuard.seatHoldKey(seatId)));
        }
        redisTemplate.delete("ticketdrop:sweeper:lease");

        jdbcTemplate.update("DELETE FROM outbox_events WHERE tenant_id = ?", tenantId);
        jdbcTemplate.update("DELETE FROM idempotency_keys WHERE tenant_id = ?", tenantId);
        jdbcTemplate.update("DELETE FROM seat_inventory WHERE tenant_id = ?", tenantId);
        jdbcTemplate.update("DELETE FROM reservations WHERE tenant_id = ?", tenantId);
        jdbcTemplate.update("DELETE FROM ticket_tiers WHERE tenant_id = ?", tenantId);
        jdbcTemplate.update("DELETE FROM drops WHERE tenant_id = ?", tenantId);
        jdbcTemplate.update("DELETE FROM events WHERE tenant_id = ?", tenantId);
        jdbcTemplate.update("DELETE FROM tenants WHERE id = ?", tenantId);
    }

    @Test
    void acquireLookupAndReleaseAssignedHoldUpdatesPostgresRedisAndOutbox() {
        CreateHoldRequest createReq = new CreateHoldRequest(dropId, assignedTierId, "cust-1", 2, null, 120);
        ResponseEntity<HoldResponse> created = postHold("idem-acquire-1", createReq, HoldResponse.class);

        assertThat(created.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        assertThat(created.getHeaders().getFirst("X-Idempotency-Replayed")).isNull();
        HoldResponse hold = created.getBody();
        assertThat(hold).isNotNull();
        assertThat(hold.status()).isEqualTo(HoldStatus.HELD);
        assertThat(hold.quantity()).isEqualTo(2);
        assertThat(hold.totalPriceCents()).isEqualTo(50000L);
        assertThat(hold.seats()).hasSize(2);

        // Verify PostgreSQL tier & seat state
        assertTierCounts(assignedTierId, 3, 2, 0);
        assertThat(countOutboxEvents("HoldAcquired")).isEqualTo(1);

        // Verify Redis cache populated
        assertThat(redisTemplate.opsForValue().get(redisGuard.holdCacheKey(tenantId, hold.holdToken())))
                .isNotBlank();
        for (SeatSummary seat : hold.seats()) {
            assertThat(redisTemplate.opsForValue().get(redisGuard.seatHoldKey(seat.seatId())))
                    .isEqualTo(hold.holdToken().toString());
        }

        // GET /v1/holds/{hold_token}
        ResponseEntity<HoldResponse> fetched = getHold(hold.holdToken(), HoldResponse.class);
        assertThat(fetched.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(fetched.getBody()).isNotNull();
        assertThat(fetched.getBody().reservationId()).isEqualTo(hold.reservationId());
        assertThat(fetched.getBody().seats()).hasSize(2);

        // POST /v1/holds/{hold_token}/release with Idempotency-Key
        ResponseEntity<HoldResponse> released = postRelease(
                hold.holdToken(),
                "idem-release-1",
                new ReleaseHoldRequest("CUSTOMER_BACKED_OUT"),
                HoldResponse.class
        );
        assertThat(released.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(released.getBody()).isNotNull();
        assertThat(released.getBody().status()).isEqualTo(HoldStatus.RELEASED);
        assertThat(released.getBody().releaseReason()).isEqualTo("CUSTOMER_BACKED_OUT");
        assertThat(released.getBody().releasedAt()).isNotNull();

        assertTierCounts(assignedTierId, 5, 0, 0);
        assertThat(countOutboxEvents("HoldReleased")).isEqualTo(1);
        assertThat(redisTemplate.opsForValue().get(redisGuard.holdCacheKey(tenantId, hold.holdToken()))).isNull();
        for (SeatSummary seat : hold.seats()) {
            assertThat(redisTemplate.opsForValue().get(redisGuard.seatHoldKey(seat.seatId()))).isNull();
        }

        // Replay release with identical Idempotency-Key & payload
        ResponseEntity<HoldResponse> replayedRelease = postRelease(
                hold.holdToken(),
                "idem-release-1",
                new ReleaseHoldRequest("CUSTOMER_BACKED_OUT"),
                HoldResponse.class
        );
        assertThat(replayedRelease.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(replayedRelease.getHeaders().getFirst("X-Idempotency-Replayed")).isEqualTo("true");
        assertThat(countOutboxEvents("HoldReleased")).isEqualTo(1);

        // Reuse release Idempotency-Key with mismatched reason -> 409 Conflict, zero writes
        ResponseEntity<ApiErrorResponse> mismatchRelease = postRelease(
                hold.holdToken(),
                "idem-release-1",
                new ReleaseHoldRequest("DIFFERENT_REASON"),
                ApiErrorResponse.class
        );
        assertThat(mismatchRelease.getStatusCode()).isEqualTo(HttpStatus.CONFLICT);
        assertThat(mismatchRelease.getBody()).isNotNull();
        assertThat(mismatchRelease.getBody().code()).isEqualTo(ApiErrorCode.IDEMPOTENCY_KEY_CONFLICT);
        assertThat(countOutboxEvents("HoldReleased")).isEqualTo(1);
    }

    @Test
    void enforcesCanonicalSha256IdempotencyReplayAndZeroWriteMismatchEvenWhenSoldOut() {
        List<UUID> twoSeats = List.of(seatIds.get(0), seatIds.get(1));
        CreateHoldRequest initial = new CreateHoldRequest(dropId, assignedTierId, "cust-idem", 2, twoSeats, 180);

        ResponseEntity<HoldResponse> first = postHold("idem-canonical-1", initial, HoldResponse.class);
        assertThat(first.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        HoldResponse createdHold = first.getBody();
        assertThat(createdHold).isNotNull();

        // Drain the remaining 3 seats so the tier is SOLD OUT in both PostgreSQL and Redis
        ResponseEntity<HoldResponse> drain = postHold(
                "idem-drain-rest",
                new CreateHoldRequest(dropId, assignedTierId, "cust-other", 3, null, 180),
                HoldResponse.class
        );
        assertThat(drain.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        assertTierCounts(assignedTierId, 0, 5, 0);

        long versionBefore = tierVersion(assignedTierId);
        int reservationsBefore = countReservations();
        int outboxBefore = countAllOutboxEvents();
        int idempotencyBefore = countIdempotencyKeys();

        // Replay with reversed seatIds order (canonical hash MUST match!) even while tier is sold out
        List<UUID> reversedSeats = List.of(seatIds.get(1), seatIds.get(0));
        CreateHoldRequest reorderedReplay = new CreateHoldRequest(
                dropId,
                assignedTierId,
                "  cust-idem  ",
                2,
                reversedSeats,
                180
        );
        ResponseEntity<HoldResponse> replayed = postHold("idem-canonical-1", reorderedReplay, HoldResponse.class);
        assertThat(replayed.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        assertThat(replayed.getHeaders().getFirst("X-Idempotency-Replayed")).isEqualTo("true");
        assertThat(replayed.getBody()).isNotNull();
        assertThat(replayed.getBody().reservationId()).isEqualTo(createdHold.reservationId());
        assertThat(replayed.getBody().holdToken()).isEqualTo(createdHold.holdToken());

        // Mismatch with same Idempotency-Key -> 409 Conflict with ZERO writes
        CreateHoldRequest mismatched = new CreateHoldRequest(
                dropId,
                assignedTierId,
                "cust-idem",
                1,
                List.of(seatIds.get(0)),
                180
        );
        ResponseEntity<ApiErrorResponse> conflict = postHold("idem-canonical-1", mismatched, ApiErrorResponse.class);
        assertThat(conflict.getStatusCode()).isEqualTo(HttpStatus.CONFLICT);
        assertThat(conflict.getBody()).isNotNull();
        assertThat(conflict.getBody().code()).isEqualTo(ApiErrorCode.IDEMPOTENCY_KEY_CONFLICT);

        // Verify strictly ZERO writes occurred during replay and mismatch
        assertThat(tierVersion(assignedTierId)).isEqualTo(versionBefore);
        assertThat(countReservations()).isEqualTo(reservationsBefore);
        assertThat(countAllOutboxEvents()).isEqualTo(outboxBefore);
        assertThat(countIdempotencyKeys()).isEqualTo(idempotencyBefore);
    }

    @Test
    void enforcesGeneralAdmissionCustomerTicketLimit() {
        ResponseEntity<HoldResponse> first = postHold(
                "ga-1",
                new CreateHoldRequest(dropId, gaTierId, "cust-ga", 3, null, 120),
                HoldResponse.class
        );
        assertThat(first.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        assertTierCounts(gaTierId, 7, 3, 0);

        ResponseEntity<ApiErrorResponse> second = postHold(
                "ga-2",
                new CreateHoldRequest(dropId, gaTierId, "cust-ga", 2, null, 120),
                ApiErrorResponse.class
        );
        assertThat(second.getStatusCode()).isEqualTo(HttpStatus.CONFLICT);
        assertThat(second.getBody()).isNotNull();
        assertThat(second.getBody().code()).isEqualTo(ApiErrorCode.CUSTOMER_LIMIT_EXCEEDED);
        assertTierCounts(gaTierId, 7, 3, 0);
    }

    @Test
    void sweeperRespectsLeaseReleasesExpiredHoldsAndEmitsOutboxEvents() throws Exception {
        // Hold all 5 seats across 2 short-lived holds (TTL = 1 second)
        ResponseEntity<HoldResponse> h1 = postHold(
                "exp-1",
                new CreateHoldRequest(dropId, assignedTierId, "cust-exp-1", 3, null, 1),
                HoldResponse.class
        );
        ResponseEntity<HoldResponse> h2 = postHold(
                "exp-2",
                new CreateHoldRequest(dropId, assignedTierId, "cust-exp-2", 2, null, 1),
                HoldResponse.class
        );
        assertThat(h1.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        assertThat(h2.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        assertTierCounts(assignedTierId, 0, 5, 0);

        // Wait until holds expire
        Thread.sleep(1300L);

        // Simulate another instance holding the Redis sweeper lease -> must skip cleanly
        redisTemplate.opsForValue().set("ticketdrop:sweeper:lease", "other-instance", Duration.ofSeconds(10));
        SweepResult skipped = sweeper.sweepExpiredHolds();
        assertThat(skipped.leaseAcquired()).isFalse();
        assertThat(skipped.expiredReleased()).isZero();
        assertTierCounts(assignedTierId, 0, 5, 0);

        // Release simulated lease and run sweeper
        redisTemplate.delete("ticketdrop:sweeper:lease");
        SweepResult swept = sweeper.sweepExpiredHolds();
        assertThat(swept.leaseAcquired()).isTrue();
        assertThat(swept.expiredReleased()).isGreaterThanOrEqualTo(2);

        // Verify PostgreSQL restored inventory & seats, updated reservation status, emitted HoldExpired outbox events
        assertTierCounts(assignedTierId, 5, 0, 0);
        assertThat(countOutboxEvents("HoldExpired")).isEqualTo(2);

        HoldResponse expiredLookup = getHold(h1.getBody().holdToken(), HoldResponse.class).getBody();
        assertThat(expiredLookup).isNotNull();
        assertThat(expiredLookup.status()).isEqualTo(HoldStatus.EXPIRED);
        assertThat(expiredLookup.releaseReason()).isEqualTo("TTL_EXPIRED");
        assertThat(expiredLookup.seats()).isEmpty();

        // Second sweep is a no-op (no duplicate outbox events)
        SweepResult secondSweep = sweeper.sweepExpiredHolds();
        assertThat(secondSweep.expiredReleased()).isZero();
        assertThat(countOutboxEvents("HoldExpired")).isEqualTo(2);

        // Re-acquiring newly freed inventory succeeds immediately (Redis fast-path was synced by sweeper!)
        ResponseEntity<HoldResponse> reacquired = postHold(
                "post-sweep-1",
                new CreateHoldRequest(dropId, assignedTierId, "cust-fresh", 4, null, 120),
                HoldResponse.class
        );
        assertThat(reacquired.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        assertTierCounts(assignedTierId, 1, 4, 0);
    }

    private <T> ResponseEntity<T> postHold(String idempotencyKey, CreateHoldRequest body, Class<T> responseType) {
        HttpHeaders headers = new HttpHeaders();
        headers.setContentType(MediaType.APPLICATION_JSON);
        headers.set("X-Tenant-Id", tenantId.toString());
        headers.set("Idempotency-Key", idempotencyKey);
        return restTemplate.exchange("/v1/holds", HttpMethod.POST, new HttpEntity<>(body, headers), responseType);
    }

    private <T> ResponseEntity<T> getHold(UUID holdToken, Class<T> responseType) {
        HttpHeaders headers = new HttpHeaders();
        headers.set("X-Tenant-Id", tenantId.toString());
        return restTemplate.exchange(
                "/v1/holds/" + holdToken,
                HttpMethod.GET,
                new HttpEntity<>(headers),
                responseType
        );
    }

    private <T> ResponseEntity<T> postRelease(
            UUID holdToken,
            String idempotencyKey,
            ReleaseHoldRequest body,
            Class<T> responseType
    ) {
        HttpHeaders headers = new HttpHeaders();
        headers.setContentType(MediaType.APPLICATION_JSON);
        headers.set("X-Tenant-Id", tenantId.toString());
        if (idempotencyKey != null) {
            headers.set("Idempotency-Key", idempotencyKey);
        }
        return restTemplate.exchange(
                "/v1/holds/" + holdToken + "/release",
                HttpMethod.POST,
                new HttpEntity<>(body, headers),
                responseType
        );
    }

    private void assertTierCounts(UUID tierId, int expectedAvail, int expectedHeld, int expectedSold) {
        var row = jdbcTemplate.queryForMap(
                "SELECT available_quantity, held_quantity, sold_quantity FROM ticket_tiers WHERE id = ?",
                tierId
        );
        assertThat(((Number) row.get("available_quantity")).intValue()).isEqualTo(expectedAvail);
        assertThat(((Number) row.get("held_quantity")).intValue()).isEqualTo(expectedHeld);
        assertThat(((Number) row.get("sold_quantity")).intValue()).isEqualTo(expectedSold);
    }

    private long tierVersion(UUID tierId) {
        Long version = jdbcTemplate.queryForObject(
                "SELECT version FROM ticket_tiers WHERE id = ?",
                Long.class,
                tierId
        );
        return version == null ? -1L : version;
    }

    private int countReservations() {
        Integer count = jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM reservations WHERE tenant_id = ?",
                Integer.class,
                tenantId
        );
        return count == null ? 0 : count;
    }

    private int countIdempotencyKeys() {
        Integer count = jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM idempotency_keys WHERE tenant_id = ?",
                Integer.class,
                tenantId
        );
        return count == null ? 0 : count;
    }

    private int countAllOutboxEvents() {
        Integer count = jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM outbox_events WHERE tenant_id = ?",
                Integer.class,
                tenantId
        );
        return count == null ? 0 : count;
    }

    private int countOutboxEvents(String eventType) {
        Integer count = jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM outbox_events WHERE tenant_id = ? AND event_type = ?",
                Integer.class,
                tenantId,
                eventType
        );
        return count == null ? 0 : count;
    }
}
