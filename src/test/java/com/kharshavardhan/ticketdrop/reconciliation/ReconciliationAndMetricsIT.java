package com.kharshavardhan.ticketdrop.reconciliation;

import static org.assertj.core.api.Assertions.assertThat;

import com.kharshavardhan.ticketdrop.hold.CreateHoldRequest;
import com.kharshavardhan.ticketdrop.hold.HoldOperationResult;
import com.kharshavardhan.ticketdrop.hold.HoldRedisGuard;
import com.kharshavardhan.ticketdrop.hold.HoldService;
import com.kharshavardhan.ticketdrop.observability.RequestMdcFilter;
import com.kharshavardhan.ticketdrop.restock.FlashRestockRequest;
import com.kharshavardhan.ticketdrop.restock.FlashRestockService;
import com.kharshavardhan.ticketdrop.restock.RestockSeatSpec;
import com.kharshavardhan.ticketdrop.saga.CheckoutSagaService;
import com.kharshavardhan.ticketdrop.saga.CreateCheckoutRequest;
import com.kharshavardhan.ticketdrop.saga.PaymentWebhookEventType;
import com.kharshavardhan.ticketdrop.saga.PaymentWebhookRequest;
import com.kharshavardhan.ticketdrop.saga.SagaResponse;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.actuate.observability.AutoConfigureObservability;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.core.ParameterizedTypeReference;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.core.JdbcTemplate;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@AutoConfigureObservability
class ReconciliationAndMetricsIT {

    @Autowired
    private TestRestTemplate restTemplate;

    @Autowired
    private HoldService holdService;

    @Autowired
    private CheckoutSagaService checkoutSagaService;

    @Autowired
    private FlashRestockService flashRestockService;

    @Autowired
    private HoldRedisGuard redisGuard;

    @Autowired
    private StringRedisTemplate redisTemplate;

    @Autowired
    private JdbcTemplate jdbcTemplate;

    private UUID tenantId;
    private UUID eventId;
    private UUID dropId;
    private UUID tierId;

    @BeforeEach
    void setUp() {
        tenantId = UUID.randomUUID();
        eventId = UUID.randomUUID();
        dropId = UUID.randomUUID();
        tierId = UUID.randomUUID();
        String suffix = tenantId.toString().substring(0, 8);

        jdbcTemplate.update(
                "INSERT INTO tenants (id, slug, name, status, rate_limit_rps) VALUES (?, ?, ?, 'ACTIVE', 1000)",
                tenantId,
                "recon-it-" + suffix,
                "Recon IT " + suffix
        );
        jdbcTemplate.update(
                "INSERT INTO events (id, tenant_id, code, title, venue, starts_at, ends_at, status) "
                        + "VALUES (?, ?, ?, 'Recon Concert', 'Recon Arena', "
                        + "NOW() + INTERVAL '10 days', NOW() + INTERVAL '10 days 4 hours', 'PUBLISHED')",
                eventId,
                tenantId,
                "RECON-EVT-" + suffix
        );
        jdbcTemplate.update(
                "INSERT INTO drops (id, tenant_id, event_id, code, name, drop_type, status, "
                        + "opens_at, closes_at, hold_ttl_seconds, max_tickets_per_customer) "
                        + "VALUES (?, ?, ?, ?, 'Recon Drop', 'INITIAL_DROP', 'LIVE', "
                        + "NOW() - INTERVAL '1 hour', NOW() + INTERVAL '1 day', 300, 10)",
                dropId,
                tenantId,
                eventId,
                "RECON-DROP-" + suffix
        );
        jdbcTemplate.update(
                "INSERT INTO ticket_tiers (id, tenant_id, drop_id, code, name, price_cents, currency, "
                        + "total_capacity, available_quantity, held_quantity, sold_quantity, seating_mode) "
                        + "VALUES (?, ?, ?, 'VIP', 'VIP Assigned', 20000, 'USD', 4, 4, 0, 0, 'ASSIGNED')",
                tierId,
                tenantId,
                dropId
        );
        jdbcTemplate.update(
                "INSERT INTO seat_inventory (tenant_id, tier_id, section, row_label, seat_number, status) "
                        + "SELECT ?, ?, 'VIP', 'A', lpad(gs::text, 2, '0'), 'AVAILABLE' "
                        + "FROM generate_series(1, 4) AS gs",
                tenantId,
                tierId
        );
    }

    @AfterEach
    void tearDown() {
        redisTemplate.delete(redisGuard.tierStateKey(tierId));
        List<UUID> seats = jdbcTemplate.queryForList(
                "SELECT id FROM seat_inventory WHERE tenant_id = ?", UUID.class, tenantId
        );
        seats.forEach(s -> redisTemplate.delete(redisGuard.seatHoldKey(s)));
        List<UUID> tokens = jdbcTemplate.queryForList(
                "SELECT hold_token FROM reservations WHERE tenant_id = ?", UUID.class, tenantId
        );
        tokens.forEach(t -> redisTemplate.delete(redisGuard.holdCacheKey(tenantId, t)));
        redisTemplate.delete("ticketdrop:events:dlq");

        jdbcTemplate.update("DELETE FROM consumed_stream_events WHERE tenant_id = ?", tenantId);
        jdbcTemplate.update("DELETE FROM outbox_events WHERE tenant_id = ?", tenantId);
        jdbcTemplate.update("DELETE FROM idempotency_keys WHERE tenant_id = ?", tenantId);
        jdbcTemplate.update("DELETE FROM saga_steps WHERE tenant_id = ?", tenantId);
        jdbcTemplate.update("DELETE FROM saga_instances WHERE tenant_id = ?", tenantId);
        jdbcTemplate.update("DELETE FROM seat_inventory WHERE tenant_id = ?", tenantId);
        jdbcTemplate.update("DELETE FROM reservations WHERE tenant_id = ?", tenantId);
        jdbcTemplate.update("DELETE FROM ticket_tiers WHERE tenant_id = ?", tenantId);
        jdbcTemplate.update("DELETE FROM drops WHERE tenant_id = ?", tenantId);
        jdbcTemplate.update("DELETE FROM events WHERE tenant_id = ?", tenantId);
        jdbcTemplate.update("DELETE FROM tenants WHERE id = ?", tenantId);
    }

    @Test
    void cleanWorkflowProducesHealthyReconciliationMasksPaymentTokensAndExposesPrometheusMetrics() {
        HoldOperationResult hold = holdService.acquireHold(
                tenantId,
                "rec-clean-hold",
                new CreateHoldRequest(dropId, tierId, "cust-clean", 2, null, 180)
        );
        SagaResponse saga = checkoutSagaService.initiateCheckout(
                tenantId,
                "rec-clean-chk",
                new CreateCheckoutRequest(hold.body().holdToken(), "pm_live_secret_token_4242", 180)
        ).body();
        checkoutSagaService.handlePaymentWebhook(
                tenantId,
                "rec-clean-wh",
                new PaymentWebhookRequest(
                        "evt_rec_1",
                        saga.paymentIntentId(),
                        null,
                        PaymentWebhookEventType.PAYMENT_SUCCEEDED,
                        "ch_rec_1",
                        null,
                        Instant.now()
                )
        );
        flashRestockService.ingestFlashRestock(
                tenantId,
                dropId,
                "rec-clean-rs",
                new FlashRestockRequest(
                        tierId,
                        1,
                        List.of(new RestockSeatSpec("VIP", "B", "01")),
                        "CLEAN_WAVE",
                        false
                )
        );

        // Verify stored saga payload NEVER persists raw paymentMethodToken
        String storedPayload = jdbcTemplate.queryForObject(
                "SELECT payload::text FROM saga_instances WHERE id = ?",
                String.class,
                saga.sagaId()
        );
        assertThat(storedPayload).doesNotContain("pm_live_secret_token_4242");
        assertThat(storedPayload).contains("****4242");

        // Verify GET /v1/reconciliation/report is healthy + X-Request-Id echoed
        HttpHeaders headers = new HttpHeaders();
        headers.set("X-Tenant-Id", tenantId.toString());
        headers.set(RequestMdcFilter.HEADER_REQUEST_ID, "req-recon-verify-1");
        ResponseEntity<ReconciliationReport> reportResp = restTemplate.exchange(
                "/v1/reconciliation/report",
                HttpMethod.GET,
                new HttpEntity<>(headers),
                ReconciliationReport.class
        );
        assertThat(reportResp.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(reportResp.getHeaders().getFirst(RequestMdcFilter.HEADER_REQUEST_ID))
                .isEqualTo("req-recon-verify-1");

        ReconciliationReport report = reportResp.getBody();
        assertThat(report).isNotNull();
        assertThat(report.healthy()).isTrue();
        assertThat(report.checkedTierCount()).isEqualTo(1);
        assertThat(report.inventoryDrifts()).isEmpty();
        assertThat(report.stuckOrOrphanedSagas()).isEmpty();
        assertThat(report.outboxAudit().deadLetterCount()).isZero();
        assertThat(report.outboxAudit().pendingCount()).isGreaterThanOrEqualTo(4);

        // Verify Prometheus scrape endpoint exposes HTTP + domain + reconciliation metrics
        ResponseEntity<String> promResp = restTemplate.getForEntity("/actuator/prometheus", String.class);
        assertThat(promResp.getStatusCode()).isEqualTo(HttpStatus.OK);
        String body = promResp.getBody();
        assertThat(body).contains("http_server_requests_seconds");
        assertThat(body).contains("ticketdrop_holds_acquired_total");
        assertThat(body).contains("ticketdrop_checkouts_initiated_total");
        assertThat(body).contains("ticketdrop_payment_webhooks_total");
        assertThat(body).contains("ticketdrop_restocks_applied_total");
        assertThat(body).contains("ticketdrop_restock_seats_added_total");
        assertThat(body).contains("ticketdrop_reconciliation_inventory_drift_tiers");
        assertThat(body).contains("ticketdrop_reconciliation_stuck_sagas");
        assertThat(body).contains("ticketdrop_outbox_pending_backlog");
        assertThat(body).contains("ticketdrop_outbox_dead_letter_count");
        assertThat(body).contains("ticketdrop_stream_dlq_length");
    }

    @Test
    void detectsInjectedInventoryDriftStuckOrphanedSagasAndDeadLettersInAuditAndPrometheus() {
        // 1. Inject stuck COMPENSATING saga
        HoldOperationResult hold1 = holdService.acquireHold(
                tenantId,
                "drift-h1",
                new CreateHoldRequest(dropId, tierId, "cust-d1", 1, null, 180)
        );
        SagaResponse saga1 = checkoutSagaService.initiateCheckout(
                tenantId,
                "drift-c1",
                new CreateCheckoutRequest(hold1.body().holdToken(), "pm_drift_1", 180)
        ).body();
        jdbcTemplate.update(
                "UPDATE saga_instances SET status = 'COMPENSATING', completed_at = NULL WHERE id = ?",
                saga1.sagaId()
        );

        // 2. Inject orphaned PAYMENT_PENDING reservation with no saga row
        HoldOperationResult hold2 = holdService.acquireHold(
                tenantId,
                "drift-h2",
                new CreateHoldRequest(dropId, tierId, "cust-d2", 1, null, 180)
        );
        jdbcTemplate.update(
                "UPDATE reservations SET status = 'PAYMENT_PENDING' WHERE id = ?",
                hold2.body().reservationId()
        );

        // 3. Inject inventory drift (untracked extra seat row without updating ticket_tiers.total_capacity)
        jdbcTemplate.update(
                "INSERT INTO seat_inventory (tenant_id, tier_id, section, row_label, seat_number, status) "
                        + "VALUES (?, ?, 'VIP', 'Z', '99', 'AVAILABLE')",
                tenantId,
                tierId
        );

        // 4. Inject DEAD_LETTER outbox event
        jdbcTemplate.update(
                "INSERT INTO outbox_events ("
                        + "tenant_id, aggregate_type, aggregate_id, event_type, payload, status, "
                        + "retry_count, max_retries, last_error"
                        + ") VALUES (?, 'DROP', ?, 'FlashRestockApplied', '{}'::jsonb, 'DEAD_LETTER', "
                        + "10, 10, 'Simulated permanent broker failure')",
                tenantId,
                dropId
        );

        HttpHeaders headers = new HttpHeaders();
        headers.set("X-Tenant-Id", tenantId.toString());

        ResponseEntity<ReconciliationReport> reportResp = restTemplate.exchange(
                "/v1/reconciliation/report",
                HttpMethod.GET,
                new HttpEntity<>(headers),
                ReconciliationReport.class
        );
        assertThat(reportResp.getStatusCode()).isEqualTo(HttpStatus.OK);
        ReconciliationReport report = reportResp.getBody();
        assertThat(report).isNotNull();
        assertThat(report.healthy()).isFalse();
        assertThat(report.inventoryDrifts()).hasSize(1);
        assertThat(report.inventoryDrifts().getFirst().driftReasons())
                .contains("ASSIGNED_TOTAL_SEAT_COUNT_MISMATCH", "ASSIGNED_AVAILABLE_SEAT_MISMATCH");
        assertThat(report.stuckOrOrphanedSagas())
                .extracting(StuckSagaAnomaly::anomalyType)
                .containsExactlyInAnyOrder("STUCK_COMPENSATING", "ORPHANED_PAYMENT_PENDING_RESERVATION");
        assertThat(report.outboxAudit().deadLetterCount()).isEqualTo(1L);

        // Audit endpoints
        ResponseEntity<OutboxAuditSummary> outboxAuditResp = restTemplate.exchange(
                "/v1/audit/outbox?status=DEAD_LETTER&limit=10",
                HttpMethod.GET,
                new HttpEntity<>(headers),
                OutboxAuditSummary.class
        );
        assertThat(outboxAuditResp.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(outboxAuditResp.getBody().events()).hasSize(1);
        assertThat(outboxAuditResp.getBody().events().getFirst().lastError())
                .contains("Simulated permanent broker failure");

        ResponseEntity<List<StuckSagaAnomaly>> stuckResp = restTemplate.exchange(
                "/v1/audit/sagas/stuck",
                HttpMethod.GET,
                new HttpEntity<>(headers),
                new ParameterizedTypeReference<>() {
                }
        );
        assertThat(stuckResp.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(stuckResp.getBody()).hasSize(2);

        // Verify Prometheus drift & DLQ gauges reflect exact injected anomaly counts
        String prom = restTemplate.getForObject("/actuator/prometheus", String.class);
        assertThat(prom).contains(
                "ticketdrop_reconciliation_inventory_drift_tiers{application=\"ticket-drop-saga-engine\"} 1.0"
        );
        assertThat(prom).contains(
                "ticketdrop_reconciliation_stuck_sagas{application=\"ticket-drop-saga-engine\"} 2.0"
        );
        assertThat(prom).contains(
                "ticketdrop_outbox_dead_letter_count{application=\"ticket-drop-saga-engine\"} 1.0"
        );
    }
}
