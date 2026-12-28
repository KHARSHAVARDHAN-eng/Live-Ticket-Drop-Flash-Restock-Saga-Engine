package com.kharshavardhan.ticketdrop.reconciliation;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.kharshavardhan.ticketdrop.api.ApiErrorCode;
import com.kharshavardhan.ticketdrop.api.ApiException;
import com.kharshavardhan.ticketdrop.config.OutboxProperties;
import com.kharshavardhan.ticketdrop.hold.HoldRepository;
import com.kharshavardhan.ticketdrop.lifecycle.GracefulShutdownManager;
import com.kharshavardhan.ticketdrop.observability.TicketDropMetrics;
import com.kharshavardhan.ticketdrop.reconciliation.ReconciliationRepository.TierAuditSnapshot;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.data.redis.core.StringRedisTemplate;

class ReconciliationServiceTest {

    private HoldRepository holdRepository;
    private ReconciliationRepository reconciliationRepository;
    private ReconciliationService service;

    @BeforeEach
    void setUp() {
        holdRepository = mock(HoldRepository.class);
        reconciliationRepository = mock(ReconciliationRepository.class);
        StringRedisTemplate redisTemplate = mock(StringRedisTemplate.class);
        OutboxProperties outboxProps = new OutboxProperties(
                true, 500L, 50, 10000L, "lease", 500L, 60000L,
                "ticketdrop:events", "ticketdrop:events:dlq", 10000L,
                true, 500L, 50, "ticketdrop-event-consumers", 3
        );
        service = new ReconciliationService(
                holdRepository,
                reconciliationRepository,
                redisTemplate,
                outboxProps,
                new TicketDropMetrics(new SimpleMeterRegistry()),
                new GracefulShutdownManager(),
                Clock.fixed(Instant.parse("2026-12-28T08:15:00Z"), ZoneOffset.UTC)
        );
    }

    @Test
    void detectsAssignedAndGeneralAdmissionInventoryDriftsAccurately() {
        TierAuditSnapshot cleanAssigned = new TierAuditSnapshot(
                UUID.randomUUID(), UUID.randomUUID(), "VIP", "ASSIGNED",
                10, 5, 3, 2,
                10, 5, 3, 2,
                3, 2
        );
        TierAuditSnapshot cleanGa = new TierAuditSnapshot(
                UUID.randomUUID(), UUID.randomUUID(), "GA", "GENERAL_ADMISSION",
                50, 40, 6, 4,
                0, 0, 0, 0,
                6, 4
        );
        TierAuditSnapshot driftedAssigned = new TierAuditSnapshot(
                UUID.randomUUID(), UUID.randomUUID(), "BALC", "ASSIGNED",
                10, 6, 2, 2,
                11, 7, 1, 3,
                1, 3
        );

        List<InventoryDriftAnomaly> drifts = service.detectInventoryDrifts(
                List.of(cleanAssigned, cleanGa, driftedAssigned)
        );

        assertThat(drifts).hasSize(1);
        InventoryDriftAnomaly anomaly = drifts.getFirst();
        assertThat(anomaly.tierCode()).isEqualTo("BALC");
        assertThat(anomaly.driftReasons()).containsExactlyInAnyOrder(
                "HELD_RESERVATION_MISMATCH",
                "SOLD_RESERVATION_MISMATCH",
                "ASSIGNED_TOTAL_SEAT_COUNT_MISMATCH",
                "ASSIGNED_AVAILABLE_SEAT_MISMATCH",
                "ASSIGNED_HELD_SEAT_MISMATCH",
                "ASSIGNED_SOLD_SEAT_MISMATCH"
        );
    }

    @Test
    void rejectsInvalidOutboxStatusFilter() {
        UUID tenantId = UUID.randomUUID();
        when(holdRepository.isActiveTenant(tenantId)).thenReturn(true);

        assertThatThrownBy(() -> service.auditOutbox(tenantId, "BOGUS_STATUS", 10))
                .isInstanceOf(ApiException.class)
                .satisfies(ex -> assertThat(((ApiException) ex).getCode()).isEqualTo(ApiErrorCode.INVALID_REQUEST));
    }
}
