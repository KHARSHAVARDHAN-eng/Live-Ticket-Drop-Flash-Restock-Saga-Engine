package com.kharshavardhan.ticketdrop.reconciliation;

import com.kharshavardhan.ticketdrop.api.ApiErrorCode;
import com.kharshavardhan.ticketdrop.api.ApiException;
import com.kharshavardhan.ticketdrop.config.OutboxProperties;
import com.kharshavardhan.ticketdrop.hold.HoldRepository;
import com.kharshavardhan.ticketdrop.lifecycle.GracefulShutdownManager;
import com.kharshavardhan.ticketdrop.observability.TicketDropMetrics;
import com.kharshavardhan.ticketdrop.reconciliation.ReconciliationRepository.OutboxBacklogStats;
import com.kharshavardhan.ticketdrop.reconciliation.ReconciliationRepository.TierAuditSnapshot;
import java.time.Clock;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.data.redis.connection.stream.PendingMessagesSummary;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

@Service
public class ReconciliationService {

    private static final Logger LOGGER = LoggerFactory.getLogger(ReconciliationService.class);
    private static final Set<String> VALID_OUTBOX_STATUSES = Set.of(
            "PENDING", "PROCESSING", "PUBLISHED", "DEAD_LETTER"
    );

    private final HoldRepository holdRepository;
    private final ReconciliationRepository reconciliationRepository;
    private final StringRedisTemplate redisTemplate;
    private final OutboxProperties outboxProperties;
    private final TicketDropMetrics metrics;
    private final GracefulShutdownManager shutdownManager;
    private final Clock clock;

    public ReconciliationService(
            HoldRepository holdRepository,
            ReconciliationRepository reconciliationRepository,
            StringRedisTemplate redisTemplate,
            OutboxProperties outboxProperties,
            TicketDropMetrics metrics,
            GracefulShutdownManager shutdownManager,
            Clock clock
    ) {
        this.holdRepository = holdRepository;
        this.reconciliationRepository = reconciliationRepository;
        this.redisTemplate = redisTemplate;
        this.outboxProperties = outboxProperties;
        this.metrics = metrics;
        this.shutdownManager = shutdownManager;
        this.clock = clock;
    }

    public ReconciliationReport generateReport(UUID tenantId) {
        requireActiveTenant(tenantId);

        List<TierAuditSnapshot> snapshots = reconciliationRepository.findTierAuditSnapshots(tenantId);
        List<InventoryDriftAnomaly> drifts = detectInventoryDrifts(snapshots);
        long expiredUnswept = reconciliationRepository.countExpiredUnsweptHolds(tenantId);
        List<StuckSagaAnomaly> stuckSagas = reconciliationRepository.findStuckOrOrphanedSagas(tenantId);
        OutboxAuditSummary outboxAudit = buildOutboxAudit(tenantId, "DEAD_LETTER", 20);

        boolean healthy = drifts.isEmpty()
                && stuckSagas.isEmpty()
                && outboxAudit.deadLetterCount() == 0L
                && outboxAudit.dlqStreamLength() == 0L;

        metrics.updateReconciliationGauges(
                drifts.size(),
                stuckSagas.size(),
                outboxAudit.pendingCount(),
                outboxAudit.deadLetterCount(),
                outboxAudit.oldestPendingAgeSeconds(),
                outboxAudit.streamLength(),
                outboxAudit.dlqStreamLength()
        );

        return new ReconciliationReport(
                tenantId,
                clock.instant(),
                healthy,
                snapshots.size(),
                expiredUnswept,
                drifts,
                stuckSagas,
                outboxAudit
        );
    }

    public OutboxAuditSummary auditOutbox(UUID tenantId, String statusFilter, int limit) {
        requireActiveTenant(tenantId);
        String normalizedStatus = null;
        if (statusFilter != null && !statusFilter.isBlank()) {
            normalizedStatus = statusFilter.trim().toUpperCase();
            if (!VALID_OUTBOX_STATUSES.contains(normalizedStatus)) {
                throw ApiException.badRequest(
                        ApiErrorCode.INVALID_REQUEST,
                        "Invalid outbox status filter: " + statusFilter
                );
            }
        }
        int clampedLimit = Math.max(1, Math.min(limit, 200));
        return buildOutboxAudit(tenantId, normalizedStatus, clampedLimit);
    }

    public List<StuckSagaAnomaly> findStuckSagas(UUID tenantId) {
        requireActiveTenant(tenantId);
        return reconciliationRepository.findStuckOrOrphanedSagas(tenantId);
    }

    @Scheduled(fixedDelayString = "${ticketdrop.reconciliation.metrics-refresh-ms:5000}")
    public void refreshGlobalMetrics() {
        if (shutdownManager.isShuttingDown()) {
            return;
        }
        try {
            List<TierAuditSnapshot> allTiers = reconciliationRepository.findTierAuditSnapshots(null);
            List<InventoryDriftAnomaly> allDrifts = detectInventoryDrifts(allTiers);
            List<StuckSagaAnomaly> allStuck = reconciliationRepository.findStuckOrOrphanedSagas(null);
            OutboxBacklogStats outboxStats = reconciliationRepository.getOutboxBacklogStats(null);
            long streamLen = safeStreamLength(outboxProperties.streamKey());
            long dlqLen = safeStreamLength(outboxProperties.dlqStreamKey());

            metrics.updateReconciliationGauges(
                    allDrifts.size(),
                    allStuck.size(),
                    outboxStats.pendingCount(),
                    outboxStats.deadLetterCount(),
                    outboxStats.oldestPendingAgeSeconds(),
                    streamLen,
                    dlqLen
            );
        } catch (Exception ex) {
            LOGGER.warn("Failed to refresh reconciliation metrics gauges: {}", ex.getMessage());
        }
    }

    List<InventoryDriftAnomaly> detectInventoryDrifts(List<TierAuditSnapshot> snapshots) {
        List<InventoryDriftAnomaly> drifts = new ArrayList<>();
        for (TierAuditSnapshot s : snapshots) {
            List<String> reasons = new ArrayList<>();
            if (s.tierAvailable() + s.tierHeld() + s.tierSold() != s.tierTotalCapacity()) {
                reasons.add("TIER_CAPACITY_BALANCE_DRIFT");
            }
            if (s.activeReservationHeldQty() != s.tierHeld()) {
                reasons.add("HELD_RESERVATION_MISMATCH");
            }
            if (s.confirmedReservationSoldQty() != s.tierSold()) {
                reasons.add("SOLD_RESERVATION_MISMATCH");
            }
            if ("ASSIGNED".equals(s.seatingMode())) {
                if (s.seatTotal() != s.tierTotalCapacity()) {
                    reasons.add("ASSIGNED_TOTAL_SEAT_COUNT_MISMATCH");
                }
                if (s.seatAvailable() != s.tierAvailable()) {
                    reasons.add("ASSIGNED_AVAILABLE_SEAT_MISMATCH");
                }
                if (s.seatHeld() != s.tierHeld()) {
                    reasons.add("ASSIGNED_HELD_SEAT_MISMATCH");
                }
                if (s.seatSold() != s.tierSold()) {
                    reasons.add("ASSIGNED_SOLD_SEAT_MISMATCH");
                }
            }
            if (!reasons.isEmpty()) {
                drifts.add(new InventoryDriftAnomaly(
                        s.tierId(),
                        s.dropId(),
                        s.tierCode(),
                        s.seatingMode(),
                        s.tierTotalCapacity(),
                        s.tierAvailable(),
                        s.tierHeld(),
                        s.tierSold(),
                        s.seatTotal(),
                        s.seatAvailable(),
                        s.seatHeld(),
                        s.seatSold(),
                        s.activeReservationHeldQty(),
                        s.confirmedReservationSoldQty(),
                        reasons
                ));
            }
        }
        return drifts;
    }

    private OutboxAuditSummary buildOutboxAudit(UUID tenantId, String statusFilter, int limit) {
        OutboxBacklogStats stats = reconciliationRepository.getOutboxBacklogStats(tenantId);
        List<OutboxEventAuditItem> events = reconciliationRepository.findRecentOutboxEvents(
                tenantId,
                statusFilter,
                limit
        );
        long streamLen = safeStreamLength(outboxProperties.streamKey());
        long dlqLen = safeStreamLength(outboxProperties.dlqStreamKey());
        long pendingGroupCount = safePendingGroupCount(
                outboxProperties.streamKey(),
                outboxProperties.consumerGroup()
        );

        return new OutboxAuditSummary(
                stats.pendingCount(),
                stats.processingCount(),
                stats.publishedCount(),
                stats.deadLetterCount(),
                stats.oldestPendingAgeSeconds(),
                stats.consumedCount(),
                outboxProperties.streamKey(),
                streamLen,
                outboxProperties.dlqStreamKey(),
                dlqLen,
                outboxProperties.consumerGroup(),
                pendingGroupCount,
                events
        );
    }

    private long safeStreamLength(String key) {
        try {
            Long len = redisTemplate.opsForStream().size(key);
            return len == null ? 0L : len;
        } catch (Exception ex) {
            LOGGER.debug("Unable to read stream length for {}: {}", key, ex.getMessage());
            return 0L;
        }
    }

    private long safePendingGroupCount(String streamKey, String group) {
        try {
            PendingMessagesSummary summary = redisTemplate.opsForStream().pending(streamKey, group);
            return summary == null ? 0L : summary.getTotalPendingMessages();
        } catch (Exception ex) {
            return 0L;
        }
    }

    private void requireActiveTenant(UUID tenantId) {
        if (!holdRepository.isActiveTenant(tenantId)) {
            throw ApiException.notFound(ApiErrorCode.TENANT_NOT_FOUND, "Active tenant not found");
        }
    }
}
