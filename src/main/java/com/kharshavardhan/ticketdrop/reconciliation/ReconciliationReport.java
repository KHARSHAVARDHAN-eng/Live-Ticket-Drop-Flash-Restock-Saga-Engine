package com.kharshavardhan.ticketdrop.reconciliation;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

public record ReconciliationReport(
        UUID tenantId,
        Instant generatedAt,
        boolean healthy,
        int checkedTierCount,
        long expiredUnsweptHoldsCount,
        List<InventoryDriftAnomaly> inventoryDrifts,
        List<StuckSagaAnomaly> stuckOrOrphanedSagas,
        OutboxAuditSummary outboxAudit
) {
}
