package com.kharshavardhan.ticketdrop.reconciliation;

import java.time.Instant;
import java.util.UUID;

public record OutboxEventAuditItem(
        UUID eventId,
        String aggregateType,
        UUID aggregateId,
        String eventType,
        String status,
        int retryCount,
        int maxRetries,
        String lastError,
        Instant nextAttemptAt,
        Instant publishedAt,
        Instant createdAt
) {
}
