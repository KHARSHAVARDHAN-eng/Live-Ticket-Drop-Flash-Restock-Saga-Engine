package com.kharshavardhan.ticketdrop.outbox;

import java.time.Instant;
import java.util.UUID;

public record OutboxEventRow(
        UUID id,
        UUID tenantId,
        String aggregateType,
        UUID aggregateId,
        String eventType,
        String payloadJson,
        String headersJson,
        String status,
        int retryCount,
        int maxRetries,
        Instant nextAttemptAt,
        Instant publishedAt,
        String lastError,
        Instant createdAt
) {
}
