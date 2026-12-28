package com.kharshavardhan.ticketdrop.reconciliation;

import java.util.List;

public record OutboxAuditSummary(
        long pendingCount,
        long processingCount,
        long publishedCount,
        long deadLetterCount,
        long oldestPendingAgeSeconds,
        long consumedCount,
        String streamKey,
        long streamLength,
        String dlqStreamKey,
        long dlqStreamLength,
        String consumerGroup,
        long pendingConsumerGroupCount,
        List<OutboxEventAuditItem> events
) {
}
