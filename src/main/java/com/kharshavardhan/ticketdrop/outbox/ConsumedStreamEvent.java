package com.kharshavardhan.ticketdrop.outbox;

import java.util.UUID;

public record ConsumedStreamEvent(
        String streamRecordId,
        UUID eventId,
        UUID tenantId,
        String aggregateType,
        UUID aggregateId,
        String eventType,
        String payloadJson,
        String headersJson
) {
}
