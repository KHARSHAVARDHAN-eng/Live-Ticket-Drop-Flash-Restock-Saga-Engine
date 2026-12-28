package com.kharshavardhan.ticketdrop.idempotency;

import java.util.UUID;

public record IdempotencyRecord(
        String requestHash,
        String status,
        Integer responseStatus,
        String responseBodyJson,
        UUID resourceId
) {
}
