package com.kharshavardhan.ticketdrop.hold;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

public record HoldResponse(
        UUID reservationId,
        UUID holdToken,
        UUID tenantId,
        UUID dropId,
        UUID tierId,
        String customerId,
        int quantity,
        long unitPriceCents,
        long totalPriceCents,
        String currency,
        HoldStatus status,
        Instant holdExpiresAt,
        Instant releasedAt,
        String releaseReason,
        List<SeatSummary> seats,
        Instant createdAt,
        Instant updatedAt
) {
}
