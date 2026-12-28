package com.kharshavardhan.ticketdrop.restock;

import com.kharshavardhan.ticketdrop.hold.SeatSummary;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

public record FlashRestockResponse(
        UUID restockSagaId,
        UUID tenantId,
        UUID dropId,
        UUID tierId,
        String dropStatus,
        int addedQuantity,
        int totalCapacity,
        int availableQuantity,
        int heldQuantity,
        int soldQuantity,
        long tierVersion,
        String reason,
        List<SeatSummary> addedSeats,
        Instant createdAt
) {
}
