package com.kharshavardhan.ticketdrop.reconciliation;

import java.util.List;
import java.util.UUID;

public record InventoryDriftAnomaly(
        UUID tierId,
        UUID dropId,
        String tierCode,
        String seatingMode,
        int tierTotalCapacity,
        int tierAvailable,
        int tierHeld,
        int tierSold,
        int seatTotal,
        int seatAvailable,
        int seatHeld,
        int seatSold,
        int activeReservationHeldQty,
        int confirmedReservationSoldQty,
        List<String> driftReasons
) {
}
