package com.kharshavardhan.ticketdrop.hold;

import java.util.UUID;

public record SeatSummary(
        UUID seatId,
        String section,
        String rowLabel,
        String seatNumber
) {
}
