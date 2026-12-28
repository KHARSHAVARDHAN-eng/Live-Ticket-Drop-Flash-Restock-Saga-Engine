package com.kharshavardhan.ticketdrop.reconciliation;

import java.time.Instant;
import java.util.UUID;

public record StuckSagaAnomaly(
        UUID sagaId,
        String sagaType,
        String sagaStatus,
        UUID reservationId,
        String reservationStatus,
        Instant paymentDeadlineAt,
        String anomalyType,
        Instant updatedAt
) {
}
