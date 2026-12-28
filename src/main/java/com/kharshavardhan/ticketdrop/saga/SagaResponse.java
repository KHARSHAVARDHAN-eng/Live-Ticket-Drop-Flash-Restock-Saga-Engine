package com.kharshavardhan.ticketdrop.saga;

import com.kharshavardhan.ticketdrop.hold.HoldStatus;
import com.kharshavardhan.ticketdrop.hold.SeatSummary;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

public record SagaResponse(
        UUID sagaId,
        UUID tenantId,
        String sagaType,
        String correlationId,
        String paymentIntentId,
        UUID reservationId,
        UUID holdToken,
        SagaStatus status,
        String currentStep,
        HoldStatus reservationStatus,
        int quantity,
        long totalPriceCents,
        String currency,
        Instant paymentDeadlineAt,
        String lastError,
        int retryCount,
        List<SeatSummary> seats,
        List<SagaStepResponse> steps,
        Instant startedAt,
        Instant completedAt,
        Instant updatedAt
) {
}
