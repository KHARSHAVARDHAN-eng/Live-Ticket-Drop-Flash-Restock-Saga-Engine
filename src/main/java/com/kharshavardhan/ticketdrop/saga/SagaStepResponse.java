package com.kharshavardhan.ticketdrop.saga;

import java.time.Instant;

public record SagaStepResponse(
        int stepOrder,
        String stepName,
        SagaStepStatus status,
        int attemptCount,
        String errorMessage,
        Instant startedAt,
        Instant finishedAt,
        Instant compensatedAt
) {
}
