package com.kharshavardhan.ticketdrop.saga;

public enum SagaStepStatus {
    PENDING,
    RUNNING,
    SUCCEEDED,
    FAILED,
    COMPENSATING,
    COMPENSATED,
    SKIPPED
}
