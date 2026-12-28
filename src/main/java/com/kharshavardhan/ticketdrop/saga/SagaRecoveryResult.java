package com.kharshavardhan.ticketdrop.saga;

public record SagaRecoveryResult(
        boolean leaseAcquired,
        int candidatesInspected,
        int sagasCompensated
) {
}
