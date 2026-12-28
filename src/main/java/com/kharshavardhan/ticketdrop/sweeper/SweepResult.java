package com.kharshavardhan.ticketdrop.sweeper;

public record SweepResult(
        boolean leaseAcquired,
        int candidatesInspected,
        int expiredReleased
) {
}
