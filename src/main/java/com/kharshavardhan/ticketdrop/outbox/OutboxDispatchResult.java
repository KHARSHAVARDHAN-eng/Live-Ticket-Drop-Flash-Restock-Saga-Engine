package com.kharshavardhan.ticketdrop.outbox;

public record OutboxDispatchResult(
        boolean leaseAcquired,
        int inspected,
        int published,
        int retried,
        int deadLettered
) {
}
