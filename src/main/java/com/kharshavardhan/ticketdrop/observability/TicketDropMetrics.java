package com.kharshavardhan.ticketdrop.observability;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import java.util.concurrent.atomic.AtomicLong;
import org.springframework.stereotype.Component;

@Component
public class TicketDropMetrics {

    private final MeterRegistry meterRegistry;

    private final AtomicLong inventoryDriftTiers = new AtomicLong(0);
    private final AtomicLong stuckSagas = new AtomicLong(0);
    private final AtomicLong outboxPendingBacklog = new AtomicLong(0);
    private final AtomicLong outboxDeadLetterCount = new AtomicLong(0);
    private final AtomicLong outboxOldestPendingAgeSeconds = new AtomicLong(0);
    private final AtomicLong streamLength = new AtomicLong(0);
    private final AtomicLong streamDlqLength = new AtomicLong(0);

    public TicketDropMetrics(MeterRegistry meterRegistry) {
        this.meterRegistry = meterRegistry;

        Gauge.builder("ticketdrop.reconciliation.inventory.drift.tiers", inventoryDriftTiers, AtomicLong::get)
                .description("Number of ticket tiers currently exhibiting seat/tier/reservation inventory drift")
                .register(meterRegistry);
        Gauge.builder("ticketdrop.reconciliation.stuck.sagas", stuckSagas, AtomicLong::get)
                .description("Number of timed-out, stuck compensating, or orphaned saga anomalies")
                .register(meterRegistry);
        Gauge.builder("ticketdrop.outbox.pending.backlog", outboxPendingBacklog, AtomicLong::get)
                .description("Current number of PENDING outbox events awaiting dispatch")
                .register(meterRegistry);
        Gauge.builder("ticketdrop.outbox.dead.letter.count", outboxDeadLetterCount, AtomicLong::get)
                .description("Current number of DEAD_LETTER outbox events")
                .register(meterRegistry);
        Gauge.builder("ticketdrop.outbox.oldest.pending.age.seconds", outboxOldestPendingAgeSeconds, AtomicLong::get)
                .description("Age in seconds of the oldest PENDING outbox event")
                .register(meterRegistry);
        Gauge.builder("ticketdrop.stream.length", streamLength, AtomicLong::get)
                .description("Current entry count of the primary Redis event stream")
                .register(meterRegistry);
        Gauge.builder("ticketdrop.stream.dlq.length", streamDlqLength, AtomicLong::get)
                .description("Current entry count of the Redis dead-letter event stream")
                .register(meterRegistry);
    }

    public void recordHoldAcquired(String seatingMode, boolean replayed) {
        Counter.builder("ticketdrop.holds.acquired")
                .description("Count of hold acquisitions")
                .tag("mode", seatingMode)
                .tag("replayed", String.valueOf(replayed))
                .register(meterRegistry)
                .increment();
    }

    public void recordHoldRejected(String reason) {
        Counter.builder("ticketdrop.holds.rejected")
                .description("Count of rejected hold requests")
                .tag("reason", reason)
                .register(meterRegistry)
                .increment();
    }

    public void recordHoldReleased(String source) {
        Counter.builder("ticketdrop.holds.released")
                .description("Count of holds released manually or by TTL expiry sweeper")
                .tag("source", source)
                .register(meterRegistry)
                .increment();
    }

    public void recordCheckoutInitiated(boolean replayed) {
        Counter.builder("ticketdrop.checkouts.initiated")
                .description("Count of checkout sagas initiated")
                .tag("replayed", String.valueOf(replayed))
                .register(meterRegistry)
                .increment();
    }

    public void recordPaymentWebhook(String eventType, String outcome, boolean replayed) {
        Counter.builder("ticketdrop.payment.webhooks")
                .description("Count of processed payment webhooks by event type and outcome")
                .tag("event_type", eventType)
                .tag("outcome", outcome)
                .tag("replayed", String.valueOf(replayed))
                .register(meterRegistry)
                .increment();
    }

    public void recordSagaRecovery(String reason) {
        Counter.builder("ticketdrop.saga.recoveries")
                .description("Count of stalled or timed-out sagas compensated by recovery sweeper")
                .tag("reason", reason)
                .register(meterRegistry)
                .increment();
    }

    public void recordRestockApplied(String seatingMode, int addedQuantity, boolean replayed) {
        Counter.builder("ticketdrop.restocks.applied")
                .description("Count of flash restocks applied")
                .tag("mode", seatingMode)
                .tag("replayed", String.valueOf(replayed))
                .register(meterRegistry)
                .increment();
        if (!replayed && addedQuantity > 0) {
            Counter.builder("ticketdrop.restock.seats.added")
                    .description("Total ticket capacity added via flash restocks")
                    .tag("mode", seatingMode)
                    .register(meterRegistry)
                    .increment(addedQuantity);
        }
    }

    public void recordOutboxDispatch(String outcome) {
        Counter.builder("ticketdrop.outbox.dispatched")
                .description("Count of outbox dispatch attempts by outcome")
                .tag("outcome", outcome)
                .register(meterRegistry)
                .increment();
    }

    public void recordStreamConsume(String outcome) {
        Counter.builder("ticketdrop.stream.consumed")
                .description("Count of Redis Stream consumer outcomes")
                .tag("outcome", outcome)
                .register(meterRegistry)
                .increment();
    }

    public void recordAuthRejected() {
        Counter.builder("ticketdrop.auth.rejected")
                .description("Count of requests rejected with 401 by API-key auth filter")
                .register(meterRegistry)
                .increment();
    }

    public void recordRateLimitRejected(String scope) {
        Counter.builder("ticketdrop.rate.limit.rejected")
                .description("Count of requests rejected with 429 by rate limiter")
                .tag("scope", scope)
                .register(meterRegistry)
                .increment();
    }

    public void updateReconciliationGauges(
            long driftTiers,
            long stuckSagaCount,
            long pendingOutbox,
            long dlqOutbox,
            long oldestPendingSec,
            long primaryStreamLen,
            long dlqStreamLen
    ) {
        inventoryDriftTiers.set(Math.max(0L, driftTiers));
        stuckSagas.set(Math.max(0L, stuckSagaCount));
        outboxPendingBacklog.set(Math.max(0L, pendingOutbox));
        outboxDeadLetterCount.set(Math.max(0L, dlqOutbox));
        outboxOldestPendingAgeSeconds.set(Math.max(0L, oldestPendingSec));
        streamLength.set(Math.max(0L, primaryStreamLen));
        streamDlqLength.set(Math.max(0L, dlqStreamLen));
    }
}
