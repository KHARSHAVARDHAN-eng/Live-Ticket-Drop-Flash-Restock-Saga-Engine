package com.kharshavardhan.ticketdrop.outbox;

import com.kharshavardhan.ticketdrop.config.OutboxProperties;
import com.kharshavardhan.ticketdrop.lifecycle.GracefulShutdownManager;
import com.kharshavardhan.ticketdrop.observability.TicketDropMetrics;
import com.kharshavardhan.ticketdrop.outbox.RedisOutboxDispatcherLease.LeaseAcquisition;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionTemplate;

@Service
public class OutboxDispatcher {

    private static final Logger LOGGER = LoggerFactory.getLogger(OutboxDispatcher.class);

    private enum SingleDispatchStatus {
        SKIPPED,
        PUBLISHED,
        RETRIED,
        DEAD_LETTERED
    }

    private final OutboxRepository outboxRepository;
    private final OutboxStreamPublisher streamPublisher;
    private final RedisOutboxDispatcherLease dispatcherLease;
    private final OutboxProperties outboxProperties;
    private final GracefulShutdownManager shutdownManager;
    private final TransactionTemplate transactionTemplate;
    private final TicketDropMetrics metrics;
    private final String instanceId;

    public OutboxDispatcher(
            OutboxRepository outboxRepository,
            OutboxStreamPublisher streamPublisher,
            RedisOutboxDispatcherLease dispatcherLease,
            OutboxProperties outboxProperties,
            GracefulShutdownManager shutdownManager,
            TransactionTemplate transactionTemplate
    ) {
        this(
                outboxRepository,
                streamPublisher,
                dispatcherLease,
                outboxProperties,
                shutdownManager,
                transactionTemplate,
                new TicketDropMetrics(new SimpleMeterRegistry())
        );
    }

    @Autowired
    public OutboxDispatcher(
            OutboxRepository outboxRepository,
            OutboxStreamPublisher streamPublisher,
            RedisOutboxDispatcherLease dispatcherLease,
            OutboxProperties outboxProperties,
            GracefulShutdownManager shutdownManager,
            TransactionTemplate transactionTemplate,
            TicketDropMetrics metrics
    ) {
        this.outboxRepository = outboxRepository;
        this.streamPublisher = streamPublisher;
        this.dispatcherLease = dispatcherLease;
        this.outboxProperties = outboxProperties;
        this.shutdownManager = shutdownManager;
        this.transactionTemplate = transactionTemplate;
        this.metrics = metrics;
        this.instanceId = "outbox-dispatcher-" + UUID.randomUUID();
    }

    @Scheduled(fixedDelayString = "${ticketdrop.outbox.dispatch-fixed-delay-ms:500}")
    public void scheduledDispatch() {
        if (!outboxProperties.dispatcherEnabled() || shutdownManager.isShuttingDown()) {
            return;
        }
        dispatchPendingBatch();
    }

    public OutboxDispatchResult dispatchPendingBatch() {
        if (shutdownManager.isShuttingDown()) {
            return new OutboxDispatchResult(false, 0, 0, 0, 0);
        }

        String ownerToken = instanceId + ":" + UUID.randomUUID();
        LeaseAcquisition lease = dispatcherLease.tryAcquire(ownerToken);
        if (lease == LeaseAcquisition.HELD_BY_OTHER) {
            return new OutboxDispatchResult(false, 0, 0, 0, 0);
        }

        int inspected = 0;
        int published = 0;
        int retried = 0;
        int deadLettered = 0;

        try {
            List<UUID> candidateIds = outboxRepository.findPendingCandidateIds(outboxProperties.dispatchBatchSize());
            inspected = candidateIds.size();
            for (UUID candidateId : candidateIds) {
                if (shutdownManager.isShuttingDown()) {
                    break;
                }
                SingleDispatchStatus status = transactionTemplate.execute(
                        tx -> dispatchSingleEventInTransaction(candidateId)
                );
                if (status == null) {
                    continue;
                }
                switch (status) {
                    case PUBLISHED -> {
                        published++;
                        metrics.recordOutboxDispatch("published");
                    }
                    case RETRIED -> {
                        retried++;
                        metrics.recordOutboxDispatch("retried");
                    }
                    case DEAD_LETTERED -> {
                        deadLettered++;
                        metrics.recordOutboxDispatch("dead_letter");
                    }
                    case SKIPPED -> {
                        // already handled or locked by another worker
                    }
                    default -> throw new IllegalStateException("Unexpected dispatch status: " + status);
                }
            }
            if (published > 0 || retried > 0 || deadLettered > 0) {
                LOGGER.info("Outbox dispatcher processed {} event(s): published={}, retried={}, deadLettered={}",
                        inspected, published, retried, deadLettered);
            }
            return new OutboxDispatchResult(true, inspected, published, retried, deadLettered);
        } finally {
            if (lease == LeaseAcquisition.ACQUIRED) {
                dispatcherLease.release(ownerToken);
            }
        }
    }

    public long computeBackoffMs(int attemptNumber) {
        int clampedExponent = Math.max(0, Math.min(attemptNumber - 1, 20));
        long multiplier = 1L << clampedExponent;
        long raw = outboxProperties.baseBackoffMs() * multiplier;
        if (raw <= 0L) {
            return outboxProperties.maxBackoffMs();
        }
        return Math.min(outboxProperties.maxBackoffMs(), raw);
    }

    private SingleDispatchStatus dispatchSingleEventInTransaction(UUID eventId) {
        Optional<OutboxEventRow> lockedOpt = outboxRepository.lockPendingEventSkipLocked(eventId);
        if (lockedOpt.isEmpty()) {
            return SingleDispatchStatus.SKIPPED;
        }
        OutboxEventRow event = lockedOpt.get();
        try {
            streamPublisher.publish(event);
            outboxRepository.markPublished(event.id());
            return SingleDispatchStatus.PUBLISHED;
        } catch (Exception ex) {
            int nextRetry = event.retryCount() + 1;
            String errMsg = ex.getClass().getSimpleName() + ": "
                    + (ex.getMessage() == null ? "publish failed" : ex.getMessage());
            if (nextRetry >= event.maxRetries()) {
                LOGGER.error("Outbox event {} ({}) exhausted max retries ({}); moving to DEAD_LETTER: {}",
                        event.id(), event.eventType(), event.maxRetries(), errMsg);
                outboxRepository.markDeadLetter(event.id(), Math.min(nextRetry, event.maxRetries()), errMsg);
                return SingleDispatchStatus.DEAD_LETTERED;
            }
            long backoffMs = computeBackoffMs(nextRetry);
            LOGGER.warn("Outbox event {} ({}) publish attempt {} failed; backing off {} ms: {}",
                    event.id(), event.eventType(), nextRetry, backoffMs, errMsg);
            outboxRepository.scheduleRetry(event.id(), nextRetry, backoffMs, errMsg);
            return SingleDispatchStatus.RETRIED;
        }
    }
}
