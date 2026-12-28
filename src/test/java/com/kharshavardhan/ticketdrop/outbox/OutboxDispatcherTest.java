package com.kharshavardhan.ticketdrop.outbox;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import com.kharshavardhan.ticketdrop.config.OutboxProperties;
import com.kharshavardhan.ticketdrop.lifecycle.GracefulShutdownManager;
import com.kharshavardhan.ticketdrop.outbox.RedisOutboxDispatcherLease.LeaseAcquisition;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.transaction.support.TransactionCallback;
import org.springframework.transaction.support.TransactionTemplate;

class OutboxDispatcherTest {

    private OutboxRepository outboxRepository;
    private OutboxStreamPublisher streamPublisher;
    private RedisOutboxDispatcherLease lease;
    private GracefulShutdownManager shutdownManager;
    private TransactionTemplate transactionTemplate;
    private OutboxDispatcher dispatcher;

    @SuppressWarnings("unchecked")
    @BeforeEach
    void setUp() {
        outboxRepository = mock(OutboxRepository.class);
        streamPublisher = mock(OutboxStreamPublisher.class);
        lease = mock(RedisOutboxDispatcherLease.class);
        shutdownManager = new GracefulShutdownManager();
        transactionTemplate = mock(TransactionTemplate.class);
        when(transactionTemplate.execute(any())).thenAnswer(inv -> {
            TransactionCallback<Object> callback = inv.getArgument(0);
            return callback.doInTransaction(null);
        });

        OutboxProperties props = new OutboxProperties(
                true, 500L, 50, 10000L, "ticketdrop:outbox-dispatcher:lease",
                500L, 5000L, "ticketdrop:events", "ticketdrop:events:dlq",
                10000L, true, 500L, 50, "ticketdrop-event-consumers", 3
        );
        dispatcher = new OutboxDispatcher(
                outboxRepository,
                streamPublisher,
                lease,
                props,
                shutdownManager,
                transactionTemplate
        );
    }

    @Test
    void computesCappedExponentialBackoff() {
        assertThat(dispatcher.computeBackoffMs(1)).isEqualTo(500L);
        assertThat(dispatcher.computeBackoffMs(2)).isEqualTo(1000L);
        assertThat(dispatcher.computeBackoffMs(3)).isEqualTo(2000L);
        assertThat(dispatcher.computeBackoffMs(4)).isEqualTo(4000L);
        assertThat(dispatcher.computeBackoffMs(5)).isEqualTo(5000L);
        assertThat(dispatcher.computeBackoffMs(25)).isEqualTo(5000L);
    }

    @Test
    void skipsDispatchWhenLeaseHeldByAnotherNode() {
        when(lease.tryAcquire(anyString())).thenReturn(LeaseAcquisition.HELD_BY_OTHER);

        OutboxDispatchResult result = dispatcher.dispatchPendingBatch();

        assertThat(result.leaseAcquired()).isFalse();
        assertThat(result.published()).isZero();
        verifyNoInteractions(outboxRepository, streamPublisher);
        verify(lease, never()).release(anyString());
    }

    @Test
    void schedulesRetryWithBackoffAndDeadLettersWhenExhausted() {
        UUID retryEventId = UUID.randomUUID();
        UUID dlqEventId = UUID.randomUUID();
        OutboxEventRow retryable = sampleRow(retryEventId, 0, 3);
        OutboxEventRow exhausted = sampleRow(dlqEventId, 2, 3);

        when(lease.tryAcquire(anyString())).thenReturn(LeaseAcquisition.ACQUIRED);
        when(outboxRepository.findPendingCandidateIds(50)).thenReturn(List.of(retryEventId, dlqEventId));
        when(outboxRepository.lockPendingEventSkipLocked(retryEventId)).thenReturn(Optional.of(retryable));
        when(outboxRepository.lockPendingEventSkipLocked(dlqEventId)).thenReturn(Optional.of(exhausted));
        when(streamPublisher.publish(any())).thenThrow(new RuntimeException("Redis timeout"));

        OutboxDispatchResult result = dispatcher.dispatchPendingBatch();

        assertThat(result.leaseAcquired()).isTrue();
        assertThat(result.inspected()).isEqualTo(2);
        assertThat(result.retried()).isEqualTo(1);
        assertThat(result.deadLettered()).isEqualTo(1);
        verify(outboxRepository).scheduleRetry(eq(retryEventId), eq(1), eq(500L), anyString());
        verify(outboxRepository).markDeadLetter(eq(dlqEventId), eq(3), anyString());
        verify(lease).release(anyString());
    }

    private OutboxEventRow sampleRow(UUID id, int retryCount, int maxRetries) {
        return new OutboxEventRow(
                id,
                UUID.randomUUID(),
                "DROP",
                UUID.randomUUID(),
                "FlashRestockApplied",
                "{}",
                "{}",
                "PENDING",
                retryCount,
                maxRetries,
                Instant.now(),
                null,
                null,
                Instant.now()
        );
    }
}
