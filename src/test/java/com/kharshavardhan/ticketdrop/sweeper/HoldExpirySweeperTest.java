package com.kharshavardhan.ticketdrop.sweeper;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import com.kharshavardhan.ticketdrop.config.SweeperProperties;
import com.kharshavardhan.ticketdrop.hold.HoldRedisGuard;
import com.kharshavardhan.ticketdrop.hold.HoldRepository;
import com.kharshavardhan.ticketdrop.lifecycle.GracefulShutdownManager;
import com.kharshavardhan.ticketdrop.outbox.OutboxRepository;
import com.kharshavardhan.ticketdrop.sweeper.RedisSweeperLease.LeaseAcquisition;
import java.util.List;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.transaction.support.TransactionTemplate;

class HoldExpirySweeperTest {

    private HoldRepository holdRepository;
    private OutboxRepository outboxRepository;
    private HoldRedisGuard redisGuard;
    private RedisSweeperLease sweeperLease;
    private GracefulShutdownManager shutdownManager;
    private TransactionTemplate transactionTemplate;
    private HoldExpirySweeper sweeper;

    @BeforeEach
    void setUp() {
        holdRepository = mock(HoldRepository.class);
        outboxRepository = mock(OutboxRepository.class);
        redisGuard = mock(HoldRedisGuard.class);
        sweeperLease = mock(RedisSweeperLease.class);
        shutdownManager = new GracefulShutdownManager();
        transactionTemplate = mock(TransactionTemplate.class);
        sweeper = new HoldExpirySweeper(
                holdRepository,
                outboxRepository,
                redisGuard,
                sweeperLease,
                new SweeperProperties(true, 1000L, 50, 10000L, "ticketdrop:sweeper:lease"),
                shutdownManager,
                transactionTemplate
        );
    }

    @Test
    void skipsSweepWhenLeaseHeldByAnotherInstance() {
        when(sweeperLease.tryAcquire(anyString())).thenReturn(LeaseAcquisition.HELD_BY_OTHER);

        SweepResult result = sweeper.sweepExpiredHolds();

        assertThat(result.leaseAcquired()).isFalse();
        assertThat(result.candidatesInspected()).isZero();
        assertThat(result.expiredReleased()).isZero();
        verifyNoInteractions(holdRepository, outboxRepository);
        verify(sweeperLease, never()).release(anyString());
    }

    @Test
    void skipsSweepDuringGracefulShutdown() {
        shutdownManager.markShuttingDown();

        SweepResult result = sweeper.sweepExpiredHolds();

        assertThat(result.leaseAcquired()).isFalse();
        verifyNoInteractions(sweeperLease, holdRepository);
    }

    @Test
    void fallsBackToPostgresSkipLockedWhenRedisUnavailable() {
        when(sweeperLease.tryAcquire(anyString())).thenReturn(LeaseAcquisition.REDIS_UNAVAILABLE);
        when(holdRepository.findExpiredHoldCandidateIds(anyInt())).thenReturn(List.of());

        SweepResult result = sweeper.sweepExpiredHolds();

        assertThat(result.leaseAcquired()).isTrue();
        assertThat(result.candidatesInspected()).isZero();
        verify(holdRepository).findExpiredHoldCandidateIds(50);
        verify(sweeperLease, never()).release(anyString());
    }

    @Test
    void releasesLeaseEvenWhenRepositoryThrows() {
        when(sweeperLease.tryAcquire(anyString())).thenReturn(LeaseAcquisition.ACQUIRED);
        when(holdRepository.findExpiredHoldCandidateIds(50)).thenThrow(new RuntimeException("DB timeout"));

        org.junit.jupiter.api.Assertions.assertThrows(RuntimeException.class, sweeper::sweepExpiredHolds);

        verify(sweeperLease).release(anyString());
    }
}
