package com.kharshavardhan.ticketdrop.saga;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import com.kharshavardhan.ticketdrop.config.SagaProperties;
import com.kharshavardhan.ticketdrop.hold.HoldRepository;
import com.kharshavardhan.ticketdrop.lifecycle.GracefulShutdownManager;
import com.kharshavardhan.ticketdrop.saga.RedisSagaRecoveryLease.LeaseAcquisition;
import java.util.List;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.transaction.support.TransactionTemplate;

class SagaRecoverySweeperTest {

    private SagaRepository sagaRepository;
    private HoldRepository holdRepository;
    private CheckoutSagaService checkoutSagaService;
    private RedisSagaRecoveryLease recoveryLease;
    private GracefulShutdownManager shutdownManager;
    private TransactionTemplate transactionTemplate;
    private SagaRecoverySweeper sweeper;

    @BeforeEach
    void setUp() {
        sagaRepository = mock(SagaRepository.class);
        holdRepository = mock(HoldRepository.class);
        checkoutSagaService = mock(CheckoutSagaService.class);
        recoveryLease = mock(RedisSagaRecoveryLease.class);
        shutdownManager = new GracefulShutdownManager();
        transactionTemplate = mock(TransactionTemplate.class);
        sweeper = new SagaRecoverySweeper(
                sagaRepository,
                holdRepository,
                checkoutSagaService,
                recoveryLease,
                new SagaProperties(120, true, 2000L, 50, 10000L, "ticketdrop:saga-recovery:lease"),
                shutdownManager,
                transactionTemplate
        );
    }

    @Test
    void skipsRecoveryWhenLeaseHeldByAnotherNode() {
        when(recoveryLease.tryAcquire(anyString())).thenReturn(LeaseAcquisition.HELD_BY_OTHER);

        SagaRecoveryResult result = sweeper.recoverStalledOrTimedOutSagas();

        assertThat(result.leaseAcquired()).isFalse();
        assertThat(result.sagasCompensated()).isZero();
        verifyNoInteractions(sagaRepository, holdRepository, checkoutSagaService);
        verify(recoveryLease, never()).release(anyString());
    }

    @Test
    void skipsRecoveryDuringGracefulShutdown() {
        shutdownManager.markShuttingDown();

        SagaRecoveryResult result = sweeper.recoverStalledOrTimedOutSagas();

        assertThat(result.leaseAcquired()).isFalse();
        verifyNoInteractions(recoveryLease, sagaRepository);
    }

    @Test
    void fallsBackToPostgresSkipLockedWhenRedisUnavailable() {
        when(recoveryLease.tryAcquire(anyString())).thenReturn(LeaseAcquisition.REDIS_UNAVAILABLE);
        when(sagaRepository.findRecoveryCandidateIds(anyInt())).thenReturn(List.of());

        SagaRecoveryResult result = sweeper.recoverStalledOrTimedOutSagas();

        assertThat(result.leaseAcquired()).isTrue();
        assertThat(result.candidatesInspected()).isZero();
        verify(sagaRepository).findRecoveryCandidateIds(50);
        verify(recoveryLease, never()).release(anyString());
    }

    @Test
    void releasesLeaseEvenWhenQueryThrows() {
        when(recoveryLease.tryAcquire(anyString())).thenReturn(LeaseAcquisition.ACQUIRED);
        when(sagaRepository.findRecoveryCandidateIds(50)).thenThrow(new RuntimeException("DB error"));

        assertThrows(RuntimeException.class, sweeper::recoverStalledOrTimedOutSagas);

        verify(recoveryLease).release(anyString());
    }
}
