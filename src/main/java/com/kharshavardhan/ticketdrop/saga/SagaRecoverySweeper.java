package com.kharshavardhan.ticketdrop.saga;

import com.kharshavardhan.ticketdrop.config.SagaProperties;
import com.kharshavardhan.ticketdrop.hold.HoldRepository;
import com.kharshavardhan.ticketdrop.hold.HoldRepository.ReservationRow;
import com.kharshavardhan.ticketdrop.hold.HoldStatus;
import com.kharshavardhan.ticketdrop.lifecycle.GracefulShutdownManager;
import com.kharshavardhan.ticketdrop.observability.TicketDropMetrics;
import com.kharshavardhan.ticketdrop.saga.CheckoutSagaService.CompensationOutcome;
import com.kharshavardhan.ticketdrop.saga.CheckoutSagaService.PostCommitRedisSync;
import com.kharshavardhan.ticketdrop.saga.RedisSagaRecoveryLease.LeaseAcquisition;
import com.kharshavardhan.ticketdrop.saga.SagaRepository.SagaInstanceRow;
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
public class SagaRecoverySweeper {

    private static final Logger LOGGER = LoggerFactory.getLogger(SagaRecoverySweeper.class);

    private final SagaRepository sagaRepository;
    private final HoldRepository holdRepository;
    private final CheckoutSagaService checkoutSagaService;
    private final RedisSagaRecoveryLease recoveryLease;
    private final SagaProperties sagaProperties;
    private final GracefulShutdownManager shutdownManager;
    private final TransactionTemplate transactionTemplate;
    private final TicketDropMetrics metrics;
    private final String instanceId;

    public SagaRecoverySweeper(
            SagaRepository sagaRepository,
            HoldRepository holdRepository,
            CheckoutSagaService checkoutSagaService,
            RedisSagaRecoveryLease recoveryLease,
            SagaProperties sagaProperties,
            GracefulShutdownManager shutdownManager,
            TransactionTemplate transactionTemplate
    ) {
        this(
                sagaRepository,
                holdRepository,
                checkoutSagaService,
                recoveryLease,
                sagaProperties,
                shutdownManager,
                transactionTemplate,
                new TicketDropMetrics(new SimpleMeterRegistry())
        );
    }

    @Autowired
    public SagaRecoverySweeper(
            SagaRepository sagaRepository,
            HoldRepository holdRepository,
            CheckoutSagaService checkoutSagaService,
            RedisSagaRecoveryLease recoveryLease,
            SagaProperties sagaProperties,
            GracefulShutdownManager shutdownManager,
            TransactionTemplate transactionTemplate,
            TicketDropMetrics metrics
    ) {
        this.sagaRepository = sagaRepository;
        this.holdRepository = holdRepository;
        this.checkoutSagaService = checkoutSagaService;
        this.recoveryLease = recoveryLease;
        this.sagaProperties = sagaProperties;
        this.shutdownManager = shutdownManager;
        this.transactionTemplate = transactionTemplate;
        this.metrics = metrics;
        this.instanceId = "saga-recovery-" + UUID.randomUUID();
    }

    @Scheduled(fixedDelayString = "${ticketdrop.saga.recovery-fixed-delay-ms:2000}")
    public void scheduledRecoverySweep() {
        if (!sagaProperties.recoveryEnabled() || shutdownManager.isShuttingDown()) {
            return;
        }
        recoverStalledOrTimedOutSagas();
    }

    public SagaRecoveryResult recoverStalledOrTimedOutSagas() {
        if (shutdownManager.isShuttingDown()) {
            return new SagaRecoveryResult(false, 0, 0);
        }

        String ownerToken = instanceId + ":" + UUID.randomUUID();
        LeaseAcquisition lease = recoveryLease.tryAcquire(ownerToken);
        if (lease == LeaseAcquisition.HELD_BY_OTHER) {
            return new SagaRecoveryResult(false, 0, 0);
        }

        int inspected = 0;
        int compensated = 0;
        try {
            List<UUID> candidateIds = sagaRepository.findRecoveryCandidateIds(sagaProperties.recoveryBatchSize());
            inspected = candidateIds.size();
            for (UUID candidateId : candidateIds) {
                if (shutdownManager.isShuttingDown()) {
                    break;
                }
                PostCommitRedisSync postSync = transactionTemplate.execute(
                        status -> recoverSingleSagaInTransaction(candidateId)
                );
                if (postSync != null) {
                    checkoutSagaService.applyPostCommitRedisSync(postSync);
                    compensated++;
                }
            }
            if (compensated > 0) {
                LOGGER.info("Saga recovery sweeper compensated {} stalled/timed-out saga(s) out of {} candidate(s).",
                        compensated, inspected);
            }
            return new SagaRecoveryResult(true, inspected, compensated);
        } finally {
            if (lease == LeaseAcquisition.ACQUIRED) {
                recoveryLease.release(ownerToken);
            }
        }
    }

    private PostCommitRedisSync recoverSingleSagaInTransaction(UUID sagaId) {
        // Global lock order: saga_instances (SKIP LOCKED) -> reservations -> ticket_tiers -> seat_inventory
        Optional<SagaInstanceRow> sagaOpt = sagaRepository.lockRecoverableSagaSkipLocked(sagaId);
        if (sagaOpt.isEmpty()) {
            return null;
        }
        SagaInstanceRow saga = sagaOpt.get();
        ReservationRow reservation = holdRepository.lockReservationByIdForUpdate(saga.tenantId(), saga.reservationId())
                .orElseThrow(() -> new IllegalStateException("Reservation missing for saga " + saga.id()));

        boolean crashedCompensating = saga.status() == SagaStatus.COMPENSATING;
        HoldStatus targetReservationStatus = crashedCompensating ? HoldStatus.CANCELLED : HoldStatus.EXPIRED;
        String releaseReason = crashedCompensating ? "RECOVERY_COMPENSATED" : "PAYMENT_TIMEOUT";
        String failureMessage = crashedCompensating
                ? "Recovered crashed COMPENSATING saga and finalized compensating rollback"
                : "Payment deadline elapsed without settlement; compensated automatically";

        CompensationOutcome outcome = checkoutSagaService.compensateLockedSagaInTransaction(
                saga,
                reservation,
                targetReservationStatus,
                releaseReason,
                failureMessage,
                "saga-recovery-sweeper",
                true
        );
        metrics.recordSagaRecovery(releaseReason);
        return outcome.postCommitSync();
    }
}
