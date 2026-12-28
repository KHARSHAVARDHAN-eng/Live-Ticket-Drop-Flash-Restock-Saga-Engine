package com.kharshavardhan.ticketdrop.sweeper;

import com.kharshavardhan.ticketdrop.config.SweeperProperties;
import com.kharshavardhan.ticketdrop.hold.HoldRedisGuard;
import com.kharshavardhan.ticketdrop.hold.HoldRepository;
import com.kharshavardhan.ticketdrop.hold.HoldRepository.ReservationRow;
import com.kharshavardhan.ticketdrop.hold.HoldRepository.SeatRow;
import com.kharshavardhan.ticketdrop.hold.HoldRepository.TierStockUpdate;
import com.kharshavardhan.ticketdrop.hold.HoldStatus;
import com.kharshavardhan.ticketdrop.lifecycle.GracefulShutdownManager;
import com.kharshavardhan.ticketdrop.observability.TicketDropMetrics;
import com.kharshavardhan.ticketdrop.outbox.OutboxRepository;
import com.kharshavardhan.ticketdrop.sweeper.RedisSweeperLease.LeaseAcquisition;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionTemplate;

@Service
public class HoldExpirySweeper {

    private static final Logger LOGGER = LoggerFactory.getLogger(HoldExpirySweeper.class);
    private static final String RELEASE_REASON_TTL_EXPIRED = "TTL_EXPIRED";

    private final HoldRepository holdRepository;
    private final OutboxRepository outboxRepository;
    private final HoldRedisGuard redisGuard;
    private final RedisSweeperLease sweeperLease;
    private final SweeperProperties sweeperProperties;
    private final GracefulShutdownManager shutdownManager;
    private final TransactionTemplate transactionTemplate;
    private final TicketDropMetrics metrics;
    private final String instanceId;

    public HoldExpirySweeper(
            HoldRepository holdRepository,
            OutboxRepository outboxRepository,
            HoldRedisGuard redisGuard,
            RedisSweeperLease sweeperLease,
            SweeperProperties sweeperProperties,
            GracefulShutdownManager shutdownManager,
            TransactionTemplate transactionTemplate
    ) {
        this(
                holdRepository,
                outboxRepository,
                redisGuard,
                sweeperLease,
                sweeperProperties,
                shutdownManager,
                transactionTemplate,
                new TicketDropMetrics(new SimpleMeterRegistry())
        );
    }

    @Autowired
    public HoldExpirySweeper(
            HoldRepository holdRepository,
            OutboxRepository outboxRepository,
            HoldRedisGuard redisGuard,
            RedisSweeperLease sweeperLease,
            SweeperProperties sweeperProperties,
            GracefulShutdownManager shutdownManager,
            TransactionTemplate transactionTemplate,
            TicketDropMetrics metrics
    ) {
        this.holdRepository = holdRepository;
        this.outboxRepository = outboxRepository;
        this.redisGuard = redisGuard;
        this.sweeperLease = sweeperLease;
        this.sweeperProperties = sweeperProperties;
        this.shutdownManager = shutdownManager;
        this.transactionTemplate = transactionTemplate;
        this.metrics = metrics;
        this.instanceId = "sweeper-" + UUID.randomUUID();
    }

    @Scheduled(fixedDelayString = "${ticketdrop.sweeper.fixed-delay-ms:1000}")
    public void scheduledSweep() {
        if (!sweeperProperties.enabled() || shutdownManager.isShuttingDown()) {
            return;
        }
        sweepExpiredHolds();
    }

    public SweepResult sweepExpiredHolds() {
        if (shutdownManager.isShuttingDown()) {
            return new SweepResult(false, 0, 0);
        }

        String ownerToken = instanceId + ":" + UUID.randomUUID();
        LeaseAcquisition lease = sweeperLease.tryAcquire(ownerToken);
        if (lease == LeaseAcquisition.HELD_BY_OTHER) {
            return new SweepResult(false, 0, 0);
        }

        int inspected = 0;
        int expired = 0;
        try {
            List<UUID> candidateIds = holdRepository.findExpiredHoldCandidateIds(sweeperProperties.batchSize());
            inspected = candidateIds.size();
            for (UUID candidateId : candidateIds) {
                if (shutdownManager.isShuttingDown()) {
                    break;
                }
                ExpiredHoldPostCommit postCommit = transactionTemplate.execute(
                        status -> expireSingleHoldInTransaction(candidateId)
                );
                if (postCommit != null) {
                    redisGuard.syncTierState(
                            postCommit.tierId(),
                            postCommit.tierStock().version(),
                            postCommit.tierStock().availableQuantity()
                    );
                    redisGuard.evictHoldAndSeats(
                            postCommit.tenantId(),
                            postCommit.holdToken(),
                            postCommit.releasedSeatIds()
                    );
                    metrics.recordHoldReleased("sweeper");
                    expired++;
                }
            }
            if (expired > 0) {
                LOGGER.info("Hold-expiry sweeper released {} expired hold(s) out of {} candidate(s).",
                        expired, inspected);
            }
            return new SweepResult(true, inspected, expired);
        } finally {
            if (lease == LeaseAcquisition.ACQUIRED) {
                sweeperLease.release(ownerToken);
            }
        }
    }

    private ExpiredHoldPostCommit expireSingleHoldInTransaction(UUID reservationId) {
        // Global lock order: reservations (SKIP LOCKED) -> ticket_tiers -> seat_inventory (ORDER BY id ASC)
        Optional<ReservationRow> lockedOpt = holdRepository.lockExpiredHoldSkipLocked(reservationId);
        if (lockedOpt.isEmpty()) {
            return null;
        }

        ReservationRow reservation = lockedOpt.get();
        holdRepository.lockTierByIdForUpdate(reservation.tenantId(), reservation.tierId())
                .orElseThrow(() -> new IllegalStateException(
                        "Tier missing for expired reservation " + reservation.id()
                ));

        List<SeatRow> lockedSeats = holdRepository.lockSeatsByReservationOrdered(
                reservation.tenantId(),
                reservation.id()
        );
        List<UUID> releasedSeatIds = lockedSeats.stream().map(SeatRow::id).toList();
        if (!releasedSeatIds.isEmpty()) {
            holdRepository.releaseSeatsForReservation(reservation.tenantId(), reservation.id());
        }

        TierStockUpdate tierStock = holdRepository.restoreTierAvailable(
                reservation.tenantId(),
                reservation.tierId(),
                reservation.quantity()
        );

        ReservationRow expiredRow = holdRepository.markReservationReleased(
                reservation.tenantId(),
                reservation.id(),
                HoldStatus.EXPIRED,
                RELEASE_REASON_TTL_EXPIRED
        );

        emitHoldExpiredOutboxEvent(expiredRow, releasedSeatIds);

        return new ExpiredHoldPostCommit(
                expiredRow.tenantId(),
                expiredRow.holdToken(),
                expiredRow.tierId(),
                tierStock,
                releasedSeatIds
        );
    }

    private void emitHoldExpiredOutboxEvent(ReservationRow expiredRow, List<UUID> releasedSeatIds) {
        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put("reservationId", expiredRow.id().toString());
        payload.put("holdToken", expiredRow.holdToken().toString());
        payload.put("dropId", expiredRow.dropId().toString());
        payload.put("tierId", expiredRow.tierId().toString());
        payload.put("customerId", expiredRow.customerId());
        payload.put("quantity", expiredRow.quantity());
        payload.put("status", expiredRow.status().name());
        payload.put("seatIds", releasedSeatIds.stream().map(UUID::toString).toList());
        payload.put("holdExpiresAt", expiredRow.holdExpiresAt().toString());
        if (expiredRow.releasedAt() != null) {
            payload.put("releasedAt", expiredRow.releasedAt().toString());
        }
        payload.put("releaseReason", RELEASE_REASON_TTL_EXPIRED);

        Map<String, Object> headers = new LinkedHashMap<>();
        headers.put("source", "hold-expiry-sweeper");
        headers.put("schemaVersion", 1);

        outboxRepository.insertEvent(
                expiredRow.tenantId(),
                "RESERVATION",
                expiredRow.id(),
                "HoldExpired",
                payload,
                headers
        );
    }

    private record ExpiredHoldPostCommit(
            UUID tenantId,
            UUID holdToken,
            UUID tierId,
            TierStockUpdate tierStock,
            List<UUID> releasedSeatIds
    ) {
    }
}
