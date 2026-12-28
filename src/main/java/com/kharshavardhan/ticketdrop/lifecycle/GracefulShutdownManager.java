package com.kharshavardhan.ticketdrop.lifecycle;

import java.util.concurrent.atomic.AtomicBoolean;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.ContextClosedEvent;
import org.springframework.context.event.EventListener;
import org.springframework.stereotype.Component;

@Component
public class GracefulShutdownManager {

    private static final Logger LOGGER = LoggerFactory.getLogger(GracefulShutdownManager.class);

    private final AtomicBoolean shuttingDown = new AtomicBoolean(false);

    @EventListener(ApplicationReadyEvent.class)
    public void onApplicationReady() {
        shuttingDown.set(false);
        LOGGER.info("Ticket-Drop Saga Engine is ready to serve requests.");
    }

    @EventListener(ContextClosedEvent.class)
    public void onContextClosed() {
        if (shuttingDown.compareAndSet(false, true)) {
            LOGGER.info("Graceful shutdown initiated; marking /healthz unavailable and draining in-flight requests.");
        }
    }

    public boolean isShuttingDown() {
        return shuttingDown.get();
    }

    public void markShuttingDown() {
        shuttingDown.set(true);
    }
}
