package com.kharshavardhan.ticketdrop.lifecycle;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

class GracefulShutdownManagerTest {

    @Test
    void tracksLifecycleTransitions() {
        GracefulShutdownManager manager = new GracefulShutdownManager();

        assertThat(manager.isShuttingDown()).isFalse();

        manager.onContextClosed();
        assertThat(manager.isShuttingDown()).isTrue();

        manager.onApplicationReady();
        assertThat(manager.isShuttingDown()).isFalse();

        manager.markShuttingDown();
        assertThat(manager.isShuttingDown()).isTrue();
    }
}
