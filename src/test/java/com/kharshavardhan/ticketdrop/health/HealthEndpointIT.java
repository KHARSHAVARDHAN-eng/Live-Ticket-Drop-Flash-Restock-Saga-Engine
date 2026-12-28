package com.kharshavardhan.ticketdrop.health;

import static org.assertj.core.api.Assertions.assertThat;

import com.kharshavardhan.ticketdrop.lifecycle.GracefulShutdownManager;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class HealthEndpointIT {

    @Autowired
    private TestRestTemplate restTemplate;

    @Autowired
    private GracefulShutdownManager shutdownManager;

    @Test
    void healthzVerifiesLivePostgresAndRedis() {
        ResponseEntity<HealthResponse> response = restTemplate.getForEntity("/healthz", HealthResponse.class);

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(response.getBody()).isNotNull();
        assertThat(response.getBody().status()).isEqualTo(HealthStatus.UP);
        assertThat(response.getBody().service()).isEqualTo("ticket-drop-saga-engine");
        assertThat(response.getBody().timestamp()).isNotNull();
        assertThat(response.getBody().checks()).containsKeys("postgres", "redis");
        assertThat(response.getBody().checks().get("postgres").status()).isEqualTo(HealthStatus.UP);
        assertThat(response.getBody().checks().get("redis").status()).isEqualTo(HealthStatus.UP);
    }

    @Test
    void healthzReturnsServiceUnavailableDuringGracefulShutdown() {
        try {
            shutdownManager.markShuttingDown();

            ResponseEntity<HealthResponse> response = restTemplate.getForEntity("/healthz", HealthResponse.class);

            assertThat(response.getStatusCode()).isEqualTo(HttpStatus.SERVICE_UNAVAILABLE);
            assertThat(response.getBody()).isNotNull();
            assertThat(response.getBody().status()).isEqualTo(HealthStatus.SHUTTING_DOWN);
        } finally {
            shutdownManager.onApplicationReady();
        }
    }
}
