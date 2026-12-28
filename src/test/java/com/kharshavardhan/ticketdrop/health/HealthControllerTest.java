package com.kharshavardhan.ticketdrop.health;

import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import java.time.Instant;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.WebMvcTest;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.MockMvc;

@WebMvcTest(HealthController.class)
class HealthControllerTest {

    @Autowired
    private MockMvc mockMvc;

    @MockitoBean
    private HealthCheckService healthCheckService;

    @Test
    void returnsOkWhenHealthy() throws Exception {
        HealthResponse healthy = new HealthResponse(
                HealthStatus.UP,
                "ticket-drop-saga-engine",
                Instant.parse("2026-12-28T06:30:00Z"),
                Map.of(
                        "postgres", DependencyHealth.up(2L, "SELECT 1 succeeded"),
                        "redis", DependencyHealth.up(1L, "PONG")
                )
        );
        when(healthCheckService.checkHealth()).thenReturn(healthy);

        mockMvc.perform(get("/healthz"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("UP"))
                .andExpect(jsonPath("$.service").value("ticket-drop-saga-engine"))
                .andExpect(jsonPath("$.checks.postgres.status").value("UP"))
                .andExpect(jsonPath("$.checks.redis.status").value("UP"));
    }

    @Test
    void returnsServiceUnavailableWhenDown() throws Exception {
        HealthResponse unhealthy = new HealthResponse(
                HealthStatus.DOWN,
                "ticket-drop-saga-engine",
                Instant.parse("2026-12-28T06:30:00Z"),
                Map.of(
                        "postgres", DependencyHealth.up(2L, "SELECT 1 succeeded"),
                        "redis", DependencyHealth.down(12L, "RedisConnectionFailureException: Connection refused")
                )
        );
        when(healthCheckService.checkHealth()).thenReturn(unhealthy);

        mockMvc.perform(get("/healthz"))
                .andExpect(status().isServiceUnavailable())
                .andExpect(jsonPath("$.status").value("DOWN"))
                .andExpect(jsonPath("$.checks.redis.status").value("DOWN"));
    }

    @Test
    void returnsServiceUnavailableWhenShuttingDown() throws Exception {
        HealthResponse draining = new HealthResponse(
                HealthStatus.SHUTTING_DOWN,
                "ticket-drop-saga-engine",
                Instant.parse("2026-12-28T06:30:00Z"),
                Map.of(
                        "application", new DependencyHealth(
                                HealthStatus.SHUTTING_DOWN, 0L, "Graceful shutdown in progress"
                        )
                )
        );
        when(healthCheckService.checkHealth()).thenReturn(draining);

        mockMvc.perform(get("/healthz"))
                .andExpect(status().isServiceUnavailable())
                .andExpect(jsonPath("$.status").value("SHUTTING_DOWN"));
    }
}
