package com.kharshavardhan.ticketdrop.health;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import com.kharshavardhan.ticketdrop.config.HealthProperties;
import com.kharshavardhan.ticketdrop.lifecycle.GracefulShutdownManager;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import javax.sql.DataSource;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.data.redis.RedisConnectionFailureException;
import org.springframework.data.redis.connection.RedisConnection;
import org.springframework.data.redis.connection.RedisConnectionFactory;

class HealthCheckServiceTest {

    private static final Instant FIXED_NOW = Instant.parse("2026-12-28T06:30:00Z");

    private DataSource dataSource;
    private RedisConnectionFactory redisConnectionFactory;
    private GracefulShutdownManager shutdownManager;
    private HealthCheckService healthCheckService;

    @BeforeEach
    void setUp() {
        dataSource = mock(DataSource.class);
        redisConnectionFactory = mock(RedisConnectionFactory.class);
        shutdownManager = new GracefulShutdownManager();
        healthCheckService = new HealthCheckService(
                dataSource,
                redisConnectionFactory,
                shutdownManager,
                new HealthProperties(2),
                Clock.fixed(FIXED_NOW, ZoneOffset.UTC),
                "ticket-drop-saga-engine"
        );
    }

    @Test
    void returnsUpWhenPostgresAndRedisSucceed() throws Exception {
        mockHealthyPostgres();
        mockHealthyRedis();

        HealthResponse response = healthCheckService.checkHealth();

        assertThat(response.status()).isEqualTo(HealthStatus.UP);
        assertThat(response.service()).isEqualTo("ticket-drop-saga-engine");
        assertThat(response.timestamp()).isEqualTo(FIXED_NOW);
        assertThat(response.checks()).containsKeys("postgres", "redis");
        assertThat(response.checks().get("postgres").status()).isEqualTo(HealthStatus.UP);
        assertThat(response.checks().get("redis").status()).isEqualTo(HealthStatus.UP);
        assertThat(response.checks().get("redis").detail()).isEqualTo("PONG");
    }

    @Test
    void returnsDownWhenPostgresFails() throws Exception {
        when(dataSource.getConnection()).thenThrow(new SQLException("Connection refused"));
        mockHealthyRedis();

        HealthResponse response = healthCheckService.checkHealth();

        assertThat(response.status()).isEqualTo(HealthStatus.DOWN);
        assertThat(response.checks().get("postgres").status()).isEqualTo(HealthStatus.DOWN);
        assertThat(response.checks().get("postgres").detail()).contains("SQLException");
        assertThat(response.checks().get("redis").status()).isEqualTo(HealthStatus.UP);
    }

    @Test
    void returnsDownWhenRedisFails() throws Exception {
        mockHealthyPostgres();
        when(redisConnectionFactory.getConnection())
                .thenThrow(new RedisConnectionFailureException("Unable to connect to Redis"));

        HealthResponse response = healthCheckService.checkHealth();

        assertThat(response.status()).isEqualTo(HealthStatus.DOWN);
        assertThat(response.checks().get("postgres").status()).isEqualTo(HealthStatus.UP);
        assertThat(response.checks().get("redis").status()).isEqualTo(HealthStatus.DOWN);
        assertThat(response.checks().get("redis").detail()).contains("RedisConnectionFailureException");
    }

    @Test
    void returnsDownWhenRedisReturnsUnexpectedReply() throws Exception {
        mockHealthyPostgres();
        RedisConnection redisConnection = mock(RedisConnection.class);
        when(redisConnectionFactory.getConnection()).thenReturn(redisConnection);
        when(redisConnection.ping()).thenReturn("LOADING");

        HealthResponse response = healthCheckService.checkHealth();

        assertThat(response.status()).isEqualTo(HealthStatus.DOWN);
        assertThat(response.checks().get("redis").status()).isEqualTo(HealthStatus.DOWN);
        assertThat(response.checks().get("redis").detail()).contains("Unexpected PING reply: LOADING");
        verify(redisConnection).close();
    }

    @Test
    void returnsShuttingDownImmediatelyWhenDraining() {
        shutdownManager.onContextClosed();

        HealthResponse response = healthCheckService.checkHealth();

        assertThat(response.status()).isEqualTo(HealthStatus.SHUTTING_DOWN);
        assertThat(response.checks()).containsKey("application");
        assertThat(response.checks().get("application").status()).isEqualTo(HealthStatus.SHUTTING_DOWN);
        verifyNoInteractions(dataSource, redisConnectionFactory);
    }

    private void mockHealthyPostgres() throws Exception {
        Connection connection = mock(Connection.class);
        Statement statement = mock(Statement.class);
        ResultSet resultSet = mock(ResultSet.class);

        when(dataSource.getConnection()).thenReturn(connection);
        when(connection.createStatement()).thenReturn(statement);
        when(statement.executeQuery("SELECT 1")).thenReturn(resultSet);
        when(resultSet.next()).thenReturn(true);
        when(resultSet.getInt(1)).thenReturn(1);
    }

    private void mockHealthyRedis() {
        RedisConnection redisConnection = mock(RedisConnection.class);
        when(redisConnectionFactory.getConnection()).thenReturn(redisConnection);
        when(redisConnection.ping()).thenReturn("PONG");
    }
}
