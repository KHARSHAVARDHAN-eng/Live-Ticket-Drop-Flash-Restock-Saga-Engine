package com.kharshavardhan.ticketdrop.health;

import com.kharshavardhan.ticketdrop.config.HealthProperties;
import com.kharshavardhan.ticketdrop.lifecycle.GracefulShutdownManager;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.Statement;
import java.time.Clock;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;
import javax.sql.DataSource;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.redis.connection.RedisConnection;
import org.springframework.data.redis.connection.RedisConnectionFactory;
import org.springframework.stereotype.Service;

@Service
public class HealthCheckService {

    private static final Logger LOGGER = LoggerFactory.getLogger(HealthCheckService.class);

    private final DataSource dataSource;
    private final RedisConnectionFactory redisConnectionFactory;
    private final GracefulShutdownManager shutdownManager;
    private final HealthProperties healthProperties;
    private final Clock clock;
    private final String serviceName;

    public HealthCheckService(
            DataSource dataSource,
            RedisConnectionFactory redisConnectionFactory,
            GracefulShutdownManager shutdownManager,
            HealthProperties healthProperties,
            Clock clock,
            @Value("${spring.application.name:ticket-drop-saga-engine}") String serviceName
    ) {
        this.dataSource = dataSource;
        this.redisConnectionFactory = redisConnectionFactory;
        this.shutdownManager = shutdownManager;
        this.healthProperties = healthProperties;
        this.clock = clock;
        this.serviceName = serviceName;
    }

    public HealthResponse checkHealth() {
        Instant now = clock.instant();
        Map<String, DependencyHealth> checks = new LinkedHashMap<>();

        if (shutdownManager.isShuttingDown()) {
            checks.put(
                    "application",
                    new DependencyHealth(HealthStatus.SHUTTING_DOWN, 0L, "Graceful shutdown in progress")
            );
            return new HealthResponse(HealthStatus.SHUTTING_DOWN, serviceName, now, checks);
        }

        DependencyHealth postgres = checkPostgres();
        DependencyHealth redis = checkRedis();
        checks.put("postgres", postgres);
        checks.put("redis", redis);

        HealthStatus overall = (postgres.status() == HealthStatus.UP && redis.status() == HealthStatus.UP)
                ? HealthStatus.UP
                : HealthStatus.DOWN;

        return new HealthResponse(overall, serviceName, now, checks);
    }

    private DependencyHealth checkPostgres() {
        long startNanos = System.nanoTime();
        try (
                Connection connection = dataSource.getConnection();
                Statement statement = connection.createStatement()
        ) {
            statement.setQueryTimeout(healthProperties.dbTimeoutSeconds());
            try (ResultSet resultSet = statement.executeQuery("SELECT 1")) {
                if (resultSet.next() && resultSet.getInt(1) == 1) {
                    return DependencyHealth.up(elapsedMillis(startNanos), "SELECT 1 succeeded");
                }
                return DependencyHealth.down(elapsedMillis(startNanos), "Unexpected SELECT 1 result");
            }
        } catch (Exception ex) {
            LOGGER.warn("PostgreSQL health check failed: {}", ex.getMessage());
            return DependencyHealth.down(elapsedMillis(startNanos), sanitizeError(ex));
        }
    }

    private DependencyHealth checkRedis() {
        long startNanos = System.nanoTime();
        try (RedisConnection connection = redisConnectionFactory.getConnection()) {
            String reply = connection.ping();
            if ("PONG".equalsIgnoreCase(reply)) {
                return DependencyHealth.up(elapsedMillis(startNanos), "PONG");
            }
            return DependencyHealth.down(
                    elapsedMillis(startNanos),
                    "Unexpected PING reply: " + (reply == null ? "null" : reply)
            );
        } catch (Exception ex) {
            LOGGER.warn("Redis health check failed: {}", ex.getMessage());
            return DependencyHealth.down(elapsedMillis(startNanos), sanitizeError(ex));
        }
    }

    private long elapsedMillis(long startNanos) {
        return Math.max(0L, (System.nanoTime() - startNanos) / 1_000_000L);
    }

    private String sanitizeError(Exception ex) {
        String simpleName = ex.getClass().getSimpleName();
        String message = ex.getMessage();
        if (message == null || message.isBlank()) {
            return simpleName;
        }
        String singleLine = message.replace('\n', ' ').replace('\r', ' ').trim();
        if (singleLine.length() > 160) {
            singleLine = singleLine.substring(0, 160) + "...";
        }
        return simpleName + ": " + singleLine;
    }
}
