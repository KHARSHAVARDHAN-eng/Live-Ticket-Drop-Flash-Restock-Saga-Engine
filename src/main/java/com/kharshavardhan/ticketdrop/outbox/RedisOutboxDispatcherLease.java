package com.kharshavardhan.ticketdrop.outbox;

import com.kharshavardhan.ticketdrop.config.OutboxProperties;
import java.time.Duration;
import java.util.Collections;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Component;

@Component
public class RedisOutboxDispatcherLease {

    public enum LeaseAcquisition {
        ACQUIRED,
        HELD_BY_OTHER,
        REDIS_UNAVAILABLE
    }

    private static final Logger LOGGER = LoggerFactory.getLogger(RedisOutboxDispatcherLease.class);

    private static final DefaultRedisScript<Long> RELEASE_LEASE_SCRIPT = new DefaultRedisScript<>(
            "if redis.call('GET', KEYS[1]) == ARGV[1] then "
                    + "return redis.call('DEL', KEYS[1]) "
                    + "else "
                    + "return 0 "
                    + "end",
            Long.class
    );

    private final StringRedisTemplate redisTemplate;
    private final OutboxProperties outboxProperties;

    public RedisOutboxDispatcherLease(StringRedisTemplate redisTemplate, OutboxProperties outboxProperties) {
        this.redisTemplate = redisTemplate;
        this.outboxProperties = outboxProperties;
    }

    public LeaseAcquisition tryAcquire(String ownerId) {
        try {
            Boolean acquired = redisTemplate.opsForValue().setIfAbsent(
                    outboxProperties.dispatchLeaseKey(),
                    ownerId,
                    Duration.ofMillis(outboxProperties.dispatchLeaseTtlMs())
            );
            return Boolean.TRUE.equals(acquired)
                    ? LeaseAcquisition.ACQUIRED
                    : LeaseAcquisition.HELD_BY_OTHER;
        } catch (Exception ex) {
            LOGGER.warn("Unable to acquire outbox dispatcher Redis lease; falling back to PG SKIP LOCKED: {}",
                    ex.getMessage());
            return LeaseAcquisition.REDIS_UNAVAILABLE;
        }
    }

    public void release(String ownerId) {
        try {
            redisTemplate.execute(
                    RELEASE_LEASE_SCRIPT,
                    Collections.singletonList(outboxProperties.dispatchLeaseKey()),
                    ownerId
            );
        } catch (Exception ex) {
            LOGGER.warn("Failed to release outbox dispatcher Redis lease: {}", ex.getMessage());
        }
    }
}
