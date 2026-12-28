package com.kharshavardhan.ticketdrop.sweeper;

import com.kharshavardhan.ticketdrop.config.SweeperProperties;
import java.time.Duration;
import java.util.Collections;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Component;

@Component
public class RedisSweeperLease {

    public enum LeaseAcquisition {
        ACQUIRED,
        HELD_BY_OTHER,
        REDIS_UNAVAILABLE
    }

    private static final Logger LOGGER = LoggerFactory.getLogger(RedisSweeperLease.class);

    private static final DefaultRedisScript<Long> RELEASE_LEASE_SCRIPT = new DefaultRedisScript<>(
            "if redis.call('GET', KEYS[1]) == ARGV[1] then "
                    + "return redis.call('DEL', KEYS[1]) "
                    + "else "
                    + "return 0 "
                    + "end",
            Long.class
    );

    private final StringRedisTemplate redisTemplate;
    private final SweeperProperties sweeperProperties;

    public RedisSweeperLease(StringRedisTemplate redisTemplate, SweeperProperties sweeperProperties) {
        this.redisTemplate = redisTemplate;
        this.sweeperProperties = sweeperProperties;
    }

    public LeaseAcquisition tryAcquire(String ownerId) {
        try {
            Boolean acquired = redisTemplate.opsForValue().setIfAbsent(
                    sweeperProperties.leaseKey(),
                    ownerId,
                    Duration.ofMillis(sweeperProperties.leaseTtlMs())
            );
            return Boolean.TRUE.equals(acquired)
                    ? LeaseAcquisition.ACQUIRED
                    : LeaseAcquisition.HELD_BY_OTHER;
        } catch (Exception ex) {
            LOGGER.warn("Unable to acquire Redis sweeper lease; falling back to PostgreSQL SKIP LOCKED: {}",
                    ex.getMessage());
            return LeaseAcquisition.REDIS_UNAVAILABLE;
        }
    }

    public void release(String ownerId) {
        try {
            redisTemplate.execute(
                    RELEASE_LEASE_SCRIPT,
                    Collections.singletonList(sweeperProperties.leaseKey()),
                    ownerId
            );
        } catch (Exception ex) {
            LOGGER.warn("Failed to release Redis sweeper lease for owner {}: {}", ownerId, ex.getMessage());
        }
    }
}
