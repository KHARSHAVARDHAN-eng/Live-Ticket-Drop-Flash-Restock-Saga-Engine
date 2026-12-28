package com.kharshavardhan.ticketdrop.hold;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.kharshavardhan.ticketdrop.config.HoldProperties;
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Component;

@Component
public class HoldRedisGuard {

    public enum FastPathDecision {
        CACHE_MISS,
        ALLOWED,
        SOLD_OUT,
        SEAT_HELD
    }

    private static final Logger LOGGER = LoggerFactory.getLogger(HoldRedisGuard.class);

    private static final DefaultRedisScript<Long> CHECK_AND_DECREMENT_SCRIPT = new DefaultRedisScript<>(
            "if redis.call('EXISTS', KEYS[1]) == 0 then "
                    + "return -1 "
                    + "end "
                    + "local avail = tonumber(redis.call('HGET', KEYS[1], 'available')) "
                    + "local qty = tonumber(ARGV[1]) "
                    + "if avail == nil then "
                    + "return -1 "
                    + "end "
                    + "if avail < qty then "
                    + "return 0 "
                    + "end "
                    + "redis.call('HINCRBY', KEYS[1], 'available', -qty) "
                    + "return 1",
            Long.class
    );

    private static final DefaultRedisScript<Long> SYNC_TIER_STATE_SCRIPT = new DefaultRedisScript<>(
            "local curVer = tonumber(redis.call('HGET', KEYS[1], 'version')) "
                    + "local newVer = tonumber(ARGV[1]) "
                    + "if curVer == nil or newVer >= curVer then "
                    + "redis.call('HSET', KEYS[1], 'version', ARGV[1], 'available', ARGV[2]) "
                    + "redis.call('EXPIRE', KEYS[1], tonumber(ARGV[3])) "
                    + "return 1 "
                    + "end "
                    + "return 0",
            Long.class
    );

    private final StringRedisTemplate redisTemplate;
    private final ObjectMapper objectMapper;
    private final HoldProperties holdProperties;
    private final Clock clock;

    public HoldRedisGuard(
            StringRedisTemplate redisTemplate,
            ObjectMapper objectMapper,
            HoldProperties holdProperties,
            Clock clock
    ) {
        this.redisTemplate = redisTemplate;
        this.objectMapper = objectMapper;
        this.holdProperties = holdProperties;
        this.clock = clock;
    }

    public FastPathDecision tryFastPathGuard(UUID tierId, int quantity, List<UUID> requestedSeatIds) {
        if (!holdProperties.redisFastPathEnabled()) {
            return FastPathDecision.CACHE_MISS;
        }
        try {
            if (requestedSeatIds != null && !requestedSeatIds.isEmpty()) {
                List<String> seatKeys = requestedSeatIds.stream()
                        .map(this::seatHoldKey)
                        .toList();
                List<String> heldTokens = redisTemplate.opsForValue().multiGet(seatKeys);
                if (heldTokens != null && heldTokens.stream().anyMatch(v -> v != null && !v.isBlank())) {
                    return FastPathDecision.SEAT_HELD;
                }
            }

            Long result = redisTemplate.execute(
                    CHECK_AND_DECREMENT_SCRIPT,
                    Collections.singletonList(tierStateKey(tierId)),
                    String.valueOf(quantity)
            );
            if (result == null || result < 0) {
                return FastPathDecision.CACHE_MISS;
            }
            return result == 0 ? FastPathDecision.SOLD_OUT : FastPathDecision.ALLOWED;
        } catch (Exception ex) {
            LOGGER.warn("Redis fast-path guard unavailable for tier {}; falling back to PostgreSQL: {}",
                    tierId, ex.getMessage());
            return FastPathDecision.CACHE_MISS;
        }
    }

    public void syncTierState(UUID tierId, long version, int availableQuantity) {
        if (!holdProperties.redisFastPathEnabled()) {
            return;
        }
        try {
            redisTemplate.execute(
                    SYNC_TIER_STATE_SCRIPT,
                    Collections.singletonList(tierStateKey(tierId)),
                    String.valueOf(version),
                    String.valueOf(availableQuantity),
                    String.valueOf(holdProperties.redisInventoryCacheTtlSeconds())
            );
        } catch (Exception ex) {
            LOGGER.warn("Failed to sync Redis tier state for tier {}: {}", tierId, ex.getMessage());
        }
    }

    public void invalidateTierState(UUID tierId) {
        if (!holdProperties.redisFastPathEnabled()) {
            return;
        }
        try {
            redisTemplate.delete(tierStateKey(tierId));
        } catch (Exception ex) {
            LOGGER.warn("Failed to invalidate Redis tier state for tier {}: {}", tierId, ex.getMessage());
        }
    }

    public void cacheActiveHold(HoldResponse response) {
        if (!holdProperties.redisFastPathEnabled() || response.status() != HoldStatus.HELD) {
            return;
        }
        Duration remaining = Duration.between(clock.instant(), response.holdExpiresAt());
        if (remaining.isZero() || remaining.isNegative()) {
            return;
        }
        Duration effectiveTtl = remaining.compareTo(Duration.ofSeconds(1)) < 0
                ? Duration.ofSeconds(1)
                : remaining;
        try {
            String json = objectMapper.writeValueAsString(response);
            redisTemplate.opsForValue().set(
                    holdCacheKey(response.tenantId(), response.holdToken()),
                    json,
                    effectiveTtl
            );
            if (response.seats() != null) {
                for (SeatSummary seat : response.seats()) {
                    redisTemplate.opsForValue().set(
                            seatHoldKey(seat.seatId()),
                            response.holdToken().toString(),
                            effectiveTtl
                    );
                }
            }
        } catch (Exception ex) {
            LOGGER.warn("Failed to cache active hold {} in Redis: {}", response.holdToken(), ex.getMessage());
        }
    }

    public Optional<HoldResponse> getCachedActiveHold(UUID tenantId, UUID holdToken) {
        if (!holdProperties.redisFastPathEnabled()) {
            return Optional.empty();
        }
        try {
            String cached = redisTemplate.opsForValue().get(holdCacheKey(tenantId, holdToken));
            if (cached == null || cached.isBlank()) {
                return Optional.empty();
            }
            HoldResponse response = objectMapper.readValue(cached, HoldResponse.class);
            if (response.status() == HoldStatus.HELD
                    && response.holdExpiresAt() != null
                    && response.holdExpiresAt().isAfter(clock.instant())) {
                return Optional.of(response);
            }
            return Optional.empty();
        } catch (Exception ex) {
            LOGGER.warn("Failed to read cached hold {} from Redis: {}", holdToken, ex.getMessage());
            return Optional.empty();
        }
    }

    public void evictHoldCacheOnly(UUID tenantId, UUID holdToken) {
        if (!holdProperties.redisFastPathEnabled()) {
            return;
        }
        try {
            redisTemplate.delete(holdCacheKey(tenantId, holdToken));
        } catch (Exception ex) {
            LOGGER.warn("Failed to evict Redis hold cache for hold {}: {}", holdToken, ex.getMessage());
        }
    }

    public void evictHoldAndSeats(UUID tenantId, UUID holdToken, Collection<UUID> seatIds) {
        if (!holdProperties.redisFastPathEnabled()) {
            return;
        }
        try {
            List<String> keys = new ArrayList<>();
            keys.add(holdCacheKey(tenantId, holdToken));
            if (seatIds != null) {
                for (UUID seatId : seatIds) {
                    keys.add(seatHoldKey(seatId));
                }
            }
            redisTemplate.delete(keys);
        } catch (Exception ex) {
            LOGGER.warn("Failed to evict Redis keys for hold {}: {}", holdToken, ex.getMessage());
        }
    }

    public String tierStateKey(UUID tierId) {
        return "ticketdrop:tier:state:" + tierId;
    }

    public String holdCacheKey(UUID tenantId, UUID holdToken) {
        return "ticketdrop:hold:" + tenantId + ":" + holdToken;
    }

    public String seatHoldKey(UUID seatId) {
        return "ticketdrop:seat:hold:" + seatId;
    }
}
