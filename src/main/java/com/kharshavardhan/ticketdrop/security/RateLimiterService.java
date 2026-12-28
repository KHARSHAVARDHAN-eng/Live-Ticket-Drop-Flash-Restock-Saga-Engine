package com.kharshavardhan.ticketdrop.security;

import com.kharshavardhan.ticketdrop.config.RateLimitProperties;
import java.time.Clock;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Service;

@Service
public class RateLimiterService {

    private static final Logger LOGGER = LoggerFactory.getLogger(RateLimiterService.class);

    @SuppressWarnings("rawtypes")
    private static final DefaultRedisScript<List> FIXED_WINDOW_SCRIPT = new DefaultRedisScript<>(
            "local current = redis.call('INCR', KEYS[1]) "
                    + "if current == 1 then "
                    + "redis.call('EXPIRE', KEYS[1], tonumber(ARGV[1])) "
                    + "end "
                    + "local ttl = redis.call('TTL', KEYS[1]) "
                    + "if ttl < 0 then "
                    + "ttl = tonumber(ARGV[1]) "
                    + "redis.call('EXPIRE', KEYS[1], ttl) "
                    + "end "
                    + "return {current, ttl}",
            List.class
    );

    private final StringRedisTemplate redisTemplate;
    private final RateLimitProperties properties;
    private final Clock clock;
    private final ConcurrentHashMap<String, LocalWindow> localFallback = new ConcurrentHashMap<>();

    public RateLimiterService(
            StringRedisTemplate redisTemplate,
            RateLimitProperties properties,
            Clock clock
    ) {
        this.redisTemplate = redisTemplate;
        this.properties = properties;
        this.clock = clock;
    }

    public RateLimitDecision checkIp(String clientIp) {
        return evaluate(
                "ip",
                "ticketdrop:rl:ip:" + clientIp,
                properties.maxRequestsPerIp(),
                properties.windowSeconds()
        );
    }

    public RateLimitDecision checkApiKey(String keyFingerprint) {
        return evaluate(
                "api_key",
                "ticketdrop:rl:key:" + keyFingerprint,
                properties.maxRequestsPerKey(),
                properties.windowSeconds()
        );
    }

    public RateLimitDecision evaluate(String scope, String key, int limit, int windowSeconds) {
        try {
            List<?> result = redisTemplate.execute(
                    FIXED_WINDOW_SCRIPT,
                    Collections.singletonList(key),
                    String.valueOf(windowSeconds)
            );
            if (result != null && result.size() >= 2) {
                long count = ((Number) result.get(0)).longValue();
                long ttl = Math.max(1L, ((Number) result.get(1)).longValue());
                boolean allowed = count <= limit;
                int remaining = (int) Math.max(0L, limit - count);
                return new RateLimitDecision(allowed, scope, limit, remaining, ttl);
            }
        } catch (Exception ex) {
            LOGGER.warn("Redis rate limiter unavailable for scope {}; using local fallback: {}",
                    scope, ex.getMessage());
        }
        return evaluateLocalFallback(scope, key, limit, windowSeconds);
    }

    private RateLimitDecision evaluateLocalFallback(String scope, String key, int limit, int windowSeconds) {
        long nowEpochSec = clock.instant().getEpochSecond();
        LocalWindow window = localFallback.compute(key, (k, existing) -> {
            if (existing == null || nowEpochSec >= existing.expiresAtEpochSec()) {
                return new LocalWindow(nowEpochSec + windowSeconds, new AtomicInteger(1));
            }
            existing.counter().incrementAndGet();
            return existing;
        });
        int count = window.counter().get();
        long retryAfter = Math.max(1L, window.expiresAtEpochSec() - nowEpochSec);
        boolean allowed = count <= limit;
        int remaining = Math.max(0, limit - count);
        return new RateLimitDecision(allowed, scope, limit, remaining, retryAfter);
    }

    private record LocalWindow(long expiresAtEpochSec, AtomicInteger counter) {
    }
}
