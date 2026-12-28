package com.kharshavardhan.ticketdrop.hold;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.kharshavardhan.ticketdrop.config.HoldProperties;
import com.kharshavardhan.ticketdrop.hold.HoldRedisGuard.FastPathDecision;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentMatchers;
import org.springframework.data.redis.RedisConnectionFailureException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.ValueOperations;
import org.springframework.data.redis.core.script.RedisScript;

class HoldRedisGuardTest {

    private static final Instant FIXED_NOW = Instant.parse("2026-12-28T07:00:00Z");

    private StringRedisTemplate redisTemplate;
    private ValueOperations<String, String> valueOps;
    private ObjectMapper objectMapper;
    private HoldRedisGuard guard;

    @SuppressWarnings("unchecked")
    @BeforeEach
    void setUp() {
        redisTemplate = mock(StringRedisTemplate.class);
        valueOps = mock(ValueOperations.class);
        when(redisTemplate.opsForValue()).thenReturn(valueOps);
        objectMapper = new ObjectMapper().registerModule(new JavaTimeModule());
        guard = new HoldRedisGuard(
                redisTemplate,
                objectMapper,
                new HoldProperties(24, 5, true),
                Clock.fixed(FIXED_NOW, ZoneOffset.UTC)
        );
    }

    @Test
    void returnsSoldOutWhenLuaReportsZero() {
        UUID tierId = UUID.randomUUID();
        when(redisTemplate.execute(ArgumentMatchers.<RedisScript<Long>>any(), anyList(), any())).thenReturn(0L);

        assertThat(guard.tryFastPathGuard(tierId, 2, List.of())).isEqualTo(FastPathDecision.SOLD_OUT);
    }

    @Test
    void returnsSeatHeldWhenRequestedSeatKeyPresent() {
        UUID tierId = UUID.randomUUID();
        UUID seatId = UUID.randomUUID();
        when(valueOps.multiGet(anyList())).thenReturn(List.of("some-hold-token"));

        assertThat(guard.tryFastPathGuard(tierId, 1, List.of(seatId))).isEqualTo(FastPathDecision.SEAT_HELD);
    }

    @Test
    void failsOpenToCacheMissWhenRedisUnavailable() {
        UUID tierId = UUID.randomUUID();
        when(redisTemplate.execute(ArgumentMatchers.<RedisScript<Long>>any(), anyList(), any()))
                .thenThrow(new RedisConnectionFailureException("Redis down"));

        assertThat(guard.tryFastPathGuard(tierId, 1, List.of())).isEqualTo(FastPathDecision.CACHE_MISS);
    }

    @Test
    void ignoresCachedHoldPastExpirationTimestamp() throws Exception {
        UUID tenantId = UUID.randomUUID();
        UUID holdToken = UUID.randomUUID();
        HoldResponse expiredHold = new HoldResponse(
                UUID.randomUUID(),
                holdToken,
                tenantId,
                UUID.randomUUID(),
                UUID.randomUUID(),
                "cust-1",
                1,
                1000L,
                1000L,
                "USD",
                HoldStatus.HELD,
                FIXED_NOW.minusSeconds(1),
                null,
                null,
                List.of(),
                FIXED_NOW.minusSeconds(60),
                FIXED_NOW.minusSeconds(60)
        );
        when(valueOps.get(guard.holdCacheKey(tenantId, holdToken)))
                .thenReturn(objectMapper.writeValueAsString(expiredHold));

        assertThat(guard.getCachedActiveHold(tenantId, holdToken)).isEmpty();
    }
}
