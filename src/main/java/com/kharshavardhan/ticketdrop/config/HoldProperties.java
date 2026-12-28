package com.kharshavardhan.ticketdrop.config;

import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.validation.annotation.Validated;

@Validated
@ConfigurationProperties(prefix = "ticketdrop.hold")
public record HoldProperties(
        @Min(1) @Max(168) int idempotencyTtlHours,
        @Min(1) @Max(300) int redisInventoryCacheTtlSeconds,
        boolean redisFastPathEnabled
) {
    public HoldProperties {
        if (idempotencyTtlHours <= 0) {
            idempotencyTtlHours = 24;
        }
        if (redisInventoryCacheTtlSeconds <= 0) {
            redisInventoryCacheTtlSeconds = 5;
        }
    }
}
