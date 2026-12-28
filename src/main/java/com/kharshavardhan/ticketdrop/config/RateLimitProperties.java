package com.kharshavardhan.ticketdrop.config;

import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.validation.annotation.Validated;

@Validated
@ConfigurationProperties(prefix = "ticketdrop.rate-limit")
public record RateLimitProperties(
        boolean enabled,
        @Min(1) @Max(3600) int windowSeconds,
        @Min(1) @Max(1000000) int maxRequestsPerIp,
        @Min(1) @Max(1000000) int maxRequestsPerKey
) {
    public RateLimitProperties {
        if (windowSeconds <= 0) {
            windowSeconds = 60;
        }
        if (maxRequestsPerIp <= 0) {
            maxRequestsPerIp = 1000;
        }
        if (maxRequestsPerKey <= 0) {
            maxRequestsPerKey = 2000;
        }
    }
}
