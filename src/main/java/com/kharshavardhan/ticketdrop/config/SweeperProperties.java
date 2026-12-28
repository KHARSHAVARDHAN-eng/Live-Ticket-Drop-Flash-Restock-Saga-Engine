package com.kharshavardhan.ticketdrop.config;

import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.validation.annotation.Validated;

@Validated
@ConfigurationProperties(prefix = "ticketdrop.sweeper")
public record SweeperProperties(
        boolean enabled,
        @Min(100) @Max(60000) long fixedDelayMs,
        @Min(1) @Max(500) int batchSize,
        @Min(1000) @Max(120000) long leaseTtlMs,
        @NotBlank String leaseKey
) {
    public SweeperProperties {
        if (fixedDelayMs <= 0) {
            fixedDelayMs = 1000L;
        }
        if (batchSize <= 0) {
            batchSize = 50;
        }
        if (leaseTtlMs <= 0) {
            leaseTtlMs = 10000L;
        }
        if (leaseKey == null || leaseKey.isBlank()) {
            leaseKey = "ticketdrop:sweeper:lease";
        }
    }
}
