package com.kharshavardhan.ticketdrop.config;

import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.validation.annotation.Validated;

@Validated
@ConfigurationProperties(prefix = "ticketdrop.saga")
public record SagaProperties(
        @Min(1) @Max(3600) int defaultPaymentTimeoutSeconds,
        boolean recoveryEnabled,
        @Min(100) @Max(60000) long recoveryFixedDelayMs,
        @Min(1) @Max(500) int recoveryBatchSize,
        @Min(1000) @Max(120000) long recoveryLeaseTtlMs,
        @NotBlank String recoveryLeaseKey
) {
    public SagaProperties {
        if (defaultPaymentTimeoutSeconds <= 0) {
            defaultPaymentTimeoutSeconds = 120;
        }
        if (recoveryFixedDelayMs <= 0) {
            recoveryFixedDelayMs = 2000L;
        }
        if (recoveryBatchSize <= 0) {
            recoveryBatchSize = 50;
        }
        if (recoveryLeaseTtlMs <= 0) {
            recoveryLeaseTtlMs = 10000L;
        }
        if (recoveryLeaseKey == null || recoveryLeaseKey.isBlank()) {
            recoveryLeaseKey = "ticketdrop:saga-recovery:lease";
        }
    }
}
