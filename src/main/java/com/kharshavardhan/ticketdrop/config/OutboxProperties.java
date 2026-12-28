package com.kharshavardhan.ticketdrop.config;

import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.validation.annotation.Validated;

@Validated
@ConfigurationProperties(prefix = "ticketdrop.outbox")
public record OutboxProperties(
        boolean dispatcherEnabled,
        @Min(100) @Max(60000) long dispatchFixedDelayMs,
        @Min(1) @Max(500) int dispatchBatchSize,
        @Min(1000) @Max(120000) long dispatchLeaseTtlMs,
        @NotBlank String dispatchLeaseKey,
        @Min(50) @Max(60000) long baseBackoffMs,
        @Min(500) @Max(3600000) long maxBackoffMs,
        @NotBlank String streamKey,
        @NotBlank String dlqStreamKey,
        @Min(100) @Max(1000000) long streamMaxLen,
        boolean consumerEnabled,
        @Min(100) @Max(60000) long consumerFixedDelayMs,
        @Min(1) @Max(500) int consumerBatchSize,
        @NotBlank String consumerGroup,
        @Min(1) @Max(20) int consumerMaxRetries
) {
    public OutboxProperties {
        if (dispatchFixedDelayMs <= 0) {
            dispatchFixedDelayMs = 500L;
        }
        if (dispatchBatchSize <= 0) {
            dispatchBatchSize = 50;
        }
        if (dispatchLeaseTtlMs <= 0) {
            dispatchLeaseTtlMs = 10000L;
        }
        if (dispatchLeaseKey == null || dispatchLeaseKey.isBlank()) {
            dispatchLeaseKey = "ticketdrop:outbox-dispatcher:lease";
        }
        if (baseBackoffMs <= 0) {
            baseBackoffMs = 500L;
        }
        if (maxBackoffMs <= 0) {
            maxBackoffMs = 60000L;
        }
        if (streamKey == null || streamKey.isBlank()) {
            streamKey = "ticketdrop:events";
        }
        if (dlqStreamKey == null || dlqStreamKey.isBlank()) {
            dlqStreamKey = "ticketdrop:events:dlq";
        }
        if (streamMaxLen <= 0) {
            streamMaxLen = 10000L;
        }
        if (consumerFixedDelayMs <= 0) {
            consumerFixedDelayMs = 500L;
        }
        if (consumerBatchSize <= 0) {
            consumerBatchSize = 50;
        }
        if (consumerGroup == null || consumerGroup.isBlank()) {
            consumerGroup = "ticketdrop-event-consumers";
        }
        if (consumerMaxRetries <= 0) {
            consumerMaxRetries = 3;
        }
    }
}
