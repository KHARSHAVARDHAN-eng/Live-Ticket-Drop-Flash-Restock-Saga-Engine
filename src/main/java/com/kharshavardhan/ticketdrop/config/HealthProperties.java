package com.kharshavardhan.ticketdrop.config;

import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.validation.annotation.Validated;

@Validated
@ConfigurationProperties(prefix = "ticketdrop.health")
public record HealthProperties(
        @Min(1) @Max(30) int dbTimeoutSeconds
) {
    public HealthProperties {
        if (dbTimeoutSeconds <= 0) {
            dbTimeoutSeconds = 2;
        }
    }
}
