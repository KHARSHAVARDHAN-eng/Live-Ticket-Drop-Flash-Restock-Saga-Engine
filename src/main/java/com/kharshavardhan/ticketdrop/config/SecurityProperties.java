package com.kharshavardhan.ticketdrop.config;

import java.util.Arrays;
import java.util.List;
import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties(prefix = "ticketdrop.security")
public record SecurityProperties(
        String apiKeys,
        String apiKeyHeader
) {
    public SecurityProperties {
        if (apiKeyHeader == null || apiKeyHeader.isBlank()) {
            apiKeyHeader = "X-API-Key";
        }
    }

    public List<String> parsedApiKeys() {
        if (apiKeys == null || apiKeys.isBlank()) {
            return List.of();
        }
        return Arrays.stream(apiKeys.split(","))
                .map(String::trim)
                .filter(s -> !s.isEmpty())
                .toList();
    }

    public boolean isAuthEnabled() {
        return !parsedApiKeys().isEmpty();
    }
}
