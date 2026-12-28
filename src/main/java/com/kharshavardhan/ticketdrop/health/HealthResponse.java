package com.kharshavardhan.ticketdrop.health;

import java.time.Instant;
import java.util.Map;

public record HealthResponse(
        HealthStatus status,
        String service,
        Instant timestamp,
        Map<String, DependencyHealth> checks
) {
}
