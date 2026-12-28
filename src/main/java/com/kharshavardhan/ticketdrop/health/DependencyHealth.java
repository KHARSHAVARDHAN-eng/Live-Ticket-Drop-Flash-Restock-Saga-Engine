package com.kharshavardhan.ticketdrop.health;

public record DependencyHealth(
        HealthStatus status,
        long latencyMs,
        String detail
) {
    public static DependencyHealth up(long latencyMs, String detail) {
        return new DependencyHealth(HealthStatus.UP, latencyMs, detail);
    }

    public static DependencyHealth down(long latencyMs, String detail) {
        return new DependencyHealth(HealthStatus.DOWN, latencyMs, detail);
    }
}
