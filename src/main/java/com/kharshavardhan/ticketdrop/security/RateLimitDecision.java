package com.kharshavardhan.ticketdrop.security;

public record RateLimitDecision(
        boolean allowed,
        String scope,
        int limit,
        int remaining,
        long retryAfterSeconds
) {
}
