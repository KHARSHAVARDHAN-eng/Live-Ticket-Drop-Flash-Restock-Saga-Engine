package com.kharshavardhan.ticketdrop.hold;

import jakarta.validation.constraints.Size;

public record ReleaseHoldRequest(
        @Size(max = 64) String reason
) {
    public String normalizedReason() {
        if (reason == null || reason.isBlank()) {
            return "MANUAL_RELEASE";
        }
        return reason.trim();
    }
}
