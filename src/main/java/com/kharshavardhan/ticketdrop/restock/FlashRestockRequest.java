package com.kharshavardhan.ticketdrop.restock;

import jakarta.validation.Valid;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Size;
import java.util.List;
import java.util.UUID;

public record FlashRestockRequest(
        @NotNull UUID tierId,
        @Min(1) @Max(10000) int quantity,
        List<@Valid @NotNull RestockSeatSpec> seats,
        @Size(max = 128) String reason,
        Boolean activateDropIfScheduled
) {
    public String normalizedReason() {
        if (reason == null || reason.isBlank()) {
            return "FLASH_RESTOCK";
        }
        return reason.trim();
    }

    public boolean shouldActivateDropIfScheduled() {
        return Boolean.TRUE.equals(activateDropIfScheduled);
    }
}
