package com.kharshavardhan.ticketdrop.hold;

import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Size;
import java.util.List;
import java.util.UUID;

public record CreateHoldRequest(
        @NotNull UUID dropId,
        @NotNull UUID tierId,
        @NotBlank @Size(max = 128) String customerId,
        @Min(1) @Max(20) int quantity,
        List<@NotNull UUID> seatIds,
        @Min(1) @Max(3600) Integer holdTtlSeconds
) {
}
