package com.kharshavardhan.ticketdrop.restock;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Size;

public record RestockSeatSpec(
        @NotBlank @Size(max = 32) String section,
        @NotBlank @Size(max = 16) String rowLabel,
        @NotBlank @Size(max = 16) String seatNumber
) {
    public RestockSeatSpec normalized() {
        return new RestockSeatSpec(section.trim(), rowLabel.trim(), seatNumber.trim());
    }
}
