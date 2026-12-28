package com.kharshavardhan.ticketdrop.saga;

import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Size;
import java.util.UUID;

public record CreateCheckoutRequest(
        @NotNull UUID holdToken,
        @NotBlank @Size(max = 128) String paymentMethodToken,
        @Min(1) @Max(3600) Integer paymentTimeoutSeconds
) {
}
