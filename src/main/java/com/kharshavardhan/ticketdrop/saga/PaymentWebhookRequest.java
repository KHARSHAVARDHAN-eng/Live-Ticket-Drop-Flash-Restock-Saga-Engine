package com.kharshavardhan.ticketdrop.saga;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Size;
import java.time.Instant;
import java.util.UUID;

public record PaymentWebhookRequest(
        @NotBlank @Size(max = 128) String eventId,
        @Size(max = 128) String paymentIntentId,
        UUID sagaId,
        @NotNull PaymentWebhookEventType eventType,
        @Size(max = 128) String providerReference,
        @Size(max = 256) String failureReason,
        Instant occurredAt
) {
}
