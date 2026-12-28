package com.kharshavardhan.ticketdrop.saga;

public record PaymentWebhookResponse(
        String eventId,
        PaymentWebhookEventType eventType,
        WebhookProcessingOutcome outcome,
        String detail,
        SagaResponse saga
) {
}
