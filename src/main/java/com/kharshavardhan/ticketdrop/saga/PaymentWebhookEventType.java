package com.kharshavardhan.ticketdrop.saga;

public enum PaymentWebhookEventType {
    PAYMENT_AUTHORIZED,
    PAYMENT_SUCCEEDED,
    PAYMENT_FAILED,
    PAYMENT_TIMED_OUT
}
