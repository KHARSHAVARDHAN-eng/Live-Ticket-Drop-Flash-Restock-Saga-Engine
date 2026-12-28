package com.kharshavardhan.ticketdrop.saga;

public enum WebhookProcessingOutcome {
    AUTHORIZED,
    CONFIRMED,
    COMPENSATED,
    DUPLICATE_IGNORED,
    OUT_OF_ORDER_IGNORED,
    LATE_SETTLEMENT_REFUND_REQUESTED
}
