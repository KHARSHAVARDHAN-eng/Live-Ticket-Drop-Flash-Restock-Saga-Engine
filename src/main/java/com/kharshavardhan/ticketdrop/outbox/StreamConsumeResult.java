package com.kharshavardhan.ticketdrop.outbox;

public record StreamConsumeResult(
        int fetched,
        int processed,
        int deduplicated,
        int retried,
        int deadLettered
) {
}
