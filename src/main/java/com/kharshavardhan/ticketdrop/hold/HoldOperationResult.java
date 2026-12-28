package com.kharshavardhan.ticketdrop.hold;

public record HoldOperationResult(
        int httpStatus,
        HoldResponse body,
        boolean replayed
) {
}
