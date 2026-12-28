package com.kharshavardhan.ticketdrop.saga;

public record SagaOperationResult<T>(
        int httpStatus,
        T body,
        boolean replayed
) {
}
