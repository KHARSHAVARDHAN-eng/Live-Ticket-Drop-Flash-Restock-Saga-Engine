package com.kharshavardhan.ticketdrop.saga;

import com.kharshavardhan.ticketdrop.hold.HoldController;
import jakarta.validation.Valid;
import java.util.UUID;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping(path = "/v1/webhooks/payments", produces = MediaType.APPLICATION_JSON_VALUE)
public class PaymentWebhookController {

    private final CheckoutSagaService checkoutSagaService;

    public PaymentWebhookController(CheckoutSagaService checkoutSagaService) {
        this.checkoutSagaService = checkoutSagaService;
    }

    @PostMapping(consumes = MediaType.APPLICATION_JSON_VALUE)
    public ResponseEntity<PaymentWebhookResponse> receivePaymentWebhook(
            @RequestHeader(HoldController.HEADER_TENANT_ID) UUID tenantId,
            @RequestHeader(HoldController.HEADER_IDEMPOTENCY_KEY) String idempotencyKey,
            @Valid @RequestBody PaymentWebhookRequest request
    ) {
        SagaOperationResult<PaymentWebhookResponse> result = checkoutSagaService.handlePaymentWebhook(
                tenantId,
                idempotencyKey,
                request
        );
        ResponseEntity.BodyBuilder builder = ResponseEntity.status(result.httpStatus());
        if (result.replayed()) {
            builder.header(HoldController.HEADER_IDEMPOTENCY_REPLAYED, "true");
        }
        return builder.body(result.body());
    }
}
