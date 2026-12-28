package com.kharshavardhan.ticketdrop.saga;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.header;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import com.kharshavardhan.ticketdrop.api.ApiErrorCode;
import com.kharshavardhan.ticketdrop.api.ApiException;
import com.kharshavardhan.ticketdrop.api.GlobalExceptionHandler;
import com.kharshavardhan.ticketdrop.hold.HoldStatus;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.WebMvcTest;
import org.springframework.context.annotation.Import;
import org.springframework.http.MediaType;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.MockMvc;

@WebMvcTest({CheckoutController.class, PaymentWebhookController.class, SagaController.class})
@Import(GlobalExceptionHandler.class)
class CheckoutAndWebhookControllerTest {

    private static final UUID TENANT_ID = UUID.fromString("11111111-1111-4111-8111-111111111101");
    private static final UUID SAGA_ID = UUID.fromString("77777777-7777-4777-8777-777777777701");
    private static final UUID RESERVATION_ID = UUID.fromString("55555555-5555-4555-8555-555555555501");
    private static final UUID HOLD_TOKEN = UUID.fromString("66666666-6666-4666-8666-666666666601");

    @Autowired
    private MockMvc mockMvc;

    @MockitoBean
    private CheckoutSagaService checkoutSagaService;

    @Test
    void createCheckoutReturnsCreatedAndSupportsReplayHeader() throws Exception {
        SagaResponse saga = sampleSaga(SagaStatus.IN_PROGRESS, HoldStatus.PAYMENT_PENDING);
        when(checkoutSagaService.initiateCheckout(eq(TENANT_ID), eq("chk-1"), any(CreateCheckoutRequest.class)))
                .thenReturn(new SagaOperationResult<>(201, saga, false))
                .thenReturn(new SagaOperationResult<>(201, saga, true));

        mockMvc.perform(post("/v1/checkouts")
                        .header("X-Tenant-Id", TENANT_ID.toString())
                        .header("Idempotency-Key", "chk-1")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(checkoutJson()))
                .andExpect(status().isCreated())
                .andExpect(header().doesNotExist("X-Idempotency-Replayed"))
                .andExpect(jsonPath("$.sagaId").value(SAGA_ID.toString()))
                .andExpect(jsonPath("$.status").value("IN_PROGRESS"));

        mockMvc.perform(post("/v1/checkouts")
                        .header("X-Tenant-Id", TENANT_ID.toString())
                        .header("Idempotency-Key", "chk-1")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(checkoutJson()))
                .andExpect(status().isCreated())
                .andExpect(header().string("X-Idempotency-Replayed", "true"));
    }

    @Test
    void createCheckoutRejectsMissingIdempotencyKeyAndConflictMismatch() throws Exception {
        mockMvc.perform(post("/v1/checkouts")
                        .header("X-Tenant-Id", TENANT_ID.toString())
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(checkoutJson()))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.code").value("MISSING_HEADER"));

        when(checkoutSagaService.initiateCheckout(eq(TENANT_ID), eq("chk-conflict"), any()))
                .thenThrow(ApiException.conflict(ApiErrorCode.IDEMPOTENCY_KEY_CONFLICT, "Payload mismatch"));

        mockMvc.perform(post("/v1/checkouts")
                        .header("X-Tenant-Id", TENANT_ID.toString())
                        .header("Idempotency-Key", "chk-conflict")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(checkoutJson()))
                .andExpect(status().isConflict())
                .andExpect(jsonPath("$.code").value("IDEMPOTENCY_KEY_CONFLICT"));
    }

    @Test
    void webhookEndpointReturnsOkAndHandlesReplayAndMismatch() throws Exception {
        SagaResponse completed = sampleSaga(SagaStatus.COMPLETED, HoldStatus.CONFIRMED);
        PaymentWebhookResponse webhookResp = new PaymentWebhookResponse(
                "evt-1",
                PaymentWebhookEventType.PAYMENT_SUCCEEDED,
                WebhookProcessingOutcome.CONFIRMED,
                "Settled",
                completed
        );
        when(checkoutSagaService.handlePaymentWebhook(eq(TENANT_ID), eq("wh-1"), any(PaymentWebhookRequest.class)))
                .thenReturn(new SagaOperationResult<>(200, webhookResp, false))
                .thenReturn(new SagaOperationResult<>(200, webhookResp, true));

        mockMvc.perform(post("/v1/webhooks/payments")
                        .header("X-Tenant-Id", TENANT_ID.toString())
                        .header("Idempotency-Key", "wh-1")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(webhookJson()))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.outcome").value("CONFIRMED"))
                .andExpect(jsonPath("$.saga.status").value("COMPLETED"));

        mockMvc.perform(post("/v1/webhooks/payments")
                        .header("X-Tenant-Id", TENANT_ID.toString())
                        .header("Idempotency-Key", "wh-1")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(webhookJson()))
                .andExpect(status().isOk())
                .andExpect(header().string("X-Idempotency-Replayed", "true"));
    }

    @Test
    void getSagaReturnsOkAndNotFound() throws Exception {
        when(checkoutSagaService.getSaga(TENANT_ID, SAGA_ID))
                .thenReturn(sampleSaga(SagaStatus.COMPLETED, HoldStatus.CONFIRMED));

        mockMvc.perform(get("/v1/sagas/" + SAGA_ID)
                        .header("X-Tenant-Id", TENANT_ID.toString()))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.sagaId").value(SAGA_ID.toString()));

        UUID missing = UUID.randomUUID();
        when(checkoutSagaService.getSaga(TENANT_ID, missing))
                .thenThrow(ApiException.notFound(ApiErrorCode.SAGA_NOT_FOUND, "Not found"));

        mockMvc.perform(get("/v1/sagas/" + missing)
                        .header("X-Tenant-Id", TENANT_ID.toString()))
                .andExpect(status().isNotFound())
                .andExpect(jsonPath("$.code").value("SAGA_NOT_FOUND"));
    }

    private String checkoutJson() {
        return """
                {
                  "holdToken": "66666666-6666-4666-8666-666666666601",
                  "paymentMethodToken": "pm_card_visa_4242",
                  "paymentTimeoutSeconds": 120
                }
                """;
    }

    private String webhookJson() {
        return """
                {
                  "eventId": "evt-1",
                  "paymentIntentId": "pi_7777",
                  "eventType": "PAYMENT_SUCCEEDED",
                  "providerReference": "ch_123"
                }
                """;
    }

    private SagaResponse sampleSaga(SagaStatus status, HoldStatus reservationStatus) {
        Instant now = Instant.parse("2026-12-28T07:30:00Z");
        return new SagaResponse(
                SAGA_ID,
                TENANT_ID,
                SagaRepository.SAGA_TYPE_TICKET_RESERVATION,
                RESERVATION_ID.toString(),
                "pi_7777",
                RESERVATION_ID,
                HOLD_TOKEN,
                status,
                SagaRepository.STEP_CONFIRM_INVENTORY,
                reservationStatus,
                2,
                50000L,
                "USD",
                now.plusSeconds(120),
                null,
                0,
                List.of(),
                List.of(),
                now,
                status == SagaStatus.COMPLETED ? now.plusSeconds(5) : null,
                now
        );
    }
}
