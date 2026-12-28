package com.kharshavardhan.ticketdrop.restock;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.header;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import com.kharshavardhan.ticketdrop.api.ApiErrorCode;
import com.kharshavardhan.ticketdrop.api.ApiException;
import com.kharshavardhan.ticketdrop.api.GlobalExceptionHandler;
import com.kharshavardhan.ticketdrop.hold.SeatSummary;
import com.kharshavardhan.ticketdrop.saga.SagaOperationResult;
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

@WebMvcTest(FlashRestockController.class)
@Import(GlobalExceptionHandler.class)
class FlashRestockControllerTest {

    private static final UUID TENANT_ID = UUID.fromString("11111111-1111-4111-8111-111111111101");
    private static final UUID DROP_ID = UUID.fromString("33333333-3333-4333-8333-333333333301");
    private static final UUID TIER_ID = UUID.fromString("44444444-4444-4444-8444-444444444401");
    private static final UUID RESTOCK_SAGA_ID = UUID.fromString("88888888-8888-4888-8888-888888888801");

    @Autowired
    private MockMvc mockMvc;

    @MockitoBean
    private FlashRestockService flashRestockService;

    @Test
    void ingestRestockReturnsCreatedAndReplayHeader() throws Exception {
        FlashRestockResponse resp = new FlashRestockResponse(
                RESTOCK_SAGA_ID,
                TENANT_ID,
                DROP_ID,
                TIER_ID,
                "LIVE",
                1,
                11,
                11,
                0,
                0,
                2L,
                "WAVE_2",
                List.of(new SeatSummary(UUID.randomUUID(), "VIP", "B", "01")),
                Instant.parse("2026-12-28T08:00:00Z")
        );
        when(flashRestockService.ingestFlashRestock(eq(TENANT_ID), eq(DROP_ID), eq("rs-1"), any()))
                .thenReturn(new SagaOperationResult<>(201, resp, false))
                .thenReturn(new SagaOperationResult<>(201, resp, true));

        mockMvc.perform(post("/v1/drops/" + DROP_ID + "/restocks")
                        .header("X-Tenant-Id", TENANT_ID.toString())
                        .header("Idempotency-Key", "rs-1")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(restockJson()))
                .andExpect(status().isCreated())
                .andExpect(header().doesNotExist("X-Idempotency-Replayed"))
                .andExpect(jsonPath("$.restockSagaId").value(RESTOCK_SAGA_ID.toString()))
                .andExpect(jsonPath("$.totalCapacity").value(11));

        mockMvc.perform(post("/v1/drops/" + DROP_ID + "/restocks")
                        .header("X-Tenant-Id", TENANT_ID.toString())
                        .header("Idempotency-Key", "rs-1")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(restockJson()))
                .andExpect(status().isCreated())
                .andExpect(header().string("X-Idempotency-Replayed", "true"));
    }

    @Test
    void rejectsMissingIdempotencyKeyAndMismatchConflict() throws Exception {
        mockMvc.perform(post("/v1/drops/" + DROP_ID + "/restocks")
                        .header("X-Tenant-Id", TENANT_ID.toString())
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(restockJson()))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.code").value("MISSING_HEADER"));

        when(flashRestockService.ingestFlashRestock(eq(TENANT_ID), eq(DROP_ID), eq("rs-conflict"), any()))
                .thenThrow(ApiException.conflict(ApiErrorCode.IDEMPOTENCY_KEY_CONFLICT, "Payload mismatch"));

        mockMvc.perform(post("/v1/drops/" + DROP_ID + "/restocks")
                        .header("X-Tenant-Id", TENANT_ID.toString())
                        .header("Idempotency-Key", "rs-conflict")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(restockJson()))
                .andExpect(status().isConflict())
                .andExpect(jsonPath("$.code").value("IDEMPOTENCY_KEY_CONFLICT"));
    }

    private String restockJson() {
        return """
                {
                  "tierId": "44444444-4444-4444-8444-444444444401",
                  "quantity": 1,
                  "seats": [
                    {"section": "VIP", "rowLabel": "B", "seatNumber": "01"}
                  ],
                  "reason": "WAVE_2"
                }
                """;
    }
}
