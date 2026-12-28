package com.kharshavardhan.ticketdrop.hold;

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
import com.kharshavardhan.ticketdrop.config.TimeConfig;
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

@WebMvcTest(HoldController.class)
@Import({GlobalExceptionHandler.class, TimeConfig.class})
class HoldControllerTest {

    private static final UUID TENANT_ID = UUID.fromString("11111111-1111-4111-8111-111111111101");
    private static final UUID DROP_ID = UUID.fromString("33333333-3333-4333-8333-333333333301");
    private static final UUID TIER_ID = UUID.fromString("44444444-4444-4444-8444-444444444401");
    private static final UUID RESERVATION_ID = UUID.fromString("55555555-5555-4555-8555-555555555501");
    private static final UUID HOLD_TOKEN = UUID.fromString("66666666-6666-4666-8666-666666666601");

    @Autowired
    private MockMvc mockMvc;

    @MockitoBean
    private HoldService holdService;

    @Test
    void createHoldReturnsCreatedForNewHold() throws Exception {
        HoldResponse response = sampleHold(HoldStatus.HELD);
        when(holdService.acquireHold(eq(TENANT_ID), eq("idem-1"), any(CreateHoldRequest.class)))
                .thenReturn(new HoldOperationResult(201, response, false));

        mockMvc.perform(post("/v1/holds")
                        .header("X-Tenant-Id", TENANT_ID.toString())
                        .header("Idempotency-Key", "idem-1")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(validCreateJson()))
                .andExpect(status().isCreated())
                .andExpect(header().doesNotExist("X-Idempotency-Replayed"))
                .andExpect(jsonPath("$.holdToken").value(HOLD_TOKEN.toString()))
                .andExpect(jsonPath("$.status").value("HELD"));
    }

    @Test
    void createHoldSetsReplayHeaderOnIdempotentReplay() throws Exception {
        HoldResponse response = sampleHold(HoldStatus.HELD);
        when(holdService.acquireHold(eq(TENANT_ID), eq("idem-1"), any(CreateHoldRequest.class)))
                .thenReturn(new HoldOperationResult(201, response, true));

        mockMvc.perform(post("/v1/holds")
                        .header("X-Tenant-Id", TENANT_ID.toString())
                        .header("Idempotency-Key", "idem-1")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(validCreateJson()))
                .andExpect(status().isCreated())
                .andExpect(header().string("X-Idempotency-Replayed", "true"))
                .andExpect(jsonPath("$.reservationId").value(RESERVATION_ID.toString()));
    }

    @Test
    void createHoldReturnsBadRequestWhenIdempotencyHeaderMissing() throws Exception {
        mockMvc.perform(post("/v1/holds")
                        .header("X-Tenant-Id", TENANT_ID.toString())
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(validCreateJson()))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.code").value("MISSING_HEADER"));
    }

    @Test
    void createHoldReturnsConflictOnIdempotencyMismatch() throws Exception {
        when(holdService.acquireHold(eq(TENANT_ID), eq("idem-1"), any(CreateHoldRequest.class)))
                .thenThrow(ApiException.conflict(
                        ApiErrorCode.IDEMPOTENCY_KEY_CONFLICT,
                        "Idempotency-Key was already used with a different request payload"
                ));

        mockMvc.perform(post("/v1/holds")
                        .header("X-Tenant-Id", TENANT_ID.toString())
                        .header("Idempotency-Key", "idem-1")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(validCreateJson()))
                .andExpect(status().isConflict())
                .andExpect(jsonPath("$.code").value("IDEMPOTENCY_KEY_CONFLICT"));
    }

    @Test
    void getHoldReturnsOkAndNotFound() throws Exception {
        when(holdService.getHold(TENANT_ID, HOLD_TOKEN)).thenReturn(sampleHold(HoldStatus.HELD));

        mockMvc.perform(get("/v1/holds/" + HOLD_TOKEN)
                        .header("X-Tenant-Id", TENANT_ID.toString()))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.holdToken").value(HOLD_TOKEN.toString()));

        UUID missing = UUID.randomUUID();
        when(holdService.getHold(TENANT_ID, missing))
                .thenThrow(ApiException.notFound(ApiErrorCode.HOLD_NOT_FOUND, "Hold not found"));

        mockMvc.perform(get("/v1/holds/" + missing)
                        .header("X-Tenant-Id", TENANT_ID.toString()))
                .andExpect(status().isNotFound())
                .andExpect(jsonPath("$.code").value("HOLD_NOT_FOUND"));
    }

    @Test
    void releaseHoldReturnsOk() throws Exception {
        HoldResponse released = sampleHold(HoldStatus.RELEASED);
        when(holdService.releaseHold(eq(TENANT_ID), eq(HOLD_TOKEN), eq("rel-1"), any()))
                .thenReturn(new HoldOperationResult(200, released, false));

        mockMvc.perform(post("/v1/holds/" + HOLD_TOKEN + "/release")
                        .header("X-Tenant-Id", TENANT_ID.toString())
                        .header("Idempotency-Key", "rel-1")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"reason\":\"USER_CANCELLED\"}"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("RELEASED"));
    }

    private String validCreateJson() {
        return """
                {
                  "dropId": "33333333-3333-4333-8333-333333333301",
                  "tierId": "44444444-4444-4444-8444-444444444401",
                  "customerId": "cust-101",
                  "quantity": 1
                }
                """;
    }

    private HoldResponse sampleHold(HoldStatus status) {
        Instant now = Instant.parse("2026-12-28T07:00:00Z");
        return new HoldResponse(
                RESERVATION_ID,
                HOLD_TOKEN,
                TENANT_ID,
                DROP_ID,
                TIER_ID,
                "cust-101",
                1,
                25000L,
                25000L,
                "USD",
                status,
                now.plusSeconds(300),
                status == HoldStatus.RELEASED ? now.plusSeconds(10) : null,
                status == HoldStatus.RELEASED ? "USER_CANCELLED" : null,
                List.of(),
                now,
                now
        );
    }
}
