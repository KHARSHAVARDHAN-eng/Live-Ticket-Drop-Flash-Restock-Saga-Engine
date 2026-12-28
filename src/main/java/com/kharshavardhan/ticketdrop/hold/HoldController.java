package com.kharshavardhan.ticketdrop.hold;

import jakarta.validation.Valid;
import java.util.UUID;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping(path = "/v1/holds", produces = MediaType.APPLICATION_JSON_VALUE)
public class HoldController {

    public static final String HEADER_TENANT_ID = "X-Tenant-Id";
    public static final String HEADER_IDEMPOTENCY_KEY = "Idempotency-Key";
    public static final String HEADER_IDEMPOTENCY_REPLAYED = "X-Idempotency-Replayed";

    private final HoldService holdService;

    public HoldController(HoldService holdService) {
        this.holdService = holdService;
    }

    @PostMapping(consumes = MediaType.APPLICATION_JSON_VALUE)
    public ResponseEntity<HoldResponse> createHold(
            @RequestHeader(HEADER_TENANT_ID) UUID tenantId,
            @RequestHeader(HEADER_IDEMPOTENCY_KEY) String idempotencyKey,
            @Valid @RequestBody CreateHoldRequest request
    ) {
        HoldOperationResult result = holdService.acquireHold(tenantId, idempotencyKey, request);
        ResponseEntity.BodyBuilder builder = ResponseEntity.status(result.httpStatus());
        if (result.replayed()) {
            builder.header(HEADER_IDEMPOTENCY_REPLAYED, "true");
        }
        return builder.body(result.body());
    }

    @GetMapping("/{hold_token}")
    public ResponseEntity<HoldResponse> getHold(
            @RequestHeader(HEADER_TENANT_ID) UUID tenantId,
            @PathVariable("hold_token") UUID holdToken
    ) {
        return ResponseEntity.ok(holdService.getHold(tenantId, holdToken));
    }

    @PostMapping("/{hold_token}/release")
    public ResponseEntity<HoldResponse> releaseHold(
            @RequestHeader(HEADER_TENANT_ID) UUID tenantId,
            @PathVariable("hold_token") UUID holdToken,
            @RequestHeader(value = HEADER_IDEMPOTENCY_KEY, required = false) String idempotencyKey,
            @Valid @RequestBody(required = false) ReleaseHoldRequest request
    ) {
        HoldOperationResult result = holdService.releaseHold(tenantId, holdToken, idempotencyKey, request);
        ResponseEntity.BodyBuilder builder = ResponseEntity.status(result.httpStatus());
        if (result.replayed()) {
            builder.header(HEADER_IDEMPOTENCY_REPLAYED, "true");
        }
        return builder.body(result.body());
    }
}
