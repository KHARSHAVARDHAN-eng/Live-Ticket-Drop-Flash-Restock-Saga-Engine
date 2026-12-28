package com.kharshavardhan.ticketdrop.restock;

import com.kharshavardhan.ticketdrop.hold.HoldController;
import com.kharshavardhan.ticketdrop.saga.SagaOperationResult;
import jakarta.validation.Valid;
import java.util.UUID;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping(path = "/v1/drops", produces = MediaType.APPLICATION_JSON_VALUE)
public class FlashRestockController {

    private final FlashRestockService flashRestockService;

    public FlashRestockController(FlashRestockService flashRestockService) {
        this.flashRestockService = flashRestockService;
    }

    @PostMapping(path = "/{drop_id}/restocks", consumes = MediaType.APPLICATION_JSON_VALUE)
    public ResponseEntity<FlashRestockResponse> ingestRestock(
            @RequestHeader(HoldController.HEADER_TENANT_ID) UUID tenantId,
            @PathVariable("drop_id") UUID dropId,
            @RequestHeader(HoldController.HEADER_IDEMPOTENCY_KEY) String idempotencyKey,
            @Valid @RequestBody FlashRestockRequest request
    ) {
        SagaOperationResult<FlashRestockResponse> result = flashRestockService.ingestFlashRestock(
                tenantId,
                dropId,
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
