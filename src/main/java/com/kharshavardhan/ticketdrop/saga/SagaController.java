package com.kharshavardhan.ticketdrop.saga;

import com.kharshavardhan.ticketdrop.hold.HoldController;
import java.util.UUID;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping(path = "/v1/sagas", produces = MediaType.APPLICATION_JSON_VALUE)
public class SagaController {

    private final CheckoutSagaService checkoutSagaService;

    public SagaController(CheckoutSagaService checkoutSagaService) {
        this.checkoutSagaService = checkoutSagaService;
    }

    @GetMapping("/{saga_id}")
    public ResponseEntity<SagaResponse> getSaga(
            @RequestHeader(HoldController.HEADER_TENANT_ID) UUID tenantId,
            @PathVariable("saga_id") UUID sagaId
    ) {
        return ResponseEntity.ok(checkoutSagaService.getSaga(tenantId, sagaId));
    }
}
