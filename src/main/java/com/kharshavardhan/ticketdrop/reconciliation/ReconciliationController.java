package com.kharshavardhan.ticketdrop.reconciliation;

import com.kharshavardhan.ticketdrop.hold.HoldController;
import java.util.List;
import java.util.UUID;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping(produces = MediaType.APPLICATION_JSON_VALUE)
public class ReconciliationController {

    private final ReconciliationService reconciliationService;

    public ReconciliationController(ReconciliationService reconciliationService) {
        this.reconciliationService = reconciliationService;
    }

    @GetMapping("/v1/reconciliation/report")
    public ResponseEntity<ReconciliationReport> getReconciliationReport(
            @RequestHeader(HoldController.HEADER_TENANT_ID) UUID tenantId
    ) {
        return ResponseEntity.ok(reconciliationService.generateReport(tenantId));
    }

    @GetMapping("/v1/audit/outbox")
    public ResponseEntity<OutboxAuditSummary> auditOutbox(
            @RequestHeader(HoldController.HEADER_TENANT_ID) UUID tenantId,
            @RequestParam(name = "status", required = false) String status,
            @RequestParam(name = "limit", defaultValue = "50") int limit
    ) {
        return ResponseEntity.ok(reconciliationService.auditOutbox(tenantId, status, limit));
    }

    @GetMapping("/v1/audit/sagas/stuck")
    public ResponseEntity<List<StuckSagaAnomaly>> listStuckSagas(
            @RequestHeader(HoldController.HEADER_TENANT_ID) UUID tenantId
    ) {
        return ResponseEntity.ok(reconciliationService.findStuckSagas(tenantId));
    }
}
