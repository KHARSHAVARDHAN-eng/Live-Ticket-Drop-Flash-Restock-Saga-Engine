package com.kharshavardhan.ticketdrop.saga;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;

@Repository
public class SagaRepository {

    public static final String SAGA_TYPE_TICKET_RESERVATION = "TICKET_RESERVATION";
    public static final String STEP_LOCK_HOLD = "LOCK_HOLD";
    public static final String STEP_CREATE_PAYMENT_INTENT = "CREATE_PAYMENT_INTENT";
    public static final String STEP_AWAIT_PAYMENT_WEBHOOK = "AWAIT_PAYMENT_WEBHOOK";
    public static final String STEP_CONFIRM_INVENTORY = "CONFIRM_INVENTORY";

    public record SagaInstanceRow(
            UUID id,
            UUID tenantId,
            String sagaType,
            String correlationId,
            UUID reservationId,
            SagaStatus status,
            String currentStep,
            String payloadJson,
            String lastError,
            int retryCount,
            int maxRetries,
            String paymentIntentId,
            Instant paymentDeadlineAt,
            Instant startedAt,
            Instant completedAt,
            Instant updatedAt
    ) {
    }

    public record SagaStepRow(
            UUID id,
            int stepOrder,
            String stepName,
            SagaStepStatus status,
            int attemptCount,
            String errorMessage,
            Instant startedAt,
            Instant finishedAt,
            Instant compensatedAt
    ) {
        public SagaStepResponse toResponse() {
            return new SagaStepResponse(
                    stepOrder,
                    stepName,
                    status,
                    attemptCount,
                    errorMessage,
                    startedAt,
                    finishedAt,
                    compensatedAt
            );
        }
    }

    private final JdbcTemplate jdbcTemplate;
    private final ObjectMapper objectMapper;

    public SagaRepository(JdbcTemplate jdbcTemplate, ObjectMapper objectMapper) {
        this.jdbcTemplate = jdbcTemplate;
        this.objectMapper = objectMapper;
    }

    public SagaInstanceRow insertSagaInstance(
            UUID sagaId,
            UUID tenantId,
            UUID reservationId,
            String paymentIntentId,
            int paymentTimeoutSeconds,
            Map<String, Object> payload
    ) {
        return jdbcTemplate.queryForObject(
                "INSERT INTO saga_instances ("
                        + "id, tenant_id, saga_type, correlation_id, reservation_id, status, "
                        + "current_step, payload, payment_intent_id, payment_deadline_at"
                        + ") VALUES ("
                        + "?, ?, ?, ?, ?, 'IN_PROGRESS', ?, ?::jsonb, ?, NOW() + make_interval(secs => ?)"
                        + ") RETURNING id, tenant_id, saga_type, correlation_id, reservation_id, status, "
                        + "current_step, payload::text AS payload, last_error, retry_count, max_retries, "
                        + "payment_intent_id, payment_deadline_at, started_at, completed_at, updated_at",
                (rs, rowNum) -> mapSaga(rs),
                sagaId,
                tenantId,
                SAGA_TYPE_TICKET_RESERVATION,
                reservationId.toString(),
                reservationId,
                STEP_AWAIT_PAYMENT_WEBHOOK,
                toJson(payload),
                paymentIntentId,
                paymentTimeoutSeconds
        );
    }

    public void insertInitialSteps(
            UUID tenantId,
            UUID sagaId,
            Map<String, Object> lockHoldPayload,
            Map<String, Object> paymentIntentPayload,
            Map<String, Object> awaitWebhookPayload
    ) {
        jdbcTemplate.update(
                "INSERT INTO saga_steps ("
                        + "tenant_id, saga_instance_id, step_order, step_name, status, attempt_count, "
                        + "request_payload, response_payload, started_at, finished_at"
                        + ") VALUES (?, ?, 1, ?, 'SUCCEEDED', 1, ?::jsonb, ?::jsonb, NOW(), NOW())",
                tenantId,
                sagaId,
                STEP_LOCK_HOLD,
                toJson(lockHoldPayload),
                toJson(lockHoldPayload)
        );
        jdbcTemplate.update(
                "INSERT INTO saga_steps ("
                        + "tenant_id, saga_instance_id, step_order, step_name, status, attempt_count, "
                        + "request_payload, response_payload, started_at, finished_at"
                        + ") VALUES (?, ?, 2, ?, 'SUCCEEDED', 1, ?::jsonb, ?::jsonb, NOW(), NOW())",
                tenantId,
                sagaId,
                STEP_CREATE_PAYMENT_INTENT,
                toJson(paymentIntentPayload),
                toJson(paymentIntentPayload)
        );
        jdbcTemplate.update(
                "INSERT INTO saga_steps ("
                        + "tenant_id, saga_instance_id, step_order, step_name, status, attempt_count, "
                        + "request_payload, started_at"
                        + ") VALUES (?, ?, 3, ?, 'RUNNING', 1, ?::jsonb, NOW())",
                tenantId,
                sagaId,
                STEP_AWAIT_PAYMENT_WEBHOOK,
                toJson(awaitWebhookPayload)
        );
        jdbcTemplate.update(
                "INSERT INTO saga_steps ("
                        + "tenant_id, saga_instance_id, step_order, step_name, status, attempt_count, request_payload"
                        + ") VALUES (?, ?, 4, ?, 'PENDING', 0, '{}'::jsonb)",
                tenantId,
                sagaId,
                STEP_CONFIRM_INVENTORY
        );
    }

    public Optional<SagaInstanceRow> findById(UUID tenantId, UUID sagaId) {
        List<SagaInstanceRow> rows = jdbcTemplate.query(
                "SELECT id, tenant_id, saga_type, correlation_id, reservation_id, status, "
                        + "current_step, payload::text AS payload, last_error, retry_count, max_retries, "
                        + "payment_intent_id, payment_deadline_at, started_at, completed_at, updated_at "
                        + "FROM saga_instances WHERE tenant_id = ? AND id = ?",
                (rs, rowNum) -> mapSaga(rs),
                tenantId,
                sagaId
        );
        return rows.stream().findFirst();
    }

    public Optional<SagaInstanceRow> lockByIdForUpdate(UUID tenantId, UUID sagaId) {
        List<SagaInstanceRow> rows = jdbcTemplate.query(
                "SELECT id, tenant_id, saga_type, correlation_id, reservation_id, status, "
                        + "current_step, payload::text AS payload, last_error, retry_count, max_retries, "
                        + "payment_intent_id, payment_deadline_at, started_at, completed_at, updated_at "
                        + "FROM saga_instances WHERE tenant_id = ? AND id = ? "
                        + "FOR UPDATE",
                (rs, rowNum) -> mapSaga(rs),
                tenantId,
                sagaId
        );
        return rows.stream().findFirst();
    }

    public Optional<SagaInstanceRow> lockByPaymentIntentForUpdate(UUID tenantId, String paymentIntentId) {
        List<SagaInstanceRow> rows = jdbcTemplate.query(
                "SELECT id, tenant_id, saga_type, correlation_id, reservation_id, status, "
                        + "current_step, payload::text AS payload, last_error, retry_count, max_retries, "
                        + "payment_intent_id, payment_deadline_at, started_at, completed_at, updated_at "
                        + "FROM saga_instances WHERE tenant_id = ? AND payment_intent_id = ? "
                        + "FOR UPDATE",
                (rs, rowNum) -> mapSaga(rs),
                tenantId,
                paymentIntentId
        );
        return rows.stream().findFirst();
    }

    public boolean existsForReservation(UUID tenantId, UUID reservationId) {
        Boolean exists = jdbcTemplate.queryForObject(
                "SELECT EXISTS(SELECT 1 FROM saga_instances "
                        + "WHERE tenant_id = ? AND saga_type = ? AND correlation_id = ?)",
                Boolean.class,
                tenantId,
                SAGA_TYPE_TICKET_RESERVATION,
                reservationId.toString()
        );
        return Boolean.TRUE.equals(exists);
    }

    public List<UUID> findRecoveryCandidateIds(int limit) {
        return jdbcTemplate.queryForList(
                "SELECT id FROM saga_instances "
                        + "WHERE (status = 'COMPENSATING') "
                        + "   OR (status IN ('STARTED', 'IN_PROGRESS') "
                        + "       AND payment_deadline_at IS NOT NULL "
                        + "       AND payment_deadline_at <= NOW()) "
                        + "ORDER BY COALESCE(payment_deadline_at, updated_at) ASC, id ASC "
                        + "LIMIT ?",
                UUID.class,
                limit
        );
    }

    public Optional<SagaInstanceRow> lockRecoverableSagaSkipLocked(UUID sagaId) {
        List<SagaInstanceRow> rows = jdbcTemplate.query(
                "SELECT id, tenant_id, saga_type, correlation_id, reservation_id, status, "
                        + "current_step, payload::text AS payload, last_error, retry_count, max_retries, "
                        + "payment_intent_id, payment_deadline_at, started_at, completed_at, updated_at "
                        + "FROM saga_instances "
                        + "WHERE id = ? "
                        + "  AND ((status = 'COMPENSATING') "
                        + "    OR (status IN ('STARTED', 'IN_PROGRESS') "
                        + "        AND payment_deadline_at IS NOT NULL "
                        + "        AND payment_deadline_at <= NOW())) "
                        + "FOR UPDATE SKIP LOCKED",
                (rs, rowNum) -> mapSaga(rs),
                sagaId
        );
        return rows.stream().findFirst();
    }

    public List<SagaStepRow> findStepsOrdered(UUID tenantId, UUID sagaId) {
        return jdbcTemplate.query(
                "SELECT id, step_order, step_name, status, attempt_count, error_message, "
                        + "started_at, finished_at, compensated_at "
                        + "FROM saga_steps "
                        + "WHERE tenant_id = ? AND saga_instance_id = ? "
                        + "ORDER BY step_order ASC",
                (rs, rowNum) -> mapStep(rs),
                tenantId,
                sagaId
        );
    }

    public void recordPaymentAuthorized(UUID tenantId, UUID sagaId, Map<String, Object> responsePayload) {
        jdbcTemplate.update(
                "UPDATE saga_steps "
                        + "SET attempt_count = attempt_count + 1, "
                        + "response_payload = ?::jsonb, "
                        + "started_at = COALESCE(started_at, NOW()) "
                        + "WHERE tenant_id = ? AND saga_instance_id = ? AND step_name = ?",
                toJson(responsePayload),
                tenantId,
                sagaId,
                STEP_AWAIT_PAYMENT_WEBHOOK
        );
        jdbcTemplate.update(
                "UPDATE saga_instances "
                        + "SET status = 'IN_PROGRESS', current_step = ?, version = version + 1 "
                        + "WHERE tenant_id = ? AND id = ?",
                STEP_AWAIT_PAYMENT_WEBHOOK,
                tenantId,
                sagaId
        );
    }

    public SagaInstanceRow markSagaCompleted(
            UUID tenantId,
            UUID sagaId,
            Map<String, Object> webhookPayload,
            Map<String, Object> confirmPayload
    ) {
        jdbcTemplate.update(
                "UPDATE saga_steps "
                        + "SET status = 'SUCCEEDED', attempt_count = GREATEST(attempt_count, 1), "
                        + "started_at = COALESCE(started_at, NOW()), finished_at = COALESCE(finished_at, NOW()) "
                        + "WHERE tenant_id = ? AND saga_instance_id = ? AND step_name IN (?, ?)",
                tenantId,
                sagaId,
                STEP_LOCK_HOLD,
                STEP_CREATE_PAYMENT_INTENT
        );
        jdbcTemplate.update(
                "UPDATE saga_steps "
                        + "SET status = 'SUCCEEDED', attempt_count = attempt_count + 1, "
                        + "response_payload = ?::jsonb, error_message = NULL, "
                        + "started_at = COALESCE(started_at, NOW()), finished_at = NOW() "
                        + "WHERE tenant_id = ? AND saga_instance_id = ? AND step_name = ?",
                toJson(webhookPayload),
                tenantId,
                sagaId,
                STEP_AWAIT_PAYMENT_WEBHOOK
        );
        jdbcTemplate.update(
                "UPDATE saga_steps "
                        + "SET status = 'SUCCEEDED', attempt_count = attempt_count + 1, "
                        + "response_payload = ?::jsonb, error_message = NULL, "
                        + "started_at = COALESCE(started_at, NOW()), finished_at = NOW() "
                        + "WHERE tenant_id = ? AND saga_instance_id = ? AND step_name = ?",
                toJson(confirmPayload),
                tenantId,
                sagaId,
                STEP_CONFIRM_INVENTORY
        );

        return jdbcTemplate.queryForObject(
                "UPDATE saga_instances "
                        + "SET status = 'COMPLETED', current_step = ?, last_error = NULL, "
                        + "completed_at = NOW(), version = version + 1 "
                        + "WHERE tenant_id = ? AND id = ? "
                        + "RETURNING id, tenant_id, saga_type, correlation_id, reservation_id, status, "
                        + "current_step, payload::text AS payload, last_error, retry_count, max_retries, "
                        + "payment_intent_id, payment_deadline_at, started_at, completed_at, updated_at",
                (rs, rowNum) -> mapSaga(rs),
                STEP_CONFIRM_INVENTORY,
                tenantId,
                sagaId
        );
    }

    public SagaInstanceRow markSagaCompensated(
            UUID tenantId,
            UUID sagaId,
            String reason,
            Map<String, Object> failurePayload,
            Map<String, Object> compensationPayload,
            boolean incrementRetry
    ) {
        jdbcTemplate.update(
                "UPDATE saga_steps "
                        + "SET status = 'FAILED', attempt_count = attempt_count + 1, "
                        + "response_payload = ?::jsonb, error_message = ?, "
                        + "started_at = COALESCE(started_at, NOW()), finished_at = NOW() "
                        + "WHERE tenant_id = ? AND saga_instance_id = ? AND step_name = ?",
                toJson(failurePayload),
                reason,
                tenantId,
                sagaId,
                STEP_AWAIT_PAYMENT_WEBHOOK
        );
        jdbcTemplate.update(
                "UPDATE saga_steps "
                        + "SET status = 'SKIPPED', started_at = COALESCE(started_at, NOW()), finished_at = NOW() "
                        + "WHERE tenant_id = ? AND saga_instance_id = ? AND step_name = ?",
                tenantId,
                sagaId,
                STEP_CONFIRM_INVENTORY
        );
        // Compensate completed steps in reverse order: step 2 -> step 1
        jdbcTemplate.update(
                "UPDATE saga_steps "
                        + "SET status = 'COMPENSATED', compensated_at = NOW() "
                        + "WHERE tenant_id = ? AND saga_instance_id = ? AND step_name = ?",
                tenantId,
                sagaId,
                STEP_CREATE_PAYMENT_INTENT
        );
        jdbcTemplate.update(
                "UPDATE saga_steps "
                        + "SET status = 'COMPENSATED', response_payload = ?::jsonb, compensated_at = NOW() "
                        + "WHERE tenant_id = ? AND saga_instance_id = ? AND step_name = ?",
                toJson(compensationPayload),
                tenantId,
                sagaId,
                STEP_LOCK_HOLD
        );

        int retryIncrement = incrementRetry ? 1 : 0;
        return jdbcTemplate.queryForObject(
                "UPDATE saga_instances "
                        + "SET status = 'COMPENSATED', current_step = ?, last_error = ?, "
                        + "retry_count = LEAST(retry_count + ?, max_retries), "
                        + "completed_at = NOW(), version = version + 1 "
                        + "WHERE tenant_id = ? AND id = ? "
                        + "RETURNING id, tenant_id, saga_type, correlation_id, reservation_id, status, "
                        + "current_step, payload::text AS payload, last_error, retry_count, max_retries, "
                        + "payment_intent_id, payment_deadline_at, started_at, completed_at, updated_at",
                (rs, rowNum) -> mapSaga(rs),
                STEP_LOCK_HOLD,
                reason,
                retryIncrement,
                tenantId,
                sagaId
        );
    }

    public SagaInstanceRow recordAuditNote(UUID tenantId, UUID sagaId, String note) {
        return jdbcTemplate.queryForObject(
                "UPDATE saga_instances "
                        + "SET last_error = ?, version = version + 1 "
                        + "WHERE tenant_id = ? AND id = ? "
                        + "RETURNING id, tenant_id, saga_type, correlation_id, reservation_id, status, "
                        + "current_step, payload::text AS payload, last_error, retry_count, max_retries, "
                        + "payment_intent_id, payment_deadline_at, started_at, completed_at, updated_at",
                (rs, rowNum) -> mapSaga(rs),
                note,
                tenantId,
                sagaId
        );
    }

    private SagaInstanceRow mapSaga(ResultSet rs) throws SQLException {
        return new SagaInstanceRow(
                rs.getObject("id", UUID.class),
                rs.getObject("tenant_id", UUID.class),
                rs.getString("saga_type"),
                rs.getString("correlation_id"),
                rs.getObject("reservation_id", UUID.class),
                SagaStatus.valueOf(rs.getString("status")),
                rs.getString("current_step"),
                rs.getString("payload"),
                rs.getString("last_error"),
                rs.getInt("retry_count"),
                rs.getInt("max_retries"),
                rs.getString("payment_intent_id"),
                toInstant(rs, "payment_deadline_at"),
                toInstant(rs, "started_at"),
                toInstant(rs, "completed_at"),
                toInstant(rs, "updated_at")
        );
    }

    private SagaStepRow mapStep(ResultSet rs) throws SQLException {
        return new SagaStepRow(
                rs.getObject("id", UUID.class),
                rs.getInt("step_order"),
                rs.getString("step_name"),
                SagaStepStatus.valueOf(rs.getString("status")),
                rs.getInt("attempt_count"),
                rs.getString("error_message"),
                toInstant(rs, "started_at"),
                toInstant(rs, "finished_at"),
                toInstant(rs, "compensated_at")
        );
    }

    private Instant toInstant(ResultSet rs, String column) throws SQLException {
        OffsetDateTime odt = rs.getObject(column, OffsetDateTime.class);
        return odt == null ? null : odt.toInstant();
    }

    private String toJson(Map<String, Object> value) {
        try {
            return objectMapper.writeValueAsString(value);
        } catch (JsonProcessingException ex) {
            throw new IllegalStateException("Failed to serialize saga JSON payload", ex);
        }
    }
}
