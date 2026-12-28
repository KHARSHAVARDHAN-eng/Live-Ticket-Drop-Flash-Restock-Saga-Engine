-- V3: Saga orchestration, idempotency keys, and transactional outbox tables

CREATE TABLE saga_instances (
    id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id       UUID         NOT NULL,
    saga_type       VARCHAR(64)  NOT NULL,
    correlation_id  VARCHAR(128) NOT NULL,
    reservation_id  UUID,
    status          VARCHAR(24)  NOT NULL DEFAULT 'STARTED',
    current_step    VARCHAR(64),
    payload         JSONB        NOT NULL DEFAULT '{}'::jsonb,
    last_error      TEXT,
    retry_count     INTEGER      NOT NULL DEFAULT 0,
    max_retries     INTEGER      NOT NULL DEFAULT 5,
    version         BIGINT       NOT NULL DEFAULT 0,
    started_at      TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    completed_at    TIMESTAMPTZ,
    created_at      TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    updated_at      TIMESTAMPTZ  NOT NULL DEFAULT NOW(),

    CONSTRAINT fk_saga_instances_tenant      FOREIGN KEY (tenant_id) REFERENCES tenants(id) ON DELETE RESTRICT,
    CONSTRAINT fk_saga_instances_reservation FOREIGN KEY (reservation_id, tenant_id)
        REFERENCES reservations(id, tenant_id) ON DELETE RESTRICT,
    CONSTRAINT uq_saga_instances_corr        UNIQUE (tenant_id, saga_type, correlation_id),
    CONSTRAINT uq_saga_instances_id_tenant   UNIQUE (id, tenant_id),
    CONSTRAINT chk_saga_instances_type       CHECK (saga_type IN ('TICKET_RESERVATION', 'FLASH_RESTOCK', 'HOLD_EXPIRATION', 'RESERVATION_CANCELLATION')),
    CONSTRAINT chk_saga_instances_corr       CHECK (length(btrim(correlation_id)) > 0),
    CONSTRAINT chk_saga_instances_status     CHECK (status IN ('STARTED', 'IN_PROGRESS', 'COMPLETED', 'COMPENSATING', 'COMPENSATED', 'FAILED')),
    CONSTRAINT chk_saga_instances_payload    CHECK (jsonb_typeof(payload) = 'object'),
    CONSTRAINT chk_saga_instances_retries    CHECK (retry_count >= 0 AND max_retries >= 0 AND retry_count <= max_retries),
    CONSTRAINT chk_saga_instances_terminal   CHECK (status NOT IN ('COMPLETED', 'COMPENSATED', 'FAILED') OR completed_at IS NOT NULL),
    CONSTRAINT chk_saga_instances_active     CHECK (status NOT IN ('STARTED', 'IN_PROGRESS', 'COMPENSATING') OR completed_at IS NULL),
    CONSTRAINT chk_saga_instances_version    CHECK (version >= 0)
);

CREATE INDEX idx_saga_instances_active_status
    ON saga_instances (status, updated_at)
    WHERE status IN ('STARTED', 'IN_PROGRESS', 'COMPENSATING');

CREATE INDEX idx_saga_instances_reservation
    ON saga_instances (reservation_id)
    WHERE reservation_id IS NOT NULL;

CREATE TRIGGER trg_saga_instances_set_updated_at
    BEFORE UPDATE ON saga_instances
    FOR EACH ROW EXECUTE FUNCTION set_updated_at();

CREATE TABLE saga_steps (
    id                UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id         UUID        NOT NULL,
    saga_instance_id  UUID        NOT NULL,
    step_order        INTEGER     NOT NULL,
    step_name         VARCHAR(64) NOT NULL,
    status            VARCHAR(24) NOT NULL DEFAULT 'PENDING',
    attempt_count     INTEGER     NOT NULL DEFAULT 0,
    request_payload   JSONB       NOT NULL DEFAULT '{}'::jsonb,
    response_payload  JSONB,
    error_message     TEXT,
    started_at        TIMESTAMPTZ,
    finished_at       TIMESTAMPTZ,
    compensated_at    TIMESTAMPTZ,
    created_at        TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at        TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    CONSTRAINT fk_saga_steps_instance_ten   FOREIGN KEY (saga_instance_id, tenant_id)
        REFERENCES saga_instances(id, tenant_id) ON DELETE CASCADE,
    CONSTRAINT uq_saga_steps_order          UNIQUE (saga_instance_id, step_order),
    CONSTRAINT uq_saga_steps_name           UNIQUE (saga_instance_id, step_name),
    CONSTRAINT chk_saga_steps_order         CHECK (step_order > 0),
    CONSTRAINT chk_saga_steps_name          CHECK (length(btrim(step_name)) > 0),
    CONSTRAINT chk_saga_steps_status        CHECK (status IN ('PENDING', 'RUNNING', 'SUCCEEDED', 'FAILED', 'COMPENSATING', 'COMPENSATED', 'SKIPPED')),
    CONSTRAINT chk_saga_steps_attempts      CHECK (attempt_count >= 0),
    CONSTRAINT chk_saga_steps_req_payload   CHECK (jsonb_typeof(request_payload) = 'object'),
    CONSTRAINT chk_saga_steps_resp_payload  CHECK (response_payload IS NULL OR jsonb_typeof(response_payload) = 'object'),
    CONSTRAINT chk_saga_steps_finish_order  CHECK (finished_at IS NULL OR (started_at IS NOT NULL AND finished_at >= started_at)),
    CONSTRAINT chk_saga_steps_compensated   CHECK (status <> 'COMPENSATED' OR compensated_at IS NOT NULL)
);

CREATE INDEX idx_saga_steps_instance_order ON saga_steps (saga_instance_id, step_order);

CREATE TRIGGER trg_saga_steps_set_updated_at
    BEFORE UPDATE ON saga_steps
    FOR EACH ROW EXECUTE FUNCTION set_updated_at();

CREATE TABLE idempotency_keys (
    id               UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id        UUID         NOT NULL,
    idempotency_key  VARCHAR(128) NOT NULL,
    operation        VARCHAR(64)  NOT NULL,
    request_hash     CHAR(64)     NOT NULL,
    status           VARCHAR(20)  NOT NULL DEFAULT 'IN_PROGRESS',
    response_status  INTEGER,
    response_body    JSONB,
    resource_id      UUID,
    locked_until     TIMESTAMPTZ,
    expires_at       TIMESTAMPTZ  NOT NULL,
    created_at       TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    updated_at       TIMESTAMPTZ  NOT NULL DEFAULT NOW(),

    CONSTRAINT fk_idempotency_keys_tenant  FOREIGN KEY (tenant_id) REFERENCES tenants(id) ON DELETE RESTRICT,
    CONSTRAINT uq_idempotency_tenant_op    UNIQUE (tenant_id, operation, idempotency_key),
    CONSTRAINT chk_idempotency_key_nonemp  CHECK (length(btrim(idempotency_key)) > 0),
    CONSTRAINT chk_idempotency_op_nonemp   CHECK (length(btrim(operation)) > 0),
    CONSTRAINT chk_idempotency_req_hash    CHECK (request_hash ~ '^[a-f0-9]{64}$'),
    CONSTRAINT chk_idempotency_status      CHECK (status IN ('IN_PROGRESS', 'COMPLETED', 'FAILED')),
    CONSTRAINT chk_idempotency_resp_code   CHECK (response_status IS NULL OR response_status BETWEEN 100 AND 599),
    CONSTRAINT chk_idempotency_completed   CHECK (status <> 'COMPLETED' OR response_status IS NOT NULL),
    CONSTRAINT chk_idempotency_expiry      CHECK (expires_at > created_at)
);

CREATE INDEX idx_idempotency_keys_expires_at ON idempotency_keys (expires_at);

CREATE TRIGGER trg_idempotency_keys_set_updated_at
    BEFORE UPDATE ON idempotency_keys
    FOR EACH ROW EXECUTE FUNCTION set_updated_at();

CREATE TABLE outbox_events (
    id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id       UUID         NOT NULL,
    aggregate_type  VARCHAR(64)  NOT NULL,
    aggregate_id    UUID         NOT NULL,
    event_type      VARCHAR(100) NOT NULL,
    payload         JSONB        NOT NULL,
    headers         JSONB        NOT NULL DEFAULT '{}'::jsonb,
    status          VARCHAR(20)  NOT NULL DEFAULT 'PENDING',
    retry_count     INTEGER      NOT NULL DEFAULT 0,
    max_retries     INTEGER      NOT NULL DEFAULT 10,
    next_attempt_at TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    published_at    TIMESTAMPTZ,
    last_error      TEXT,
    created_at      TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    updated_at      TIMESTAMPTZ  NOT NULL DEFAULT NOW(),

    CONSTRAINT fk_outbox_events_tenant     FOREIGN KEY (tenant_id) REFERENCES tenants(id) ON DELETE RESTRICT,
    CONSTRAINT chk_outbox_aggregate_type   CHECK (length(btrim(aggregate_type)) > 0),
    CONSTRAINT chk_outbox_event_type       CHECK (length(btrim(event_type)) > 0),
    CONSTRAINT chk_outbox_payload          CHECK (jsonb_typeof(payload) = 'object'),
    CONSTRAINT chk_outbox_headers          CHECK (jsonb_typeof(headers) = 'object'),
    CONSTRAINT chk_outbox_status           CHECK (status IN ('PENDING', 'PROCESSING', 'PUBLISHED', 'DEAD_LETTER')),
    CONSTRAINT chk_outbox_retries          CHECK (retry_count >= 0 AND max_retries >= 0 AND retry_count <= max_retries),
    CONSTRAINT chk_outbox_published_ts     CHECK ((status = 'PUBLISHED' AND published_at IS NOT NULL) OR (status <> 'PUBLISHED' AND published_at IS NULL))
);

CREATE INDEX idx_outbox_events_pending
    ON outbox_events (next_attempt_at, created_at)
    WHERE status = 'PENDING';

CREATE INDEX idx_outbox_events_aggregate
    ON outbox_events (tenant_id, aggregate_type, aggregate_id, created_at);

CREATE TRIGGER trg_outbox_events_set_updated_at
    BEFORE UPDATE ON outbox_events
    FOR EACH ROW EXECUTE FUNCTION set_updated_at();
