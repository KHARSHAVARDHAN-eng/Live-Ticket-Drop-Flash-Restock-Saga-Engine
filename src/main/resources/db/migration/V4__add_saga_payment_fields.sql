-- V4: Payment intent and deadline fields on saga_instances for fast webhook lookup and crash/timeout recovery

ALTER TABLE saga_instances
    ADD COLUMN payment_intent_id   VARCHAR(128),
    ADD COLUMN payment_deadline_at TIMESTAMPTZ;

ALTER TABLE saga_instances
    ADD CONSTRAINT chk_saga_payment_intent_nonemp
        CHECK (payment_intent_id IS NULL OR length(btrim(payment_intent_id)) > 0);

CREATE UNIQUE INDEX uq_saga_instances_tenant_payment_intent
    ON saga_instances (tenant_id, payment_intent_id)
    WHERE payment_intent_id IS NOT NULL;

CREATE INDEX idx_saga_instances_recovery
    ON saga_instances (payment_deadline_at, updated_at)
    WHERE status IN ('STARTED', 'IN_PROGRESS', 'COMPENSATING');
