-- V5: Durable consumer deduplication ledger for idempotent Redis Streams consumption

CREATE TABLE consumed_stream_events (
    id                UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    consumer_group    VARCHAR(64)  NOT NULL,
    event_id          UUID         NOT NULL,
    stream_record_id  VARCHAR(64)  NOT NULL,
    tenant_id         UUID         NOT NULL,
    event_type        VARCHAR(100) NOT NULL,
    aggregate_type    VARCHAR(64)  NOT NULL,
    aggregate_id      UUID         NOT NULL,
    payload           JSONB        NOT NULL,
    processed_at      TIMESTAMPTZ  NOT NULL DEFAULT NOW(),

    CONSTRAINT fk_consumed_events_tenant   FOREIGN KEY (tenant_id) REFERENCES tenants(id) ON DELETE RESTRICT,
    CONSTRAINT uq_consumed_group_event     UNIQUE (consumer_group, event_id),
    CONSTRAINT chk_consumed_group_nonemp   CHECK (length(btrim(consumer_group)) > 0),
    CONSTRAINT chk_consumed_rec_nonemp     CHECK (length(btrim(stream_record_id)) > 0),
    CONSTRAINT chk_consumed_type_nonemp    CHECK (length(btrim(event_type)) > 0),
    CONSTRAINT chk_consumed_agg_nonemp     CHECK (length(btrim(aggregate_type)) > 0),
    CONSTRAINT chk_consumed_payload_obj    CHECK (jsonb_typeof(payload) = 'object')
);

CREATE INDEX idx_consumed_events_tenant_type
    ON consumed_stream_events (tenant_id, event_type, processed_at DESC);
