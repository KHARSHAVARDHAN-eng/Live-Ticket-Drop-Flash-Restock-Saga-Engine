-- V1: Core multi-tenant catalog entities (tenants, events, drops)

CREATE OR REPLACE FUNCTION set_updated_at()
RETURNS TRIGGER AS $$
BEGIN
    NEW.updated_at = NOW();
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

CREATE TABLE tenants (
    id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    slug            VARCHAR(64)  NOT NULL,
    name            VARCHAR(150) NOT NULL,
    status          VARCHAR(20)  NOT NULL DEFAULT 'ACTIVE',
    rate_limit_rps  INTEGER      NOT NULL DEFAULT 100,
    created_at      TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    updated_at      TIMESTAMPTZ  NOT NULL DEFAULT NOW(),

    CONSTRAINT uq_tenants_slug       UNIQUE (slug),
    CONSTRAINT chk_tenants_slug      CHECK (slug ~ '^[a-z0-9]+(?:-[a-z0-9]+)*$'),
    CONSTRAINT chk_tenants_name      CHECK (length(btrim(name)) > 0),
    CONSTRAINT chk_tenants_status    CHECK (status IN ('ACTIVE', 'SUSPENDED', 'ARCHIVED')),
    CONSTRAINT chk_tenants_rate_lim  CHECK (rate_limit_rps > 0)
);

CREATE TRIGGER trg_tenants_set_updated_at
    BEFORE UPDATE ON tenants
    FOR EACH ROW EXECUTE FUNCTION set_updated_at();

CREATE TABLE events (
    id          UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id   UUID         NOT NULL,
    code        VARCHAR(64)  NOT NULL,
    title       VARCHAR(200) NOT NULL,
    venue       VARCHAR(200) NOT NULL,
    starts_at   TIMESTAMPTZ  NOT NULL,
    ends_at     TIMESTAMPTZ  NOT NULL,
    status      VARCHAR(20)  NOT NULL DEFAULT 'DRAFT',
    created_at  TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    updated_at  TIMESTAMPTZ  NOT NULL DEFAULT NOW(),

    CONSTRAINT fk_events_tenant      FOREIGN KEY (tenant_id) REFERENCES tenants(id) ON DELETE RESTRICT,
    CONSTRAINT uq_events_tenant_code UNIQUE (tenant_id, code),
    CONSTRAINT uq_events_id_tenant   UNIQUE (id, tenant_id),
    CONSTRAINT chk_events_code       CHECK (code ~ '^[A-Za-z0-9_-]+$'),
    CONSTRAINT chk_events_title      CHECK (length(btrim(title)) > 0),
    CONSTRAINT chk_events_venue      CHECK (length(btrim(venue)) > 0),
    CONSTRAINT chk_events_window     CHECK (ends_at > starts_at),
    CONSTRAINT chk_events_status     CHECK (status IN ('DRAFT', 'PUBLISHED', 'CANCELLED', 'COMPLETED'))
);

CREATE INDEX idx_events_tenant_starts ON events (tenant_id, starts_at);

CREATE TRIGGER trg_events_set_updated_at
    BEFORE UPDATE ON events
    FOR EACH ROW EXECUTE FUNCTION set_updated_at();

CREATE TABLE drops (
    id                        UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id                 UUID         NOT NULL,
    event_id                  UUID         NOT NULL,
    code                      VARCHAR(64)  NOT NULL,
    name                      VARCHAR(200) NOT NULL,
    drop_type                 VARCHAR(24)  NOT NULL DEFAULT 'INITIAL_DROP',
    status                    VARCHAR(20)  NOT NULL DEFAULT 'SCHEDULED',
    opens_at                  TIMESTAMPTZ  NOT NULL,
    closes_at                 TIMESTAMPTZ  NOT NULL,
    hold_ttl_seconds          INTEGER      NOT NULL DEFAULT 300,
    max_tickets_per_customer  INTEGER      NOT NULL DEFAULT 4,
    version                   BIGINT       NOT NULL DEFAULT 0,
    created_at                TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    updated_at                TIMESTAMPTZ  NOT NULL DEFAULT NOW(),

    CONSTRAINT fk_drops_event_tenant FOREIGN KEY (event_id, tenant_id) REFERENCES events(id, tenant_id) ON DELETE RESTRICT,
    CONSTRAINT uq_drops_tenant_code  UNIQUE (tenant_id, code),
    CONSTRAINT uq_drops_id_tenant    UNIQUE (id, tenant_id),
    CONSTRAINT chk_drops_code        CHECK (code ~ '^[A-Za-z0-9_-]+$'),
    CONSTRAINT chk_drops_name        CHECK (length(btrim(name)) > 0),
    CONSTRAINT chk_drops_type        CHECK (drop_type IN ('INITIAL_DROP', 'FLASH_RESTOCK', 'VIP_PRESALE')),
    CONSTRAINT chk_drops_status      CHECK (status IN ('SCHEDULED', 'LIVE', 'PAUSED', 'CLOSED', 'CANCELLED')),
    CONSTRAINT chk_drops_window      CHECK (closes_at > opens_at),
    CONSTRAINT chk_drops_hold_ttl    CHECK (hold_ttl_seconds BETWEEN 30 AND 3600),
    CONSTRAINT chk_drops_max_tickets CHECK (max_tickets_per_customer BETWEEN 1 AND 20),
    CONSTRAINT chk_drops_version     CHECK (version >= 0)
);

CREATE INDEX idx_drops_tenant_status_opens ON drops (tenant_id, status, opens_at);
CREATE INDEX idx_drops_event_id ON drops (event_id);

CREATE TRIGGER trg_drops_set_updated_at
    BEFORE UPDATE ON drops
    FOR EACH ROW EXECUTE FUNCTION set_updated_at();
