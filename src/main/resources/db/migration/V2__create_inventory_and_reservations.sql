-- V2: Inventory and reservation/hold tables (ticket_tiers, reservations, seat_inventory)

CREATE TABLE ticket_tiers (
    id                  UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id           UUID         NOT NULL,
    drop_id             UUID         NOT NULL,
    code                VARCHAR(64)  NOT NULL,
    name                VARCHAR(120) NOT NULL,
    price_cents         BIGINT       NOT NULL,
    currency            CHAR(3)      NOT NULL DEFAULT 'USD',
    total_capacity      INTEGER      NOT NULL,
    available_quantity  INTEGER      NOT NULL,
    held_quantity       INTEGER      NOT NULL DEFAULT 0,
    sold_quantity       INTEGER      NOT NULL DEFAULT 0,
    seating_mode        VARCHAR(20)  NOT NULL DEFAULT 'ASSIGNED',
    version             BIGINT       NOT NULL DEFAULT 0,
    created_at          TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    updated_at          TIMESTAMPTZ  NOT NULL DEFAULT NOW(),

    CONSTRAINT fk_ticket_tiers_drop_tenant  FOREIGN KEY (drop_id, tenant_id) REFERENCES drops(id, tenant_id) ON DELETE RESTRICT,
    CONSTRAINT uq_ticket_tiers_drop_code    UNIQUE (drop_id, code),
    CONSTRAINT uq_ticket_tiers_id_tenant    UNIQUE (id, tenant_id),
    CONSTRAINT uq_ticket_tiers_id_drop_ten  UNIQUE (id, drop_id, tenant_id),
    CONSTRAINT chk_ticket_tiers_code        CHECK (code ~ '^[A-Za-z0-9_-]+$'),
    CONSTRAINT chk_ticket_tiers_name        CHECK (length(btrim(name)) > 0),
    CONSTRAINT chk_ticket_tiers_price       CHECK (price_cents >= 0),
    CONSTRAINT chk_ticket_tiers_currency    CHECK (currency ~ '^[A-Z]{3}$'),
    CONSTRAINT chk_ticket_tiers_total_cap   CHECK (total_capacity > 0),
    CONSTRAINT chk_ticket_tiers_avail_qty   CHECK (available_quantity >= 0),
    CONSTRAINT chk_ticket_tiers_held_qty    CHECK (held_quantity >= 0),
    CONSTRAINT chk_ticket_tiers_sold_qty    CHECK (sold_quantity >= 0),
    CONSTRAINT chk_ticket_tiers_balance     CHECK (available_quantity + held_quantity + sold_quantity = total_capacity),
    CONSTRAINT chk_ticket_tiers_mode        CHECK (seating_mode IN ('ASSIGNED', 'GENERAL_ADMISSION')),
    CONSTRAINT chk_ticket_tiers_version     CHECK (version >= 0)
);

CREATE INDEX idx_ticket_tiers_drop_id ON ticket_tiers (drop_id);

CREATE TRIGGER trg_ticket_tiers_set_updated_at
    BEFORE UPDATE ON ticket_tiers
    FOR EACH ROW EXECUTE FUNCTION set_updated_at();

-- Unified reservation/hold ledger: starts in HELD (with hold_token + hold_expires_at)
-- and transitions to PAYMENT_PENDING -> CONFIRMED or EXPIRED/RELEASED/CANCELLED.
CREATE TABLE reservations (
    id                 UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id          UUID         NOT NULL,
    drop_id            UUID         NOT NULL,
    tier_id            UUID         NOT NULL,
    customer_id        VARCHAR(128) NOT NULL,
    quantity           INTEGER      NOT NULL,
    unit_price_cents   BIGINT       NOT NULL,
    total_price_cents  BIGINT       NOT NULL,
    currency           CHAR(3)      NOT NULL DEFAULT 'USD',
    status             VARCHAR(24)  NOT NULL DEFAULT 'HELD',
    hold_token         UUID         NOT NULL DEFAULT gen_random_uuid(),
    hold_expires_at    TIMESTAMPTZ  NOT NULL,
    confirmed_at       TIMESTAMPTZ,
    released_at        TIMESTAMPTZ,
    release_reason     VARCHAR(64),
    version            BIGINT       NOT NULL DEFAULT 0,
    created_at         TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    updated_at         TIMESTAMPTZ  NOT NULL DEFAULT NOW(),

    CONSTRAINT fk_reservations_tier_drop_ten FOREIGN KEY (tier_id, drop_id, tenant_id)
        REFERENCES ticket_tiers(id, drop_id, tenant_id) ON DELETE RESTRICT,
    CONSTRAINT uq_reservations_hold_token    UNIQUE (hold_token),
    CONSTRAINT uq_reservations_id_tenant     UNIQUE (id, tenant_id),
    CONSTRAINT chk_reservations_customer     CHECK (length(btrim(customer_id)) > 0),
    CONSTRAINT chk_reservations_quantity     CHECK (quantity > 0),
    CONSTRAINT chk_reservations_unit_price   CHECK (unit_price_cents >= 0),
    CONSTRAINT chk_reservations_total_price  CHECK (total_price_cents = unit_price_cents * quantity),
    CONSTRAINT chk_reservations_currency     CHECK (currency ~ '^[A-Z]{3}$'),
    CONSTRAINT chk_reservations_status       CHECK (status IN ('HELD', 'PAYMENT_PENDING', 'CONFIRMED', 'EXPIRED', 'RELEASED', 'CANCELLED')),
    CONSTRAINT chk_reservations_active_ts    CHECK (status NOT IN ('HELD', 'PAYMENT_PENDING') OR (confirmed_at IS NULL AND released_at IS NULL)),
    CONSTRAINT chk_reservations_confirmed_ts CHECK (status <> 'CONFIRMED' OR (confirmed_at IS NOT NULL AND released_at IS NULL)),
    CONSTRAINT chk_reservations_released_ts  CHECK (status NOT IN ('EXPIRED', 'RELEASED', 'CANCELLED') OR released_at IS NOT NULL),
    CONSTRAINT chk_reservations_version      CHECK (version >= 0)
);

CREATE INDEX idx_reservations_active_holds
    ON reservations (hold_expires_at)
    WHERE status IN ('HELD', 'PAYMENT_PENDING');

CREATE INDEX idx_reservations_tenant_drop_customer
    ON reservations (tenant_id, drop_id, customer_id);

CREATE TRIGGER trg_reservations_set_updated_at
    BEFORE UPDATE ON reservations
    FOR EACH ROW EXECUTE FUNCTION set_updated_at();

CREATE TABLE seat_inventory (
    id                      UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id               UUID        NOT NULL,
    tier_id                 UUID        NOT NULL,
    section                 VARCHAR(32) NOT NULL,
    row_label               VARCHAR(16) NOT NULL,
    seat_number             VARCHAR(16) NOT NULL,
    status                  VARCHAR(20) NOT NULL DEFAULT 'AVAILABLE',
    current_reservation_id  UUID,
    hold_expires_at         TIMESTAMPTZ,
    version                 BIGINT      NOT NULL DEFAULT 0,
    created_at              TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at              TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    CONSTRAINT fk_seat_inventory_tier_tenant FOREIGN KEY (tier_id, tenant_id)
        REFERENCES ticket_tiers(id, tenant_id) ON DELETE RESTRICT,
    CONSTRAINT fk_seat_inventory_res_tenant  FOREIGN KEY (current_reservation_id, tenant_id)
        REFERENCES reservations(id, tenant_id) ON DELETE RESTRICT,
    CONSTRAINT uq_seat_inventory_tier_seat   UNIQUE (tier_id, section, row_label, seat_number),
    CONSTRAINT chk_seat_inventory_section    CHECK (length(btrim(section)) > 0),
    CONSTRAINT chk_seat_inventory_row        CHECK (length(btrim(row_label)) > 0),
    CONSTRAINT chk_seat_inventory_number     CHECK (length(btrim(seat_number)) > 0),
    CONSTRAINT chk_seat_inventory_status     CHECK (status IN ('AVAILABLE', 'HELD', 'SOLD', 'BLOCKED')),
    CONSTRAINT chk_seat_available_clean      CHECK (status NOT IN ('AVAILABLE', 'BLOCKED') OR (current_reservation_id IS NULL AND hold_expires_at IS NULL)),
    CONSTRAINT chk_seat_held_state           CHECK (status <> 'HELD' OR (current_reservation_id IS NOT NULL AND hold_expires_at IS NOT NULL)),
    CONSTRAINT chk_seat_sold_state           CHECK (status <> 'SOLD' OR (current_reservation_id IS NOT NULL AND hold_expires_at IS NULL)),
    CONSTRAINT chk_seat_inventory_version    CHECK (version >= 0)
);

CREATE INDEX idx_seat_inventory_available
    ON seat_inventory (tier_id, section, row_label, seat_number)
    WHERE status = 'AVAILABLE';

CREATE INDEX idx_seat_inventory_held_expiry
    ON seat_inventory (hold_expires_at)
    WHERE status = 'HELD';

CREATE INDEX idx_seat_inventory_reservation
    ON seat_inventory (current_reservation_id)
    WHERE current_reservation_id IS NOT NULL;

CREATE TRIGGER trg_seat_inventory_set_updated_at
    BEFORE UPDATE ON seat_inventory
    FOR EACH ROW EXECUTE FUNCTION set_updated_at();
