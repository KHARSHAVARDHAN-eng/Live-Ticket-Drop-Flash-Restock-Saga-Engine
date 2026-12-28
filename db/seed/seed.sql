-- Idempotent seed data for Live Ticket-Drop & Flash-Restock Saga Engine
-- Safe to execute repeatedly without duplicating records or mutating live inventory.

BEGIN;

-- 1. Sample Tenant
INSERT INTO tenants (id, slug, name, status, rate_limit_rps)
VALUES (
    '11111111-1111-4111-8111-111111111101',
    'aurora-live',
    'Aurora Live Entertainment',
    'ACTIVE',
    500
)
ON CONFLICT DO NOTHING;

-- 2. Sample Event
INSERT INTO events (id, tenant_id, code, title, venue, starts_at, ends_at, status)
VALUES (
    '22222222-2222-4222-8222-222222222201',
    '11111111-1111-4111-8111-111111111101',
    'SYNTH-WAVE-2026',
    'Neon Horizon World Tour - Bangalore',
    'Aurora Arena Dome',
    '2027-03-15T14:30:00Z',
    '2027-03-15T18:30:00Z',
    'PUBLISHED'
)
ON CONFLICT DO NOTHING;

-- 3. Sample Drops (Initial Live Drop + Scheduled Flash Restock Drop)
INSERT INTO drops (
    id, tenant_id, event_id, code, name, drop_type, status,
    opens_at, closes_at, hold_ttl_seconds, max_tickets_per_customer
)
VALUES
(
    '33333333-3333-4333-8333-333333333301',
    '11111111-1111-4111-8111-111111111101',
    '22222222-2222-4222-8222-222222222201',
    'DROP-MAIN-01',
    'Main Ticket Drop - Wave 1',
    'INITIAL_DROP',
    'LIVE',
    '2026-12-01T00:00:00Z',
    '2027-03-15T12:00:00Z',
    300,
    4
),
(
    '33333333-3333-4333-8333-333333333302',
    '11111111-1111-4111-8111-111111111101',
    '22222222-2222-4222-8222-222222222201',
    'DROP-RESTOCK-01',
    'Flash Restock Drop - Released Holds Wave',
    'FLASH_RESTOCK',
    'SCHEDULED',
    '2027-01-15T12:00:00Z',
    '2027-03-15T12:00:00Z',
    180,
    2
)
ON CONFLICT DO NOTHING;

-- 4. Sample Ticket Tiers (for DROP-MAIN-01)
INSERT INTO ticket_tiers (
    id, tenant_id, drop_id, code, name, price_cents, currency,
    total_capacity, available_quantity, held_quantity, sold_quantity, seating_mode
)
VALUES
(
    '44444444-4444-4444-8444-444444444401',
    '11111111-1111-4111-8111-111111111101',
    '33333333-3333-4333-8333-333333333301',
    'VIP-FRONT',
    'VIP Front Row',
    25000,
    'USD',
    10,
    10,
    0,
    0,
    'ASSIGNED'
),
(
    '44444444-4444-4444-8444-444444444402',
    '11111111-1111-4111-8111-111111111101',
    '33333333-3333-4333-8333-333333333301',
    'FLOOR-GA',
    'Floor General Admission',
    9500,
    'USD',
    50,
    50,
    0,
    0,
    'GENERAL_ADMISSION'
),
(
    '44444444-4444-4444-8444-444444444403',
    '11111111-1111-4111-8111-111111111101',
    '33333333-3333-4333-8333-333333333301',
    'BALCONY-STD',
    'Balcony Standard Assigned',
    6500,
    'USD',
    20,
    20,
    0,
    0,
    'ASSIGNED'
)
ON CONFLICT DO NOTHING;

-- 5. Initial Seat Inventory for Assigned Tiers
-- VIP Front Row: Section VIP, Row A, Seats 01..10 (10 seats)
INSERT INTO seat_inventory (tenant_id, tier_id, section, row_label, seat_number, status)
SELECT
    '11111111-1111-4111-8111-111111111101'::uuid,
    '44444444-4444-4444-8444-444444444401'::uuid,
    'VIP',
    'A',
    lpad(gs::text, 2, '0'),
    'AVAILABLE'
FROM generate_series(1, 10) AS gs
ON CONFLICT (tier_id, section, row_label, seat_number) DO NOTHING;

-- Balcony Standard: Section BALC, Rows A & B, Seats 01..10 (20 seats)
INSERT INTO seat_inventory (tenant_id, tier_id, section, row_label, seat_number, status)
SELECT
    '11111111-1111-4111-8111-111111111101'::uuid,
    '44444444-4444-4444-8444-444444444403'::uuid,
    'BALC',
    row_lbl,
    lpad(gs::text, 2, '0'),
    'AVAILABLE'
FROM unnest(ARRAY['A', 'B']) AS row_lbl
CROSS JOIN generate_series(1, 10) AS gs
ON CONFLICT (tier_id, section, row_label, seat_number) DO NOTHING;

COMMIT;
