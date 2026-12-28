# Live Ticket-Drop & Flash-Restock Saga Engine

A headless **Java 21 / Spring Boot 3.4** backend engineered for high-concurrency ticket drops, flash restocks, atomic seat/tier hold orchestration, out-of-order payment webhooks with compensating rollbacks, transactional outbox streaming over Redis Streams, and live reconciliation/observability.

---

## Architecture Overview

```mermaid
flowchart LR
    Client["Clients / Payment Gateways"] --> MDC["RequestMdcFilter<br/>(X-Request-Id / MDC)"]
    MDC --> Auth["ApiKeyAuthFilter<br/>(Optional SHA-256 Constant-Time)"]
    Auth --> RL["RateLimitFilter<br/>(Redis Lua Per-IP & Per-Key 429)"]

    RL --> API["REST Controllers (:8081)<br/>/healthz · /v1/holds · /v1/checkouts<br/>/v1/webhooks/payments · /v1/sagas<br/>/v1/drops/{id}/restocks<br/>/v1/reconciliation · /v1/audit"]

    API --> Guard["HoldRedisGuard<br/>(Version-Monotonic Lua Tier State<br/>Seat Guards & Active Hold Cache)"]
    API --> PG[("PostgreSQL 16 (:5435)<br/>ACID Source of Truth<br/>Flyway V1-V5")]

    Guard <--> Redis[("Redis 7 (:6380)<br/>Fast-Path · Leases · Rate Limits<br/>Streams & DLQ")]

    subgraph Workers["Lease-Safe Background Workers (Redis SET NX PX + PG SKIP LOCKED)"]
        ExpSweeper["HoldExpirySweeper<br/>(TTL Hold Release)"]
        SagaRec["SagaRecoverySweeper<br/>(Payment Timeout & Crash Recovery)"]
        OutboxDisp["OutboxDispatcher<br/>(Backoff + DEAD_LETTER)"]
        StreamCons["OutboxStreamConsumer<br/>(Idempotent Dedup + PEL Retry + DLQ)"]
    end

    ExpSweeper <--> PG
    ExpSweeper <--> Redis
    SagaRec <--> PG
    SagaRec <--> Redis
    OutboxDisp -->|"XADD ticketdrop:events"| Redis
    OutboxDisp <--> PG
    Redis -->|"XREADGROUP"| StreamCons
    StreamCons -->|"consumed_stream_events"| PG
    StreamCons -->|"Poison Pills -> ticketdrop:events:dlq"| Redis

    API --> Metrics["Micrometer / Prometheus<br/>(/actuator/prometheus)<br/>+ Redacted JSON Logs"]
```

### Checkout & Payment-Webhook Saga Lifecycle

```mermaid
sequenceDiagram
    autonumber
    participant Buyer
    participant API as Ticket-Drop Engine
    participant Redis as Redis Fast-Path & Streams
    participant PG as PostgreSQL (ACID)
    participant GW as Payment Gateway

    Buyer->>API: POST /v1/holds (Idempotency-Key)
    API->>PG: Read-only idempotency check (SHA-256)
    API->>Redis: Lua fast-path check & decrement
    API->>PG: TX: Claim idem -> lock tier/seats -> HELD + HoldAcquired outbox
    API->>Redis: Post-commit monotonic tier sync + active hold cache
    API-->>Buyer: 201 Created (holdToken, seats, holdExpiresAt)

    Buyer->>API: POST /v1/checkouts (holdToken, Idempotency-Key)
    API->>PG: TX: HELD -> PAYMENT_PENDING + saga_instances + 4 saga_steps + CheckoutInitiated
    API-->>Buyer: 201 Created (sagaId, paymentIntentId, IN_PROGRESS)

    alt Payment Succeeded (Happy Path)
        GW->>API: POST /v1/webhooks/payments (PAYMENT_SUCCEEDED)
        API->>PG: TX: Lock saga -> res -> tier -> seats; HELD -> SOLD, CONFIRMED, COMPLETED + CheckoutConfirmed
        API->>Redis: Sync tier state + evict temporary hold/seat keys
        API-->>GW: 200 OK (CONFIRMED)
    else Payment Declined / Timed Out (or SagaRecoverySweeper)
        GW->>API: POST /v1/webhooks/payments (PAYMENT_FAILED / PAYMENT_TIMED_OUT)
        API->>PG: TX: Reverse-compensate steps (2 -> 1), HELD -> AVAILABLE, restore tier, COMPENSATED + CheckoutCompensated
        API->>Redis: Sync restored tier availability + evict hold/seat keys
        API-->>GW: 200 OK (COMPENSATED)
    else Late Settlement After Compensation
        GW->>API: POST /v1/webhooks/payments (PAYMENT_SUCCEEDED)
        API->>PG: TX: Keep COMPENSATED (zero oversell) + emit LatePaymentRefundRequired outbox
        API-->>GW: 200 OK (LATE_SETTLEMENT_REFUND_REQUESTED)
    end
```

---

## Core Engineering Invariants

1. **Zero Overselling (DB + Locking + Redis Fast-Path):**
   - `ticket_tiers` enforces `CHECK (available_quantity + held_quantity + sold_quantity = total_capacity)` at the PostgreSQL level.
   - `seat_inventory` enforces state invariants (`AVAILABLE`/`BLOCKED` have no reservation/expiry; `HELD` requires both; `SOLD` requires `current_reservation_id` and `hold_expires_at IS NULL`).
   - Redis fast-path (`ticketdrop:tier:state:{tierId}`) uses monotonic version-guarded Lua (`newVer >= curVer`) and fails open to PostgreSQL on cache miss or Redis outage.
2. **Deadlock-Free Global Lock Order:**
   - Every multi-table writer locks rows strictly in the acyclic order:
     `customer_advisory_lock` → `drops` → `saga_instances (id ASC)` → `reservations (id ASC)` → `ticket_tiers (id ASC)` → `seat_inventory (id ASC)`.
3. **Tenant Isolation at Schema Level:**
   - Composite foreign keys `(id, tenant_id)` and `(id, drop_id, tenant_id)` prevent cross-tenant linking across events, drops, tiers, reservations, seats, and sagas.
4. **Canonical SHA-256 Idempotency (`409` Zero-Write Mismatch):**
   - Sorted-key canonical JSON + 64-char lowercase SHA-256 hex stored in `idempotency_keys`.
   - Matching key + hash replays the stored HTTP status/body with `X-Idempotency-Replayed: true` (preceding Redis fast-path so replays work even when sold out).
   - Matching key + mismatched hash returns `409 IDEMPOTENCY_KEY_CONFLICT` with **zero writes**.
5. **Lease-Safe Background Workers & Effectively-Once Event Consumption:**
   - `HoldExpirySweeper`, `SagaRecoverySweeper`, and `OutboxDispatcher` coordinate via Redis `SET NX PX` leases (released via atomic compare-and-delete Lua) and fall back safely to PostgreSQL `FOR UPDATE SKIP LOCKED`.
   - `OutboxStreamConsumer` deduplicates Redis Stream replays via `UNIQUE (consumer_group, event_id)` in `consumed_stream_events`, retries failures in PEL, and routes poison pills to `ticketdrop:events:dlq`.
6. **Log & Secret Hygiene:**
   - All stdout logs are single-line structured JSON (`StructuredJsonLogLayout`) with `requestId`/`tenantId` MDC correlation and automatic redaction (`SensitiveDataRedactor`) of Bearer tokens, API keys, passwords, URL credentials, and payment method tokens (`pm_*`, `sk_*`, `whsec_*`).

---

## Stack & Ports

| Service / Component | Technology | Default Port / Key |
|---|---|---|
| HTTP Service | Java 21 LTS (Virtual Threads) + Spring Boot 3.4.3 | `8081` (`SERVER_PORT`) |
| Primary Store | PostgreSQL 16 (`postgres:16-alpine`) + Flyway `V1`–`V5` | `5435` → `5432` (`POSTGRES_PORT`) |
| Coordination & Streams | Redis 7 (`redis:7-alpine`, AOF, `noeviction`) | `6380` → `6379` (`REDIS_PORT`) |
| Primary / DLQ Streams | Redis Streams (`ticketdrop-event-consumers`) | `ticketdrop:events` / `ticketdrop:events:dlq` |
| Metrics | Micrometer + Prometheus Registry | `GET /actuator/prometheus` |

---

## Quick Start & Local Setup

### Prerequisites
- Java 21+ (`java -version`)
- Docker Desktop / Docker Compose (`docker compose version`)
- `make`, `curl`, `jq` (optional for smoke commands)

### Boot Infrastructure, Migrate & Seed

```bash
# 1. Optional: copy environment template (Makefile supplies local defaults automatically)
cp .env.example .env

# 2. Start PostgreSQL (5435) and Redis (6380) and wait until both pass container healthchecks
make up

# 3. Apply Flyway SQL migrations (V1-V5)
make migrate

# 4. Load idempotent sample data (safe to run repeatedly)
make seed

# 5. Start the headless Java 21 backend on :8081
make run
```

Seeded sample identifiers (from [`db/seed/seed.sql`](db/seed/seed.sql)):
- Tenant (`aurora-live`): `11111111-1111-4111-8111-111111111101`
- Live Drop (`DROP-MAIN-01`): `33333333-3333-4333-8333-333333333301`
- Assigned VIP Tier (`VIP-FRONT`, 10 seats): `44444444-4444-4444-8444-444444444401`
- General Admission Tier (`FLOOR-GA`, 50 capacity): `44444444-4444-4444-8444-444444444402`
- Assigned Balcony Tier (`BALCONY-STD`, 20 seats): `44444444-4444-4444-8444-444444444403`

---

## Full API Reference

### Common Headers

| Header | Required | Description |
|---|---|---|
| `X-Tenant-Id` | All `/v1/*` routes | Tenant UUID scoping all reads, writes, and idempotency keys |
| `Idempotency-Key` | All mutating `POST` routes (optional on `/release`) | Client-generated key (max 128 chars); canonical SHA-256 checked |
| `X-API-Key` or `Authorization: Bearer <key>` | Only when `API_KEYS` / `API_KEY` env var is set | Constant-time SHA-256 auth (`/healthz` and `/actuator/health` exempt) |
| `X-Request-Id` | Optional | Propagated into MDC JSON logs and echoed in response headers |

### Endpoints

| Method | Path | Success | Description |
|---|---|---|---|
| `GET` | `/healthz` | `200` / `503` | Verifies live PostgreSQL (`SELECT 1`), Redis (`PING`), and graceful-shutdown drain state |
| `GET` | `/actuator/prometheus` | `200` | Prometheus exposition metrics (HTTP histograms, domain counters, drift & backlog gauges) |
| `POST` | `/v1/holds` | `201` | Acquires assigned seats (auto-allocated `SKIP LOCKED` or explicit `seatIds`) or GA hold; emits `HoldAcquired` |
| `GET` | `/v1/holds/{hold_token}` | `200` | Tenant-scoped hold lookup using Redis active-hold cache backed by PostgreSQL |
| `POST` | `/v1/holds/{hold_token}/release` | `200` | Atomically releases a `HELD` reservation, restores tier/seat stock, evicts Redis keys, emits `HoldReleased` |
| `POST` | `/v1/checkouts` | `201` | Moves `HELD` → `PAYMENT_PENDING`, persists `TICKET_RESERVATION` saga + 4 steps, emits `CheckoutInitiated` |
| `POST` | `/v1/webhooks/payments` | `200` | Processes `PAYMENT_AUTHORIZED`, `PAYMENT_SUCCEEDED`, `PAYMENT_FAILED`, `PAYMENT_TIMED_OUT` with out-of-order & compensation safety |
| `GET` | `/v1/sagas/{saga_id}` | `200` | Inspects durable saga status, payment intent metadata, seats, and ordered step execution/compensation history |
| `POST` | `/v1/drops/{drop_id}/restocks` | `201` | Atomic flash-restock ingestion (assigned seats or GA capacity), optional `SCHEDULED` → `LIVE` activation, Redis tier sync, `FlashRestockApplied` outbox |
| `GET` | `/v1/reconciliation/report` | `200` | Full tenant audit: inventory drift (`seat_inventory` vs `ticket_tiers` vs `reservations`), expired unswept holds, stuck/orphaned sagas, outbox/stream lag & DLQ |
| `GET` | `/v1/audit/outbox` | `200` | Outbox status breakdown, oldest pending lag, Redis stream/DLQ lengths, and filtered entries (`?status=DEAD_LETTER&limit=50`) |
| `GET` | `/v1/audit/sagas/stuck` | `200` | Lists `TIMED_OUT_ACTIVE`, `STUCK_COMPENSATING`, `ORPHANED_RESERVATION_MISMATCH`, and `ORPHANED_PAYMENT_PENDING_RESERVATION` anomalies |

### Example Flow (`curl`)

```bash
TENANT="11111111-1111-4111-8111-111111111101"
DROP="33333333-3333-4333-8333-333333333301"
VIP_TIER="44444444-4444-4444-8444-444444444401"

# 1. Acquire a 2-seat hold
HOLD_JSON=$(curl -fsS -X POST http://127.0.0.1:8081/v1/holds \
  -H "Content-Type: application/json" -H "X-Tenant-Id: $TENANT" -H "Idempotency-Key: demo-hold-1" \
  -d "{\"dropId\":\"$DROP\",\"tierId\":\"$VIP_TIER\",\"customerId\":\"cust-1\",\"quantity\":2}")
HOLD_TOKEN=$(echo "$HOLD_JSON" | jq -r .holdToken)

# 2. Start checkout saga
CHECKOUT_JSON=$(curl -fsS -X POST http://127.0.0.1:8081/v1/checkouts \
  -H "Content-Type: application/json" -H "X-Tenant-Id: $TENANT" -H "Idempotency-Key: demo-chk-1" \
  -d "{\"holdToken\":\"$HOLD_TOKEN\",\"paymentMethodToken\":\"pm_card_visa_4242\",\"paymentTimeoutSeconds\":120}")
PAYMENT_INTENT=$(echo "$CHECKOUT_JSON" | jq -r .paymentIntentId)
SAGA_ID=$(echo "$CHECKOUT_JSON" | jq -r .sagaId)

# 3. Settle payment webhook (HELD -> SOLD)
curl -fsS -X POST http://127.0.0.1:8081/v1/webhooks/payments \
  -H "Content-Type: application/json" -H "X-Tenant-Id: $TENANT" -H "Idempotency-Key: demo-wh-1" \
  -d "{\"eventId\":\"evt_demo_1\",\"paymentIntentId\":\"$PAYMENT_INTENT\",\"eventType\":\"PAYMENT_SUCCEEDED\",\"providerReference\":\"ch_demo_1\"}" | jq .

# 4. Inspect saga & reconciliation report
curl -fsS -H "X-Tenant-Id: $TENANT" "http://127.0.0.1:8081/v1/sagas/$SAGA_ID" | jq .
curl -fsS -H "X-Tenant-Id: $TENANT" http://127.0.0.1:8081/v1/reconciliation/report | jq .
```

### Standard Error Codes

| HTTP Status | `code` | Meaning |
|---|---|---|
| `400` | `MISSING_HEADER`, `VALIDATION_FAILED`, `INVALID_REQUEST` | Missing required header, schema validation error, or invalid parameter |
| `401` | `UNAUTHORIZED` | Missing or invalid API key (when `API_KEYS` / `API_KEY` is configured) |
| `404` | `TENANT_NOT_FOUND`, `DROP_NOT_FOUND`, `TIER_NOT_FOUND`, `HOLD_NOT_FOUND`, `SAGA_NOT_FOUND` | Tenant-scoped resource not found |
| `409` | `IDEMPOTENCY_KEY_CONFLICT`, `IDEMPOTENCY_IN_PROGRESS` | Key reused with different canonical SHA-256 payload (zero writes) or in-flight collision |
| `409` | `INSUFFICIENT_INVENTORY`, `CUSTOMER_LIMIT_EXCEEDED`, `DROP_NOT_LIVE`, `DROP_CLOSED`, `SEAT_ALREADY_EXISTS` | Inventory, drop-window, per-customer cap, or duplicate restock coordinate conflict |
| `409` | `INVALID_HOLD_STATE`, `HOLD_EXPIRED`, `CHECKOUT_ALREADY_EXISTS` | Invalid state transition during release or checkout initiation |
| `429` | `RATE_LIMIT_EXCEEDED` | Per-IP or per-API-key rate limit exceeded (includes `Retry-After` & `X-RateLimit-*` headers) |

---

## Testing, Benchmarking & Container Build

| Command | Purpose |
|---|---|
| `make check` | Maven Enforcer (Java 21+, Maven 3.9+) + Checkstyle across main & test sources |
| `make test` | Unit tests only (`*Test.java`, no Docker dependencies required) |
| `make verify` | Full static checks, `javac -Xlint:all,-processing -Werror`, all unit tests (`48`), integration & concurrency/fault-injection suites (`25`), and JAR build |
| `make benchmark` | Runs [`TicketDropLoadBenchmark`](src/test/java/com/kharshavardhan/ticketdrop/benchmark/TicketDropLoadBenchmark.java) (200 virtual-thread burst holds, 200 idempotent replays, restock/checkout/buyer race, 500-event outbox/stream pipeline) |
| `make build` | Builds executable Spring Boot JAR (`target/ticket-drop-saga-engine.jar`) |
| `make docker-build` | Builds multi-stage `ticket-drop-saga-engine:local` image (`eclipse-temurin:21-jre-alpine`, non-root user, PID 1 `SIGTERM`, `/healthz` `HEALTHCHECK`) |
| `make healthz` | Queries live `GET http://127.0.0.1:8081/healthz` |

### Benchmarks & Failure Modes Documentation

- **[`BENCHMARKS.md`](BENCHMARKS.md)** — Measured local latency percentiles (`p50`/`p95`/`p99`), throughput (`ops/s`, `events/s`), and bottleneck tuning notes on Apple M1 / Java 21 / PostgreSQL 16 / Redis 7.
- **[`FAILURE_MODES.md`](FAILURE_MODES.md)** — Comprehensive failure mode matrix covering 10 failure scenarios, protected invariants, detection via reconciliation/Prometheus/logs, recovery runbooks, and exact verifying test cases.
