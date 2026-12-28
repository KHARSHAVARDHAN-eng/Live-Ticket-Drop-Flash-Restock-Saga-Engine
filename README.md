# Live Ticket-Drop & Flash-Restock Saga Engine

Headless Java 21 backend for high-concurrency ticket drops, flash restocks, seat/tier inventory management, and saga orchestration.

## Stack (Phases 1–3)

- **Runtime:** Java 21 (Virtual Threads enabled) + Spring Boot 3.4.3 + Maven Wrapper (`./mvnw`)
- **Primary Store:** PostgreSQL 16 (`localhost:5435` -> container `5432`) with Flyway SQL migrations (`V1`–`V4`)
- **Coordination / Fast-Path:** Redis 7 (`localhost:6380` -> container `6379`, AOF enabled, `noeviction`)
- **HTTP Service:** Port `8081` with graceful shutdown (`server.shutdown=graceful`)
- **Static Checks & Tests:** Maven Enforcer, `-Xlint:all -Werror`, Checkstyle, JUnit 5 unit (`*Test`), integration (`*IT`), and high-concurrency/fault-injection suites

## API Endpoints

- `GET /healthz` — Live PostgreSQL (`SELECT 1`) + Redis (`PING`) health check and graceful shutdown readiness probe.
- `POST /v1/holds` — Atomic hold acquisition (`X-Tenant-Id`, `Idempotency-Key` required). Supports assigned-seat auto-allocation (`FOR UPDATE SKIP LOCKED`), explicit `seatIds` (`ORDER BY id ASC FOR UPDATE`), and general admission capacity holds.
- `GET /v1/holds/{hold_token}` — Tenant-scoped hold lookup (`X-Tenant-Id` required) with Redis active-hold read cache backed by PostgreSQL.
- `POST /v1/holds/{hold_token}/release` — Atomic hold release (`X-Tenant-Id` required, `Idempotency-Key` optional) restoring tier capacity and seats, evicting Redis keys, and emitting `HoldReleased` outbox events.
- `POST /v1/checkouts` — Initiates a durable `TICKET_RESERVATION` checkout saga (`X-Tenant-Id`, `Idempotency-Key` required), transitions `HELD` → `PAYMENT_PENDING`, persists 4 `saga_steps`, and emits `CheckoutInitiated`.
- `POST /v1/webhooks/payments` — Handles `PAYMENT_AUTHORIZED`, `PAYMENT_SUCCEEDED`, `PAYMENT_FAILED`, and `PAYMENT_TIMED_OUT` webhooks (`X-Tenant-Id`, `Idempotency-Key` required):
  - Settles `HELD` → `SOLD` (`CONFIRMED` / `COMPLETED`) and emits `CheckoutConfirmed`.
  - Executes compensating rollbacks on decline/timeout (`COMPENSATED` / `CANCELLED` or `EXPIRED`), restoring `ticket_tiers` & `seat_inventory` and emitting `CheckoutCompensated`.
  - Safely handles duplicate deliveries (`DUPLICATE_IGNORED`), stale auth/failures after settlement (`OUT_OF_ORDER_IGNORED`), and late settlements after compensation (`LATE_SETTLEMENT_REFUND_REQUESTED` → `LatePaymentRefundRequired`).
- `GET /v1/sagas/{saga_id}` — Returns durable saga instance status, payment intent metadata, seats, and ordered step execution/compensation history.

## Concurrency, Idempotency & Recovery Design

- **Deadlock-Free Global Lock Order:** `customer_advisory_lock` → `saga_instances (id ASC)` → `reservations (id ASC)` → `ticket_tiers (id ASC)` → `seat_inventory (id ASC)`.
- **Canonical SHA-256 Idempotency:** Sorted-key canonical JSON + lowercase SHA-256 hex stored in `idempotency_keys`; identical key + hash replays the original response (`X-Idempotency-Replayed: true`), while payload mismatch returns `409 IDEMPOTENCY_KEY_CONFLICT` with zero database writes.
- **Redis Fast-Path Guard:** Version-monotonic Lua tier state (`ticketdrop:tier:state:{tierId}`), explicit seat hold guard (`ticketdrop:seat:hold:{seatId}`), and active hold cache (`ticketdrop:hold:{tenantId}:{holdToken}`), failing open to PostgreSQL as the authoritative source of truth.
- **Lease-Safe Sweepers:**
  - `HoldExpirySweeper` (`ticketdrop:sweeper:lease` + `FOR UPDATE SKIP LOCKED`) releases expired `HELD` reservations and emits `HoldExpired`.
  - `SagaRecoverySweeper` (`ticketdrop:saga-recovery:lease` + `FOR UPDATE SKIP LOCKED`) compensates timed-out checkouts and crashed `COMPENSATING` sagas without double-restoration.

## Quick Start

```bash
make up        # Start PostgreSQL (5435) and Redis (6380)
make migrate   # Apply Flyway migrations V1-V4
make seed      # Apply idempotent seed data
make verify    # Run Checkstyle, compile (-Werror), unit, integration & concurrency stress tests
make run       # Run service locally on port 8081
```
