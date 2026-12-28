# Live Ticket-Drop & Flash-Restock Saga Engine

Headless Java 21 backend for high-concurrency ticket drops, flash restocks, seat/tier inventory management, and saga orchestration.

## Stack (Phases 1–2)

- **Runtime:** Java 21 (Virtual Threads enabled) + Spring Boot 3.4.3 + Maven Wrapper (`./mvnw`)
- **Primary Store:** PostgreSQL 16 (`localhost:5435` -> container `5432`) with Flyway SQL migrations (`V1`–`V3`)
- **Coordination / Fast-Path:** Redis 7 (`localhost:6380` -> container `6379`, AOF enabled, `noeviction`)
- **HTTP Service:** Port `8081` with graceful shutdown (`server.shutdown=graceful`)
- **Static Checks & Tests:** Maven Enforcer, `-Xlint:all -Werror`, Checkstyle, JUnit 5 unit (`*Test`), integration (`*IT`), and high-concurrency stress suites

## API Endpoints

- `GET /healthz` — Live PostgreSQL (`SELECT 1`) + Redis (`PING`) health check and graceful shutdown readiness probe.
- `POST /v1/holds` — Atomic hold acquisition (`X-Tenant-Id`, `Idempotency-Key` required). Supports assigned-seat auto-allocation (`FOR UPDATE SKIP LOCKED`), explicit `seatIds` (`ORDER BY id ASC FOR UPDATE`), and general admission capacity holds.
- `GET /v1/holds/{hold_token}` — Tenant-scoped hold lookup (`X-Tenant-Id` required) with Redis active-hold read cache backed by PostgreSQL.
- `POST /v1/holds/{hold_token}/release` — Atomic hold release (`X-Tenant-Id` required, `Idempotency-Key` optional) restoring tier capacity and seats, evicting Redis keys, and emitting `HoldReleased` outbox events.

## Phase 2 Concurrency, Idempotency & Expiry Design

- **Deadlock-Free Global Lock Order:** `customer_advisory_lock` → `reservations (id ASC)` → `ticket_tiers (id ASC)` → `seat_inventory (id ASC)`.
- **Canonical SHA-256 Idempotency:** Sorted-key canonical JSON + lowercase SHA-256 hex stored in `idempotency_keys`; identical key + hash replays the original response (`X-Idempotency-Replayed: true`), while payload mismatch returns `409 IDEMPOTENCY_KEY_CONFLICT` with zero database writes.
- **Redis Fast-Path Guard:** Version-monotonic Lua tier state (`ticketdrop:tier:state:{tierId}`), explicit seat hold guard (`ticketdrop:seat:hold:{seatId}`), and active hold cache (`ticketdrop:hold:{tenantId}:{holdToken}`), failing open to PostgreSQL as the authoritative source of truth.
- **Lease-Safe TTL Hold-Expiry Sweeper:** Scheduled worker guarded by a Redis distributed lease (`ticketdrop:sweeper:lease`, compare-and-delete Lua release) plus PostgreSQL `FOR UPDATE SKIP LOCKED` per-hold ACID transactions that restore inventory and emit `HoldExpired` transactional outbox events.

## Quick Start

1. Start PostgreSQL (`5435`) and Redis (`6380`) with healthchecks:
   ```bash
   make up
   ```
2. Apply Flyway migrations and idempotent seed data:
   ```bash
   make migrate
   make seed
   ```
3. Run static checks, unit tests, integration tests, and concurrency stress tests:
   ```bash
   make verify
   ```
4. Run the service locally on port `8081`:
   ```bash
   make run
   ```
