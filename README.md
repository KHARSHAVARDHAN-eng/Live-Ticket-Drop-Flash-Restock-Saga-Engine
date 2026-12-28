# Live Ticket-Drop & Flash-Restock Saga Engine

Headless Java 21 backend for high-concurrency ticket drops, flash restocks, seat/tier inventory management, and saga orchestration.

## Stack (Phase 1)

- **Runtime:** Java 21 (Virtual Threads enabled) + Spring Boot 3.4.3 + Maven Wrapper (`./mvnw`)
- **Primary Store:** PostgreSQL 16 (`localhost:5435` -> container `5432`) with Flyway SQL migrations
- **Coordination / Cache:** Redis 7 (`localhost:6380` -> container `6379`, AOF enabled, `noeviction`)
- **HTTP Service:** Port `8081` with `GET /healthz` (live PostgreSQL + Redis checks) and graceful shutdown
- **Static Checks & Tests:** Maven Enforcer, `-Xlint:all -Werror`, Checkstyle, JUnit 5 unit (`*Test`) & integration (`*IT`) suites

## Quick Start

1. Copy environment defaults (optional; `Makefile` supplies local defaults):
   ```bash
   cp .env.example .env
   ```
2. Start PostgreSQL (`5435`) and Redis (`6380`) with healthchecks:
   ```bash
   make up
   ```
3. Apply Flyway migrations and idempotent seed data:
   ```bash
   make migrate
   make seed
   ```
4. Run static checks, unit tests, and integration tests:
   ```bash
   make verify
   ```
5. Build executable JAR and multi-stage Docker image:
   ```bash
   make build
   make docker-build
   ```
6. Run the service locally and check live health:
   ```bash
   make run
   # in another terminal:
   make healthz
   ```

## Database Schema (Migrations V1–V3)

Migrations live in `src/main/resources/db/migration/`:

- `V1__create_tenants_events_drops.sql` — `tenants`, `events`, `drops` (composite tenant-scoped FKs, time-window and TTL checks)
- `V2__create_inventory_and_reservations.sql` — `ticket_tiers`, `reservations` (unified hold/reservation lifecycle), `seat_inventory` (inventory balance invariant `available + held + sold = total_capacity`, seat state invariants, partial indexes)
- `V3__create_saga_idempotency_outbox.sql` — `saga_instances`, `saga_steps`, `idempotency_keys`, `outbox_events` (SHA-256 request hash check, retry/timestamp invariants, `PENDING` partial polling index)

Idempotent seed data lives in `db/seed/seed.sql` and can be safely re-executed multiple times.
