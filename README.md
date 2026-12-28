# Live Ticket-Drop & Flash-Restock Saga Engine

Headless Java 21 backend for high-concurrency ticket drops, flash restocks, seat/tier inventory management, durable saga orchestration, transactional outbox streaming, and reconciliation/observability.

## Stack (Phases 1–5)

- **Runtime:** Java 21 (Virtual Threads enabled) + Spring Boot 3.4.3 + Maven Wrapper (`./mvnw`)
- **Primary Store:** PostgreSQL 16 (`localhost:5435` -> container `5432`) with Flyway SQL migrations (`V1`–`V5`)
- **Coordination / Fast-Path / Event Stream:** Redis 7 (`localhost:6380` -> container `6379`, AOF enabled, `noeviction`)
- **HTTP Service:** Port `8081` with graceful shutdown (`server.shutdown=graceful`), structured JSON logging with secret/token redaction, optional API-key auth, and per-IP/per-key rate limiting
- **Observability:** Prometheus scrape endpoint (`/actuator/prometheus`), domain & drift metrics, reconciliation & audit APIs, [`BENCHMARKS.md`](BENCHMARKS.md), and [`FAILURE_MODES.md`](FAILURE_MODES.md)

## API Endpoints

- `GET /healthz` — Live PostgreSQL (`SELECT 1`) + Redis (`PING`) health & drain probe (always exempt from auth & rate limits).
- `GET /actuator/prometheus` — Prometheus metrics (HTTP latency histograms, hold/checkout/webhook/restock/outbox/stream/auth/rate-limit counters, inventory drift & lag gauges).
- `POST /v1/holds` — Atomic hold acquisition (`X-Tenant-Id`, `Idempotency-Key` required).
- `GET /v1/holds/{hold_token}` — Tenant-scoped hold lookup with Redis active-hold read cache backed by PostgreSQL.
- `POST /v1/holds/{hold_token}/release` — Atomic hold release restoring tier capacity & seats and emitting `HoldReleased`.
- `POST /v1/checkouts` — Durable `TICKET_RESERVATION` checkout saga (`HELD` → `PAYMENT_PENDING`), persisting 4 `saga_steps` and emitting `CheckoutInitiated`.
- `POST /v1/webhooks/payments` — Out-of-order/duplicate-safe payment webhook handler (`PAYMENT_AUTHORIZED`, `PAYMENT_SUCCEEDED`, `PAYMENT_FAILED`, `PAYMENT_TIMED_OUT`), settling `HELD` → `SOLD` or executing compensating rollbacks.
- `GET /v1/sagas/{saga_id}` — Durable saga inspection for both `TICKET_RESERVATION` and `FLASH_RESTOCK` sagas.
- `POST /v1/drops/{drop_id}/restocks` — Atomic flash-restock ingestion (`X-Tenant-Id`, `Idempotency-Key` required) with canonical SHA-256 idempotency, ordered locking, Redis synchronization, and `FlashRestockApplied` outbox events.
- `GET /v1/reconciliation/report` — Full tenant reconciliation report detecting inventory drift (`seat_inventory` vs `ticket_tiers` vs `reservations`), expired unswept holds, stuck/orphaned sagas, and outbox/stream backlog or dead letters.
- `GET /v1/audit/outbox` — Outbox status breakdown, oldest pending lag, Redis stream/DLQ lengths, and filtered event inspection (`?status=DEAD_LETTER&limit=50`).
- `GET /v1/audit/sagas/stuck` — Lists timed-out active sagas, crashed `COMPENSATING` sagas, and orphaned `PAYMENT_PENDING` reservations.

## Documentation

- [`BENCHMARKS.md`](BENCHMARKS.md) — Measured local concurrency, replay, restock-race, and outbox/stream throughput benchmarks (`make benchmark`).
- [`FAILURE_MODES.md`](FAILURE_MODES.md) — Failure mode catalog, protected invariants, detection queries/metrics, recovery runbook, and verifying tests.

## Quick Start

```bash
make up         # Start PostgreSQL (5435) and Redis (6380)
make migrate    # Apply Flyway migrations V1-V5
make seed       # Apply idempotent seed data
make verify     # Run Checkstyle, compile (-Werror), unit, integration & concurrency stress tests
make benchmark  # Run reproducible local load & throughput benchmarks
make run        # Run service locally on port 8081
```
