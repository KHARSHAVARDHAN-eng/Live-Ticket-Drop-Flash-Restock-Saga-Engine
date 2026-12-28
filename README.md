# Live Ticket-Drop & Flash-Restock Saga Engine

Headless Java 21 backend for high-concurrency ticket drops, flash restocks, seat/tier inventory management, saga orchestration, and transactional outbox streaming.

## Stack (Phases 1–4)

- **Runtime:** Java 21 (Virtual Threads enabled) + Spring Boot 3.4.3 + Maven Wrapper (`./mvnw`)
- **Primary Store:** PostgreSQL 16 (`localhost:5435` -> container `5432`) with Flyway SQL migrations (`V1`–`V5`)
- **Coordination / Fast-Path / Event Stream:** Redis 7 (`localhost:6380` -> container `6379`, AOF enabled, `noeviction`)
- **HTTP Service:** Port `8081` with graceful shutdown (`server.shutdown=graceful`), optional API-key auth, and per-IP/per-key rate limiting
- **Static Checks & Tests:** Maven Enforcer, `-Xlint:all -Werror`, Checkstyle, JUnit 5 unit (`*Test`), integration (`*IT`), and high-concurrency/fault-injection suites

## API Endpoints

- `GET /healthz` — Live PostgreSQL (`SELECT 1`) + Redis (`PING`) health check and graceful shutdown readiness probe (always exempt from auth & rate limits).
- `POST /v1/holds` — Atomic hold acquisition (`X-Tenant-Id`, `Idempotency-Key` required).
- `GET /v1/holds/{hold_token}` — Tenant-scoped hold lookup with Redis active-hold read cache backed by PostgreSQL.
- `POST /v1/holds/{hold_token}/release` — Atomic hold release restoring tier capacity & seats and emitting `HoldReleased`.
- `POST /v1/checkouts` — Durable `TICKET_RESERVATION` checkout saga (`HELD` → `PAYMENT_PENDING`), persisting 4 `saga_steps` and emitting `CheckoutInitiated`.
- `POST /v1/webhooks/payments` — Out-of-order/duplicate-safe payment webhook handler (`PAYMENT_AUTHORIZED`, `PAYMENT_SUCCEEDED`, `PAYMENT_FAILED`, `PAYMENT_TIMED_OUT`), settling `HELD` → `SOLD` or executing compensating rollbacks.
- `GET /v1/sagas/{saga_id}` — Durable saga inspection for both `TICKET_RESERVATION` and `FLASH_RESTOCK` sagas.
- `POST /v1/drops/{drop_id}/restocks` — Atomic flash-restock ingestion (`X-Tenant-Id`, `Idempotency-Key` required) with canonical SHA-256 conflict handling, ordered locking (`drops` → `ticket_tiers` → `seat_inventory`), Redis tier-state synchronization, durable `FLASH_RESTOCK` saga recording, and `FlashRestockApplied` outbox events.

## Outbox Streaming, Security & Rate Limiting

- **Durable Outbox Dispatcher & Redis Streams Consumer:**
  - `OutboxDispatcher` (Redis lease `ticketdrop:outbox-dispatcher:lease` + `FOR UPDATE SKIP LOCKED`) publishes `PENDING` `outbox_events` to Redis Stream `ticketdrop:events`, with capped exponential backoff and `DEAD_LETTER` transition on retry exhaustion.
  - `OutboxStreamConsumer` consumes consumer group `ticketdrop-event-consumers`, deduplicating replays via PostgreSQL `consumed_stream_events` (`UNIQUE (consumer_group, event_id)`), retrying failures in PEL, and routing poison pills to `ticketdrop:events:dlq`.
- **Optional API-Key Auth (`API_KEYS` / `API_KEY`):** Off by default when unset; constant-time SHA-256 digest comparison across all configured keys (`X-API-Key` or `Authorization: Bearer`); returns `401 UNAUTHORIZED` on missing/invalid keys (`/healthz` exempt).
- **Per-IP / Per-Key Rate Limiting:** Atomic Redis Lua fixed-window counters (`ticketdrop:rl:ip:*`, `ticketdrop:rl:key:*`) with local in-memory fallback, emitting `X-RateLimit-*` headers and `429 Too Many Requests` with `Retry-After` (`/healthz` exempt).

## Quick Start

```bash
make up        # Start PostgreSQL (5435) and Redis (6380)
make migrate   # Apply Flyway migrations V1-V5
make seed      # Apply idempotent seed data
make verify    # Run Checkstyle, compile (-Werror), unit, integration & concurrency stress tests
make run       # Run service locally on port 8081
```
