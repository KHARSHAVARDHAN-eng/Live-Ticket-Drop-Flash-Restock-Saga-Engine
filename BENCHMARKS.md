# Local Benchmarks — Live Ticket-Drop & Flash-Restock Saga Engine

All numbers below were measured locally against live PostgreSQL 16 and Redis 7 containers using the reproducible benchmark suite [`TicketDropLoadBenchmark`](src/test/java/com/kharshavardhan/ticketdrop/benchmark/TicketDropLoadBenchmark.java).

## Test Environment

| Component | Specification |
|---|---|
| **Machine** | Apple M1 (8 cores, 8 GB unified RAM) |
| **OS** | macOS 15.6.1 (aarch64) |
| **JVM** | Java 21.0.2 LTS (Virtual Threads enabled via `Executors.newVirtualThreadPerTaskExecutor()` / `spring.threads.virtual.enabled=true`) |
| **PostgreSQL** | PostgreSQL 16.14 (`postgres:16-alpine`, Docker Desktop, host port `5435`, HikariCP pool max `20`) |
| **Redis** | Redis 7.4.9 (`redis:7-alpine`, Docker Desktop, host port `6380`, AOF enabled, `noeviction`) |
| **Workload Runner** | `make benchmark` (`./mvnw -B test-compile failsafe:integration-test failsafe:verify -Pbenchmark`) |

---

## Measured Results

| Scenario | Concurrency / Workload | Wall Time | Throughput | p50 | p95 | p99 | Correctness Invariants |
|---|---|---:|---:|---:|---:|---:|---|
| **1. Virtual-Thread Burst Holds** | 200 virtual-thread buyers racing for 20 scarce assigned seats (cold cache start) | 400 ms | **500.0 ops/s** | 286 ms | 384 ms | 389 ms | **20 winners** (`winner p95 = 205 ms`), 180 `409 INSUFFICIENT_INVENTORY`, **0 oversells**, 0 deadlocks |
| **2. Idempotent Replay Burst** | 200 concurrent virtual-thread replays of identical `Idempotency-Key` + SHA-256 hash | 39 ms | **5,128.2 ops/s** | 22 ms | 30 ms | 32 ms | **200 replays**, **1 reservation** in PostgreSQL, 0 duplicate writes |
| **3. Flash-Restock + Checkout Settlement + Buyer Race** | 5 restock waves × 10 seats (+50) + 20 `PAYMENT_SUCCEEDED` settlements (`HELD` → `SOLD`) + 150 racing virtual-thread buyers (175 concurrent ops) | 386 ms | **453.4 ops/s** | 41 ms | 297 ms | 370 ms | **0 deadlocks**, 5/5 waves applied (`total_capacity = 70`), 20/20 settled (`sold = 20`), exact `available + held + sold = 70` |
| **4a. Outbox Dispatcher → Redis Streams** | 500 `PENDING` `outbox_events` published (`XADD` + `XTRIM`) and marked `PUBLISHED` (batch size 100) | 641 ms | **780.0 events/s** | — | — | — | 500/500 `PUBLISHED`, 0 retries, 0 dead letters |
| **4b. Redis Streams → Idempotent Consumer** | 500 stream records consumed (`XREADGROUP` → `consumed_stream_events` → `XACK`, batch size 100) | 572 ms | **874.1 events/s** | — | — | — | 500/500 processed (`handlerCalls = 500`), 0 PEL leftovers |
| **4c. Stream Replay Deduplication** | 200 duplicate `eventId` entries re-injected onto Redis stream | 167 ms | **1,197.6 events/s** | — | — | — | 200/200 deduplicated (`handlerCalls` unchanged at 500), all 200 `XACK`ed |

---

## Bottleneck Analysis & Tuning Notes

1. **Single-Tier Row Lock Serialization (`VT_BURST_HOLDS`):**
   - All 200 virtual threads target the exact same `ticket_tiers` row (`FOR UPDATE`) starting from a cold Redis cache. Once the first 20 winners commit and sync `ticketdrop:tier:state:{tierId}` with `available = 0`, subsequent requests short-circuit in Redis Lua (`SOLD_OUT`) without contending on PostgreSQL connections.
   - Under realistic multi-tier drops (e.g., 10 tiers across sections), row-lock throughput scales horizontally across tiers up to the HikariCP pool ceiling (`DB_POOL_MAX_SIZE`).
2. **Idempotent Replay Path (`5,128 ops/s`):**
   - Pre-transaction read-only lookups against the unique index `uq_idempotency_tenant_op (tenant_id, operation, idempotency_key)` serve identical retries without acquiring write locks on `ticket_tiers` or `seat_inventory`, keeping p99 at `32 ms` under 200-way burst concurrency.
3. **Outbox & Consumer Per-Event Transactions (`780–1,198 events/s`):**
   - Each event commits its own short transaction (`FOR UPDATE SKIP LOCKED` on publish; `INSERT ... ON CONFLICT DO NOTHING` on consume) to guarantee crash safety and avoid holding locks across batches. Batching multiple `XADD` / `XACK` calls via Redis pipelining is a straightforward lever if >5k events/s per instance is needed.
4. **Virtual Threads & HikariCP:**
   - Java 21 virtual threads absorb high concurrent request fan-in with minimal memory overhead while HikariCP (`maximum-pool-size=20`) bounds active PostgreSQL backend processes so Postgres never thrashes on context switches.

## Reproducing Locally

```bash
make up        # Start PostgreSQL (5435) and Redis (6380)
make migrate   # Apply Flyway migrations V1-V5
make benchmark # Run TicketDropLoadBenchmark and print latency/throughput summary
```
