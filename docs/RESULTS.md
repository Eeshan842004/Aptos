# Measured results

Every number below comes from a run whose raw report is in `docs/evidence/`. Nothing is estimated. These are the final runs on the final code, after the review fixes.

**Environment.** One 2-vCPU Intel Xeon @ 2.30 GHz VM with 8 GB RAM, running PostgreSQL 16, with Python 3.13 natively and Python 3.12 in the images. The load generator, both replicas, the mock provider and Postgres all **share those 2 vCPUs**. The latency and throughput figures are therefore a floor, not a capacity claim.

## 1. Definition of Done: native processes (`docs/evidence/dod_report_native.json`)
Command: `python -m harness.run_dod --kill-cmd "scripts/local_stack.sh kill 1" --revive-cmd "scripts/local_stack.sh revive 1"`

Production timers: 300 s hold TTL, 2 s payment timeout, 15 s grace and saga lease. The mock declines 15% of payments and times out 5%. Seed 7.

| Item | Result |
|---|---|
| Dataset | 205 nodes (5 warehouses, 200 stores), 50 SKUs, 373 stock rows, **1,226 units** |
| Load | 5,000 shoppers, concurrency 400, both replicas. 70% reserve then check out, 20% inline checkout, 10% abandon (first 30 s), 2% send the same request twice at once |
| Chaos | **`kill -9` of replica r1 at t = 8.2 s**, restarted at t = 38.2 s. 2,656 client requests failed over to the other replica with the same key; 0 gave up |
| Responses | Reservations: 637 × 201, 3,399 × 409. Checkouts: 573 × 201, 118 × 402, 34 × 202 (payment unknown), 806 × 409 |
| Orders | 587 CONFIRMED, 135 PAYMENT_DECLINED, 3 PAYMENT_FAILED (unknown, then fenced) |
| Conservation | `sold + reserved + available = initial` holds for **373/373** SKU/node pairs. The reserved and sold counters equal the hold and shipment ledgers |
| Safety stock | 0 shard rows and 0 nodes below safety stock. Every CONFIRMED order ships exactly the lines the shopper requested |
| Money | Captured ₹11,04,090.00 = confirmed ₹11,04,090.00. Every confirmed order was captured exactly once. One resumed saga re-sent a charge and the provider replayed it (`duplicate_charge_calls: 1`) |
| Client promises | Each of the 573 `201`s is a CONFIRMED order, and its units equal the units shipped for that order |
| Idempotency | **500/500** replays byte-identical; order count 725 before and after. 31 simultaneous duplicate pairs, 0 mismatches |
| Recovery | Reserved = 0, holds = 0, open sagas = 0 at poll t = 330.5 s, i.e. **≤ 322 s after the kill** (limit: 6 min = 360 s) |
| Client-observed latency | p50 1,266 ms, p95 6,233 ms, p99 10,259 ms, 149 req/s. This includes the injected 4–6 s payment stalls |

All 20 invariant checks pass, both right after the load and after the recovery window.

## 2. Definition of Done: Docker Compose (`docs/evidence/dod_report_docker.json`)
Command: `NO_BUILD=1 scripts/dod_docker.sh`

This uses the unmodified `docker-compose.yml`. The harness runs in its own container. The script sends `docker compose kill -s SIGKILL app1` at about 8 s and `docker compose start app1` 30 s later.

| Item | Result |
|---|---|
| Orders | 590 CONFIRMED, 128 DECLINED, 4 FAILED. Captured ₹11,13,284.00 = confirmed ₹11,13,284.00 |
| Conservation, safety, ledgers, client promises | All 20 checks pass (373 pairs) |
| Idempotency | 500/500 identical, order count 722 before and after, 0 duplicate mismatches, 0 gave up (951 failovers) |
| Recovery | Reserved = 0 at poll t = 341.1 s from load start. The report does not record the kill time; the kill is sent after the load starts, so this is **at most 341 s after the kill** (limit: 360 s). §2b measures it directly |
| Load duration | 63.3 s (slower than native because of container networking on 2 vCPUs) |

**What the recovery bound really is.** By specification, a hold lives for 5 minutes. So a cart abandoned late in a long run is legitimately still reserved 300 s later. The engine guarantees something precise: every hold is released within **TTL + one sweep tick (1 s)** of its creation, whichever replica created it and whichever replica died.

The load script therefore abandons carts only during the first 30 s (`--abandon-window`). That keeps "reserved = 0 at kill + 6 min" true even on a slow machine. Carts that check out are never left holding stock. Before I added this window, the Docker run reached reserved = 0 about 343–358 s after the kill, which met the limit by a thin margin.

**About the images in this run.** Docker Hub was blocked in my development sandbox. To exercise the real `Dockerfile` and `docker-compose.yml`, I did two things:
- Imported the VM's own filesystem as a stand-in base image, tagged `python:3.12-slim`.
- Wrote a small stand-in for `postgres:16-alpine` that reproduces the official image's init behaviour.

Both build targets came from the unmodified Dockerfile, pip installed the pinned requirements, and `docker compose up --wait` brought all four services to healthy. On a normal machine Compose pulls the official images instead. §2b is that run.

## 2b. Docker Compose on the official images (`docs/evidence/dod_report_docker_official.json`)
A GitHub Actions runner (4 vCPU, 15 GB RAM) took a freshly unzipped copy of the code, pulled `postgres:16-alpine` (16.16) and `python:3.12-slim` (3.12.16), and ran `docker compose up -d --build --wait`, `make demo`, `make test-docker` (**63 passed**) and `scripts/dod_docker.sh`. A temporary wrapper timestamped `docker events` and the harness log to measure the kill time (`docs/evidence/dod_official_timing.txt`).

| Item | Result |
|---|---|
| Load | 5,000 shoppers, concurrency 400, 45.6 s. 2,307 client requests retried with the same key; 0 gave up |
| Chaos | **`kill -9` of app1 7.6 s after the load started** |
| Orders | 575 CONFIRMED, 119 PAYMENT_DECLINED, 2 PAYMENT_FAILED. Captured ₹10,94,100.00 = confirmed ₹10,94,100.00 |
| Invariants | All 20 final checks pass (373 SKU/node pairs) |
| Idempotency | 500/500 replays identical, order count 696 before and after; 35 simultaneous duplicate pairs, 0 mismatches |
| Recovery | Reserved = 0, holds = 0, open sagas = 0 **314.7 s after the kill** (limit: 360 s) |
| Client-observed latency | p50 949 ms, p95 5,327 ms, p99 7,946 ms, 122 req/s, including the injected payment stalls |

Every push also runs `docker compose up`, `make demo` and `make test-docker` on the official images (CI job `compose`).

## 3. Allocation vs greedy (`docs/evidence/alloc_bench.json`)
Command: `python -m harness.alloc_bench --orders 2000`

Seed 2027. Orders have 2–5 lines. Warehouses stock 20–35 SKUs each; stores stock 3–10.

| Planner | Split-shipment rate | Mean shipments | Mean distance |
|---|---:|---:|---:|
| greedy nearest-per-line (**printed baseline**) | **97.10%** | 2.954 | 259.6 km |
| greedy set cover | 34.85% | 1.351 | 700.6 km |
| **exact B&B (ours)** | **34.85%** | **1.349** | **632.8 km** |

- **Optimality and speed:** 100% of results were proven optimal. Search time: p50 0.24 ms, p95 0.70 ms, p99 1.01 ms, max 3.4 ms. Budget: 20k expansions or 50 ms.
- **Against greedy:** 1,890 orders shipped in fewer parcels than greedy; 0 were worse than either greedy baseline.
- **Distance:** the exact planner ties greedy set cover on split rate but uses fewer shipments overall and 9.7% less distance. It travels further than nearest-per-line because the objective puts shipments first, as the spec requires.
- **Budget fallback:** a property test checks that the fallback is never worse than either greedy baseline.

## 4. Hot-SKU sharding (`docs/evidence/hot_sku_bench.json`)
Command: `python -m harness.hot_sku_bench --shards 1 8 --ops 4000 --repeat 3`

4,000 one-unit reservations of one SKU at one node, from 64 concurrent clients in 2 processes, through the real `inventory.reserve`.

| Shard rows | Median throughput | p50 | p95 |
|---:|---:|---:|---:|
| 1 | 600 reservations/s | ~58 ms | ~369–386 ms |
| 8 | **1,104 reservations/s (1.84×)** | ~33 ms | ~179–186 ms |

All three repeats agree: 579–609 reservations/s with one row versus 1,041–1,161 with eight. With one row, every transaction queues on a single row lock, held through its inserts and commit. With eight rows, eight transactions proceed in parallel.

The gain was 2.13× before the review fix that wraps out-of-order shard attempts in savepoints. That fix removes a deadlock that could have refunded a paid order, so I chose the slower, safe version.

## 5. Automated tests
- `pytest -q`: **63 passed** in about 33 s. That is 34 unit and property tests (no database) plus 29 integration tests against real Postgres with two replica processes.
- `ruff`: clean.
- `pip-audit` on runtime dependencies: no known vulnerabilities.

## 6. Bugs found (and fixed)
**Found by the load harness:**
1. **Connection-pool deadlock under load.** `Saga.start` held a pooled connection while `drive()` acquired a second one. At 30+ concurrent checkouts per replica, every connection waited on another. Fixed by releasing the connection before driving; all nested acquisitions were then audited.
2. **DDL deadlock on replica restart.** A restarted replica re-ran `CREATE INDEX IF NOT EXISTS` against live checkout transactions. Fixed with checksum-gated migrations: DDL runs once per schema version, under an advisory lock.
3. **Graceful shutdown could hang** on a pool with stuck connections. `pool.close()` is now bounded to 10 s, then the pool is terminated.
4. **JSONB key reordering** made replays logically equal but not byte-identical. The exact response text is now stored.

**Found by an independent red-team review:**
5. **Sharded path lock order.** A conditional UPDATE that waits on a row and then matches 0 rows still holds that row lock. Out-of-order single-shard attempts could therefore deadlock with the commit step, and the commit treated a deadlock as fatal, refunding a paid customer. Fixed in three places: savepoints around shard attempts; transient commit errors are retried instead of compensated; and a new test covers the permanent-failure refund path.
6. **Budget fallback** was compared only with greedy set cover. It now returns the best of {partial exact, set cover, nearest-per-line}, with a property test.
7. **Idempotency takeover edge cases.** A slow first owner whose lease was taken over now returns the canonical stored answer. Two concurrent drivers of the same order now join instead of returning 409.
8. **Checker strengthened.** All checks run in one REPEATABLE READ snapshot. Shipments are compared with the shopper's *requested* lines. Safety stock is checked per node and against the dataset. Client promises are checked per order. Money totals are strict even mid-run.

Not fixed, by design: the "crash mid-saga" worked example is tested by building the post-crash database state directly. A separate test kills a real process with SIGKILL during the charge.
