# OmniReserve — omnichannel inventory reservation, checkout saga & allocation (Aptos P1)

An engine that **reserves** cart stock for 5 minutes, **checks out** through a crash-safe payment saga, and
**allocates** each order to fulfilment nodes with the fewest shipments, then the shortest distance — across
5 warehouses and 200 stores, on **two replicas** that can be `kill -9`'d mid-checkout.

* Design document (hard core, consistency model, failure modes): [`docs/DESIGN.md`](docs/DESIGN.md) · 2-page PDF: [`docs/DESIGN.pdf`](docs/DESIGN.pdf)
* Measured results and how they were produced: [`docs/RESULTS.md`](docs/RESULTS.md)
* Every requirement → code → test/evidence: [`docs/COVERAGE.md`](docs/COVERAGE.md)

## Evaluate it in 10 minutes

```bash
docker compose up -d --build --wait     # 1. postgres + payment mock + two replicas (app1 :8001, app2 :8002)
make demo                               # 2. load the flash-sale dataset, make a reservation
curl -s localhost:8001/inventory/FS-001 # 3. per-node initial / safety / reserved / sold / available
make test-docker                        # 4. all 63 tests (races, kill -9, money) inside Docker, ~40 s
scripts/dod_docker.sh                   # 5. the PDF's Definition of Done: 5,000 shoppers, kill -9 app1,
                                        #    500 replays, wait out the recovery window, check every invariant
```
Step 5 ends with `DEFINITION OF DONE: PASS` and writes `harness/out/dod_report_docker.json`.
No Docker? See [Running without Docker](#running-without-docker). Shortcuts: `make up | demo | test-docker | dod-chaos | test | bench` (see `Makefile`).

## The hard core (named before writing code)

1. **No oversell across two replicas without a global lock**: per-row conditional updates + DB `CHECK` constraints.
2. **Payment outcome UNKNOWN**: a timeout is neither success nor failure; hold stock, reconcile, fence with cancel-by-key.
3. **Allocation is set multi-cover (NP-hard)**: exact bounded branch-and-bound, not greedy.
4. **Recovery after `kill -9`**: the saga is persisted; any replica resumes it when the owner's lease lapses.

## Where to look, by evaluation dimension

| Dimension | Evidence in this repo |
|---|---|
| Correctness of the hard core | `harness/` invariant checker passes under 5,000 concurrent shoppers + `kill -9` ([RESULTS](docs/RESULTS.md)); tests that try to break the design: `tests/integration/test_crash_recovery.py`, `test_concurrency.py`, last-unit race ×10 |
| Architecture & design | [DESIGN](docs/DESIGN.md): hard core, deliberate consistency model, failure-mode table; diagrams below match the modules 1:1 |
| Code quality & tests | Small modules with one job each (`allocator` is pure, `api` is HTTP only); 63 tests aimed at risk: races, crashes, money, idempotency, property tests vs brute force |
| Trade-offs & scope | DESIGN §8, [Known limitations](#known-limitations), [Next week](#what-i-would-do-next-with-another-week) |
| Documentation & usability | this README: one-command start, one-command acceptance run, API table with examples |

## Results at a glance (all measured — see `docs/RESULTS.md`)

| Definition of Done item | Result |
|---|---|
| 5,000 concurrent checkouts, 50 SKUs, ~1,200 units, `sold + reserved + available = initial` per SKU/node | **PASS** — 373/373 pairs, counters cross-checked against independent ledgers |
| No node below safety stock; no allocation without stock | **PASS** — enforced by `CHECK` constraints and verified |
| 500 random idempotency replays: identical responses, no new orders | **PASS** — 500/500 byte-identical, orders 725 → 725 |
| Replica `kill -9` mid-run; after 6 min reserved = 0, invariant holds | **PASS** — reserved = 0 within ≤ 322 s of the kill (native) and 315 s (Docker Compose, official images) |
| Split-shipment rate below the printed greedy baseline (Level 2: strictly) | **PASS** — 34.85 % vs greedy 97.1 % (2,000 orders) |
| Payment UNKNOWN handled (Level 2) | **PASS** — hold kept, lookup → cancel-fence; money == provider ledger |
| Hot-SKU sharding with measured gain (Level 3) | **1.84×** throughput (600 → 1,104 reservations/s) |
| Allocation explanation API (Level 3) | `GET /orders/{id}/allocation/explain` |

## Architecture

```mermaid
flowchart LR
    C[Shoppers / harness<br/>retry same Idempotency-Key<br/>on the other replica] --> A1 & A2
    subgraph A1[app1 replica]
      API1[api.py] --> S1[saga.py] --> I1[inventory.py] --> AL1[allocator.py]
      W1[expiry sweeper + saga worker]
    end
    subgraph A2[app2 replica]
      API2[api.py] --> S2[saga.py] --> I2[inventory.py] --> AL2[allocator.py]
      W2[expiry sweeper + saga worker]
    end
    A1 & A2 --> PG[(PostgreSQL 16<br/>stock · reservations · orders = saga<br/>idempotency_keys · shipments · saga_log)]
    A1 & A2 --> PAY[Payment provider<br/>mock: 15% decline, 5% timeout]
```

Checkout saga (persisted in `orders.status`; every arrow is a compare-and-set on `(status, lease_owner)`):

```mermaid
stateDiagram-v2
    [*] --> PENDING_PAYMENT: hold ACTIVE→CHECKOUT (same txn)
    PENDING_PAYMENT --> PAID: captured
    PENDING_PAYMENT --> PAYMENT_DECLINED: declined / release hold
    PENDING_PAYMENT --> PAYMENT_UNKNOWN: timeout or 5xx / KEEP hold
    PAYMENT_UNKNOWN --> PAID: lookup or cancel says captured
    PAYMENT_UNKNOWN --> PAYMENT_DECLINED: declined / release
    PAYMENT_UNKNOWN --> PAYMENT_FAILED: cancel-by-key fenced it / release
    PAID --> CONFIRMED: reserved→sold + shipments (same txn)
    PAID --> PAID: retry
    PAID --> ALLOCATION_FAILED: permanent error
    ALLOCATION_FAILED --> REFUNDED: refund + release
    CONFIRMED --> [*]
    PAYMENT_DECLINED --> [*]
    PAYMENT_FAILED --> [*]
    REFUNDED --> [*]
```

* **Zero oversell without a global lock** — one conditional `UPDATE … WHERE free >= q` per stock row, optimistic
  re-planning on conflict, rows locked in primary-key order (deadlock-free), `CHECK` constraints as a backstop.
* **Expiry without an API call** — every replica sweeps expired holds with `FOR UPDATE SKIP LOCKED`.
* **Checkout saga** persisted in `orders`; each step is a compare-and-set on `(status, lease_owner)`; a dead
  driver's lease lapses and any replica resumes it. Undo is exact (decline → release; commit failure → refund + release).
* **Payment UNKNOWN** — never released, never confirmed: reconcile by lookup, then *cancel-by-key* to fence a
  charge that may still be in flight.
* **Idempotency-Key on every write** — replays get the stored bytes, concurrent replays wait for the first call,
  and a replay takes over if the first caller died.
* **Allocation** — exact iterative-deepening branch-and-bound (fewest shipments → distance → node id), bounded by
  20k expansions / 50 ms with a never-worse-than-greedy fallback.

## Tech stack (and why)

| Choice | Reason |
|---|---|
| Python 3.12, FastAPI, asyncio | Async I/O suits a workload dominated by DB and payment round trips; small, readable code. |
| PostgreSQL 16 (only datastore) | Row locks + `CHECK` constraints + `SKIP LOCKED` + transactions spanning stock, holds and saga state. No Redis/Kafka to keep consistent with it. |
| asyncpg | Fast native Postgres driver; parameterised queries only. |
| prometheus-client | `/metrics` per replica (saga transitions, conflicts, payment outcomes, open sagas). |
| pytest, pytest-asyncio, hypothesis | Integration tests against real processes; property test of the allocator vs brute force. |

## Quick start (Docker)

Prerequisites: Docker with Compose v2. Host ports 8001, 8002, 9000 and 55432 free on localhost
(override with `PAYMENT_HOST_PORT` / `POSTGRES_HOST_PORT`).

```bash
docker compose up --build            # postgres + payment-mock + app1 (:8001) + app2 (:8002)
```

Load the flash-sale dataset (5 warehouses, 200 stores, 50 SKUs, ~1,200 units) and try it:

```bash
docker compose --profile harness run --rm harness python -m harness.generate_data --load

curl -s -X POST localhost:8001/reservations \
  -H 'Idempotency-Key: demo-1' -H 'Content-Type: application/json' \
  -d '{"lines":[{"sku":"FS-001","qty":1},{"sku":"FS-002","qty":2}],"ship_to":{"lat":19.07,"lon":72.88}}'
```

### Full acceptance run (the PDF's Definition of Done, including `kill -9`)

```bash
scripts/dod_docker.sh        # compose up, start harness, SIGKILL app1 at 8 s, restart it at 38 s,
                             # wait for the recovery window, check every invariant  (~6–7 minutes)
```
Without chaos: `docker compose --profile harness run --rm harness python -m harness.run_dod`.
The report is written to `harness/out/dod_report_docker.json`. To kill a replica by hand at any time:
`docker compose kill -s SIGKILL app2` and later `docker compose start app2`.

## Running without Docker

Needs Python 3.12+ and a Postgres 16 you can reach.

```bash
python -m venv .venv && . .venv/bin/activate && pip install -r requirements-dev.txt
export DATABASE_URL=postgresql://postgres@127.0.0.1:5432/omnireserve      # database must exist
scripts/local_stack.sh start                                              # mock payment + 2 replicas
python -m harness.run_dod --kill-cmd "scripts/local_stack.sh kill 1" --revive-cmd "scripts/local_stack.sh revive 1"
```

## Tests

```bash
pytest -q                                  # 63 tests: unit + integration (needs Postgres; TEST_ADMIN_DSN)
pytest -q -m "not integration"             # 34 fast tests, no database needed
make test-docker                           # all 63 tests inside the harness container: needs only Docker
python -m harness.alloc_bench              # prints the greedy baseline vs ours; exit 1 unless strictly better
python -m harness.hot_sku_bench            # shards=1 vs shards=8 throughput
```
Integration tests start the mock provider and **two real replica processes** with shortened timers
(3 s holds). They cover every worked example in the PDF plus attacks on the design:

| Area | Tests |
|---|---|
| PDF worked examples | hold & expiry, last-unit race (×10, one per replica), decline, unknown→charged, unknown→not charged, fewest shipments, safety stock, idempotent replay (k-77), crash mid-saga |
| Trying to break it | real SIGKILL during an in-flight charge (charged exactly once), commit failure after capture (refund + release), holds of a killed replica still expire, lost-in-flight charge is fenced, checkout after expiry, key reuse with another body, 200-shopper herd on 28 units, sharded rows spill, DB refuses oversell even via raw SQL, input validation |
| Algorithm | property tests: branch-and-bound == brute force (400 instances); never more shipments than greedy; budget fallback never worse than either greedy |

## API

All writes require `Idempotency-Key` (1–128 chars). Responses to writes are stored and replayed byte-for-byte
(header `Idempotent-Replayed: true`). Same key + different body → `422 IDEMPOTENCY_KEY_REUSED`.

| Method & path | Purpose | Responses |
|---|---|---|
| `POST /reservations` | Hold a cart for `RESERVATION_TTL_SECONDS` (300) | `201` hold + chosen shipments · `409 OUT_OF_STOCK` · `503 CONTENDED` (retry same key) · `422` invalid |
| `POST /checkout` | `{reservation_id, payment_token}` **or** `{lines, ship_to, payment_token}` | `201 CONFIRMED` · `402 PAYMENT_DECLINED` · `202 PAYMENT_UNKNOWN` (stock held, poll order) · `409 OUT_OF_STOCK / RESERVATION_EXPIRED / RESERVATION_ALREADY_CHECKED_OUT` · `404` |
| `GET /orders/{id}` | Order status + full saga log | |
| `GET /orders/{id}/allocation/explain` | Why these nodes (plan, search stats, greedy alternative, rejected nearer nodes, safety exclusions) | |
| `GET /reservations/{id}` · `…/allocation/explain` | Hold and its explanation | |
| `GET /inventory/{sku}` | Per-node initial / safety / reserved / sold / available | |
| `GET /healthz` · `GET /readyz` · `GET /metrics` | Liveness · readiness (DB ping) · Prometheus | |

Example — checkout with the cart inline:

```bash
curl -s -X POST localhost:8002/checkout -H 'Idempotency-Key: k-77' -H 'Content-Type: application/json' \
  -d '{"lines":[{"sku":"FS-003","qty":1}],"ship_to":{"lat":12.97,"lon":77.59},"payment_token":"tok_ok"}'
```
```json
{"amount_minor":99900,"order_id":"90717461-89a7-5f0f-879c-603536e68519","reservation_id":"55f4f31e-c4a3-5e8c-8723-ead2ef0b6ef1",
 "shipments":[{"distance_m":25182,"lines":[{"qty":1,"sku":"FS-003"}],"node_id":"W3-HOSKOTE"}],"status":"CONFIRMED"}
```
Mock payment tokens: `tok_live` (random by key: 15 % decline, 5 % timeout), `tok_ok`, `tok_decline`,
`tok_timeout_charged`, `tok_timeout_uncharged`, `tok_timeout_lost`, `tok_slow_ok`.

## Configuration

Environment variables (defaults in [`.env.example`](.env.example)): hold TTL, payment timeout and grace, saga and
idempotency leases, sweep interval, allocation budget, pool sizes (Compose loads that file into both replicas). Compose database credentials come from
`POSTGRES_USER / POSTGRES_PASSWORD / POSTGRES_DB` (local-only defaults; set real ones via a `.env` file that is
never committed). Containers run as a non-root user with a read-only root filesystem.

## Project layout

```
app/          engine: api.py, saga.py, inventory.py, allocator.py, idempotency.py, payment.py, schema.sql
harness/      data generator, mock payment provider, load script, DoD runner, invariant checker, benchmarks
tests/        unit (allocator) + integration (two real replicas, SIGKILL, races)
docs/         DESIGN.md (+ 2-page PDF), RESULTS.md, COVERAGE.md (requirement matrix), evidence/
scripts/      local_stack.sh (no-Docker stack), dod_docker.sh (chaos run on Compose)
.github/      CI: lint, CVE audit, tests, allocation benchmark, image build + Trivy scan (fails on CRITICAL),
              docker compose up + all tests on the official images
```

## Known limitations

* **Throughput is bounded by one Postgres primary**, and each replica is a single Python process. On the
  2-vCPU test VM (load generator, both replicas and Postgres sharing it) the 5,000-shopper run sustained
  ~150 req/s with p95 ≈ 5.5 s; p95 is dominated by the injected 5 % payment timeouts and by CPU contention.
* **A long payment-provider outage keeps holds in CHECKOUT** until it can be reconciled — deliberate
  (correctness over availability), observable via `omni_open_sagas`.
* Nodes are chosen at reservation time; a better node freed later is not re-considered at payment.
* Distance is a stand-in for shipping cost; no carriers, cut-off times or split-line penalties.
* **Recovery window vs run length**: a hold lives 5 minutes by specification, so carts abandoned at the very end
  of a run stay reserved until 300 s later. The engine releases every hold within TTL + 1 s of its creation;
  the load script only abandons carts in the first 30 s (`--abandon-window`) so that "reserved = 0 six minutes
  after a mid-run kill" holds even on a slow machine (measured: ≤ 322 s native, 315 s Docker).
* The latency and throughput figures above come from a development sandbox that could not reach Docker Hub.
  The Compose stack, all 63 tests and the acceptance run were later repeated on the official `python:3.12-slim`
  and `postgres:16-alpine` images on a 4-vCPU CI runner (`docs/RESULTS.md` §2b).
* No authentication/authorisation — out of scope for the exercise; would sit at an API gateway.

## What I would do next with another week

1. **Re-optimise at commit**: re-run the allocator at payment time over (own holds + current free stock) and
   move holds atomically if a strictly better plan exists.
2. **Transactional outbox** (`order_confirmed` events) for WMS / notifications, published with at-least-once delivery.
3. **Adaptive sharding**: split a (sku,node) row automatically when its lock-wait metric crosses a threshold,
   and merge back after the sale.
4. **Load balancer + horizontal workers** (uvicorn workers per replica, PgBouncer) and a p99 latency SLO dashboard.
5. **Cost-based allocation**: carrier rate cards and delivery promises instead of raw distance; LP relaxation
   bound to prune larger orders.
6. **Chaos suite in CI**: Toxiproxy for DB/payment latency and partitions, not just process kills.
