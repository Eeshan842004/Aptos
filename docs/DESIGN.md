# OmniReserve: Design (P1, Inventory Reservation & Allocation)

I built OmniReserve to hold stock for five minutes, survive uncertain payments and replica crashes, and fulfil orders with the fewest nodes before minimising distance.

## 1. The hard core (what makes this problem hard)

- **Oversell:** both replicas can read the last unit; a local mutex cannot coordinate replicas.
- **Payment `UNKNOWN`:** a timeout does not reveal whether the customer was charged.
- **Allocation:** multi-cover is combinatorial; nearest-per-line can choose W1 + S7 when W2 alone fulfils the cart.
- **Crash recovery:** `kill -9` can interrupt checkout between a provider effect and its database commit.

## 2. Assumptions

- Opening stock is fixed; `ACTIVE` holds expire after 300 s.
- Orders are all-or-nothing, but a SKU line may split across nodes; one node is one shipment.
- Distance is Haversine (great-circle) to the customer.
- Safety stock is never sold online.
- Provider supports idempotent charge, lookup, cancel-by-key and refunds.
- PostgreSQL timestamps govern expiry/leases; both workers tick every 1 s.

## 3. Component diagram

```
Clients (retry the same Idempotency-Key) -> app1 or app2

app1 replica: api.py -> idempotency.py (POST writes)
              api.py -> inventory.py -> allocator.py (reservation)
              api.py -> saga.py -> payment.py -> payment provider (checkout)
              expiry sweeper + saga worker (1 s)

app2 replica: same modules and workers as app1

app1 + app2 -> PostgreSQL 16 (only datastore): stock, reservations,
              reservation_lines, orders, idempotency_keys, shipments, saga_log,
              nodes, skus

harness/ is separate from the service.
```

`main.py` starts workers; `api.py` is HTTP; `inventory.py` manages holds; `allocator.py` plans; `saga.py` persists checkout; `idempotency.py` replays writes; `payment.py` wraps the provider. `db.py`, `models.py` and `config.py` handle the pool, validation and defaults. `harness/` supplies test data, mock payments, load/chaos, checks and benchmarks.

## 4. Data model

| Table | Purpose / guard |
|---|---|
| `nodes`, `skus` | Node type and coordinates; SKU price. |
| `stock(sku,node_id,shard)` | Quantity columns; CHECKs cap `reserved + sold` at `initial_qty` and `GREATEST(initial_qty - safety_qty, 0)`. |
| `reservations`, `reservation_lines` | Holds, expiry and shard allocations. States: `ACTIVE`, `CHECKOUT`, `CONSUMED`, `RELEASED`, `EXPIRED`. |
| `orders` | **The persisted saga state**: status, payment data and lease. States: `PENDING_PAYMENT`, `PAYMENT_UNKNOWN`, `PAID`, `CONFIRMED`, `PAYMENT_DECLINED`, `PAYMENT_FAILED`, `ALLOCATION_FAILED`, `REFUNDED`. |
| `idempotency_keys` | PK `(scope, idem_key)`, request hash, lease and stored response. |
| `shipments`, `saga_log` | Fulfilment rows and saga history; each node forms one shipment. |

I derive `available` as `initial - reserved - sold` (online free also subtracts safety) to avoid drift.

## 5. Consistency model (how data stays correct)

**Inventory.** I chose unlocked snapshot planning plus conditional row updates because PostgreSQL rechecks `online_free >= q` after row-lock waits: one last-unit racer wins; the loser rolls back and replans. I rejected global `SERIALIZABLE`, Redis locks and candidate-wide `SELECT ... FOR UPDATE` because a per-row predicate is sufficient. Updates lock in SKU/node order; shard spills ascend; failed probes roll back to savepoints; deadlocks retry. After 8 attempts, return `503 CONTENDED` (retry with the same key); CHECKs backstop safety.

**Saga.** I chose `orders` as durable workflow state so either replica can resume. The order and `ACTIVE -> CHECKOUT` commit before payment; transitions compare-and-set `(status, lease_owner)`. A 15 s lease permits takeover. Charge uses `order_id` as provider key; timeout is 2 s. `UNKNOWN` keeps the hold; lookup retries every 3 s, and unresolved `NOT_FOUND`/`UNKNOWN` after the 15 s grace is cancel-fenced.

**Idempotency.** The `(scope, key)` primary key elects one owner. Duplicates wait up to 40 s, then get `409 REQUEST_IN_PROGRESS`; completed replays return the stored response. After owner death, a replay takes over after the 30 s lease using deterministic UUID5 IDs. Body mismatch returns `422`; retention is 24 h. Confirmed/declined/unknown map to `201`/`402`/`202`; out-of-stock/expiry to `409`.

## 6. Failure modes and how each is handled

| Failure | What happens | Why it is safe |
|---|---|---|
| Last-unit race | Conditional update wins; loser gets `409` or `503`. | Predicate recheck and CHECKs prevent oversell. |
| Abandoned cart (no API call) | Sweeper releases expired `ACTIVE` holds with `SKIP LOCKED`. | Status guard prevents double release; skips `CHECKOUT`. |
| Checkout vs expiry | Row lock selects `ACTIVE -> CHECKOUT` or `EXPIRED`. | One transition wins. |
| Payment declined | Record `PAYMENT_DECLINED`; release; return `402`. | No capture to refund. |
| Payment timeout / 5xx | Mark `PAYMENT_UNKNOWN`, return `202`, retain `CHECKOUT`; lookup, then cancel-fence if unresolved after grace. | Release only after a definitive non-capture. |
| Replica dies during charge | Worker takes over after lease expiry; retries with `order_id`. | Provider key prevents repeat capture. |
| Client retries after owner dies | Same key takes over after 30 s using UUID5 IDs. | DB key elects one owner; replies match. |
| Commit fails after capture | Transient retries from `PAID`; permanent -> `ALLOCATION_FAILED`, refund + release. | No transient refund; permanent failure is compensated. |
| Provider stays down | Keep the hold; back off reconciliation. | Unknown payment must not release stock. |

Evidence: 63 tests, 500/500 identical replays, 20/20 final checks. Native `reserved = 0` was reached 322.3 s after recorded SIGKILL. Docker JSON omits the kill event: 341.1 s is from load start, so the bound is at most 341 s after the kill. That run used stand-in images; a later run on official images reached 0 at 314.7 s after a measured SIGKILL.

## 7. Allocation algorithm (fewest shipments, then distance)

I chose iterative deepening by shipment count, then branch-and-bound on Haversine distance. It starts at a lower bound, branches on the SKU with fewest suppliers and prunes by coverage/distance. The first feasible `k` proves minimum shipments; distance is exact within `k`. Budget: 20,000 expansions or 50 ms (checked every 256 expansions). On exhaustion, return the best partial-exact, set-cover or nearest-per-line plan, no worse than either greedy baseline; mark optimality unproven. All 2,000 orders were proven optimal: 34.85% split vs 97.1%; p95 0.699 ms.

## 8. Trade-offs

- **PostgreSQL only:** one transactional truth; the cost is a single-primary ceiling. Eight-way hot-SKU sharding measured 1.84x (600 to 1,104 reservations/s); the 2.13x pre-fix version risked a deadlock that could refund a paid order; I kept the safe fix. Savepoints cost work but release failed-probe locks.
- **Choose nodes at reservation:** holds stay attributable to stock rows; the cost is no re-optimisation after payment.
- **Optimistic planning:** no locks while the allocator thinks; the cost is wasted work and possible `503` under contention. I fixed a connection-pool deadlock by releasing the connection before `Saga.drive()` acquires another.

## 9. Left out on purpose

I left out authentication (gateway concern), carrier pricing (distance proxy), stock receipts (fixed-stock assumption), post-payment re-optimisation (atomic hold migration needed), a load balancer (replicas directly addressable), and a warehouse outbox (no consumer).
