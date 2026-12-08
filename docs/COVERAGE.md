# Requirement coverage matrix (P1)

Every requirement, worked example and Definition-of-Done item from the P1 problem statement, with where it is implemented and the evidence that it works.

## Requirements
| Requirement (PDF) | Implementation | Test / evidence | Result |
|---|---|---|---|
| `POST /reservations` holds a cart for 5 min | `api.create_reservation` → `inventory.reserve`; `RESERVATION_TTL_SECONDS=300` | `test_hold_and_expiry_without_any_api_call` | PASS |
| Expired holds return to stock with no API call | `inventory.sweep_expired` loop on every replica (`main.py`), `SKIP LOCKED` | same test; `test_abandoned_reservations_from_a_dead_replica_still_expire`; DoD: 66–70 EXPIRED holds released | PASS |
| Checkout: confirm → charge → allocate → confirm | `saga.start` / `drive` / `_step_*` | `test_payment_*`, DoD runs | PASS |
| Mock payment: 15% decline, 5% timeout with unknown result | `harness/mock_payment.py` | DoD: 118 × 402, 34 × 202 out of 725 orders | PASS |
| Every failure undoes exactly what was done before it | `_release_and_fail` (decline / cancelled), `_step_refund` (after capture) | `test_payment_declined_releases_and_allocates_nothing`, `test_commit_failure_after_capture_refunds_and_releases`; money check in invariant checker | PASS |
| Fewest shipments first, then shortest distance | `allocator.allocate` | `test_pdf_fewest_shipments…`, property test vs brute force, `alloc_bench` | PASS |
| Safety stock unusable online | `_ONLINE_FREE` predicate + `stock_respects_safety` CHECK | `test_safety_stock_is_never_used_online`, `test_database_refuses_oversell…`, checker | PASS |
| Idempotency-Key on every write | `IdemHeader` (required) + `idempotency.run` on both POST routes | `test_every_write_requires_an_idempotency_key` | PASS |
| Replay returns the original result, even while the first call runs | IN_PROGRESS lease + polling + takeover | `test_idempotent_replay_while_first_call_is_running` (10 concurrent copies, 1 charge) | PASS |
| Two replicas; one killed with `kill -9` during checkout | stateless replicas, leases, worker | `test_real_kill9_during_charge_resumes_and_charges_once`; native and Docker DoD with SIGKILL | PASS |

## Hard core
| Hard core item | Implementation | Evidence | Result |
|---|---|---|---|
| Zero oversell across replicas with no global lock | per-row conditional UPDATE, PK-ordered locking, CHECK constraints | last-unit race ×10, 200-shopper herd, DoD 373/373 pairs | PASS |
| Represent and resolve payment "unknown" | `PAYMENT_UNKNOWN` state, lookup, then cancel-by-key fence | `test_payment_unknown_*`, `test_payment_lost_in_flight_is_fenced…` | PASS |
| Set-cover allocation that beats greedy, with a stated cost | iterative deepening B&B, 20k expansions / 50 ms bound | 34.85% vs 97.1% split rate; p95 0.70 ms | PASS |
| Saga recovery: what is persisted, who resumes | `orders` row + lease; `Saga.resume_due` on every replica | `test_crash_after_payment_before_allocation…`, DESIGN §5 | PASS |

## Completion levels
| Level | Item | Evidence | Result |
|---|---|---|---|
| L1 | Reserve with expiry, zero oversell on two replicas | see above | PASS |
| L1 | Checkout saga with undo on decline | see above | PASS |
| L1 | Idempotency keys on every write | see above | PASS |
| L2 | Correct handling of payment "unknown" | see above; money == provider ledger in both DoD runs | PASS |
| L2 | Allocation beats greedy on the split-shipment set | `harness/alloc_bench.py`: strictly below | PASS |
| L2 | Recovers after kill -9 with no leaked reservations | DoD quiescent checks: 0 holds, 0 open sagas | PASS |
| L3 | Hot-SKU handling (sharded counters) with measured gain | `harness/hot_sku_bench.py`: 1.84× | PASS |
| L3 | Allocation explanation API | `GET /orders/{id}/allocation/explain` and `/reservations/{id}/allocation/explain`; asserted in `test_fewest_shipments…` | PASS |

## Worked examples
| Worked example | Test | Result |
|---|---|---|
| Hold and expiry (10 → 7/3 → 10/0) | `test_hold_and_expiry_without_any_api_call` | PASS |
| Last-unit race: one 201, one 409, sold = 1 | `test_last_unit_race_across_two_replicas` (10 rounds) | PASS |
| Payment declined: released, no allocation, stock restored | `test_payment_declined_releases_and_allocates_nothing` | PASS |
| Payment unknown: hold, reconcile; charged → allocate, not charged → release | `test_payment_unknown_charged…`, `…_not_charged…` | PASS |
| Fewest shipments (W2, not W1 + S7) | `test_fewest_shipments_beats_nearest_per_line`, `test_pdf_fewest_shipments…` | PASS |
| Safety stock (S7 3 units, safety 2) | `test_safety_stock_is_never_used_online` | PASS |
| Idempotent replay of k-77 before the first call finishes | `test_idempotent_replay_while_first_call_is_running` | PASS |
| Crash mid-saga after payment, before allocation | `test_crash_after_payment_before_allocation…` (builds the post-crash state directly) and the real SIGKILL-during-charge test | PASS |

## Definition of Done
| DoD item | Evidence | Result |
|---|---|---|
| 5,000 concurrent checkouts, 50 SKUs, ~1,200 units; invariant per SKU/node | `docs/evidence/dod_report_*.json` | PASS |
| No node below safety stock; no allocation without stock | checker: safety, conservation, shipments == reserved lines | PASS |
| 500 random idempotency replays: identical, no new orders | 500/500; orders 725 → 725 (native), 722 → 722 (Docker) | PASS |
| Replica killed mid-run; after 6 min reserved = 0 and invariant holds | native ≤ 322 s, Docker 315 s after the kill (RESULTS §1, §2b; see §2 on the bound) | PASS |
| Split-shipment rate at or below greedy (Level 2: strictly) | 34.85% < 97.1% | PASS |

## Common rules and deliverables
| Rule / deliverable | Where | Status |
|---|---|---|
| Design doc, 1–2 pages | `docs/DESIGN.md` + `docs/DESIGN.pdf` (2 pages) | Done; written by the candidate |
| Code with tests for the hard core | `app/`, `tests/` (63 tests: 34 unit/property, 29 integration) | Done |
| `docker compose up` starts everything | `docker-compose.yml`, `Dockerfile` | Done; run on the official images (RESULTS §2b) and by CI job `compose` on every push |
| README: how to run, known limits, next week | `README.md` | Done |
| Harness separate from app code | `harness/` (generator, mock provider, load, invariant checker, DoD runner, benchmarks) | Done |
| Open-source Docker images for datastores | `postgres:16-alpine` | Done |
| GitHub repo, commits at least every 2 h | git history | Partly met: the repository was set up after the code was complete, so the history does not show 2-hourly progress |
| `FullName_P1.zip` | `EeshanGupta_P1.zip` | Done |
