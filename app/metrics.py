"""Prometheus metrics, exposed at GET /metrics on each replica."""
from prometheus_client import Counter, Gauge, Histogram

RESERVATIONS = Counter("omni_reservations_total", "Reservation lifecycle events", ["event"])
RESERVE_CONFLICTS = Counter("omni_reserve_conflicts_total", "Optimistic stock conflicts that forced a re-plan")
CHECKOUTS = Counter("omni_checkout_results_total", "Checkout HTTP outcomes", ["status"])
SAGA_TRANSITIONS = Counter("omni_saga_transitions_total", "Saga state transitions", ["to_status", "actor"])
SAGA_RESUMED = Counter("omni_saga_resumed_total", "Sagas resumed by the background worker", ["from_status"])
PAYMENT_CALLS = Counter("omni_payment_calls_total", "Calls to the payment provider", ["op", "result"])
IDEMPOTENT_REPLAYS = Counter("omni_idempotent_replays_total", "Requests answered from the idempotency store", ["kind"])
ALLOC_SECONDS = Histogram("omni_allocation_seconds", "Allocation search time",
                          buckets=(0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1))
ALLOC_SHIPMENTS = Histogram("omni_allocation_shipments", "Shipments per reservation", buckets=(1, 2, 3, 4, 5, 8))
OPEN_SAGAS = Gauge("omni_open_sagas", "Non-terminal orders seen by the last worker tick")
