"""Runtime configuration, read once from environment variables.

Every knob has a production default; tests and the harness shorten the
timers (e.g. RESERVATION_TTL_SECONDS) to keep runs fast.
"""
from __future__ import annotations

import os
import socket
from dataclasses import dataclass


def _env_float(name: str, default: float) -> float:
    return float(os.environ.get(name, default))


def _env_int(name: str, default: int) -> int:
    return int(os.environ.get(name, default))


@dataclass(frozen=True)
class Settings:
    database_url: str
    replica_id: str
    payment_url: str
    reservation_ttl_s: float      # how long a cart hold lives (spec: 5 minutes)
    payment_timeout_s: float      # client-side timeout -> outcome UNKNOWN
    payment_grace_s: float        # wait this long for an in-flight charge before fencing it
    saga_lease_s: float           # how long a saga driver owns an order before others may resume it
    reconcile_interval_s: float   # back-off between reconciliation attempts for UNKNOWN payments
    idem_lease_s: float           # lease on an IN_PROGRESS idempotency record
    idem_wait_s: float            # how long a concurrent replay waits for the first call
    idem_retention_h: float       # completed keys are purged after this
    sweep_interval_s: float       # expiry sweeper / saga worker tick
    alloc_time_limit_ms: float    # allocation search time budget
    alloc_max_expansions: int     # allocation search node budget
    reserve_max_attempts: int     # optimistic retries when a stock row changed under us
    db_pool_min: int
    db_pool_max: int


def load_settings() -> Settings:
    return Settings(
        database_url=os.environ.get("DATABASE_URL", "postgresql://postgres:postgres@localhost:5432/omnireserve"),
        replica_id=os.environ.get("REPLICA_ID", socket.gethostname()),
        payment_url=os.environ.get("PAYMENT_URL", "http://localhost:9000"),
        reservation_ttl_s=_env_float("RESERVATION_TTL_SECONDS", 300),
        payment_timeout_s=_env_float("PAYMENT_TIMEOUT_SECONDS", 2.0),
        payment_grace_s=_env_float("PAYMENT_GRACE_SECONDS", 15.0),
        saga_lease_s=_env_float("SAGA_LEASE_SECONDS", 15.0),
        reconcile_interval_s=_env_float("RECONCILE_INTERVAL_SECONDS", 3.0),
        idem_lease_s=_env_float("IDEMPOTENCY_LEASE_SECONDS", 30.0),
        idem_wait_s=_env_float("IDEMPOTENCY_WAIT_SECONDS", 40.0),
        idem_retention_h=_env_float("IDEMPOTENCY_RETENTION_HOURS", 24.0),
        sweep_interval_s=_env_float("SWEEP_INTERVAL_SECONDS", 1.0),
        alloc_time_limit_ms=_env_float("ALLOC_TIME_LIMIT_MS", 50.0),
        alloc_max_expansions=_env_int("ALLOC_MAX_EXPANSIONS", 20000),
        reserve_max_attempts=_env_int("RESERVE_MAX_ATTEMPTS", 8),
        db_pool_min=_env_int("DB_POOL_MIN", 5),
        db_pool_max=_env_int("DB_POOL_MAX", 30),
    )
