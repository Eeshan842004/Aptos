"""Idempotency-Key handling for every write endpoint.

Semantics
---------
* First request with (scope, key): inserts an IN_PROGRESS row holding a lease,
  runs the handler, stores (status code, body) and marks it COMPLETED.
* Replay after completion: returns the stored response byte-for-byte.
* Replay while the first call is still running (on any replica): waits,
  polling the row, and returns the first call's result when it lands.
* Replay after the first caller died (kill -9): its lease expires; the
  replay takes the lease over with a compare-and-set and re-runs the
  handler. This is safe because handlers are themselves idempotent: they
  derive resource ids from the key (uuid5) and resume persisted state.
* Same key with a different body: 422, the key is bound to its first request.
* Handler crashes (5xx): the row is deleted so the client may retry.

The unique primary key on (scope, idem_key) is what makes "only one owner"
true across replicas; no in-memory locking is involved.
"""
from __future__ import annotations

import asyncio
import hashlib
import json
import uuid
from typing import Awaitable, Callable

import asyncpg

from app import metrics
from app.config import Settings

NAMESPACE = uuid.UUID("6f2b1c1e-4a51-4d3e-9a7b-0c8d2f1e9b11")

Handler = Callable[[], Awaitable[tuple[int, dict]]]


def serialize(body: dict) -> str:
    """Canonical JSON text. The SAME string is returned to the first caller and
    stored for replays, so a replay is byte-for-byte identical."""
    return json.dumps(body, sort_keys=True, separators=(",", ":"), ensure_ascii=False, default=str)


def request_hash(method: str, path: str, body: dict) -> str:
    canonical = json.dumps(body, sort_keys=True, separators=(",", ":"), default=str)
    return hashlib.sha256(f"{method} {path}\n{canonical}".encode()).hexdigest()


def derive_id(kind: str, key: str) -> uuid.UUID:
    """Deterministic resource id from an idempotency key: a takeover re-run
    addresses the same reservation / order as the original call."""
    return uuid.uuid5(NAMESPACE, f"{kind}:{key}")


class KeyReused(Exception):
    pass


class StillRunning(Exception):
    pass


async def run(pool: asyncpg.Pool, settings: Settings, scope: str, key: str, req_hash: str,
              handler: Handler) -> tuple[int, str, bool]:
    """Returns (status_code, json_text, replayed)."""
    token = uuid.uuid4().hex
    loop = asyncio.get_running_loop()
    give_up_at = loop.time() + settings.idem_wait_s
    delay = 0.02
    while True:
        async with pool.acquire() as conn:
            inserted = await conn.fetchval(
                """
                INSERT INTO idempotency_keys(scope, idem_key, request_hash, status, lease_token, lease_until)
                VALUES ($1, $2, $3, 'IN_PROGRESS', $4, now() + make_interval(secs => $5))
                ON CONFLICT (scope, idem_key) DO NOTHING
                RETURNING 1
                """,
                scope, key, req_hash, token, settings.idem_lease_s,
            )
            if inserted:
                break
            row = await conn.fetchrow(
                "SELECT request_hash, status, response_code, response_body, lease_until < now() AS expired "
                "FROM idempotency_keys WHERE scope=$1 AND idem_key=$2",
                scope, key,
            )
            if row is None:          # deleted after a failed attempt; try to insert again
                continue
            if row["request_hash"] != req_hash:
                raise KeyReused()
            if row["status"] == "COMPLETED":
                metrics.IDEMPOTENT_REPLAYS.labels("completed").inc()
                return row["response_code"], row["response_body"], True
            if row["expired"]:
                took = await conn.fetchval(
                    "UPDATE idempotency_keys SET lease_token=$3, lease_until = now() + make_interval(secs => $4) "
                    "WHERE scope=$1 AND idem_key=$2 AND status='IN_PROGRESS' AND lease_until < now() RETURNING 1",
                    scope, key, token, settings.idem_lease_s,
                )
                if took:
                    metrics.IDEMPOTENT_REPLAYS.labels("takeover").inc()
                    break
        if loop.time() > give_up_at:
            raise StillRunning()
        metrics.IDEMPOTENT_REPLAYS.labels("waited").inc()
        await asyncio.sleep(delay)
        delay = min(delay * 1.5, 0.25)

    # We own the key.
    try:
        code, body = await handler()
    except BaseException:
        async with pool.acquire() as conn:
            await conn.execute(
                "DELETE FROM idempotency_keys WHERE scope=$1 AND idem_key=$2 AND lease_token=$3 AND status='IN_PROGRESS'",
                scope, key, token,
            )
        raise
    if code >= 500:  # do not cache server-side failures; the client should retry
        async with pool.acquire() as conn:
            await conn.execute(
                "DELETE FROM idempotency_keys WHERE scope=$1 AND idem_key=$2 AND lease_token=$3 AND status='IN_PROGRESS'",
                scope, key, token,
            )
        return code, serialize(body), False
    text = serialize(body)
    async with pool.acquire() as conn:
        stored = await conn.fetchval(
            "UPDATE idempotency_keys SET status='COMPLETED', response_code=$4, response_body=$5, completed_at=now(), "
            "lease_until=NULL WHERE scope=$1 AND idem_key=$2 AND lease_token=$3 AND status='IN_PROGRESS' RETURNING 1",
            scope, key, token, code, text,
        )
    if not stored:
        # Our lease lapsed and another replica took the key over. Its stored answer is
        # the canonical one; wait for it so every caller sees the same bytes.
        deadline = loop.time() + settings.idem_wait_s
        while loop.time() < deadline:
            async with pool.acquire() as conn:
                row = await conn.fetchrow(
                    "SELECT response_code, response_body FROM idempotency_keys "
                    "WHERE scope=$1 AND idem_key=$2 AND status='COMPLETED'", scope, key)
            if row:
                return row["response_code"], row["response_body"], True
            await asyncio.sleep(0.1)
    return code, text, False


async def purge_old(pool: asyncpg.Pool, retention_h: float) -> int:
    async with pool.acquire() as conn:
        res = await conn.execute(
            "DELETE FROM idempotency_keys WHERE status='COMPLETED' AND created_at < now() - make_interval(hours => $1)",
            int(retention_h),
        )
    return int(res.split()[-1])
