"""Checkout saga: confirm reservation -> charge -> allocate (commit) -> confirm.

Persisted state machine (orders.status):

    PENDING_PAYMENT --captured--> PAID --commit--> CONFIRMED
          |   \\--declined--> PAYMENT_DECLINED      (release hold)
          |    \\-timeout/5xx-> PAYMENT_UNKNOWN       (KEEP hold, reconcile)
          |                       |--lookup/cancel=captured--> PAID
          |                       |--declined-->  PAYMENT_DECLINED (release)
          |                       \\--cancelled--> PAYMENT_FAILED   (release)
    PAID --commit raised--> ALLOCATION_FAILED --refund--> REFUNDED (release)

Undo is exact: each failure compensates only the steps that completed
before it (a decline releases the hold but there is nothing to refund; an
allocation failure refunds AND releases).

Crash recovery: the order row is written BEFORE each external call
(write-ahead), and the driver holds a lease (lease_owner, lease_until).
If the process dies, the lease lapses and the saga worker on any replica
claims the order (SELECT ... FOR UPDATE SKIP LOCKED) and calls drive()
again from the persisted status. Re-sending a charge is safe because the
provider is idempotent on order_id. Every transition is a compare-and-set
on (status, lease_owner), so two drivers can never both apply a step.
"""
from __future__ import annotations

import asyncio
import logging
import uuid
from typing import Any

import asyncpg

from app import inventory, metrics
from app.config import Settings
from app.payment import PaymentClient, PayResult

TERMINAL = {"CONFIRMED", "PAYMENT_DECLINED", "PAYMENT_FAILED", "REFUNDED"}
OPEN = ("PENDING_PAYMENT", "PAYMENT_UNKNOWN", "PAID", "ALLOCATION_FAILED")
log = logging.getLogger("omnireserve.saga")


class ReservationProblem(Exception):
    def __init__(self, code: int, error: str, extra: dict[str, Any] | None = None):
        super().__init__(error)
        self.code, self.error, self.extra = code, error, extra or {}


class Saga:
    def __init__(self, pool: asyncpg.Pool, settings: Settings, payment: PaymentClient):
        self.pool, self.s, self.pay = pool, settings, payment

    # ------------------------------------------------------------------ helpers

    async def _get(self, conn, order_id: uuid.UUID) -> asyncpg.Record:
        return await conn.fetchrow(
            "SELECT *, (now() - payment_started_at) > make_interval(secs => $2) AS grace_over "
            "FROM orders WHERE order_id=$1",
            order_id, self.s.payment_grace_s,
        )

    async def _transition(self, conn, order_id, owner: str, frm: str, to: str, actor: str,
                          detail: dict | None = None, release_lease: float | None = None) -> bool:
        """Compare-and-set the status. If release_lease is given, give up ownership
        and let the worker pick the order up again after that many seconds."""
        if release_lease is None:
            ok = await conn.fetchval(
                "UPDATE orders SET status=$4, updated_at=now(), lease_until=now() + make_interval(secs => $5) "
                "WHERE order_id=$1 AND status=$2 AND lease_owner=$3 RETURNING 1",
                order_id, frm, owner, to, self.s.saga_lease_s,
            )
        else:
            ok = await conn.fetchval(
                "UPDATE orders SET status=$4, updated_at=now(), lease_owner=NULL, "
                "lease_until=now() + make_interval(secs => $5) "
                "WHERE order_id=$1 AND status=$2 AND lease_owner=$3 RETURNING 1",
                order_id, frm, owner, to, release_lease,
            )
        if ok:
            await conn.execute(
                "INSERT INTO saga_log(order_id, from_status, to_status, actor, detail) VALUES ($1,$2,$3,$4,$5)",
                order_id, frm, to, actor, detail,
            )
            metrics.SAGA_TRANSITIONS.labels(to, actor.split(":")[1] if ":" in actor else actor).inc()
        return bool(ok)

    async def _backoff(self, conn, order_id, owner: str, note: str) -> None:
        await conn.execute(
            "UPDATE orders SET lease_owner=NULL, lease_until=now() + make_interval(secs => $3), last_error=$4, "
            "updated_at=now() WHERE order_id=$1 AND lease_owner=$2",
            order_id, owner, self.s.reconcile_interval_s, note,
        )

    async def _release_and_fail(self, order, owner: str, to: str, actor: str, detail: dict) -> None:
        async with self.pool.acquire() as conn, conn.transaction():
            if await self._transition(conn, order["order_id"], owner, order["status"], to, actor, detail):
                await inventory.release(conn, [order["reservation_id"]], from_status="CHECKOUT", to_status="RELEASED")

    # ------------------------------------------------------------------ entry points

    async def start(self, order_id: uuid.UUID, reservation_id: uuid.UUID, token: str, owner: str) -> asyncpg.Record:
        """Create the order and move the hold ACTIVE -> CHECKOUT atomically, then drive.
        If the order already exists (an idempotent takeover) just drive / wait for it.

        Note: the connection is released BEFORE drive() runs. Holding one pooled
        connection while drive() acquires another deadlocks the pool under load."""
        async with self.pool.acquire() as conn:
            existing = await conn.fetchrow("SELECT order_id FROM orders WHERE order_id=$1", order_id)
            created = False
            if existing is None:
                created = await self._create(conn, order_id, reservation_id, token, owner)
        if created:
            return await self.drive(order_id, owner)
        return await self._join_existing(order_id, owner)

    async def _create(self, conn, order_id: uuid.UUID, reservation_id: uuid.UUID, token: str, owner: str) -> bool:
        """One transaction: lock the hold, validate it, insert the order, flip the hold to CHECKOUT.
        Returns False if a concurrent driver of this SAME order created it first (caller joins it)."""
        async with conn.transaction():
            res = await conn.fetchrow(
                "SELECT status, order_id, expires_at > now() AS live FROM reservations "
                "WHERE reservation_id=$1 FOR UPDATE",
                reservation_id,
            )
            if res is None:
                raise ReservationProblem(404, "RESERVATION_NOT_FOUND")
            if res["status"] != "ACTIVE":
                if res["order_id"] == order_id:
                    return False
                if res["order_id"] is not None:
                    raise ReservationProblem(409, "RESERVATION_ALREADY_CHECKED_OUT", {"order_id": str(res["order_id"])})
                raise ReservationProblem(409, "RESERVATION_EXPIRED")
            if not res["live"]:
                raise ReservationProblem(409, "RESERVATION_EXPIRED")
            amount = await conn.fetchval(
                "SELECT COALESCE(SUM(l.qty * k.price_minor), 0)::bigint FROM reservation_lines l "
                "JOIN skus k USING (sku) WHERE l.reservation_id=$1",
                reservation_id,
            )
            await conn.execute(
                "INSERT INTO orders(order_id, reservation_id, status, amount_minor, payment_token, "
                "lease_owner, lease_until) VALUES ($1,$2,'PENDING_PAYMENT',$3,$4,$5, "
                "now() + make_interval(secs => $6))",
                order_id, reservation_id, amount, token, owner, self.s.saga_lease_s,
            )
            await conn.execute(
                "UPDATE reservations SET status='CHECKOUT', order_id=$2 WHERE reservation_id=$1",
                reservation_id, order_id,
            )
            await conn.execute(
                "INSERT INTO saga_log(order_id, from_status, to_status, actor, detail) "
                "VALUES ($1, NULL, 'PENDING_PAYMENT', $2, $3)",
                order_id, owner, {"reservation_id": str(reservation_id), "amount_minor": amount},
            )
        return True

    async def _join_existing(self, order_id: uuid.UUID, owner: str) -> asyncpg.Record:
        """A replay found the order already created: claim it if nobody owns it,
        otherwise wait until it reaches a reportable state."""
        loop = asyncio.get_running_loop()
        deadline = loop.time() + self.s.saga_lease_s + 10
        while True:
            async with self.pool.acquire() as conn:
                order = await self._get(conn, order_id)
                if order["status"] in TERMINAL or order["status"] == "PAYMENT_UNKNOWN":
                    return order
                claimed = await conn.fetchval(
                    "UPDATE orders SET lease_owner=$2, lease_until=now() + make_interval(secs => $3) "
                    "WHERE order_id=$1 AND lease_until < now() RETURNING 1",
                    order_id, owner, self.s.saga_lease_s,
                )
            if claimed:
                return await self.drive(order_id, owner)
            if loop.time() > deadline:
                return order
            await asyncio.sleep(0.2)

    async def drive(self, order_id: uuid.UUID, owner: str) -> asyncpg.Record:
        """Advance the saga as far as it can go right now. Returns the latest order row."""
        while True:
            async with self.pool.acquire() as conn:
                order = await self._get(conn, order_id)
            if order["lease_owner"] != owner or order["status"] in TERMINAL:
                return order
            status = order["status"]
            if status == "PENDING_PAYMENT":
                await self._step_charge(order, owner)
            elif status == "PAYMENT_UNKNOWN":
                if not await self._step_reconcile(order, owner):
                    async with self.pool.acquire() as conn:
                        return await self._get(conn, order_id)
            elif status == "PAID":
                await self._step_commit(order, owner)
            elif status == "ALLOCATION_FAILED":
                if not await self._step_refund(order, owner):
                    async with self.pool.acquire() as conn:
                        return await self._get(conn, order_id)
            else:  # pragma: no cover - CHECK constraint makes this unreachable
                raise RuntimeError(f"unknown status {status}")

    # ------------------------------------------------------------------ steps

    async def _step_charge(self, order, owner: str) -> None:
        oid = order["order_id"]
        async with self.pool.acquire() as conn:
            # Write-ahead: record that a charge is about to be sent BEFORE sending it.
            ok = await conn.fetchval(
                "UPDATE orders SET payment_started_at = COALESCE(payment_started_at, now()), "
                "payment_attempts = payment_attempts + 1, lease_until = now() + make_interval(secs => $3), "
                "updated_at=now() WHERE order_id=$1 AND lease_owner=$2 AND status='PENDING_PAYMENT' RETURNING 1",
                oid, owner, self.s.saga_lease_s,
            )
        if not ok:
            return
        result = await self.pay.charge(str(oid), order["amount_minor"], order["payment_token"])
        if result is PayResult.CAPTURED:
            async with self.pool.acquire() as conn, conn.transaction():
                await self._transition(conn, oid, owner, "PENDING_PAYMENT", "PAID", owner, {"payment": "captured"})
        elif result is PayResult.DECLINED:
            await self._release_and_fail(order, owner, "PAYMENT_DECLINED", owner, {"payment": "declined"})
        elif result is PayResult.CANCELLED:
            await self._release_and_fail(order, owner, "PAYMENT_FAILED", owner, {"payment": "cancelled"})
        else:
            # Timeout / transport error: the card may or may not be charged.
            # Do NOT release stock and do NOT confirm. Hand over to reconciliation.
            async with self.pool.acquire() as conn, conn.transaction():
                await self._transition(conn, oid, owner, "PENDING_PAYMENT", "PAYMENT_UNKNOWN", owner,
                                       {"payment": result.value}, release_lease=self.s.reconcile_interval_s)

    async def _step_reconcile(self, order, owner: str) -> bool:
        """Resolve an UNKNOWN payment. Returns False if it is still unresolved (backed off)."""
        oid, key = order["order_id"], str(order["order_id"])
        result = await self.pay.lookup(key)
        fenced = False
        if result in (PayResult.NOT_FOUND, PayResult.UNKNOWN) and order["grace_over"]:
            # The original charge may still be in flight. Cancel-by-key fences it:
            # afterwards the provider either has a capture (keep it) or never will.
            result = await self.pay.cancel(key)
            fenced = True
        if result is PayResult.CAPTURED:
            async with self.pool.acquire() as conn, conn.transaction():
                await self._transition(conn, oid, owner, "PAYMENT_UNKNOWN", "PAID", owner,
                                       {"reconciled": "captured", "fenced": fenced})
            return True
        if result is PayResult.DECLINED:
            await self._release_and_fail(order, owner, "PAYMENT_DECLINED", owner, {"reconciled": "declined"})
            return True
        if result is PayResult.CANCELLED:
            await self._release_and_fail(order, owner, "PAYMENT_FAILED", owner, {"reconciled": "cancelled"})
            return True
        async with self.pool.acquire() as conn:
            await self._backoff(conn, oid, owner, f"reconcile: {result.value}")
        return False

    async def _step_commit(self, order, owner: str) -> None:
        oid = order["order_id"]
        try:
            async with self.pool.acquire() as conn, conn.transaction():
                if await self._transition(conn, oid, owner, "PAID", "CONFIRMED", owner, {"allocation": "committed"}):
                    await inventory.commit_sold(conn, order["reservation_id"], oid)
        except (asyncpg.DeadlockDetectedError, asyncpg.SerializationError,
                asyncpg.LockNotAvailableError, asyncpg.ConnectionDoesNotExistError) as exc:
            # Transient: the payment is captured and the hold is intact, so do NOT compensate.
            # Stay PAID and let the next tick (any replica) retry the commit.
            async with self.pool.acquire() as conn:
                await self._backoff(conn, oid, owner, f"commit retry: {type(exc).__name__}")
        except (asyncpg.PostgresError, RuntimeError) as exc:
            async with self.pool.acquire() as conn, conn.transaction():
                await self._transition(conn, oid, owner, "PAID", "ALLOCATION_FAILED", owner, {"error": str(exc)[:500]})

    async def _step_refund(self, order, owner: str) -> bool:
        result = await self.pay.refund(str(order["order_id"]))
        if result in (PayResult.REFUNDED, PayResult.CANCELLED, PayResult.DECLINED, PayResult.NOT_FOUND):
            await self._release_and_fail(order, owner, "REFUNDED", owner, {"refund": result.value})
            return True
        async with self.pool.acquire() as conn:
            await self._backoff(conn, order["order_id"], owner, f"refund: {result.value}")
        return False

    # ------------------------------------------------------------------ worker

    async def resume_due(self, replica_id: str, limit: int = 50) -> int:
        """Claim orders whose lease lapsed (crashed driver, or UNKNOWN back-off due)
        and drive them. Called every tick by every replica."""
        async with self.pool.acquire() as conn:
            open_count = await conn.fetchval(
                "SELECT count(*) FROM orders WHERE status = ANY($1::text[])", list(OPEN))
            metrics.OPEN_SAGAS.set(open_count)
            if not open_count:
                return 0
            owner = f"{replica_id}:worker:{uuid.uuid4().hex[:8]}"
            rows = await conn.fetch(
                """
                UPDATE orders SET lease_owner=$1, lease_until = now() + make_interval(secs => $2)
                WHERE order_id IN (
                    SELECT order_id FROM orders
                    WHERE status = ANY($3::text[]) AND lease_until < now()
                    ORDER BY lease_until LIMIT $4 FOR UPDATE SKIP LOCKED)
                RETURNING order_id, status
                """,
                owner, self.s.saga_lease_s, list(OPEN), limit,
            )
        for r in rows:
            metrics.SAGA_RESUMED.labels(r["status"]).inc()
        results = await asyncio.gather(*(self.drive(r["order_id"], owner) for r in rows), return_exceptions=True)
        for r, res in zip(rows, results, strict=True):
            if isinstance(res, BaseException):
                # The lease simply lapses and another tick (on any replica) retries the saga.
                log.error("saga %s failed while resuming from %s: %r", r["order_id"], r["status"], res)
        return len(rows)
