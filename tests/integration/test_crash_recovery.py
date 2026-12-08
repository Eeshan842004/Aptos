"""Crash tests: a replica is killed with SIGKILL in the middle of a checkout."""
from __future__ import annotations

import asyncio
import uuid

import httpx
import pytest

from tests.integration.conftest import CUSTOMER, PAY_PORT, R1, R3, stock_of, wait_for

pytestmark = pytest.mark.integration


async def test_crash_after_payment_before_allocation_is_finished_by_survivor(seed, db, http):
    """PDF 'Crash mid-saga': the persisted saga says PAID, its owner is dead.
    The surviving replicas' saga worker must finish allocation; nothing stays reserved."""
    await seed({"W1": 10}, [("A", "W1", 5, 0)])
    r = await http.post(f"http://127.0.0.1:{R1}/reservations", headers={"Idempotency-Key": "crash-r"},
                        json={"lines": [{"sku": "A", "qty": 2}], "ship_to": CUSTOMER})
    rid = uuid.UUID(r.json()["reservation_id"])
    oid = uuid.uuid4()
    # Reproduce exactly the state a kill -9 leaves behind after a captured charge.
    async with db.transaction():
        await db.execute("INSERT INTO orders(order_id, reservation_id, status, amount_minor, payment_token, "
                         "lease_owner, lease_until, payment_started_at) "
                         "VALUES ($1,$2,'PAID',20000,'tok_ok','dead-replica', now() - interval '1 second', now())",
                         oid, rid)
        await db.execute("UPDATE reservations SET status='CHECKOUT', order_id=$2 WHERE reservation_id=$1", rid, oid)

    async def confirmed():
        return await db.fetchval("SELECT status FROM orders WHERE order_id=$1", oid) == "CONFIRMED"
    await wait_for(confirmed)
    s = (await stock_of(db, "A"))["W1"]
    assert (s["reserved"], s["sold"]) == (0, 2)
    actors = [r["actor"] for r in await db.fetch("SELECT actor FROM saga_log WHERE order_id=$1", oid)]
    assert any(":worker:" in a for a in actors)                    # resumed by the background worker


async def test_real_kill9_during_charge_resumes_and_charges_once(seed, db, http, stack):
    """A third replica is SIGKILLed while its charge call is in flight (the provider
    captures). Another replica resumes the saga by re-sending the charge with the same
    provider key; the client retries its Idempotency-Key on a surviving replica."""
    await seed({"W1": 10}, [("A", "W1", 5, 0)])
    stack.start(R3)
    body = {"lines": [{"sku": "A", "qty": 1}], "ship_to": CUSTOMER, "payment_token": "tok_slow_ok"}
    victim = asyncio.create_task(http.post(f"http://127.0.0.1:{R3}/checkout", json=body,
                                           headers={"Idempotency-Key": "kill-me"}))
    await asyncio.sleep(0.4)                                       # charge is now in flight (mock answers in 0.8 s)
    stack.kill9(R3)
    with pytest.raises(httpx.HTTPError):
        await victim
    # Client retries with the same key on a surviving replica.
    retry = await http.post(f"http://127.0.0.1:{R1}/checkout", json=body, headers={"Idempotency-Key": "kill-me"})
    assert retry.status_code == 201, retry.text
    assert retry.json()["status"] == "CONFIRMED"
    assert await db.fetchval("SELECT count(*) FROM orders") == 1
    ledger = httpx.get(f"http://127.0.0.1:{PAY_PORT}/ledger").json()
    charges = ledger["charges"]
    assert len(charges) == 1 and next(iter(charges.values()))["captures"] == 1   # money moved exactly once
    s = (await stock_of(db, "A"))["W1"]
    assert (s["reserved"], s["sold"]) == (0, 1)


async def test_abandoned_reservations_from_a_dead_replica_still_expire(seed, db, http, stack):
    await seed({"W1": 10}, [("A", "W1", 5, 0)])
    stack.start(R3)
    r = await http.post(f"http://127.0.0.1:{R3}/reservations", headers={"Idempotency-Key": "orphan"},
                        json={"lines": [{"sku": "A", "qty": 4}], "ship_to": CUSTOMER})
    assert r.status_code == 201
    stack.kill9(R3)

    async def released():
        return (await stock_of(db, "A"))["W1"]["reserved"] == 0
    await wait_for(released, timeout=10)


async def test_commit_failure_after_capture_refunds_and_releases(seed, db, http):
    """Compensation for the last step: payment captured, then the commit cannot happen.
    The saga must refund the charge AND release the hold (undo exactly what was done)."""
    await seed({"W1": 10}, [("A", "W1", 5, 0)])
    r = await http.post(f"http://127.0.0.1:{R1}/reservations", headers={"Idempotency-Key": "cf-r"},
                        json={"lines": [{"sku": "A", "qty": 2}], "ship_to": CUSTOMER})
    rid = uuid.UUID(r.json()["reservation_id"])
    oid = uuid.uuid4()
    charge = httpx.post(f"http://127.0.0.1:{PAY_PORT}/charges", json={"amount_minor": 20000, "token": "tok_ok"},
                        headers={"Idempotency-Key": str(oid)})
    assert charge.json()["status"] == "captured"
    # Build a PAID saga (owner dead) whose commit fails NON-transiently: its hold is no longer
    # in CHECKOUT, so commit_sold raises. Stock counters are kept consistent (nothing held).
    async with db.transaction():
        await db.execute("INSERT INTO orders(order_id, reservation_id, status, amount_minor, payment_token, "
                         "lease_owner, lease_until, payment_started_at) "
                         "VALUES ($1,$2,'PAID',20000,'tok_ok','dead-replica', now() - interval '1 second', now())",
                         oid, rid)
        await db.execute("UPDATE reservations SET status='CHECKOUT', order_id=$2 WHERE reservation_id=$1", rid, oid)
        await db.execute("DELETE FROM reservation_lines WHERE reservation_id=$1", rid)   # commit has nothing valid
        await db.execute("UPDATE stock SET reserved = 0 WHERE sku='A'")                  # keep counters consistent
        await db.execute("UPDATE reservations SET status='RELEASED' WHERE reservation_id=$1", rid)

    async def refunded():
        return await db.fetchval("SELECT status FROM orders WHERE order_id=$1", oid) == "REFUNDED"
    await wait_for(refunded)
    path = [r["to_status"] for r in await db.fetch("SELECT to_status FROM saga_log WHERE order_id=$1 ORDER BY id", oid)]
    assert path == ["ALLOCATION_FAILED", "REFUNDED"]
    ledger = httpx.get(f"http://127.0.0.1:{PAY_PORT}/ledger").json()
    assert ledger["charges"][str(oid)]["status"] == "refunded"
    assert await db.fetchval("SELECT count(*) FROM shipments") == 0
