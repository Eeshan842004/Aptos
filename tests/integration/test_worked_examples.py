"""The PDF's worked examples, executed end-to-end against two real replicas."""
from __future__ import annotations

import asyncio

import asyncpg
import httpx
import pytest

from tests.integration.conftest import CUSTOMER, PAY_PORT, R1, R2, stock_of, wait_for

pytestmark = pytest.mark.integration

U1, U2 = f"http://127.0.0.1:{R1}", f"http://127.0.0.1:{R2}"


async def post(http, base, path, key, body):
    return await http.post(base + path, json=body, headers={"Idempotency-Key": key})


async def test_hold_and_expiry_without_any_api_call(seed, db, http):
    await seed({"W1": 10}, [("A", "W1", 10, 0)])
    r = await post(http, U1, "/reservations", "hold-1", {"lines": [{"sku": "A", "qty": 3}], "ship_to": CUSTOMER})
    assert r.status_code == 201
    s = (await stock_of(db, "A"))["W1"]
    assert (s["available"], s["reserved"]) == (7, 3)

    async def released():
        s = (await stock_of(db, "A"))["W1"]
        return s["available"] == 10 and s["reserved"] == 0
    await wait_for(released, timeout=10)          # TTL is 3 s in tests; nobody calls the API
    status = await db.fetchval("SELECT status FROM reservations")
    assert status == "EXPIRED"


@pytest.mark.parametrize("round_", range(10))
async def test_last_unit_race_across_two_replicas(seed, db, http, round_):
    await seed({"W1": 10}, [("B", "W1", 1, 0)])
    body = {"lines": [{"sku": "B", "qty": 1}], "ship_to": CUSTOMER, "payment_token": "tok_ok"}
    a, b = await asyncio.gather(post(http, U1, "/checkout", f"race-a-{round_}", body),
                                post(http, U2, "/checkout", f"race-b-{round_}", body))
    codes = sorted([a.status_code, b.status_code])
    assert codes == [201, 409]
    loser = a if a.status_code == 409 else b
    assert loser.json()["error"] == "OUT_OF_STOCK"
    s = (await stock_of(db, "B"))["W1"]
    assert (s["sold"], s["reserved"], s["available"]) == (1, 0, 0)


async def test_payment_declined_releases_and_allocates_nothing(seed, db, http):
    await seed({"W1": 10}, [("A", "W1", 5, 0)])
    r = await post(http, U1, "/reservations", "dec-r", {"lines": [{"sku": "A", "qty": 2}], "ship_to": CUSTOMER})
    rid = r.json()["reservation_id"]
    c = await post(http, U2, "/checkout", "dec-c", {"reservation_id": rid, "payment_token": "tok_decline"})
    assert c.status_code == 402 and c.json()["status"] == "PAYMENT_DECLINED"
    s = (await stock_of(db, "A"))["W1"]
    assert (s["available"], s["reserved"], s["sold"]) == (5, 0, 0)       # stock back to prior level
    assert await db.fetchval("SELECT count(*) FROM shipments") == 0       # no allocation made
    assert await db.fetchval("SELECT status FROM reservations") == "RELEASED"


async def test_payment_unknown_charged_holds_stock_then_confirms(seed, db, http):
    await seed({"W1": 10}, [("A", "W1", 5, 0)])
    c = await post(http, U1, "/checkout", "unk-1",
                   {"lines": [{"sku": "A", "qty": 1}], "ship_to": CUSTOMER, "payment_token": "tok_timeout_charged"})
    assert c.status_code == 202 and c.json()["status"] == "PAYMENT_UNKNOWN"
    s = (await stock_of(db, "A"))["W1"]
    assert s["reserved"] == 1 and s["sold"] == 0                          # held, not released, not confirmed
    oid = c.json()["order_id"]

    async def confirmed():
        return (await http.get(f"{U2}/orders/{oid}")).json()["status"] == "CONFIRMED"
    await wait_for(confirmed)
    s = (await stock_of(db, "A"))["W1"]
    assert (s["reserved"], s["sold"]) == (0, 1)


async def test_payment_unknown_not_charged_releases_and_fails(seed, db, http):
    await seed({"W1": 10}, [("A", "W1", 5, 0)])
    c = await post(http, U1, "/checkout", "unk-2",
                   {"lines": [{"sku": "A", "qty": 2}], "ship_to": CUSTOMER, "payment_token": "tok_timeout_uncharged"})
    assert c.status_code == 202
    oid = c.json()["order_id"]

    async def done():
        return (await http.get(f"{U1}/orders/{oid}")).json()["status"] in ("PAYMENT_DECLINED", "PAYMENT_FAILED")
    await wait_for(done)
    s = (await stock_of(db, "A"))["W1"]
    assert (s["reserved"], s["sold"], s["available"]) == (0, 0, 5)


async def test_payment_lost_in_flight_is_fenced_then_released(seed, db, http):
    """The charge never reached the provider (or is still in flight). After the grace
    period we cancel-by-key: a late charge with that key can no longer capture."""
    await seed({"W1": 10}, [("A", "W1", 5, 0)])
    c = await post(http, U1, "/checkout", "unk-3",
                   {"lines": [{"sku": "A", "qty": 1}], "ship_to": CUSTOMER, "payment_token": "tok_timeout_lost"})
    oid = c.json()["order_id"]

    async def failed():
        return (await http.get(f"{U1}/orders/{oid}")).json()["status"] == "PAYMENT_FAILED"
    await wait_for(failed)
    late = httpx.post(f"http://127.0.0.1:{PAY_PORT}/charges", json={"amount_minor": 1, "token": "tok_ok"},
                      headers={"Idempotency-Key": oid})
    assert late.json()["status"] == "cancelled"                            # the fence holds
    assert (await stock_of(db, "A"))["W1"]["reserved"] == 0


async def test_fewest_shipments_beats_nearest_per_line(seed, db, http):
    await seed({"W1": 10, "S7": 5, "W2": 40},
               [("A", "W1", 5, 0), ("B", "W1", 5, 0), ("C", "S7", 5, 0),
                ("A", "W2", 5, 0), ("B", "W2", 5, 0), ("C", "W2", 5, 0)])
    lines = [{"sku": s, "qty": 1} for s in "ABC"]
    r = await post(http, U1, "/reservations", "fewest", {"lines": lines, "ship_to": CUSTOMER})
    assert r.status_code == 201
    ships = r.json()["shipments"]
    assert [s["node_id"] for s in ships] == ["W2"]
    explain = (await http.get(f"{U2}/reservations/{r.json()['reservation_id']}/allocation/explain")).json()
    assert explain["plan"]["shipments"] == 1
    assert explain["search"]["proven_optimal"] is True
    assert sorted(explain["baseline_nearest_per_line"]["nodes"]) == ["S7", "W1"]   # what greedy would do
    assert {n["node_id"] for n in explain["rejected_nearer_nodes"]} == {"S7", "W1"}


async def test_safety_stock_is_never_used_online(seed, db, http):
    await seed({"S7": 5, "W1": 30}, [("A", "S7", 3, 2), ("A", "W1", 10, 0)])
    r = await post(http, U1, "/reservations", "safety-2", {"lines": [{"sku": "A", "qty": 2}], "ship_to": CUSTOMER})
    assert [s["node_id"] for s in r.json()["shipments"]] == ["W1"]       # only 1 online unit at S7
    r = await post(http, U1, "/reservations", "safety-1", {"lines": [{"sku": "A", "qty": 1}], "ship_to": CUSTOMER})
    assert [s["node_id"] for s in r.json()["shipments"]] == ["S7"]       # the 1 online unit is usable
    r = await post(http, U2, "/reservations", "safety-3", {"lines": [{"sku": "A", "qty": 1}], "ship_to": CUSTOMER})
    assert [s["node_id"] for s in r.json()["shipments"]] == ["W1"]       # S7 now at its safety floor
    explain = (await http.get(f"{U1}/reservations/{r.json()['reservation_id']}/allocation/explain")).json()
    assert any(x["node_id"] == "S7" for x in explain["excluded_by_safety_stock"])


async def test_database_refuses_oversell_even_if_code_were_buggy(seed, db):
    await seed({"S7": 5}, [("A", "S7", 3, 2)])
    with pytest.raises(asyncpg.CheckViolationError):
        await db.execute("UPDATE stock SET reserved = 2 WHERE sku='A'")    # would eat safety stock
    with pytest.raises(asyncpg.CheckViolationError):
        await db.execute("UPDATE stock SET sold = 4 WHERE sku='A'")        # would oversell


async def test_idempotent_replay_while_first_call_is_running(seed, db, http):
    """k-77: the same checkout fired 10 times at once across both replicas."""
    await seed({"W1": 10}, [("A", "W1", 5, 0)])
    body = {"lines": [{"sku": "A", "qty": 1}], "ship_to": CUSTOMER, "payment_token": "tok_slow_ok"}
    rs = await asyncio.gather(*(post(http, U1 if i % 2 else U2, "/checkout", "k-77", body) for i in range(10)))
    assert {r.status_code for r in rs} == {201}
    assert len({r.content for r in rs}) == 1                                # byte-identical
    assert await db.fetchval("SELECT count(*) FROM orders") == 1
    ledger = httpx.get(f"http://127.0.0.1:{PAY_PORT}/ledger").json()
    assert ledger["stats"]["charge_calls"] == 1                             # charged once
    later = await post(http, U2, "/checkout", "k-77", body)
    assert later.content == rs[0].content and later.headers["Idempotent-Replayed"] == "true"


async def test_key_reuse_with_different_body_is_rejected(seed, http):
    await seed({"W1": 10}, [("A", "W1", 5, 0)])
    r1 = await post(http, U1, "/reservations", "reuse", {"lines": [{"sku": "A", "qty": 1}], "ship_to": CUSTOMER})
    r2 = await post(http, U2, "/reservations", "reuse", {"lines": [{"sku": "A", "qty": 2}], "ship_to": CUSTOMER})
    assert r1.status_code == 201 and r2.status_code == 422
    assert r2.json()["error"] == "IDEMPOTENCY_KEY_REUSED"


async def test_every_write_requires_an_idempotency_key(seed, http):
    await seed({"W1": 10}, [("A", "W1", 5, 0)])
    r = await http.post(U1 + "/reservations", json={"lines": [{"sku": "A", "qty": 1}], "ship_to": CUSTOMER})
    assert r.status_code == 422
    r = await http.post(U1 + "/checkout", json={"lines": [{"sku": "A", "qty": 1}], "ship_to": CUSTOMER,
                                                "payment_token": "tok_ok"})
    assert r.status_code == 422


async def test_checkout_after_expiry_is_rejected(seed, db, http):
    await seed({"W1": 10}, [("A", "W1", 5, 0)])
    r = await post(http, U1, "/reservations", "late-r", {"lines": [{"sku": "A", "qty": 1}], "ship_to": CUSTOMER})
    await asyncio.sleep(3.6)
    c = await post(http, U2, "/checkout", "late-c", {"reservation_id": r.json()["reservation_id"], "payment_token": "tok_ok"})
    assert c.status_code == 409 and c.json()["error"] == "RESERVATION_EXPIRED"
    assert await db.fetchval("SELECT count(*) FROM orders") == 0


async def test_input_validation(seed, http):
    await seed({"W1": 10}, [("A", "W1", 5, 0)])
    bad = [
        {"lines": [{"sku": "A", "qty": 0}], "ship_to": CUSTOMER},
        {"lines": [{"sku": "A", "qty": 1}, {"sku": "A", "qty": 1}], "ship_to": CUSTOMER},
        {"lines": [{"sku": "A; DROP TABLE stock", "qty": 1}], "ship_to": CUSTOMER},
        {"lines": [{"sku": "A", "qty": 1}], "ship_to": {"lat": 200, "lon": 0}},
        {"lines": [{"sku": "A", "qty": 1}], "ship_to": CUSTOMER, "extra": 1},
    ]
    for i, b in enumerate(bad):
        r = await post(http, U1, "/reservations", f"bad-{i}", b)
        assert r.status_code == 422, b
