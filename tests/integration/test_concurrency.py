"""Contention tests: many shoppers, few units, two replicas, sharded hot rows."""
from __future__ import annotations

import asyncio
import random

import pytest

from tests.integration.conftest import CUSTOMER, R1, R2, stock_of

pytestmark = pytest.mark.integration


async def test_200_shoppers_30_units_never_oversell(seed, db, http):
    await seed({"W1": 10, "W2": 20, "S1": 3}, [("A", "W1", 12, 2), ("A", "W2", 15, 0), ("A", "S1", 5, 2)])
    online_units = (12 - 2) + 15 + (5 - 2)

    async def shopper(i):
        q = random.Random(i).choice([1, 1, 2])
        base = f"http://127.0.0.1:{R1 if i % 2 else R2}"
        r = await http.post(base + "/checkout", headers={"Idempotency-Key": f"herd-{i}"},
                            json={"lines": [{"sku": "A", "qty": q}], "ship_to": CUSTOMER, "payment_token": "tok_ok"})
        return r.status_code, q

    results = await asyncio.gather(*(shopper(i) for i in range(200)))
    sold_by_clients = sum(q for code, q in results if code == 201)
    assert {code for code, _ in results} <= {201, 409, 503}
    st = await stock_of(db, "A")
    assert sum(n["sold"] for n in st.values()) == sold_by_clients
    assert sold_by_clients <= online_units
    assert sold_by_clients >= online_units - 1        # leftovers only when a 2-unit cart could not fit
    for node, safety in (("W1", 2), ("S1", 2)):
        assert st[node]["available"] >= safety        # safety stock untouched
    assert all(n["reserved"] == 0 for n in st.values())


async def test_sharded_hot_sku_spreads_and_spills_correctly(seed, db, http):
    # 30 online units of A at W1 split across 4 shard rows (8,8,7,7)
    await seed({"W1": 10}, [("A", "W1", 8, 0, 0), ("A", "W1", 8, 0, 1), ("A", "W1", 7, 0, 2), ("A", "W1", 7, 0, 3)])

    async def one(i):
        base = f"http://127.0.0.1:{R1 if i % 2 else R2}"
        return (await http.post(base + "/reservations", headers={"Idempotency-Key": f"hot-{i}"},
                                json={"lines": [{"sku": "A", "qty": 1}], "ship_to": CUSTOMER})).status_code

    codes = await asyncio.gather(*(one(i) for i in range(27)))
    assert codes.count(201) == 27
    shards = await db.fetch("SELECT shard, reserved FROM stock WHERE sku='A' ORDER BY shard")
    assert sum(r["reserved"] for r in shards) == 27
    assert sum(1 for r in shards if r["reserved"] > 0) >= 2            # contention spread over rows
    # 3 units left, scattered over shards: a 3-unit cart must spill across shard rows.
    r = await http.post(f"http://127.0.0.1:{R1}/reservations", headers={"Idempotency-Key": "hot-spill"},
                        json={"lines": [{"sku": "A", "qty": 3}], "ship_to": CUSTOMER})
    assert r.status_code == 201, r.text
    r = await http.post(f"http://127.0.0.1:{R2}/reservations", headers={"Idempotency-Key": "hot-none"},
                        json={"lines": [{"sku": "A", "qty": 1}], "ship_to": CUSTOMER})
    assert r.status_code == 409
    total = await db.fetchrow("SELECT SUM(reserved)::int r, SUM(initial_qty)::int i FROM stock WHERE sku='A'")
    assert (total["r"], total["i"]) == (30, 30)
