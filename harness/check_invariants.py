"""Invariant checker (harness only). Exit code 0 = every check passed.

The stock counters are NOT trusted on their own: each is recomputed from an
independent ledger and compared, so "sold + reserved + available = initial"
is a real cross-check rather than a tautology.

  reserved(sku,node,shard)  must equal  sum of reservation_lines of ACTIVE/CHECKOUT holds
  sold(sku,node)            must equal  sum of shipments of CONFIRMED orders
  initial(sku,node)         must equal  the dataset the harness generated
  available = initial - reserved - sold  must be >= safety stock (>= 0)
  money: every CONFIRMED order is captured exactly once at the provider for the
         right amount; every capture belongs to a CONFIRMED order (or was refunded)
  client: every 201 the load script saw is a CONFIRMED order, and the units it
          was promised equal the units the DB sold
  --expect-quiescent (after the recovery window): reserved == 0 everywhere,
          no ACTIVE/CHECKOUT holds, no non-terminal orders.

    python -m harness.check_invariants --expect-quiescent
"""
from __future__ import annotations

import argparse
import asyncio
import json
import os
from pathlib import Path

import asyncpg
import httpx

OUT = Path(__file__).parent / "out"


class Report:
    def __init__(self) -> None:
        self.checks: list[dict] = []

    def add(self, name: str, ok: bool, detail=None) -> None:
        self.checks.append({"check": name, "ok": bool(ok), "detail": detail})
        print(f"[{'PASS' if ok else 'FAIL'}] {name}" + (f"  -> {detail}" if detail not in (None, "", []) else ""))

    @property
    def ok(self) -> bool:
        return all(c["ok"] for c in self.checks)


async def check(args) -> Report:
    rep = Report()
    conn = await asyncpg.connect(args.dsn)
    snapshot = conn.transaction(isolation="repeatable_read", readonly=True)
    await snapshot.start()          # every SQL check below sees ONE consistent snapshot
    try:
        # 1. reserved counters == open reservation lines (per shard row)
        bad = await conn.fetch("""
            WITH held AS (
              SELECT l.sku, l.node_id, l.shard, SUM(l.qty)::int q
              FROM reservation_lines l JOIN reservations r USING (reservation_id)
              WHERE r.status IN ('ACTIVE','CHECKOUT') GROUP BY 1,2,3)
            SELECT s.sku, s.node_id, s.shard, s.reserved, COALESCE(h.q,0) AS ledger
            FROM stock s LEFT JOIN held h USING (sku, node_id, shard)
            WHERE s.reserved <> COALESCE(h.q,0)""")
        rep.add("reserved counter == open hold ledger (every sku/node/shard)", not bad, [dict(r) for r in bad[:10]])

        # 2. sold counters == shipments of confirmed orders (per sku/node)
        bad = await conn.fetch("""
            WITH shipped AS (
              SELECT sh.sku, sh.node_id, SUM(sh.qty)::int q FROM shipments sh
              JOIN orders o USING (order_id) WHERE o.status='CONFIRMED' GROUP BY 1,2),
            st AS (SELECT sku, node_id, SUM(sold)::int sold FROM stock GROUP BY 1,2)
            SELECT st.sku, st.node_id, st.sold, COALESCE(s.q,0) AS ledger
            FROM st LEFT JOIN shipped s USING (sku, node_id)
            WHERE st.sold <> COALESCE(s.q,0)""")
        rep.add("sold counter == confirmed shipments ledger (every sku/node)", not bad, [dict(r) for r in bad[:10]])
        orphan_ship = await conn.fetchval(
            "SELECT count(*) FROM shipments sh JOIN orders o USING (order_id) WHERE o.status <> 'CONFIRMED'")
        rep.add("no shipments for orders that are not CONFIRMED", orphan_ship == 0, orphan_ship)

        # 3. initial stock unchanged vs generated dataset
        if args.dataset and Path(args.dataset).exists():
            ds = json.loads(Path(args.dataset).read_text())
            expected: dict = {}
            for r in ds["stock"]:
                k = (r["sku"], r["node_id"])
                q, sf = expected.get(k, (0, 0))
                expected[k] = (q + r["initial_qty"], sf + r["safety_qty"])
            rows = await conn.fetch("SELECT sku, node_id, SUM(initial_qty)::int q, SUM(safety_qty)::int sf "
                                    "FROM stock GROUP BY 1,2")
            actual = {(r["sku"], r["node_id"]): (r["q"], r["sf"]) for r in rows}
            diff = [(k, expected.get(k), actual.get(k)) for k in set(expected) | set(actual) if expected.get(k) != actual.get(k)]
            rep.add("initial stock AND safety stock identical to generated dataset", not diff, diff[:10])

        # 4. the conservation equation with ledger-derived sold/reserved, and safety stock
        rows = await conn.fetch("""
            WITH held AS (
              SELECT l.sku, l.node_id, SUM(l.qty)::int q FROM reservation_lines l
              JOIN reservations r USING (reservation_id) WHERE r.status IN ('ACTIVE','CHECKOUT') GROUP BY 1,2),
            shipped AS (
              SELECT sh.sku, sh.node_id, SUM(sh.qty)::int q FROM shipments sh
              JOIN orders o USING (order_id) WHERE o.status='CONFIRMED' GROUP BY 1,2),
            st AS (SELECT sku, node_id, SUM(initial_qty)::int initial, SUM(safety_qty)::int safety,
                          SUM(initial_qty - reserved - sold)::int available FROM stock GROUP BY 1,2)
            SELECT st.*, COALESCE(h.q,0) reserved_l, COALESCE(s.q,0) sold_l
            FROM st LEFT JOIN held h USING (sku,node_id) LEFT JOIN shipped s USING (sku,node_id)""")
        eq_bad = [dict(r) for r in rows if r["sold_l"] + r["reserved_l"] + r["available"] != r["initial"]]
        rep.add(f"sold + reserved + available == initial for all {len(rows)} sku/node pairs", not eq_bad, eq_bad[:10])
        neg = [dict(r) for r in rows if r["available"] < 0]
        rep.add("no oversell: available >= 0 everywhere", not neg, neg[:10])
        below = await conn.fetch(
            "SELECT sku, node_id, shard, initial_qty, safety_qty, reserved, sold FROM stock "
            "WHERE reserved + sold > GREATEST(initial_qty - safety_qty, 0)")
        rep.add("no shard row below its safety stock", not below, [dict(r) for r in below[:10]])
        node_below = [dict(r) for r in rows if r["initial"] - r["available"] > max(r["initial"] - r["safety"], 0)]
        rep.add("no node below safety stock (per sku/node, online never used safety units)", not node_below, node_below[:10])
        totals = await conn.fetchrow("SELECT SUM(initial_qty)::int initial, SUM(reserved)::int reserved, "
                                     "SUM(sold)::int sold FROM stock")
        rep.add("totals", True, dict(totals))

        # 5. confirmed orders: shipments exactly match their reservation lines
        bad = await conn.fetch("""
            WITH want AS (SELECT r.order_id, rl->>'sku' AS sku, SUM((rl->>'qty')::int)::int q
                          FROM reservations r JOIN orders o ON o.order_id = r.order_id
                          CROSS JOIN LATERAL jsonb_array_elements(r.request_lines) rl
                          WHERE o.status='CONFIRMED' GROUP BY 1,2),
                 got AS (SELECT order_id, sku, SUM(qty)::int q FROM shipments GROUP BY 1,2)
            SELECT * FROM want FULL JOIN got USING (order_id, sku)
            WHERE want.q IS DISTINCT FROM got.q""")
        rep.add("every CONFIRMED order ships exactly the lines the shopper requested", not bad, [dict(r) for r in bad[:5]])

        by_status = {r["status"]: r["n"] for r in await conn.fetch(
            "SELECT status, count(*)::int n FROM orders GROUP BY 1 ORDER BY 1")}
        res_status = {r["status"]: r["n"] for r in await conn.fetch(
            "SELECT status, count(*)::int n FROM reservations GROUP BY 1 ORDER BY 1")}
        rep.add("order status counts", True, by_status)
        rep.add("reservation status counts", True, res_status)

        # 6. money vs provider ledger
        if args.payment_url:
            async with httpx.AsyncClient(timeout=30) as http:
                ledger = (await http.get(args.payment_url + "/ledger")).json()
            charges = ledger["charges"]
            orders = await conn.fetch("SELECT order_id::text id, status, amount_minor FROM orders")
            confirmed = {o["id"]: o for o in orders if o["status"] == "CONFIRMED"}
            problems = []
            for oid, o in confirmed.items():
                c = charges.get(oid)
                if not c or c["status"] != "captured" or c["amount_minor"] != o["amount_minor"]:
                    problems.append(("confirmed_not_captured", oid, c))
            known = {o["id"]: o for o in orders}
            for key, c in charges.items():
                if c["status"] == "captured" and key not in confirmed:
                    problems.append(("captured_without_confirmed_order", key, known.get(key, {}).get("status")))
            # mid-run, a capture may belong to a saga that is still committing or (rarely) refunding
            open_ok = {"PENDING_PAYMENT", "PAYMENT_UNKNOWN", "PAID", "ALLOCATION_FAILED"}
            # mid-run, a capture whose saga is still finishing is legitimate; after the window it is not
            problems = [p for p in problems
                        if not (p[0] == "captured_without_confirmed_order" and p[2] in open_ok and not args.expect_quiescent)]
            rep.add("money: confirmed orders == captured charges (exactly once, right amount)", not problems, problems[:10])
            captured_total = sum(c["amount_minor"] for c in charges.values() if c["status"] == "captured")
            confirmed_total = sum(o["amount_minor"] for o in confirmed.values())
            in_flight = sum(c["amount_minor"] for k, c in charges.items()
                            if c["status"] == "captured" and known.get(k, {}).get("status") in open_ok)
            expected_total = confirmed_total + (0 if args.expect_quiescent else in_flight)
            rep.add("money: captured total == confirmed total (+ captures of sagas still finishing, mid-run only)",
                    captured_total == expected_total,
                    {"captured": captured_total, "confirmed": confirmed_total, "in_flight": in_flight,
                     "provider_stats": ledger["stats"]})

        # 7. client-observed promises
        if args.load_report and Path(args.load_report).exists():
            lr = json.loads(Path(args.load_report).read_text())
            ids = lr["confirmed_order_ids"]
            st = await conn.fetch("SELECT order_id::text id, status FROM orders WHERE order_id = ANY($1::uuid[])", ids)
            not_conf = [r["id"] for r in st if r["status"] != "CONFIRMED"] + list(set(ids) - {r["id"] for r in st})
            rep.add(f"every 201 Created seen by clients ({len(ids)}) is a CONFIRMED order", not not_conf, not_conf[:5])
            # late confirmations (UNKNOWN -> captured) legitimately add sold units beyond the client's 201s
            promised = lr.get("confirmed_units_by_order", {})
            if promised:
                got = {r["id"]: r["q"] for r in await conn.fetch(
                    "SELECT order_id::text id, SUM(qty)::int q FROM shipments WHERE order_id = ANY($1::uuid[]) GROUP BY 1",
                    list(promised))}
                bad = [(o, u, got.get(o)) for o, u in promised.items() if got.get(o) != u]
                rep.add("per order: units in each 201 response == units shipped for that order", not bad, bad[:5])
            client_units = lr["summary"]["client_confirmed_units"]
            rep.add("units promised by 201 responses <= units sold", client_units <= totals["sold"],
                    {"client_units": client_units, "db_sold": totals["sold"]})

        # 8. quiescence after the recovery window
        if args.expect_quiescent:
            open_holds = await conn.fetchval("SELECT count(*) FROM reservations WHERE status IN ('ACTIVE','CHECKOUT')")
            open_orders = await conn.fetchval(
                "SELECT count(*) FROM orders WHERE status IN ('PENDING_PAYMENT','PAYMENT_UNKNOWN','PAID','ALLOCATION_FAILED')")
            rep.add("quiescent: reserved stock == 0", totals["reserved"] == 0, totals["reserved"])
            rep.add("quiescent: no leaked holds (ACTIVE/CHECKOUT)", open_holds == 0, open_holds)
            rep.add("quiescent: every saga reached a terminal state", open_orders == 0, open_orders)
    finally:
        await snapshot.rollback()
        await conn.close()
    return rep


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--dsn", default=os.environ.get("DATABASE_URL", "postgresql://postgres@127.0.0.1:5432/omnireserve"))
    p.add_argument("--dataset", default=str(OUT / "dataset.json"))
    p.add_argument("--payment-url", default=os.environ.get("PAYMENT_URL", "http://127.0.0.1:9000"))
    p.add_argument("--load-report", default=str(OUT / "load_report.json"))
    p.add_argument("--expect-quiescent", action="store_true")
    p.add_argument("--out", default=str(OUT / "invariants.json"))
    return p


def main() -> None:
    args = build_parser().parse_args()
    rep = asyncio.run(check(args))
    Path(args.out).parent.mkdir(exist_ok=True)
    Path(args.out).write_text(json.dumps({"ok": rep.ok, "checks": rep.checks}, indent=1, default=str))
    print("ALL INVARIANTS HOLD" if rep.ok else "INVARIANT VIOLATION")
    raise SystemExit(0 if rep.ok else 1)


if __name__ == "__main__":
    main()
