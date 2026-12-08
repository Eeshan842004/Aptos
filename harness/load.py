"""Flash-sale load script (harness only).

Fires N shoppers concurrently at BOTH replicas. Each shopper either:
  * reserves then checks out           (two-step, default ~70%)
  * checks out with the cart inline    (~20%)
  * reserves and abandons the cart     (~10%, must be released by expiry)

Client behaviour mirrors a real retrying client: if a replica is down
(connection refused after kill -9), returns 503, or says REQUEST_IN_PROGRESS,
the SAME request with the SAME Idempotency-Key is retried on the other replica.

Then:
  * "k-77" checks: some checkouts are sent twice at the same moment to both
    replicas; both answers must be identical.
  * 500 random idempotency keys are replayed; every answer must be
    byte-identical to the original, and the order count must not change.

    python -m harness.load --shoppers 5000 --concurrency 400
"""
from __future__ import annotations

import argparse
import asyncio
import json
import os
import random
import statistics
import time
import uuid
from pathlib import Path

import asyncpg
import httpx

from harness.generate_data import CITIES

OUT = Path(__file__).parent / "out"


class Client:
    def __init__(self, urls: list[str], concurrency: int, retry_deadline_s: float):
        self.urls = urls
        self.http = httpx.AsyncClient(timeout=httpx.Timeout(60.0),
                                      limits=httpx.Limits(max_connections=concurrency * 2,
                                                          max_keepalive_connections=concurrency))
        self.deadline = retry_deadline_s
        self.latencies: list[float] = []
        self.transport_errors = 0
        self.retries = 0

    async def send(self, path: str, key: str, body: dict, prefer: int | None = None) -> tuple[int, str, int]:
        """POST with retries across replicas. Returns (status, text, replica_index_answered)."""
        idx = prefer if prefer is not None else (hash(key) % len(self.urls))
        t_end = time.monotonic() + self.deadline
        delay = 0.05
        while True:
            url = self.urls[idx % len(self.urls)]
            t0 = time.perf_counter()
            try:
                r = await self.http.post(url + path, json=body, headers={"Idempotency-Key": key})
                if r.status_code == 503 or (r.status_code == 409 and "REQUEST_IN_PROGRESS" in r.text):
                    raise RuntimeError("retryable")
                self.latencies.append(time.perf_counter() - t0)
                return r.status_code, r.text, idx % len(self.urls)
            except (httpx.TransportError, RuntimeError):
                self.transport_errors += 1
            if time.monotonic() > t_end:
                return 0, "gave up", -1
            self.retries += 1
            idx += 1                      # fail over to the other replica, same key
            await asyncio.sleep(delay + random.random() * delay)
            delay = min(delay * 2, 2.0)


def make_cart(rng: random.Random, skus: list[str]) -> tuple[list[dict], dict]:
    weights = [1 / (i + 1) ** 0.8 for i in range(len(skus))]   # hot SKUs get most traffic
    n = rng.choices([1, 2, 3], weights=[60, 30, 10])[0]
    chosen: list[str] = []
    while len(chosen) < n:
        s = rng.choices(skus, weights=weights)[0]
        if s not in chosen:
            chosen.append(s)
    lines = [{"sku": s, "qty": rng.choices([1, 2], weights=[85, 15])[0]} for s in sorted(chosen)]
    _, lat, lon = rng.choice(CITIES)
    return lines, {"lat": round(lat + rng.uniform(-0.2, 0.2), 4), "lon": round(lon + rng.uniform(-0.2, 0.2), 4)}


async def run(args) -> dict:
    rng = random.Random(args.seed)
    dataset = json.loads(Path(args.dataset).read_text())
    skus = [s["sku"] for s in dataset["skus"]]
    run_id = args.run_id or uuid.uuid4().hex[:6]
    client = Client(args.urls.split(","), args.concurrency, args.retry_deadline)
    sem = asyncio.Semaphore(args.concurrency)
    records: list[dict] = []
    dup_pairs: list[tuple[dict, dict]] = []

    plans = []
    for i in range(args.shoppers):
        lines, ship_to = make_cart(rng, skus)
        roll = rng.random() * 100
        mode = "abandon" if roll < args.abandon_pct else "inline" if roll < args.abandon_pct + args.inline_pct else "two_step"
        dup = rng.random() * 100 < args.dup_pct
        plans.append((i, mode, lines, ship_to, dup))

    async def call(path, key, body, prefer=None):
        status, text, rep = await client.send(path, key, body, prefer)
        rec = {"path": path, "key": key, "body": body, "status": status, "text": text, "replica": rep}
        records.append(rec)
        return rec

    async def checkout(key, body, dup):
        if not dup:
            return await call("/checkout", key, body)
        a, b = await asyncio.gather(call("/checkout", key, body, 0), call("/checkout", key, body, 1))
        dup_pairs.append((a, b))
        return a

    t_begin = time.monotonic()

    async def shopper(i, mode, lines, ship_to, dup):
        async with sem:
            base = f"{run_id}-{i}"
            if mode == "abandon" and time.monotonic() - t_begin > args.abandon_window:
                mode = "two_step"     # see --abandon-window
            if mode == "inline":
                await checkout(f"{base}-c", {"lines": lines, "ship_to": ship_to, "payment_token": "tok_live"}, dup)
                return
            r = await call("/reservations", f"{base}-r", {"lines": lines, "ship_to": ship_to})
            if mode == "abandon" or r["status"] != 201:
                return
            rid = json.loads(r["text"])["reservation_id"]
            await checkout(f"{base}-c", {"reservation_id": rid, "payment_token": "tok_live"}, dup)

    t0 = time.perf_counter()
    await asyncio.gather(*(shopper(*p) for p in plans))
    elapsed = time.perf_counter() - t0

    # ---- dedicated replay phase: 500 random keys, identical answers, no new orders
    dsn = args.dsn
    orders_before = orders_after = None
    if dsn:
        conn = await asyncpg.connect(dsn)
        orders_before = await conn.fetchval("SELECT count(*) FROM orders")
    replayable = [r for r in records if r["status"] and r["status"] < 500]
    sample = random.Random(args.seed + 1).sample(replayable, min(args.replays, len(replayable)))
    mismatches = []

    async def replay(rec):
        async with sem:
            status, text, _ = await client.send(rec["path"], rec["key"], rec["body"], prefer=random.randint(0, 1))
            if (status, text) != (rec["status"], rec["text"]):
                mismatches.append({"key": rec["key"], "orig": [rec["status"], rec["text"][:200]], "replay": [status, text[:200]]})

    await asyncio.gather(*(replay(r) for r in sample))
    if dsn:
        orders_after = await conn.fetchval("SELECT count(*) FROM orders")
        await conn.close()

    dup_mismatch = [(a["key"], a["status"], b["status"]) for a, b in dup_pairs
                    if (a["status"], a["text"]) != (b["status"], b["text"])]
    await client.http.aclose()

    def count(path):
        out: dict[str, int] = {}
        seen = set()
        for r in records:
            if r["path"] == path and r["key"] not in seen:
                seen.add(r["key"])
                out[str(r["status"])] = out.get(str(r["status"]), 0) + 1
        return dict(sorted(out.items()))

    units_by_order: dict[str, int] = {}
    for r in records:
        if r["path"] == "/checkout" and r["status"] == 201:
            body = json.loads(r["text"])
            units_by_order[body["order_id"]] = sum(line["qty"] for s in body["shipments"] for line in s["lines"])
    confirmed_orders, confirmed_units = set(units_by_order), sum(units_by_order.values())
    lat = sorted(client.latencies)
    pct = lambda p: round(lat[min(len(lat) - 1, int(p * len(lat)))] * 1000, 1) if lat else None  # noqa: E731
    summary = {
        "run_id": run_id, "seed": args.seed, "shoppers": args.shoppers, "concurrency": args.concurrency,
        "elapsed_s": round(elapsed, 2), "requests": len(records),
        "throughput_rps": round(len(records) / elapsed, 1) if elapsed else None,
        "latency_ms": {"p50": pct(0.50), "p95": pct(0.95), "p99": pct(0.99),
                       "mean": round(statistics.mean(lat) * 1000, 1) if lat else None},
        "reservations_by_status": count("/reservations"),
        "checkouts_by_status": count("/checkout"),
        "client_confirmed_orders": len(confirmed_orders),
        "client_confirmed_units": confirmed_units,
        "transport_errors_retried": client.transport_errors,
        "gave_up": sum(1 for r in records if r["status"] == 0),
        "concurrent_duplicate_pairs": len(dup_pairs),
        "concurrent_duplicate_mismatches": dup_mismatch,
        "replays": len(sample),
        "replay_mismatches": mismatches,
        "orders_before_replay": orders_before,
        "orders_after_replay": orders_after,
    }
    OUT.mkdir(exist_ok=True)
    Path(args.out).write_text(json.dumps({"summary": summary, "confirmed_order_ids": sorted(confirmed_orders),
                                            "confirmed_units_by_order": units_by_order}, indent=1))
    return summary


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--urls", default=os.environ.get("TARGET_URLS", "http://127.0.0.1:8001,http://127.0.0.1:8002"))
    p.add_argument("--dsn", default=os.environ.get("DATABASE_URL"))
    p.add_argument("--dataset", default=str(OUT / "dataset.json"))
    p.add_argument("--shoppers", type=int, default=5000)
    p.add_argument("--concurrency", type=int, default=400)
    p.add_argument("--abandon-pct", type=float, default=10)
    p.add_argument("--inline-pct", type=float, default=20)
    p.add_argument("--abandon-window", type=float, default=30,
                   help="only abandon carts in the first N seconds, so every abandoned 5-minute hold has expired "
                        "6 minutes after a mid-run kill even on a slow machine")
    p.add_argument("--dup-pct", type=float, default=2, help="percent of checkouts sent twice concurrently")
    p.add_argument("--replays", type=int, default=500)
    p.add_argument("--retry-deadline", type=float, default=120)
    p.add_argument("--seed", type=int, default=7)
    p.add_argument("--run-id", default=None)
    p.add_argument("--out", default=str(OUT / "load_report.json"))
    return p


def main() -> None:
    summary = asyncio.run(run(build_parser().parse_args()))
    print(json.dumps(summary, indent=1))
    ok = not summary["replay_mismatches"] and not summary["concurrent_duplicate_mismatches"] and not summary["gave_up"]
    if summary["orders_before_replay"] is not None:
        ok = ok and summary["orders_before_replay"] == summary["orders_after_replay"]
    raise SystemExit(0 if ok else 1)


if __name__ == "__main__":
    main()
