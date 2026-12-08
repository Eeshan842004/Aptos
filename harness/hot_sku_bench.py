"""Hot-SKU throughput benchmark (harness only, Level 3).

One SKU at one warehouse receives a burst of single-unit reservations from many
concurrent shoppers. With one stock row every reservation transaction queues on
the same row lock (held from the UPDATE until COMMIT, including the inserts).
Splitting the row into N shard rows lets N transactions proceed in parallel.

Calls the real engine code (app.inventory.reserve) against Postgres, so the
numbers include allocation, the conditional UPDATE, inserts and commit.
Several OS processes generate load so the client is not the bottleneck.

    python -m harness.hot_sku_bench --shards 1 8 --ops 4000
"""
from __future__ import annotations

import argparse
import asyncio
import json
import multiprocessing as mp
import os
import time
import uuid
from pathlib import Path

from app import db as appdb
from app import inventory
from app.config import load_settings

OUT = Path(__file__).parent / "out"


async def seed(dsn: str, shards: int, units: int) -> None:
    pool = await appdb.create_pool(dsn, 1, 2)
    await appdb.migrate(pool)
    async with pool.acquire() as c, c.transaction():
        await c.execute("TRUNCATE shipments, saga_log, orders, reservation_lines, reservations, idempotency_keys, "
                        "stock, skus, nodes CASCADE")
        await c.execute("INSERT INTO nodes VALUES ('W1-BHIWANDI','WAREHOUSE',19.2967,73.0631)")
        await c.execute("INSERT INTO skus VALUES ('HOT-1', 99900)")
        base, extra = divmod(units, shards)
        await c.executemany("INSERT INTO stock(sku,node_id,shard,initial_qty,safety_qty) VALUES ('HOT-1','W1-BHIWANDI',$1,$2,0)",
                            [(i, base + (1 if i < extra else 0)) for i in range(shards)])
    await pool.close()


def _worker(dsn: str, ops: int, conc: int, q: mp.Queue) -> None:
    async def go():
        settings = load_settings()
        pool = await appdb.create_pool(dsn, conc, conc)
        lat: list[float] = []
        fails = 0
        sem = asyncio.Semaphore(conc)

        async def one():
            nonlocal fails
            async with sem:
                t0 = time.perf_counter()
                try:
                    await inventory.reserve(pool, settings, uuid.uuid4(), {"HOT-1": 1}, 19.07, 72.88)
                    lat.append(time.perf_counter() - t0)
                except (inventory.OutOfStock, inventory.Contended):
                    fails += 1
        t0 = time.perf_counter()
        await asyncio.gather(*(one() for _ in range(ops)))
        q.put({"elapsed": time.perf_counter() - t0, "lat": lat, "fails": fails})
        await pool.close()
    asyncio.run(go())


def run_once(dsn: str, shards: int, ops: int, procs: int, conc: int) -> dict:
    asyncio.run(seed(dsn, shards, units=ops * 2))
    q: mp.Queue = mp.Queue()
    ps = [mp.Process(target=_worker, args=(dsn, ops // procs, conc, q)) for _ in range(procs)]
    t0 = time.perf_counter()
    for p in ps:
        p.start()
    results = [q.get() for _ in ps]
    for p in ps:
        p.join()
    wall = time.perf_counter() - t0
    lat = sorted(x for r in results for x in r["lat"])
    done = len(lat)
    return {
        "shards": shards, "ops": done, "failed": sum(r["fails"] for r in results),
        "wall_s": round(wall, 2), "throughput_ops_s": round(done / max(r["elapsed"] for r in results), 1),
        "p50_ms": round(lat[len(lat) // 2] * 1000, 1), "p95_ms": round(lat[int(len(lat) * .95)] * 1000, 1),
        "clients": procs * conc,
    }


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--dsn", default=os.environ.get("DATABASE_URL", "postgresql://postgres@127.0.0.1:5432/omnireserve_bench"))
    p.add_argument("--shards", type=int, nargs="+", default=[1, 8])
    p.add_argument("--ops", type=int, default=4000)
    p.add_argument("--procs", type=int, default=2)
    p.add_argument("--concurrency", type=int, default=32, help="in-flight reservations per process")
    p.add_argument("--repeat", type=int, default=3)
    p.add_argument("--out", default=str(OUT / "hot_sku_bench.json"))
    a = p.parse_args()
    rows = []
    for _ in range(a.repeat):
        for s in a.shards:
            r = run_once(a.dsn, s, a.ops, a.procs, a.concurrency)
            rows.append(r)
            print(json.dumps(r))
    best = {s: max(r["throughput_ops_s"] for r in rows if r["shards"] == s) for s in a.shards}
    med = {s: sorted(r["throughput_ops_s"] for r in rows if r["shards"] == s)[a.repeat // 2] for s in a.shards}
    base = med[a.shards[0]]
    print("\nmedian throughput (reservations/s):", med)
    for s in a.shards[1:]:
        print(f"shards={s}: {med[s] / base:.2f}x vs shards={a.shards[0]}")
    OUT.mkdir(exist_ok=True)
    Path(a.out).write_text(json.dumps({"runs": rows, "median": med, "best": best}, indent=1))


if __name__ == "__main__":
    main()
