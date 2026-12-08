"""Data generator (harness only).

Builds a deterministic fulfilment network modelled on an Indian fashion
retailer: 5 regional warehouses and 200 stores spread over 20 metro areas,
50 scarce flash-sale SKUs with ~1,200 units in total, store and warehouse
safety stock, and optional sharding of hot SKUs.

    python -m harness.generate_data --load            # write dataset + load DB
    python -m harness.generate_data --hot-skus 5 --shards 8 --load
"""
from __future__ import annotations

import argparse
import asyncio
import json
import os
import random
from pathlib import Path

# (city, lat, lon) - real coordinates so haversine distances are meaningful.
CITIES = [
    ("Mumbai", 19.076, 72.8777), ("Delhi", 28.6139, 77.209), ("Bengaluru", 12.9716, 77.5946),
    ("Hyderabad", 17.385, 78.4867), ("Chennai", 13.0827, 80.2707), ("Kolkata", 22.5726, 88.3639),
    ("Pune", 18.5204, 73.8567), ("Ahmedabad", 23.0225, 72.5714), ("Jaipur", 26.9124, 75.7873),
    ("Lucknow", 26.8467, 80.9462), ("Chandigarh", 30.7333, 76.7794), ("Kochi", 9.9312, 76.2673),
    ("Indore", 22.7196, 75.8577), ("Bhopal", 23.2599, 77.4126), ("Nagpur", 21.1458, 79.0882),
    ("Surat", 21.1702, 72.8311), ("Vizag", 17.6868, 83.2185), ("Coimbatore", 11.0168, 76.9558),
    ("Guwahati", 26.1445, 91.7362), ("Bhubaneswar", 20.2961, 85.8245),
]
WAREHOUSES = [
    ("W1-BHIWANDI", 19.2967, 73.0631), ("W2-GURUGRAM", 28.4595, 77.0266), ("W3-HOSKOTE", 13.0707, 77.7982),
    ("W4-KOLKATA", 22.6757, 88.0495), ("W5-HYDERABAD", 17.2403, 78.4294),
]

DEFAULT_OUT = Path(__file__).parent / "out" / "dataset.json"


def build(seed: int, n_skus: int, n_stores: int, target_units: int, hot_skus: int, shards: int) -> dict:
    rng = random.Random(seed)
    nodes = [{"node_id": w, "kind": "WAREHOUSE", "lat": lat, "lon": lon} for w, lat, lon in WAREHOUSES]
    for i in range(n_stores):
        city, lat, lon = CITIES[i % len(CITIES)]
        nodes.append({
            "node_id": f"S{i + 1:03d}-{city[:3].upper()}", "kind": "STORE",
            "lat": round(lat + rng.uniform(-0.15, 0.15), 5), "lon": round(lon + rng.uniform(-0.15, 0.15), 5),
        })
    skus = [{"sku": f"FS-{i + 1:03d}", "price_minor": rng.choice([79900, 99900, 129900, 149900, 199900, 249900])}
            for i in range(n_skus)]

    # Distribute ~target_units: ~60% in warehouses, the rest in a few stores per SKU.
    stock: list[dict] = []
    per_sku = target_units / n_skus
    stores = [n for n in nodes if n["kind"] == "STORE"]
    for s in skus:
        units = max(4, int(round(rng.gauss(per_sku, per_sku * 0.25))))
        wh_units = int(units * 0.6)
        wh_pick = rng.sample(WAREHOUSES, k=rng.randint(2, 4))
        cuts = sorted(rng.sample(range(1, max(2, wh_units)), k=min(len(wh_pick) - 1, max(1, wh_units - 1))))
        parts = [b - a for a, b in zip([0] + cuts, cuts + [wh_units], strict=True)]
        parts += [0] * (len(wh_pick) - len(parts))
        for (w, _, _), q in zip(wh_pick, parts, strict=True):
            if q > 0:
                stock.append({"sku": s["sku"], "node_id": w, "initial_qty": q, "safety_qty": rng.choice([0, 0, 1, 2])})
        remaining = units - wh_units
        while remaining > 0:
            st = rng.choice(stores)
            q = min(remaining, rng.randint(1, 4))
            remaining -= q
            existing = next((r for r in stock if r["sku"] == s["sku"] and r["node_id"] == st["node_id"]), None)
            if existing:
                existing["initial_qty"] += q
            else:
                stock.append({"sku": s["sku"], "node_id": st["node_id"], "initial_qty": q,
                              "safety_qty": rng.choice([0, 1, 1, 2])})
    # Hot SKUs = the first N (the load script sends most traffic to low SKU numbers).
    hot = {s["sku"] for s in skus[:hot_skus]}
    rows: list[dict] = []
    for r in stock:
        k = shards if (r["sku"] in hot and r["node_id"].startswith("W")) else 1
        rows.extend(split_shards(r, k))
    return {"seed": seed, "nodes": nodes, "skus": skus, "stock": rows,
            "hot_skus": sorted(hot), "shards": shards, "total_units": sum(r["initial_qty"] for r in rows)}


def split_shards(row: dict, k: int) -> list[dict]:
    """Split one (sku,node) row into k shard rows. Online units are spread evenly;
    all safety stock sits on shard 0. Sums are preserved exactly."""
    if k <= 1:
        return [{**row, "shard": 0}]
    online = max(row["initial_qty"] - row["safety_qty"], 0)
    base, extra = divmod(online, k)
    out = []
    for i in range(k):
        q = base + (1 if i < extra else 0)
        safety = row["safety_qty"] if i == 0 else 0
        out.append({**row, "shard": i, "initial_qty": q + (min(row["safety_qty"], row["initial_qty"]) if i == 0 else 0),
                    "safety_qty": safety})
    assert sum(r["initial_qty"] for r in out) == row["initial_qty"]
    return out


async def load(dsn: str, data: dict) -> None:
    from app import db
    pool = await db.create_pool(dsn, 1, 2)
    await db.migrate(pool)
    async with pool.acquire() as conn, conn.transaction():
        await conn.execute("TRUNCATE shipments, saga_log, orders, reservation_lines, reservations, "
                           "idempotency_keys, stock, skus, nodes CASCADE")
        await conn.executemany("INSERT INTO nodes(node_id, kind, lat, lon) VALUES ($1,$2,$3,$4)",
                               [(n["node_id"], n["kind"], n["lat"], n["lon"]) for n in data["nodes"]])
        await conn.executemany("INSERT INTO skus(sku, price_minor) VALUES ($1,$2)",
                               [(s["sku"], s["price_minor"]) for s in data["skus"]])
        await conn.executemany(
            "INSERT INTO stock(sku, node_id, shard, initial_qty, safety_qty) VALUES ($1,$2,$3,$4,$5)",
            [(r["sku"], r["node_id"], r["shard"], r["initial_qty"], r["safety_qty"]) for r in data["stock"]])
    await pool.close()


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--seed", type=int, default=42)
    p.add_argument("--skus", type=int, default=50)
    p.add_argument("--stores", type=int, default=200)
    p.add_argument("--units", type=int, default=1200)
    p.add_argument("--hot-skus", type=int, default=0)
    p.add_argument("--shards", type=int, default=1)
    p.add_argument("--out", type=Path, default=DEFAULT_OUT)
    p.add_argument("--load", action="store_true", help="truncate and load into DATABASE_URL")
    a = p.parse_args()
    data = build(a.seed, a.skus, a.stores, a.units, a.hot_skus, a.shards)
    a.out.parent.mkdir(parents=True, exist_ok=True)
    a.out.write_text(json.dumps(data, indent=1))
    print(f"dataset: {len(data['nodes'])} nodes, {len(data['skus'])} skus, {len(data['stock'])} stock rows, "
          f"{data['total_units']} units -> {a.out}")
    if a.load:
        asyncio.run(load(os.environ.get("DATABASE_URL", "postgresql://postgres:postgres@localhost:5432/omnireserve"), data))
        print("loaded into database")


if __name__ == "__main__":
    main()
