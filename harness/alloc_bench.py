"""Split-shipment allocation benchmark (harness only).

Builds a fixed, seeded set of multi-line orders against a static stock picture
and compares three planners on exactly the same inputs:

  * greedy_nearest  - the naive baseline from the problem statement
                      ("nearest node per line")              <- printed baseline
  * greedy_cover    - classic greedy set cover (stronger baseline)
  * exact (ours)    - iterative deepening + branch-and-bound, budgeted

Reports split-shipment rate (orders shipped in >1 parcel), mean shipments,
mean distance, search time percentiles and how often the search proved
optimality. Exit code 1 if ours is not strictly below the greedy baseline.

    python -m harness.alloc_bench --orders 2000
"""
from __future__ import annotations

import argparse
import json
import random
import statistics
from pathlib import Path

from app.allocator import NodeStock, Plan, allocate, greedy_nearest_per_line, greedy_set_cover, haversine_m
from harness.generate_data import CITIES, build

OUT = Path(__file__).parent / "out"


def make_network(seed: int) -> tuple[list[dict], dict[str, dict[str, int]]]:
    """Stock picture for the allocation set: warehouses carry a broad range,
    stores a narrow local assortment. Online-available units (net of safety)."""
    rng = random.Random(seed)
    data = build(seed, 50, 200, 1200, 0, 1)
    nodes = data["nodes"]
    skus = [s["sku"] for s in data["skus"]]
    avail: dict[str, dict[str, int]] = {}
    for n in nodes:
        if n["kind"] == "WAREHOUSE":
            carried = rng.sample(skus, k=rng.randint(20, 35))
            avail[n["node_id"]] = {s: rng.randint(1, 12) for s in carried}
        else:
            carried = rng.sample(skus, k=rng.randint(3, 10))
            avail[n["node_id"]] = {s: rng.randint(1, 3) for s in carried}
    return nodes, avail


def make_orders(seed: int, n: int, skus: list[str]) -> list[dict]:
    rng = random.Random(seed + 1)
    orders = []
    for _ in range(n):
        k = rng.choices([2, 3, 4, 5], weights=[40, 30, 20, 10])[0]
        lines = {s: rng.choices([1, 2], weights=[80, 20])[0] for s in rng.sample(skus, k)}
        _, lat, lon = rng.choice(CITIES)
        orders.append({"lines": lines, "lat": lat + rng.uniform(-0.2, 0.2), "lon": lon + rng.uniform(-0.2, 0.2)})
    return orders


def pct(xs, p):
    xs = sorted(xs)
    return round(xs[min(len(xs) - 1, int(p * len(xs)))], 3) if xs else None


def run(seed: int, n_orders: int, max_expansions: int, time_limit_ms: float) -> dict:
    nodes, avail = make_network(seed)
    skus = sorted({s for a in avail.values() for s in a})
    orders = make_orders(seed, n_orders, skus)
    res = {name: {"shipments": [], "distance": [], "split": 0} for name in ("greedy_nearest", "greedy_cover", "exact")}
    times, proven, strictly_fewer, worse = [], 0, 0, 0
    feasible = 0
    for o in orders:
        stock = [NodeStock(n["node_id"], haversine_m(o["lat"], o["lon"], n["lat"], n["lon"]), avail[n["node_id"]])
                 for n in nodes]
        exact = allocate(o["lines"], stock, max_expansions=max_expansions, time_limit_ms=time_limit_ms)
        if not isinstance(exact, Plan):
            continue
        feasible += 1
        g1 = greedy_nearest_per_line(o["lines"], stock)
        g2 = greedy_set_cover(o["lines"], stock)
        for name, plan in (("greedy_nearest", g1), ("greedy_cover", g2), ("exact", exact)):
            res[name]["shipments"].append(plan.shipments)
            res[name]["distance"].append(plan.total_distance_m / 1000)
            res[name]["split"] += plan.shipments > 1
        times.append(exact.stats.elapsed_ms)
        proven += exact.stats.proven_optimal
        strictly_fewer += exact.shipments < g1.shipments
        worse += exact.shipments > min(g1.shipments, g2.shipments)
    table = {
        name: {
            "split_shipment_rate_pct": round(100 * r["split"] / feasible, 2),
            "mean_shipments": round(statistics.mean(r["shipments"]), 3),
            "mean_distance_km": round(statistics.mean(r["distance"]), 1),
        }
        for name, r in res.items()
    }
    return {
        "seed": seed, "orders": n_orders, "feasible_orders": feasible,
        "budget": {"max_expansions": max_expansions, "time_limit_ms": time_limit_ms},
        "results": table,
        "exact_search_ms": {"p50": pct(times, .5), "p95": pct(times, .95), "p99": pct(times, .99), "max": max(times)},
        "proven_optimal_pct": round(100 * proven / feasible, 2),
        "orders_with_fewer_shipments_than_greedy": strictly_fewer,
        "orders_where_exact_worse_than_any_greedy": worse,
    }


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--seed", type=int, default=2027)
    p.add_argument("--orders", type=int, default=2000)
    p.add_argument("--max-expansions", type=int, default=20000)
    p.add_argument("--time-limit-ms", type=float, default=50)
    p.add_argument("--out", default=str(OUT / "alloc_bench.json"))
    a = p.parse_args()
    r = run(a.seed, a.orders, a.max_expansions, a.time_limit_ms)
    OUT.mkdir(exist_ok=True)
    Path(a.out).write_text(json.dumps(r, indent=1))
    g, e = r["results"]["greedy_nearest"], r["results"]["exact"]
    print(f"Allocation set: {r['feasible_orders']} feasible orders (seed {r['seed']})")
    print(f"{'planner':<16}{'split rate':>12}{'mean ships':>12}{'mean km':>10}")
    for name, row in r["results"].items():
        print(f"{name:<16}{row['split_shipment_rate_pct']:>11}%{row['mean_shipments']:>12}{row['mean_distance_km']:>10}")
    print(f"GREEDY BASELINE split-shipment rate: {g['split_shipment_rate_pct']}%   OURS: {e['split_shipment_rate_pct']}%")
    print(f"exact search ms p50/p95/p99/max: {r['exact_search_ms']}  proven optimal: {r['proven_optimal_pct']}%")
    print(f"orders with fewer shipments than greedy: {r['orders_with_fewer_shipments_than_greedy']}; "
          f"orders worse than any greedy: {r['orders_where_exact_worse_than_any_greedy']}")
    ok = e["split_shipment_rate_pct"] < g["split_shipment_rate_pct"] and r["orders_where_exact_worse_than_any_greedy"] == 0
    print("LEVEL 2 (strictly below greedy):", "PASS" if ok else "FAIL")
    raise SystemExit(0 if ok else 1)


if __name__ == "__main__":
    main()
