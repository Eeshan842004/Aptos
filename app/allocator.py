"""Fulfilment-node allocation: fewest shipments first, then shortest distance.

This module is pure (no I/O) so it can be unit-tested and benchmarked alone.

Problem
-------
Given demand {sku: qty} and candidate nodes, each with a distance to the
customer and online-available units per SKU (already net of safety stock and
other holds), pick a SET of nodes S and an assignment of units such that

    for every sku:  sum_{n in S} min(avail[n][sku], ...) >= demand[sku]

minimising, lexicographically,  ( |S| ,  sum_{n in S} distance[n] ,  sorted ids ).

Feasibility of a node set only depends on per-SKU sums (units of a SKU at a
node can only serve that SKU, and lines may be split across nodes), so
"does S cover the order?" is a cheap check. Choosing the smallest S is a
multi-cover / set-cover problem, which is NP-hard in general, so a naive
"nearest node per line" greedy splits orders unnecessarily (PDF example: it
picks W1+S7 when W2 alone ships everything).

Algorithm
---------
Iterative deepening on k = number of shipments, starting from a proven lower
bound. For each k, an exact depth-first branch-and-bound:

* Branching: pick the uncovered SKU with the FEWEST remaining suppliers
  (most constrained first). Any completion must include one of its suppliers,
  so branch over them in (distance, id) order; branch i excludes suppliers
  0..i-1 from the rest of that subtree. This enumerates each subset at most
  once, and is complete.
* Distance bound: suppliers are tried in increasing distance, so once
  dist_so_far + dist(candidate) cannot beat the incumbent, the loop stops.
* Coverage bound: for every uncovered SKU, the `slots_left` largest remaining
  supplies must reach the deficit, otherwise the subtree is infeasible.

The first k with any feasible set is the minimum number of shipments (all
smaller k were exhausted). Within that k the search is exact for distance.

Cost bound: the search is capped by `max_expansions` and `time_limit_ms`.
If the cap is hit, we return the best of: the plan found so far, greedy set
cover, and nearest-per-line, and mark the result
`proven_optimal = False`. The plan is therefore never worse than either greedy.
"""
from __future__ import annotations

import math
import time
from dataclasses import dataclass, field
from typing import Mapping, Sequence


@dataclass(frozen=True)
class NodeStock:
    node_id: str
    distance_m: int                 # integer metres: deterministic comparisons, no float noise
    available: Mapping[str, int]    # online-available units per SKU (>= 0)


@dataclass(frozen=True)
class Assignment:
    node_id: str
    sku: str
    qty: int


@dataclass
class SearchStats:
    expansions: int = 0
    elapsed_ms: float = 0.0
    lower_bound_shipments: int = 0
    proven_optimal: bool = True
    truncated_reason: str | None = None


@dataclass
class Plan:
    nodes: tuple[str, ...]                      # chosen nodes, sorted by (distance, id)
    assignments: tuple[Assignment, ...]         # sorted by (sku, distance, node id)
    total_distance_m: int
    stats: SearchStats = field(default_factory=SearchStats)
    method: str = "exact"                       # "exact" | "greedy_fallback"

    @property
    def shipments(self) -> int:
        return len(self.nodes)


@dataclass
class Infeasible:
    shortages: dict[str, dict[str, int]]   # sku -> {"requested": q, "available": a}


def haversine_m(lat1: float, lon1: float, lat2: float, lon2: float) -> int:
    """Great-circle distance in whole metres."""
    r = 6_371_000.0
    p1, p2 = math.radians(lat1), math.radians(lat2)
    dp = p2 - p1
    dl = math.radians(lon2 - lon1)
    a = math.sin(dp / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dl / 2) ** 2
    return int(round(2 * r * math.asin(math.sqrt(a))))


# --------------------------------------------------------------------------- helpers

def _prepare(demand: Mapping[str, int], nodes: Sequence[NodeStock]) -> list[NodeStock]:
    """Keep only nodes that can supply something we need; cap supply at demand.
    Sorted by (distance, id) which every later step relies on for determinism."""
    useful: list[NodeStock] = []
    for n in nodes:
        capped = {s: min(n.available.get(s, 0), q) for s, q in demand.items() if n.available.get(s, 0) > 0}
        if capped:
            useful.append(NodeStock(n.node_id, n.distance_m, capped))
    useful.sort(key=lambda n: (n.distance_m, n.node_id))
    return useful


def _assign(demand: Mapping[str, int], chosen: Sequence[NodeStock]) -> tuple[Assignment, ...]:
    """Given a feasible node set, assign units nearest-first, deterministically.
    Any node that ends up with nothing is dropped by the caller."""
    out: list[Assignment] = []
    for sku in sorted(demand):
        need = demand[sku]
        for n in chosen:  # chosen is sorted by (distance, id)
            if need == 0:
                break
            take = min(n.available.get(sku, 0), need)
            if take > 0:
                out.append(Assignment(n.node_id, sku, take))
                need -= take
        assert need == 0, "assign called with an infeasible node set"
    return tuple(out)


def _make_plan(demand, chosen: Sequence[NodeStock], stats: SearchStats, method: str) -> Plan:
    chosen = sorted(chosen, key=lambda n: (n.distance_m, n.node_id))
    assignments = _assign(demand, chosen)
    used = {a.node_id for a in assignments}
    final = [n for n in chosen if n.node_id in used]
    return Plan(
        nodes=tuple(n.node_id for n in final),
        assignments=assignments,
        total_distance_m=sum(n.distance_m for n in final),
        stats=stats,
        method=method,
    )


def check_feasible(demand: Mapping[str, int], nodes: Sequence[NodeStock]) -> Infeasible | None:
    shortages = {}
    for sku, q in sorted(demand.items()):
        have = sum(n.available.get(sku, 0) for n in nodes)
        if have < q:
            shortages[sku] = {"requested": q, "available": have}
    return Infeasible(shortages) if shortages else None


def shipment_lower_bound(demand: Mapping[str, int], nodes: Sequence[NodeStock]) -> int:
    """For each SKU alone, the fewest nodes that could cover it; the max over SKUs
    is a valid lower bound on the number of shipments for the whole order."""
    lb = 1
    for sku, q in demand.items():
        supplies = sorted((n.available.get(sku, 0) for n in nodes), reverse=True)
        total, count = 0, 0
        for s in supplies:
            if total >= q:
                break
            total += s
            count += 1
        lb = max(lb, count)
    return lb


# --------------------------------------------------------------------------- baselines

def greedy_nearest_per_line(demand: Mapping[str, int], nodes: Sequence[NodeStock]) -> Plan | Infeasible:
    """The naive baseline from the problem statement: for each line independently,
    take units from the nearest node that has any, spilling to the next nearest."""
    infeasible = check_feasible(demand, nodes)
    if infeasible:
        return infeasible
    ordered = _prepare(demand, nodes)
    out: list[Assignment] = []
    for sku in sorted(demand):
        need = demand[sku]
        for n in ordered:
            if need == 0:
                break
            take = min(n.available.get(sku, 0), need)
            if take:
                out.append(Assignment(n.node_id, sku, take))
                need -= take
    dist = {n.node_id: n.distance_m for n in ordered}
    used = sorted({a.node_id for a in out}, key=lambda i: (dist[i], i))
    return Plan(tuple(used), tuple(out), sum(dist[i] for i in used), SearchStats(proven_optimal=False), "greedy_nearest")


def greedy_set_cover(demand: Mapping[str, int], nodes: Sequence[NodeStock]) -> Plan | Infeasible:
    """A stronger classic baseline: repeatedly pick the node covering the most
    remaining units (ties: nearer, then id). Used as the fallback plan."""
    infeasible = check_feasible(demand, nodes)
    if infeasible:
        return infeasible
    ordered = _prepare(demand, nodes)
    deficit = dict(demand)
    chosen: list[NodeStock] = []
    remaining = list(ordered)
    while any(deficit.values()):
        best, best_key = None, None
        for n in remaining:
            gain = sum(min(n.available.get(s, 0), d) for s, d in deficit.items() if d)
            if gain == 0:
                continue
            key = (-gain, n.distance_m, n.node_id)
            if best_key is None or key < best_key:
                best, best_key = n, key
        assert best is not None
        chosen.append(best)
        remaining.remove(best)
        for s in deficit:
            deficit[s] -= min(best.available.get(s, 0), deficit[s])
    return _make_plan(demand, chosen, SearchStats(proven_optimal=False), "greedy_set_cover")


# --------------------------------------------------------------------------- exact search

class _Budget(Exception):
    pass


def allocate(
    demand: Mapping[str, int],
    nodes: Sequence[NodeStock],
    *,
    max_expansions: int = 20_000,
    time_limit_ms: float = 50.0,
) -> Plan | Infeasible:
    """Return the lexicographically best plan (shipments, distance, ids) or Infeasible."""
    demand = {s: q for s, q in demand.items() if q > 0}
    if not demand:
        raise ValueError("empty demand")
    infeasible = check_feasible(demand, nodes)
    if infeasible:
        return infeasible

    t0 = time.perf_counter()
    deadline = t0 + time_limit_ms / 1000.0
    cand = _prepare(demand, nodes)
    stats = SearchStats(lower_bound_shipments=shipment_lower_bound(demand, cand))
    suppliers: dict[str, list[int]] = {
        s: [i for i, n in enumerate(cand) if n.available.get(s, 0) > 0] for s in demand
    }

    greedy = greedy_set_cover(demand, cand)
    assert isinstance(greedy, Plan)

    best: dict = {"key": None, "set": None}

    def consider(chosen_idx: list[int], dist: int) -> None:
        ids = tuple(sorted(cand[i].node_id for i in chosen_idx))
        key = (dist, ids)
        if best["key"] is None or key < best["key"]:
            best["key"], best["set"] = key, list(chosen_idx)

    def search(deficit: dict[str, int], chosen: list[int], dist: int, banned: frozenset[int], slots: int) -> None:
        stats.expansions += 1
        if stats.expansions > max_expansions:
            raise _Budget("max_expansions")
        if (stats.expansions & 255) == 0 and time.perf_counter() > deadline:
            raise _Budget("time_limit")

        open_skus = [s for s, d in deficit.items() if d > 0]
        if not open_skus:
            consider(chosen, dist)
            return
        if slots == 0:
            return

        # Coverage bound: with `slots` more nodes, can each open SKU still be covered?
        live: dict[str, list[int]] = {}
        for s in open_skus:
            idx = [i for i in suppliers[s] if i not in banned and i not in chosen]
            top = sorted((cand[i].available[s] for i in idx), reverse=True)[:slots]
            if sum(top) < deficit[s]:
                return
            live[s] = idx

        # Branch on the most constrained open SKU (fewest live suppliers).
        pivot = min(open_skus, key=lambda s: (len(live[s]), s))
        local_banned = set(banned)
        for i in live[pivot]:                        # already in (distance, id) order
            n = cand[i]
            if best["key"] is not None and dist + n.distance_m > best["key"][0]:
                break                                # every later candidate is farther
            new_deficit = {s: d - min(n.available.get(s, 0), d) for s, d in deficit.items()}
            chosen.append(i)
            search(new_deficit, chosen, dist + n.distance_m, frozenset(local_banned), slots - 1)
            chosen.pop()
            local_banned.add(i)                      # later branches exclude earlier picks

    found_k = None
    try:
        for k in range(stats.lower_bound_shipments, greedy.shipments + 1):
            search(dict(demand), [], 0, frozenset(), k)
            if best["set"] is not None:
                found_k = k
                break
    except _Budget as exc:
        stats.proven_optimal = False
        stats.truncated_reason = str(exc)

    stats.elapsed_ms = round((time.perf_counter() - t0) * 1000, 3)

    exact_plan = _make_plan(demand, [cand[i] for i in best["set"]], stats, "exact") if best["set"] is not None else None
    if exact_plan is not None and found_k is not None:
        return exact_plan                                   # proven optimal
    # Budget hit: return the best of {partial exact, greedy set cover, nearest-per-line},
    # so the result is never worse than either baseline.
    nearest = greedy_nearest_per_line(demand, cand)
    assert isinstance(nearest, Plan)
    options = [p for p in (exact_plan, greedy, nearest) if p is not None]
    chosen = min(options, key=lambda p: (p.shipments, p.total_distance_m, tuple(sorted(p.nodes))))
    if chosen is not exact_plan:
        chosen.stats, chosen.method = stats, "greedy_fallback"
    return chosen
