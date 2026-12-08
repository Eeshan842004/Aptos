"""Stock holds: reserve, release (expiry / compensation) and commit-to-sold.

Concurrency model (the "zero oversell without a global lock" hard core)
-----------------------------------------------------------------------
* No table lock and no global mutex. Each stock row (sku, node, shard) is
  changed by a single conditional UPDATE:

      UPDATE stock SET reserved = reserved + q
      WHERE <row> AND initial_qty - safety_qty - reserved - sold >= q

  Postgres takes a row lock for the UPDATE and re-checks the WHERE clause
  against the latest committed version if another transaction got there
  first. So two replicas racing for the last unit serialise on that ONE row;
  exactly one UPDATE matches, the other matches 0 rows.
* The allocation plan is computed from an unlocked snapshot (optimistic).
  If any conditional UPDATE matches 0 rows the whole transaction rolls back
  and we re-plan from a fresh snapshot (bounded retries).
* Every transaction that keeps locks holds them in primary-key order
  (sku, node, shard): reservers sort their lines, releasers and the commit use
  ORDER BY ... FOR UPDATE, shard spill is ascending, and out-of-order single-shard
  attempts run in savepoints that are rolled back on a miss. That rules out
  lock-order deadlocks; they are still caught and retried, belt and braces.
* CHECK constraints on the table make an oversell or a safety-stock breach
  impossible to commit even if this code had a bug.
"""
from __future__ import annotations

import asyncio
import random
import uuid
from dataclasses import dataclass
from typing import Any

import asyncpg

from app import metrics
from app.allocator import Infeasible, NodeStock, Plan, allocate, greedy_nearest_per_line, haversine_m
from app.config import Settings


class OutOfStock(Exception):
    def __init__(self, shortages: dict[str, dict[str, int]]):
        super().__init__("out of stock")
        self.shortages = shortages


class Contended(Exception):
    """Stock exists but every optimistic attempt lost a race. Retryable (HTTP 503)."""


class _Conflict(Exception):
    """A stock row changed between snapshot and update; re-plan."""


class _ShardMiss(Exception):
    """One shard row could not take the whole quantity; roll its savepoint back."""


@dataclass
class Snapshot:
    nodes: list[NodeStock]
    shard_free: dict[tuple[str, str], list[tuple[int, int]]]  # (sku,node) -> [(shard, online_free)]
    blocked_by_safety: list[dict[str, Any]]
    node_meta: dict[str, int]                                  # node -> distance_m


# --------------------------------------------------------------------------- snapshot

async def load_snapshot(conn: asyncpg.Connection, skus: list[str], lat: float, lon: float) -> Snapshot:
    rows = await conn.fetch(
        """
        SELECT s.sku, s.node_id, s.shard, n.lat, n.lon, s.safety_qty,
               s.initial_qty - s.reserved - s.sold                         AS physical_free,
               GREATEST(s.initial_qty - s.safety_qty - s.reserved - s.sold, 0) AS online_free
        FROM stock s JOIN nodes n USING (node_id)
        WHERE s.sku = ANY($1::text[])
        """,
        skus,
    )
    per_node: dict[str, dict[str, int]] = {}
    dist: dict[str, int] = {}
    shard_free: dict[tuple[str, str], list[tuple[int, int]]] = {}
    phys: dict[tuple[str, str], tuple[int, int]] = {}
    for r in rows:
        node, sku = r["node_id"], r["sku"]
        if node not in dist:
            dist[node] = haversine_m(lat, lon, r["lat"], r["lon"])
        per_node.setdefault(node, {})
        per_node[node][sku] = per_node[node].get(sku, 0) + r["online_free"]
        shard_free.setdefault((sku, node), []).append((r["shard"], r["online_free"]))
        p, s = phys.get((sku, node), (0, 0))
        phys[(sku, node)] = (p + r["physical_free"], s + r["safety_qty"])
    blocked = [
        {"node_id": node, "sku": sku, "physical_free": p, "safety_qty": s, "online_free": per_node[node][sku]}
        for (sku, node), (p, s) in sorted(phys.items())
        if p > 0 and per_node[node][sku] == 0
    ]
    nodes = [NodeStock(n, dist[n], av) for n, av in per_node.items() if any(v > 0 for v in av.values())]
    for v in shard_free.values():
        v.sort()
    return Snapshot(nodes, shard_free, blocked, dist)


# --------------------------------------------------------------------------- take / release

_ONLINE_FREE = "initial_qty - safety_qty - reserved - sold"


async def _take(conn: asyncpg.Connection, sku: str, node: str, qty: int, shards: list[tuple[int, int]]) -> list[tuple[int, int]]:
    """Reserve qty units of (sku,node) across its shard rows. Returns [(shard, qty)].
    Raises _Conflict if the rows no longer have enough free units."""
    if len(shards) == 1:
        shard = shards[0][0]
        ok = await conn.fetchval(
            f"UPDATE stock SET reserved = reserved + $4 WHERE sku=$1 AND node_id=$2 AND shard=$3 "
            f"AND {_ONLINE_FREE} >= $4 RETURNING shard",
            sku, node, shard, qty,
        )
        if ok is None:
            raise _Conflict()
        return [(shard, qty)]

    # Hot SKU with several shard rows: first try ONE shard that can take it all,
    # in random order so concurrent shoppers spread across rows. Each attempt runs in
    # a SAVEPOINT: a conditional UPDATE that waited on a row and then matched 0 rows
    # still holds that row lock, and keeping it would break primary-key lock order
    # (deadlock risk against commit_sold). Rolling back the savepoint releases it.
    singles = [s for s, free in shards if free >= qty]
    random.shuffle(singles)
    for shard in singles:
        try:
            async with conn.transaction():          # nested -> SAVEPOINT
                ok = await conn.fetchval(
                    f"UPDATE stock SET reserved = reserved + $4 WHERE sku=$1 AND node_id=$2 AND shard=$3 "
                    f"AND {_ONLINE_FREE} >= $4 RETURNING shard",
                    sku, node, shard, qty,
                )
                if ok is None:
                    raise _ShardMiss()
            return [(shard, qty)]
        except _ShardMiss:
            continue
    # Otherwise spill across shards in ascending shard order (deadlock-safe ordering).
    remaining, taken = qty, []
    for shard, _ in shards:
        if remaining == 0:
            break
        got = await conn.fetchval(
            f"""
            WITH t AS (
                SELECT LEAST({_ONLINE_FREE}, $4) AS take FROM stock
                WHERE sku=$1 AND node_id=$2 AND shard=$3 FOR UPDATE
            )
            UPDATE stock s SET reserved = s.reserved + t.take FROM t
            WHERE s.sku=$1 AND s.node_id=$2 AND s.shard=$3 AND t.take > 0
            RETURNING t.take
            """,
            sku, node, shard, remaining,
        )
        if got:
            taken.append((shard, got))
            remaining -= got
    if remaining:
        raise _Conflict()
    return taken


async def _lock_stock_rows(conn: asyncpg.Connection, reservation_ids: list[uuid.UUID]) -> list[asyncpg.Record]:
    """Aggregate the lines of these reservations and lock their stock rows in PK order."""
    return await conn.fetch(
        """
        WITH agg AS (
            SELECT sku, node_id, shard, SUM(qty)::int AS qty
            FROM reservation_lines WHERE reservation_id = ANY($1::uuid[])
            GROUP BY sku, node_id, shard
        )
        SELECT a.sku, a.node_id, a.shard, a.qty
        FROM stock s JOIN agg a USING (sku, node_id, shard)
        ORDER BY s.sku, s.node_id, s.shard
        FOR UPDATE OF s
        """,
        reservation_ids,
    )


async def release(conn: asyncpg.Connection, reservation_ids: list[uuid.UUID], *, from_status: str, to_status: str) -> int:
    """Return held units to available stock. Must run inside a transaction.
    Guarded by from_status so a reservation can never be released twice."""
    ids = await conn.fetch(
        "SELECT reservation_id FROM reservations WHERE reservation_id = ANY($1::uuid[]) AND status = $2 "
        "ORDER BY reservation_id FOR UPDATE",
        reservation_ids, from_status,
    )
    ids = [r["reservation_id"] for r in ids]
    if not ids:
        return 0
    rows = await _lock_stock_rows(conn, ids)
    if rows:
        await conn.executemany(
            "UPDATE stock SET reserved = reserved - $4 WHERE sku=$1 AND node_id=$2 AND shard=$3",
            [(r["sku"], r["node_id"], r["shard"], r["qty"]) for r in rows],
        )
    await conn.execute(
        "UPDATE reservations SET status=$2, closed_at=now() WHERE reservation_id = ANY($1::uuid[])",
        ids, to_status,
    )
    return len(ids)


async def commit_sold(conn: asyncpg.Connection, reservation_id: uuid.UUID, order_id: uuid.UUID) -> list[dict]:
    """Turn a CHECKOUT hold into sold units and shipments. Must run inside a transaction.
    reserved -> sold is a single row update, so sold+reserved+available is unchanged."""
    res = await conn.fetchrow(
        "SELECT allocation FROM reservations WHERE reservation_id=$1 AND status='CHECKOUT' FOR UPDATE",
        reservation_id,
    )
    if res is None:
        raise RuntimeError("reservation not in CHECKOUT state")
    rows = await _lock_stock_rows(conn, [reservation_id])
    await conn.executemany(
        "UPDATE stock SET reserved = reserved - $4, sold = sold + $4 WHERE sku=$1 AND node_id=$2 AND shard=$3",
        [(r["sku"], r["node_id"], r["shard"], r["qty"]) for r in rows],
    )
    dist = {n["node_id"]: n["distance_m"] for n in res["allocation"]["plan"]["nodes"]}
    per_node_sku: dict[tuple[str, str], int] = {}
    for r in rows:
        k = (r["node_id"], r["sku"])
        per_node_sku[k] = per_node_sku.get(k, 0) + r["qty"]
    await conn.executemany(
        "INSERT INTO shipments(order_id, node_id, sku, qty, distance_m) VALUES ($1,$2,$3,$4,$5)",
        [(order_id, n, s, q, dist[n]) for (n, s), q in sorted(per_node_sku.items())],
    )
    await conn.execute(
        "UPDATE reservations SET status='CONSUMED', closed_at=now() WHERE reservation_id=$1", reservation_id
    )
    return shipments_view(res["allocation"])


# --------------------------------------------------------------------------- reserve

def _explanation(plan: Plan, snap: Snapshot, demand: dict[str, int], lat: float, lon: float, attempt: int) -> dict:
    greedy = greedy_nearest_per_line(demand, snap.nodes)
    by_node: dict[str, list[dict]] = {}
    for a in plan.assignments:
        by_node.setdefault(a.node_id, []).append({"sku": a.sku, "qty": a.qty})
    chosen = set(plan.nodes)
    farthest = max(snap.node_meta[n] for n in plan.nodes)
    nearer_not_chosen = sorted(
        (n for n in snap.nodes
         if n.node_id not in chosen and n.distance_m < farthest and any(n.available.get(s, 0) for s in demand)),
        key=lambda n: (n.distance_m, n.node_id),
    )[:5]
    nodes_view = []
    for n in plan.nodes:
        lines = by_node[n]
        shipped = ", ".join(f"{line['sku']}x{line['qty']}" for line in lines)
        nodes_view.append({
            "node_id": n,
            "distance_m": snap.node_meta[n],
            "lines": lines,
            "why": (
                f"ships {shipped}; member of the "
                f"{'proven ' if plan.stats.proven_optimal else ''}minimum-shipment set "
                f"({plan.shipments} shipment(s), lower bound {plan.stats.lower_bound_shipments}) "
                f"with the least total distance"
            ),
        })
    return {
        "objective": "minimise shipments, then total distance (metres), then node ids",
        "ship_to": {"lat": lat, "lon": lon},
        "plan": {
            "method": plan.method,
            "shipments": plan.shipments,
            "total_distance_m": plan.total_distance_m,
            "nodes": nodes_view,
        },
        "search": {
            "candidate_nodes": len(snap.nodes),
            "expansions": plan.stats.expansions,
            "elapsed_ms": plan.stats.elapsed_ms,
            "lower_bound_shipments": plan.stats.lower_bound_shipments,
            "proven_optimal": plan.stats.proven_optimal,
            "truncated_reason": plan.stats.truncated_reason,
            "optimistic_attempt": attempt,
        },
        "baseline_nearest_per_line": None if isinstance(greedy, Infeasible) else {
            "shipments": greedy.shipments,
            "total_distance_m": greedy.total_distance_m,
            "nodes": list(greedy.nodes),
        },
        "rejected_nearer_nodes": [
            {
                "node_id": n.node_id,
                "distance_m": n.distance_m,
                "had": {s: n.available[s] for s in sorted(demand) if n.available.get(s, 0)},
                "reason": (f"no plan using it ships in {plan.shipments} shipment(s) at lower total distance"
                           if plan.stats.proven_optimal else
                           "not in the best plan found within the search budget (optimality not proven)"),
            }
            for n in nearer_not_chosen
        ],
        "excluded_by_safety_stock": snap.blocked_by_safety[:20],
    }


def shipments_view(allocation: dict) -> list[dict]:
    return [
        {"node_id": n["node_id"], "distance_m": n["distance_m"], "lines": n["lines"]}
        for n in allocation["plan"]["nodes"]
    ]


def reservation_view(row: asyncpg.Record | dict) -> dict:
    return {
        "reservation_id": str(row["reservation_id"]),
        "status": row["status"],
        "expires_at": row["expires_at"].isoformat(),
        "lines": row["request_lines"],
        "shipments": shipments_view(row["allocation"]),
        "total_distance_m": row["allocation"]["plan"]["total_distance_m"],
    }


async def get_reservation(conn: asyncpg.Connection, reservation_id: uuid.UUID) -> asyncpg.Record | None:
    return await conn.fetchrow("SELECT * FROM reservations WHERE reservation_id=$1", reservation_id)


async def reserve(
    pool: asyncpg.Pool,
    settings: Settings,
    reservation_id: uuid.UUID,
    demand: dict[str, int],
    lat: float,
    lon: float,
) -> asyncpg.Record:
    """Create an ACTIVE hold for the whole cart, or raise OutOfStock / Contended.
    Idempotent on reservation_id: if it already exists it is returned as is."""
    async with pool.acquire() as conn:
        existing = await get_reservation(conn, reservation_id)
        if existing:
            return existing
        skus = sorted(demand)
        for attempt in range(1, settings.reserve_max_attempts + 1):
            snap = await load_snapshot(conn, skus, lat, lon)
            plan = allocate(
                demand, snap.nodes,
                max_expansions=settings.alloc_max_expansions, time_limit_ms=settings.alloc_time_limit_ms,
            )
            metrics.ALLOC_SECONDS.observe(getattr(getattr(plan, "stats", None), "elapsed_ms", 0) / 1000)
            if isinstance(plan, Infeasible):
                raise OutOfStock(plan.shortages)
            # Built BEFORE taking row locks: lock hold time is only the UPDATEs + INSERTs + COMMIT.
            allocation = _explanation(plan, snap, demand, lat, lon, attempt)
            try:
                async with conn.transaction():
                    taken: list[tuple[str, str, int, int]] = []
                    for a in sorted(plan.assignments, key=lambda a: (a.sku, a.node_id)):
                        for shard, q in await _take(conn, a.sku, a.node_id, a.qty, snap.shard_free[(a.sku, a.node_id)]):
                            taken.append((a.sku, a.node_id, shard, q))
                    row = await conn.fetchrow(
                        """
                        INSERT INTO reservations(reservation_id, status, ship_to_lat, ship_to_lon, request_lines,
                                                 allocation, expires_at)
                        VALUES ($1, 'ACTIVE', $2, $3, $4, $5, now() + make_interval(secs => $6))
                        RETURNING *
                        """,
                        reservation_id, lat, lon,
                        [{"sku": s, "qty": demand[s]} for s in skus], allocation, settings.reservation_ttl_s,
                    )
                    await conn.executemany(
                        "INSERT INTO reservation_lines(reservation_id, sku, node_id, shard, qty) VALUES ($1,$2,$3,$4,$5)",
                        [(reservation_id, s, n, sh, q) for s, n, sh, q in taken],
                    )
                metrics.RESERVATIONS.labels("created").inc()
                metrics.ALLOC_SHIPMENTS.observe(plan.shipments)
                return row
            except _Conflict:
                metrics.RESERVE_CONFLICTS.inc()
            except asyncpg.DeadlockDetectedError:
                metrics.RESERVE_CONFLICTS.inc()
            except asyncpg.UniqueViolationError:
                # A concurrent driver with the same id won; return its row.
                existing = await get_reservation(conn, reservation_id)
                if existing:
                    return existing
                raise
            await asyncio.sleep(random.uniform(0, 0.005 * attempt))
        metrics.RESERVATIONS.labels("contended").inc()
        raise Contended()


async def sweep_expired(pool: asyncpg.Pool, batch: int = 500) -> int:
    """Release ACTIVE holds whose expiry passed. Runs on every replica; SKIP LOCKED
    means two sweepers never fight over (or double-release) the same hold.
    Uses the database clock, so replica clock skew cannot expire holds early."""
    async with pool.acquire() as conn:
        async with conn.transaction():
            due = await conn.fetch(
                "SELECT reservation_id FROM reservations WHERE status='ACTIVE' AND expires_at <= now() "
                "ORDER BY expires_at LIMIT $1 FOR UPDATE SKIP LOCKED",
                batch,
            )
            if not due:
                return 0
            n = await release(conn, [r["reservation_id"] for r in due], from_status="ACTIVE", to_status="EXPIRED")
    metrics.RESERVATIONS.labels("expired").inc(n)
    return n
