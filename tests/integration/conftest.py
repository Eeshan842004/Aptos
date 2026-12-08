"""Integration fixtures: a real Postgres database, the mock payment provider and
TWO application replicas started as separate OS processes (so tests can race
them against each other and kill -9 them). Timers are shortened so expiry,
leases and reconciliation happen in seconds instead of minutes."""
from __future__ import annotations

import asyncio
import os
import signal
import subprocess
import sys
import time
from pathlib import Path

import asyncpg
import httpx
import pytest

ROOT = Path(__file__).resolve().parents[2]
ADMIN_DSN = os.environ.get("TEST_ADMIN_DSN", "postgresql://postgres@127.0.0.1:5432/postgres")
TEST_DB = "omnireserve_test"
TEST_DSN = ADMIN_DSN.rsplit("/", 1)[0] + f"/{TEST_DB}"
PAY_PORT, R1, R2, R3 = 9100, 8101, 8102, 8103

FAST_ENV = {
    "DATABASE_URL": TEST_DSN,
    "PAYMENT_URL": f"http://127.0.0.1:{PAY_PORT}",
    "RESERVATION_TTL_SECONDS": "3",
    "PAYMENT_TIMEOUT_SECONDS": "1.0",
    "PAYMENT_GRACE_SECONDS": "2",
    "SAGA_LEASE_SECONDS": "3",
    "RECONCILE_INTERVAL_SECONDS": "0.5",
    "IDEMPOTENCY_LEASE_SECONDS": "5",
    "IDEMPOTENCY_WAIT_SECONDS": "20",
    "SWEEP_INTERVAL_SECONDS": "0.2",
    "DB_POOL_MAX": "15",
}


def _spawn(module: str, port: int, extra_env: dict) -> subprocess.Popen:
    env = {**os.environ, **FAST_ENV, **extra_env}
    return subprocess.Popen(
        [sys.executable, "-m", "uvicorn", module, "--host", "127.0.0.1", "--port", str(port), "--log-level", "warning"],
        cwd=ROOT, env=env, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
    )


def _wait(port: int, path: str = "/readyz", timeout: float = 20) -> None:
    end = time.time() + timeout
    while time.time() < end:
        try:
            if httpx.get(f"http://127.0.0.1:{port}{path}", timeout=1).status_code == 200:
                return
        except httpx.HTTPError:
            pass
        time.sleep(0.1)
    raise RuntimeError(f"port {port} did not become ready")


class Stack:
    def __init__(self):
        self.procs: dict[int, subprocess.Popen] = {}

    def start(self, port: int, module: str = "app.main:app", **env) -> None:
        self.procs[port] = _spawn(module, port, {"REPLICA_ID": f"r{port}", **env})
        _wait(port, "/healthz" if "mock" in module else "/readyz")

    def kill9(self, port: int) -> None:
        self.procs[port].send_signal(signal.SIGKILL)
        self.procs[port].wait()

    def stop_all(self) -> None:
        for p in self.procs.values():
            if p.poll() is None:
                p.send_signal(signal.SIGKILL)
                p.wait()


@pytest.fixture(scope="session")
def stack():
    async def create_db():
        conn = await asyncpg.connect(ADMIN_DSN)
        await conn.execute(f"DROP DATABASE IF EXISTS {TEST_DB} WITH (FORCE)")
        await conn.execute(f"CREATE DATABASE {TEST_DB}")
        await conn.close()
    asyncio.run(create_db())
    s = Stack()
    s.start(PAY_PORT, "harness.mock_payment:app", MOCK_TIMEOUT_STALL_SECONDS="3", MOCK_SLOW_SECONDS="0.8")
    s.start(R1)
    s.start(R2)
    yield s
    s.stop_all()


@pytest.fixture
async def db(stack):
    conn = await asyncpg.connect(TEST_DSN)
    yield conn
    await conn.close()


@pytest.fixture
async def http(stack):
    async with httpx.AsyncClient(timeout=30) as c:
        yield c


EQUATOR_KM = 111.195  # km per degree of latitude


@pytest.fixture
async def seed(db, stack):
    """Load a tiny network. Nodes are placed due north of the customer at
    (0,0) so distance_km maps exactly to latitude."""
    async def _seed(nodes: dict[str, float], stock: list[tuple], prices: dict[str, int] | None = None):
        await db.execute("TRUNCATE shipments, saga_log, orders, reservation_lines, reservations, "
                         "idempotency_keys, stock, skus, nodes CASCADE")
        await db.executemany("INSERT INTO nodes(node_id, kind, lat, lon) VALUES ($1,$2,$3,0)",
                             [(n, "WAREHOUSE" if n.startswith("W") else "STORE", km / EQUATOR_KM)
                              for n, km in nodes.items()])
        skus = sorted({row[0] for row in stock})
        await db.executemany("INSERT INTO skus(sku, price_minor) VALUES ($1,$2)",
                             [(s, (prices or {}).get(s, 10000)) for s in skus])
        rows = []
        for row in stock:
            sku, node, qty, safety, *rest = row
            shard = rest[0] if rest else 0
            rows.append((sku, node, shard, qty, safety))
        await db.executemany("INSERT INTO stock(sku,node_id,shard,initial_qty,safety_qty) VALUES ($1,$2,$3,$4,$5)", rows)
        httpx.post(f"http://127.0.0.1:{PAY_PORT}/reset")
    return _seed


CUSTOMER = {"lat": 0.0, "lon": 0.0}


async def stock_of(db, sku: str) -> dict[str, dict]:
    rows = await db.fetch("SELECT node_id, SUM(initial_qty)::int initial, SUM(reserved)::int reserved, "
                          "SUM(sold)::int sold, SUM(initial_qty-reserved-sold)::int available "
                          "FROM stock WHERE sku=$1 GROUP BY node_id", sku)
    return {r["node_id"]: dict(r) for r in rows}


async def wait_for(predicate, timeout: float = 15, every: float = 0.2):
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        v = await predicate()
        if v:
            return v
        await asyncio.sleep(every)
    raise AssertionError("condition not met in time")
