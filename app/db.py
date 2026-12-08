"""Connection pool and schema migration."""
from __future__ import annotations

import hashlib
import json
from pathlib import Path

import asyncpg

SCHEMA_PATH = Path(__file__).with_name("schema.sql")
MIGRATION_LOCK_ID = 7_310_001  # arbitrary constant for pg_advisory_lock


async def _init_conn(conn: asyncpg.Connection) -> None:
    # Decode JSONB to Python objects transparently.
    await conn.set_type_codec("jsonb", encoder=json.dumps, decoder=json.loads, schema="pg_catalog")


async def create_pool(dsn: str, min_size: int, max_size: int) -> asyncpg.Pool:
    return await asyncpg.create_pool(dsn, min_size=min_size, max_size=max_size, init=_init_conn, command_timeout=30)


async def migrate(pool: asyncpg.Pool) -> None:
    """Apply schema.sql once per checksum.

    * The advisory lock serialises replicas that boot at the same moment.
    * The checksum table means a replica that restarts after kill -9 does NOT
      re-run DDL while the other replica is serving traffic (DDL takes table
      locks that could otherwise deadlock with live checkout transactions).
    """
    sql = SCHEMA_PATH.read_text()
    checksum = hashlib.sha256(sql.encode()).hexdigest()
    async with pool.acquire() as conn:
        await conn.execute("SELECT pg_advisory_lock($1)", MIGRATION_LOCK_ID)
        try:
            await conn.execute(
                "CREATE TABLE IF NOT EXISTS schema_migrations (checksum TEXT PRIMARY KEY, "
                "applied_at TIMESTAMPTZ NOT NULL DEFAULT now())")
            done = await conn.fetchval("SELECT 1 FROM schema_migrations WHERE checksum=$1", checksum)
            if not done:
                async with conn.transaction():
                    await conn.execute(sql)
                    await conn.execute("INSERT INTO schema_migrations(checksum) VALUES ($1)", checksum)
        finally:
            await conn.execute("SELECT pg_advisory_unlock($1)", MIGRATION_LOCK_ID)
