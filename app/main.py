"""Application entry point: wires the pool, payment client, saga and the
background workers that run on EVERY replica (there is no leader):

* expiry sweeper  - releases ACTIVE holds past expires_at (no API call needed)
* saga worker     - resumes sagas whose driver died, reconciles UNKNOWN payments
* janitor         - purges old idempotency keys
"""
from __future__ import annotations

import asyncio
import contextlib
import logging
from contextlib import asynccontextmanager

from fastapi import FastAPI

from app import db, idempotency, inventory
from app.api import router
from app.config import load_settings
from app.payment import PaymentClient
from app.saga import Saga

log = logging.getLogger("omnireserve")


async def _loop(name: str, interval: float, fn) -> None:
    while True:
        try:
            did = await fn()
            if did:
                log.info("%s handled %s", name, did)
        except asyncio.CancelledError:
            raise
        except Exception:  # noqa: BLE001 - a worker must survive transient DB errors
            log.exception("%s tick failed", name)
        await asyncio.sleep(interval)


@asynccontextmanager
async def lifespan(app: FastAPI):
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s [%(name)s] %(message)s")
    logging.getLogger("httpx").setLevel(logging.WARNING)
    settings = load_settings()
    pool = await db.create_pool(settings.database_url, settings.db_pool_min, settings.db_pool_max)
    await db.migrate(pool)
    payment = PaymentClient(settings.payment_url, settings.payment_timeout_s)
    saga = Saga(pool, settings, payment)
    app.state.settings, app.state.pool, app.state.saga = settings, pool, saga

    tasks = [
        asyncio.create_task(_loop("expiry-sweeper", settings.sweep_interval_s, lambda: inventory.sweep_expired(pool))),
        asyncio.create_task(_loop("saga-worker", settings.sweep_interval_s, lambda: saga.resume_due(settings.replica_id))),
        asyncio.create_task(_loop("janitor", 600, lambda: idempotency.purge_old(pool, settings.idem_retention_h))),
    ]
    log.info("replica %s ready", settings.replica_id)
    try:
        yield
    finally:
        # Graceful stop (SIGTERM). In-flight sagas keep their persisted state;
        # any that do not finish are resumed by another replica after the lease.
        for t in tasks:
            t.cancel()
        for t in tasks:
            with contextlib.suppress(asyncio.CancelledError):
                await t
        await payment.aclose()
        try:
            await asyncio.wait_for(pool.close(), timeout=10)
        except TimeoutError:
            pool.terminate()


app = FastAPI(title="OmniReserve", version="1.0.0", lifespan=lifespan)
app.include_router(router)
