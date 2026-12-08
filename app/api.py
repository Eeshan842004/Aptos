"""HTTP layer: validation, idempotency wrapping and response mapping only.
Business logic lives in inventory.py and saga.py."""
from __future__ import annotations

import uuid

from fastapi import APIRouter, Header, HTTPException, Request
from fastapi.responses import JSONResponse, PlainTextResponse, Response
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest

from app import idempotency, inventory, metrics
from app.models import CheckoutRequest, ReservationRequest
from app.saga import ReservationProblem

router = APIRouter()

IdemHeader = Header(..., alias="Idempotency-Key", min_length=1, max_length=128, pattern=r"^[A-Za-z0-9_.:-]+$")


def _err(code: int, error: str, **extra) -> tuple[int, dict]:
    return code, {"error": error, **extra}


async def _idempotent(request: Request, scope: str, key: str, body: dict, handler) -> JSONResponse:
    st = request.app.state
    try:
        code, payload, replayed = await idempotency.run(
            st.pool, st.settings, scope, key,
            idempotency.request_hash(request.method, request.url.path, body), handler,
        )
    except idempotency.KeyReused:
        code, replayed = 422, False
        payload = idempotency.serialize({"error": "IDEMPOTENCY_KEY_REUSED",
                                         "detail": "this key was used with a different request body"})
    except idempotency.StillRunning:
        code, replayed = 409, False
        payload = idempotency.serialize({"error": "REQUEST_IN_PROGRESS", "detail": "retry shortly"})
    headers = {"Idempotent-Replayed": "true"} if replayed else {}
    return Response(payload, status_code=code, headers=headers, media_type="application/json")


# --------------------------------------------------------------------------- reservations

async def _do_reserve(request: Request, reservation_id: uuid.UUID, lines, ship_to) -> tuple[int, dict]:
    st = request.app.state
    demand = {l.sku: l.qty for l in lines}
    try:
        row = await inventory.reserve(st.pool, st.settings, reservation_id, demand, ship_to.lat, ship_to.lon)
    except inventory.OutOfStock as exc:
        metrics.RESERVATIONS.labels("out_of_stock").inc()
        return _err(409, "OUT_OF_STOCK", shortages=exc.shortages)
    except inventory.Contended:
        return _err(503, "CONTENDED", detail="stock rows changed repeatedly; retry with the same key")
    return 201, inventory.reservation_view(row)


@router.post("/reservations", status_code=201)
async def create_reservation(req: ReservationRequest, request: Request, idem_key: str = IdemHeader):
    rid = idempotency.derive_id("reservation", idem_key)
    return await _idempotent(request, "POST /reservations", idem_key, req.model_dump(mode="json"),
                             lambda: _do_reserve(request, rid, req.lines, req.ship_to))


@router.get("/reservations/{reservation_id}")
async def get_reservation(reservation_id: uuid.UUID, request: Request):
    async with request.app.state.pool.acquire() as conn:
        row = await inventory.get_reservation(conn, reservation_id)
    if row is None:
        raise HTTPException(404, "reservation not found")
    return inventory.reservation_view(row)


@router.get("/reservations/{reservation_id}/allocation/explain")
async def explain_reservation(reservation_id: uuid.UUID, request: Request):
    async with request.app.state.pool.acquire() as conn:
        row = await inventory.get_reservation(conn, reservation_id)
    if row is None:
        raise HTTPException(404, "reservation not found")
    return {"reservation_id": str(reservation_id), "status": row["status"], **row["allocation"]}


# --------------------------------------------------------------------------- checkout

def order_response(order, allocation: dict) -> tuple[int, dict]:
    base = {"order_id": str(order["order_id"]), "reservation_id": str(order["reservation_id"]),
            "status": order["status"], "amount_minor": order["amount_minor"]}
    s = order["status"]
    if s == "CONFIRMED":
        return 201, {**base, "shipments": inventory.shipments_view(allocation)}
    if s == "PAYMENT_DECLINED":
        return 402, {**base, "error": "PAYMENT_DECLINED"}
    if s == "PAYMENT_FAILED":
        return 402, {**base, "error": "PAYMENT_FAILED"}
    if s == "REFUNDED":
        return 409, {**base, "error": "ALLOCATION_FAILED_REFUNDED"}
    # PAYMENT_UNKNOWN (or a saga that another driver is still finishing): accepted, not final.
    return 202, {**base, "detail": "payment outcome not final; stock is held while we reconcile",
                 "poll": f"/orders/{order['order_id']}"}


async def _do_checkout(request: Request, key: str, req: CheckoutRequest) -> tuple[int, dict]:
    st = request.app.state
    if req.reservation_id is None:
        rid = idempotency.derive_id("checkout-reservation", key)
        code, body = await _do_reserve(request, rid, req.lines, req.ship_to)
        if code != 201:
            metrics.CHECKOUTS.labels(str(code)).inc()
            return code, body
    else:
        rid = req.reservation_id
    order_id = idempotency.derive_id("order", key)
    owner = f"{st.settings.replica_id}:req:{uuid.uuid4().hex[:8]}"
    try:
        order = await st.saga.start(order_id, rid, req.payment_token, owner)
    except ReservationProblem as exc:
        metrics.CHECKOUTS.labels(str(exc.code)).inc()
        return _err(exc.code, exc.error, **exc.extra)
    async with st.pool.acquire() as conn:
        allocation = await conn.fetchval("SELECT allocation FROM reservations WHERE reservation_id=$1", rid)
    code, body = order_response(order, allocation)
    metrics.CHECKOUTS.labels(str(code)).inc()
    return code, body


@router.post("/checkout", status_code=201)
async def checkout(req: CheckoutRequest, request: Request, idem_key: str = IdemHeader):
    return await _idempotent(request, "POST /checkout", idem_key, req.model_dump(mode="json"),
                             lambda: _do_checkout(request, idem_key, req))


# --------------------------------------------------------------------------- reads

@router.get("/orders/{order_id}")
async def get_order(order_id: uuid.UUID, request: Request):
    async with request.app.state.pool.acquire() as conn:
        order = await conn.fetchrow("SELECT * FROM orders WHERE order_id=$1", order_id)
        if order is None:
            raise HTTPException(404, "order not found")
        allocation = await conn.fetchval("SELECT allocation FROM reservations WHERE reservation_id=$1",
                                         order["reservation_id"])
        log = await conn.fetch("SELECT from_status, to_status, actor, detail, at FROM saga_log "
                               "WHERE order_id=$1 ORDER BY id", order_id)
    _, body = order_response(order, allocation)
    body["saga_log"] = [{**dict(r), "at": r["at"].isoformat()} for r in log]
    return body


@router.get("/orders/{order_id}/allocation/explain")
async def explain_order(order_id: uuid.UUID, request: Request):
    async with request.app.state.pool.acquire() as conn:
        row = await conn.fetchrow(
            "SELECT o.status AS order_status, r.reservation_id, r.allocation FROM orders o "
            "JOIN reservations r USING (reservation_id) WHERE o.order_id=$1", order_id)
    if row is None:
        raise HTTPException(404, "order not found")
    return {"order_id": str(order_id), "order_status": row["order_status"],
            "reservation_id": str(row["reservation_id"]), **row["allocation"]}


@router.get("/inventory/{sku}")
async def inventory_for_sku(sku: str, request: Request):
    async with request.app.state.pool.acquire() as conn:
        rows = await conn.fetch(
            "SELECT node_id, SUM(initial_qty)::int AS initial, SUM(safety_qty)::int AS safety, "
            "SUM(reserved)::int AS reserved, SUM(sold)::int AS sold, "
            "SUM(initial_qty - reserved - sold)::int AS available, COUNT(*)::int AS shards "
            "FROM stock WHERE sku=$1 GROUP BY node_id ORDER BY node_id", sku)
    if not rows:
        raise HTTPException(404, "unknown sku")
    return {"sku": sku, "nodes": [dict(r) for r in rows]}


# --------------------------------------------------------------------------- ops

@router.get("/healthz")
async def healthz():
    return {"status": "ok"}


@router.get("/readyz")
async def readyz(request: Request):
    try:
        async with request.app.state.pool.acquire(timeout=2) as conn:
            await conn.fetchval("SELECT 1")
    except Exception as exc:  # noqa: BLE001 - readiness must never raise
        return JSONResponse({"status": "unavailable", "detail": type(exc).__name__}, status_code=503)
    return {"status": "ready", "replica": request.app.state.settings.replica_id}


@router.get("/metrics")
async def prometheus_metrics():
    return PlainTextResponse(generate_latest(), media_type=CONTENT_TYPE_LATEST)
