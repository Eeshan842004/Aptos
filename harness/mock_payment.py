"""Mock payment provider (harness only - not part of the application).

Behaviour per charge, decided ONCE per idempotency key and then recorded:
  * 15% DECLINED          -> 402 {"status": "declined"}
  * 5%  TIMEOUT           -> the provider decides an outcome (captured or not,
                             50/50), records it, then stalls longer than the
                             client timeout, so the caller sees a timeout with an
                             UNKNOWN result. Some timeouts are "lost before
                             arrival": nothing is recorded at all (not_found).
  * otherwise CAPTURED    -> 200 {"status": "captured"}

Deterministic: the outcome is a function of (seed, key), so the same key always
behaves the same and harness runs are reproducible. Test tokens force outcomes:
  tok_ok, tok_decline, tok_timeout_charged, tok_timeout_uncharged, tok_timeout_lost

It also keeps a ledger (GET /ledger) so the invariant checker can prove money
and orders agree: every CONFIRMED order is captured exactly once, and no
captured charge is left without a confirmed order (or a refund).
"""
from __future__ import annotations

import asyncio
import hashlib
import os
from typing import Any

from fastapi import FastAPI, Header
from fastapi.responses import JSONResponse

SEED = os.environ.get("MOCK_SEED", "aptos-p1")
DECLINE_PCT = float(os.environ.get("MOCK_DECLINE_PCT", 15))
TIMEOUT_PCT = float(os.environ.get("MOCK_TIMEOUT_PCT", 5))
STALL_S = float(os.environ.get("MOCK_TIMEOUT_STALL_SECONDS", 6))
SLOW_S = float(os.environ.get("MOCK_SLOW_SECONDS", 1.5))

app = FastAPI(title="mock-payment")
charges: dict[str, dict[str, Any]] = {}   # key -> {"status", "amount_minor", "charges": n, "refunded": bool}
stats = {"charge_calls": 0, "duplicate_charge_calls": 0}
_lock = asyncio.Lock()


def _roll(key: str) -> float:
    h = hashlib.sha256(f"{SEED}:{key}".encode()).digest()
    return int.from_bytes(h[:8], "big") / 2**64 * 100


def _decide(key: str, token: str) -> tuple[str, bool]:
    """Returns (recorded_outcome, stall). recorded_outcome 'lost' means nothing is stored."""
    forced = {
        "tok_ok": ("captured", False),
        "tok_decline": ("declined", False),
        "tok_timeout_charged": ("captured", True),
        "tok_timeout_uncharged": ("declined", True),
        "tok_timeout_lost": ("lost", True),
        "tok_slow_ok": ("captured", "slow"),   # captured, answers just under the client timeout
    }
    if token in forced:
        return forced[token]
    r = _roll(key)
    if r < DECLINE_PCT:
        return "declined", False
    if r < DECLINE_PCT + TIMEOUT_PCT:
        sub = _roll(key + ":t")
        if sub < 45:
            return "captured", True
        if sub < 90:
            return "declined", True
        return "lost", True
    return "captured", False


def _body(key: str) -> JSONResponse:
    c = charges[key]
    code = {"captured": 200, "declined": 402, "cancelled": 409, "refunded": 200}[c["status"]]
    return JSONResponse({"status": c["status"], "key": key, "amount_minor": c["amount_minor"]}, status_code=code)


@app.post("/charges")
async def charge(body: dict, idempotency_key: str = Header(..., alias="Idempotency-Key")):
    async with _lock:
        stats["charge_calls"] += 1
        if idempotency_key in charges:
            stats["duplicate_charge_calls"] += 1
            return _body(idempotency_key)        # replay: same answer, never a second capture
        outcome, stall = _decide(idempotency_key, body.get("token", ""))
        if outcome != "lost":
            charges[idempotency_key] = {"status": outcome, "amount_minor": int(body["amount_minor"]), "captures": 0}
            if outcome == "captured":
                charges[idempotency_key]["captures"] = 1
    if stall == "slow":
        await asyncio.sleep(SLOW_S)              # window in which tests kill -9 the caller
    elif stall:
        await asyncio.sleep(STALL_S)             # caller times out first -> UNKNOWN
        if outcome == "lost":
            return JSONResponse({"status": "error"}, status_code=504)
    return _body(idempotency_key)


@app.get("/charges/{key}")
async def lookup(key: str):
    if key not in charges:
        return JSONResponse({"status": "not_found", "key": key}, status_code=404)
    return _body(key)


@app.post("/charges/{key}/cancel")
async def cancel(key: str):
    """Fence a key. Not yet charged -> cancelled forever. Already decided -> unchanged."""
    async with _lock:
        if key not in charges:
            charges[key] = {"status": "cancelled", "amount_minor": 0, "captures": 0}
    return _body(key)


@app.post("/charges/{key}/refund")
async def refund(key: str):
    async with _lock:
        if key not in charges:
            return JSONResponse({"status": "not_found", "key": key}, status_code=404)
        if charges[key]["status"] == "captured":
            charges[key]["status"] = "refunded"
    return _body(key)


@app.get("/ledger")
async def ledger():
    return {"charges": charges, "stats": stats}


@app.post("/reset")
async def reset():
    charges.clear()
    stats.update(charge_calls=0, duplicate_charge_calls=0)
    return {"ok": True}


@app.get("/healthz")
async def healthz():
    return {"status": "ok"}
