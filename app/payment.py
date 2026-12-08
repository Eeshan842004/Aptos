"""Client for the payment provider (mocked in harness/mock_payment.py).

The provider contract we rely on (Stripe-like):
* POST /charges with Idempotency-Key = order_id. Replays return the recorded
  outcome; a key is charged at most once.
* GET  /charges/{key} -> captured | declined | cancelled | not_found.
* POST /charges/{key}/cancel -> fences the key: if not yet charged it becomes
  'cancelled' and any late charge with that key is rejected; if already
  captured it stays 'captured'. Either way the answer is definitive.
* POST /charges/{key}/refund -> reverses a captured charge.

A timeout or transport error is never treated as success or failure: it is
UNKNOWN, and the saga holds stock until reconciliation resolves it.
"""
from __future__ import annotations

import enum

import httpx

from app import metrics


class PayResult(str, enum.Enum):
    CAPTURED = "captured"
    DECLINED = "declined"
    CANCELLED = "cancelled"
    NOT_FOUND = "not_found"
    REFUNDED = "refunded"
    UNKNOWN = "unknown"       # timeout / transport error / 5xx


_KNOWN = {r.value: r for r in PayResult}


class PaymentClient:
    def __init__(self, base_url: str, timeout_s: float):
        self._http = httpx.AsyncClient(base_url=base_url, timeout=httpx.Timeout(timeout_s),
                                       limits=httpx.Limits(max_connections=200, max_keepalive_connections=50))

    async def aclose(self) -> None:
        await self._http.aclose()

    async def _call(self, op: str, method: str, url: str, **kw) -> PayResult:
        try:
            resp = await self._http.request(method, url, **kw)
        except httpx.HTTPError:
            metrics.PAYMENT_CALLS.labels(op, "unknown").inc()
            return PayResult.UNKNOWN
        if resp.status_code >= 500:
            metrics.PAYMENT_CALLS.labels(op, "unknown").inc()
            return PayResult.UNKNOWN
        try:
            status = resp.json().get("status")
        except ValueError:
            status = None
        result = _KNOWN.get(status, PayResult.UNKNOWN)
        metrics.PAYMENT_CALLS.labels(op, result.value).inc()
        return result

    async def charge(self, key: str, amount_minor: int, token: str) -> PayResult:
        return await self._call(
            "charge", "POST", "/charges",
            json={"amount_minor": amount_minor, "currency": "INR", "token": token},
            headers={"Idempotency-Key": key},
        )

    async def lookup(self, key: str) -> PayResult:
        return await self._call("lookup", "GET", f"/charges/{key}")

    async def cancel(self, key: str) -> PayResult:
        return await self._call("cancel", "POST", f"/charges/{key}/cancel")

    async def refund(self, key: str) -> PayResult:
        return await self._call("refund", "POST", f"/charges/{key}/refund")
