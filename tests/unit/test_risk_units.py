"""Fast tests (no database) aimed at the riskiest pure logic:
payment outcome classification, idempotency helpers, input validation and
hot-SKU shard splitting."""
from __future__ import annotations

import json

import httpx
import pytest
from pydantic import ValidationError

from app import idempotency
from app.models import CheckoutRequest, ReservationRequest
from app.payment import PaymentClient, PayResult
from harness.generate_data import split_shards

# ---------------------------------------------------------------- payment classification


def _client(handler) -> PaymentClient:
    c = PaymentClient("http://provider", timeout_s=1)
    c._http = httpx.AsyncClient(base_url="http://provider", transport=httpx.MockTransport(handler))
    return c


@pytest.mark.parametrize(
    ("status_code", "body", "expected"),
    [
        (200, {"status": "captured"}, PayResult.CAPTURED),
        (402, {"status": "declined"}, PayResult.DECLINED),
        (409, {"status": "cancelled"}, PayResult.CANCELLED),
        (404, {"status": "not_found"}, PayResult.NOT_FOUND),
        (500, {"status": "captured"}, PayResult.UNKNOWN),      # a 5xx is never trusted, whatever the body says
        (504, {"status": "error"}, PayResult.UNKNOWN),
        (200, {"status": "weird"}, PayResult.UNKNOWN),         # unknown vocabulary is not success
    ],
)
async def test_payment_responses_are_classified_conservatively(status_code, body, expected):
    c = _client(lambda req: httpx.Response(status_code, json=body))
    assert await c.charge("k", 100, "tok") is expected
    await c.aclose()


async def test_payment_timeout_is_unknown_never_failure():
    def boom(req):
        raise httpx.ReadTimeout("slow provider", request=req)
    c = _client(boom)
    assert await c.charge("k", 100, "tok") is PayResult.UNKNOWN
    await c.aclose()


async def test_charge_sends_order_id_as_provider_idempotency_key():
    seen = {}

    def handler(req):
        seen["key"] = req.headers["Idempotency-Key"]
        seen["body"] = json.loads(req.content)
        return httpx.Response(200, json={"status": "captured"})
    c = _client(handler)
    await c.charge("order-123", 4999, "tok_ok")
    assert seen == {"key": "order-123", "body": {"amount_minor": 4999, "currency": "INR", "token": "tok_ok"}}
    await c.aclose()


# ---------------------------------------------------------------- idempotency helpers


def test_request_hash_ignores_key_order_but_not_values():
    a = idempotency.request_hash("POST", "/checkout", {"x": 1, "y": [1, 2]})
    b = idempotency.request_hash("POST", "/checkout", {"y": [1, 2], "x": 1})
    c = idempotency.request_hash("POST", "/checkout", {"x": 2, "y": [1, 2]})
    d = idempotency.request_hash("POST", "/reservations", {"x": 1, "y": [1, 2]})
    assert a == b and a != c and a != d


def test_derived_ids_are_stable_and_scoped():
    assert idempotency.derive_id("order", "k-77") == idempotency.derive_id("order", "k-77")
    assert idempotency.derive_id("order", "k-77") != idempotency.derive_id("reservation", "k-77")


def test_serialize_is_canonical():
    assert idempotency.serialize({"b": 1, "a": "₹"}) == '{"a":"₹","b":1}'


# ---------------------------------------------------------------- validation


SHIP = {"lat": 12.9, "lon": 77.6}


def test_checkout_needs_exactly_one_source():
    with pytest.raises(ValidationError):
        CheckoutRequest(payment_token="tok_ok")
    with pytest.raises(ValidationError):
        CheckoutRequest(payment_token="tok_ok", reservation_id="6f2b1c1e-4a51-4d3e-9a7b-0c8d2f1e9b11",
                        lines=[{"sku": "A", "qty": 1}], ship_to=SHIP)
    with pytest.raises(ValidationError):
        CheckoutRequest(payment_token="tok_ok", lines=[{"sku": "A", "qty": 1}])   # ship_to missing


@pytest.mark.parametrize("lines", [
    [{"sku": "A", "qty": 0}], [{"sku": "A", "qty": 51}], [{"sku": "A", "qty": 1}, {"sku": "A", "qty": 2}],
    [{"sku": "bad sku!", "qty": 1}], [],
])
def test_bad_carts_rejected(lines):
    with pytest.raises(ValidationError):
        ReservationRequest(lines=lines, ship_to=SHIP)


# ---------------------------------------------------------------- hot-SKU shard split


@pytest.mark.parametrize(("initial", "safety", "k"), [(30, 0, 4), (31, 3, 8), (2, 5, 4), (0, 0, 3), (17, 17, 2)])
def test_shard_split_preserves_totals_and_safety(initial, safety, k):
    rows = split_shards({"sku": "A", "node_id": "W1", "initial_qty": initial, "safety_qty": safety}, k)
    assert len(rows) == k and [r["shard"] for r in rows] == list(range(k))
    assert sum(r["initial_qty"] for r in rows) == initial
    assert sum(r["safety_qty"] for r in rows) == safety
    online = [max(r["initial_qty"] - r["safety_qty"], 0) for r in rows]
    assert sum(online) == max(initial - safety, 0)          # online capacity is never inflated by splitting
    assert max(online) - min(online) <= 1                   # evenly spread
