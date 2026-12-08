"""Request validation. Anything outside these bounds is rejected with 422
before it reaches the database."""
from __future__ import annotations

import uuid

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

SKU_PATTERN = r"^[A-Za-z0-9_-]{1,32}$"


class Line(BaseModel):
    model_config = ConfigDict(extra="forbid")
    sku: str = Field(pattern=SKU_PATTERN)
    qty: int = Field(ge=1, le=50)


class ShipTo(BaseModel):
    model_config = ConfigDict(extra="forbid")
    lat: float = Field(ge=-90, le=90)
    lon: float = Field(ge=-180, le=180)


def _unique(lines: list[Line]) -> list[Line]:
    skus = [l.sku for l in lines]
    if len(skus) != len(set(skus)):
        raise ValueError("each sku may appear only once per cart")
    return lines


class ReservationRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    lines: list[Line] = Field(min_length=1, max_length=30)
    ship_to: ShipTo
    channel: str = Field(default="web", pattern=r"^(web|mobile)$")

    @field_validator("lines")
    @classmethod
    def _skus_unique(cls, v: list[Line]) -> list[Line]:
        return _unique(v)


class CheckoutRequest(BaseModel):
    """Either check out an existing reservation, or pass the cart inline and the
    engine reserves and checks out in one call (as in the 'last unit' race)."""
    model_config = ConfigDict(extra="forbid")
    reservation_id: uuid.UUID | None = None
    lines: list[Line] | None = Field(default=None, min_length=1, max_length=30)
    ship_to: ShipTo | None = None
    payment_token: str = Field(min_length=1, max_length=64, pattern=r"^[A-Za-z0-9_-]+$")

    @model_validator(mode="after")
    def _one_source(self) -> "CheckoutRequest":
        if (self.reservation_id is None) == (self.lines is None):
            raise ValueError("provide exactly one of reservation_id or lines")
        if self.lines is not None:
            if self.ship_to is None:
                raise ValueError("ship_to is required with inline lines")
            _unique(self.lines)
        return self
