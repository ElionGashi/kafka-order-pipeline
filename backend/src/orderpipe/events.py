"""Event schemas and Kafka header helpers.

Topics
------
orders         OrderPlaced, key = order_id. Written by the API.
orders.retry   The same OrderPlaced bytes, plus `attempt` and `retry_at` headers.
orders.dlq     The original bytes, plus error headers. Nothing is lost.
orders.status  StatusEvent, key = order_id. The worker's outcomes; the API's read
               model is built from these (compacted: latest status per order).
"""

from __future__ import annotations

import time
import uuid
from typing import Literal

from pydantic import BaseModel, Field

# Products the demo shop sells, with their starting stock. The worker seeds its
# inventory table from this; the API uses it for the UI's product picker.
CATALOG: dict[str, dict] = {
    "mug": {"name": "Enamel mug", "stock": 10},
    "hoodie": {"name": "Hoodie", "stock": 4},
    "stickers": {"name": "Sticker pack", "stock": 50},
}

Status = Literal["placed", "retrying", "confirmed", "rejected", "dead_lettered"]


class OrderPlaced(BaseModel):
    """The command-turned-event the API publishes. `event_id` is the dedupe key."""

    event_id: str
    order_id: str
    customer: str = Field(min_length=1, max_length=60)
    sku: str
    qty: int = Field(ge=1, le=50)
    placed_at: float
    # Demo knob: the fake payment provider fails this many attempts first.
    fail_times: int = Field(default=0, ge=0, le=10)

    @classmethod
    def new(cls, customer: str, sku: str, qty: int, fail_times: int = 0) -> "OrderPlaced":
        return cls(
            event_id=str(uuid.uuid4()),
            order_id=f"ord_{uuid.uuid4().hex[:8]}",
            customer=customer,
            sku=sku,
            qty=qty,
            placed_at=time.time(),
            fail_times=fail_times,
        )


class StatusEvent(BaseModel):
    """An outcome published by the worker on `orders.status`."""

    order_id: str
    event_id: str
    status: Status
    attempt: int = 1
    detail: str | None = None
    sku: str | None = None
    stock_left: int | None = None
    # True when the worker saw this event_id before and re-sent the stored outcome.
    duplicate: bool = False
    retry_at: float | None = None
    at: float = Field(default_factory=time.time)


# --- Kafka headers ---------------------------------------------------------------

Headers = list[tuple[str, bytes]]


def header(headers: Headers | None, name: str, default: str | None = None) -> str | None:
    for key, value in headers or []:
        if key == name and value is not None:
            return value.decode() if isinstance(value, bytes) else str(value)
    return default


def with_headers(headers: Headers | None, **updates: object) -> Headers:
    """Copy `headers`, replacing any of `updates` (values are stringified)."""
    kept = [(k, v) for k, v in (headers or []) if k not in updates]
    return kept + [(k, str(v).encode()) for k, v in updates.items() if v is not None]
