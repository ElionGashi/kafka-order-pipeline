"""Business logic of the consumer, with no Kafka in it (so it is unit-testable).

process() takes the raw message value and the attempt number and returns the
StatusEvent to publish, or raises TransientError / PermanentError.
"""

from __future__ import annotations

from pydantic import ValidationError

from .events import OrderPlaced, StatusEvent
from .retry import PermanentError, TransientError
from .store import Store


class FakePaymentProvider:
    """Stands in for an external payment API.

    It fails the first `fail_times` attempts with a TransientError (think HTTP
    503), and it is idempotent on `idempotency_key` like Stripe-style APIs: a
    second charge with the same key returns the first charge instead of
    charging twice. That matters if the worker crashes after charging but
    before committing.
    """

    def __init__(self) -> None:
        self.charges: dict[str, int] = {}

    def charge(self, order: OrderPlaced, attempt: int, idempotency_key: str) -> str:
        if attempt <= order.fail_times:
            raise TransientError(f"payment provider unavailable (attempt {attempt})")
        self.charges.setdefault(idempotency_key, order.qty)
        return idempotency_key


def parse(raw: bytes | None) -> OrderPlaced:
    try:
        return OrderPlaced.model_validate_json(raw or b"")
    except ValidationError as exc:
        first = exc.errors()[0]
        raise PermanentError(f"invalid OrderPlaced: {first['msg']} at {first['loc']}") from exc


def process(store: Store, payments: FakePaymentProvider, raw: bytes | None, attempt: int) -> StatusEvent:
    order = parse(raw)

    # Fast path: we've already handled this event_id (a duplicate publish, or a
    # redelivery after a crash before the offset commit). Re-send the stored
    # outcome so downstream still gets it, but change nothing.
    seen = store.processed_outcome(order.event_id)
    if seen is not None:
        return StatusEvent(**{**seen, "duplicate": True})

    with store.transaction() as conn:
        # Check again under the write lock: another worker may have won the race.
        seen = store.processed_outcome(order.event_id)
        if seen is not None:
            return StatusEvent(**{**seen, "duplicate": True})

        stock = store.stock(order.sku)
        if stock is None or stock < order.qty:
            reason = "unknown product" if stock is None else f"out of stock ({stock} left)"
            result = StatusEvent(
                order_id=order.order_id, event_id=order.event_id, status="rejected",
                attempt=attempt, detail=reason, sku=order.sku, stock_left=stock,
            )
        else:
            # A TransientError here rolls the whole transaction back: no stock
            # change, no dedupe row, so the retry starts clean.
            charge_id = payments.charge(order, attempt, idempotency_key=order.event_id)
            conn.execute("UPDATE inventory SET stock = stock - ? WHERE sku = ?", (order.qty, order.sku))
            conn.execute(
                "INSERT INTO orders (order_id, event_id, customer, sku, qty, status, created_at)"
                " VALUES (?, ?, ?, ?, ?, 'confirmed', ?)",
                (order.order_id, order.event_id, order.customer, order.sku, order.qty, order.placed_at),
            )
            result = StatusEvent(
                order_id=order.order_id, event_id=order.event_id, status="confirmed",
                attempt=attempt, detail=f"charged ({charge_id[:8]})", sku=order.sku,
                stock_left=stock - order.qty,
            )
        store.mark_processed(conn, order.event_id, result.model_dump(exclude={"duplicate"}))
        return result
