"""The API's read model, built only from Kafka topics (CQRS-style).

It never reads the worker's database. It replays `orders`, `orders.status` and
`orders.dlq` from the start, so restarting the API rebuilds the same state.
Messages from three topics (and several partitions) can arrive in any order,
so every rule below is written to survive reordering:

* confirmed / rejected are final. The worker's dedupe table guarantees that an
  order's outcome never changes after that, so nothing overrides them.
* "placed" only fills in order details. It never moves a status backwards.
* For everything else (retrying, dead_lettered, a retry after a replay), the
  newest event timestamp wins.
* Stock per product follows the newest `stock_left`, not the last one to arrive.
"""

from __future__ import annotations

import time
from dataclasses import asdict, dataclass, field

from pydantic import ValidationError

from .events import OrderPlaced, StatusEvent

FINAL = {"confirmed", "rejected"}


@dataclass
class OrderView:
    order_id: str
    event_id: str = ""
    customer: str | None = None
    sku: str | None = None
    qty: int | None = None
    status: str = "placed"
    attempt: int = 0
    detail: str | None = None
    retry_at: float | None = None
    duplicates: int = 0
    placed_at: float | None = None
    updated_at: float = 0.0


@dataclass
class DlqEntry:
    event_id: str
    order_id: str
    error: str
    error_type: str
    attempts: int
    original_topic: str
    failed_at: float
    payload: str
    headers: dict[str, str] = field(default_factory=dict)
    raw_value: bytes | None = field(default=None, repr=False)


@dataclass
class ReadModel:
    catalog: dict[str, dict]
    orders: dict[str, OrderView] = field(default_factory=dict)
    dlq: dict[str, DlqEntry] = field(default_factory=dict)
    stock: dict[str, int] = field(default_factory=dict)
    stock_at: dict[str, float] = field(default_factory=dict)
    stats: dict[str, int] = field(default_factory=lambda: {
        "messages": 0, "confirmed": 0, "rejected": 0, "retries": 0,
        "duplicates_skipped": 0, "dead_lettered": 0, "unparseable": 0,
    })
    version: int = 0

    def __post_init__(self) -> None:
        self.stock = {sku: item["stock"] for sku, item in self.catalog.items()}

    def _order(self, order_id: str) -> OrderView:
        if order_id not in self.orders:
            self.orders[order_id] = OrderView(order_id=order_id)
        return self.orders[order_id]

    # --- topic handlers -------------------------------------------------------------

    def on_order_message(self, key: bytes | None, value: bytes | None) -> None:
        """A message on `orders` (sent by the API, or a duplicate or poison message)."""
        self.stats["messages"] += 1
        self.version += 1
        try:
            placed = OrderPlaced.model_validate_json(value or b"")
        except ValidationError:
            self.stats["unparseable"] += 1
            if key:
                view = self._order(key.decode())
                view.detail = view.detail or "unparseable payload"
            return
        view = self._order(placed.order_id)
        view.event_id = view.event_id or placed.event_id
        view.customer, view.sku, view.qty = placed.customer, placed.sku, placed.qty
        view.placed_at = placed.placed_at
        if view.updated_at == 0.0:
            view.updated_at = placed.placed_at

    def on_status(self, ev: StatusEvent) -> None:
        self.version += 1
        view = self._order(ev.order_id)
        view.event_id = view.event_id or ev.event_id
        if ev.duplicate:
            view.duplicates += 1
            self.stats["duplicates_skipped"] += 1
        if ev.status == "retrying":
            self.stats["retries"] += 1
        if ev.sku and ev.stock_left is not None and ev.at >= self.stock_at.get(ev.sku, 0.0):
            self.stock[ev.sku] = ev.stock_left
            self.stock_at[ev.sku] = ev.at

        if view.status in FINAL:
            return  # an outcome is final; duplicates and stale retries can't change it
        if ev.status in FINAL:
            # Counted once per order. A duplicate can be the first final event we
            # see: the worker re-sends the stored outcome, which repairs a lost one.
            self.stats[ev.status] += 1
        if ev.status in FINAL or ev.at >= view.updated_at:
            self._set(view, ev.status, ev.attempt, ev.detail, ev.at, ev.retry_at)

    def on_dlq(self, key: bytes | None, value: bytes | None, headers) -> None:
        self.version += 1
        self.stats["dead_lettered"] += 1
        h = {k: (v.decode(errors="replace") if isinstance(v, bytes) else str(v)) for k, v in headers or []}
        order_id = key.decode() if key else "?"
        entry = DlqEntry(
            event_id=h.get("event_id", order_id), order_id=order_id,
            error=h.get("error", ""), error_type=h.get("error_type", ""),
            attempts=int(h.get("attempts", "0")), original_topic=h.get("original_topic", ""),
            failed_at=float(h.get("failed_at", "0") or 0),
            payload=(value or b"").decode(errors="replace")[:400], headers=h, raw_value=value,
        )
        self.dlq[entry.event_id] = entry
        view = self._order(order_id)
        if view.status not in FINAL and entry.failed_at >= view.updated_at:
            self._set(view, "dead_lettered", entry.attempts, f"{entry.error_type}: {entry.error}",
                      entry.failed_at, None)

    @staticmethod
    def _set(view: OrderView, status: str, attempt: int, detail: str | None, at: float,
             retry_at: float | None) -> None:
        view.status, view.attempt, view.detail = status, attempt, detail
        view.updated_at, view.retry_at = at, retry_at

    # --- output ----------------------------------------------------------------------

    def snapshot(self, limit: int = 100) -> dict:
        orders = sorted(self.orders.values(), key=lambda o: o.placed_at or o.updated_at, reverse=True)
        dlq = sorted(self.dlq.values(), key=lambda d: d.failed_at, reverse=True)
        return {
            "version": self.version,
            "server_time": time.time(),
            "stats": dict(self.stats),
            "stock": dict(self.stock),
            "orders": [asdict(o) for o in orders[:limit]],
            "dlq": [
                {k: v for k, v in asdict(d).items() if k != "raw_value"}
                | {"resolved": self.orders.get(d.order_id, OrderView("")).status in FINAL}
                for d in dlq[:limit]
            ],
        }


def dlq_replay_headers(entry: DlqEntry) -> list[tuple[str, bytes]]:
    """Headers for re-publishing a dead-lettered message to `orders`.

    The attempt count carries on (so logs and the UI stay truthful) and a new
    retry budget starts at that attempt. event_id is kept: the dedupe table
    still protects against a replay of something that actually succeeded.
    """
    nxt = entry.attempts + 1
    return [
        ("event_id", entry.event_id.encode()),
        ("attempt", str(nxt).encode()),
        ("first_attempt", str(nxt).encode()),
        ("replayed_from_dlq", b"1"),
    ]


