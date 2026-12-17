"""SQLite state owned by the worker: inventory, orders, and the dedupe table.

`processed_events` is the idempotency key store (an "inbox"). It is written in
the same transaction as the business change, so "stock was decremented" and
"this event_id is done" can never disagree, even if the process dies mid-way.
"""

from __future__ import annotations

import json
import sqlite3
import time
from contextlib import contextmanager
from typing import Iterator

from .events import CATALOG

SCHEMA = """
CREATE TABLE IF NOT EXISTS inventory (
    sku   TEXT PRIMARY KEY,
    stock INTEGER NOT NULL CHECK (stock >= 0)
);
CREATE TABLE IF NOT EXISTS orders (
    order_id   TEXT PRIMARY KEY,
    event_id   TEXT NOT NULL UNIQUE,
    customer   TEXT NOT NULL,
    sku        TEXT NOT NULL,
    qty        INTEGER NOT NULL,
    status     TEXT NOT NULL,
    created_at REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS processed_events (
    event_id     TEXT PRIMARY KEY,
    outcome      TEXT NOT NULL,   -- JSON of the StatusEvent that was published
    processed_at REAL NOT NULL
);
"""


class Store:
    def __init__(self, path: str, seed: dict[str, dict] | None = None) -> None:
        # isolation_level=None: we issue BEGIN/COMMIT ourselves.
        self.conn = sqlite3.connect(path, isolation_level=None, timeout=10, check_same_thread=False)
        self.conn.row_factory = sqlite3.Row
        self.conn.execute("PRAGMA journal_mode=WAL")
        self.conn.execute("PRAGMA busy_timeout=10000")
        self.conn.executescript(SCHEMA)
        for sku, item in (seed if seed is not None else CATALOG).items():
            self.conn.execute(
                "INSERT OR IGNORE INTO inventory (sku, stock) VALUES (?, ?)", (sku, item["stock"])
            )

    @contextmanager
    def transaction(self) -> Iterator[sqlite3.Connection]:
        # IMMEDIATE takes the write lock up front, so two workers sharing the DB
        # can't both pass the "not processed yet" check for the same event.
        self.conn.execute("BEGIN IMMEDIATE")
        try:
            yield self.conn
        except BaseException:
            self.conn.execute("ROLLBACK")
            raise
        else:
            self.conn.execute("COMMIT")

    def processed_outcome(self, event_id: str) -> dict | None:
        row = self.conn.execute(
            "SELECT outcome FROM processed_events WHERE event_id = ?", (event_id,)
        ).fetchone()
        return json.loads(row["outcome"]) if row else None

    def mark_processed(self, conn: sqlite3.Connection, event_id: str, outcome: dict) -> None:
        conn.execute(
            "INSERT INTO processed_events (event_id, outcome, processed_at) VALUES (?, ?, ?)",
            (event_id, json.dumps(outcome), time.time()),
        )

    def stock(self, sku: str) -> int | None:
        row = self.conn.execute("SELECT stock FROM inventory WHERE sku = ?", (sku,)).fetchone()
        return row["stock"] if row else None

    def order_count(self) -> int:
        return self.conn.execute("SELECT COUNT(*) FROM orders").fetchone()[0]

    def close(self) -> None:
        self.conn.close()
