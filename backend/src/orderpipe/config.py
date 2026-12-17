"""Settings, read from environment variables so tests can isolate topics and DBs."""

from __future__ import annotations

import os
from dataclasses import dataclass, field
from pathlib import Path

BACKEND_DIR = Path(__file__).resolve().parents[2]


@dataclass(frozen=True)
class Settings:
    bootstrap: str = field(default_factory=lambda: os.getenv("KAFKA_BOOTSTRAP", "localhost:9092"))
    # A prefix lets the integration tests run on their own throwaway topics.
    topic_prefix: str = field(default_factory=lambda: os.getenv("ORDERPIPE_TOPIC_PREFIX", ""))
    db_path: str = field(
        default_factory=lambda: os.getenv("ORDERPIPE_DB", str(BACKEND_DIR / "orderpipe.db"))
    )
    group_id: str = field(default_factory=lambda: os.getenv("ORDERPIPE_GROUP", "order-processor"))
    # 1 first try + 3 retries, then the message goes to the dead-letter topic.
    max_attempts: int = field(default_factory=lambda: int(os.getenv("ORDERPIPE_MAX_ATTEMPTS", "4")))
    retry_base_ms: int = field(default_factory=lambda: int(os.getenv("ORDERPIPE_RETRY_BASE_MS", "2000")))
    retry_cap_ms: int = field(default_factory=lambda: int(os.getenv("ORDERPIPE_RETRY_CAP_MS", "30000")))

    @property
    def orders_topic(self) -> str:
        return f"{self.topic_prefix}orders"

    @property
    def retry_topic(self) -> str:
        return f"{self.topic_prefix}orders.retry"

    @property
    def dlq_topic(self) -> str:
        return f"{self.topic_prefix}orders.dlq"

    @property
    def status_topic(self) -> str:
        return f"{self.topic_prefix}orders.status"
