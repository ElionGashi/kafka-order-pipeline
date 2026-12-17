"""Create the pipeline's topics (idempotent). Run: uv run orderpipe-topics"""

from __future__ import annotations

import logging

from confluent_kafka import KafkaError, KafkaException
from confluent_kafka.admin import AdminClient, NewTopic

from .config import Settings

log = logging.getLogger("orderpipe.topics")


def topic_specs(s: Settings) -> list[NewTopic]:
    return [
        # 3 partitions: up to 3 workers in the group can share the load.
        NewTopic(s.orders_topic, num_partitions=3, replication_factor=1),
        NewTopic(s.retry_topic, num_partitions=3, replication_factor=1),
        NewTopic(s.dlq_topic, num_partitions=1, replication_factor=1),
        # Compacted: Kafka keeps at least the latest status per order_id, so the
        # read model can always be rebuilt from this topic.
        NewTopic(
            s.status_topic, num_partitions=3, replication_factor=1,
            config={"cleanup.policy": "compact"},
        ),
    ]


def ensure_topics(s: Settings, timeout: float = 15.0) -> list[str]:
    admin = AdminClient({"bootstrap.servers": s.bootstrap})
    existing = set(admin.list_topics(timeout=timeout).topics)
    missing = [t for t in topic_specs(s) if t.topic not in existing]
    if not missing:
        return []
    created = []
    for name, future in admin.create_topics(missing, operation_timeout=timeout).items():
        try:
            future.result()
            created.append(name)
        except KafkaException as exc:
            if exc.args[0].code() != KafkaError.TOPIC_ALREADY_EXISTS:
                raise
    return created


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    created = ensure_topics(Settings())
    log.info("created: %s", ", ".join(created) if created else "nothing (all topics exist)")
