"""The consumer. It reads `orders` and `orders.retry`, processes each message
idempotently, and sends failures to the retry topic or the dead-letter topic.

Delivery guarantees
-------------------
Kafka gives at-least-once delivery. The dedupe table makes it effectively-once:
  1. process the message (the DB transaction commits, or raises)
  2. publish the outcome (status / retry / DLQ) and wait for the broker ack
  3. only then commit the consumer offset
If the worker crashes anywhere before step 3, the message is delivered again.
Step 1 then finds its event_id in `processed_events` and changes nothing.

Delayed retries without blocking
--------------------------------
Messages on `orders.retry` carry a `retry_at` header. When one isn't due yet,
the worker pauses that one retry partition and seeks back to the message.
New orders on `orders` keep flowing while the retry waits.

Run: uv run orderpipe-worker   (start two to see the consumer group rebalance)
"""

from __future__ import annotations

import logging
import signal
import threading
import time

from confluent_kafka import Consumer, KafkaException, Message, Producer, TopicPartition

from .config import Settings
from .events import StatusEvent, header, with_headers
from .processor import FakePaymentProvider, process
from .retry import Route, backoff_ms, route_failure
from .store import Store
from .topics import ensure_topics

log = logging.getLogger("orderpipe.worker")


class Worker:
    def __init__(self, settings: Settings, store: Store | None = None,
                 payments: FakePaymentProvider | None = None) -> None:
        self.s = settings
        self.store = store or Store(settings.db_path)
        self.payments = payments or FakePaymentProvider()
        self.consumer = Consumer({
            "bootstrap.servers": settings.bootstrap,
            "group.id": settings.group_id,
            "enable.auto.commit": False,  # we commit after the outcome is safely published
            # A crashed worker's partitions move to the others after 10s (default 45s).
            # Lower = faster failover but more false alarms on a GC pause or slow network.
            "session.timeout.ms": 10000,
            "auto.offset.reset": "earliest",
        })
        self.producer = Producer({
            "bootstrap.servers": settings.bootstrap,
            "enable.idempotence": True,  # no duplicates from producer-side retries
            "acks": "all",
            "linger.ms": 5,
        })
        self.paused: dict[tuple[str, int], float] = {}
        self.stop_event = threading.Event()
        self._delivery_errors: list[str] = []

    # --- loop ------------------------------------------------------------------

    def run(self) -> None:
        self.consumer.subscribe(
            [self.s.orders_topic, self.s.retry_topic],
            on_assign=lambda _c, parts: log.info("assigned %s", _fmt(parts)),
            on_revoke=self._on_revoke,
        )
        log.info("worker started (group=%s)", self.s.group_id)
        try:
            while not self.stop_event.is_set():
                self._resume_due_partitions()
                msg = self.consumer.poll(0.25)
                if msg is None:
                    continue
                if msg.error():
                    log.warning("consumer error: %s", msg.error())
                    continue
                self.handle(msg)
        finally:
            self.consumer.close()  # leave the group cleanly so partitions move at once
            self.producer.flush(5)
            log.info("worker stopped")

    def stop(self) -> None:
        self.stop_event.set()

    def _on_revoke(self, _consumer, partitions) -> None:
        log.info("revoked %s", _fmt(partitions))
        for p in partitions:
            self.paused.pop((p.topic, p.partition), None)

    def _resume_due_partitions(self) -> None:
        now = time.time()
        due = [key for key, at in self.paused.items() if at <= now]
        if due:
            self.consumer.resume([TopicPartition(t, p) for t, p in due])
            for key in due:
                del self.paused[key]

    # --- one message -------------------------------------------------------------

    def handle(self, msg: Message) -> None:
        headers = msg.headers() or []
        if msg.topic() == self.s.retry_topic:
            retry_at = float(header(headers, "retry_at", "0"))
            if retry_at > time.time():
                tp = TopicPartition(msg.topic(), msg.partition(), msg.offset())
                self.consumer.pause([tp])
                self.consumer.seek(tp)  # read this message again after resume
                self.paused[(tp.topic, tp.partition)] = retry_at
                return

        attempt = int(header(headers, "attempt", "1"))
        first_attempt = int(header(headers, "first_attempt", "1"))
        try:
            status = process(self.store, self.payments, msg.value(), attempt)
        except Exception as exc:  # noqa: BLE001 - route_failure decides what is fatal
            route = route_failure(exc, attempt, self.s.max_attempts, first_attempt)
            if route is Route.RETRY:
                self._send_retry(msg, attempt, first_attempt, exc)
            else:
                self._send_dlq(msg, attempt, exc)
        else:
            self._publish_status(status)
            log.info("%s %s attempt=%d%s", status.order_id, status.status, status.attempt,
                     " (duplicate, skipped)" if status.duplicate else "")

        self._wait_for_acks()
        self._commit(msg)

    def _commit(self, msg: Message) -> None:
        # Synchronous and per message: simple to reason about, slower than
        # batching. See INTERVIEW_NOTES.md for the trade-off.
        self.consumer.commit(message=msg, asynchronous=False)

    def _send_retry(self, msg: Message, attempt: int, first_attempt: int, exc: Exception) -> None:
        delay = retry_delay_s(attempt, first_attempt, self.s)
        retry_at = time.time() + delay
        headers = with_headers(
            msg.headers(), attempt=attempt + 1, retry_at=f"{retry_at:.3f}", last_error=str(exc)[:300],
            original_topic=header(msg.headers(), "original_topic", msg.topic()),
        )
        # Same key (order_id), so the retry lands on a predictable partition.
        self._produce(self.s.retry_topic, msg.key(), msg.value(), headers)
        self._publish_status(StatusEvent(
            order_id=_key(msg), event_id=header(msg.headers(), "event_id", "") or "",
            status="retrying", attempt=attempt, detail=str(exc)[:300], retry_at=retry_at,
        ))
        log.warning("%s failed attempt %d (%s), retry in %.1fs", _key(msg), attempt, exc, delay)

    def _send_dlq(self, msg: Message, attempt: int, exc: Exception) -> None:
        headers = with_headers(
            msg.headers(), attempts=attempt, error=str(exc)[:500], error_type=type(exc).__name__,
            original_topic=header(msg.headers(), "original_topic", msg.topic()),
            original_partition=msg.partition(), original_offset=msg.offset(),
            failed_at=f"{time.time():.3f}",
        )
        # The original bytes go to the DLQ untouched, so a replay is exact.
        self._produce(self.s.dlq_topic, msg.key(), msg.value(), headers)
        log.error("%s dead-lettered after attempt %d: %s", _key(msg), attempt, exc)

    def _publish_status(self, status: StatusEvent) -> None:
        self._produce(self.s.status_topic, status.order_id.encode(), status.model_dump_json().encode())

    # --- producing ---------------------------------------------------------------

    def _produce(self, topic: str, key: bytes | None, value: bytes | None, headers=None) -> None:
        self.producer.produce(topic, key=key, value=value, headers=headers, on_delivery=self._on_delivery)
        self.producer.poll(0)

    def _on_delivery(self, err, _msg) -> None:
        if err is not None:
            self._delivery_errors.append(str(err))

    def _wait_for_acks(self) -> None:
        remaining = self.producer.flush(10)
        if remaining or self._delivery_errors:
            errors, self._delivery_errors = self._delivery_errors, []
            # Don't commit the offset. Crash, restart, and the message is processed
            # again, which is safe because of the dedupe table.
            raise KafkaException(f"outcome not acknowledged by broker: {errors or remaining}")


def retry_delay_s(attempt: int, first_attempt: int, s: Settings) -> float:
    """Backoff counts from the start of the current budget, so a DLQ replay
    starts again at the base delay instead of the capped maximum."""
    return backoff_ms(attempt - first_attempt + 1, s.retry_base_ms, s.retry_cap_ms) / 1000


def _key(msg: Message) -> str:
    return msg.key().decode() if msg.key() else "?"


def _fmt(parts) -> str:
    return ", ".join(f"{p.topic}[{p.partition}]" for p in parts) or "-"


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s",
                        datefmt="%H:%M:%S")
    settings = Settings()
    ensure_topics(settings)
    worker = Worker(settings)
    signal.signal(signal.SIGINT, lambda *_: worker.stop())
    signal.signal(signal.SIGTERM, lambda *_: worker.stop())
    worker.run()


if __name__ == "__main__":
    main()
