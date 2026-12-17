"""End-to-end tests against a real Kafka broker: API -> Kafka -> worker -> Kafka -> read model.

Each test run uses its own topic prefix, consumer group and SQLite file, so it
never touches the demo's data. Skipped when no broker is reachable.
Run: uv run pytest -m integration
"""

from __future__ import annotations

import threading
from dataclasses import replace
import time
import uuid

import pytest
from confluent_kafka.admin import AdminClient
from fastapi.testclient import TestClient

from orderpipe.api import create_app
from orderpipe.config import Settings
from orderpipe.store import Store
from orderpipe.topics import ensure_topics
from orderpipe.worker import Worker

pytestmark = pytest.mark.integration


def broker_up(bootstrap: str) -> bool:
    try:
        AdminClient({"bootstrap.servers": bootstrap}).list_topics(timeout=3)
        return True
    except Exception:  # noqa: BLE001
        return False


@pytest.fixture(scope="module")
def settings(tmp_path_factory) -> Settings:
    s = Settings(
        topic_prefix=f"it-{uuid.uuid4().hex[:6]}.",
        db_path=str(tmp_path_factory.mktemp("db") / "it.db"),
        group_id=f"it-worker-{uuid.uuid4().hex[:6]}",
        max_attempts=3,
        retry_base_ms=200,
        retry_cap_ms=1000,
    )
    if not broker_up(s.bootstrap):
        pytest.skip(f"no Kafka broker at {s.bootstrap}")
    ensure_topics(s)
    yield s
    admin = AdminClient({"bootstrap.servers": s.bootstrap})
    admin.delete_topics([s.orders_topic, s.retry_topic, s.dlq_topic, s.status_topic])


@pytest.fixture(scope="module")
def worker(settings):
    w = Worker(settings)
    t = threading.Thread(target=w.run, daemon=True)
    t.start()
    yield w
    w.stop()
    t.join(10)


@pytest.fixture(scope="module")
def client(settings, worker):
    with TestClient(create_app(settings)) as c:
        yield c


def wait_for(client, predicate, timeout=30.0):
    deadline = time.time() + timeout
    while time.time() < deadline:
        state = client.get("/api/state").json()
        result = predicate(state)
        if result:
            return result
        time.sleep(0.2)
    raise AssertionError(f"condition not met in {timeout}s; last state: {state}")


def order_in(state, order_id, *statuses):
    o = next((o for o in state["orders"] if o["order_id"] == order_id), None)
    return o if o and o["status"] in statuses else None


def place(client, **kw):
    body = {"customer": "Test", "sku": "stickers", "qty": 1} | kw
    r = client.post("/api/orders", json=body)
    assert r.status_code == 202, r.text
    return r.json()["order_id"]


def test_order_is_confirmed_end_to_end(client):
    oid = place(client)
    o = wait_for(client, lambda s: order_in(s, oid, "confirmed"))
    assert o["attempt"] == 1 and o["customer"] == "Test"


def test_duplicate_publish_is_processed_once(client, worker):
    before = worker.store.stock("stickers")
    oid = place(client, qty=3, duplicate=True)
    o = wait_for(client, lambda s: (x := order_in(s, oid, "confirmed")) and x["duplicates"] == 1 and x)
    assert o["status"] == "confirmed"
    assert worker.store.stock("stickers") == before - 3  # not before - 6


def test_flaky_payment_succeeds_after_retries(client):
    oid = place(client, fail_times=2)
    o = wait_for(client, lambda s: order_in(s, oid, "confirmed"))
    assert o["attempt"] == 3


def test_poison_message_goes_straight_to_dlq(client):
    oid = place(client, poison=True)
    o = wait_for(client, lambda s: order_in(s, oid, "dead_lettered"))
    assert o["attempt"] == 1
    assert "PermanentError" in o["detail"]


def test_exhausted_retries_dead_letter_then_replay_succeeds(client):
    # Payment fails attempts 1-5. Budget is 3, so attempts 1-3 fail and it is dead-lettered.
    oid = place(client, fail_times=5)
    wait_for(client, lambda s: order_in(s, oid, "dead_lettered"))
    entry = next(d for d in client.get("/api/state").json()["dlq"] if d["order_id"] == oid)
    assert entry["attempts"] == 3 and entry["error_type"] == "TransientError"

    # Replay: attempts 4 and 5 still fail (fresh budget, so they retry), and 6 succeeds.
    r = client.post(f"/api/dlq/{entry['event_id']}/replay")
    assert r.status_code == 202
    o = wait_for(client, lambda s: order_in(s, oid, "confirmed"))
    assert o["attempt"] == 6
    resolved = next(d for d in client.get("/api/state").json()["dlq"] if d["order_id"] == oid)
    assert resolved["resolved"] is True
    assert client.post(f"/api/dlq/{entry['event_id']}/replay").status_code == 409


def test_new_orders_are_not_blocked_by_a_waiting_retry(client, settings):
    slow = place(client, fail_times=2)  # will sit in the retry topic for a while
    fast = place(client)
    s = wait_for(client, lambda s: order_in(s, fast, "confirmed") and s)
    assert order_in(s, slow, "retrying", "placed"), "fast order should finish while the slow one waits"
    wait_for(client, lambda s: order_in(s, slow, "confirmed"))


def test_crash_after_processing_before_offset_commit(settings):
    """The worker dies after its DB commit but before the Kafka offset commit.
    Kafka redelivers to the next worker; the dedupe table stops a double apply."""
    s = replace(settings, group_id=f"it-crash-{uuid.uuid4().hex[:6]}",
                topic_prefix=f"it-crash-{uuid.uuid4().hex[:6]}.")
    ensure_topics(s)
    db = settings.db_path.replace("it.db", "crash.db")

    class CrashingWorker(Worker):
        def _commit(self, msg):
            raise RuntimeError("simulated crash before offset commit")

    from confluent_kafka import Producer

    from orderpipe.events import OrderPlaced

    event = OrderPlaced.new("Crash", "hoodie", 1)
    p = Producer({"bootstrap.servers": s.bootstrap})
    p.produce(s.orders_topic, key=event.order_id.encode(), value=event.model_dump_json().encode(),
              headers=[("event_id", event.event_id.encode())])
    p.flush(10)

    w1 = CrashingWorker(s, store=Store(db))
    errors: list[Exception] = []

    def run_w1():
        try:
            w1.run()
        except Exception as exc:  # noqa: BLE001
            errors.append(exc)

    t1 = threading.Thread(target=run_w1, daemon=True)
    t1.start()
    t1.join(30)
    assert errors and "simulated crash" in str(errors[0])
    assert w1.store.stock("hoodie") == 3  # processed once (started at 4)

    class RecordingWorker(Worker):
        published: list = []

        def _publish_status(self, status):
            self.published.append(status)
            super()._publish_status(status)

    w2 = RecordingWorker(s, store=Store(db))
    t2 = threading.Thread(target=w2.run, daemon=True)
    t2.start()
    deadline = time.time() + 30
    while time.time() < deadline and not w2.published:
        time.sleep(0.2)
    w2.stop()
    t2.join(10)
    # Kafka redelivered the message, and w2 recognised it as already processed.
    assert [(st.event_id, st.status, st.duplicate) for st in w2.published] == [
        (event.event_id, "confirmed", True)]
    assert w2.store.stock("hoodie") == 3  # still 3: the redelivery was a no-op
    assert w2.store.order_count() == 1
    AdminClient({"bootstrap.servers": s.bootstrap}).delete_topics(
        [s.orders_topic, s.retry_topic, s.dlq_topic, s.status_topic])
