from orderpipe.events import OrderPlaced, StatusEvent
from orderpipe.projection import ReadModel, dlq_replay_headers

CATALOG = {"mug": {"name": "Mug", "stock": 5}}


def placed(order_id="o1", **kw):
    o = OrderPlaced(event_id="e1", order_id=order_id, customer="Ana", sku="mug", qty=1,
                    placed_at=100.0, **kw)
    return o.order_id.encode(), o.model_dump_json().encode()


def status(status, at, **kw):
    return StatusEvent(order_id="o1", event_id="e1", status=status, at=at, **kw)


def test_happy_path():
    m = ReadModel(CATALOG)
    m.on_order_message(*placed())
    m.on_status(status("confirmed", 101, sku="mug", stock_left=4))
    o = m.orders["o1"]
    assert (o.status, o.customer, m.stock["mug"], m.stats["confirmed"]) == ("confirmed", "Ana", 4, 1)


def test_status_before_placed_does_not_go_backwards():
    m = ReadModel(CATALOG)
    m.on_status(status("confirmed", 101))
    m.on_order_message(*placed())  # arrives late, from another topic
    assert m.orders["o1"].status == "confirmed"
    assert m.orders["o1"].customer == "Ana"


def test_stale_retry_cannot_override_a_final_outcome():
    m = ReadModel(CATALOG)
    m.on_status(status("confirmed", 105, attempt=3))
    m.on_status(status("retrying", 103, attempt=2))
    assert m.orders["o1"].status == "confirmed"
    assert m.orders["o1"].attempt == 3


def test_duplicates_are_counted_but_change_nothing():
    m = ReadModel(CATALOG)
    m.on_status(status("confirmed", 101))
    m.on_status(status("confirmed", 102, duplicate=True))
    assert m.orders["o1"].duplicates == 1
    assert m.stats["confirmed"] == 1
    assert m.stats["duplicates_skipped"] == 1


def test_resent_outcome_repairs_a_lost_status():
    """If the first 'confirmed' was never seen, the duplicate's copy still lands."""
    m = ReadModel(CATALOG)
    m.on_order_message(*placed())
    m.on_status(status("confirmed", 102, duplicate=True))
    assert m.orders["o1"].status == "confirmed"
    assert m.stats["confirmed"] == 1


def test_stock_follows_the_newest_event_not_the_last_to_arrive():
    m = ReadModel(CATALOG)
    m.on_status(StatusEvent(order_id="b", event_id="eb", status="confirmed", sku="mug", stock_left=2, at=20))
    m.on_status(StatusEvent(order_id="a", event_id="ea", status="confirmed", sku="mug", stock_left=4, at=10))
    assert m.stock["mug"] == 2


def dlq_message(failed_at, attempts=4):
    headers = [("event_id", b"e1"), ("attempts", str(attempts).encode()), ("error", b"provider down"),
               ("error_type", b"TransientError"), ("original_topic", b"orders"),
               ("failed_at", str(failed_at).encode())]
    return b"o1", b'{"raw": true}', headers


def test_dead_letter_then_replay_then_success():
    m = ReadModel(CATALOG)
    m.on_order_message(*placed())
    m.on_status(status("retrying", 101, attempt=1))
    m.on_dlq(*dlq_message(110))
    assert m.orders["o1"].status == "dead_lettered"
    entry = m.dlq["e1"]
    assert entry.attempts == 4 and entry.raw_value == b'{"raw": true}'
    assert dict(dlq_replay_headers(entry))["first_attempt"] == b"5"

    m.on_status(status("retrying", 120, attempt=5))  # replayed, failed once more
    assert m.orders["o1"].status == "retrying"
    m.on_status(status("confirmed", 125, attempt=6))
    snap = m.snapshot()
    assert snap["orders"][0]["status"] == "confirmed"
    assert snap["dlq"][0]["resolved"] is True
    assert "raw_value" not in snap["dlq"][0]


def test_poison_message_shows_up_without_crashing():
    m = ReadModel(CATALOG)
    m.on_order_message(b"o9", b'{"event_id": "e9", "ord')
    assert m.stats["unparseable"] == 1
    assert m.orders["o9"].detail == "unparseable payload"
