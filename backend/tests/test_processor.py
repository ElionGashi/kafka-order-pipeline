import pytest

from orderpipe.processor import process
from orderpipe.retry import PermanentError, TransientError


def raw(o):
    return o.model_dump_json().encode()


def test_confirms_and_decrements_stock(store, payments, order):
    o = order(qty=2)
    result = process(store, payments, raw(o), attempt=1)
    assert result.status == "confirmed"
    assert result.stock_left == 3
    assert store.stock("mug") == 3
    assert store.order_count() == 1


def test_same_event_twice_is_applied_once(store, payments, order):
    o = order(qty=2)
    first = process(store, payments, raw(o), attempt=1)
    second = process(store, payments, raw(o), attempt=1)

    assert second.duplicate is True
    # The stored outcome is re-sent, so a lost status message gets repaired.
    assert second.status == first.status == "confirmed"
    assert second.stock_left == first.stock_left
    assert store.stock("mug") == 3  # not 1
    assert store.order_count() == 1
    assert len(payments.charges) == 1


def test_out_of_stock_is_a_business_rejection_not_an_error(store, payments, order):
    result = process(store, payments, raw(order(qty=6)), attempt=1)
    assert result.status == "rejected"
    assert "out of stock" in result.detail
    assert store.stock("mug") == 5
    assert payments.charges == {}


def test_rejection_is_also_deduplicated(store, payments, order):
    o = order(qty=6)
    process(store, payments, raw(o), attempt=1)
    again = process(store, payments, raw(o), attempt=1)
    assert again.duplicate and again.status == "rejected"


def test_unknown_product_is_rejected(store, payments, order):
    assert process(store, payments, raw(order(sku="nope")), attempt=1).status == "rejected"


def test_transient_failure_leaves_no_trace(store, payments, order):
    o = order(fail_times=2)
    for attempt in (1, 2):
        with pytest.raises(TransientError):
            process(store, payments, raw(o), attempt=attempt)
        # Rolled back: no stock change and no dedupe row, so the retry is clean.
        assert store.stock("mug") == 5
        assert store.processed_outcome(o.event_id) is None

    result = process(store, payments, raw(o), attempt=3)
    assert result.status == "confirmed" and result.attempt == 3
    assert store.stock("mug") == 3


@pytest.mark.parametrize("payload", [b"not json {", b"", b'{"order_id": "x"}', None])
def test_bad_payload_is_permanent(store, payments, payload):
    with pytest.raises(PermanentError):
        process(store, payments, payload, attempt=1)


def test_invalid_quantity_is_permanent(store, payments, order):
    bad = raw(order()).replace(b'"qty":2', b'"qty":-3')
    with pytest.raises(PermanentError, match="qty"):
        process(store, payments, bad, attempt=1)


def test_two_stores_on_one_db_never_double_apply(tmp_path, payments, order):
    """Two workers sharing the database (e.g. after a rebalance) and racing on
    the same event: the BEGIN IMMEDIATE re-check makes the second one a no-op."""
    from orderpipe.store import Store

    path = str(tmp_path / "shared.db")
    a = Store(path, seed={"mug": {"stock": 5}})
    b = Store(path, seed={"mug": {"stock": 5}})
    o = order(qty=1)
    results = [process(a, payments, raw(o), 1), process(b, payments, raw(o), 1)]
    assert [r.duplicate for r in results] == [False, True]
    assert a.stock("mug") == 4
    a.close()
    b.close()
