import pytest

from orderpipe.events import OrderPlaced
from orderpipe.processor import FakePaymentProvider
from orderpipe.store import Store


@pytest.fixture
def store(tmp_path):
    s = Store(str(tmp_path / "test.db"), seed={"mug": {"name": "Mug", "stock": 5}})
    yield s
    s.close()


@pytest.fixture
def payments():
    return FakePaymentProvider()


@pytest.fixture
def order():
    def make(**kw) -> OrderPlaced:
        defaults = dict(customer="Ana", sku="mug", qty=2)
        return OrderPlaced.new(**{**defaults, **kw})

    return make
