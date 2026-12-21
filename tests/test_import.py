"""Importing the package builds no model: each one is built on its first use."""

import subprocess
import sys
import unittest

CHECK = """
import inspect
from pydantic import BaseModel
import traderspost
from traderspost._generated import models
from traderspost.models import Order, OrderStatus

built = [name for name, cls in vars(models).items() if inspect.isclass(cls) and issubclass(cls, BaseModel) and cls.__pydantic_complete__]
assert not built, built
order = Order.model_construct()
assert not Order.__pydantic_complete__
assert OrderStatus.__get_pydantic_core_schema__  # the enums keep an unknown value, which a model built on first use picks up
print("ok")
"""


class ImportTest(unittest.TestCase):
    def test_importing_the_package_builds_no_model_schema(self) -> None:
        result = subprocess.run([sys.executable, "-W", "error", "-c", CHECK], capture_output=True, text=True, check=False)

        self.assertEqual("ok", result.stdout.strip(), result.stderr)

    def test_a_model_is_built_on_its_first_use_and_keeps_a_status_it_does_not_know(self) -> None:
        from traderspost.models import Order

        self.assertEqual("brand_new", Order.from_dict({**_order(), "status": "brand_new"}).status)
        self.assertTrue(Order.__pydantic_complete__)


def _order() -> dict:
    return {
        "id": "1", "symbol": "AAPL", "asset_class": "equity", "side": "buy", "instruction": "buy", "type": "market", "status": "filled",
        "quantity": "1", "filled_quantity": "1", "notional": None, "estimated_quantity": None, "limit_price": None, "stop_price": None,
        "trail_type": None, "trail_price": None, "trail_percent": None, "time_in_force": "day", "good_until_date": None, "extended_hours": False,
        "client_order_id": None, "order_class": "simple", "option_type": None, "expiration_date": None, "average_fill_price": None, "fees": None,
        "fee_currency": None, "reject_reason": None, "parent_order_id": None, "replaces": None, "replaced_by": None, "created_at": "2026-12-01T10:00:00Z",
        "submitted_at": None, "filled_at": None, "expired_at": None, "canceled_at": None, "failed_at": None, "replaced_at": None, "legs": [],
    }


if __name__ == "__main__":
    unittest.main()
