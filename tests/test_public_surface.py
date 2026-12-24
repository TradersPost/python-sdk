"""What the package shows: the models have a public module, the wire types are not public, the resources do not name the generator."""

import inspect
import pickle
import re
import typing
import unittest
from enum import Enum
from pathlib import Path

from pydantic import BaseModel

import traderspost
from traderspost import models
from traderspost import _operations
from traderspost._generated import models as generated
from traderspost.resources import Orders, Strategies


class PublicSurfaceTest(unittest.TestCase):
    def test_the_oldest_urllib3_allowed_obeys_a_disabled_redirect_and_has_read1(self) -> None:
        # Before 2.5.0 a PoolManager(retries=False) still follows redirects (CVE-2025-50181), and 2.1 has no read1.
        pyproject = (Path(__file__).parent.parent / "pyproject.toml").read_text()
        floor = re.search(r'"urllib3>=([0-9.]+)', pyproject)
        assert floor is not None

        self.assertGreaterEqual(tuple(int(part) for part in floor.group(1).split(".")), (2, 5))

    def test_every_public_model_and_enum_belongs_to_the_public_module(self) -> None:
        classes = [getattr(models, name) for name in models.__all__ if inspect.isclass(getattr(models, name))]

        self.assertGreater(len(classes), 100)

        for cls in classes:
            self.assertEqual("traderspost.models", cls.__module__, cls.__name__)

        self.assertEqual("traderspost.models", models.Strategy.__module__)
        self.assertEqual("traderspost.models", models.OrderSide.__module__)

    def test_a_model_pickles_and_reads_back_through_the_public_module(self) -> None:
        order = models.CreateOrderInput(symbol="AAPL", side="buy", order_type="market", quantity="1")
        again = pickle.loads(pickle.dumps(order))

        self.assertEqual(order, again)
        self.assertIs(models.OrderSide.BUY, pickle.loads(pickle.dumps(models.OrderSide.BUY)))
        self.assertIn(b"traderspost.models", pickle.dumps(order))
        self.assertNotIn(b"_generated", pickle.dumps(order))
        self.assertTrue(repr(type(order)).startswith("<class 'traderspost.models."))

    def test_the_wire_types_are_not_public_and_the_generator_lists_exactly_them(self) -> None:
        wrappers = {name for name in vars(generated) if name[:1].isupper() and name.endswith(("Outcome", "Written", "Previewed"))}

        self.assertEqual(wrappers, set(_operations.WIRE_MODELS))
        self.assertEqual(set(), wrappers & set(models.__all__))
        self.assertTrue(all(not hasattr(models, name) for name in wrappers))
        self.assertIn("Order", models.__all__)  # the same names with another ending are still public models
        self.assertGreater(len(wrappers), 100)

    def test_a_resource_constructor_does_not_show_the_generated_client(self) -> None:
        for resource in (Orders, Strategies, _operations.Operations):
            hints = typing.get_type_hints(resource.__init__)

            for hint in hints.values():
                self.assertFalse(getattr(hint, "__module__", "").startswith("traderspost._generated"), (resource, hint))

            self.assertFalse(any(parameter == "api_client" for parameter in inspect.signature(resource.__init__).parameters))

    def test_no_public_signature_or_return_type_names_a_generated_module(self) -> None:
        for resource in (Orders, Strategies):
            for name, method in inspect.getmembers(resource, inspect.isfunction):
                if name.startswith("_"):
                    continue

                for hint in typing.get_type_hints(method).values():
                    for part in (hint, *typing.get_args(hint)):
                        module = getattr(part, "__module__", "") or ""
                        self.assertFalse(module.startswith("traderspost._generated") and not issubclass(part, (BaseModel, Enum)), (name, part))

        self.assertTrue(hasattr(traderspost, "Client"))


if __name__ == "__main__":
    unittest.main()
