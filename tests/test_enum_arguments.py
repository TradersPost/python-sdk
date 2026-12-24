"""An argument is checked strictly, an answer is read tolerantly: a bad enum value never reaches the server, a new one from the server never fails."""

import asyncio
import importlib.util
import inspect
import subprocess
import sys
import unittest
from concurrent.futures import ThreadPoolExecutor
from typing import Any, Callable, Dict

from test_client import Server, closed_port
from test_import import _order
from traderspost import AsyncClient, Client, InvalidArgumentError
from traderspost.models import Order

ACCOUNT = "00000000-0000-4000-8000-000000000000"
HTTPX = importlib.util.find_spec("httpx") is not None
ORDER_BODY = {"symbol": "AAPL", "side": "buy", "order_type": "market", "quantity": "1"}

BAD_CALLS: Dict[str, Callable[[Any], Any]] = {
    "query status": lambda c: c.orders.list(ACCOUNT, status="nope"),
    "query mode": lambda c: c.orders.list(ACCOUNT, mode="nope"),
    "query quote_currency": lambda c: c.positions.list(ACCOUNT, quote_currency="XXX"),
    "query asset_class": lambda c: c.quotes.get(ACCOUNT, "AAPL", asset_class="nope"),
    "query order_by": lambda c: c.strategies.list(order_by="nope"),
    "body side": lambda c: c.orders.create(ACCOUNT, {**ORDER_BODY, "side": "sideways"}),
    "body order_type": lambda c: c.orders.create(ACCOUNT, {**ORDER_BODY, "order_type": "nope"}),
}

# The same checks in a fresh interpreter, in each order, so that the result cannot depend on what was built before.
ORDERED = """
import threading
from traderspost import Client, InvalidArgumentError
from traderspost.models import Order

ACCOUNT = "00000000-0000-4000-8000-000000000000"
client = Client("t", base_url="http://127.0.0.1:9")
ORDER = {order}


def decode():
    assert Order.from_dict({{**ORDER, "status": "brand_new"}}).status == "brand_new"


def refused(call):
    try:
        call()
    except InvalidArgumentError:
        return
    raise AssertionError("an invalid argument was accepted")


def query():
    refused(lambda: client.orders.list(ACCOUNT, status="nope"))


def body():
    refused(lambda: client.orders.create(ACCOUNT, {{"symbol": "A", "side": "sideways", "order_type": "market", "quantity": "1"}}))


def in_thread(function):
    thread = threading.Thread(target=function)
    thread.start()
    thread.join()


{run}
decode()
query()
body()
print("ok")
"""

RUNS = {
    "a decode first": "decode()",
    "a query argument first": "query()",
    "a body argument first": "body()",
    "a decode between the first calls of two methods": "query(); decode(); body()",
    "a decode in another thread first": "in_thread(decode); query()",
    "a call in another thread first": "in_thread(query); decode()",
}


class EnumArgumentsTest(unittest.TestCase):
    def test_an_enum_argument_the_api_does_not_know_raises_invalid_argument_error_before_anything_is_sent(self) -> None:
        client = Client("t", base_url=closed_port())
        self.addCleanup(client.close)

        for name, call in BAD_CALLS.items():
            with self.subTest(name), self.assertRaises(InvalidArgumentError) as caught:
                call(client)

            self.assertTrue(caught.exception.errors and all(issue.field and issue.message for issue in caught.exception.errors), name)

    def test_the_failing_field_is_named(self) -> None:
        client = Client("t", base_url=closed_port())
        self.addCleanup(client.close)

        with self.assertRaises(InvalidArgumentError) as caught:
            client.orders.list(ACCOUNT, status="nope")  # type: ignore[arg-type]

        self.assertEqual(["status"], [issue.field for issue in caught.exception.errors])

    def test_a_known_enum_argument_is_sent(self) -> None:
        server = Server(lambda path, attempt: (200, {}, {"data": [], "pagination": {"limit": 1, "has_more": False, "next_cursor": None}}))
        self.addCleanup(server.close)
        client = Client("t", base_url=server.url)
        self.addCleanup(client.close)

        client.orders.list(ACCOUNT, status="open")
        self.assertIn("status=open", server.seen[0]["path"])

    def test_an_enum_value_the_server_adds_in_an_answer_is_kept_as_the_string_it_sent(self) -> None:
        server = Server(lambda path, attempt: (200, {}, {"data": [{**_order(), "status": "brand_new"}], "pagination": {"limit": 1, "has_more": False, "next_cursor": None}}))
        self.addCleanup(server.close)
        client = Client("t", base_url=server.url)
        self.addCleanup(client.close)

        with self.assertRaises(InvalidArgumentError):
            client.orders.list(ACCOUNT, status="nope")

        self.assertEqual("brand_new", client.orders.list(ACCOUNT).data[0].status)  # the answer of a call whose arguments are checked strictly is read tolerantly
        self.assertEqual("brand_new", Order.from_dict({**_order(), "status": "brand_new"}).status)

    def test_a_single_order_in_an_answer_keeps_a_status_it_does_not_know(self) -> None:
        server = Server(lambda path, attempt: (200, {}, {**_order(), "status": "brand_new"}))
        self.addCleanup(server.close)
        client = Client("t", base_url=server.url)
        self.addCleanup(client.close)

        self.assertEqual("brand_new", client.orders.get(ACCOUNT, ACCOUNT).status)

    @unittest.skipUnless(HTTPX, "needs httpx")
    def test_the_asynchronous_methods_check_their_arguments_strictly_and_read_answers_tolerantly(self) -> None:
        server = Server(lambda path, attempt: (200, {}, {"data": [{**_order(), "status": "brand_new"}], "pagination": {"limit": 1, "has_more": False, "next_cursor": None}}))
        self.addCleanup(server.close)

        async def run() -> None:
            async with AsyncClient("t", base_url=server.url) as client:
                self.assertTrue(inspect.iscoroutinefunction(client.orders.list))

                with self.assertRaises(InvalidArgumentError):
                    await client.orders.list(ACCOUNT, status="nope")  # type: ignore[arg-type]

                with self.assertRaises(InvalidArgumentError):
                    await client.orders.create(ACCOUNT, {**ORDER_BODY, "side": "sideways"})  # type: ignore[arg-type]

                self.assertEqual("brand_new", (await client.orders.list(ACCOUNT)).data[0].status)

        asyncio.run(run())

    def test_the_result_does_not_depend_on_what_was_built_first(self) -> None:
        def fresh(run: str) -> "subprocess.CompletedProcess[str]":
            code = ORDERED.format(order=repr(_order()), run=run)

            return subprocess.run([sys.executable, "-W", "error", "-c", code], capture_output=True, text=True, check=False)

        with ThreadPoolExecutor(len(RUNS)) as interpreters:  # each is a process of its own: they share nothing
            results = dict(zip(RUNS, interpreters.map(fresh, RUNS.values()), strict=True))

        for name, result in results.items():
            with self.subTest(name):
                self.assertEqual("ok", result.stdout.strip(), result.stderr)


if __name__ == "__main__":
    unittest.main()
