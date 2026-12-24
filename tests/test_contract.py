"""Contract tests: the client against the shared mock of the API (`contract/server.js`).

They need the mock: set CONTRACT_BASE_URL (CI sets http://127.0.0.1:8089); without it they are skipped.
"""
import json
import os
import socket
import unittest
import urllib.request
from typing import Any, List
from unittest import mock as unittest_mock
from uuid import UUID

import urllib3

from traderspost.client import VERSION
from traderspost import (
    APIConnectionError,
    AuthenticationError,
    Client,
    ConfigurationError,
    ConflictError,
    NotFoundError,
    PaymentRequiredError,
    PermissionDeniedError,
    RateLimitError,
    ServerError,
    InvalidArgumentError,
    TradersPostError,
    ValidationFailedError,
)

BASE_URL = os.environ.get("CONTRACT_BASE_URL", "").rstrip("/")
TOKEN = "contract-test-token"
STRATEGY_ID = UUID("5b1f0a3e-6c2d-4e8a-9b7f-1d2c3e4f5a6b")
KEY = "key-123"


def scenario(suffix: str) -> UUID:
    return UUID("00000000-0000-0000-0000-" + suffix.rjust(12, "0"))


HELD: List[socket.socket] = []  # bound and not listening: a connection is refused, and nobody else is given the port


def closed_port() -> str:
    probe = socket.socket()
    probe.bind(("127.0.0.1", 0))
    HELD.append(probe)

    return f"http://127.0.0.1:{probe.getsockname()[1]}"


def mock(path: str) -> Any:
    with urllib.request.urlopen(BASE_URL + path) as response:
        return json.load(response)


@unittest.skipUnless(BASE_URL, "CONTRACT_BASE_URL is not set: start `node contract/server.js` and set it to run the contract tests")
class ContractTest(unittest.TestCase):
    def setUp(self) -> None:
        mock("/__reset")
        self.client = Client(TOKEN, base_url=BASE_URL)
        self.addCleanup(self.client.close)

    def test_account_get_sends_the_bearer_token_and_parses_the_account(self) -> None:
        account = self.client.account.get()

        self.assertEqual("Wage Capital", account.name)
        self.assertTrue(account.is_active)
        seen = mock("/__requests")
        self.assertEqual(["GET"], [r["method"] for r in seen])
        self.assertEqual("Bearer " + TOKEN, seen[0]["headers"]["authorization"])
        self.assertTrue(seen[0]["headers"]["user-agent"].startswith("traderspost-python/" + VERSION), seen[0]["headers"]["user-agent"])
        self.assertNotIn("idempotency-key", seen[0]["headers"])

    def test_the_token_comes_from_the_environment_and_is_required(self) -> None:
        with unittest_mock.patch.dict(os.environ, {"TRADERSPOST_TOKEN": TOKEN}):
            self.assertEqual("Wage Capital", Client(base_url=BASE_URL).account.get().name)

        with unittest_mock.patch.dict(os.environ, {}, clear=True), self.assertRaises(ConfigurationError):
            Client(base_url=BASE_URL)

        with self.assertRaises(ConfigurationError):
            Client("   ", base_url=BASE_URL)

    def test_a_wrong_token_raises_authentication_error_with_the_problem(self) -> None:
        with self.assertRaises(AuthenticationError) as raised:
            Client("wrong-token", base_url=BASE_URL).account.get()

        error = raised.exception
        self.assertEqual(401, error.status)
        self.assertEqual("invalid_token", error.code)
        self.assertIsInstance(error, TradersPostError)
        self.assertIsNotNone(error.problem)
        self.assertEqual(401, error.problem.status if error.problem else None)

    def test_each_error_status_raises_its_class_with_status_code_and_request_id(self) -> None:
        expected = {
            "401": AuthenticationError,
            "402": PaymentRequiredError,
            "403": PermissionDeniedError,
            "404": NotFoundError,
            "409": ConflictError,
            "422": ValidationFailedError,
            "500": ServerError,
        }

        for suffix, error_class in expected.items():
            with self.subTest(status=suffix), self.assertRaises(error_class) as raised:
                self.client.strategies.get(scenario(suffix))

            error = raised.exception
            self.assertIs(type(error), error_class)
            self.assertEqual(int(suffix), error.status)
            self.assertEqual("req-" + suffix, error.request_id)
            self.assertTrue(error.message.startswith("The mock answers"))
            self.assertNotIn("req-", str(error))

    def test_a_validation_error_lists_its_fields(self) -> None:
        with self.assertRaises(ValidationFailedError) as raised:
            self.client.strategies.get(scenario("422"))

        self.assertEqual("quantity", raised.exception.errors[0].field)
        self.assertEqual("unprocessable_content", raised.exception.code)

    def test_a_rate_limit_is_raised_once_with_retry_after_and_the_call_is_not_repeated(self) -> None:
        with self.assertRaises(RateLimitError) as raised:
            self.client.strategies.get(scenario("429"))

        self.assertEqual(1.0, raised.exception.retry_after)
        self.assertTrue(raised.exception.retryable)
        self.assertEqual(1, len(mock("/__requests")))

    def test_a_write_after_a_503_with_retry_after_is_repeated_by_the_caller_with_the_same_key(self) -> None:
        with self.assertRaises(ServerError) as raised:
            self.client.strategies.enable(scenario("f503"))

        self.assertTrue(raised.exception.retryable)
        self.assertIsNotNone(raised.exception.retry_after)

        result = self.client.strategies.enable(scenario("f503"), idempotency_key=raised.exception.idempotency_key)

        self.assertTrue(result.enabled)
        seen = mock("/__requests")
        self.assertEqual(2, len(seen))
        self.assertTrue(seen[0]["headers"]["idempotency-key"])
        self.assertEqual(seen[0]["headers"]["idempotency-key"], seen[1]["headers"]["idempotency-key"])

    def test_a_write_after_a_fixed_503_raises_after_one_request(self) -> None:
        with self.assertRaises(ServerError) as raised:
            self.client.strategies.enable(scenario("503"))

        self.assertEqual(503, raised.exception.status)
        self.assertEqual(1, len(mock("/__requests")))

    def test_a_write_after_a_502_is_not_retryable(self) -> None:
        with self.assertRaises(ServerError) as raised:
            self.client.strategies.enable(scenario("502"))

        self.assertFalse(raised.exception.retryable)
        self.assertEqual(1, len(mock("/__requests")))

    def test_a_429_on_a_write_is_repeated_by_the_caller_with_the_same_idempotency_key(self) -> None:
        with self.assertRaises(RateLimitError) as raised:
            self.client.strategies.enable(scenario("f429"))

        result = self.client.strategies.enable(scenario("f429"), idempotency_key=raised.exception.idempotency_key)

        self.assertTrue(result.enabled)
        seen = mock("/__requests")
        self.assertEqual(2, len(seen))
        self.assertTrue(seen[0]["headers"]["idempotency-key"])
        self.assertEqual(seen[0]["headers"]["idempotency-key"], seen[1]["headers"]["idempotency-key"])

    def test_a_per_call_header_reaches_the_mock_and_the_next_call_has_none(self) -> None:
        self.client.account.get(headers={"X-Trace-Id": "trace-42"})
        self.client.account.get()

        first, second = mock("/__requests")
        self.assertEqual("trace-42", first["headers"]["x-trace-id"])
        self.assertEqual("Bearer " + TOKEN, first["headers"]["authorization"])
        self.assertNotIn("x-trace-id", second["headers"])

    def test_a_connection_that_fails_raises_api_connection_error(self) -> None:
        client = Client(TOKEN, base_url=closed_port())

        with self.assertRaises(APIConnectionError) as raised:
            client.account.get()

        self.assertFalse(hasattr(raised.exception, "status"))
        self.assertTrue(raised.exception.retryable)

    def test_enable_answers_the_result_and_sends_the_idempotency_key(self) -> None:
        result = self.client.strategies.enable(STRATEGY_ID, idempotency_key=KEY)

        self.assertTrue(result.enabled)
        self.assertTrue(result.changed)
        seen = mock("/__requests")
        self.assertEqual(1, len(seen))
        self.assertEqual("POST", seen[0]["method"])
        self.assertEqual("/v1/strategies/%s/enable" % STRATEGY_ID, seen[0]["path"])
        self.assertEqual({}, seen[0]["query"])
        self.assertEqual(KEY, seen[0]["headers"]["idempotency-key"])

    def test_a_write_without_a_key_gets_a_random_one(self) -> None:
        self.client.strategies.enable(STRATEGY_ID)
        self.client.strategies.enable(STRATEGY_ID)

        keys = [r["headers"]["idempotency-key"] for r in mock("/__requests")]
        self.assertEqual(2, len(set(keys)))
        self.assertRegex(keys[0], r"^[0-9a-f-]{36}$")

    def test_a_write_answered_idempotency_in_progress_has_an_unknown_outcome_and_names_its_key(self) -> None:
        for suffix in ("a409", "b409"):
            with self.assertRaises(ConflictError) as raised:
                self.client.strategies.enable(scenario(suffix), idempotency_key=KEY)

            self.assertEqual("idempotency_in_progress", raised.exception.code, suffix)
            self.assertTrue(raised.exception.outcome_unknown, suffix)
            self.assertFalse(raised.exception.retryable, suffix)
            self.assertEqual(KEY, raised.exception.idempotency_key, suffix)

        for call in (
            lambda: self.client.strategies.preview_enable(scenario("a409")),
            lambda: self.client.strategies.get(scenario("a409")),
            lambda: self.client.strategies.enable(scenario("409")),
        ):
            with self.assertRaises(ConflictError) as raised:
                call()

            self.assertFalse(raised.exception.outcome_unknown)

    def test_preview_enable_answers_the_preview_and_sends_dry_run(self) -> None:
        preview = self.client.strategies.preview_enable(STRATEGY_ID)

        self.assertEqual(1, len(preview.would_change))
        self.assertEqual("Momentum", preview.would_change[0].name)
        seen = mock("/__requests")
        self.assertEqual({"dry_run": "true"}, seen[0]["query"])
        self.assertEqual("POST", seen[0]["method"])
        self.assertNotIn("idempotency-key", seen[0]["headers"])

    def test_list_all_follows_the_cursor_and_typed_items_come_back(self) -> None:
        names = [strategy.name for strategy in self.client.strategies.list_all()]

        self.assertGreaterEqual(len(names), 1)
        paths = [(r["path"], r["query"]) for r in mock("/__requests")]
        self.assertEqual(("/v1/strategies", {}), paths[0])
        self.assertEqual({"cursor": "page2"}, paths[1][1])

    def test_paginate_still_works_with_any_list_method(self) -> None:
        self.assertEqual(
            [s.id for s in self.client.strategies.list_all()],
            [s.id for s in Client.paginate(self.client.strategies.list)],
        )

    def test_the_http_client_you_pass_is_used(self) -> None:
        pool = urllib3.PoolManager(retries=False)
        calls = []
        original = pool.request

        def spy(*args: Any, **kwargs: Any) -> Any:
            calls.append(args[1])
            return original(*args, **kwargs)

        pool.request = spy  # type: ignore[method-assign]

        Client(TOKEN, base_url=BASE_URL, http_client=pool).account.get()

        self.assertEqual([BASE_URL + "/v1/account"], calls)

    def test_user_agent_suffix_and_context_manager(self) -> None:
        with Client(TOKEN, base_url=BASE_URL, user_agent="my-bot/1.2") as client:
            client.account.get()

        self.assertTrue(mock("/__requests")[0]["headers"]["user-agent"].endswith(" my-bot/1.2"))
        self.assertNotIn(TOKEN, repr(client))

    def test_a_bad_argument_raises_invalid_argument_error_in_the_callers_words(self) -> None:
        with self.assertRaises(InvalidArgumentError) as raised:
            self.client.strategies.get("nope")  # type: ignore[arg-type]

        self.assertIsInstance(raised.exception, TradersPostError)
        self.assertTrue(str(raised.exception).startswith("strategy_id: "), str(raised.exception))
        self.assertNotIn("StrategiesApi", str(raised.exception))

        with self.assertRaises(InvalidArgumentError) as raised:
            self.client.strategies.list(limit=100000)

        self.assertTrue(str(raised.exception).startswith("limit: "), str(raised.exception))
        self.assertEqual([], mock("/__requests"))

    def test_with_response_answers_the_data_and_the_http_facts(self) -> None:
        answer = self.client.with_response(self.client.strategies.enable, STRATEGY_ID, idempotency_key=KEY)

        self.assertTrue(answer.data.enabled)
        self.assertEqual(200, answer.status)
        self.assertFalse(answer.idempotent_replayed)
        self.assertIsNone(answer.retry_after)

    def test_a_connection_error_names_the_host_and_the_cause(self) -> None:
        client = Client(TOKEN, base_url=closed_port())

        with self.assertRaises(APIConnectionError) as raised:
            client.account.get()

        self.assertTrue(str(raised.exception).startswith("No whole answer from 127.0.0.1:"), str(raised.exception))
        self.assertNotIn(TOKEN, str(raised.exception))

    def test_a_new_enum_value_from_the_server_is_kept(self) -> None:
        from traderspost.models import CreateOrderInput, OrderSide

        known = CreateOrderInput(symbol="A", side="buy", order_type="market")
        unknown = CreateOrderInput.from_dict({"symbol": "A", "side": "short_sell", "order_type": "market"})

        self.assertIs(OrderSide.BUY, known.side)
        self.assertEqual("short_sell", unknown.side)

    def test_the_resources_can_be_replaced_by_test_doubles(self) -> None:
        from unittest.mock import create_autospec

        from traderspost.resources import Strategies

        strategies = create_autospec(Strategies, instance=True)
        strategies.list_all.return_value = iter([])

        self.assertEqual([], list(strategies.list_all(owned=True)))


if __name__ == "__main__":
    unittest.main()
