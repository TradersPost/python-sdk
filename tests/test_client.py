import asyncio
import email.utils
import json
import os
import socket
import threading
import time
from types import SimpleNamespace
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from unittest import mock
from typing import Any, Callable, Dict, List, Tuple

import urllib3

from traderspost import (
    ApiError,
    AsyncClient,
    AuthenticationError,
    BadRequestError,
    ConflictError,
    PaymentRequiredError,
    PermissionDeniedError,
)
from traderspost import InvalidArgumentError, NotFoundError, APIConnectionError, APITimeoutError, Client, ConfigurationError, RateLimitError, ServerError, ValidationFailedError
from traderspost.client import _parse_retry_after
from traderspost.exceptions import TradersPostError
from traderspost.models import CreateOrderInput, CreateStrategyInput

STRATEGY = {
    "owned": True, "name": "s", "style": "systematic", "asset_class": "us_equity", "enabled": True,
    "allow_auto_submit": False, "allow_live_trading": False, "allow_any_ticker": True, "tickers": [],
    "created_at": "2026-12-19T00:00:00Z", "updated_at": "2026-12-19T00:00:00Z", "app_url": "https://app.traderspost.io/s",
}
ORDER_ID = "00000000-0000-4000-8000-000000000000"
Answer = Callable[[str, int], Tuple[int, Dict[str, str], Any]]


def closed_port() -> str:
    """A local address nothing listens on."""
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        return f"http://127.0.0.1:{probe.getsockname()[1]}"


def page(ids: List[str], next_cursor: Any) -> Dict[str, Any]:
    return {
        "data": [{**STRATEGY, "id": i} for i in ids],
        "pagination": {"limit": 2, "has_more": next_cursor is not None, "next_cursor": next_cursor},
    }


class Stalled:
    """A body that stops after its first bytes, as the headers promised more: it waits for the server's gate (or `trickle` seconds a chunk)."""

    def __init__(self, trickle: float = 0.0) -> None:
        self.trickle = trickle


class Reset:
    """A body cut short: the connection closes after its first bytes."""


class Raw:
    """A body sent as these bytes, not as JSON of a value."""

    def __init__(self, data: bytes) -> None:
        self.data = data


class Server:
    """Answers from `answer(path, attempt)` -> (status, headers, body) and records every request.

    A handler that waits for a test (a timeout test) waits on `gate`, which `close()` releases before it shuts the server down.
    """

    def __init__(self, answer: Answer) -> None:
        seen: List[Dict[str, Any]] = []
        self.seen = seen
        gate = self.gate = threading.Event()

        class Handler(BaseHTTPRequestHandler):
            def _serve(self) -> None:
                length = int(self.headers.get("Content-Length") or 0)
                raw = self.rfile.read(length)
                seen.append({"method": self.command, "path": self.path, "body": raw, "key": self.headers.get("Idempotency-Key"), "auth": self.headers.get("Authorization"),
                             "headers": {name.lower(): value for name, value in self.headers.items()}})
                status, headers, body = answer(self.path, len(seen))
                if isinstance(body, Raw):
                    payload = body.data
                elif isinstance(body, (Stalled, Reset)):
                    payload = b'{"data": [], "pagination": {"limit": 1, "has_more": false, "next_cursor": null}}'
                else:
                    payload = json.dumps(body).encode()
                try:
                    if isinstance(body, (Stalled, Reset)):
                        self.send_response(status)
                        self.send_header("Content-Type", "application/json")
                        self.send_header("Content-Length", str(len(payload)))
                        self.end_headers()
                        self.wfile.write(payload[:10])
                        self.wfile.flush()
                        if isinstance(body, Reset):
                            self.close_connection = True
                            return
                        if body.trickle:
                            for byte in payload[10:]:
                                if gate.wait(body.trickle):
                                    return
                                self.wfile.write(bytes([byte]))
                                self.wfile.flush()
                            return
                        gate.wait(5)
                        return
                    self.send_response(status)
                    self.send_header("Content-Type", "application/json")
                    for name, value in headers.items():
                        self.send_header(name, value)
                    self.send_header("Content-Length", str(len(payload)))
                    self.end_headers()
                    self.wfile.write(payload)
                except (BrokenPipeError, ConnectionResetError):
                    pass  # the client gave up (a timeout test)

            do_GET = do_POST = do_PATCH = do_DELETE = _serve

            def log_message(self, *args: Any) -> None:
                pass

        self.httpd = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.httpd.daemon_threads = True
        self.url = f"http://127.0.0.1:{self.httpd.server_port}"
        threading.Thread(target=lambda: self.httpd.serve_forever(poll_interval=0.01), daemon=True).start()

    def close(self) -> None:
        self.gate.set()
        self.httpd.shutdown()
        self.httpd.server_close()


class ClientTest(unittest.TestCase):
    def serve(self, answer: Answer) -> Server:
        server = Server(answer)
        self.addCleanup(server.close)
        return server

    def client(self, server: Server, **options: Any) -> Client:
        client = Client(token=options.pop("token", "t0ken"), base_url=server.url, **options)
        self.addCleanup(client.close)
        return client

    def test_a_429_is_sent_once_and_exposes_what_the_caller_needs_to_decide(self) -> None:
        body = {"code": "rate_limited", "detail": "slow down", "request_id": "req-9"}
        server = self.serve(lambda path, attempt: (429, {"Retry-After": "7", "X-Custom": "yes"}, body))
        client = self.client(server)

        with self.assertRaises(RateLimitError) as raised:
            client.strategies.list()

        error = raised.exception
        self.assertEqual(1, len(server.seen))
        self.assertEqual(429, error.status)
        self.assertEqual(7.0, error.retry_after)
        self.assertEqual("yes", error.headers["x-custom"])
        self.assertEqual("7", error.headers["retry-after"])
        self.assertEqual("req-9", error.request_id)
        self.assertEqual(body, json.loads(error.body or ""))
        self.assertEqual("rate_limited", error.code)
        self.assertTrue(error.retryable)
        self.assertIsNone(error.idempotency_key)
        self.assertEqual("Bearer t0ken", server.seen[0]["auth"])
        self.assertIsNone(server.seen[0]["key"])

    def test_retry_after_is_read_as_seconds_or_as_a_date_and_is_none_when_absent_or_unreadable(self) -> None:
        for value, expected in (("3", 3.0), ("0", 0.0), (None, None), ("soon", None), ("-5", None), ("nan", None), ("inf", None), ("Not, a date", None)):
            self.assertEqual(expected, _parse_retry_after(value), value)

        future = email.utils.formatdate(time.time() + 120, usegmt=True)
        self.assertTrue(100 < (_parse_retry_after(future) or 0) <= 120)
        self.assertEqual(0.0, _parse_retry_after(email.utils.formatdate(time.time() - 100, usegmt=True)))

    def test_nothing_is_ever_sent_twice_by_the_client(self) -> None:
        for status in (429, 502, 503, 504):
            for call in (lambda c: c.strategies.list(), lambda c: c.strategies.create(CreateStrategyInput(name="s"))):
                server = self.serve(lambda path, attempt, status=status: (status, {"Retry-After": "0"}, {"code": "x"}))

                with self.assertRaises(TradersPostError):
                    call(self.client(server))

                self.assertEqual(1, len(server.seen), status)

        self.assertFalse(hasattr(Client("t"), "max_retries"))
        with self.assertRaises(TypeError):
            Client("t", max_retries=2)  # type: ignore[call-arg]

    def test_an_answer_to_a_write_that_cannot_be_read_is_an_api_error_with_its_key_and_an_unknown_outcome(self) -> None:
        order = CreateOrderInput(symbol="AAPL", side="buy", order_type="market", quantity="1")

        for _, answer in (
            ("text/html", b"<html>Bad gateway</html>"),
            ("application/json", b'{"dry_run": false, "result":'),
            ("application/json", b"null"),
            ("application/json", b'{"dry_run": true}'),
            ("application/json", b"\xff\xfe"),
        ):
            with self.subTest(answer=answer):
                server = Server(lambda path, attempt, answer=answer: (200, {}, Raw(answer)))
                self.addCleanup(server.close)
                client = self.client(server)

                with self.assertRaises(ApiError) as raised:
                    client.orders.create(ORDER_ID, order, idempotency_key="read-key")

                self.assertEqual("unexpected_response", raised.exception.code)
                self.assertEqual(200, raised.exception.status)
                self.assertEqual("read-key", raised.exception.idempotency_key)
                self.assertTrue(raised.exception.outcome_unknown)
                self.assertFalse(raised.exception.retryable)

                with self.assertRaises(TradersPostError) as previewed:
                    client.orders.preview_create(ORDER_ID, order)

                self.assertFalse(previewed.exception.outcome_unknown)

    def test_an_interrupted_write_carries_its_key_and_an_unknown_outcome(self) -> None:
        client = Client("t0ken", base_url=closed_port())
        order = CreateOrderInput(symbol="AAPL", side="buy", order_type="market", quantity="1")

        with mock.patch("traderspost.client._ApiClient._exchange", side_effect=KeyboardInterrupt):
            with self.assertRaises(KeyboardInterrupt) as raised:
                client.orders.create(ORDER_ID, order, idempotency_key="interrupted-key")

        self.assertEqual("interrupted-key", getattr(raised.exception, "idempotency_key", None))
        self.assertTrue(getattr(raised.exception, "outcome_unknown", False))

    def test_a_write_error_exposes_the_idempotency_key_that_was_sent_and_a_problem_raises_its_class(self) -> None:
        problem = {
            "type": "about:blank", "title": "x", "status": 422, "code": "validation_failed", "detail": "quantity is required",
            "errors": [{"field": "quantity", "message": "is required"}],
        }
        server = self.serve(lambda path, attempt: (422, {}, problem))
        client = self.client(server)

        with self.assertRaises(ValidationFailedError) as raised:
            client.strategies.create(CreateStrategyInput(name="s"))

        error = raised.exception
        self.assertEqual("validation_failed", error.code)
        self.assertEqual(422, error.status)
        self.assertEqual("quantity is required", error.message)
        self.assertEqual("quantity", error.errors[0].field)
        self.assertFalse(error.retryable)
        self.assertEqual(1, len(server.seen))
        self.assertRegex(server.seen[0]["key"], r"^[0-9a-f-]{36}$")
        self.assertEqual(server.seen[0]["key"], error.idempotency_key)

    def test_a_caller_key_is_sent_and_the_error_exposes_it_so_a_write_can_be_repeated_with_it(self) -> None:
        server = self.serve(lambda path, attempt: (503, {"Retry-After": "0"}, {"code": "unavailable"}))
        client = self.client(server)

        with self.assertRaises(ServerError) as raised:
            client.strategies.create(CreateStrategyInput(name="s"), idempotency_key="mine")

        self.assertTrue(raised.exception.retryable)
        self.assertEqual("mine", raised.exception.idempotency_key)

        with self.assertRaises(ServerError):
            client.strategies.create(CreateStrategyInput(name="s"), idempotency_key=raised.exception.idempotency_key)

        self.assertEqual(["mine", "mine"], [request["key"] for request in server.seen])

    def test_a_write_is_not_retryable_after_a_502_a_504_a_bare_503_or_outcome_unknown(self) -> None:
        for reply in (
            (502, {}, {"code": "broker_request_failed"}),
            (504, {}, {"code": "broker_request_failed"}),
            (503, {}, {"code": "unavailable"}),
            (503, {"Retry-After": "1"}, {"code": "order_outcome_unknown", "outcome_unknown": True}),
        ):
            server = self.serve(lambda path, attempt, reply=reply: reply)
            client = self.client(server)
            order = CreateOrderInput(symbol="AAPL", side="buy", order_type="market", quantity="1")

            with self.assertRaises(ServerError) as raised:
                client.orders.create(ORDER_ID, order)

            self.assertFalse(raised.exception.retryable, reply)
            self.assertEqual(1, len(server.seen), reply)

    def test_every_status_has_a_class_and_a_status_without_one_is_an_api_error_never_lost(self) -> None:
        expected = {
            400: BadRequestError, 401: AuthenticationError, 402: PaymentRequiredError, 403: PermissionDeniedError, 404: NotFoundError,
            405: ApiError, 409: ConflictError, 410: ApiError, 413: ApiError, 422: ValidationFailedError, 429: RateLimitError, 500: ServerError, 599: ServerError,
        }

        for status, error_class in expected.items():
            server = self.serve(lambda path, attempt, status=status: (status, {}, {"code": "x", "detail": "d"}))

            with self.subTest(status=status), self.assertRaises(ApiError) as raised:
                self.client(server).strategies.get(ORDER_ID)

            self.assertIs(error_class, type(raised.exception))
            self.assertEqual(status, raised.exception.status)

        self.assertFalse(issubclass(ValidationFailedError, BadRequestError))  # flat: one class per status
        self.assertFalse(issubclass(BadRequestError, ValidationFailedError))

    def test_the_local_and_the_no_answer_errors_are_outside_the_api_branch_and_carry_no_api_fields(self) -> None:
        for error_class in (ConfigurationError, InvalidArgumentError, APIConnectionError, APITimeoutError):
            self.assertTrue(issubclass(error_class, TradersPostError))
            self.assertFalse(issubclass(error_class, ApiError), error_class)

        local = ConfigurationError("no token")
        for name in ("status", "headers", "retry_after", "problem", "body", "request_id", "idempotency_key"):
            self.assertFalse(hasattr(local, name), name)

        self.assertFalse(local.outcome_unknown)
        self.assertFalse(local.retryable)
        self.assertNotIsInstance(APITimeoutError("t"), APIConnectionError)

    def test_a_403_exposes_the_scopes_it_needed(self) -> None:
        problem = {"title": "Forbidden", "status": 403, "code": "insufficient_scope", "detail": "no", "required_scopes": ["write:trading:live"]}
        server = self.serve(lambda path, attempt: (403, {}, problem))

        with self.assertRaises(PermissionDeniedError) as raised:
            self.client(server).strategies.get(ORDER_ID)

        self.assertEqual(["write:trading:live"], raised.exception.required_scopes)

    def test_outcome_unknown_is_true_only_for_a_write_that_may_have_been_applied(self) -> None:
        order = CreateOrderInput(symbol="AAPL", side="buy", order_type="market", quantity="1")
        none: Dict[str, str] = {}
        retry = {"Retry-After": "1"}
        kept = {"Retry-After": "1", "Idempotency-Key-Kept": "true"}
        says = ({"Retry-After": "1"}, {"code": "x", "outcome_unknown": True})
        # (status, headers, body, retryable and outcome_unknown of a plain write, of a read, of a write at a broker)
        matrix: List[Tuple[int, Dict[str, str], Any, Tuple[bool, bool], Tuple[bool, bool], Tuple[bool, bool]]] = [
            (400, none, {"code": "x"}, (False, False), (False, False), (False, False)),
            (404, none, {"code": "x"}, (False, False), (False, False), (False, False)),
            (409, none, {"code": "x"}, (False, False), (False, False), (False, False)),
            (422, none, {"code": "x"}, (False, False), (False, False), (False, False)),
            (500, none, {"code": "x"}, (False, False), (False, False), (False, True)),
            (501, none, {"code": "x"}, (False, False), (False, False), (False, True)),
            (408, none, {"code": "x"}, (False, True), (False, False), (False, True)),
            (429, retry, {"code": "x"}, (True, False), (True, False), (True, False)),
            (502, none, {"code": "x"}, (False, True), (True, False), (False, True)),
            (504, none, {"code": "x"}, (False, True), (True, False), (False, True)),
            (503, none, {"code": "x"}, (False, True), (True, False), (False, True)),
            (503, retry, {"code": "x"}, (True, False), (True, False), (False, True)),
            (503, kept, {"code": "x"}, (False, True), (True, False), (False, True)),
            (503, says[0], says[1], (False, True), (True, False), (False, True)),
            # For a write the body is believed whatever the status says; a read is never of unknown outcome.
            (422, none, says[1], (False, True), (False, False), (False, True)),
            (429, retry, says[1], (False, True), (True, False), (False, True)),
            (500, none, says[1], (False, True), (False, False), (False, True)),
        ]

        for status, headers, body, plain, read, at_broker in matrix:
            server = self.serve(lambda path, attempt, reply=(status, headers, body): reply)
            client = self.client(server)

            for label, call, expected in (
                ("write", lambda client=client: client.strategies.enable(ORDER_ID), plain),
                ("read", lambda client=client: client.strategies.get(ORDER_ID), read),
                ("broker", lambda client=client: client.orders.create(ORDER_ID, order), at_broker),
            ):
                with self.subTest(status=status, headers=headers, call=label), self.assertRaises(ApiError) as raised:
                    call()

                self.assertEqual(expected, (raised.exception.retryable, raised.exception.outcome_unknown))
                self.assertFalse(raised.exception.retryable and raised.exception.outcome_unknown)

    def test_the_six_order_and_position_writes_are_the_calls_at_a_broker_and_no_other_call_is(self) -> None:
        order = CreateOrderInput(symbol="AAPL", side="buy", order_type="market", quantity="1")
        calls: List[Tuple[str, bool, bool, Callable[[Client], Any]]] = [
            ("order create", True, True, lambda c: c.orders.create(ORDER_ID, order)),
            ("order modify", True, True, lambda c: c.orders.modify(ORDER_ID, "ord-1")),
            ("order cancel", True, True, lambda c: c.orders.cancel(ORDER_ID, "ord-1")),
            ("cancel all orders", True, True, lambda c: c.orders.cancel_all(ORDER_ID)),
            ("position close", True, True, lambda c: c.positions.close(ORDER_ID, "AAPL")),
            ("close all positions", True, True, lambda c: c.positions.close_all(ORDER_ID)),
            ("another write", False, True, lambda c: c.strategies.enable(ORDER_ID)),
            ("order read", False, False, lambda c: c.orders.get(ORDER_ID, "ord-1")),
            ("orders list", False, False, lambda c: c.orders.list(ORDER_ID)),
            ("positions read", False, False, lambda c: c.positions.get(ORDER_ID, "AAPL")),
        ]
        answers: List[Tuple[int, Dict[str, str]]] = [(500, {}), (502, {}), (503, {}), (503, {"Retry-After": "1"}), (504, {}), (408, {})]

        for status, headers in answers:
            server = self.serve(lambda path, attempt, reply=(status, headers, {"code": "x"}): reply)
            client = self.client(server)

            for label, at_broker, write, call in calls:
                with self.subTest(status=status, headers=headers, call=label), self.assertRaises(ApiError) as raised:
                    call(client)

                error = raised.exception

                if at_broker:
                    self.assertEqual((False, True), (error.retryable, error.outcome_unknown))
                elif not write:
                    self.assertFalse(error.outcome_unknown)
                elif status == 500:
                    self.assertFalse(error.outcome_unknown)
                elif status == 503 and headers:
                    self.assertEqual((True, False), (error.retryable, error.outcome_unknown))

    def test_a_timeout_a_lost_connection_and_a_stalled_body_of_a_write_say_outcome_unknown_and_a_read_never(self) -> None:
        stalled = self.serve(lambda path, attempt: (200, {}, Stalled()))
        reset = self.serve(lambda path, attempt: (200, {}, Reset()))

        for server, error_class in ((stalled, APITimeoutError), (reset, APIConnectionError)):
            client = self.client(server, timeout=0.3)

            with self.subTest(server=error_class.__name__, call="write"), self.assertRaises(error_class) as raised:
                client.strategies.enable(ORDER_ID)
            self.assertEqual((False, True), (raised.exception.retryable, raised.exception.outcome_unknown))
            self.assertTrue(raised.exception.idempotency_key)

            with self.subTest(server=error_class.__name__, call="read"), self.assertRaises(error_class) as raised:
                client.strategies.get(ORDER_ID)
            self.assertEqual((True, False), (raised.exception.retryable, raised.exception.outcome_unknown))

    def test_a_connection_that_never_opens_is_not_an_unknown_outcome_even_for_a_write(self) -> None:
        with self.assertRaises(APIConnectionError) as raised:
            Client("t", base_url=closed_port()).strategies.enable(ORDER_ID)

        self.assertEqual((True, False), (raised.exception.retryable, raised.exception.outcome_unknown))

    def test_a_connection_that_never_opens_raises_with_its_cause_and_the_key_and_is_retryable_for_a_write(self) -> None:
        client = Client("t", base_url=closed_port())
        order = CreateOrderInput(symbol="AAPL", side="buy", order_type="market", quantity="1")

        with self.assertRaises(APIConnectionError) as raised:
            client.orders.create(ORDER_ID, order, idempotency_key="k1")

        self.assertNotIsInstance(raised.exception, APITimeoutError)
        self.assertIsNotNone(raised.exception.__cause__)
        self.assertEqual("k1", raised.exception.idempotency_key)
        self.assertTrue(raised.exception.retryable)

    def test_a_read_that_times_out_raises_api_timeout_error(self) -> None:
        holder: List[Server] = []

        def slow(path: str, attempt: int) -> Tuple[int, Dict[str, str], Any]:
            holder[0].gate.wait(2)
            return 200, {}, page([], None)

        server = self.serve(slow)
        holder.append(server)
        client = self.client(server, timeout=0.2)

        with self.assertRaises(APITimeoutError) as raised:
            client.strategies.list()

        self.assertIsNotNone(raised.exception.__cause__)
        self.assertEqual(1, len(server.seen))

    def test_a_stalled_body_after_the_headers_is_a_timeout_and_a_retryable_read(self) -> None:
        server = self.serve(lambda path, attempt: (200, {}, Stalled()))
        client = self.client(server, timeout=0.2)

        with self.assertRaises(APITimeoutError) as raised:
            client.strategies.list()

        self.assertTrue(raised.exception.retryable)
        self.assertEqual(1, len(server.seen))

    def test_a_stalled_body_of_a_write_is_a_timeout_that_is_not_retryable(self) -> None:
        for call in (
            lambda client: client.strategies.create(CreateStrategyInput(name="s")),
            lambda client: client.orders.create(ORDER_ID, CreateOrderInput(symbol="AAPL", side="buy", order_type="market", quantity="1")),
        ):
            server = self.serve(lambda path, attempt: (200, {}, Stalled()))
            client = self.client(server, timeout=0.2)

            with self.assertRaises(APITimeoutError) as raised:
                call(client)

            self.assertFalse(raised.exception.retryable)
            self.assertIsNotNone(raised.exception.idempotency_key)
            self.assertEqual(1, len(server.seen))

    def test_a_trickling_body_is_cut_at_the_deadline_of_the_attempt(self) -> None:
        server = self.serve(lambda path, attempt: (200, {}, Stalled(trickle=0.05)))
        client = self.client(server, timeout=0.3)
        started = time.monotonic()

        with self.assertRaises(APITimeoutError):
            client.strategies.list()

        self.assertLess(time.monotonic() - started, 1.0)

    def test_a_body_cut_short_is_a_connection_error_retryable_for_a_read_and_not_for_a_write(self) -> None:
        server = self.serve(lambda path, attempt: (200, {}, Reset()))
        client = self.client(server)

        with self.assertRaises(APIConnectionError) as raised:
            client.strategies.create(CreateStrategyInput(name="s"))

        self.assertNotIsInstance(raised.exception, APITimeoutError)
        self.assertFalse(raised.exception.retryable)

        with self.assertRaises(APIConnectionError) as raised:
            client.strategies.list()

        self.assertTrue(raised.exception.retryable)
        self.assertEqual(2, len(server.seen))

    def test_retryable_is_an_advisory_hint_true_only_where_repeating_the_same_call_is_safe(self) -> None:
        order = CreateOrderInput(symbol="AAPL", side="buy", order_type="market", quantity="1")
        read = lambda client: client.strategies.list()  # noqa: E731
        write = lambda client: client.strategies.create(CreateStrategyInput(name="s"))  # noqa: E731
        broker = lambda client: client.orders.create(ORDER_ID, order)  # noqa: E731
        retry = {"Retry-After": "0"}
        unknown = ({"Retry-After": "0"}, {"outcome_unknown": True})
        kept = ({"Retry-After": "0", "Idempotency-Key-Kept": "true"}, {})

        # (call, status, headers, body, expected retryable)
        cases = [
            (read, 429, {}, {}, True), (read, 502, {}, {}, True), (read, 503, {}, {}, True), (read, 504, {}, {}, True), (read, 404, {}, {}, False),
            (read, 500, {}, {}, False), (read, 503, *unknown, True),
            (write, 429, {}, {}, True), (write, 502, {}, {}, False), (write, 503, {}, {}, False), (write, 504, {}, {}, False),
            (write, 503, retry, {}, True), (write, 503, *unknown, False), (write, 503, *kept, False), (write, 404, {}, {}, False), (write, 422, {}, {}, False),
            (broker, 429, {}, {}, True), (broker, 502, {}, {}, False), (broker, 503, retry, {}, False), (broker, 504, {}, {}, False), (broker, 404, {}, {}, False),
        ]

        for call, status, headers, body, expected in cases:
            server = self.serve(lambda path, attempt, status=status, headers=headers, body=body: (status, headers, {"code": "x", **body}))
            client = self.client(server)

            with self.assertRaises(TradersPostError) as raised:
                call(client)

            self.assertEqual(expected, raised.exception.retryable, (status, headers, body))
            self.assertEqual(1, len(server.seen), (status, headers, body))

    def test_retryable_after_no_answer_a_timeout_and_a_connection_that_never_opened(self) -> None:
        order = CreateOrderInput(symbol="AAPL", side="buy", order_type="market", quantity="1")
        client = Client("t", base_url=closed_port())

        for call, expected in ((lambda: client.account.get(), True), (lambda: client.orders.create(ORDER_ID, order), True)):
            with self.assertRaises(APIConnectionError) as raised:
                call()
            self.assertEqual(expected, raised.exception.retryable)

        holder: List[Server] = []

        def slow(path: str, attempt: int) -> Tuple[int, Dict[str, str], Any]:
            holder[0].gate.wait(2)
            return 200, {}, {}

        server = self.serve(slow)
        holder.append(server)
        client = self.client(server, timeout=0.1)
        creates = lambda: client.strategies.create(CreateStrategyInput(name="s"))  # noqa: E731

        for call, expected in ((lambda: client.strategies.list(), True), (creates, False), (lambda: client.orders.create(ORDER_ID, order), False)):
            with self.assertRaises(APITimeoutError) as raised:
                call()
            self.assertEqual(expected, raised.exception.retryable)

    def test_the_base_url_is_never_read_from_the_environment(self) -> None:
        with mock.patch.dict(os.environ, {"TRADERSPOST_BASE_URL": "http://127.0.0.1:9"}):
            sync, asynchronous = Client("t"), AsyncClient("t")

        self.assertEqual("Client(base_url='https://api.traderspost.io')", repr(sync))
        self.assertEqual("AsyncClient(base_url='https://api.traderspost.io')", repr(asynchronous))
        self.assertEqual("Client(base_url='https://other.test')", repr(Client("t", base_url="https://other.test/")))

    def test_the_token_is_required_and_never_in_the_repr(self) -> None:
        with self.assertRaises(ConfigurationError):
            Client("")

        client = Client("secret-token")
        self.assertNotIn("secret-token", repr(client))
        self.assertIsInstance(ConfigurationError("x"), TradersPostError)

    def test_a_model_built_with_a_bad_value_raises_a_traderspost_error_with_the_fields(self) -> None:
        for build in (
            lambda: CreateOrderInput(symbol="AAPL", side="buy", order_type="market", quantity=10.5),
            lambda: CreateOrderInput(symbol="AAPL", side="buy", order_type="market", quantity="abc"),
            lambda: CreateOrderInput(side="buy", order_type="market"),
        ):
            with self.assertRaises(TradersPostError) as caught:
                build()

            error = caught.exception
            self.assertIsInstance(error, InvalidArgumentError)
            self.assertIsInstance(error, ValueError)
            self.assertTrue(error.errors and all(issue.field and issue.message for issue in error.errors))
            self.assertIn("CreateOrderInput", str(error))

        with self.assertRaises(InvalidArgumentError) as caught:
            CreateOrderInput(symbol="AAPL", side="buy", order_type="market", quantity=10.5)
        self.assertEqual(["quantity"], [issue.field for issue in caught.exception.errors])
        self.assertEqual("buy", CreateOrderInput(symbol="AAPL", side="buy", order_type="market", quantity="1").side.value)

        # reading an answer is not touched: a body that is not valid is still a TradersPostError from the call
        self.assertIsNone(CreateOrderInput.from_dict(None))

    def test_a_call_with_a_bad_argument_lists_the_field(self) -> None:
        client = Client("t")

        with self.assertRaises(InvalidArgumentError) as caught:
            client.strategies.get("not-a-uuid")  # type: ignore[arg-type]

        self.assertEqual(["strategy_id"], [issue.field for issue in caught.exception.errors])

    def slow_server(self, seconds: float) -> Server:
        holder: List[Server] = []

        def answer(path: str, attempt: int) -> Tuple[int, Dict[str, str], Any]:
            holder[0].gate.wait(seconds)
            return 200, {}, {**STRATEGY, "id": ORDER_ID}

        server = self.serve(answer)
        holder.append(server)

        return server

    def test_a_per_call_timeout_overrides_the_client_default_for_that_call_only(self) -> None:
        server = self.slow_server(0.6)
        client = self.client(server)  # the client's own timeout is 30 s

        with self.assertRaises(APITimeoutError):
            client.strategies.get(ORDER_ID, timeout=0.2)

        with self.assertRaises(APITimeoutError):
            client.strategies.get(ORDER_ID, timeout=(0.1, 0.2))

        self.assertEqual(ORDER_ID, client.strategies.get(ORDER_ID).id)  # the default is back
        self.assertEqual(ORDER_ID, client.strategies.get(ORDER_ID, timeout=5).id)

    def test_a_bad_per_call_option_is_refused_before_anything_is_sent(self) -> None:
        server = self.serve(lambda path, attempt: (200, {}, {**STRATEGY, "id": ORDER_ID}))
        client = self.client(server)
        bad: List[Dict[str, Any]] = [
            {"timeout": 0}, {"timeout": -1}, {"timeout": "5"}, {"timeout": True}, {"timeout": (1.0,)},
            {"headers": "x"}, {"headers": {"X-A": 1}},
            {"headers": {"Authorization": "Bearer other"}}, {"headers": {"content-type": "text/plain"}}, {"headers": {"ACCEPT": "*/*"}},
            {"headers": {"user-agent": "mine/1"}}, {"headers": {"Idempotency-Key": "k"}},
            {"on_response": "not callable"},
        ]

        for options in bad:
            with self.subTest(options=options), self.assertRaises(InvalidArgumentError) as caught:
                client.strategies.get(ORDER_ID, **options)

            self.assertEqual(next(iter(options)), caught.exception.errors[0].field)

        self.assertEqual([], server.seen)

    def test_per_call_headers_are_sent_and_never_replace_what_the_sdk_owns(self) -> None:
        strategy = {**STRATEGY, "id": ORDER_ID}
        server = self.serve(lambda path, attempt: (200, {}, {"dry_run": False, "result": {"id": ORDER_ID, "enabled": True, "changed": True}, "preview": None} if attempt == 2 else strategy))
        client = self.client(server)

        client.strategies.get(ORDER_ID, headers={"X-Trace-Id": "t-1"})
        client.strategies.enable(ORDER_ID, headers={"X-Trace-Id": "t-2"}, idempotency_key="k-9")
        client.strategies.get(ORDER_ID)

        first, second, third = server.seen
        self.assertEqual("t-1", first["headers"]["x-trace-id"])
        self.assertTrue(first["headers"]["user-agent"].startswith("traderspost-python/"))
        self.assertEqual("Bearer t0ken", first["auth"])
        self.assertEqual(("t-2", "k-9", "Bearer t0ken"), (second["headers"]["x-trace-id"], second["key"], second["auth"]))
        self.assertNotIn("x-trace-id", third["headers"])  # this call only
        self.assertTrue(third["headers"]["user-agent"].startswith("traderspost-python/"))

    def test_a_preview_takes_no_idempotency_key_and_sends_none(self) -> None:
        import inspect

        from traderspost import _operations

        previews = [
            (cls.__name__, name)
            for cls in vars(_operations).values()
            if inspect.isclass(cls) and cls.__module__ == _operations.__name__
            for name in vars(cls)
            if name.startswith("preview_")
        ]
        self.assertGreater(len(previews), 20)

        for owner, name in previews:
            self.assertNotIn("idempotency_key", inspect.signature(getattr(getattr(_operations, owner), name)).parameters, f"{owner}.{name}")

        server = self.serve(lambda path, attempt: (500, {}, {"code": "x"}))
        client = self.client(server)

        with self.assertRaises(TypeError):
            client.strategies.preview_enable(ORDER_ID, idempotency_key="k")  # type: ignore[call-arg]

        with self.assertRaises(InvalidArgumentError):
            client.strategies.preview_enable(ORDER_ID, headers={"Idempotency-Key": "k"})

        self.assertEqual([], server.seen)

        with self.assertRaises(ServerError):  # the answer does not matter here: only what was sent
            client.strategies.preview_enable(ORDER_ID)

        self.assertEqual(1, len(server.seen))
        self.assertIsNone(server.seen[0]["key"])

    def test_an_idempotency_key_is_refused_on_a_read(self) -> None:
        client = self.client(self.serve(lambda path, attempt: (200, {}, {})))

        with self.assertRaises(TypeError):
            client.strategies.get(ORDER_ID, idempotency_key="k")  # type: ignore[call-arg]

    def test_on_response_receives_the_final_answer_for_a_success_and_for_an_error_status(self) -> None:
        from traderspost import ResponseInfo

        statuses = iter([(200, {"X-Request-Id": "req-7", "Idempotent-Replayed": "true"}), (503, {"Retry-After": "4"}), (200, {})])
        server = self.serve(lambda path, attempt: (*next(statuses), {**STRATEGY, "id": ORDER_ID, "code": "x"}))
        client = self.client(server)
        seen: List[ResponseInfo] = []

        client.strategies.get(ORDER_ID, on_response=seen.append)

        with self.assertRaises(ServerError):
            client.strategies.get(ORDER_ID, on_response=seen.append)

        self.assertEqual([200, 503], [info.status for info in seen])
        self.assertEqual(("req-7", True, None), (seen[0].request_id, seen[0].idempotent_replayed, seen[0].retry_after))
        self.assertEqual(4.0, seen[1].retry_after)
        self.assertEqual("4", seen[1].headers["retry-after"])

        answer = client.with_response(client.strategies.get, ORDER_ID)  # the existing form is unchanged
        self.assertEqual(200, answer.status)

    def test_the_options_follow_every_page_of_list_all(self) -> None:
        server = self.serve(lambda path, attempt: (200, {}, page(["c"], None) if "cursor=c2" in path else page(["a", "b"], "c2")))
        client = self.client(server)
        statuses: List[int] = []

        self.assertEqual(3, len(list(client.strategies.list_all(headers={"X-Trace-Id": "t"}, on_response=lambda info: statuses.append(info.status)))))

        self.assertEqual(["t", "t"], [seen["headers"]["x-trace-id"] for seen in server.seen])
        self.assertEqual([200, 200], statuses)

    def test_the_async_client_takes_the_same_options(self) -> None:
        import asyncio

        server = self.slow_server(0.6)

        async def run() -> Tuple[int, List[int], str]:
            statuses: List[int] = []

            async with AsyncClient("t0ken", base_url=server.url) as client:
                with self.assertRaises(APITimeoutError):
                    await client.strategies.get(ORDER_ID, timeout=0.2)

                await client.strategies.get(ORDER_ID, headers={"X-Trace-Id": "a-1"}, on_response=lambda info: statuses.append(info.status))
                answer = await client.with_response(client.strategies.get, ORDER_ID)

            return answer.status, statuses, server.seen[-2]["headers"]["x-trace-id"]

        self.assertEqual((200, [200], "a-1"), asyncio.run(run()))

    def test_an_enum_value_the_sdk_does_not_know_is_kept_raw_and_goes_back_unchanged(self) -> None:
        from traderspost.models import AssetClass, Strategy, StrategyStyle

        answer = page(["a", "b"], None)
        answer["data"][1].update({"style": "quantum_style", "asset_class": "teleported_asset"})
        server = self.serve(lambda path, attempt: (200, {}, answer))
        known, unknown = self.client(server).strategies.list().data

        self.assertIs(StrategyStyle.SYSTEMATIC, known.style)  # a known value is still the member
        self.assertIs(AssetClass.US_EQUITY, known.asset_class)
        self.assertIs(str, type(unknown.style))  # an unknown one is the raw string, not a made-up member
        self.assertEqual(("quantum_style", "teleported_asset"), (unknown.style, unknown.asset_class))
        self.assertNotIn("quantum_style", StrategyStyle._value2member_map_)
        self.assertEqual(["systematic"], [member.value for member in StrategyStyle if member.value == "systematic"])

        self.assertEqual("quantum_style", unknown.to_dict()["style"])  # and it is written back unchanged
        self.assertEqual("quantum_style", json.loads(unknown.to_json())["style"])
        self.assertEqual("quantum_style", unknown.model_dump(mode="json")["style"])
        again = Strategy.from_json(unknown.to_json())
        self.assertEqual(("quantum_style", "teleported_asset"), (again.style, again.asset_class))
        self.assertEqual("systematic", json.loads(known.to_json())["style"])

    def test_an_enum_value_in_a_nested_model_and_in_an_input_is_kept_too(self) -> None:
        from traderspost.models import CreateOrderInput

        order = CreateOrderInput(symbol="A", side="buy", order_type="brand_new_type")

        self.assertEqual("brand_new_type", order.order_type)
        self.assertEqual("brand_new_type", json.loads(order.to_json())["order_type"])

        with self.assertRaises(InvalidArgumentError):  # not a string at all
            CreateOrderInput(symbol="A", side="buy", order_type=5)  # type: ignore[arg-type]

    def test_a_decimal_field_takes_a_decimal_or_an_int_and_is_sent_as_the_exact_plain_string(self) -> None:
        from decimal import Decimal

        from traderspost._decimals import decimal_fields

        cases = [
            (Decimal("0.1") + Decimal("0.2"), "0.3"), (10, "10"), (Decimal("1.50"), "1.50"), (Decimal("1E+30"), "1" + "0" * 30), (Decimal("1E-30"), "0." + "0" * 29 + "1"),
            (Decimal("12345678901234567890.123456789"), "12345678901234567890.123456789"), (Decimal("1.5E+2"), "150"), (Decimal("-0"), "0"), (Decimal("-0.00"), "0.00"),
            (-5, "-5"), (Decimal("-2.5"), "-2.5"), ("7.25", "7.25"), (0, "0"),
        ]

        for value, wire in cases:
            with self.subTest(value=repr(value)):
                order = CreateOrderInput(symbol="AAPL", side="buy", order_type="limit", quantity=value, limit_price=value)
                self.assertEqual((wire, wire), (order.quantity, order.limit_price))  # a str: the model stores what is sent
                self.assertEqual(wire, json.loads(order.to_json())["quantity"])

        for value in (float("0.1"), Decimal("NaN"), Decimal("Infinity"), Decimal("-Infinity")):
            with self.subTest(refused=repr(value)), self.assertRaises(InvalidArgumentError) as caught:
                CreateOrderInput(symbol="AAPL", side="buy", order_type="market", quantity=value)  # type: ignore[arg-type]
            self.assertEqual(["quantity"], [issue.field for issue in caught.exception.errors])

        with self.assertRaises(InvalidArgumentError):
            CreateOrderInput(symbol="AAPL", side="buy", order_type="market", quantity=True)  # type: ignore[arg-type]

        self.assertTrue({"quantity", "notional", "limit_price", "stop_price", "trail_amount", "trail_percent"} <= set(decimal_fields(CreateOrderInput)))
        self.assertNotIn("symbol", decimal_fields(CreateOrderInput))

        server = self.serve(lambda path, attempt: (500, {}, {"code": "x"}))

        with self.assertRaises(ServerError):
            self.client(server).orders.preview_create(ORDER_ID, CreateOrderInput(symbol="AAPL", side="buy", order_type="limit", quantity=Decimal("0.1") + Decimal("0.2"), limit_price=2))

        sent = json.loads(server.seen[0]["body"])
        self.assertEqual(("0.3", "2"), (sent["quantity"], sent["limit_price"]))

    def test_a_record_id_is_a_string_or_a_uuid_and_goes_out_lowercase_and_hyphenated(self) -> None:
        from uuid import UUID

        wire = "5b1f0a3e-6c2d-4e8a-9b7f-1d2c3e4f5a6b"
        server = self.serve(lambda path, attempt: (200, {}, {**STRATEGY, "id": wire}))
        client = self.client(server)

        strategy = client.strategies.get(UUID(wire.upper()))
        client.strategies.get(strategy.id)  # a model's id goes straight back
        client.strategies.get(wire.upper())
        client.strategies.get(UUID(wire))

        self.assertEqual(["/v1/strategies/" + wire] * 4, [seen["path"] for seen in server.seen])

        with self.assertRaises(InvalidArgumentError) as caught:
            client.strategies.get("12")
        self.assertEqual(["strategy_id"], [issue.field for issue in caught.exception.errors])
        self.assertEqual(4, len(server.seen))

    def test_an_optional_record_id_takes_a_string_or_a_uuid_too(self) -> None:
        from uuid import UUID

        wire = "5b1f0a3e-6c2d-4e8a-9b7f-1d2c3e4f5a6b"
        server = self.serve(lambda path, attempt: (200, {}, page([], None)))
        client = self.client(server)

        client.subscriptions.list(strategy_id=wire)
        client.subscriptions.list(strategy_id=UUID(wire))
        client.subscriptions.list()

        self.assertEqual(2, sum("strategy_id=" + wire in seen["path"] for seen in server.seen))
        self.assertNotIn("strategy_id", server.seen[2]["path"])

    def test_an_error_says_whether_the_idempotency_key_was_kept(self) -> None:
        self.assertTrue(ApiError("x", status=503, headers={"idempotency-key-kept": "true"}).idempotency_key_kept)
        self.assertFalse(ApiError("x", status=503, headers={}).idempotency_key_kept)

    def test_the_client_logs_requests_at_debug_without_the_token(self) -> None:
        server = self.serve(lambda path, attempt: (200, {}, page(["a"], None)))
        client = self.client(server, token="very-secret")

        with self.assertLogs("traderspost", level="DEBUG") as logs:
            client.strategies.list()

        text = "\n".join(logs.output)
        self.assertIn("-> 200", text)
        self.assertNotIn("very-secret", text)

    def test_a_replayed_answer_is_visible_with_response(self) -> None:
        server = self.serve(lambda path, attempt: (200, {"Idempotent-Replayed": "true", "X-Request-Id": "req-1"}, page(["a"], None)))
        client = self.client(server)

        answer = client.with_response(client.strategies.list)

        self.assertTrue(answer.idempotent_replayed)
        self.assertEqual("req-1", answer.request_id)
        self.assertEqual(1, len(answer.data.data))

    def test_a_call_that_acts_at_a_broker_is_retryable_only_after_a_429_and_a_position_close_never_after_a_503(self) -> None:
        order = CreateOrderInput(symbol="AAPL", side="buy", order_type="market", quantity="1")

        for status, headers, retryable in ((503, {"Retry-After": "0"}, False), (502, {}, False), (504, {}, False), (429, {"Retry-After": "0"}, True)):
            server = self.serve(lambda path, attempt, status=status, headers=headers: (status, headers, {"code": "x"}))
            client = self.client(server)

            with self.assertRaises(TradersPostError) as raised:
                client.orders.create(ORDER_ID, order)

            self.assertEqual(retryable, raised.exception.retryable, status)
            self.assertEqual(1, len(server.seen))

        server = self.serve(lambda path, attempt: (503, {"Retry-After": "0"}, {"code": "x"}))
        client = self.client(server)
        with self.assertRaises(TradersPostError) as raised:
            client.positions.close_all(ORDER_ID)
        self.assertFalse(raised.exception.retryable)
        self.assertEqual(1, len(server.seen), repr(raised.exception))

    def test_a_call_that_acts_at_a_broker_is_not_retried_after_a_timeout(self) -> None:
        holder: List[Server] = []

        def slow(path: str, attempt: int) -> Tuple[int, Dict[str, str], Any]:
            holder[0].gate.wait(2)
            return 200, {}, {}

        server = self.serve(slow)
        holder.append(server)
        client = self.client(server, timeout=0.2)

        with self.assertRaises(APITimeoutError):
            client.orders.create(ORDER_ID, CreateOrderInput(symbol="AAPL", side="buy", order_type="market", quantity="1"))

        self.assertEqual(1, len(server.seen))

    def test_streaming_open_with_no_body_sends_an_empty_object_and_decodes_the_session(self) -> None:
        session = {
            "subprotocol": "traderspost.v1",
            "endpoints": {"market": None, "trading": None},
            "accounts": [],
            "limits": {"max_connections": 1, "max_subscriptions": 2, "max_symbols": 3, "max_message_bytes": 4},
        }
        server = self.serve(lambda path, attempt: (201, {}, session))
        client = self.client(server)

        opened = client.streaming.open()

        self.assertEqual(b"{}", server.seen[0]["body"])
        self.assertEqual("traderspost.v1", opened.subprotocol)
        self.assertEqual(3, opened.limits.max_symbols)

    def test_symbols_take_a_list_and_are_sent_comma_separated(self) -> None:
        server = self.serve(lambda path, attempt: (404, {}, {"code": "not_found"}))
        client = self.client(server)

        for symbols in (["AAPL", "MSFT"], "AAPL,MSFT"):
            with self.assertRaises(NotFoundError):
                client.orders.list(ORDER_ID, symbols=symbols)

        self.assertEqual(2, len(server.seen))
        for request in server.seen:
            self.assertIn("symbols=AAPL%2CMSFT", request["path"])

    def test_list_all_follows_next_cursor_until_has_more_is_false(self) -> None:
        server = self.serve(lambda path, attempt: (200, {}, page(["c"], None) if "cursor=c2" in path else page(["a", "b"], "c2")))
        client = self.client(server)

        ids = [str(strategy.id) for strategy in client.strategies.list_all()]

        self.assertEqual(["a", "b", "c"], ids)
        self.assertEqual(2, len(server.seen))
        self.assertEqual(ids, [str(s.id) for s in Client.paginate(client.strategies.list)])

    def test_paginate_stops_when_the_server_repeats_the_cursor_it_was_sent(self) -> None:
        calls: List[Any] = []

        def list_call(cursor: Any = None) -> Any:
            calls.append(cursor)
            pagination = SimpleNamespace(has_more=True, next_cursor="same")

            return SimpleNamespace(data=[len(calls)], pagination=pagination)

        self.assertEqual([1, 2], list(Client.paginate(list_call)))
        self.assertEqual([None, "same"], calls)

    def test_async_client_runs_the_same_calls(self) -> None:
        import asyncio

        from traderspost import AsyncClient

        server = self.serve(lambda path, attempt: (200, {}, page(["c"], None) if "cursor=c2" in path else page(["a", "b"], "c2")))

        async def run() -> List[str]:
            async with AsyncClient("t", base_url=server.url) as client:
                first = await client.strategies.list()
                return [str(first.data[0].id)] + [str(s.id) async for s in client.strategies.list_all()]

        self.assertEqual(["a", "a", "b", "c"], asyncio.run(run()))



class ServerSaysUnknownAndTokenProviderTest(unittest.TestCase):
    def serve(self, answer: Answer) -> Server:
        server = Server(answer)
        self.addCleanup(server.close)

        return server

    def test_a_preview_is_never_outcome_unknown_whatever_the_status_or_body(self) -> None:
        order = CreateOrderInput(symbol="AAPL", side="buy", order_type="market", quantity="1")

        for status in (422, 500, 503):
            server = self.serve(lambda path, attempt, status=status: (status, {}, {"code": "x", "outcome_unknown": True}))

            with self.subTest(status=status), self.assertRaises(ApiError) as raised:
                Client("t", base_url=server.url).orders.preview_create(ORDER_ID, order)

            self.assertFalse(raised.exception.outcome_unknown)

    def test_a_token_provider_is_called_before_every_request(self) -> None:
        server = self.serve(lambda path, attempt: (200, {}, page([], None)))
        tokens = iter(["token-1", "token-2"])
        client = Client(token_provider=lambda: next(tokens), base_url=server.url)

        client.strategies.list()
        client.strategies.list()

        self.assertEqual(["Bearer token-1", "Bearer token-2"], [request["auth"] for request in server.seen])

    def test_a_token_and_a_token_provider_or_neither_is_a_configuration_error(self) -> None:
        with self.assertRaises(ConfigurationError):
            Client("t", token_provider=lambda: "t")

        with self.assertRaises(ConfigurationError):
            Client(token_provider="t")  # type: ignore[arg-type]

        with mock.patch.dict(os.environ, {"TRADERSPOST_TOKEN": "from-env"}):
            # The variable is only the default of ``token``: it does not collide with a provider.
            Client(token_provider=lambda: "t")
            Client.from_env(token_provider=lambda: "t")
            AsyncClient.from_env(token_provider=lambda: "t")

    def test_a_failing_provider_fails_the_call_before_it_is_sent_and_nothing_is_unknown(self) -> None:
        server = self.serve(lambda path, attempt: (200, {}, {}))
        boom = RuntimeError("refresh refused")

        def fails() -> str:
            raise boom

        for provider, cause in ((fails, boom), (lambda: "", None), (lambda: "secret-token\nbroken", None), (lambda: None, None)):
            client = Client(token_provider=provider, base_url=server.url)  # type: ignore[arg-type]

            with self.assertRaises(ConfigurationError) as raised:
                client.strategies.enable(ORDER_ID)

            self.assertIs(cause, raised.exception.__cause__)
            self.assertFalse(raised.exception.outcome_unknown)
            self.assertNotIn("secret-token", str(raised.exception))

        self.assertEqual([], server.seen)

    def test_a_provider_token_with_a_control_character_is_refused_with_nothing_sent(self) -> None:
        server = self.serve(lambda path, attempt: (200, {}, {}))

        for bad in ("secret\ttoken", "secret\x01token", "secret\x7ftoken"):
            with self.subTest(bad=repr(bad)), self.assertRaises(ConfigurationError):
                Client(token_provider=lambda bad=bad: bad, base_url=server.url).account.get()

        self.assertEqual([], server.seen)

    def test_an_async_provider_is_refused_by_the_synchronous_client(self) -> None:
        async def provider() -> str:
            return "t"

        server = self.serve(lambda path, attempt: (200, {}, {}))

        with self.assertRaises(ConfigurationError):
            Client(token_provider=provider, base_url=server.url).account.get()  # type: ignore[arg-type]

        self.assertEqual([], server.seen)

    def test_a_token_with_a_line_break_is_refused_without_repeating_it(self) -> None:
        with self.assertRaises(ConfigurationError) as raised:
            Client("secret\ntoken")

        self.assertNotIn("secret", str(raised.exception))

    def test_an_order_member_set_to_none_is_sent_like_one_left_out(self) -> None:
        server = self.serve(lambda path, attempt: (500, {}, {}))
        client = Client("t", base_url=server.url)
        fields: Dict[str, Any] = {"symbol": "BTC/USD", "side": "buy", "order_type": "limit", "quantity": "1", "limit_price": "2"}

        for order in (CreateOrderInput(**fields), CreateOrderInput(**fields, stop_price=None)):
            with self.assertRaises(ApiError):
                client.orders.create(ORDER_ID, order, idempotency_key="k")

        self.assertEqual(server.seen[0]["body"], server.seen[1]["body"])
        self.assertNotIn(b"null", server.seen[1]["body"])

    def test_a_client_timeout_that_would_fail_every_call_is_refused(self) -> None:
        for timeout in (0, -1, float("nan"), float("inf"), (1, 0)):
            with self.subTest(timeout=timeout), self.assertRaises(ConfigurationError):
                Client("t", timeout=timeout)

        Client("t", timeout=None)

class SentOnceTest(unittest.TestCase):
    def drop(self) -> Tuple[str, List[bytes]]:
        """A server that reads a request and closes without an answer."""
        listener = socket.socket()
        listener.bind(("127.0.0.1", 0))
        listener.listen(8)
        self.addCleanup(listener.close)
        seen: List[bytes] = []

        def serve() -> None:
            while True:
                try:
                    connection, _ = listener.accept()
                except OSError:
                    return

                with connection:
                    seen.append(connection.recv(65536).split(b"\r\n")[0])

        threading.Thread(target=serve, daemon=True).start()

        return f"http://127.0.0.1:{listener.getsockname()[1]}", seen

    def test_a_pool_of_yours_that_retries_never_sends_a_write_twice(self) -> None:
        url, seen = self.drop()
        pool = urllib3.PoolManager()
        self.addCleanup(pool.clear)

        with self.assertRaises(APIConnectionError) as caught:
            Client("t0ken", base_url=url, http_client=pool).orders.cancel_all(ORDER_ID)

        self.assertEqual(1, len(seen))
        self.assertTrue(caught.exception.outcome_unknown)

    def test_an_empty_id_is_refused_before_anything_is_sent(self) -> None:
        url, seen = self.drop()

        with self.assertRaises(InvalidArgumentError):
            Client("t0ken", base_url=url).orders.cancel(ORDER_ID, "")

        self.assertEqual([], seen)

    def test_a_2xx_to_a_write_without_its_result_has_the_key_and_an_unknown_outcome(self) -> None:
        server = Server(lambda path, attempt: (200, {}, {"dry_run": False, "result": None, "preview": None}))
        self.addCleanup(server.close)

        with self.assertRaises(ApiError) as caught:
            Client("t0ken", base_url=server.url).orders.cancel_all(ORDER_ID, idempotency_key="k")

        self.assertTrue(caught.exception.outcome_unknown)
        self.assertEqual("k", caught.exception.idempotency_key)


class SpawnedFromOnResponseTest(unittest.IsolatedAsyncioTestCase):
    async def test_a_call_started_by_on_response_is_sent_and_not_answered_with_this_calls_answer(self) -> None:
        server = Server(lambda path, attempt: (200, {}, page([], None)))
        self.addCleanup(server.close)
        started: List["asyncio.Task[Any]"] = []

        async with AsyncClient("t0ken", base_url=server.url) as client:
            def follow_up(_: Any) -> None:
                started.append(asyncio.get_running_loop().create_task(client.strategies.list()))

            await client.strategies.list(on_response=follow_up)
            await started[0]

        self.assertEqual(2, len(server.seen))


if __name__ == "__main__":
    unittest.main()
