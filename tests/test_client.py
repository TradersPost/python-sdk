import json
import socket
import threading
import unittest
from http.server import BaseHTTPRequestHandler, HTTPServer
from typing import Any, Callable, Dict, List, Tuple

from traderspost import InvalidArgumentError, NotFoundError, APIConnectionError, APITimeoutError, Client, ConfigurationError, RateLimitError, ServerError, ValidationFailedError
from traderspost.client import _retry_delay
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


class Server:
    """Answers from `answer(path, attempt)` -> (status, headers, body) and records every request."""

    def __init__(self, answer: Answer) -> None:
        seen: List[Dict[str, Any]] = []
        self.seen = seen

        class Handler(BaseHTTPRequestHandler):
            def _serve(self) -> None:
                length = int(self.headers.get("Content-Length") or 0)
                raw = self.rfile.read(length)
                seen.append({"method": self.command, "path": self.path, "body": raw, "key": self.headers.get("Idempotency-Key"), "auth": self.headers.get("Authorization")})
                status, headers, body = answer(self.path, len(seen))
                payload = json.dumps(body).encode()
                try:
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

        self.httpd = HTTPServer(("127.0.0.1", 0), Handler)
        self.url = f"http://127.0.0.1:{self.httpd.server_port}"
        threading.Thread(target=self.httpd.serve_forever, daemon=True).start()

    def close(self) -> None:
        self.httpd.shutdown()
        self.httpd.server_close()


class ClientTest(unittest.TestCase):
    def serve(self, answer: Answer) -> Server:
        server = Server(answer)
        self.addCleanup(server.close)
        return server

    def client(self, server: Server, slept: "List[float] | None" = None, **options: Any) -> Client:
        client = Client(token=options.pop("token", "t0ken"), base_url=server.url, **options)
        client._api_client._sleep = (slept if slept is not None else []).append
        self.addCleanup(client.close)
        return client

    def test_a_429_is_retried_after_retry_after_and_a_read_has_no_idempotency_key(self) -> None:
        server = self.serve(lambda path, attempt: (429, {"Retry-After": "1"}, {"code": "rate_limited"}) if attempt == 1 else (200, {}, page(["a"], None)))
        slept: List[float] = []
        client = self.client(server, slept)

        result = client.strategies.list()

        self.assertEqual(["a"], [str(s.id) for s in result.data])
        self.assertEqual([1.0], slept)
        self.assertEqual(2, len(server.seen))
        self.assertEqual("Bearer t0ken", server.seen[0]["auth"])
        self.assertIsNone(server.seen[0]["key"])

    def test_a_read_is_retried_after_a_502_a_503_and_a_504(self) -> None:
        for status in (502, 503, 504):
            server = self.serve(lambda path, attempt, status=status: (status, {}, {"code": "x"}) if attempt < 3 else (200, {}, page(["a"], None)))
            client = self.client(server)

            self.assertEqual(1, len(client.strategies.list().data), status)
            self.assertEqual(3, len(server.seen))

    def test_a_write_keeps_one_idempotency_key_across_retries_and_a_problem_raises_its_class(self) -> None:
        problem = {
            "type": "about:blank", "title": "x", "status": 422, "code": "validation_failed", "detail": "quantity is required",
            "errors": [{"field": "quantity", "message": "is required"}],
        }
        server = self.serve(lambda path, attempt: (503, {"Retry-After": "0"}, {"code": "unavailable"}) if attempt == 1 else (422, {}, problem))
        client = self.client(server)

        with self.assertRaises(ValidationFailedError) as raised:
            client.strategies.create(CreateStrategyInput(name="s"))

        error = raised.exception
        self.assertEqual("validation_failed", error.code)
        self.assertEqual(422, error.status)
        self.assertEqual("quantity is required", error.message)
        self.assertEqual("quantity", error.errors[0].field)
        self.assertFalse(error.retryable)
        self.assertEqual(2, len(server.seen))
        self.assertRegex(server.seen[0]["key"], r"^[0-9a-f-]{36}$")
        self.assertEqual(server.seen[0]["key"], server.seen[1]["key"])

    def test_a_caller_key_is_kept_and_retries_stop_at_max_retries(self) -> None:
        server = self.serve(lambda path, attempt: (503, {"Retry-After": "0"}, {"code": "unavailable"}))
        client = self.client(server, max_retries=2)

        with self.assertRaises(ServerError) as raised:
            client.strategies.create(CreateStrategyInput(name="s"), idempotency_key="mine")

        self.assertTrue(raised.exception.retryable)
        self.assertEqual(3, len(server.seen))
        self.assertEqual({"mine"}, {request["key"] for request in server.seen})

    def test_max_retries_zero_sends_once(self) -> None:
        server = self.serve(lambda path, attempt: (429, {"Retry-After": "0"}, {"code": "rate_limited"}))
        client = self.client(server, max_retries=0)

        with self.assertRaises(RateLimitError) as raised:
            client.strategies.list()

        self.assertEqual(0.0, raised.exception.retry_after)
        self.assertEqual(1, len(server.seen))

    def test_a_write_is_not_retried_after_a_502_a_504_a_bare_503_or_outcome_unknown(self) -> None:
        for reply in (
            (502, {}, {"code": "broker_request_failed"}),
            (504, {}, {"code": "broker_request_failed"}),
            (503, {}, {"code": "unavailable"}),
            (503, {"Retry-After": "1"}, {"code": "order_outcome_unknown", "outcome_unknown": True}),
        ):
            server = self.serve(lambda path, attempt, reply=reply: reply)
            client = self.client(server)
            order = CreateOrderInput(symbol="AAPL", side="buy", order_type="market", quantity="1")

            with self.assertRaises(ServerError):
                client.orders.create(ORDER_ID, order)

            self.assertEqual(1, len(server.seen), reply)

    def test_a_connection_that_never_opens_is_retried_even_for_a_write_then_raised(self) -> None:
        client = Client("t", base_url=closed_port(), max_retries=2)
        slept: List[float] = []
        client._api_client._sleep = slept.append
        order = CreateOrderInput(symbol="AAPL", side="buy", order_type="market", quantity="1")

        with self.assertRaises(APIConnectionError) as raised:
            client.orders.create(ORDER_ID, order)

        self.assertNotIsInstance(raised.exception, APITimeoutError)
        self.assertEqual(2, len(slept))

    def test_a_read_that_times_out_raises_api_timeout_error(self) -> None:
        gate = threading.Event()
        self.addCleanup(gate.set)

        def slow(path: str, attempt: int) -> Tuple[int, Dict[str, str], Any]:
            gate.wait(2)
            return 200, {}, page([], None)

        server = self.serve(slow)
        client = self.client(server, timeout=0.2, max_retries=0)

        with self.assertRaises(APITimeoutError):
            client.strategies.list()

    def test_an_unreadable_retry_after_falls_back_to_the_jittered_backoff(self) -> None:
        for value in ("soon", "-5", "nan", "inf", "Not, a date", None):
            self.assertTrue(0.25 <= _retry_delay(value, 0) <= 0.5, value)
        self.assertEqual(30.0, _retry_delay("90", 0))
        self.assertEqual(2.0, _retry_delay("2", 3))
        self.assertTrue(4.0 <= _retry_delay(None, 4) <= 8.0)

    def test_the_token_is_required_and_never_in_the_repr(self) -> None:
        with self.assertRaises(ConfigurationError):
            Client("")

        client = Client("secret-token")
        self.assertNotIn("secret-token", repr(client))
        self.assertIsInstance(ConfigurationError("x"), TradersPostError)

    def test_a_model_built_with_a_bad_value_raises_a_traderspost_error_with_the_fields(self) -> None:
        for build in (
            lambda: CreateOrderInput(symbol="AAPL", side="buy", order_type="market", quantity=10),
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
            CreateOrderInput(symbol="AAPL", side="buy", order_type="market", quantity=10)
        self.assertEqual(["quantity"], [issue.field for issue in caught.exception.errors])
        self.assertEqual("buy", CreateOrderInput(symbol="AAPL", side="buy", order_type="market", quantity="1").side.value)

        # reading an answer is not touched: a body that is not valid is still a TradersPostError from the call
        self.assertIsNone(CreateOrderInput.from_dict(None))

    def test_a_call_with_a_bad_argument_lists_the_field(self) -> None:
        client = Client("t")

        with self.assertRaises(InvalidArgumentError) as caught:
            client.strategies.get("not-a-uuid")  # type: ignore[arg-type]

        self.assertEqual(["strategy_id"], [issue.field for issue in caught.exception.errors])

    def test_an_error_says_whether_the_idempotency_key_was_kept(self) -> None:
        self.assertTrue(TradersPostError("x", headers={"idempotency-key-kept": "true"}).idempotency_key_kept)
        self.assertFalse(TradersPostError("x", headers={}).idempotency_key_kept)

    def test_the_client_logs_requests_at_debug_without_the_token(self) -> None:
        server = self.serve(lambda path, attempt: (429, {"Retry-After": "0"}, {"code": "rate_limited"}) if attempt == 1 else (200, {}, page(["a"], None)))
        client = self.client(server, token="very-secret")

        with self.assertLogs("traderspost", level="DEBUG") as logs:
            client.strategies.list()

        text = "\n".join(logs.output)
        self.assertIn("-> 429", text)
        self.assertIn("retrying", text)
        self.assertIn("-> 200", text)
        self.assertNotIn("very-secret", text)

    def test_a_replayed_answer_is_visible_with_response(self) -> None:
        server = self.serve(lambda path, attempt: (200, {"Idempotent-Replayed": "true", "X-Request-Id": "req-1"}, page(["a"], None)))
        client = self.client(server)

        answer = client.with_response(client.strategies.list)

        self.assertTrue(answer.idempotent_replayed)
        self.assertEqual("req-1", answer.request_id)
        self.assertEqual(1, len(answer.data.data))

    def test_a_call_that_acts_at_a_broker_is_retried_only_after_a_429_with_the_same_key(self) -> None:
        order = CreateOrderInput(symbol="AAPL", side="buy", order_type="market", quantity="1")

        for status, headers, retried in ((503, {"Retry-After": "0"}, False), (502, {}, False), (504, {}, False), (429, {"Retry-After": "0"}, True)):
            server = self.serve(lambda path, attempt, status=status, headers=headers: (status, headers, {"code": "x"}))
            client = self.client(server, max_retries=2)

            with self.assertRaises(TradersPostError):
                client.orders.create(ORDER_ID, order)

            self.assertEqual(3 if retried else 1, len(server.seen), status)
            self.assertEqual(1, len({request["key"] for request in server.seen}))

        server = self.serve(lambda path, attempt: (503, {"Retry-After": "0"}, {"code": "x"}))
        client = self.client(server)
        with self.assertRaises(TradersPostError) as raised:
            client.positions.close_all(ORDER_ID)
        self.assertEqual(1, len(server.seen), repr(raised.exception))

    def test_a_call_that_acts_at_a_broker_is_not_retried_after_a_timeout(self) -> None:
        gate = threading.Event()
        self.addCleanup(gate.set)

        def slow(path: str, attempt: int) -> Tuple[int, Dict[str, str], Any]:
            gate.wait(2)
            return 200, {}, {}

        server = self.serve(slow)
        client = self.client(server, timeout=0.2, max_retries=2)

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

    def test_async_client_runs_the_same_calls(self) -> None:
        import asyncio

        from traderspost import AsyncClient

        server = self.serve(lambda path, attempt: (200, {}, page(["c"], None) if "cursor=c2" in path else page(["a", "b"], "c2")))

        async def run() -> List[str]:
            async with AsyncClient("t", base_url=server.url) as client:
                first = await client.strategies.list()
                return [str(first.data[0].id)] + [str(s.id) async for s in client.strategies.list_all()]

        self.assertEqual(["a", "a", "b", "c"], asyncio.run(run()))


if __name__ == "__main__":
    unittest.main()
