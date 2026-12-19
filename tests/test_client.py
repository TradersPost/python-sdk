import json
import threading
import unittest
from http.server import BaseHTTPRequestHandler, HTTPServer

from traderspost import Client, ProblemError
from traderspost.client import _retry_delay
from traderspost._generated.models.create_order_input import CreateOrderInput

STRATEGY = {
    "owned": True, "name": "s", "style": "systematic", "asset_class": "us_equity", "enabled": True,
    "allow_auto_submit": False, "allow_live_trading": False, "allow_any_ticker": True, "tickers": [],
    "created_at": "2026-12-19T00:00:00Z", "updated_at": "2026-12-19T00:00:00Z", "app_url": "https://app.traderspost.io/s",
}


def page(ids, next_cursor):
    return {
        "data": [{**STRATEGY, "id": i} for i in ids],
        "pagination": {"limit": 2, "has_more": next_cursor is not None, "next_cursor": next_cursor},
    }


class Server:
    """Answers from `answer(path, attempt)` -> (status, headers, body) and records every request."""

    def __init__(self, answer):
        seen = self.seen = []

        class Handler(BaseHTTPRequestHandler):
            def _serve(self):
                length = int(self.headers.get("Content-Length") or 0)
                self.rfile.read(length)
                seen.append({"method": self.command, "path": self.path, "key": self.headers.get("Idempotency-Key"), "auth": self.headers.get("Authorization")})
                status, headers, body = answer(self.path, len(seen))
                payload = json.dumps(body).encode()
                self.send_response(status)
                self.send_header("Content-Type", "application/json")
                for name, value in headers.items():
                    self.send_header(name, value)
                self.send_header("Content-Length", str(len(payload)))
                self.end_headers()
                self.wfile.write(payload)

            do_GET = do_POST = _serve

            def log_message(self, *args):
                pass

        self.httpd = HTTPServer(("127.0.0.1", 0), Handler)
        self.url = f"http://127.0.0.1:{self.httpd.server_port}"
        threading.Thread(target=self.httpd.serve_forever, daemon=True).start()

    def close(self):
        self.httpd.shutdown()
        self.httpd.server_close()


class ClientTest(unittest.TestCase):
    def serve(self, answer):
        server = Server(answer)
        self.addCleanup(server.close)
        return server

    def test_a_429_is_retried_after_retry_after_and_a_read_has_no_idempotency_key(self):
        server = self.serve(lambda path, attempt: (429, {"Retry-After": "1"}, {"code": "rate_limited"}) if attempt == 1 else (200, {}, page(["a"], None)))
        slept = []
        client = Client(token="t0ken", base_url=server.url, sleep=slept.append)

        result = client.strategies.list()

        self.assertEqual(["a"], [s.id for s in result.data])
        self.assertEqual([1.0], slept)
        self.assertEqual(2, len(server.seen))
        self.assertEqual("Bearer t0ken", server.seen[0]["auth"])
        self.assertIsNone(server.seen[0]["key"])

    def test_a_write_keeps_one_idempotency_key_across_retries_and_a_problem_raises_with_its_code(self):
        server = self.serve(lambda path, attempt: (503, {"Retry-After": "0"}, {"code": "unavailable"}) if attempt == 1 else (422, {}, {"code": "validation_failed", "detail": "quantity is required"}))
        client = Client(token="t", base_url=server.url, sleep=lambda seconds: None)
        order = CreateOrderInput(symbol="AAPL", side="buy", order_type="market")

        with self.assertRaises(ProblemError) as raised:
            client.orders.create("00000000-0000-4000-8000-000000000000", order, dry_run=True)

        self.assertEqual("validation_failed", raised.exception.code)
        self.assertEqual(422, raised.exception.status)
        self.assertEqual("quantity is required", raised.exception.message)
        self.assertEqual(2, len(server.seen))
        self.assertRegex(server.seen[0]["key"], r"^[0-9a-f-]{36}$")
        self.assertEqual(server.seen[0]["key"], server.seen[1]["key"])
        self.assertIn("dry_run=true", server.seen[0]["path"])

    def test_a_caller_key_is_kept_and_retries_stop_at_max_retries(self):
        server = self.serve(lambda path, attempt: (503, {"Retry-After": "0"}, {"code": "unavailable"}))
        client = Client(token="t", base_url=server.url, max_retries=2, sleep=lambda seconds: None)
        order = CreateOrderInput(symbol="AAPL", side="buy", order_type="market")

        with self.assertRaises(ProblemError):
            client.orders.create("00000000-0000-4000-8000-000000000000", order, idempotency_key="mine")

        self.assertEqual(3, len(server.seen))
        self.assertEqual({"mine"}, {request["key"] for request in server.seen})

    def test_a_503_without_retry_after_or_with_outcome_unknown_is_not_retried(self):
        for reply in (
            (503, {}, {"code": "unavailable"}),
            (503, {"Retry-After": "1"}, {"code": "order_outcome_unknown", "outcome_unknown": True}),
        ):
            server = self.serve(lambda path, attempt, reply=reply: reply)
            client = Client(token="t", base_url=server.url, sleep=lambda seconds: None)
            order = CreateOrderInput(symbol="AAPL", side="buy", order_type="market")

            with self.assertRaises(ProblemError):
                client.orders.create("00000000-0000-4000-8000-000000000000", order)

            self.assertEqual(1, len(server.seen))

    def test_an_unreadable_retry_after_falls_back_to_the_backoff(self):
        for value in ("soon", "-5", "nan", "inf", "Not, a date"):
            self.assertEqual(0.5, _retry_delay(value, 0), value)
        self.assertEqual(30.0, _retry_delay("90", 0))
        self.assertEqual(2.0, _retry_delay("2", 3))
        self.assertEqual(1.0, _retry_delay(None, 1))

    def test_paginate_follows_next_cursor_until_has_more_is_false(self):
        server = self.serve(lambda path, attempt: (200, {}, page(["c"], None) if "cursor=c2" in path else page(["a", "b"], "c2")))
        client = Client(token="t", base_url=server.url)

        ids = [strategy.id for strategy in Client.paginate(client.strategies.list)]

        self.assertEqual(["a", "b", "c"], ids)
        self.assertEqual(2, len(server.seen))


if __name__ == "__main__":
    unittest.main()
