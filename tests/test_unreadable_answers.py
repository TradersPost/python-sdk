"""Answers that cannot be unpacked keep their status, and a token answer that arrived whole is kept when the connection then breaks."""

import asyncio
import gzip
import importlib.util
import json
import socket
import struct
import threading
import unittest
from concurrent.futures import Future, ThreadPoolExecutor
from functools import partial
from typing import Any, Callable, Dict, Iterator, List, Tuple

from test_client import ORDER_ID, Raw, Server
from test_oauth import GOOD_TOKEN

from traderspost import APIConnectionError, ApiError, AsyncClient, AsyncOAuth, Client, OAuth, OAuthConfig, OAuthError, PermissionDeniedError
from traderspost.models import CreateOrderInput, CreateStrategyInput

HTTPX = importlib.util.find_spec("httpx") is not None
ORDER = CreateOrderInput(symbol="AAPL", side="buy", order_type="market", quantity="1")
PROBLEM = json.dumps({"code": "server_error", "detail": "x" * 200}).encode()
BODIES: Tuple[Tuple[str, bytes], ...] = (
    ("gzip", b""), ("gzip", b"plain text"), ("gzip", gzip.compress(PROBLEM)[:20]), ("gzip", gzip.compress(PROBLEM)[:-12]),
    ("deflate", b"plain text"), ("br", b"plain text"), ("snappy", b"plain text"),
)
# status -> (retryable, outcome_unknown) of a write whose body cannot be read; Retry-After is on every answer
WRITES = {408: (False, True), 409: (False, True), 500: (False, True), 502: (False, True), 503: (False, True), 504: (False, True), 422: (False, False), 429: (True, False)}


def check(test: unittest.TestCase, status: int, raised: ApiError, context: Any) -> None:
    test.assertEqual(status, raised.status, context)
    test.assertEqual(WRITES[status], (raised.retryable, raised.outcome_unknown), context)
    test.assertTrue(raised.idempotency_key, context)


def answering(status: int, encoding: str, body: bytes) -> Server:
    return Server(lambda path, attempt: (status, {"Content-Encoding": encoding, "Retry-After": "1"}, Raw(body)))


class UnreadableErrorAnswerTest(unittest.TestCase):
    def test_a_write_keeps_the_status_and_its_marks(self) -> None:
        for status in WRITES:
            for encoding, body in BODIES:
                server = answering(status, encoding, body)
                self.addCleanup(server.close)
                client = Client("t0ken", base_url=server.url)

                for name, call in (("broker", partial(client.orders.create, ORDER_ID, ORDER)), ("other", partial(client.strategies.create, CreateStrategyInput(name="s")))):
                    context = (status, encoding, body[:12], name)

                    with self.subTest(context=context):
                        with self.assertRaises(ApiError) as raised:
                            call()

                        check(self, status, raised.exception, context)

    @unittest.skipUnless(HTTPX, "httpx is not installed")
    def test_a_write_of_the_async_client_keeps_the_status_and_its_marks(self) -> None:
        async def run(server: Server, context: Any, status: int) -> None:
            async with AsyncClient("t0ken", base_url=server.url) as client:
                for call in (lambda: client.orders.create(ORDER_ID, ORDER), lambda: client.strategies.create(CreateStrategyInput(name="s"))):
                    with self.assertRaises(ApiError) as raised:
                        await call()

                    check(self, status, raised.exception, context)

        for status in WRITES:
            for encoding, body in BODIES:
                server = answering(status, encoding, body)
                self.addCleanup(server.close)

                with self.subTest(context=(status, encoding, body[:12])):
                    asyncio.run(run(server, (status, encoding, body[:12]), status))

    def test_an_error_of_the_token_endpoint_keeps_its_status(self) -> None:
        for encoding, body in BODIES:
            server = answering(400, encoding, body)
            self.addCleanup(server.close)
            config = OAuthConfig(base_url=server.url, client_id="c")

            with self.subTest(encoding=encoding, body=body[:12]):
                with self.assertRaises((ApiError, OAuthError)) as raised:
                    with OAuth(config) as oauth:
                        oauth.refresh("r")

                self.assertEqual(400, raised.exception.status)

                if HTTPX:
                    async def run(config: OAuthConfig = config) -> None:
                        async with AsyncOAuth(config) as oauth:
                            await oauth.refresh("r")

                    with self.assertRaises((ApiError, OAuthError)) as raised:
                        asyncio.run(run())

                    self.assertEqual(400, raised.exception.status)


class BrokenServer:
    """Answers the headers of ``status`` and ``body`` of a longer answer, then breaks the connection: ``chunked`` closes it before the last
    chunk, ``reset`` resets it before the announced length."""

    def __init__(self, status: int, body: bytes, how: str) -> None:
        self.listener = socket.socket()
        self.listener.bind(("127.0.0.1", 0))
        self.listener.listen(8)
        self.url = f"http://127.0.0.1:{self.listener.getsockname()[1]}"
        head = f"HTTP/1.1 {status} X\r\nContent-Type: application/json\r\n".encode()

        if how == "chunked":
            self.answer = head + b"Transfer-Encoding: chunked\r\n\r\n%x\r\n" % len(body) + body + b"\r\n"
        else:
            self.answer = head + b"Content-Length: %d\r\n\r\n" % (len(body) + 50) + body

        self.how = how
        threading.Thread(target=self._serve, daemon=True).start()

    def _serve(self) -> None:
        while True:
            try:
                connection, _ = self.listener.accept()
            except OSError:
                return

            with connection:
                connection.recv(65536)
                connection.sendall(self.answer)

                if self.how == "reset":
                    threading.Event().wait(0.2)  # let the client read it: a reset throws away what is not read
                    connection.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))

    def close(self) -> None:
        self.listener.close()


REGISTERED = json.dumps({"client_id": "c1", "redirect_uris": ["http://localhost/cb"], "token_endpoint_auth_method": "none"}).encode()
CALLS: List[Tuple[str, int, bytes]] = [("refresh", 200, GOOD_TOKEN.encode()), ("exchange", 200, GOOD_TOKEN.encode()), ("register", 201, REGISTERED)]


def arguments(name: str) -> Tuple[Any, ...]:
    return {"refresh": ("r",), "exchange": ("code", "http://localhost/cb", "v" * 43), "register": ("app", "http://localhost/cb")}[name]


class BrokenTokenAnswerTest(unittest.TestCase):
    def call(self, server: BrokenServer, name: str, asynchronous: bool) -> Any:
        config = OAuthConfig(base_url=server.url, client_id="c")

        if not asynchronous:
            with OAuth(config) as oauth:
                return getattr(oauth, name)(*arguments(name))

        async def run() -> Any:
            async with AsyncOAuth(config) as oauth:
                return await getattr(oauth, name)(*arguments(name))

        return asyncio.run(run())

    def cases(self) -> Any:
        for how in ("chunked", "reset"):
            for name, status, body in CALLS:
                for asynchronous in (False, True) if HTTPX else (False,):
                    yield how, name, status, body, asynchronous

    def calls(self, servers: List[Tuple[Dict[str, Any], BrokenServer]]) -> Iterator[Tuple[Dict[str, Any], "Future[Any]"]]:
        """Each case with its own call, made side by side: a server that resets waits first, and the cases share nothing."""
        for _, server in servers:
            self.addCleanup(server.close)

        with ThreadPoolExecutor(8) as callers:
            made = [(case, callers.submit(self.call, server, case["call"], case["asynchronous"])) for case, server in servers]

        yield from made

    def test_a_whole_answer_is_kept(self) -> None:
        servers = [({"how": how, "call": name, "asynchronous": asynchronous}, BrokenServer(status, body, how)) for how, name, status, body, asynchronous in self.cases()]

        for case, answer in self.calls(servers):
            with self.subTest(**case):
                self.assertTrue(getattr(answer.result(), "access_token" if case["call"] != "register" else "client_id"))

    def test_a_cut_answer_is_never_taken_for_a_whole_one(self) -> None:
        servers = [
            ({"how": how, "call": name, "asynchronous": asynchronous, "cut": cut}, BrokenServer(status, body[:cut], how))
            for how, name, status, body, asynchronous in self.cases() for cut in (len(body) - 1, len(body) // 2)
        ]

        for case, answer in self.calls(servers):
            with self.subTest(**case), self.assertRaises(APIConnectionError):
                answer.result()

    def test_a_whole_body_of_an_error_is_not_taken(self) -> None:
        servers = [({"how": how, "call": name, "asynchronous": asynchronous}, BrokenServer(503, body, how)) for how, name, _, body, asynchronous in self.cases()]

        for case, answer in self.calls(servers):
            with self.subTest(**case), self.assertRaises(APIConnectionError):
                answer.result()


# Deeper than the parser can go: what it says is not known, and it must not replace the error of the call with a RecursionError.
DEEP = (b"[" * 200_000 + b"]" * 200_000, b'{"code": "conflict", "extra": ' + b"[" * 200_000 + b"]" * 200_000 + b"}")


def answering_raw(status: int, headers: Dict[str, str], body: bytes) -> Server:
    return Server(lambda path, attempt: (status, headers, Raw(body)))


def answering_current(status: int, answer: List[bytes]) -> Server:
    """Answers ``status`` with whatever ``answer[0]`` holds at the time."""
    return Server(lambda path, attempt: (status, {}, Raw(answer[0])))


# Valid JSON of another shape than a problem: each value in place of each member, and in place of the whole body.
ODD: Tuple[Any, ...] = (7, 10**23, 1.5, True, "s", [1], [None], ["a"], [[1]], {}, {"a": {}}, None)
SHAPES: List[bytes] = [
    json.dumps(shape).encode()
    for shape in (
        {"code": "x", "errors": [{"field": [1], "message": "m"}]}, {"code": "x", "errors": [{"code": {}}]},
        {"code": "x", "status": 99999999999999999999999}, {"code": "c", "required_scopes": [None]},
        *(
            {"code": "x", member: value}
            for member in ("code", "title", "detail", "request_id", "status", "type", "instance", "errors", "outcome_unknown", "required_scopes", "retry_after")
            for value in ODD
        ),
        *ODD,
    )
]


# A whole problem with one member at a time of another shape: a short body may pass only because it is not taken for a problem.
FULL = {"type": "about:blank", "title": "t", "status": 502, "detail": "d", "code": "c", "request_id": "r", "errors": [], "required_scopes": []}
SHAPES += [
    json.dumps({**FULL, member: value}).encode()
    for member in (*FULL, "outcome_unknown", "kind", "next_step", "broker_status", "docs_url")
    for value in (7, 10**23, "s", {}, {"toString": 1}, [1], [None], None)
]
STATUSES = (400, 401, 403, 409, 422, 429, 500, 502, 503)


def marks(status: int, body: bytes) -> Tuple[bool, bool]:
    """(retryable, outcome_unknown) of an order answered ``status`` with this JSON."""
    document = json.loads(body)
    fields = document if isinstance(document, dict) else {}
    code = fields.get("code")
    unknown = status >= 500 or fields.get("outcome_unknown") is True or (status == 409 and (not isinstance(code, str) or not code or code == "idempotency_in_progress"))

    return status == 429 and not unknown, unknown


class OddlyShapedAnswerTest(unittest.TestCase):
    def check(self, status: int, raised: ApiError, body: bytes) -> None:
        self.assertEqual(status, raised.status)
        self.assertEqual(marks(status, body), (raised.retryable, raised.outcome_unknown))
        self.assertTrue(raised.idempotency_key)
        _ = str(raised), repr(raised), raised.code, raised.message, raised.errors, raised.problem, raised.request_id, raised.body

        if isinstance(raised, PermissionDeniedError):
            _ = raised.required_scopes

    def test_an_order_gets_the_error_of_the_sdk_with_its_key(self) -> None:
        for status in STATUSES:
            answer = [b""]
            server = answering_current(status, answer)
            self.addCleanup(server.close)
            client = Client("t0ken", base_url=server.url)

            for body in SHAPES:
                answer[0] = body

                with self.subTest(status=status, body=body):
                    with self.assertRaises(ApiError) as raised:
                        client.orders.create(ORDER_ID, ORDER)

                    self.check(status, raised.exception, body)

    @unittest.skipUnless(HTTPX, "httpx is not installed")
    def test_an_order_of_the_async_client_too(self) -> None:
        answer = [b""]
        statuses = [409]
        server = Server(lambda path, attempt: (statuses[0], {}, Raw(answer[0])))
        self.addCleanup(server.close)

        async def run() -> None:
            async with AsyncClient("t0ken", base_url=server.url) as client:
                for status in (403, 409, 502):
                    statuses[0] = status

                    for body in SHAPES:
                        answer[0] = body

                        with self.subTest(status=status, body=body):
                            with self.assertRaises(ApiError) as raised:
                                await client.orders.create(ORDER_ID, ORDER)

                            self.check(status, raised.exception, body)

        asyncio.run(run())


# Not UTF-8 (Latin-1, UTF-16, random, still packed), and headers with foreign bytes or odd values.
FOREIGN: Tuple[bytes, ...] = (
    gzip.compress("\u00c9chec".encode("latin-1")), "\u00c9chec".encode("latin-1"), "<html>\u00c9chec</html>".encode("utf-16"), bytes(range(128, 256)),
)
ODD_HEADERS: Tuple[Tuple[str, str], ...] = tuple(
    (name, value)
    for name in ("WWW-Authenticate", "Content-Type", "Retry-After", "X-Request-Id")
    for value in ("\u00c9chec \u00ff", 'text/html; charset=""', "application/json; charset=nope", "nan", "1e999", "-1", "9" * 40, "", 'Bearer error="')
)


class ForeignBytesAnswerTest(unittest.TestCase):
    def test_an_order_answered_with_bytes_that_are_no_text(self) -> None:
        for body in FOREIGN:
            for headers in ({}, {"Content-Encoding": "gzip"}, {"Content-Encoding": "br"}):
                server = answering_raw(502, headers, body)
                self.addCleanup(server.close)

                with self.subTest(body=body[:12], headers=headers):
                    with self.assertRaises(ApiError) as raised:
                        Client("t0ken", base_url=server.url).orders.create(ORDER_ID, ORDER)

                    self.assertEqual((502, False, True), (raised.exception.status, raised.exception.retryable, raised.exception.outcome_unknown))
                    self.assertTrue(raised.exception.idempotency_key)
                    _ = str(raised.exception), raised.exception.body

    def odd(self, call: Callable[[str], Any], status: int, name: str, value: str) -> None:
        server = Server(lambda path, attempt: (status, {name: value}, {"code": "c"}))
        self.addCleanup(server.close)

        try:
            call(server.url)
        except ApiError as error:
            self.assertEqual(marks(status, b'{"code": "c"}') if status >= 300 else (False, True), (error.retryable, error.outcome_unknown))
            self.assertTrue(error.idempotency_key)

    def test_an_order_answered_with_odd_headers(self) -> None:
        for status in (201, 401, 429, 502):
            for name, value in ODD_HEADERS:
                with self.subTest(status=status, header=name, value=value):
                    self.odd(lambda url: Client("t0ken", base_url=url).orders.create(ORDER_ID, ORDER), status, name, value)

                    if HTTPX:
                        async def run(url: str) -> None:
                            async with AsyncClient("t0ken", base_url=url) as client:
                                await client.orders.create(ORDER_ID, ORDER)

                        self.odd(lambda url: asyncio.run(run(url)), status, name, value)


class DeeplyNestedAnswerTest(unittest.TestCase):
    def test_an_error_answer_keeps_the_status_the_marks_and_the_key(self) -> None:
        for status in (409, 502, 503):
            for body in DEEP:
                server = answering_raw(status, {"Retry-After": "1"}, body)
                self.addCleanup(server.close)
                client = Client("t0ken", base_url=server.url)

                for name, call in (("broker", partial(client.orders.create, ORDER_ID, ORDER)), ("other", partial(client.strategies.create, CreateStrategyInput(name="s")))):
                    with self.subTest(status=status, call=name, body=body[:10]):
                        with self.assertRaises(ApiError) as raised:
                            call()

                        check(self, status, raised.exception, (status, name))

    @unittest.skipUnless(HTTPX, "httpx is not installed")
    def test_an_error_answer_of_the_async_client_too(self) -> None:
        async def run(url: str, status: int) -> None:
            async with AsyncClient("t0ken", base_url=url) as client:
                with self.assertRaises(ApiError) as raised:
                    await client.orders.create(ORDER_ID, ORDER)

                check(self, status, raised.exception, status)

        for status in (409, 502, 503):
            for body in DEEP:
                server = answering_raw(status, {"Retry-After": "1"}, body)
                self.addCleanup(server.close)

                with self.subTest(status=status, body=body[:10]):
                    asyncio.run(run(server.url, status))

    def test_an_answer_of_the_token_endpoint_too(self) -> None:
        for status in (200, 400):
            for body in DEEP:
                server = answering_raw(status, {}, body)
                self.addCleanup(server.close)

                with self.subTest(status=status, body=body[:10]), self.assertRaises((ApiError, OAuthError)):
                    with OAuth(OAuthConfig(base_url=server.url, client_id="c")) as oauth:
                        oauth.refresh("r")


if __name__ == "__main__":
    unittest.main()
