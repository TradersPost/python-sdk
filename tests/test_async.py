"""The asynchronous client sends its requests with httpx on the caller's event loop: cancelling a call aborts its request."""

import asyncio
import importlib.util
import concurrent.futures
import json
import threading
import unittest
from typing import Any, Awaitable, Callable, List, Optional
from unittest import mock

from traderspost import APITimeoutError, AsyncClient, ConfigurationError, RateLimitError
from traderspost.models import CreateOrderInput

HTTPX = importlib.util.find_spec("httpx") is not None
ORDER_ID = "00000000-0000-4000-8000-000000000000"
ORDER = CreateOrderInput(symbol="AAPL", side="buy", order_type="market", quantity="1")
PAGE = b'{"data": [], "pagination": {"limit": 1, "has_more": false, "next_cursor": null}}'


class Gateway:
    """A server that reads each request and then behaves as `answer` says; it records when a client disconnects."""

    def __init__(self, answer: Callable[[asyncio.StreamWriter], Awaitable[None]]) -> None:
        self.answer = answer
        self.received = asyncio.Event()
        self.disconnected = asyncio.Event()
        self.requests: List[bytes] = []
        self.server: Optional[asyncio.AbstractServer] = None
        self.writers: List[asyncio.StreamWriter] = []
        self.url = ""

    async def start(self) -> "Gateway":
        self.server = await asyncio.start_server(self.handle, "127.0.0.1", 0)
        self.url = f"http://127.0.0.1:{self.server.sockets[0].getsockname()[1]}"

        return self

    async def stop(self) -> None:
        assert self.server is not None
        self.server.close()

        for writer in self.writers:
            writer.close()

        await self.server.wait_closed()

    async def handle(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        self.writers.append(writer)
        head = await reader.readuntil(b"\r\n\r\n")
        length = next((int(line.split(b":")[1]) for line in head.split(b"\r\n") if line.lower().startswith(b"content-length")), 0)
        self.requests.append(head + await reader.readexactly(length))
        self.received.set()
        await self.answer(writer)
        await reader.read()  # returns when the client closes the connection
        self.disconnected.set()


async def hang(writer: asyncio.StreamWriter) -> None:
    """Never answers."""


async def stall_body(writer: asyncio.StreamWriter) -> None:
    """Answers the headers and the first bytes of a body, then nothing."""
    writer.write(b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 100\r\n\r\n" + PAGE[:10])
    await writer.drain()


async def page(writer: asyncio.StreamWriter) -> None:
    writer.write(b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nConnection: close\r\nContent-Length: %d\r\n\r\n" % len(PAGE) + PAGE)
    await writer.drain()


async def rate_limited(writer: asyncio.StreamWriter) -> None:
    body = json.dumps({"code": "rate_limited", "detail": "slow down"}).encode()
    writer.write(b"HTTP/1.1 429 Too Many Requests\r\nContent-Type: application/json\r\nRetry-After: 7\r\nContent-Length: %d\r\n\r\n" % len(body) + body)
    await writer.drain()


@unittest.skipUnless(HTTPX, "httpx is not installed: pip install 'traderspost[async]'")
class AsyncTransportTest(unittest.IsolatedAsyncioTestCase):
    async def gateway(self, answer: Callable[[asyncio.StreamWriter], Awaitable[None]]) -> Gateway:
        gateway = await Gateway(answer).start()
        self.addAsyncCleanup(gateway.stop)

        return gateway

    async def client(self, gateway: Gateway, **options: Any) -> AsyncClient:
        client = AsyncClient("t0ken", base_url=gateway.url, **options)
        self.addAsyncCleanup(client.aclose)

        return client

    async def test_cancelling_a_call_aborts_its_request_in_flight(self) -> None:
        gateway = await self.gateway(hang)
        client = await self.client(gateway)
        task = asyncio.create_task(client.orders.create(ORDER_ID, ORDER))

        await asyncio.wait_for(gateway.received.wait(), 5)
        task.cancel()

        with self.assertRaises(asyncio.CancelledError):
            await task

        await asyncio.wait_for(gateway.disconnected.wait(), 5)  # the server saw the client leave: nothing completed
        self.assertEqual(1, len(gateway.requests))

    async def test_a_wait_for_that_expires_aborts_the_request_too(self) -> None:
        gateway = await self.gateway(hang)
        client = await self.client(gateway)

        with self.assertRaises(asyncio.TimeoutError):
            await asyncio.wait_for(client.orders.create(ORDER_ID, ORDER), 0.1)

        await asyncio.wait_for(gateway.disconnected.wait(), 5)

    async def test_a_stalled_body_is_a_timeout_error_that_is_not_retryable_for_a_write_and_is_for_a_read(self) -> None:
        gateway = await self.gateway(stall_body)
        client = await self.client(gateway, timeout=0.2)

        with self.assertRaises(APITimeoutError) as raised:
            await client.orders.create(ORDER_ID, ORDER, idempotency_key="k1")

        self.assertFalse(raised.exception.retryable)
        self.assertEqual("k1", raised.exception.idempotency_key)
        self.assertIsNotNone(raised.exception.__cause__)
        await asyncio.wait_for(gateway.disconnected.wait(), 5)

        gateway.received.clear()
        gateway.disconnected.clear()

        with self.assertRaises(APITimeoutError) as raised:
            await client.strategies.list()

        self.assertTrue(raised.exception.retryable)
        self.assertEqual(2, len(gateway.requests))  # one request per call: nothing is retried
        await asyncio.wait_for(gateway.disconnected.wait(), 5)

    async def test_a_start_that_never_comes_is_a_timeout(self) -> None:
        gateway = await self.gateway(hang)
        client = await self.client(gateway, timeout=0.2)

        with self.assertRaises(APITimeoutError):
            await client.strategies.list()

    async def test_an_error_carries_the_whole_answer_and_the_key_that_was_sent(self) -> None:
        gateway = await self.gateway(rate_limited)
        client = await self.client(gateway)

        with self.assertRaises(RateLimitError) as raised:
            await client.orders.create(ORDER_ID, ORDER)

        error = raised.exception
        self.assertEqual((429, 7.0, True, "rate_limited"), (error.status, error.retry_after, error.retryable, error.code))
        self.assertEqual("7", error.headers["retry-after"])
        self.assertIn("slow down", error.body or "")
        self.assertRegex(error.idempotency_key or "", r"^[0-9a-f-]{36}$")
        self.assertIn(b"idempotency-key", gateway.requests[0].lower())

    async def test_an_async_call_starts_no_thread_and_uses_no_executor(self) -> None:
        gateway = await self.gateway(page)
        client = await self.client(gateway)
        await client.strategies.list()  # the pool and the first connection exist now
        threads = threading.active_count()

        def refuse(*args: Any, **kwargs: Any) -> Any:
            raise AssertionError("a thread or an executor was used")

        with (
            mock.patch.object(threading.Thread, "start", refuse),
            mock.patch.object(concurrent.futures.ThreadPoolExecutor, "submit", refuse),
            mock.patch("asyncio.to_thread", refuse),
        ):
            answer = await client.with_response(client.strategies.list)
            self.assertEqual(200, answer.status)
            self.assertEqual([], [item async for item in client.strategies.list_all()])

        self.assertEqual(threads, threading.active_count())

    async def test_without_httpx_the_async_client_says_how_to_install_it(self) -> None:
        with mock.patch("traderspost.client.httpx", None), self.assertRaises(ConfigurationError):
            AsyncClient("t")
