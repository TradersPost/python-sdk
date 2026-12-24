"""The asynchronous client sends its requests with httpx on the caller's event loop: cancelling a call aborts its request."""

import asyncio
import importlib.util
import concurrent.futures
import functools
import json
import threading
import unittest
from typing import Any, Awaitable, Callable, List, Optional
from unittest import mock

from traderspost import APIConnectionError, APITimeoutError, ApiError, AsyncClient, Client, ConfigurationError, InvalidArgumentError, RateLimitError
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
        try:
            await reader.read()  # returns when the client closes the connection
        except ConnectionError:  # closed with part of the answer unread: a reset, which is a close too
            pass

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
class AsyncTransportTestBase(unittest.IsolatedAsyncioTestCase):
    async def gateway(self, answer: Callable[[asyncio.StreamWriter], Awaitable[None]]) -> Gateway:
        gateway = await Gateway(answer).start()
        self.addAsyncCleanup(gateway.stop)

        return gateway

    async def client(self, gateway: Gateway, **options: Any) -> AsyncClient:
        client = AsyncClient("t0ken", base_url=gateway.url, **options)
        self.addAsyncCleanup(client.aclose)

        return client


@unittest.skipUnless(HTTPX, "httpx is not installed: pip install 'traderspost[async]'")
class AsyncTransportTest(AsyncTransportTestBase):
    async def test_cancelling_a_call_aborts_its_request_in_flight(self) -> None:
        gateway = await self.gateway(hang)
        client = await self.client(gateway)
        task = asyncio.create_task(client.orders.create(ORDER_ID, ORDER))

        await asyncio.wait_for(gateway.received.wait(), 60)
        task.cancel()

        with self.assertRaises(asyncio.CancelledError):
            await task

        await asyncio.wait_for(gateway.disconnected.wait(), 60)  # the server saw the client leave: nothing completed
        self.assertEqual(1, len(gateway.requests))

    async def test_a_cancelled_write_carries_its_key_and_an_unknown_outcome(self) -> None:
        gateway = await self.gateway(hang)
        client = await self.client(gateway)
        caught: List[BaseException] = []

        async def write() -> None:
            try:
                await client.orders.create(ORDER_ID, ORDER, idempotency_key="cancelled-key")
            except asyncio.CancelledError as error:
                caught.append(error)
                raise

        task = asyncio.create_task(write())
        await asyncio.wait_for(gateway.received.wait(), 60)
        task.cancel()

        with self.assertRaises(asyncio.CancelledError):
            await task

        self.assertEqual("cancelled-key", getattr(caught[0], "idempotency_key", None))
        self.assertTrue(getattr(caught[0], "outcome_unknown", False))

    async def test_a_transport_of_yours_that_retries_connections_sends_an_order_once(self) -> None:
        async def drop(writer: asyncio.StreamWriter) -> None:
            writer.close()

        import httpx

        gateway = await self.gateway(drop)

        async with httpx.AsyncClient(transport=httpx.AsyncHTTPTransport(retries=3)) as http:
            client = await self.client(gateway, http_client=http)

            with self.assertRaises(APIConnectionError) as raised:
                await client.orders.create(ORDER_ID, ORDER)

        self.assertEqual(1, len(gateway.requests))
        self.assertTrue(raised.exception.outcome_unknown)

    async def test_a_wait_for_that_expires_aborts_the_request_too(self) -> None:
        gateway = await self.gateway(hang)
        client = await self.client(gateway)

        task = asyncio.create_task(client.orders.create(ORDER_ID, ORDER))
        await asyncio.wait_for(gateway.received.wait(), 60)  # expired only once the request is in flight, however slow the machine

        with self.assertRaises(asyncio.TimeoutError):
            await asyncio.wait_for(task, 0)

        await asyncio.wait_for(gateway.disconnected.wait(), 60)

    async def timed_out(self, call: Callable[[AsyncClient], Awaitable[Any]]) -> APITimeoutError:
        """The timeout of a call whose stalled answer was begun. On a loaded machine a short deadline can pass before the request is out,
        which is another case (nothing sent), so it is made again with a longer one until the server has it."""
        for timeout in (0.3, 2.0, 10.0, 60.0):
            gateway = await self.gateway(stall_body)
            client = await self.client(gateway, timeout=timeout)

            with self.assertRaises(APITimeoutError) as raised:
                await call(client)

            if gateway.requests:
                break

        self.assertEqual(1, len(gateway.requests))  # one request per call: nothing is retried
        await asyncio.wait_for(gateway.disconnected.wait(), 60)

        return raised.exception

    async def test_a_stalled_body_is_a_timeout_error_that_is_not_retryable_for_a_write_and_is_for_a_read(self) -> None:
        error = await self.timed_out(lambda client: client.orders.create(ORDER_ID, ORDER, idempotency_key="k1"))

        self.assertFalse(error.retryable)
        self.assertEqual("k1", error.idempotency_key)
        self.assertIsNotNone(error.__cause__)

        error = await self.timed_out(lambda client: client.strategies.list())

        self.assertTrue(error.retryable)

    async def test_a_write_whose_connection_never_opens_in_time_is_not_an_unknown_outcome(self) -> None:
        async def never(*args: Any, **options: Any) -> None:
            await asyncio.sleep(60)

        client = AsyncClient("t0ken", base_url="http://127.0.0.1:9", timeout=0.2)
        self.addAsyncCleanup(client.aclose)

        with mock.patch.object(asyncio.get_running_loop(), "create_connection", never), self.assertRaises(APITimeoutError) as caught:
            await client.strategies.enable("00000000-0000-0000-0000-000000000001")

        self.assertFalse(caught.exception.outcome_unknown)
        self.assertTrue(caught.exception.retryable)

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


@unittest.skipUnless(HTTPX, "httpx is not installed")
class AsyncTokenProviderTest(unittest.IsolatedAsyncioTestCase):
    async def test_an_async_or_plain_provider_is_asked_before_every_request(self) -> None:
        async def answer(writer: asyncio.StreamWriter) -> None:
            writer.write(b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: %d\r\nConnection: close\r\n\r\n%s" % (len(PAGE), PAGE))
            await writer.drain()
            writer.close()

        gateway = await Gateway(answer).start()
        calls: List[int] = []

        async def later() -> str:
            calls.append(1)

            return f"token-{len(calls)}"

        try:
            for provider in (later, lambda: "plain"):
                async with AsyncClient(token_provider=provider, base_url=gateway.url) as client:
                    await client.strategies.list()
                    await client.strategies.list()
        finally:
            await gateway.stop()

        sent = [line for request in gateway.requests for line in request.split(b"\r\n") if line.lower().startswith(b"authorization")]
        self.assertEqual([b"Bearer token-1", b"Bearer token-2", b"Bearer plain", b"Bearer plain"], [line.split(b": ", 1)[1] for line in sent])

    async def test_a_failing_provider_or_one_cancelled_leaves_nothing_unknown(self) -> None:
        async def fails() -> str:
            raise RuntimeError("no")

        async def never() -> str:
            await asyncio.Event().wait()

            return "t"

        async with AsyncClient(token_provider=fails, base_url="http://127.0.0.1:9") as client:
            with self.assertRaises(ConfigurationError) as raised:
                await client.orders.create(ORDER_ID, ORDER)

            self.assertFalse(raised.exception.outcome_unknown)

        async with AsyncClient(token_provider=never, base_url="http://127.0.0.1:9") as client:
            task = asyncio.create_task(client.orders.create(ORDER_ID, ORDER))
            await asyncio.sleep(0)
            task.cancel()

            with self.assertRaises(asyncio.CancelledError) as cancelled:
                await task

            self.assertFalse(getattr(cancelled.exception, "outcome_unknown", False))


@unittest.skipUnless(HTTPX, "httpx is not installed: pip install 'traderspost[async]'")
class SlowTokenProviderTest(AsyncTransportTestBase):
    """The wait for the token counts against the call's own deadline, and nothing was sent when it runs out."""

    async def test_a_hung_provider_times_the_call_out_with_nothing_sent_and_is_left_running(self) -> None:
        gateway = await self.gateway(page)
        cancelled: List[bool] = []

        async def never() -> str:
            try:
                await asyncio.Event().wait()
            except asyncio.CancelledError:
                cancelled.append(True)
                raise

            return "t"

        async with AsyncClient(token_provider=never, base_url=gateway.url, timeout=0.05) as client:
            for call in (lambda: client.orders.create(ORDER_ID, ORDER), lambda: client.strategies.list(), lambda: client.streaming.open()):
                with self.assertRaises(APITimeoutError) as raised:
                    await asyncio.wait_for(call(), 5)

                self.assertTrue(raised.exception.retryable)
                self.assertFalse(raised.exception.outcome_unknown)

            self.assertEqual([], cancelled)  # it may be a refresh that other calls, or other code, wait for

        self.assertEqual([], gateway.requests)

    async def test_a_call_that_stops_waiting_does_not_cancel_a_refresh_that_others_share(self) -> None:
        for stops in ("timeout", "cancel"):
            with self.subTest(stops):
                gateway = await self.gateway(page)
                refresh: "asyncio.Future[str]" = asyncio.get_running_loop().create_future()  # pending until the hasty call has stopped

                async def provider(shared: "asyncio.Future[str]" = refresh) -> str:
                    return await shared

                async with AsyncClient(token_provider=provider, base_url=gateway.url) as client:
                    hasty = asyncio.create_task(client.strategies.list(timeout=0.05 if stops == "timeout" else None))
                    patient = asyncio.create_task(client.orders.create(ORDER_ID, ORDER))
                    await asyncio.sleep(0.01)

                    if stops == "cancel":
                        hasty.cancel()

                    await asyncio.wait({hasty}, timeout=60)
                    self.assertFalse(refresh.done(), "the call that stopped waiting ended the refresh")
                    refresh.set_result("t")
                    await asyncio.wait({patient}, timeout=60)

                if stops == "cancel":
                    self.assertTrue(hasty.cancelled())
                else:
                    self.assertIsInstance(hasty.exception(), APITimeoutError)

                self.assertFalse(patient.cancelled())
                self.assertIsInstance(patient.exception(), ApiError)  # the stand-in answers a page: the order got as far as its answer
                self.assertFalse(refresh.cancelled())
                self.assertEqual(1, len(gateway.requests))

    async def test_a_cancelled_provider_is_a_provider_that_failed_not_a_cancelled_call(self) -> None:
        refresh: "asyncio.Future[str]" = asyncio.get_running_loop().create_future()
        refresh.cancel()

        async def awaits() -> str:
            return await refresh

        for provider in (awaits, lambda: refresh, lambda: refresh.result()):
            async with AsyncClient(token_provider=provider, base_url="http://127.0.0.1:9") as client:
                with self.assertRaises(ConfigurationError) as raised:
                    await client.orders.create(ORDER_ID, ORDER)

                self.assertFalse(raised.exception.outcome_unknown)

    async def test_a_provider_that_ignores_cancellation_holds_neither_the_call_nor_a_cancel(self) -> None:
        release = asyncio.Event()

        async def stubborn() -> str:
            while not release.is_set():
                try:
                    await release.wait()
                except asyncio.CancelledError:
                    pass

            return "t"

        async with AsyncClient(token_provider=stubborn, base_url="http://127.0.0.1:9", timeout=0.05) as client:
            with self.assertRaises(APITimeoutError):
                await asyncio.wait_for(client.orders.create(ORDER_ID, ORDER), 5)

        async with AsyncClient(token_provider=stubborn, base_url="http://127.0.0.1:9", timeout=None) as client:
            task = asyncio.create_task(client.streaming.open())
            await asyncio.sleep(0)
            task.cancel()
            done, _ = await asyncio.wait({task}, timeout=60)

            self.assertEqual({task}, done)
            self.assertTrue(task.cancelled())

        release.set()


@unittest.skipUnless(HTTPX, "httpx is not installed: pip install 'traderspost[async]'")
class AsyncOnResponseTest(AsyncTransportTestBase):
    async def test_a_write_cancelled_while_its_async_hook_runs_carries_its_key(self) -> None:
        client = await self.client(await self.gateway(page))
        hooked = asyncio.Event()
        caught: List[BaseException] = []

        async def hook(info: Any) -> None:
            hooked.set()
            await asyncio.Event().wait()

        async def write() -> None:
            try:
                await client.orders.create(ORDER_ID, ORDER, idempotency_key="k1", on_response=hook)
            except asyncio.CancelledError as error:
                caught.append(error)
                raise

        task = asyncio.create_task(write())
        await asyncio.wait_for(hooked.wait(), 60)
        task.cancel()
        await asyncio.wait({task}, timeout=60)

        self.assertEqual("k1", getattr(caught[0], "idempotency_key", None))
        self.assertTrue(getattr(caught[0], "outcome_unknown", False))

    async def test_a_write_cancelled_while_its_provider_is_asked_carries_its_key_and_nothing_is_unknown(self) -> None:
        asked = asyncio.Event()
        answer: "asyncio.Future[str]" = asyncio.get_running_loop().create_future()
        caught: List[BaseException] = []

        async def provider() -> str:
            asked.set()

            return await answer

        gateway = await self.gateway(page)
        client = AsyncClient(token_provider=provider, base_url=gateway.url)
        self.addAsyncCleanup(client.aclose)

        async def write() -> None:
            try:
                await client.orders.create(ORDER_ID, ORDER, idempotency_key="k1")
            except asyncio.CancelledError as error:
                caught.append(error)
                raise

        task = asyncio.create_task(write())
        await asyncio.wait_for(asked.wait(), 60)
        task.cancel()
        await asyncio.wait({task}, timeout=60)
        answer.set_result("t0ken")

        self.assertEqual("k1", getattr(caught[0], "idempotency_key", None))
        self.assertIs(False, getattr(caught[0], "outcome_unknown", None))
        self.assertEqual([], gateway.requests)

    async def test_an_async_hook_is_awaited(self) -> None:
        client = await self.client(await self.gateway(page))
        seen: List[int] = []

        class Hook:
            async def __call__(self, info: Any) -> None:
                await asyncio.sleep(0)
                seen.append(info.status)

        async def hook(info: Any) -> None:
            await Hook()(info)

        for on_response in (hook, Hook(), functools.partial(hook)):
            await client.strategies.list(on_response=on_response)

        self.assertEqual([200, 200, 200], seen)

    async def test_what_an_async_hook_raises_is_treated_as_what_a_plain_one_raises(self) -> None:
        client = await self.client(await self.gateway(page))

        async def hook(info: Any) -> None:
            raise RuntimeError("boom")

        with self.assertRaises(RuntimeError):
            await client.strategies.list(on_response=hook)

        written = await self.client(await self.gateway(rate_limited))

        with self.assertRaises(RateLimitError) as raised:
            await written.orders.create(ORDER_ID, ORDER, on_response=hook)

        self.assertIsInstance(raised.exception.__cause__, RuntimeError)
        self.assertIsNotNone(raised.exception.idempotency_key)

    async def test_the_sync_client_refuses_an_async_hook(self) -> None:
        gateway = await self.gateway(page)

        async def hook(info: Any) -> None:
            pass

        class Hook:
            async def __call__(self, info: Any) -> None:
                pass

        def call(on_response: Any) -> None:
            with Client("t0ken", base_url=gateway.url) as client:
                client.strategies.list(on_response=on_response)

        with self.assertRaises(InvalidArgumentError):
            await asyncio.to_thread(call, hook)

        self.assertEqual([], gateway.requests)

        with self.assertRaises(InvalidArgumentError):
            await asyncio.to_thread(call, Hook())
