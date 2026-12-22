import asyncio
import importlib.util
import json
import ssl
import random
import sys
import threading
import unittest
from typing import Any, Dict, List, Optional
from unittest import mock

from fakes import FakeClock, FakeGateway, FakeSocket, order, quote, real_frame, shared_frames
from tls import OPENSSL, Authority, tolerate_refused_handshakes

from traderspost import AsyncClient, AuthenticationError, Client, ConfigurationError, InvalidArgumentError, RateLimitError, ServerError
from traderspost import StreamClosedError, StreamFatalError, StreamReplacedError, StreamSubscriptionRefusedError, ValidationFailedError
from traderspost.stream_messages import (
    AccountStatus,
    ErrorMessage,
    Goodbye,
    Hello,
    Message,
    OrderEvent,
    OrderUpdate,
    PositionUpdate,
    StreamOrder,
    StreamPosition,
    QuoteUpdate,
    Reconnecting,
    Snapshot,
    Subscribed,
    Unknown,
    parse_message,
)
from traderspost.streaming import HandshakeError, SessionShare, SocketClosed, Stream, Subscription, SyncStream, gateway_base, move_to_gateway, shared_opener, websockets_connect

WEBSOCKETS = importlib.util.find_spec("websockets") is not None


class StreamTest(unittest.IsolatedAsyncioTestCase):
    def setUp(self) -> None:
        self.clock = FakeClock()
        self.gateway = FakeGateway(self.clock)
        self.messages: List[Message] = []
        self.error: Optional[BaseException] = None
        self.finished = False

    def stream(self, *subscriptions: Subscription, **options: Any) -> Stream:
        options.setdefault("random", random.Random(1))
        stream = Stream(
            "market",
            subscriptions or Subscription.quotes(["AAPL", "BTC-USD"]),
            open_session=self.gateway.open_session,
            connect=self.gateway.connect,
            clock=self.clock,
            **options,
        )
        self.addAsyncCleanup(stream.close)

        return stream

    async def run_stream(self, stream: Stream) -> "asyncio.Task[None]":
        async def collect() -> None:
            try:
                async for message in stream:
                    self.messages.append(message)
            except BaseException as error:
                self.error = error
            finally:
                self.finished = True

        task = asyncio.create_task(collect())
        self.addAsyncCleanup(self.cancel, task)
        await self.clock.settle()

        return task

    @staticmethod
    async def cancel(task: "asyncio.Task[None]") -> None:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)

    async def idle(self, socket: FakeSocket, seconds: float) -> None:
        """Lets time pass while the server answers every ping, so the socket is never silent."""
        for _ in range(int(seconds // 10)):
            socket.push({"type": "pong"})
            await self.clock.advance(10)

        await self.clock.advance(seconds % 10)

    async def greet(self, index: int = 0, expires_in: float = 900.0) -> FakeSocket:
        await self.clock.settle()
        socket = self.gateway.sockets[index]
        socket.push(self.gateway.hello(expires_in))
        await self.clock.settle()

        return socket

    def kinds(self, kind: type) -> List[Any]:
        return [message for message in self.messages if isinstance(message, kind)]

    async def test_it_connects_with_the_subprotocol_and_the_ticket_waits_for_hello_then_subscribes(self) -> None:
        await self.run_stream(self.stream())
        await self.clock.settle()

        self.assertEqual([("wss://stream.test/market", "traderspost.v1", "ticket-1")], self.gateway.connects)
        self.assertEqual([], self.gateway.sockets[0].sent)

        socket = await self.greet()

        self.assertIsInstance(self.messages[0], Hello)
        self.assertEqual({"op": "subscribe", "id": "s1", "channels": ["quotes"], "symbols": ["AAPL", "BTC-USD"]}, socket.sent[0])

    async def test_a_quote_is_typed_with_decimals_as_strings(self) -> None:
        await self.run_stream(self.stream())
        socket = await self.greet()
        socket.push(quote(bid="189.12"))
        await self.clock.settle()

        update = self.kinds(QuoteUpdate)[0]
        self.assertEqual("189.12", update.data.bid)
        self.assertEqual("AAPL", update.data.symbol)
        self.assertEqual("realtime", update.data.status)
        self.assertEqual("massive", update.source.source)

    def refusal(self, command_id: str, code: str = "not_found") -> Dict[str, Any]:
        return {"type": "error", "ts": self.clock.iso(0), "id": command_id, "code": code, "message": "Unknown account."}

    async def test_a_refused_subscription_with_no_other_ends_the_stream_with_an_error_that_names_it(self) -> None:
        subscription = Subscription.quotes(["AAPL"])
        await self.run_stream(self.stream(subscription))
        socket = await self.greet()
        socket.push(self.refusal("s1"))
        await self.clock.settle()

        self.assertIsInstance(self.error, StreamSubscriptionRefusedError)
        self.assertIsInstance(self.error, StreamClosedError)
        self.assertIs(subscription, self.error.subscription)  # type: ignore[union-attr]
        self.assertEqual("not_found", self.error.code)  # type: ignore[union-attr]
        self.assertIn("quotes of AAPL was refused: Unknown account.", str(self.error))
        self.assertEqual("error", self.messages[-1].type)
        self.assertEqual(1000, socket.closed_with)
        await self.clock.advance(120)
        self.assertEqual(1, len(self.gateway.sockets))

    async def test_a_refusal_is_only_a_message_while_another_subscription_is_accepted_or_waiting(self) -> None:
        stream = self.stream(Subscription.quotes(["AAPL"]), Subscription.quotes(["MSFT"]))
        await self.run_stream(stream)
        socket = await self.greet()
        socket.push(self.refusal("s1"))  # s2 is waiting
        await self.clock.settle()

        self.assertIsNone(self.error)
        self.assertEqual("error", self.messages[-1].type)

        socket.push({"type": "subscribed", "ts": self.clock.iso(0), "id": "s2", "subscription_id": "sub_2", "channels": ["quotes"]})
        await self.clock.settle()
        self.assertIsNone(self.error)

    async def test_the_last_of_two_refused_ends_the_stream(self) -> None:
        second = Subscription.quotes(["MSFT"])
        await self.run_stream(self.stream(Subscription.quotes(["AAPL"]), second))
        socket = await self.greet()
        socket.push(self.refusal("s1"))
        socket.push(self.refusal("s2", "limit_exceeded"))
        await self.clock.settle()

        self.assertIs(second, self.error.subscription)  # type: ignore[union-attr]

    async def test_an_error_for_another_command_or_an_unsubscribed_subscription_ends_nothing(self) -> None:
        subscription = Subscription.quotes(["AAPL"])
        stream = self.stream(subscription)
        await self.run_stream(stream)
        socket = await self.greet()
        socket.push(self.refusal("u1"))
        await stream.unsubscribe(subscription)
        socket.push(self.refusal("s1"))
        await self.clock.settle()

        self.assertIsNone(self.error)

    async def test_a_token_provider_that_fails_before_the_stream_was_ever_connected_ends_it(self) -> None:
        failure = ConfigurationError("no token")
        failure.from_token_provider = True  # type: ignore[attr-defined]
        self.gateway.session_errors = [failure]
        await self.run_stream(self.stream())
        await self.clock.advance(5)

        self.assertIs(failure, self.error)
        self.assertEqual(0, len(self.gateway.sockets))
        self.assertEqual(0, len(self.kinds(Reconnecting)))

    async def test_a_token_provider_that_fails_at_a_reconnect_is_tried_again_with_the_backoff(self) -> None:
        await self.run_stream(self.stream())
        socket = await self.greet()
        failure = ConfigurationError("no token")
        failure.from_token_provider = True  # type: ignore[attr-defined]
        self.gateway.session_errors = [failure]
        socket.end(1006)
        await self.clock.advance(10)

        self.assertIsNone(self.error)
        self.assertEqual(2, len(self.gateway.sockets))
        self.assertEqual(2, len(self.kinds(Reconnecting)))
        self.assertIs(failure, self.kinds(Reconnecting)[1].error)

    async def test_a_token_provider_that_fails_at_a_renewal_is_tried_again(self) -> None:
        await self.run_stream(self.stream())
        socket = await self.greet(expires_in=200.0)
        failure = ConfigurationError("no token")
        failure.from_token_provider = True  # type: ignore[attr-defined]
        self.gateway.session_errors = [failure]
        await self.idle(socket, 110)
        self.assertEqual([], socket.ops("reauthorize"))

        await self.idle(socket, 30)

        self.assertEqual(1, len(socket.ops("reauthorize")))

    async def test_the_provider_of_a_client_failing_is_that_kind_of_error(self) -> None:
        def fails() -> str:
            raise RuntimeError("no")

        with self.assertRaises(ConfigurationError) as raised:
            Client(token_provider=fails).streaming.open()

        self.assertTrue(getattr(raised.exception, "from_token_provider", False))

    async def test_it_pings_every_twenty_seconds_with_an_id(self) -> None:
        await self.run_stream(self.stream())
        socket = await self.greet()

        await self.clock.advance(20)
        socket.push({"type": "pong", "id": "p1"})
        await self.clock.advance(20)

        self.assertEqual(["p1", "p2"], [ping["id"] for ping in socket.ops("ping")])

    async def test_sixty_seconds_of_silence_reconnects_with_a_new_session(self) -> None:
        await self.run_stream(self.stream())
        first = await self.greet()

        await self.clock.advance(60)

        self.assertEqual(1000, first.closed_with)
        self.assertEqual("silence", self.kinds(Reconnecting)[0].cause)

        await self.clock.advance(3)

        self.assertEqual(2, self.gateway.sessions)
        self.assertEqual("ticket-2", self.gateway.connects[1][2])

    async def test_it_subscribes_again_after_every_reconnect(self) -> None:
        await self.run_stream(self.stream(Subscription.quotes(["AAPL"]), Subscription.trading()))
        first = await self.greet()
        first.end(1006)
        await self.clock.advance(3)
        second = await self.greet(1)

        self.assertEqual(first.ops("subscribe"), second.ops("subscribe"))
        self.assertEqual(["s1", "s2"], [command["id"] for command in second.ops("subscribe")])

    async def test_a_session_that_ends_within_the_renewal_lead_is_renewed_at_half_its_life(self) -> None:
        await self.run_stream(self.stream())
        socket = await self.greet(expires_in=100)

        await self.idle(socket, 49)
        self.assertEqual(1, self.gateway.sessions)

        await self.idle(socket, 1)
        self.assertEqual(2, self.gateway.sessions)

    async def test_a_session_that_has_already_ended_is_renewed_after_ten_seconds(self) -> None:
        await self.run_stream(self.stream())
        socket = await self.greet(expires_in=-60)

        await self.idle(socket, 9)
        self.assertEqual(1, self.gateway.sessions)

        await self.idle(socket, 1)
        self.assertEqual(2, self.gateway.sessions)

    async def test_an_unsubscribe_before_the_subscribed_answer_is_sent_when_the_answer_arrives(self) -> None:
        subscription = Subscription.quotes(["AAPL"])
        stream = self.stream(subscription)
        await self.run_stream(stream)
        socket = await self.greet()

        await stream.unsubscribe(subscription)
        self.assertEqual([], socket.ops("unsubscribe"))

        socket.push({"type": "subscribed", "id": "s1", "subscription_id": "sub_1", "channels": ["quotes"]})
        await self.clock.settle()

        self.assertEqual(["sub_1"], [command["subscription_id"] for command in socket.ops("unsubscribe")])

    async def test_a_consumer_slower_than_the_silence_timeout_does_not_lose_the_socket(self) -> None:
        stream = self.stream(queue_size=1)
        await stream.start()
        socket = await self.greet()
        socket.push(order(1))
        socket.push(order(2))

        await self.clock.advance(120)

        self.assertIsNone(socket.closed_with)

        for _ in range(3):
            await stream.__anext__()

        await self.clock.settle()
        await self.clock.advance(20)
        self.assertIsNone(socket.closed_with)

        await self.clock.advance(60)
        self.assertEqual(1000, socket.closed_with)

    async def test_a_subscribe_after_the_socket_opens_and_before_hello_is_sent_once(self) -> None:
        stream = self.stream(Subscription.quotes(["AAPL"]))
        await self.run_stream(stream)

        await stream.subscribe(Subscription.quotes(["MSFT"]))
        self.assertEqual([], self.gateway.sockets[0].ops("subscribe"))

        socket = await self.greet()

        self.assertEqual([["AAPL"], ["MSFT"]], [command["symbols"] for command in socket.ops("subscribe")])

    async def test_it_renews_the_session_before_it_ends_with_the_new_ticket(self) -> None:
        await self.run_stream(self.stream())
        socket = await self.greet(expires_in=900)

        await self.idle(socket, 719)
        self.assertEqual(1, self.gateway.sessions)

        await self.idle(socket, 2)
        self.assertEqual(2, self.gateway.sessions)
        self.assertEqual([{"op": "reauthorize", "id": "r1", "ticket": "ticket-2"}], socket.ops("reauthorize"))

        socket.push({"type": "reauthorized", "ts": self.clock.iso(0), "expires_at": self.clock.iso(900)})
        await self.clock.settle()
        await self.idle(socket, 721)
        self.assertEqual(3, self.gateway.sessions)
        self.assertEqual(1, len(self.gateway.connects))

    async def test_4403_and_4400_are_fatal_and_never_retried(self) -> None:
        for code in (4403, 4400):
            with self.subTest(code=code):
                self.setUp()
                task = await self.run_stream(self.stream())
                (await self.greet()).end(code)
                await self.clock.advance(120)
                await task

                self.assertIsInstance(self.error, StreamFatalError)
                assert isinstance(self.error, StreamFatalError)
                self.assertEqual(code, self.error.close_code)
                self.assertEqual(1, len(self.gateway.connects))

    async def test_4410_ends_the_iteration_without_an_error(self) -> None:
        await self.run_stream(self.stream())
        (await self.greet()).end(4410)
        await self.clock.advance(120)

        self.assertTrue(self.finished)
        self.assertIsNone(self.error)
        self.assertEqual(1, len(self.gateway.connects))

    async def test_4409_replaced_is_surfaced_and_not_reconnected(self) -> None:
        await self.run_stream(self.stream())
        socket = await self.greet()
        socket.push({"type": "goodbye", "ts": self.clock.iso(0), "reason": "replaced"})
        socket.end(4409)
        await self.clock.advance(120)

        self.assertIsInstance(self.error, StreamReplacedError)
        self.assertEqual("replaced", self.kinds(Goodbye)[0].reason)
        self.assertEqual(1, len(self.gateway.connects))

    async def test_4409_reconnects_when_asked_to(self) -> None:
        await self.run_stream(self.stream(reconnect_on_replaced=True))
        (await self.greet()).end(4409)
        await self.clock.advance(3)

        self.assertEqual(2, len(self.gateway.connects))

    async def test_a_goodbye_with_reconnect_after_sets_the_wait_with_a_jitter_of_up_to_one_and_a_half_times_it(self) -> None:
        await self.run_stream(self.stream())
        socket = await self.greet()
        socket.push({"type": "goodbye", "ts": self.clock.iso(0), "reason": "going_away", "reconnect_after_ms": 5000})
        socket.end(4503)
        await self.clock.settle()

        delay = self.kinds(Reconnecting)[0].delay
        self.assertGreaterEqual(delay, 5.0)
        self.assertLessEqual(delay, 12.5)

        await self.clock.advance(delay - 0.1)
        self.assertEqual(1, len(self.gateway.connects))
        await self.clock.advance(0.2)
        self.assertEqual(2, len(self.gateway.connects))

    async def test_a_handshake_refused_with_retry_after_waits_that_long(self) -> None:
        self.gateway.refuse.append(HandshakeError(503, 7.0))
        await self.run_stream(self.stream())
        await self.clock.settle()

        self.assertEqual(7.0, self.kinds(Reconnecting)[0].delay)
        await self.clock.advance(6.9)
        self.assertEqual(1, len(self.gateway.connects))
        await self.clock.advance(0.2)
        self.assertEqual(2, len(self.gateway.connects))

    async def test_a_hostile_retry_after_is_honoured_for_at_most_an_hour(self) -> None:
        self.gateway.refuse.append(HandshakeError(503, 315360000.0))
        await self.run_stream(self.stream())
        await self.clock.settle()

        self.assertEqual(3600.0, self.kinds(Reconnecting)[0].delay)
        await self.clock.advance(3600.1)
        self.assertEqual(2, len(self.gateway.connects))

        self.setUp()
        self.gateway.session_errors.append(RateLimitError("slow", status=429, retry_after=315360000.0))
        await self.run_stream(self.stream())
        await self.clock.settle()

        self.assertEqual(3600.0, self.kinds(Reconnecting)[0].delay)

    async def test_a_forbidden_handshake_is_fatal(self) -> None:
        self.gateway.refuse.append(HandshakeError(403))
        task = await self.run_stream(self.stream())
        await task

        self.assertIsInstance(self.error, StreamFatalError)

    async def test_the_backoff_grows_and_restarts_once_a_connection_stayed_up(self) -> None:
        await self.run_stream(self.stream())
        delays: List[float] = []

        for index in range(3):
            (await self.greet(index)).end(1006)
            await self.clock.settle()
            delays.append(self.kinds(Reconnecting)[-1].delay)
            await self.clock.advance(delays[-1] + 0.01)

        self.assertTrue(1.0 <= delays[0] < 2.0 and 2.0 <= delays[1] < 3.0 and 4.0 <= delays[2] < 5.0, delays)

        socket = await self.greet(3)
        await self.clock.advance(40)
        socket.push({"type": "pong"})
        socket.end(1006)
        await self.clock.settle()

        self.assertLess(self.kinds(Reconnecting)[-1].delay, 2.0)

    async def test_a_tiny_wait_asked_by_the_server_or_a_clean_close_never_makes_a_tight_loop(self) -> None:
        await self.run_stream(self.stream())
        socket = await self.greet()
        socket.push({"type": "goodbye", "ts": self.clock.iso(0), "reason": "going_away", "reconnect_after_ms": 1})
        socket.end(4503)
        await self.clock.settle()

        self.assertGreaterEqual(self.kinds(Reconnecting)[0].delay, 1.0)

        for index in range(1, 4):  # a connection that closes at once, cleanly, again and again
            await self.clock.advance(self.kinds(Reconnecting)[-1].delay + 0.01)
            (await self.greet(index)).end(1000)
            await self.clock.settle()
            self.assertGreaterEqual(self.kinds(Reconnecting)[-1].delay, 1.0)

        before = len(self.gateway.connects)
        await self.clock.advance(0.5)
        self.assertEqual(before, len(self.gateway.connects))

    async def test_a_session_open_refused_with_a_429_waits_for_retry_after_before_the_next_attempt(self) -> None:
        self.gateway.session_errors.append(RateLimitError("slow", status=429, retry_after=9.0))
        await self.run_stream(self.stream())
        await self.clock.settle()

        self.assertEqual(9.0, self.kinds(Reconnecting)[0].delay)
        await self.clock.advance(8.9)
        self.assertEqual(1, self.gateway.sessions)
        await self.clock.advance(0.2)
        self.assertEqual(2, self.gateway.sessions)

    async def test_a_session_open_with_an_error_a_retry_cannot_fix_stops_the_stream(self) -> None:
        for error in (AuthenticationError("no", status=401), ValidationFailedError("bad", status=422)):
            with self.subTest(error=type(error).__name__):
                self.setUp()
                self.gateway.session_errors.append(error)
                task = await self.run_stream(self.stream())
                await task
                await self.clock.advance(120)

                self.assertIs(error, self.error)
                self.assertEqual(1, self.gateway.sessions)

    async def test_a_session_open_failing_with_a_server_error_backs_off_and_keeps_growing(self) -> None:
        self.gateway.session_errors.extend([ServerError("x", status=503), ServerError("x", status=503)])
        await self.run_stream(self.stream())
        await self.clock.settle()
        await self.clock.advance(self.kinds(Reconnecting)[0].delay + 0.01)

        self.assertEqual(2, self.gateway.sessions)
        self.assertGreaterEqual(self.kinds(Reconnecting)[1].delay, 2.0)

    async def test_a_renewal_waits_for_retry_after_and_stops_on_a_refusal_a_retry_cannot_fix(self) -> None:
        await self.run_stream(self.stream())
        socket = await self.greet(expires_in=900)
        self.gateway.session_errors.append(RateLimitError("slow", status=429, retry_after=100.0))

        await self.idle(socket, 721)
        self.assertEqual(2, self.gateway.sessions)
        await self.idle(socket, 90)
        self.assertEqual(2, self.gateway.sessions)
        await self.idle(socket, 20)
        self.assertEqual(3, self.gateway.sessions)
        self.assertEqual(1, len(socket.ops("reauthorize")))

        self.setUp()
        await self.run_stream(self.stream())
        socket = await self.greet(expires_in=900)
        self.gateway.session_errors.append(AuthenticationError("no", status=401))

        await self.idle(socket, 721)
        await self.idle(socket, 150)
        self.assertEqual(2, self.gateway.sessions)
        self.assertEqual([], socket.ops("reauthorize"))

    def shared(self) -> SessionShare:
        self.gateway.both = True

        return SessionShare(self.gateway.make_session)

    async def shared_stream(self, share: SessionShare, endpoint: str) -> Stream:
        async def open_session() -> Any:
            return share.take(endpoint, self.clock.monotonic(), self.clock.time())

        stream = Stream(
            endpoint,
            Subscription.quotes(["AAPL"]) if endpoint == "market" else Subscription.trading(),
            open_session=open_session,
            connect=self.gateway.connect,
            clock=self.clock,
            random=random.Random(1),
        )
        self.addAsyncCleanup(stream.close)

        async def drain() -> None:
            try:
                async for _ in stream:
                    pass
            except BaseException as error:
                self.error = error

        task = asyncio.create_task(drain())
        self.addAsyncCleanup(self.cancel, task)
        await self.clock.settle()

        return stream

    async def test_both_endpoints_of_a_client_share_one_session_request_and_each_takes_its_ticket_once(self) -> None:
        share = self.shared()
        await self.shared_stream(share, "market")
        await self.shared_stream(share, "trading")

        self.assertEqual(1, self.gateway.sessions)
        self.assertEqual(
            [("wss://stream.test/market", "traderspost.v1", "ticket-1"), ("wss://stream.test/trading", "traderspost.v1", "ticket-1-trading")], self.gateway.connects
        )

    async def test_a_reconnect_opens_its_own_new_session_and_no_ticket_is_used_twice(self) -> None:
        share = self.shared()
        await self.shared_stream(share, "market")
        await self.shared_stream(share, "trading")
        (await self.greet(0)).end(1006)
        await self.clock.advance(3)

        self.assertEqual(2, self.gateway.sessions)
        tickets = [ticket for _, _, ticket in self.gateway.connects]
        self.assertEqual(len(tickets), len(set(tickets)))
        self.assertEqual("ticket-2", tickets[-1])

    async def test_a_session_is_not_shared_after_ten_seconds_or_when_its_ticket_has_little_left(self) -> None:
        share = self.shared()
        await self.shared_stream(share, "market")
        await self.clock.advance(11)
        await self.shared_stream(share, "trading")
        self.assertEqual(2, self.gateway.sessions)

        self.setUp()
        self.gateway.ticket_life = 8.0
        share = self.shared()
        await self.shared_stream(share, "market")
        await self.shared_stream(share, "trading")
        self.assertEqual(2, self.gateway.sessions)

    async def test_a_failed_session_request_is_not_cached(self) -> None:
        share = self.shared()
        self.gateway.session_errors.append(ServerError("x", status=503))

        with self.assertRaises(ServerError):
            share.take("market", self.clock.monotonic(), self.clock.time())

        await self.shared_stream(share, "market")
        await self.shared_stream(share, "trading")

        self.assertEqual(2, self.gateway.sessions)

    async def test_the_shared_opener_serializes_concurrent_opens_to_one_request(self) -> None:
        share = self.shared()
        market, trading = shared_opener(share, "market", self.clock), shared_opener(share, "trading", self.clock)

        first, second = await asyncio.gather(market(), trading())

        self.assertIs(first, second)
        self.assertEqual(1, self.gateway.sessions)

    async def test_a_handshake_refusal_stops_the_stream_except_408_429_and_one_401(self) -> None:
        for statuses, reconnects, fatal in (
            ([401], 1, False), ([401, 401], 1, True), ([403], 0, True), ([404], 0, True), ([400], 0, True), ([422], 0, True),
            ([408], 1, False), ([429], 1, False), ([503], 1, False), ([401, 503, 401], 2, True),
        ):
            with self.subTest(statuses=statuses):
                self.setUp()
                self.gateway.refuse.extend(HandshakeError(status, 2.0) for status in statuses)
                task = await self.run_stream(self.stream())
                await self.clock.advance(20)

                self.assertEqual(fatal, self.finished, statuses)
                self.assertEqual(fatal, isinstance(self.error, StreamFatalError), statuses)
                self.assertEqual(len(statuses) + (0 if fatal else 1), len(self.gateway.connects), statuses)
                self.assertEqual(reconnects, len(self.kinds(Reconnecting)), statuses)
                await self.cancel(task)

    async def test_the_401_count_restarts_after_a_connection_that_reached_hello(self) -> None:
        self.gateway.refuse.append(HandshakeError(401))
        await self.run_stream(self.stream())
        await self.clock.advance(3)
        (await self.greet(0)).end(1006)
        self.gateway.refuse.append(HandshakeError(401))
        await self.clock.advance(5)
        await self.clock.advance(5)

        self.assertIsNone(self.error)
        self.assertFalse(self.finished)
        self.assertEqual(4, len(self.gateway.connects))

    async def test_close_interrupts_a_backoff_at_once(self) -> None:
        stream = self.stream()
        task = await self.run_stream(stream)
        (await self.greet()).end(1006)
        await self.clock.settle()
        self.assertEqual(1, len(self.kinds(Reconnecting)))

        await stream.close()
        await task

        self.assertTrue(self.finished)
        self.assertEqual(1, len(self.gateway.connects))

    async def test_an_unknown_message_and_an_unknown_field_never_crash_the_stream(self) -> None:
        await self.run_stream(self.stream())
        socket = await self.greet()
        socket.push({"type": "future.thing", "x": 1})
        socket.push({**quote(), "brand_new": "yes"})
        socket.push({"type": "quote", "data": "not an object"})
        socket.push_raw("not json")
        socket.push({"type": "account.status", "connection_account_id": "a", "mode": "elsewhere", "broker_slug": "b", "platform_broker_slug": "b", "channel": "quotes", "state": "open"})
        await self.clock.settle()

        unknown = self.kinds(Unknown)
        self.assertEqual("future.thing", unknown[0].type)
        self.assertEqual({"type": "future.thing", "x": 1}, unknown[0].raw)
        self.assertEqual("yes", self.kinds(QuoteUpdate)[0].model_extra["brand_new"])  # type: ignore[index]
        self.assertEqual(3, len(unknown))
        self.assertEqual("elsewhere", self.kinds(AccountStatus)[0].mode)

    async def test_a_snapshot_reads_its_items_by_stream(self) -> None:
        snapshot = parse_message(
            {
                "type": "snapshot", "subscription_id": "sub", "connection_account_id": "a", "mode": "live", "broker_slug": "b", "platform_broker_slug": "b",
                "stream": "positions", "seq": 3, "as_of": "2027-01-01T00:00:00Z", "reason": "subscribe", "part": 1, "parts": 1,
                "data": [{"symbol": "AAPL", "asset_class": "us_equity", "side": "long", "quantity": "2", "average_entry_price": "1", "unrealized_pl": "0", "market_value": "2"}],
            }
        )

        self.assertIsInstance(snapshot, Snapshot)
        assert isinstance(snapshot, Snapshot)
        self.assertEqual("2", snapshot.data[0].quantity)

    async def test_a_slow_consumer_loses_old_quotes_never_orders(self) -> None:
        stream = self.stream(queue_size=3)
        await stream.start()
        socket = await self.greet()

        for number in range(10):
            socket.push(quote(bid=str(number)))
        socket.push(order(1))
        socket.push(order(2))
        socket.push(order(3))
        socket.push(order(4))
        await self.clock.settle()

        self.assertGreater(stream.dropped_quotes, 0)

        received = [await stream.__anext__() for _ in range(5)]

        self.assertEqual([1, 2, 3, 4], [message.seq for message in received if isinstance(message, OrderUpdate)])

    async def test_subscribe_and_unsubscribe_while_connected(self) -> None:
        stream = self.stream()
        await self.run_stream(stream)
        socket = await self.greet()
        extra = Subscription.quotes(["MSFT"], min_interval_ms=250)

        await stream.subscribe(extra)
        self.assertEqual({"op": "subscribe", "id": "s2", "channels": ["quotes"], "symbols": ["MSFT"], "min_interval_ms": 250}, socket.sent[-1])

        socket.push({"type": "subscribed", "id": "s2", "subscription_id": "sub_9", "ts": self.clock.iso(0)})
        await self.clock.settle()
        self.assertIsInstance(self.kinds(Subscribed)[0], Subscribed)

        await stream.unsubscribe(extra)
        self.assertEqual({"op": "unsubscribe", "id": "us2", "subscription_id": "sub_9"}, socket.sent[-1])

        await stream.resync(Subscription.trading())  # unknown to the stream: nothing is sent
        self.assertEqual(0, len(socket.ops("resync")))

    async def test_subscribe_takes_the_protocol_fields_as_keywords_and_answers_the_subscription(self) -> None:
        stream = self.stream()
        await self.run_stream(stream)
        socket = await self.greet()

        made = await stream.subscribe(channel="quotes", symbols=["MSFT"], min_interval_ms=250)
        self.assertEqual({"op": "subscribe", "id": "s2", "channels": ["quotes"], "symbols": ["MSFT"], "min_interval_ms": 250}, socket.sent[-1])
        self.assertIsInstance(made, Subscription)

        await stream.subscribe(channels=["orders", "positions"], accounts=["a1"], asset_classes=["us_equity"])
        self.assertEqual({"op": "subscribe", "id": "s3", "channels": ["orders", "positions"], "accounts": ["a1"], "asset_classes": ["us_equity"]}, socket.sent[-1])

        again = await stream.subscribe(Subscription.quotes(["SPY"]))  # the typed form still works
        self.assertEqual(["SPY"], socket.sent[-1]["symbols"])
        self.assertEqual(("SPY",), again.symbols)

        # it is sent again after a reconnect, and the answer unsubscribes it
        socket.end(1006)
        await self.clock.settle()
        await self.clock.advance(5)
        second = await self.greet(1)
        self.assertEqual(["s1", "s2", "s3", "s4"], [command["id"] for command in second.ops("subscribe")])

    async def test_subscribe_refuses_what_is_not_a_subscription(self) -> None:
        stream = self.stream()
        await self.run_stream(stream)
        await self.greet()

        for call in (
            lambda: stream.subscribe(),
            lambda: stream.subscribe(channel="candles"),
            lambda: stream.subscribe(Subscription.quotes(["A"]), symbols=["B"]),
        ):
            with self.assertRaises(InvalidArgumentError):
                await call()

    async def test_a_gateway_url_moves_the_sockets_and_keeps_the_path(self) -> None:
        await self.run_stream(self.stream(gateway_url="https://relay.internal:8443"))
        await self.clock.settle()

        self.assertEqual("wss://relay.internal:8443/market", self.gateway.connects[0][0])
        self.assertEqual("ws://127.0.0.1:8841/stream/market?x=1", move_to_gateway("wss://api.traderspost.io/stream/market?x=1", gateway_base("http://127.0.0.1:8841")))
        self.assertEqual("wss://a/b", move_to_gateway("wss://a/b", None))
        self.assertEqual("wss://[::1]:9", gateway_base("wss://[::1]:9/"))

        for bad in ("relay.internal", "ftp://relay", "wss://user:pw@relay", "wss://relay:99999", "wss://relay?x=1", "wss://relay/tp#x"):
            with self.assertRaises(ConfigurationError):
                gateway_base(bad)

        with self.assertRaises(ConfigurationError):
            self.stream(gateway_url="nonsense")

    async def test_a_gateway_url_with_a_path_keeps_it_as_a_prefix_of_the_stream_path_without_a_double_slash(self) -> None:
        for gateway in ("https://proxy.example/prefix", "https://proxy.example/prefix/", "wss://proxy.example/prefix"):
            self.assertEqual("wss://proxy.example/prefix", gateway_base(gateway))

        self.assertEqual("wss://proxy.example/prefix/market", move_to_gateway("wss://api.traderspost.io/market", gateway_base("https://proxy.example/prefix/")))
        self.assertEqual("ws://127.0.0.1:1/a/b/stream/market?x=1", move_to_gateway("wss://h/stream/market?x=1", gateway_base("http://127.0.0.1:1/a/b/")))

        await self.run_stream(self.stream(gateway_url="https://proxy.example/prefix/"))
        await self.clock.settle()

        self.assertEqual("wss://proxy.example/prefix/market", self.gateway.connects[0][0])
        self.assertEqual("ws://arg.test/tp", Client("t", gateway_url="http://arg.test/tp/")._gateway_url)

    async def test_a_stream_waits_at_least_one_second_before_every_reconnect_whatever_the_jitter(self) -> None:
        class NoJitter(random.Random):
            def random(self) -> float:
                return 0.0

        self.gateway.refuse.append(HandshakeError(503))
        await self.run_stream(self.stream(random=NoJitter()))
        await self.clock.settle()
        self.assertEqual(1.0, self.kinds(Reconnecting)[0].delay)

        await self.clock.advance(0.9)
        self.assertEqual(1, len(self.gateway.connects))  # the refused attempt only: nothing sooner than a second
        await self.clock.advance(0.2)
        self.assertEqual(2, len(self.gateway.connects))

    def test_the_client_takes_the_gateway_from_its_argument_and_never_from_the_environment(self) -> None:
        with mock.patch.dict("os.environ", {"TRADERSPOST_GATEWAY_URL": "wss://env.test:9443"}):
            self.assertIsNone(Client("t")._gateway_url)
            self.assertIsNone(AsyncClient("t")._client._gateway_url)
            self.assertEqual("ws://arg.test", Client("t", gateway_url="http://arg.test")._gateway_url)

        with self.assertRaises(ConfigurationError):
            Client("t", gateway_url="wss://relay/with/path?x=1")

    async def test_the_close_code_of_a_reconnect_is_none_when_there_was_no_socket_and_1006_when_it_dropped_without_one(self) -> None:
        self.gateway.refuse.append(HandshakeError(503, 1.0))
        await self.run_stream(self.stream())
        await self.clock.settle()
        self.assertIsNone(self.kinds(Reconnecting)[0].close_code)
        self.assertEqual("handshake HTTP 503", self.kinds(Reconnecting)[0].cause)

        await self.clock.advance(2)
        (await self.greet()).end(1006)
        await self.clock.settle()
        self.assertEqual(1006, self.kinds(Reconnecting)[-1].close_code)

    async def test_the_subscription_commands_follow_the_protocol(self) -> None:
        self.assertEqual({"op": "subscribe", "id": "a", "channels": ["orders", "positions"]}, Subscription.trading().command("a"))
        self.assertEqual(
            {"op": "subscribe", "id": "a", "channels": ["orders"], "accounts": ["x"], "asset_classes": ["us_equity"], "events": ["filled"]},
            Subscription.trading(positions=False, accounts=["x"], asset_classes=["us_equity"], events=["filled"]).command("a"),
        )
        self.assertEqual({"op": "subscribe", "id": "a", "channels": ["quotes"], "symbols": ["AAPL"], "sources": ["massive"]}, Subscription.quotes(["AAPL"], sources=["massive"]).command("a"))

    async def test_close_is_idempotent_and_leaves_no_task_behind(self) -> None:
        stream = self.stream()
        await self.run_stream(stream)
        socket = await self.greet()

        await stream.close()
        await stream.close()
        await self.clock.settle()

        self.assertEqual(1000, socket.closed_with)
        self.assertTrue(self.finished)
        leftovers = [task for task in asyncio.all_tasks() if task is not asyncio.current_task() and not task.done() and "collect" not in repr(task)]
        self.assertEqual([], leftovers)

    async def test_close_while_cancelled_still_ends_the_stream(self) -> None:
        stream = self.stream()
        await self.run_stream(stream)
        socket = await self.greet()

        closing = asyncio.create_task(stream.close())
        await asyncio.sleep(0)
        closing.cancel()
        await asyncio.gather(closing, return_exceptions=True)
        await self.clock.settle()

        self.assertEqual(1000, socket.closed_with)
        self.assertTrue(self.finished)

    async def test_a_token_with_no_scope_for_the_endpoint_is_fatal_and_no_message_holds_a_ticket(self) -> None:
        gateway = FakeGateway(self.clock, endpoint="trading")
        stream = Stream("market", Subscription.quotes(["AAPL"]), open_session=gateway.open_session, connect=gateway.connect, clock=self.clock)
        self.addAsyncCleanup(stream.close)

        with self.assertRaises(StreamFatalError) as raised:
            await stream.__anext__()

        self.assertNotIn("ticket-", str(raised.exception))
        self.assertEqual([], gateway.connects)

    async def test_a_market_only_session_lists_the_paper_account_with_quotes_and_delivers_quotes_tagged_with_it(self) -> None:
        paper = {"connection_account_id": "ca_paper", "name": "TradersPost Paper", "mode": "paper", "broker_slug": "traderspost", "platform_broker_slug": "traderspost", "channels": ["quotes"]}
        self.gateway.accounts = [paper]
        session = self.gateway.make_session()
        self.assertEqual(["ca_paper"], [account.connection_account_id for account in session.accounts])  # a Paper-only token: the Paper account, quotes only
        self.assertEqual(["quotes"], [channel.value if hasattr(channel, "value") else channel for channel in session.accounts[0].channels])
        self.assertIsNone(session.endpoints.trading)

        await self.run_stream(self.stream(Subscription.quotes(["AAPL"])))
        socket = await self.greet()
        socket.push({"type": "subscribed", "id": "s1", "subscription_id": "sub_1"})
        tagged = quote(bid="189.12")
        tagged["source"] = {"connection_account_id": "ca_paper", "mode": "paper", "broker_slug": "traderspost", "platform_broker_slug": "traderspost"}
        socket.push(tagged)
        await self.clock.settle()

        self.assertEqual({"op": "subscribe", "id": "s1", "channels": ["quotes"], "symbols": ["AAPL"]}, socket.sent[0])
        self.assertEqual(["ca_paper"], [account.connection_account_id for account in self.kinds(Hello)[0].accounts])
        self.assertEqual("ca_paper", self.kinds(QuoteUpdate)[0].source.connection_account_id)
        self.assertEqual("189.12", self.kinds(QuoteUpdate)[0].data.bid)
        self.assertIsNone(self.error)

    async def test_a_subscription_can_name_the_paper_account_for_quotes(self) -> None:
        await self.run_stream(self.stream(Subscription.quotes(["AAPL"], accounts=["ca_paper"])))
        socket = await self.greet()

        self.assertEqual({"op": "subscribe", "id": "s1", "channels": ["quotes"], "symbols": ["AAPL"], "accounts": ["ca_paper"]}, socket.sent[0])

    async def test_a_market_session_can_subscribe_to_sources_only(self) -> None:
        await self.run_stream(self.stream(Subscription.quotes(["AAPL"], sources=["massive"])))
        socket = await self.greet()
        socket.push({"type": "subscribed", "id": "s1", "subscription_id": "sub_1"})
        socket.push(quote(bid="189.12"))
        await self.clock.settle()

        self.assertEqual({"op": "subscribe", "id": "s1", "channels": ["quotes"], "symbols": ["AAPL"], "sources": ["massive"]}, socket.sent[0])
        self.assertNotIn("accounts", socket.sent[0])
        self.assertEqual("189.12", self.kinds(QuoteUpdate)[0].data.bid)
        self.assertIsNone(self.error)

    async def test_a_stream_can_subscribe_to_sources_while_it_runs(self) -> None:
        stream = self.stream()
        await self.run_stream(stream)
        socket = await self.greet()

        made = await stream.subscribe(channel="quotes", symbols=["MSFT"], sources=["traderspost"])
        await self.clock.settle()

        self.assertEqual(Subscription.quotes(["MSFT"], sources=["traderspost"]), made)
        self.assertEqual({"op": "subscribe", "id": "s2", "channels": ["quotes"], "symbols": ["MSFT"], "sources": ["traderspost"]}, socket.sent[-1])

    async def test_a_trading_stream_on_a_session_with_no_trading_endpoint_fails_clearly_without_connecting(self) -> None:
        gateway = FakeGateway(self.clock, endpoint="market")
        stream = Stream("trading", Subscription.trading(), open_session=gateway.open_session, connect=gateway.connect, clock=self.clock)
        self.addAsyncCleanup(stream.close)

        with self.assertRaises(StreamFatalError) as raised:
            await asyncio.wait_for(stream.__anext__(), 5)

        self.assertEqual(4403, raised.exception.close_code)
        self.assertIn("no trading endpoint", str(raised.exception))
        self.assertIn("stream:trading", str(raised.exception))
        self.assertIn("REST polling", str(raised.exception))
        self.assertNotIn("cannot", str(raised.exception))
        self.assertNotIn("empty", str(raised.exception))
        self.assertNotIn("ticket-", str(raised.exception))
        self.assertEqual([], gateway.connects)
        self.assertEqual(1, gateway.sessions)  # fatal: no retry

    async def test_max_connects_gives_up(self) -> None:
        self.gateway.refuse.extend([HandshakeError(503, 1.0), HandshakeError(503, 1.0)])
        task = await self.run_stream(self.stream(max_connects=2))
        await self.clock.advance(10)
        await task

        self.assertIsInstance(self.error, StreamClosedError)

    async def test_without_the_websockets_library_it_says_what_to_install(self) -> None:
        blocked = {"websockets": None, "websockets.asyncio": None, "websockets.asyncio.client": None, "websockets.exceptions": None}

        with mock.patch.dict(sys.modules, blocked), self.assertRaises(ConfigurationError) as raised:
            await websockets_connect()("ws://127.0.0.1:1", "traderspost.v1", "t")

        self.assertIn('pip install "traderspost[streaming]"', str(raised.exception))
        self.assertNotIn("ws://", str(raised.exception))

    def test_an_unknown_endpoint_is_refused(self) -> None:
        with self.assertRaises(ConfigurationError):
            Stream("other", Subscription.quotes(["AAPL"]), open_session=self.gateway.open_session)  # type: ignore[arg-type]


class ClientWiringTest(unittest.IsolatedAsyncioTestCase):
    async def test_the_async_client_opens_a_session_over_http_for_every_connection(self) -> None:
        from test_client import Server

        clock = FakeClock()
        gateway = FakeGateway(clock)
        session = (await gateway.open_session()).model_dump(mode="json")
        server = Server(lambda path, attempt: (201, {}, session))
        self.addCleanup(server.close)
        opened: List[FakeSocket] = []

        async def connect(url: str, subprotocol: str, ticket: str) -> FakeSocket:
            socket = FakeSocket()
            socket.push(gateway.hello())
            opened.append(socket)

            return socket

        async with AsyncClient("t0ken", base_url=server.url) as client:
            async with client.stream("market", Subscription.quotes(["AAPL"]), connect=connect) as stream:  # type: ignore[arg-type]
                message = await stream.__anext__()

        self.assertIsInstance(message, Hello)
        self.assertEqual("/v1/streaming/sessions", server.seen[0]["path"])
        self.assertEqual(b"{}", server.seen[0]["body"])


class SyncStreamTest(unittest.TestCase):
    def test_a_for_loop_reads_the_messages_and_close_stops_the_thread(self) -> None:
        clock = FakeClock()
        gateway = FakeGateway(clock)
        opened: List[FakeSocket] = []

        async def connect(url: str, subprotocol: str, ticket: str) -> FakeSocket:
            socket = FakeSocket()
            socket.push(gateway.hello())
            socket.push(quote())
            opened.append(socket)

            return socket

        def build(loop: "asyncio.AbstractEventLoop") -> Stream:
            return Stream("market", Subscription.quotes(["AAPL"]), open_session=gateway.open_session, connect=connect)  # type: ignore[arg-type]

        before = threading.active_count()

        with SyncStream(build) as stream:
            kinds = []

            for message in stream:
                kinds.append(type(message).__name__)

                if len(kinds) == 2:
                    break

        self.assertEqual(["Hello", "QuoteUpdate"], kinds)
        self.assertEqual("AAPL", json.loads(json.dumps(opened[0].sent[0]))["symbols"][0])
        self.assertEqual(before, threading.active_count())


class WebsocketsTest(unittest.IsolatedAsyncioTestCase):
    async def test_the_default_connection_offers_the_subprotocol_and_a_bearer_ticket(self) -> None:
        try:
            from websockets.asyncio.server import serve
        except ImportError:
            self.skipTest("websockets is not installed")

        seen: List[Any] = []

        async def handler(connection: Any) -> None:
            seen.append((connection.subprotocol, connection.request.headers.get("Authorization")))
            clock = FakeClock()
            await connection.send(json.dumps(FakeGateway(clock).hello()))
            command = json.loads(await connection.recv())
            seen.append(command["op"])
            await connection.send(json.dumps(quote()))
            await connection.close(4410)

        async with serve(handler, "127.0.0.1", 0, subprotocols=["traderspost.v1"]) as server:  # type: ignore[list-item]
            port = server.sockets[0].getsockname()[1]
            gateway = FakeGateway(FakeClock())

            async def session() -> Any:
                result = await gateway.open_session()
                result.endpoints.market.url = f"ws://127.0.0.1:{port}"  # type: ignore[union-attr]

                return result

            stream = Stream("market", Subscription.quotes(["AAPL"]), open_session=session)
            kinds = [type(message).__name__ async for message in stream]

        self.assertEqual([("traderspost.v1", "Bearer ticket-1"), "subscribe"], seen)
        self.assertEqual(["Hello", "QuoteUpdate"], kinds)
        self.assertEqual(4410, stream.close_code)


class ConnectorTest(unittest.IsolatedAsyncioTestCase):
    async def test_the_default_connector_passes_its_ssl_context_and_never_the_library_keepalive(self) -> None:
        import ssl

        try:
            import websockets.asyncio.client  # noqa: F401
        except ImportError:
            self.skipTest("websockets is not installed")

        captured: dict = {}

        async def fake_open(url: str, **options: Any) -> Any:
            captured.update(options, url=url)
            raise RuntimeError("stop here")

        context = ssl.create_default_context()

        with mock.patch("websockets.asyncio.client.connect", fake_open):
            with self.assertRaises(RuntimeError):
                await websockets_connect(ssl=context)("wss://relay.test/stream/market", "traderspost.v1", "tkt")

        self.assertIs(context, captured["ssl"])
        self.assertIsNone(captured["ping_interval"])
        self.assertEqual({"Authorization": "Bearer tkt"}, captured["additional_headers"])


@unittest.skipUnless(WEBSOCKETS, "websockets is not installed")
@unittest.skipUnless(OPENSSL, "needs the openssl command line to make a certificate authority")
class SecureConnectorTest(unittest.IsolatedAsyncioTestCase):
    """The default connector on a real ``wss://`` server whose certificate a throwaway CA signed."""

    async def asyncSetUp(self) -> None:
        tolerate_refused_handshakes(asyncio.get_running_loop())
        self.authority = Authority()
        self.addCleanup(self.authority.close)
        self.protocol = FakeGateway(FakeClock()).hello()

        async def handler(connection: Any) -> None:
            await connection.send(json.dumps(self.protocol))
            await connection.wait_closed()

        from websockets.asyncio.server import serve

        server = await serve(handler, "127.0.0.1", 0, ssl=self.authority.server_context(), subprotocols=["traderspost.v1"])  # type: ignore[list-item]
        self.addAsyncCleanup(self.stop, server)
        self.url = f"wss://127.0.0.1:{server.sockets[0].getsockname()[1]}/stream/market"

    @staticmethod
    async def stop(server: Any) -> None:
        server.close()
        await server.wait_closed()

    async def hello_over(self, connect: Any) -> str:
        socket = await connect(self.url, "traderspost.v1", "ticket-1")

        try:
            return str(json.loads(await socket.recv())["type"])
        finally:
            await socket.close()

    async def test_wss_is_trusted_through_ssl_cert_file(self) -> None:
        with mock.patch.dict("os.environ", {"SSL_CERT_FILE": str(self.authority.ca_file)}):
            self.assertEqual("hello", await self.hello_over(websockets_connect()))

    async def test_wss_is_trusted_through_an_ssl_context(self) -> None:
        self.assertEqual("hello", await self.hello_over(websockets_connect(ssl=self.authority.client_context())))

    async def test_wss_with_an_untrusted_authority_is_refused_by_the_certificate_check(self) -> None:
        with mock.patch.dict("os.environ", {"SSL_CERT_FILE": str(self.authority.ca_file.with_name("none.pem"))}):
            with self.assertRaises(ssl.SSLCertVerificationError):
                await self.hello_over(websockets_connect())

    async def test_a_stream_on_wss_connects_and_an_untrusted_authority_ends_it_with_a_typed_error_and_no_retry(self) -> None:
        gateway = FakeGateway(FakeClock())

        async def session() -> Any:
            result = await gateway.open_session()
            result.endpoints.market.url = self.url  # type: ignore[union-attr]

            return result

        other = Authority()
        self.addCleanup(other.close)
        kinds: List[str] = []
        stream = Stream("market", Subscription.quotes(["AAPL"]), open_session=session, connect=websockets_connect(ssl=self.authority.client_context()))

        async with stream:
            kinds.append(type(await stream.__anext__()).__name__)

        self.assertEqual(["Hello"], kinds)

        untrusted = Stream("market", Subscription.quotes(["AAPL"]), open_session=session, connect=websockets_connect(ssl=other.client_context()))

        with self.assertRaises(StreamFatalError) as caught:
            async with untrusted:
                async for _ in untrusted:
                    pass

        self.assertIn("certificate", str(caught.exception))
        self.assertIn("SSL_CERT_FILE", str(caught.exception))
        self.assertEqual(2, gateway.sessions)  # one for the trusted stream, one attempt for the untrusted one: no retry


@unittest.skipUnless(WEBSOCKETS, "websockets is not installed")
class HandshakeFailureTest(unittest.IsolatedAsyncioTestCase):
    async def test_a_connection_closed_before_the_upgrade_answer_is_a_closed_socket_not_a_raw_websockets_error(self) -> None:
        accepted: List[int] = []

        async def close_at_once(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
            accepted.append(1)
            writer.close()

        server = await asyncio.start_server(close_at_once, "127.0.0.1", 0)
        self.addAsyncCleanup(self.stop, server)
        port = server.sockets[0].getsockname()[1]

        with self.assertRaises(SocketClosed):
            await websockets_connect()(f"ws://127.0.0.1:{port}/stream/market", "traderspost.v1", "ticket-1")

        self.assertEqual([1], accepted)

    @staticmethod
    async def stop(server: Any) -> None:
        server.close()
        await server.wait_closed()

    async def test_a_stream_reconnects_after_a_connect_that_ended_before_the_answer_and_a_forbidden_handshake_stays_fatal(self) -> None:
        clock = FakeClock()
        gateway = FakeGateway(clock)
        gateway.refuse.append(SocketClosed(1006, "InvalidMessage"))
        stream = Stream("market", Subscription.quotes(["AAPL"]), open_session=gateway.open_session, connect=gateway.connect, clock=clock, random=random.Random(1))
        seen: List[Message] = []

        async def read() -> None:
            async for message in stream:
                seen.append(message)

        task = asyncio.create_task(read())
        self.addAsyncCleanup(stream.close)
        await clock.settle()
        await clock.advance(5)
        self.assertEqual(2, len(gateway.connects))
        self.assertIsNone([m for m in seen if isinstance(m, Reconnecting)][0].close_code)
        self.assertIn("closed before", [m for m in seen if isinstance(m, Reconnecting)][0].cause)
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)


class RealFramesTest(unittest.IsolatedAsyncioTestCase):
    """Frames the real gateway sent (``tests/real_frames.json``) read as their typed messages, by themselves and through a stream."""

    def test_every_real_frame_reads_as_its_typed_message_with_the_facts_every_sdk_asserts(self) -> None:
        for entry in shared_frames():
            self.assertEqual(entry["expect"], facts_of(parse_message(entry["frame"])), entry["name"])

    def test_an_order_carries_the_typed_order_event_and_fill(self) -> None:
        filled = parse_message(real_frame("order", "filled"))
        assert isinstance(filled, OrderUpdate)

        self.assertEqual(OrderEvent.FILLED, filled.event)
        self.assertEqual("BTC-USD", filled.data.symbol)
        self.assertEqual("filled", filled.data.status)
        self.assertEqual("0.001", filled.data.filled_quantity)
        self.assertEqual("46548", filled.data.average_fill_price)
        assert filled.fill is not None
        self.assertEqual(("0.001", "46548"), (filled.fill.quantity, filled.fill.price))
        self.assertEqual([OrderEvent.CREATED, OrderEvent.UPDATED, OrderEvent.REPLACED, OrderEvent.CANCELED], [
            m.event for m in (parse_message(real_frame("order", e)) for e in ("created", "updated", "replaced", "canceled")) if isinstance(m, OrderUpdate)
        ])
        self.assertIsNone(parse_message(real_frame("order", "created")).fill)  # type: ignore[union-attr]

    def test_a_position_is_a_change_with_closed_and_a_nullable_entry_price(self) -> None:
        change = parse_message(real_frame("position"))
        assert isinstance(change, PositionUpdate)

        self.assertEqual(("BTC-USD", "long", False), (change.data.symbol, change.data.side, change.data.closed))
        self.assertIsNone(change.data.average_entry_price)

    def test_snapshots_hold_typed_orders_or_positions_in_data(self) -> None:
        orders = parse_message(real_frame("snapshot", "orders"))
        positions = parse_message(real_frame("snapshot", "positions"))
        assert isinstance(orders, Snapshot) and isinstance(positions, Snapshot)

        self.assertIsInstance(orders.data[0], StreamOrder)
        self.assertIsInstance(positions.data[0], StreamPosition)
        self.assertEqual("46533.561", positions.data[0].average_entry_price)  # type: ignore[union-attr]

    async def test_a_stream_yields_each_real_frame_typed(self) -> None:
        clock = FakeClock()
        gateway = FakeGateway(clock)
        stream = Stream("market", Subscription.quotes(["AAPL"]), open_session=gateway.open_session, connect=gateway.connect, clock=clock)
        received: List[Message] = []

        async def read() -> None:
            async for message in stream:
                received.append(message)

        task = asyncio.create_task(read())
        await clock.settle()
        entries = shared_frames()

        for entry in entries:
            gateway.sockets[0].push(entry["frame"])

        await clock.settle()
        await stream.close()
        await asyncio.gather(task, return_exceptions=True)
        wire = [m for m in received if not isinstance(m, (Reconnecting, Unknown))]

        self.assertEqual([entry["expect"] for entry in entries], [facts_of(m) for m in wire])


def facts_of(message: Any) -> Dict[str, Any]:
    """What a typed message says, in the words of the shared expectations (the wire's names, the same list in every SDK)."""
    if isinstance(message, Hello):
        return {"type": "hello", "heartbeat_interval_ms": message.heartbeat_interval_ms, "accounts": len(message.accounts)}
    if isinstance(message, Subscribed):
        return {"type": "subscribed", "subscription_id": message.subscription_id}
    if isinstance(message, Snapshot):
        return {
            "type": "snapshot", "stream": message.stream, "seq": message.seq, "reason": message.reason, "part": message.part, "parts": message.parts,
            "items": len(message.data), "symbol": message.data[0].symbol,
        }
    if isinstance(message, OrderUpdate):
        return {
            "type": "order", "event": message.event, "seq": message.seq, "id": message.data.id, "status": message.data.status, "symbol": message.data.symbol,
            "quantity": message.data.quantity, "filled_quantity": message.data.filled_quantity, "fill_price": message.fill.price if message.fill else None,
        }
    if isinstance(message, PositionUpdate):
        return {
            "type": "position", "seq": message.seq, "symbol": message.data.symbol, "side": message.data.side, "closed": message.data.closed,
            "quantity": message.data.quantity, "average_entry_price": message.data.average_entry_price,
        }
    if isinstance(message, QuoteUpdate):
        return {"type": "quote", "symbol": message.data.symbol, "bid": message.data.bid, "ask": message.data.ask, "broker_slug": message.source.broker_slug}
    if isinstance(message, AccountStatus):
        return {"type": "account.status", "state": message.state, "channel": message.channel}
    if isinstance(message, ErrorMessage):
        return {"type": "error", "code": message.code, "message": message.message}

    raise AssertionError(f"a real frame was read as {type(message).__name__}")


if __name__ == "__main__":
    unittest.main()
