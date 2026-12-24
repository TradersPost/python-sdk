import asyncio
import base64
import email.utils
import hashlib
import importlib.util
import json
import os
import socket
import ssl
import subprocess
import random
import sys
import threading
import time
import unittest
from decimal import Decimal
from typing import Any, Dict, List, Optional, Sequence, Tuple
from unittest import mock

from fakes import FakeClock, FakeGateway, FakeSocket, order, quote, real_frame, shared_frames
from tls import OPENSSL, Authority, tolerate_refused_handshakes

from traderspost import APIConnectionError, ApiError, AsyncClient, AuthenticationError, Client, ConfigurationError, InvalidArgumentError, RateLimitError, ServerError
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


def _access(account: str, **details: Any) -> Dict[str, Any]:
    connection_account_id, _, mode = account.partition("/")

    return {"connection_account_id": connection_account_id, "mode": mode or "live", **details}


def _filters(socket: FakeSocket) -> Dict[str, Any]:
    return {command["id"]: {key: command[key] for key in ("accounts", "sources") if key in command} for command in socket.ops("subscribe")}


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

    async def test_a_subscription_withdrawn_while_the_others_are_sent_after_hello_is_not_sent(self) -> None:
        dropped = Subscription.quotes("TSLA")
        stream = self.stream(Subscription.quotes("AAPL"), dropped)
        await self.run_stream(stream)
        socket = self.gateway.sockets[0]
        send = socket.send

        async def send_and_withdraw(data: str) -> None:
            await send(data)

            if '"subscribe"' in data:
                await stream.unsubscribe(dropped)

        socket.send = send_and_withdraw  # type: ignore[method-assign]
        await self.greet()

        self.assertEqual([["AAPL"]], [command["symbols"] for command in socket.sent if command["op"] == "subscribe"])

    async def listed(self, index: int, *accounts: str) -> FakeSocket:
        """``hello`` on the socket, listing the accounts (``id`` or ``id/mode``)."""
        await self.clock.settle()
        socket = self.gateway.sockets[index]
        socket.push({**self.gateway.hello(), "accounts": [_access(account, broker_slug="paper", platform_broker_slug="paper", channels=["orders"]) for account in accounts]})
        await self.clock.settle()

        return socket

    async def change(self, socket: FakeSocket, removed: Sequence[str] = (), added: Sequence[str] = ()) -> None:
        socket.push({
            "type": "access.changed",
            "removed": [_access(account, reason="revoked") for account in removed],
            "added": [_access(account, broker_slug="paper", platform_broker_slug="paper", channels=["orders"]) for account in added],
            "grant_version": 2,
        })
        await self.clock.settle()

    async def reconnect(self, socket: FakeSocket, index: int, *accounts: str) -> Dict[str, Any]:
        """Drops the socket and answers what the next one was sent, by command id: its ``accounts`` and ``sources``."""
        socket.end(1001)
        await self.clock.advance(60)

        return _filters(await self.listed(index, *accounts))

    async def test_a_removed_account_is_not_sent_again_and_the_callers_subscription_is_not_changed(self) -> None:
        named = Subscription.trading(accounts=["kept", "gone"])
        sourced = Subscription.of("quotes", symbols=["AAPL"], accounts=["gone"], sources=["massive"])
        stream = self.stream(named, Subscription.trading(), sourced, Subscription.trading(accounts=["gone"]), Subscription.quotes("SPY", accounts=["kept"]))
        await self.run_stream(stream)
        socket = await self.listed(0, "kept", "gone")
        await self.change(socket, removed=["gone"])
        await self.change(socket, added=["gone"])

        self.assertEqual(
            {"s1": {"accounts": ["kept"]}, "s2": {}, "s3": {"sources": ["massive"]}, "s5": {"accounts": ["kept"]}},
            await self.reconnect(socket, 1, "kept", "gone"),
        )
        self.assertEqual(("kept", "gone"), named.accounts)

        await stream.unsubscribe(named)  # the object the caller holds still names the subscription
        self.assertNotIn("s1", await self.reconnect(self.gateway.sockets[1], 2, "kept", "gone"))

    async def test_an_account_still_listed_in_another_mode_stays(self) -> None:
        await self.run_stream(self.stream(Subscription.trading(accounts=["both"])))
        socket = await self.listed(0, "both/live", "both/paper")
        await self.change(socket, removed=["both/paper"])

        self.assertEqual({"s1": {"accounts": ["both"]}}, await self.reconnect(socket, 1, "both/live"))

    async def test_an_account_removed_while_disconnected_is_left_out_at_hello(self) -> None:
        await self.run_stream(self.stream(Subscription.trading(accounts=["kept", "gone", "stranger"]), Subscription.trading(accounts=["gone"])))
        socket = await self.listed(0, "kept", "gone")

        # One that would be left with nothing is sent as it was, once, so that the refusal says why, and is then given up.
        self.assertEqual({"s1": {"accounts": ["kept", "stranger"]}, "s2": {"accounts": ["gone"]}}, await self.reconnect(socket, 1, "kept"))
        self.assertEqual({"s1": {"accounts": ["kept", "stranger"]}}, await self.reconnect(self.gateway.sockets[1], 2, "kept", "gone"))

    async def test_the_refusal_of_the_only_subscription_that_lost_its_account_still_ends_the_stream(self) -> None:
        await self.run_stream(self.stream(Subscription.trading(accounts=["gone"])))
        socket = await self.listed(0, "gone")
        await self.reconnect(socket, 1)
        self.gateway.sockets[1].push({"type": "error", "id": "s1", "code": "not_found", "message": "unknown account"})
        await self.clock.settle()

        self.assertIsInstance(self.error, StreamSubscriptionRefusedError)

    async def test_a_subscribe_that_reached_the_gateway_after_the_change_is_sent_once_more_narrowed(self) -> None:
        await self.run_stream(self.stream(Subscription.trading(accounts=["kept", "gone"]), Subscription.trading(accounts=["gone"])))
        socket = await self.listed(0, "kept", "gone")
        await self.change(socket, removed=["gone"])

        for command_id in ("s1", "s2"):
            socket.push({"type": "error", "id": command_id, "code": "not_found", "message": "unknown account"})

        await self.clock.settle()

        self.assertIsNone(self.error)
        self.assertEqual([], self.kinds(ErrorMessage))
        self.assertEqual([["kept", "gone"], ["gone"], ["kept"]], [command["accounts"] for command in socket.ops("subscribe")])

    async def test_it_connects_with_the_subprotocol_and_the_ticket_waits_for_hello_then_subscribes(self) -> None:
        await self.run_stream(self.stream())
        await self.clock.settle()

        self.assertEqual([("wss://stream.test/market", "traderspost.v1", "ticket-1")], self.gateway.connects)
        self.assertEqual([], self.gateway.sockets[0].sent)

        socket = await self.greet()

        self.assertIsInstance(self.messages[0], Hello)
        self.assertEqual({"op": "subscribe", "id": "s1", "channels": ["quotes"], "symbols": ["AAPL", "BTC-USD"]}, socket.sent[0])

    async def test_a_command_sent_on_a_connection_that_just_ended_is_not_the_callers_error(self) -> None:
        first = Subscription.quotes(["AAPL"])
        stream = self.stream(first)
        await self.run_stream(stream)
        socket = await self.greet()
        socket.push({"type": "subscribed", "ts": self.clock.iso(0), "id": "s1", "subscription_id": "sub_1", "channels": ["quotes"]})
        await self.clock.settle()

        async def gone(data: str) -> None:
            raise SocketClosed(1006)

        socket.send = gone  # type: ignore[method-assign]
        await stream.subscribe(Subscription.quotes(["MSFT"]))
        await stream.resync(first)
        await stream.unsubscribe(first)

        socket.end(1006)
        await self.clock.advance(5)
        second = await self.greet(1)

        self.assertEqual([["MSFT"]], [command["symbols"] for command in second.ops("subscribe")])
        self.assertIsNone(self.error)

    async def test_a_socket_that_ends_while_the_subscriptions_are_sent_reconnects(self) -> None:
        await self.run_stream(self.stream())
        await self.clock.settle()
        socket = self.gateway.sockets[0]

        async def gone(data: str) -> None:
            raise SocketClosed(1006)

        socket.send = gone  # type: ignore[method-assign]
        socket.push(self.gateway.hello())
        socket.end(1006)
        await self.clock.advance(5)

        self.assertIsNone(self.error)
        self.assertEqual(2, len(self.gateway.sockets))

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

    async def test_silence_is_found_on_time_when_the_pings_are_further_apart(self) -> None:
        await self.run_stream(self.stream(ping_interval=100.0, silence_timeout=30.0))
        socket = await self.greet()

        await self.clock.advance(29)
        self.assertEqual([], self.kinds(Reconnecting))

        await self.clock.advance(1.1)
        self.assertEqual("silence", self.kinds(Reconnecting)[0].cause)
        self.assertEqual([], socket.ops("ping"))

    async def test_an_expiry_that_is_missing_unreadable_or_not_ahead_schedules_no_renewal(self) -> None:
        await self.run_stream(self.stream())
        await self.clock.settle()
        socket = self.gateway.sockets[0]
        hello = self.gateway.hello()
        expiries = (None, "", "soon", 5, self.clock.iso(-60), self.clock.iso(0))

        for number, expires_at in enumerate(expiries):
            with self.subTest(expires_at=expires_at):
                message = hello if number == 0 else {"type": "reauthorized", "id": "r1"}
                socket.push({**message, "expires_at": expires_at})
                await self.idle(socket, 120)
                self.assertEqual(1, self.gateway.sessions)

        self.assertEqual(1, len(socket.ops("subscribe")))  # the hello was read for what else it says

        del hello["expires_at"]
        socket.push(hello)
        await self.idle(socket, 120)
        self.assertEqual(1, self.gateway.sessions)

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

    async def test_silence_after_a_slow_consumer_is_found_on_time_with_far_apart_pings(self) -> None:
        stream = self.stream(queue_size=1, ping_interval=1000.0, silence_timeout=30.0)
        await stream.start()
        socket = await self.greet()
        socket.push(order(1))
        socket.push(order(2))
        await self.clock.advance(120)

        for _ in range(3):
            await stream.__anext__()

        await self.clock.settle()
        await self.clock.advance(61)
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

    async def test_a_subscribe_while_the_ending_stream_closes_its_socket_is_refused(self) -> None:
        endings = {
            "refused": lambda socket: socket.push(self.refusal("s1")),
            "4400": lambda socket: socket.end(4400),
            "4403": lambda socket: socket.end(4403),
            "4409": lambda socket: socket.end(4409),
        }

        for name, end in endings.items():
            with self.subTest(ending=name):
                self.setUp()
                stream = self.stream()
                task = await self.run_stream(stream)
                socket = await self.greet()
                closing, release = asyncio.Event(), asyncio.Event()

                async def close(code: int = 1000, began: asyncio.Event = closing, let_go: asyncio.Event = release) -> None:
                    began.set()
                    await let_go.wait()

                socket.close = close  # type: ignore[method-assign]
                end(socket)
                await self.clock.settle()
                self.assertTrue(closing.is_set())
                self.assertFalse(self.finished)

                with self.assertRaises(InvalidArgumentError):
                    await stream.subscribe(Subscription.quotes(["MSFT"]))

                release.set()
                await task
                self.assertIsInstance(self.error, {"refused": StreamSubscriptionRefusedError, "4409": StreamReplacedError}.get(name, StreamFatalError))

    async def test_a_subscribe_while_a_full_queue_holds_back_the_last_refusal_is_refused(self) -> None:
        stream = self.stream(queue_size=1)
        await stream.start()
        socket = await self.greet()  # nothing is read: ``hello`` fills the queue, and the refusal waits behind it
        socket.push(self.refusal("s1"))
        await self.clock.settle()

        with self.assertRaises(InvalidArgumentError):
            await stream.subscribe(Subscription.quotes(["MSFT"]))

    async def test_an_attempt_that_is_slow_and_never_says_hello_does_not_reset_the_attempt_count(self) -> None:
        async def slow_and_failing() -> Any:
            await self.clock.sleep(40)
            raise ServerError("down", status=500)

        stream = Stream("market", Subscription.quotes(["AAPL"]), open_session=slow_and_failing, connect=self.gateway.connect, clock=self.clock, random=random.Random(1), max_connects=3)
        self.addAsyncCleanup(stream.close)
        await self.run_stream(stream)
        await self.clock.advance(300)

        self.assertIsInstance(self.error, StreamClosedError)
        self.assertEqual([1, 2], [message.attempt for message in self.kinds(Reconnecting)])

    async def test_4410_reconnects_while_something_is_subscribed(self) -> None:
        await self.run_stream(self.stream())
        (await self.greet()).end(4410)
        await self.clock.advance(10)

        self.assertFalse(self.finished)
        self.assertEqual(2, len(self.gateway.connects))

    async def test_4410_with_nothing_subscribed_ends_the_stream_and_a_later_subscribe_is_refused(self) -> None:
        stream = self.stream()
        await self.run_stream(stream)
        socket = await self.greet()
        await stream.unsubscribe(stream._subscriptions[0][1])
        socket.end(4410)
        await self.clock.advance(120)

        self.assertTrue(self.finished)
        self.assertIsNone(self.error)
        self.assertEqual(1, len(self.gateway.connects))

        with self.assertRaises(InvalidArgumentError):
            await stream.subscribe(Subscription.quotes(["MSFT"]))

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

    async def test_a_wait_asked_by_the_server_never_shortens_a_longer_back_off(self) -> None:
        await self.run_stream(self.stream())

        for index in range(3):
            (await self.greet(index)).end(1006)
            await self.clock.settle()
            await self.clock.advance(self.kinds(Reconnecting)[-1].delay + 0.01)

        socket = await self.greet(3)
        socket.push({"type": "goodbye", "ts": self.clock.iso(0), "reason": "going_away", "reconnect_after_ms": 1000})
        socket.end(4503)
        await self.clock.settle()

        self.assertGreaterEqual(self.kinds(Reconnecting)[-1].delay, 8.0)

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

    async def test_an_unreadable_session_is_asked_again_at_the_first_connect_a_reconnect_and_a_renewal(self) -> None:
        unreadable = ApiError("unreadable", status=201, code="unexpected_response")
        self.gateway.session_errors.append(unreadable)
        await self.run_stream(self.stream())
        await self.clock.advance(5)
        socket = await self.greet(expires_in=200.0)
        self.assertIsNone(self.error)
        self.assertIs(unreadable, self.kinds(Reconnecting)[0].error)

        self.gateway.session_errors.append(unreadable)
        await self.idle(socket, 110)
        self.assertEqual([], socket.ops("reauthorize"))
        await self.idle(socket, 30)
        self.assertEqual(1, len(socket.ops("reauthorize")))

        self.gateway.session_errors.append(unreadable)
        socket.end(1006)
        await self.clock.advance(10)
        self.assertIsNone(self.error)
        self.assertEqual(2, len(self.gateway.sockets))

    async def test_a_session_request_answered_408_is_asked_again_at_the_first_connect_a_renewal_and_a_reconnect(self) -> None:
        timed_out = ApiError("request timeout", status=408)
        self.gateway.session_errors.append(timed_out)
        await self.run_stream(self.stream())
        await self.clock.advance(5)
        socket = await self.greet(expires_in=200.0)
        self.assertIsNone(self.error)
        self.assertIs(timed_out, self.kinds(Reconnecting)[0].error)

        self.gateway.session_errors.append(timed_out)
        await self.idle(socket, 140)
        self.assertEqual(1, len(socket.ops("reauthorize")))

        self.gateway.session_errors.append(timed_out)
        socket.end(1006)
        await self.clock.advance(10)
        self.assertIsNone(self.error)
        self.assertEqual(2, len(self.gateway.sockets))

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

    async def test_a_fatal_refused_handshake_names_its_http_status(self) -> None:
        for statuses in ([401, 401], [403], [404]):
            with self.subTest(statuses=statuses):
                self.setUp()
                self.gateway.refuse.extend(HandshakeError(status) for status in statuses)
                await self.run_stream(self.stream())
                await self.clock.advance(20)

                assert isinstance(self.error, StreamFatalError), self.error
                self.assertEqual(statuses[-1], self.error.status)

    async def test_a_message_nested_deeper_than_the_parser_goes_is_unknown_and_the_stream_stays(self) -> None:
        await self.run_stream(self.stream())
        socket = await self.greet()
        socket.push_raw("[" * 200_000 + "]" * 200_000)
        socket.push(quote())
        await self.clock.settle()

        self.assertIsNone(self.error)
        self.assertEqual(1, len(self.kinds(QuoteUpdate)))

    async def test_the_reconnecting_notice_after_a_401_handshake_carries_the_authentication_error(self) -> None:
        self.gateway.refuse.append(HandshakeError(401, retry_after=9.0))
        await self.run_stream(self.stream())
        await self.clock.settle()

        notice = self.kinds(Reconnecting)[0]
        self.assertIsInstance(notice.error, AuthenticationError)
        self.assertEqual((401, 9.0), (notice.error.status, notice.error.retry_after))
        self.assertGreaterEqual(notice.delay, 9.0)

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

        # The refused address is not repeated: it may hold a password.
        for bad in ("wss://user:s3cret@relay", "user:s3cret@relay"):
            with self.assertRaises(ConfigurationError) as refused:
                gateway_base(bad)

            self.assertNotIn("s3cret", str(refused.exception))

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


class SessionSizeTest(unittest.TestCase):
    """A session answer is small: one that is not is cut off instead of being read into memory whole."""

    def test_a_session_answer_over_the_cap_is_refused_and_other_answers_are_not_capped(self) -> None:
        from test_client import Server
        huge = {"data": [], "pagination": {"limit": 1, "has_more": False, "next_cursor": None}, "padding": "x" * (2 << 20)}
        server = Server(lambda path, attempt: (201 if path.endswith("/sessions") else 200, {}, huge))
        self.addCleanup(server.close)

        async def open_async() -> None:
            async with AsyncClient("t0ken", base_url=server.url) as client:
                await client.streaming.open()

        def open_sync() -> None:
            Client("t0ken", base_url=server.url).streaming.open()

        calls = [open_sync] + ([lambda: asyncio.run(open_async())] if importlib.util.find_spec("httpx") else [])

        for call in calls:
            with self.assertRaises(APIConnectionError) as raised:
                call()
            self.assertIn("larger than 1048576 bytes", str(raised.exception))
            self.assertEqual((False, True), (raised.exception.retryable, raised.exception.outcome_unknown))

        self.assertEqual([], Client("t0ken", base_url=server.url).strategies.list().data)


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


class LimitedSocket(FakeSocket):
    """A socket that takes commands as the gateway does (``stream-core`` ``hub/limits.ts``): 20 at once, then 10 a second; a refused one
    is answered with ``limit_exceeded``, 50 refused in a row close it with 4429. Pings are not counted. A ``subscribe`` is answered."""

    def __init__(self, clock: FakeClock) -> None:
        super().__init__()
        self.clock = clock
        self.allowed, self.at = 20.0, clock.monotonic()
        self.refused: List[Dict[str, Any]] = []

    async def send(self, data: str) -> None:
        command = json.loads(data)
        self.sent.append(command)

        if command["op"] == "ping":
            return

        now = self.clock.monotonic()
        self.allowed, self.at = min(20.0, self.allowed + (now - self.at) * 10), now

        if self.allowed < 1:
            self.refused.append(command)
            self.push({"type": "error", "ts": self.clock.iso(0), "id": command["id"], "code": "limit_exceeded", "message": "Too many commands. Slow down."})

            if len(self.refused) >= 50:
                self.end(4429)

            return

        self.allowed -= 1

        if command["op"] == "subscribe":
            self.push({
                "type": "subscribed", "ts": self.clock.iso(0), "id": command["id"], "subscription_id": f"sub_{command['id']}",
                "channels": command["channels"], "symbols": command.get("symbols", []), "accounts": [],
            })


class LimitedGateway(FakeGateway):
    async def connect(self, url: str, subprotocol: str, ticket: str) -> LimitedSocket:
        self.connects.append((url, subprotocol, ticket))
        socket = LimitedSocket(self.clock)
        self.sockets.append(socket)

        return socket


class CommandPacingTest(unittest.IsolatedAsyncioTestCase):
    """A stream writes its commands no faster than the gateway takes them, without holding up what it reads."""

    def setUp(self) -> None:
        self.clock = FakeClock()
        self.gateway = LimitedGateway(self.clock)
        self.messages: List[Message] = []
        self.finished = False
        self.error: Optional[BaseException] = None

    stream = StreamTest.stream
    run_stream = StreamTest.run_stream
    cancel = staticmethod(StreamTest.cancel)
    greet = StreamTest.greet
    kinds = StreamTest.kinds

    def subscriptions(self, count: int) -> List[Subscription]:
        return [Subscription.quotes([f"S{number}"]) for number in range(count)]

    def written(self, index: int = 0, op: str = "subscribe") -> int:
        return len(self.gateway.sockets[index].ops(op))

    async def test_25_at_connect_and_again_at_reconnect_are_never_refused(self) -> None:
        stream = self.stream(*self.subscriptions(25))
        await self.run_stream(stream)

        for index in (0, 1):
            socket = await self.greet(index)
            self.assertEqual(15, self.written(index))  # the burst, at once
            await self.clock.advance(0.13)
            self.assertEqual(16, self.written(index))
            await self.clock.advance(2)
            self.assertEqual(25, self.written(index))
            self.assertEqual([], socket.refused)  # type: ignore[attr-defined]
            socket.end(1006)
            await self.clock.advance(10)

    async def test_100_are_written_in_about_11_seconds_and_messages_are_delivered_meanwhile(self) -> None:
        await self.run_stream(self.stream(*self.subscriptions(100)))
        socket = await self.greet()
        socket.push(quote("S0"))
        await self.clock.settle()

        self.assertEqual(15, self.written())
        self.assertEqual(1, len(self.kinds(QuoteUpdate)))
        await self.clock.advance(11)
        self.assertEqual(100, self.written())
        self.assertEqual([], socket.refused)  # type: ignore[attr-defined]

    async def test_18_withdrawn_at_once_are_all_unsubscribed_without_a_refusal(self) -> None:
        subscriptions = self.subscriptions(20)
        stream = self.stream(*subscriptions)
        await self.run_stream(stream)
        socket = await self.greet()
        await self.clock.advance(5)

        for subscription in subscriptions[:18]:
            await stream.unsubscribe(subscription)

        await self.clock.advance(5)
        self.assertEqual(18, self.written(op="unsubscribe"))
        self.assertEqual([], socket.refused)  # type: ignore[attr-defined]

    async def test_one_withdrawn_before_it_is_written_is_never_sent(self) -> None:
        subscriptions = self.subscriptions(20)
        stream = self.stream(*subscriptions)
        await self.run_stream(stream)
        await self.greet()
        await stream.unsubscribe(subscriptions[19])
        await self.clock.advance(5)

        self.assertEqual(19, self.written())
        self.assertEqual(0, self.written(op="unsubscribe"))

    async def test_close_does_not_wait_for_the_commands_that_wait(self) -> None:
        stream = self.stream(*self.subscriptions(100))
        task = await self.run_stream(stream)
        socket = await self.greet()

        await asyncio.wait_for(stream.close(), 5)
        await task
        await self.clock.advance(20)

        self.assertEqual(15, len(socket.ops("subscribe")))
        self.assertEqual(1000, socket.closed_with)

    async def test_a_reauthorize_goes_before_the_subscriptions_that_wait(self) -> None:
        await self.run_stream(self.stream(*self.subscriptions(100)))
        socket = await self.greet(expires_in=20.0)  # renewed after 10 seconds, when 95 are written
        await self.clock.advance(12)

        ops = [command["op"] for command in socket.sent if command["op"] != "ping"]
        self.assertLess(ops.index("reauthorize"), len(ops) - 4)
        self.assertEqual(100, self.written())
        self.assertEqual([], socket.refused)  # type: ignore[attr-defined]


class UnsendableCommandTest(unittest.IsolatedAsyncioTestCase):
    """A command that cannot be written is refused when it is made, and one that fails anyway ends the stream: it never just stops
    writing the subscriptions behind it."""

    setUp = CommandPacingTest.setUp
    cancel = staticmethod(StreamTest.cancel)
    stream = StreamTest.stream
    run_stream = StreamTest.run_stream
    greet = StreamTest.greet
    kinds = StreamTest.kinds
    subscriptions = CommandPacingTest.subscriptions

    def test_an_interval_that_is_not_an_int_is_refused(self) -> None:
        for interval in (Decimal(250), 250.0, "250", True):
            with self.subTest(interval=interval), self.assertRaises(InvalidArgumentError):
                Subscription.quotes("AAPL", min_interval_ms=interval)  # type: ignore[arg-type]

        self.assertEqual(250, Subscription.quotes("AAPL", min_interval_ms=250).min_interval_ms)

    async def test_an_unexpected_error_while_writing_ends_the_stream_with_it(self) -> None:
        subscriptions = self.subscriptions(25)
        command = Subscription.command

        def broken(subscription: Subscription, command_id: str) -> Dict[str, Any]:
            if subscription is subscriptions[broken_one]:
                raise TypeError("cannot be encoded")

            return command(subscription, command_id)

        for broken_one in (3, 16):  # written at once, and one that waits its turn
            with self.subTest(broken=broken_one), mock.patch.object(Subscription, "command", broken):
                self.setUp()
                await self.run_stream(self.stream(*subscriptions))
                await self.greet()
                await self.clock.advance(5)

                self.assertTrue(self.finished)
                self.assertIsInstance(self.error, TypeError)


class SyncCommandPacingTest(unittest.TestCase):
    """The blocking stream is the same one on a thread: it paces the same way."""

    def test_25_subscriptions_are_written_without_a_refusal(self) -> None:
        class Instant(FakeClock):
            async def sleep(self, seconds: float) -> None:
                if seconds < 1:  # the pacing: time passes at once; a ping, a renewal or a silence timer never fires
                    self.now += seconds
                    await asyncio.sleep(0)
                else:
                    await asyncio.Event().wait()

        clock = Instant()
        gateway = LimitedGateway(clock)
        opened: List[LimitedSocket] = []

        async def connect(url: str, subprotocol: str, ticket: str) -> LimitedSocket:
            socket = await gateway.connect(url, subprotocol, ticket)
            socket.push(gateway.hello())
            opened.append(socket)

            return socket

        def build(loop: "asyncio.AbstractEventLoop") -> Stream:
            subscriptions = [Subscription.quotes([f"S{number}"]) for number in range(25)]

            return Stream("market", subscriptions, open_session=gateway.open_session, connect=connect, clock=clock)  # type: ignore[arg-type]

        subscribed = 0

        with SyncStream(build) as stream:
            for message in stream:
                subscribed += type(message).__name__ == "Subscribed"

                if subscribed == 25:
                    break

        self.assertEqual(25, len(opened[0].ops("subscribe")))
        self.assertEqual([], opened[0].refused)


class OneStringIsOneNameTest(unittest.TestCase):
    def test_a_plain_string_is_not_split_into_letters(self) -> None:
        for made in (Subscription.quotes("AAPL"), Subscription.of("quotes", symbols="AAPL")):
            self.assertEqual(["AAPL"], made.command("s1")["symbols"])

        made = Subscription.of("quotes", symbols="AAPL", accounts="acc_1", sources="massive", asset_classes="stocks", events="order.filled")
        command = made.command("s1")
        self.assertEqual((["AAPL"], ["acc_1"], ["massive"], ["stocks"], ["order.filled"]),
                         tuple(command[field] for field in ("symbols", "accounts", "sources", "asset_classes", "events")))
        self.assertEqual(["stocks"], Subscription.trading(asset_classes="stocks", accounts="acc_1", events="order.filled").command("s2")["asset_classes"])
        self.assertEqual(["massive"], Subscription.quotes("AAPL", sources="massive").command("s3")["sources"])
        self.assertEqual(["AAPL"], Subscription(("quotes",), symbols="AAPL").command("s4")["symbols"])  # type: ignore[arg-type]

    def test_an_account_id_is_sent_in_lower_case_as_the_rest_calls_send_it(self) -> None:
        given = "ABCDEF00-0000-4000-8000-00000000000A"

        for made in (Subscription.trading(accounts=given), Subscription.quotes("AAPL", accounts=[given]), Subscription.of("orders", accounts=[given.replace("-", "")])):
            self.assertEqual([given.lower()], made.command("s1")["accounts"])

        self.assertEqual(["acc_1"], Subscription.trading(accounts="acc_1").command("s2")["accounts"])  # not a UUID: left as it is

    def test_what_is_not_a_name_is_refused(self) -> None:
        for field in ("symbols", "accounts", "sources", "asset_classes", "events"):
            for value in ("", " ", b"AAPL", [b"AAPL"], ["AAPL", ""], [1], 5):
                with self.subTest(field=field, value=value), self.assertRaises(InvalidArgumentError):
                    Subscription.of("orders", **{field: value})  # type: ignore[arg-type]


class ClosingDuringASessionRequestTest(unittest.TestCase):
    """Closing a blocking stream cuts the session request it waits for, and does not wait for a blocked token provider."""

    def test_the_request_in_flight_is_cut(self) -> None:
        listener = socket.create_server(("127.0.0.1", 0))
        self.addCleanup(listener.close)
        listener.settimeout(5)
        client = Client("t0ken", base_url=f"http://127.0.0.1:{listener.getsockname()[1]}")
        self.addCleanup(client.close)
        stream = client.stream("market", Subscription.quotes(["AAPL"]))
        reader = threading.Thread(target=lambda: list(stream), daemon=True)
        reader.start()
        connection, _ = listener.accept()
        self.addCleanup(connection.close)
        connection.settimeout(3)
        request = b""

        while not request.endswith(b"{}"):
            request += connection.recv(65536)

        self.assertIn(b"/streaming/sessions", request)
        stream.close()
        self.assertEqual(b"", connection.recv(65536))

    def test_a_blocked_token_provider_does_not_hold_the_process(self) -> None:
        script = """
import threading
from traderspost import Client
from traderspost.streaming import Subscription

asked = threading.Event()

def provider():
    asked.set()
    threading.Event().wait()

client = Client(token_provider=provider, base_url="https://api.invalid")
stream = client.stream("market", Subscription.quotes(["AAPL"]))
threading.Thread(target=lambda: list(stream), daemon=True).start()
assert asked.wait(60)
stream.close()
"""
        done = subprocess.run([sys.executable, "-c", script], timeout=120, capture_output=True, env={**os.environ, "PYTHONPATH": os.pathsep.join(sys.path)})
        self.assertEqual(0, done.returncode, done.stderr.decode())


class ClosingTheClientTest(unittest.IsolatedAsyncioTestCase):
    """``close`` closes what the client opened, its streams included."""

    def gateway(self) -> Tuple[Any, List[FakeSocket]]:
        from test_client import Server

        gateway = FakeGateway(FakeClock())
        session = gateway.make_session().model_dump(mode="json")
        server = Server(lambda path, attempt: (201, {}, session))
        self.addCleanup(server.close)
        opened: List[FakeSocket] = []

        async def connect(url: str, subprotocol: str, ticket: str) -> FakeSocket:
            socket = FakeSocket()
            socket.push(gateway.hello())
            opened.append(socket)

            return socket

        return (server.url, connect), opened

    def test_closing_the_client_ends_its_streams_and_their_threads(self) -> None:
        (url, connect), opened = self.gateway()
        before = set(threading.enumerate())

        with Client("t0ken", base_url=url) as client:
            stream = client.stream("market", Subscription.quotes(["AAPL"]), connect=connect)
            next(stream)

        self.assertEqual(1000, opened[0].closed_with)
        self.assertEqual([], list(stream))
        left = [thread for thread in threading.enumerate() if thread not in before and "process_request" not in thread.name]  # not the test server's

        for thread in left:
            thread.join(60)

        self.assertEqual([], [thread.name for thread in left if thread.is_alive()])

    def test_closing_the_client_ends_a_stream_nobody_kept_a_reference_to(self) -> None:
        (url, connect), opened = self.gateway()

        with Client("t0ken", base_url=url) as client:
            for _ in client.stream("market", Subscription.quotes(["AAPL"]), connect=connect):
                break

        self.assertEqual(1000, opened[0].closed_with)

    def test_a_closed_stream_is_not_kept_by_its_client(self) -> None:
        (url, connect), _ = self.gateway()

        with Client("t0ken", base_url=url) as client:
            with client.stream("market", Subscription.quotes(["AAPL"]), connect=connect) as stream:
                next(stream)

            self.assertEqual(set(), client._streams)

    async def test_closing_the_async_client_ends_its_streams(self) -> None:
        (url, connect), opened = self.gateway()

        async with AsyncClient("t0ken", base_url=url) as client:
            stream = client.stream("market", Subscription.quotes(["AAPL"]), connect=connect)
            await stream.__anext__()

        self.assertEqual(1000, opened[0].closed_with)

        with self.assertRaises(StopAsyncIteration):
            await stream.__anext__()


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

            kinds = []

            async with Stream("market", Subscription.quotes(["AAPL"]), open_session=session) as stream:
                async for message in stream:
                    if type(message).__name__ == "Reconnecting":
                        break

                    kinds.append(type(message).__name__)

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

        class fake_open:  # noqa: N801 (the connector subclasses the library's class)
            def __init__(self, url: str, **options: Any) -> None:
                captured.update(options, url=url)
                raise RuntimeError("stop here")

        context = ssl.create_default_context()

        with mock.patch("websockets.asyncio.client.connect", fake_open):
            with self.assertRaises(RuntimeError):
                await websockets_connect(ssl=context)("wss://relay.test/stream/market", "traderspost.v1", "tkt")

        self.assertIs(context, captured["ssl"])
        self.assertIsNone(captured["ping_interval"])
        self.assertEqual({"Authorization": "Bearer tkt"}, captured["additional_headers"])

    async def test_the_default_connector_follows_no_redirect_with_the_ticket(self) -> None:
        try:
            from websockets.asyncio.server import serve
        except ImportError:
            self.skipTest("websockets is not installed")

        asked: list = []

        def redirect(connection: Any, request: Any) -> Any:
            asked.append(request.path)
            response = connection.respond(307, "elsewhere")
            response.headers["Location"] = "/elsewhere"

            return response

        async with serve(lambda connection: None, "127.0.0.1", 0, process_request=redirect) as server:  # type: ignore[arg-type,return-value]
            port = server.sockets[0].getsockname()[1]

            with self.assertRaises(HandshakeError) as refused:
                await websockets_connect()(f"ws://127.0.0.1:{port}/stream", "traderspost.v1", "tkt")

        self.assertEqual(307, refused.exception.status)
        self.assertEqual(["/stream"], asked)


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


class AuditStreamTest(unittest.IsolatedAsyncioTestCase):
    setUp = StreamTest.setUp
    stream = StreamTest.stream
    run_stream = StreamTest.run_stream
    greet = StreamTest.greet
    kinds = StreamTest.kinds
    cancel = staticmethod(StreamTest.cancel)

    async def test_a_goodbye_that_asks_for_years_is_waited_for_at_most_an_hour(self) -> None:
        await self.run_stream(self.stream())
        socket = await self.greet()
        socket.push({"type": "goodbye", "ts": self.clock.iso(0), "reason": "going_away", "reconnect_after_ms": 315360000000})
        socket.end(4503)
        await self.clock.settle()

        self.assertEqual(3600.0, self.kinds(Reconnecting)[0].delay)

    async def test_a_ping_interval_or_silence_timeout_that_is_not_positive_is_refused(self) -> None:
        for name in ("ping_interval", "silence_timeout"):
            for bad in (0, -1.0, float("nan")):
                with self.assertRaises(ConfigurationError, msg=f"{name}={bad}"):
                    self.stream(**{name: bad})


class EmptyListTest(unittest.TestCase):
    def test_an_empty_list_is_sent_so_that_it_is_never_read_as_all(self) -> None:
        command = Subscription.trading(accounts=[], asset_classes=[], events=[]).command("s1")
        self.assertEqual(([], [], []), (command.get("accounts"), command.get("asset_classes"), command.get("events")))
        self.assertEqual([], Subscription.quotes(["AAPL"], sources=[]).command("s2").get("sources"))
        self.assertEqual([], Subscription.of("orders", symbols=[]).command("s3").get("symbols"))
        self.assertEqual({"op", "id", "channels"}, set(Subscription.trading().command("s4")))


class QuotesWithoutSymbolsTest(unittest.TestCase):
    def test_a_quotes_subscription_without_symbols_is_refused_when_it_is_made(self) -> None:
        for make in (lambda: Subscription.quotes([]), lambda: Subscription.of("quotes"), lambda: Subscription(("quotes",)), lambda: Subscription.quotes([], sources=["massive"])):
            with self.assertRaisesRegex(InvalidArgumentError, "symbols"):
                make()


@unittest.skipUnless(WEBSOCKETS, "websockets is not installed")
class CloseOfASilentPeerTest(unittest.IsolatedAsyncioTestCase):
    async def test_closing_a_connection_whose_peer_never_answers_does_not_wait_ten_seconds(self) -> None:
        done = asyncio.Event()

        async def upgrade_and_say_nothing(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
            request = (await reader.readuntil(b"\r\n\r\n")).decode()
            key = request[request.lower().index("sec-websocket-key:") + len("sec-websocket-key:"):].split("\r\n")[0].strip()
            accept = base64.b64encode(hashlib.sha1((key + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11").encode()).digest()).decode()
            writer.write(f"HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: {accept}\r\nSec-WebSocket-Protocol: traderspost.v1\r\n\r\n".encode())
            await done.wait()
            writer.close()

        server = await asyncio.start_server(upgrade_and_say_nothing, "127.0.0.1", 0)
        self.addAsyncCleanup(HandshakeFailureTest.stop, server)
        self.addCleanup(done.set)
        socket = await websockets_connect()(f"ws://127.0.0.1:{server.sockets[0].getsockname()[1]}/stream/market", "traderspost.v1", "ticket-1")
        started = time.monotonic()
        await socket.close()

        self.assertLess(time.monotonic() - started, 4.0)
        done.set()


@unittest.skipUnless(WEBSOCKETS, "websockets is not installed")
class RetryAfterDateTest(unittest.IsolatedAsyncioTestCase):
    async def test_a_refused_handshake_with_a_retry_after_date_says_how_long_to_wait(self) -> None:
        date = email.utils.formatdate(time.time() + 120, usegmt=True)

        async def refuse(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
            await reader.readuntil(b"\r\n\r\n")
            writer.write(f"HTTP/1.1 503 Service Unavailable\r\nRetry-After: {date}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n".encode())
            await writer.drain()
            writer.close()

        server = await asyncio.start_server(refuse, "127.0.0.1", 0)
        self.addAsyncCleanup(HandshakeFailureTest.stop, server)

        with self.assertRaises(HandshakeError) as refused:
            await websockets_connect()(f"ws://127.0.0.1:{server.sockets[0].getsockname()[1]}/stream/market", "traderspost.v1", "ticket-1")

        self.assertTrue(60 < (refused.exception.retry_after or 0) <= 121, refused.exception.retry_after)


if __name__ == "__main__":
    unittest.main()
