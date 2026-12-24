"""Real-time quotes, orders and positions over WebSockets.

Install the optional dependency (``pip install "traderspost[streaming]"``), then iterate a stream::

    async with AsyncClient() as client:
        async with client.stream("market", Subscription.quotes(["AAPL", "BTC-USD"])) as stream:
            async for message in stream:
                if isinstance(message, QuoteUpdate):
                    print(message.data.symbol, message.data.bid, message.data.ask)

A stream is one socket on one endpoint (``"market"`` for quotes, ``"trading"`` for orders and positions). It opens a new session for
every connection (a ticket works once), waits for ``hello``, subscribes, pings, renews its session before it ends, and reconnects with
a back-off, subscribing again every time. It never uses the reconnect of the WebSocket library, which would reuse a spent ticket.

A session may hold only the ``market`` endpoint (a token with only a TradersPost Paper account: Paper is an account that carries ``quotes`` only,
so ``accounts`` lists it and quotes arrive tagged with its id; ``sources`` still name TradersPost's own feeds): a ``"trading"`` stream then raises
:class:`StreamFatalError` (``4403``, never retried) because the session has no trading endpoint.

What ends the iteration: ``stream.close()`` (or leaving the ``async with``), ``4410`` (idle) with nothing subscribed, or an error you catch:
:class:`StreamSubscriptionRefusedError` (the server refused a subscription and no other one is left),
:class:`StreamFatalError` (``4400``, ``4403``: never retried) and :class:`StreamReplacedError` (``4409``: a newer connection took
over; reconnecting would take it back, so it is up to you: ``reconnect_on_replaced=True``).

Where it connects: the address each session gives (``url``). To use another gateway (a staging or local one, a relay), pass
``gateway_url="wss://relay.internal:8443"`` to the client: its scheme, host and port replace those of the session's address, and the path
stays. A path on the gateway (``https://proxy.example/tp``) is kept as a prefix of the session's path, as the path of ``base_url`` is for REST.
The plain constructor reads no environment variable for it; ``Client.from_env()`` reads ``TRADERSPOST_GATEWAY_URL``. A private
certificate authority: ``ca_bundle=`` on the client, or ``SSL_CERT_FILE``.

Using another WebSocket library (``aiohttp``, ``httpx-ws``...) or a test double: give ``connect=`` an ``async`` function
``connect(url, subprotocol, ticket)`` that opens the socket, offering ``subprotocol`` and the header ``Authorization: Bearer <ticket>``,
and returns a :class:`Socket` (``recv``, ``send``, ``close``). It must raise :class:`SocketClosed` from ``recv`` and ``send`` when the connection ends
(with the close code the peer sent, or 1006 when it sent none) and :class:`HandshakeError` when the server refuses the upgrade with an HTTP status
(with ``retry_after`` when the answer had one). A connection that ends before the upgrade answer (a gateway restarting) raises :class:`SocketClosed` from
``connect`` too. Any other ``OSError`` or timeout is treated as a failed connect, and a certificate the system does not trust (``ssl.SSLCertVerificationError``)
ends the stream with :class:`StreamFatalError`. :func:`websockets_connect` is the default
and a model of the contract.

Backpressure: messages wait in a queue of ``queue_size`` (1000). When it is full, the oldest quote of the queue is dropped to make room
for a newer one (a quote is replaced by the next, and ``stream.dropped_quotes`` counts them); an order, a position, a snapshot or a
status is never dropped: the stream stops reading the socket until you catch up, and the server then conflates the quotes and, past a
backlog of 2 MiB, closes with ``4509``, upon which the stream reconnects and sends new snapshots.
"""

from __future__ import annotations

import asyncio
import json
import logging
import random as _random
import ssl as _ssl
import threading
import time
from collections import deque
from dataclasses import dataclass, replace
from datetime import datetime
from functools import partial
from types import TracebackType
from uuid import UUID
from urllib.parse import urlsplit, urlunsplit
from typing import Any, Awaitable, Callable, Deque, Dict, Iterator, List, Literal, Optional, Protocol, Sequence, Set, Tuple, Union

from traderspost._deadline import Abort, abortable
from traderspost.exceptions import (
    APIConnectionError,
    APITimeoutError,
    ApiError,
    AuthenticationError,
    ConfigurationError,
    InvalidArgumentError,
    RateLimitError,
    ServerError,
    StreamClosedError,
    StreamFatalError,
    StreamReplacedError,
    StreamSubscriptionRefusedError,
    TradersPostError,
)
from traderspost._guard import names
from traderspost._options import _parse_retry_after
from traderspost.models import StreamingSession
from traderspost.stream_messages import (
    StreamAccount,
    AccessChanged,
    ErrorMessage,
    Goodbye,
    Hello,
    Message,
    QuoteUpdate,
    Reauthorized,
    Reconnecting,
    Subscribed,
    Unknown,
    parse_message,
)

__all__ = [
    "Clock",
    "ConnectFactory",
    "HandshakeError",
    "Socket",
    "SessionShare",
    "SocketClosed",
    "Stream",
    "Subscription",
    "SyncStream",
    "gateway_base",
    "shared_async_opener",
    "shared_opener",
    "move_to_gateway",
    "websockets_connect",
]

logger = logging.getLogger("traderspost.stream")

Endpoint = Literal["market", "trading"]
SUBPROTOCOL = "traderspost.v1"
_CHANNELS = ("quotes", "orders", "positions")
_FATAL = {4400: "protocol error", 4403: "access removed"}
_CLOSE_TIMEOUT = 1.0  # the wait for a peer to answer a close: a silent one must not hold up a reconnect or ``close``
_BACKOFF_BASE = 1.0
_BACKOFF_CAP = 30.0
_STABLE_AFTER = 30.0
_LONGEST_RETRY_AFTER = 3600.0  # a Retry-After is honoured up to one hour: a hostile one of ten years must not stall the stream
_MIN_RENEW_WAIT = 10.0  # the least wait before a session is renewed


class Clock(Protocol):
    """The time of a stream: replace it in a test to run minutes of protocol in no time."""

    def monotonic(self) -> float: ...

    def time(self) -> float: ...

    async def sleep(self, seconds: float) -> None: ...


class _SystemClock:
    def monotonic(self) -> float:
        return time.monotonic()

    def time(self) -> float:
        return time.time()

    async def sleep(self, seconds: float) -> None:
        await asyncio.sleep(seconds)


class SocketClosed(Exception):
    """Raised by a :class:`Socket` when the connection ended: ``code`` is the close code the peer sent (1006, "abnormal closure", when it sent none), ``reason`` the close reason."""

    def __init__(self, code: int, reason: str = "") -> None:
        super().__init__(f"closed {code}")
        self.code = code
        self.reason = reason


class HandshakeError(Exception):
    """Raised by a :class:`ConnectFactory` when the server refused the upgrade with an HTTP status (``retry_after`` in seconds, when it said)."""

    def __init__(self, status: int, retry_after: Optional[float] = None) -> None:
        super().__init__(f"handshake refused with HTTP {status}")
        self.status = status
        self.retry_after = retry_after


class Socket(Protocol):
    """What a stream needs of a connection. ``recv`` raises :class:`SocketClosed` when it ends."""

    async def recv(self) -> Union[str, bytes]: ...

    async def send(self, data: str) -> None: ...

    async def close(self, code: int = 1000) -> None: ...


ConnectFactory = Callable[[str, str, str], Awaitable[Socket]]
"""``connect(url, subprotocol, ticket)``: opens a socket offering the subprotocol and ``Authorization: Bearer <ticket>``.

The contract of a custom connector (``client.stream(..., connect=my_connect)``): it returns a :class:`Socket`, whose ``recv`` and ``send``
raise :class:`SocketClosed` when the connection ended, and it raises :class:`HandshakeError` when the server answered the upgrade with an HTTP
status (the stream reconnects after a 429/5xx and stops on a 403), or :class:`SocketClosed` when the connection ended before the answer.
It must not log or keep the ticket. The default is :func:`websockets_connect`.
"""

SessionOpener = Callable[[], Awaitable[StreamingSession]]

_SHARE_WINDOW = 10.0  # seconds a session just opened may be handed to the other endpoint
_SHARE_MIN_LEFT = 10.0  # seconds a ticket must have left to be handed over


class SessionShare:
    """One session request for both endpoints of a client: a session opened for one endpoint is handed to the other endpoint when it asks
    within 10 seconds (the answer holds a ticket for each), while the ticket has more than 10 seconds left.

    Each endpoint takes its ticket once, so a ticket is never used twice; a later reconnect (or renewal) of an endpoint opens a new session.
    A session without ``expires_at`` on its tickets is never shared, and a failed request is not cached. The opens are serialized, so
    streams on several threads or event loops ask once: ``opener`` (a blocking call, ``take``) under a lock, ``async_opener`` (a
    coroutine function, ``take_async``) under an ``asyncio`` lock. The client owns one.
    """

    def __init__(
        self,
        opener: Optional[Callable[[], StreamingSession]] = None,
        async_opener: Optional[Callable[[], Awaitable[StreamingSession]]] = None,
    ) -> None:
        self._opener = opener
        self._async_opener = async_opener
        self._lock = threading.Lock()
        self._async_lock: Optional[asyncio.Lock] = None
        self._session: Optional[StreamingSession] = None
        self._opened_at = 0.0
        self._taken: set[str] = set()

    def take(self, endpoint: str, monotonic: float, wall: float) -> StreamingSession:
        """The session for ``endpoint``: the one just opened for the other endpoint when it can be shared, else a new one."""
        assert self._opener is not None

        with self._lock:
            shared = self._shared(endpoint, monotonic, wall)

            if shared is not None:
                return shared

            return self._remember(endpoint, monotonic, wall, self._opener())

    async def take_async(self, endpoint: str, monotonic: float, wall: float) -> StreamingSession:
        """Like :meth:`take`, awaiting ``async_opener`` on the event loop (no thread)."""
        assert self._async_opener is not None

        if self._async_lock is None:
            self._async_lock = asyncio.Lock()

        async with self._async_lock:
            shared = self._shared(endpoint, monotonic, wall)

            if shared is not None:
                return shared

            self._session = None  # a failed request below leaves nothing cached

            return self._remember(endpoint, monotonic, wall, await self._async_opener())

    def _shared(self, endpoint: str, monotonic: float, wall: float) -> Optional[StreamingSession]:
        session = self._session

        if session is not None and endpoint not in self._taken and monotonic - self._opened_at <= _SHARE_WINDOW and self._ticket_left(session, endpoint, wall) > _SHARE_MIN_LEFT:
            self._taken.add(endpoint)

            return session

        self._session = None

        return None

    def _remember(self, endpoint: str, monotonic: float, wall: float, opened: StreamingSession) -> StreamingSession:
        if all(self._ticket_left(opened, name, wall) > 0 for name in self._names(opened)):
            self._session, self._opened_at, self._taken = opened, monotonic, {endpoint}

        return opened

    @staticmethod
    def _names(session: StreamingSession) -> List[str]:
        return [name for name in ("market", "trading") if getattr(session.endpoints, name, None) is not None]

    @staticmethod
    def _ticket_left(session: StreamingSession, endpoint: str, wall: float) -> float:
        ticket = getattr(session.endpoints, endpoint, None)
        expires = getattr(ticket, "expires_at", None)

        return expires.timestamp() - wall if expires is not None else 0.0


def shared_async_opener(share: SessionShare, endpoint: str, clock: Optional["Clock"] = None) -> SessionOpener:
    """A :data:`SessionOpener` for a stream of ``endpoint`` that takes its session from ``share`` awaiting it on the event loop."""
    source: Clock = clock if clock is not None else _SystemClock()

    async def open_session() -> StreamingSession:
        return await share.take_async(endpoint, source.monotonic(), source.time())

    return open_session


def shared_opener(share: SessionShare, endpoint: str, clock: Optional["Clock"] = None) -> SessionOpener:
    """A :data:`SessionOpener` for a stream of ``endpoint`` that takes its session from ``share``, on a thread of its own. Cancelling the
    wait (closing the stream) cuts the request and leaves the thread, which a blocked token provider then does not hold the process with."""
    source: Clock = clock if clock is not None else _SystemClock()

    async def open_session() -> StreamingSession:
        monotonic, wall = source.monotonic(), source.time()

        loop = asyncio.get_running_loop()
        opened: "asyncio.Future[StreamingSession]" = loop.create_future()
        abort = Abort()

        def settle(session: Optional[StreamingSession], error: Optional[BaseException]) -> None:
            if opened.done():
                return

            if error is None:
                assert session is not None
                opened.set_result(session)
            else:
                opened.set_exception(error)

        def take() -> None:
            session, error = None, None

            try:
                with abortable(abort):
                    session = share.take(endpoint, monotonic, wall)
            except BaseException as raised:
                error = raised

            try:
                loop.call_soon_threadsafe(settle, session, error)
            except RuntimeError:
                pass  # the loop is closed: nothing waits any more

        threading.Thread(target=take, name="traderspost-session", daemon=True).start()

        try:
            return await opened
        except asyncio.CancelledError:
            abort.abort()
            raise

    return open_session


def gateway_base(gateway_url: str) -> str:
    """A gateway as written (``wss://relay.internal:8443``, or with a path prefix: ``https://proxy.example/tp``) as the ``ws`` or ``wss`` address
    the stream paths are added to (``http`` and ``https`` mean ``ws`` and ``wss``), without a trailing slash. Raises :class:`ConfigurationError`
    for anything else: a query, credentials or another scheme."""
    text = gateway_url.strip()
    parts = urlsplit(text)
    scheme = {"ws": "ws", "http": "ws", "wss": "wss", "https": "wss"}.get(parts.scheme.lower())

    try:
        port = parts.port
    except ValueError:
        port = -1

    if scheme is None or not parts.hostname or port == -1 or parts.query or parts.fragment or parts.username or parts.password:
        # The URL is not repeated: it may hold a password.
        raise ConfigurationError("The gateway URL is not a ws, wss, http or https address with a host (and optionally a path), without a query or credentials.")

    host = f"[{parts.hostname}]" if ":" in parts.hostname else parts.hostname

    return f"{scheme}://{host}" + (f":{port}" if port else "") + parts.path.rstrip("/")


def move_to_gateway(session_url: str, gateway: Optional[str]) -> str:
    """The address to connect to: ``session_url`` with its scheme, host and port replaced by those of ``gateway`` (from :func:`gateway_base`),
    whose path, if any, goes before the session's own path; unchanged without one."""
    if gateway is None:
        return session_url

    moved = urlsplit(session_url)
    target = urlsplit(gateway)

    return urlunsplit((target.scheme, target.netloc, target.path + moved.path, moved.query, moved.fragment))


class _Access:
    """Which accounts the gateway has said may be streamed, so that one it took away is not asked for again: it refuses a whole
    ``subscribe`` that names one, and that would end the stream."""

    def __init__(self) -> None:
        self._open: Set[Tuple[str, str]] = set()  # (account, mode) that may be streamed now
        self._listed: Set[str] = set()  # listed by some ``hello`` or ``access.changed``: any other id is the gateway's to refuse

    def greeted(self, accounts: Sequence["StreamAccount"]) -> Set[str]:
        """Takes the accounts of a ``hello`` and answers those listed before that it leaves out."""
        self._open = {(account.connection_account_id, str(account.mode)) for account in accounts}
        here = {account for account, _ in self._open}
        gone = self._listed - here
        self._listed |= here

        return gone

    def changed(self, message: "AccessChanged") -> Set[str]:
        """Takes an ``access.changed`` and answers the accounts of which no mode is left."""
        for added in message.added:
            self._open.add((added.connection_account_id, str(added.mode)))
            self._listed.add(added.connection_account_id)

        self._open -= {(removed.connection_account_id, str(removed.mode)) for removed in message.removed}

        return {removed.connection_account_id for removed in message.removed} - {account for account, _ in self._open}


def _record_id(value: str) -> str:
    """A UUID lower-cased and hyphenated; anything else as it is, for the gateway to refuse."""
    try:
        return str(UUID(value))
    except ValueError:
        return value


@dataclass(frozen=True)
class Subscription:
    """What to receive. Build one with :meth:`quotes` or :meth:`trading`. Where a list of names is taken, one string is one name
    (``"AAPL"`` is AAPL, not four letters). A list that is ``None`` is left out, which narrows nothing; an empty one (a filter that matched
    nothing) is sent, and the gateway refuses it."""

    channels: Tuple[str, ...]
    symbols: Optional[Tuple[str, ...]] = None
    accounts: Union[Literal["all"], Tuple[str, ...]] = "all"
    sources: Optional[Tuple[str, ...]] = None
    asset_classes: Optional[Tuple[str, ...]] = None
    events: Optional[Tuple[str, ...]] = None
    min_interval_ms: Optional[int] = None

    def __post_init__(self) -> None:
        for field in ("channels", "symbols", "accounts", "sources", "asset_classes", "events"):
            value = getattr(self, field)

            if not (field == "accounts" and value == "all"):
                items = names(value, field)

                if field == "accounts" and items is not None:  # as the REST calls send an id; the gateway compares it exactly
                    items = tuple(_record_id(item) for item in items)

                object.__setattr__(self, field, items)

        interval = self.min_interval_ms

        if interval is not None and (not isinstance(interval, int) or isinstance(interval, bool)):  # anything else cannot be written as JSON
            raise InvalidArgumentError("min_interval_ms is a whole number of milliseconds (an int).")

        if "quotes" in self.channels and not self.symbols:
            raise InvalidArgumentError("A quotes subscription needs symbols.")

    @staticmethod
    def quotes(
        symbols: Union[str, Sequence[str]],
        *,
        accounts: Union[str, Sequence[str]] = "all",
        sources: Optional[Union[str, Sequence[str]]] = None,
        min_interval_ms: Optional[int] = None,
    ) -> "Subscription":
        """Quotes of ``symbols`` (``"AAPL"``, ``"BTC-USD"``) from your broker accounts and from TradersPost's ``sources`` (``"massive"``).

        ``min_interval_ms`` (0 to 60000) is the most often a quote of one symbol is sent.
        """
        return Subscription(
            ("quotes",),
            symbols=symbols,  # type: ignore[arg-type]
            accounts=accounts,  # type: ignore[arg-type]
            sources=sources,  # type: ignore[arg-type]
            min_interval_ms=min_interval_ms,
        )

    @staticmethod
    def trading(
        *,
        orders: bool = True,
        positions: bool = True,
        accounts: Union[str, Sequence[str]] = "all",
        asset_classes: Optional[Union[str, Sequence[str]]] = None,
        events: Optional[Union[str, Sequence[str]]] = None,
    ) -> "Subscription":
        """Orders and/or positions of ``accounts`` (connection account ids), narrowed by ``asset_classes`` and, for orders, ``events``."""
        channels = tuple(name for name, wanted in (("orders", orders), ("positions", positions)) if wanted)

        return Subscription(channels, accounts=accounts, asset_classes=asset_classes, events=events)  # type: ignore[arg-type]

    @staticmethod
    def of(
        channel: Optional[str] = None,
        *,
        channels: Optional[Union[str, Sequence[str]]] = None,
        symbols: Optional[Union[str, Sequence[str]]] = None,
        accounts: Union[str, Sequence[str]] = "all",
        sources: Optional[Union[str, Sequence[str]]] = None,
        asset_classes: Optional[Union[str, Sequence[str]]] = None,
        events: Optional[Union[str, Sequence[str]]] = None,
        min_interval_ms: Optional[int] = None,
    ) -> "Subscription":
        """A subscription written as the protocol's ``subscribe`` command: ``Subscription.of("quotes", symbols=["AAPL"])`` or
        ``Subscription.of(channels=["orders", "positions"], accounts=[account_id])``. ``channel`` is one channel, ``channels`` several."""
        wanted = ((channel,) if channel is not None else ()) + (names(channels, "channels") or ())

        if not wanted:
            raise InvalidArgumentError('A subscription needs a channel: "quotes", "orders" or "positions".')

        unknown = [name for name in wanted if name not in _CHANNELS]
        if unknown:
            raise InvalidArgumentError(f"Unknown channel {unknown[0]!r}: use \"quotes\" (market endpoint), \"orders\" or \"positions\" (trading endpoint).")

        return Subscription(
            wanted,
            symbols=symbols,  # type: ignore[arg-type]
            accounts=accounts,  # type: ignore[arg-type]
            sources=sources,  # type: ignore[arg-type]
            asset_classes=asset_classes,  # type: ignore[arg-type]
            events=events,  # type: ignore[arg-type]
            min_interval_ms=min_interval_ms,
        )

    def command(self, command_id: str) -> Dict[str, Any]:
        """The ``subscribe`` command of the protocol."""
        command: Dict[str, Any] = {"op": "subscribe", "id": command_id, "channels": list(self.channels)}

        if self.symbols is not None:
            command["symbols"] = list(self.symbols)
        if self.accounts != "all":
            command["accounts"] = list(self.accounts)
        if self.sources is not None:
            command["sources"] = list(self.sources)
        if self.asset_classes is not None:
            command["asset_classes"] = list(self.asset_classes)
        if self.events is not None:
            command["events"] = list(self.events)
        if self.min_interval_ms is not None:
            command["min_interval_ms"] = self.min_interval_ms

        return command


def websockets_connect(*, open_timeout: float = 10.0, max_size: int = 2**20, ssl: Optional[_ssl.SSLContext] = None) -> ConnectFactory:
    """The default :class:`ConnectFactory`, on the ``websockets`` library (``pip install "traderspost[streaming]"``).

    ``ssl`` is the context a ``wss`` connection uses (a private CA: ``ssl.create_default_context(cafile="ca.pem")``); left out, the system trust,
    which honors ``SSL_CERT_FILE``. It is also the model of the contract of a connector of your own: see the module docstring.
    """

    async def connect(url: str, subprotocol: str, ticket: str) -> Socket:
        try:
            from websockets.asyncio.client import connect as websockets_open_following_redirects
            from websockets.exceptions import ConnectionClosed, InvalidHandshake, InvalidStatus, InvalidURI, WebSocketException
        except ImportError as error:
            raise ConfigurationError('Streaming needs the websockets library: pip install "traderspost[streaming]"') from error

        class websockets_open(websockets_open_following_redirects):
            def process_redirect(self, exc: Exception) -> Union[Exception, str]:
                return exc  # followed, a redirect would hand the ticket to whatever host it names

        options: Dict[str, Any] = {}

        if ssl is not None:  # left out, the library builds its default context for wss: the system trust, which honors SSL_CERT_FILE
            options["ssl"] = ssl

        try:
            connection = await websockets_open(
                url,
                subprotocols=[subprotocol],  # type: ignore[list-item]
                additional_headers={"Authorization": f"Bearer {ticket}"},
                max_size=max_size,
                open_timeout=open_timeout,
                close_timeout=_CLOSE_TIMEOUT,
                ping_interval=None,  # the stream pings and watches the silence itself, as the protocol says
                **options,
            )
        except InvalidStatus as refused:
            raise HandshakeError(refused.response.status_code, _parse_retry_after(refused.response.headers.get("Retry-After"))) from None
        except InvalidURI as bad:
            raise ConfigurationError(f"The stream address {url!r} is not a WebSocket address: {bad}") from None
        except ConnectionClosed as closed:
            received = closed.rcvd
            raise SocketClosed(received.code if received else 1006, received.reason if received else "closed during the handshake") from None
        except (InvalidHandshake, WebSocketException, EOFError) as failed:
            # The connection ended before a valid answer to the upgrade (a gateway restarting, a proxy resetting it), or the answer was not a WebSocket one.
            raise SocketClosed(1006, f"the handshake failed: {type(failed).__name__}") from None

        class _Websocket:
            async def recv(self) -> Union[str, bytes]:
                try:
                    return await connection.recv()
                except ConnectionClosed as closed:
                    received = closed.rcvd
                    raise SocketClosed(received.code if received else 1006, received.reason if received else "") from None

            async def send(self, data: str) -> None:
                try:
                    await connection.send(data)
                except ConnectionClosed as closed:
                    received = closed.rcvd
                    raise SocketClosed(received.code if received else 1006, received.reason if received else "") from None

            async def close(self, code: int = 1000) -> None:
                try:
                    await connection.close(code)
                finally:
                    # The peer closes the TCP connection first, and the library then never closes its own end of a TLS transport: on Python 3.10 that
                    # leaves it unclosed (a ResourceWarning at collection). Closing a transport twice is harmless.
                    connection.transport.close()

        return _Websocket()

    return connect


class _Mailbox:
    """The bounded queue between the socket and the caller: see the module docstring for the policy."""

    def __init__(self, size: int) -> None:
        self._size = max(size, 1)
        self._items: Deque[Message] = deque()
        self._changed = asyncio.Condition()
        self._end: Optional[BaseException] = None
        self._finished = False
        self.dropped_quotes = 0

    async def put(self, message: Message) -> None:
        async with self._changed:
            if len(self._items) >= self._size and self._drop_for(message):
                return

            while len(self._items) >= self._size and not self._finished:
                await self._changed.wait()

            if not self._finished:
                self._items.append(message)
                self._changed.notify_all()

    def _drop_for(self, incoming: Message) -> bool:
        """Makes room by dropping the oldest queued quote; drops the incoming quote when none is queued. True when the incoming one is gone."""
        for index, queued in enumerate(self._items):
            if isinstance(queued, QuoteUpdate):
                del self._items[index]
                self.dropped_quotes += 1

                return False

        if isinstance(incoming, QuoteUpdate):
            self.dropped_quotes += 1

            return True

        return False

    async def finish(self, error: Optional[BaseException] = None) -> None:
        async with self._changed:
            if not self._finished:
                self._finished = True
                self._end = error
            self._changed.notify_all()

    async def get(self) -> Message:
        async with self._changed:
            while not self._items:
                if self._finished:
                    if self._end is not None:
                        raise self._end
                    raise StopAsyncIteration
                await self._changed.wait()

            message = self._items.popleft()
            self._changed.notify_all()

            return message


# The gateway takes 20 commands at once and then 10 a second, refuses the rest and closes a socket that keeps asking. Under both, so that
# a ping or a slow network costs nothing.
_COMMAND_BURST = 15
_COMMAND_EVERY = 0.125

# One command still to be written: asked for it when its turn comes, so that it says what is wanted then. ``None``: no longer wanted.
_Command = Callable[[], Optional[Dict[str, Any]]]


class _Commands:
    """The commands of one connection that wait to be written, and what that connection may still take: 15 at once, then one every 125 ms."""

    def __init__(self, now: float) -> None:
        self.queue: Deque[_Command] = deque()
        self.lock = asyncio.Lock()  # one writes at a time, in the order of the queue
        self.waiting = asyncio.Event()  # something is queued that could not be written yet
        self.failed: Optional[Exception] = None  # what stopped the writing: it ends the stream
        self._allowed = float(_COMMAND_BURST)
        self._at = now

    def delay(self, now: float) -> float:
        """The seconds until one may be written, 0 when it may now."""
        self._allowed = min(float(_COMMAND_BURST), self._allowed + (now - self._at) / _COMMAND_EVERY)
        self._at = now

        return 0.0 if self._allowed >= 1 - 1e-6 else (1 - self._allowed) * _COMMAND_EVERY

    def spend(self) -> None:
        self._allowed -= 1


class _Ended(Exception):
    """The connection ended: what to do next."""

    def __init__(
        self, code: Optional[int], reason: str = "", cause: str = "", wait: float = 0.0, jittered: bool = False, error: Optional[BaseException] = None
    ) -> None:
        super().__init__(cause)
        self.error = error
        self.jittered = jittered
        self.code = code
        self.reason = reason
        self.cause = cause
        self.wait = wait


class Stream:
    """One socket on one endpoint, as an async iterator of typed messages. Make one with :meth:`AsyncClient.stream`.

    Args:
        endpoint: ``"market"`` (quotes) or ``"trading"`` (orders and positions).
        subscriptions: What to receive, sent after every ``hello``.
        open_session: Opens a streaming session (a new one for every connection and every renewal).
        connect: Opens the socket. The default uses ``websockets``; give your own to use another library or a test double.
        clock: The time source (monotonic time, wall time and sleep). Replace it in tests.
        random: The source of jitter.
        queue_size: How many messages may wait for the caller (see the module docstring for what happens when it is full).
        ping_interval: Seconds between your pings (20; the server's pace is 25).
        silence_timeout: Seconds of silence after which the socket is dead and is reconnected (60).
        renew_before: Seconds before ``expires_at`` at which the session is renewed (180).
        reconnect_on_replaced: Reconnect after ``4409`` instead of raising :class:`StreamReplacedError`.
        gateway_url: Connect to this gateway (``wss://relay.internal:8443``) instead of the address a session names: its scheme, host and
            port replace those of the session's address, and its path (if any) becomes a prefix of the session's path. A client passes its own ``gateway_url`` here.
        max_connects: Stop with :class:`StreamClosedError` after this many connection attempts in a row without one that stayed up
            (``None`` is no limit).

    Attributes:
        close_code: How the last connection ended: the WebSocket close code (``1006`` when it ended without one), or ``None`` when no socket
            was open (the session or the handshake failed).
        dropped_quotes: How many quotes were dropped because you read slower than they came.
    """

    def __init__(
        self,
        endpoint: Endpoint,
        subscriptions: Union[Subscription, Sequence[Subscription]],
        *,
        open_session: SessionOpener,
        connect: Optional[ConnectFactory] = None,
        clock: Optional[Clock] = None,
        random: Optional[_random.Random] = None,
        queue_size: int = 1000,
        ping_interval: float = 20.0,
        silence_timeout: float = 60.0,
        renew_before: float = 180.0,
        reconnect_on_replaced: bool = False,
        max_connects: Optional[int] = None,
        gateway_url: Optional[str] = None,
    ) -> None:
        if endpoint not in ("market", "trading"):
            raise ConfigurationError('The endpoint is "market" or "trading".')

        if not (ping_interval > 0 and silence_timeout > 0):  # zero would ping without a pause, or call every connection silent
            raise ConfigurationError("ping_interval and silence_timeout are positive numbers of seconds.")

        self._endpoint = endpoint
        self._subscriptions: List[Tuple[str, Subscription]] = []
        self._numbers = 0
        self._ids: Dict[str, str] = {}
        self._withdrawn: Set[str] = set()  # unsubscribed before the ``subscribed`` answer brought the id to unsubscribe
        self._refused: Set[str] = set()  # refused by the server on the current connection
        self._access = _Access()
        self._narrowed: Dict[str, Subscription] = {}  # what is sent in place of a subscription that lost an account
        self._given_up: Dict[str, Subscription] = {}  # nothing of it is left: not held, and a refusal of it is still told
        self._sent: Set[str] = set()  # some connection was sent it
        self._queued: Set[str] = set()  # waits on this connection to be written
        self._over: Set[str] = set()  # waits, has lost all it named, and is given up once written
        self._awaiting: Set[str] = set()  # sent on this connection and not answered
        self._resend: Set[str] = set()  # not answered when access.changed took one of its accounts
        self._open_session = open_session
        self._connect = connect or websockets_connect()
        self._clock: Clock = clock or _SystemClock()
        self._random = random or _random.Random()
        self._queue_size = queue_size
        self._ping_interval = ping_interval
        self._silence_timeout = silence_timeout
        self._renew_before = renew_before
        self._reconnect_on_replaced = reconnect_on_replaced
        self._unauthorized = 0
        self._max_connects = max_connects
        self._gateway = gateway_base(gateway_url) if gateway_url else None
        self._mailbox: Optional[_Mailbox] = None
        self._task: Optional["asyncio.Task[None]"] = None
        self._stopping: Optional[asyncio.Event] = None
        self._socket: Optional[Socket] = None
        self._commands: Optional[_Commands] = None  # those of the current connection
        self._ended = False  # no further connection: a later ``subscribe`` is refused
        self._ever_greeted = False  # some socket of this endpoint has said ``hello``
        self._greeted = False  # the socket has said ``hello``: only then is a new subscription sent at once
        self._greeted_at: Optional[float] = None  # when the connection of this attempt said it
        self.close_code: Optional[int] = None

        for subscription in [subscriptions] if isinstance(subscriptions, Subscription) else subscriptions:
            self._register(subscription)

    def __repr__(self) -> str:
        return f"Stream(endpoint={self._endpoint!r}, subscriptions={len(self._subscriptions)})"

    @property
    def dropped_quotes(self) -> int:
        """How many quotes were dropped because you read slower than they came."""
        return self._mailbox.dropped_quotes if self._mailbox is not None else 0

    def _register(self, subscription: Subscription) -> str:
        self._numbers += 1
        command_id = f"s{self._numbers}"
        self._subscriptions.append((command_id, subscription))

        return command_id

    async def start(self) -> "Stream":
        """Starts the connection in the background. Entering ``async with`` or iterating does it for you."""
        if self._task is None:
            self._mailbox = _Mailbox(self._queue_size)
            self._stopping = asyncio.Event()
            self._task = asyncio.create_task(self._run(), name=f"traderspost-stream-{self._endpoint}")

        return self

    async def __aenter__(self) -> "Stream":
        return await self.start()

    async def __aexit__(self, exc_type: Optional[type[BaseException]], exc: Optional[BaseException], traceback: Optional[TracebackType]) -> None:
        await self.close()

    def __aiter__(self) -> "Stream":
        return self

    async def __anext__(self) -> Message:
        await self.start()
        assert self._mailbox is not None

        return await self._mailbox.get()

    async def close(self) -> None:
        """Ends the stream and releases the socket and the tasks. It is safe to call twice, and from a cancelled task."""
        if self._task is None:
            return

        assert self._stopping is not None and self._mailbox is not None
        self._stopping.set()
        task = self._task

        if not task.done():
            task.cancel()

        try:
            await asyncio.shield(asyncio.gather(task, return_exceptions=True))
        finally:
            await self._mailbox.finish()

    async def subscribe(
        self,
        subscription: Optional[Subscription] = None,
        /,
        *,
        channel: Optional[str] = None,
        channels: Optional[Union[str, Sequence[str]]] = None,
        symbols: Optional[Union[str, Sequence[str]]] = None,
        accounts: Union[str, Sequence[str]] = "all",
        sources: Optional[Union[str, Sequence[str]]] = None,
        asset_classes: Optional[Union[str, Sequence[str]]] = None,
        events: Optional[Union[str, Sequence[str]]] = None,
        min_interval_ms: Optional[int] = None,
    ) -> Subscription:
        """Adds a subscription: it is sent when the socket is up, as soon as the connection may take another command, and again after every reconnect. Pass a :class:`Subscription`, or the
        protocol's own fields as keywords::

            await stream.subscribe(Subscription.quotes(["AAPL"]))
            await stream.subscribe(channel="quotes", symbols=["AAPL", "MSFT"], min_interval_ms=250)
            await stream.subscribe(channels=["orders", "positions"], accounts=[account_id])

        Answers the :class:`Subscription`, which is what :meth:`unsubscribe` and :meth:`resync` take. Once the stream has ended it raises
        :class:`InvalidArgumentError`: make a new stream.
        """
        if self._ended:
            raise InvalidArgumentError("The stream has ended: make a new one with client.stream().")

        made = _subscription_of(subscription, channel, channels, symbols, accounts, sources, asset_classes, events, min_interval_ms)
        command_id = self._register(made)
        socket = self._socket

        if socket is not None and self._greeted:  # before ``hello`` it goes with the others when ``hello`` arrives
            await self._send_subscription(socket, command_id)

        return made

    async def unsubscribe(self, subscription: Subscription) -> None:
        """Stops a subscription made with ``subscribe`` or at the start: it is not sent again after a reconnect."""
        for index, (command_id, candidate) in enumerate(self._subscriptions):
            if candidate is subscription:
                del self._subscriptions[index]
                server_id = self._ids.pop(command_id, None)

                if self._socket is not None:
                    if server_id is None:
                        if command_id in self._awaiting:  # written and not answered; one that still waits is never written
                            self._withdrawn.add(command_id)
                    else:
                        await self._unsubscribe_on(self._socket, command_id, server_id)

                return

    async def _unsubscribe_on(self, socket: Socket, command_id: str, server_id: str) -> None:
        await self._post(socket, lambda: {"op": "unsubscribe", "id": f"u{command_id}", "subscription_id": server_id})

    async def _send(self, socket: Socket, command: Dict[str, Any]) -> None:
        """Writes a command. A connection that is already gone is not the caller's error: the next ``recv`` says how it ended, and the
        reconnect sends the subscriptions again."""
        try:
            await socket.send(json.dumps(command))
        except (SocketClosed, OSError):
            pass

    async def _post(self, socket: Socket, command: _Command, *, first: bool = False) -> None:
        """Queues a command of the connection and writes what may be written now. It never waits for the allowance: :meth:`_write` does."""
        commands = self._commands

        if commands is None:
            return

        if first:
            commands.queue.appendleft(command)
        else:
            commands.queue.append(command)

        await self._flush(socket, commands)

    async def _flush(self, socket: Socket, commands: _Commands) -> None:
        async with commands.lock:
            while commands.queue and not commands.delay(self._clock.monotonic()):
                try:
                    command = commands.queue.popleft()()

                    if command is not None:
                        commands.spend()
                        await self._send(socket, command)
                except Exception as failed:  # never lose the commands behind it in silence: the stream ends with this error
                    commands.failed = failed
                    commands.queue.clear()

                    try:
                        await socket.close(1000)  # ends the read loop, which may be waiting for a message
                    except (SocketClosed, OSError):
                        pass

        if commands.queue:
            commands.waiting.set()

    async def _write(self, socket: Socket, commands: _Commands) -> None:
        """Writes the commands that had to wait, each as soon as the connection may take it."""
        while True:
            await commands.waiting.wait()
            delay = commands.delay(self._clock.monotonic())

            if delay:
                await self._clock.sleep(delay)

            commands.waiting.clear()
            await self._flush(socket, commands)

    def _subscribing(self, command_id: str) -> _Command:
        """The ``subscribe`` of a subscription, which counts as sent only when it is written."""
        self._queued.add(command_id)

        def command() -> Optional[Dict[str, Any]]:
            self._queued.discard(command_id)
            subscription = next((held for held_id, held in self._subscriptions if held_id == command_id), None)

            if subscription is None:
                return None

            self._sent.add(command_id)
            self._awaiting.add(command_id)
            written = self._narrowed.get(command_id, subscription).command(command_id)

            if command_id in self._over:  # nothing of it is left: written as it was, for the refusal to say why, and not held
                self._give_up([command_id])

            return written

        return command

    async def _send_subscription(self, socket: Socket, command_id: str) -> None:
        await self._post(socket, self._subscribing(command_id))

    def _narrow(self, gone: Set[str]) -> List[str]:
        """Takes the accounts of ``gone`` out of what is sent for each subscription a connection was sent, and answers the ids of
        those with neither an account nor a source left: an empty list is refused, and no list means every account."""
        over = []

        for command_id, subscription in self._subscriptions:
            current = self._narrowed.get(command_id, subscription)

            if (command_id not in self._sent and command_id not in self._queued) or current.accounts == "all":
                continue

            kept = tuple(account for account in current.accounts if account not in gone)

            if len(kept) == len(current.accounts):
                continue

            if kept or current.sources:
                self._narrowed[command_id] = replace(current, accounts=kept or "all")
            else:
                over.append(command_id)

            if command_id in self._awaiting:
                self._resend.add(command_id)

        return over

    def _give_up(self, command_ids: List[str]) -> None:
        for command_id, subscription in [entry for entry in self._subscriptions if entry[0] in command_ids]:
            self._subscriptions.remove((command_id, subscription))
            self._given_up[command_id] = subscription

    async def resync(self, subscription: Subscription) -> None:
        """Asks for new snapshots of an ``orders``/``positions`` subscription, after a gap in ``seq``."""
        for command_id, candidate in self._subscriptions:
            if candidate is subscription and command_id in self._ids and self._socket is not None:
                await self._post(self._socket, self._resyncing(command_id))

    def _resyncing(self, command_id: str) -> _Command:
        def command() -> Optional[Dict[str, Any]]:
            server_id = self._ids.get(command_id)  # gone once it is unsubscribed

            return None if server_id is None else {"op": "resync", "id": f"r{command_id}", "subscription_id": server_id}

        return command

    # -- the connection loop -------------------------------------------------------------------------------------------------

    async def _run(self) -> None:
        assert self._mailbox is not None and self._stopping is not None
        attempt = 0
        connects = 0
        error: Optional[BaseException] = None

        try:
            while not self._stopping.is_set():
                self._greeted_at = None
                ended = await self._once()
                connects += 1

                if self._stopping.is_set():
                    break

                self.close_code = ended.code
                fatal = _FATAL.get(ended.code) if ended.code is not None else None

                if fatal is not None:
                    raise StreamFatalError(f"{self._endpoint}: {fatal} ({ended.code})", close_code=ended.code, reason=ended.reason or None)

                # Idle: connect again while there is something to watch.
                if ended.code == 4410 and all(command_id in self._refused for command_id, _ in self._subscriptions):
                    self._ended = True  # before any await, so that no ``subscribe`` is accepted and never sent
                    break

                if ended.code == 4409 and not self._reconnect_on_replaced:
                    raise StreamReplacedError(f"{self._endpoint}: a newer connection replaced this one (4409)", close_code=4409, reason="replaced")

                # Counted from ``hello``: an attempt that only took long to fail was never up.
                if self._greeted_at is not None and self._clock.monotonic() - self._greeted_at > _STABLE_AFTER:
                    attempt = 0
                    connects = 0

                if self._max_connects is not None and connects >= self._max_connects:
                    raise StreamClosedError(f"{self._endpoint}: gave up after {connects} attempts", close_code=ended.code)

                delay = self._delay(attempt, ended.wait, ended.jittered)
                attempt += 1
                await self._mailbox.put(Reconnecting(attempt=attempt, delay=delay, close_code=ended.code, cause=ended.cause, error=ended.error))

                if not await self._pause(delay):
                    break
        except asyncio.CancelledError:
            pass
        except BaseException as caught:  # the iterator re-raises it to the caller
            error = caught
        finally:
            self._ended = True
            await self._release()
            await asyncio.shield(self._mailbox.finish(error))

    def _is_final(self, code: Optional[int]) -> bool:
        """Whether a connection closed with ``code`` is the stream's last."""
        return code in _FATAL or (code == 4409 and not self._reconnect_on_replaced)

    def _delay(self, attempt: int, asked: float, jittered: bool) -> float:
        """The wait before the next connection: the back-off, or what the server asked (a goodbye, with a jitter of up to 1.5 times it)
        when that is longer. What the server asks never shortens the back-off, so a tiny ``reconnect_after_ms`` or ``Retry-After``
        cannot make a tight loop."""
        backoff = min(_BACKOFF_CAP, _BACKOFF_BASE * 2**attempt) + self._random.random() * _BACKOFF_BASE

        if asked > 0:
            wait = asked * (1 + self._random.random() * 1.5) if jittered else asked

            return max(backoff, min(wait, _LONGEST_RETRY_AFTER))  # a server that asks for years must not stall the stream

        return backoff

    async def _pause(self, seconds: float) -> bool:
        """Sleeps, unless the stream is closed first. Returns whether it slept the whole time."""
        assert self._stopping is not None
        sleeper = asyncio.ensure_future(self._clock.sleep(seconds))
        stopper = asyncio.ensure_future(self._stopping.wait())

        try:
            await asyncio.wait({sleeper, stopper}, return_when=asyncio.FIRST_COMPLETED)

            return not self._stopping.is_set()
        finally:
            for waiting in (sleeper, stopper):
                waiting.cancel()
            await asyncio.gather(sleeper, stopper, return_exceptions=True)

    async def _release(self) -> None:
        socket, self._socket = self._socket, None

        if socket is not None:
            try:
                await asyncio.shield(socket.close(1000))
            except (Exception, asyncio.CancelledError):
                pass

    async def _once(self) -> _Ended:
        """One connection: a new session, the socket, and everything on it until it ends."""
        try:
            session = await self._open_session()
            endpoint = getattr(session.endpoints, self._endpoint, None)

            if endpoint is None:
                raise StreamFatalError(_missing_endpoint(self._endpoint), close_code=4403)

            socket = await self._connect(move_to_gateway(endpoint.url, self._gateway), session.subprotocol, endpoint.ticket)
        except SocketClosed as closed:
            return _Ended(None, cause=f"closed before the handshake answer ({closed.reason or closed.code})")
        except _ssl.SSLCertVerificationError as untrusted:
            raise StreamFatalError(
                f"{self._endpoint}: the certificate of the stream gateway is not trusted ({untrusted.verify_message}). "
                "Trust its authority with ca_bundle= on the client, with SSL_CERT_FILE, or pass connect=websockets_connect(ssl=context).",
                close_code=None,
            ) from None
        except HandshakeError as refused:
            if refused.status == 401:
                self._unauthorized += 1  # a ticket can expire: one more try with a fresh session, then the stream ends

                if self._unauthorized > 1:
                    raise StreamFatalError(f"{self._endpoint}: the handshake was refused with HTTP 401 twice", close_code=4403, status=401) from None
            elif 400 <= refused.status < 500 and refused.status not in (408, 429):
                raise StreamFatalError(
                    f"{self._endpoint}: the handshake was refused with HTTP {refused.status}",
                    close_code=4403 if refused.status == 403 else None,
                    status=refused.status,
                ) from None

            unauthorized = None

            if refused.status == 401:  # the notice says it was authentication
                unauthorized = AuthenticationError(f"{self._endpoint}: the handshake was refused with HTTP 401", status=401, retry_after=refused.retry_after)

            return _Ended(None, cause=f"handshake HTTP {refused.status}", wait=min(refused.retry_after or 0.0, _LONGEST_RETRY_AFTER), error=unauthorized)
        except (RateLimitError, ServerError, APIConnectionError, APITimeoutError) as failed:
            if _untrusted_certificate(failed):  # no retry fixes a certificate the system does not trust
                raise StreamFatalError(
                    f"{self._endpoint}: the certificate of the API is not trusted. Trust its authority with ca_bundle= on the client (or SSL_CERT_FILE).",
                    close_code=None,
                ) from None

            return _Ended(None, cause=f"session: {type(failed).__name__}", wait=min(getattr(failed, "retry_after", None) or 0.0, _LONGEST_RETRY_AFTER), error=failed)
        except (OSError, asyncio.TimeoutError) as failed:
            return _Ended(None, cause=type(failed).__name__, error=failed)
        except ConfigurationError as failed:
            # Before the stream was ever connected a failing provider fails it, as it fails any first call; later it is asked again.
            if not getattr(failed, "from_token_provider", False) or not self._ever_greeted:
                raise

            return _Ended(None, cause="session: the token provider failed", error=failed)
        except ApiError as failed:
            if not _may_answer_next_time(failed):
                raise

            return _Ended(None, cause=f"session: HTTP {failed.status} with no usable answer", error=failed)

        self._withdrawn.clear()
        self._greeted = False
        self._socket = socket
        commands = self._commands = _Commands(self._clock.monotonic())  # each connection starts with its whole allowance
        logger.debug("%s stream connected", self._endpoint)
        helpers: List["asyncio.Task[None]"] = [asyncio.create_task(self._write(socket, commands))]

        ended: Optional[_Ended] = None

        try:
            ended = await self._serve(socket, helpers)

            return ended
        finally:
            # An error or a final close code ends the stream, and the awaits below let the caller run: mark it first, so that no
            # ``subscribe`` is accepted and never sent.
            if ended is None or commands.failed is not None or self._is_final(ended.code):
                self._ended = True

            self._socket = None
            self._commands = None

            for helper in helpers:
                helper.cancel()
            await asyncio.gather(*helpers, return_exceptions=True)

            try:
                await asyncio.shield(socket.close(1000))
            except (Exception, asyncio.CancelledError):
                pass

            if commands.failed is not None:
                raise commands.failed

    async def _serve(self, socket: Socket, helpers: List["asyncio.Task[None]"]) -> _Ended:
        assert self._mailbox is not None
        state = _Link(self._clock.monotonic())
        helpers.append(asyncio.create_task(self._keepalive(socket, state)))
        renewal: Optional["asyncio.Task[None]"] = None
        greeted = False

        try:
            while True:
                try:
                    frame = await socket.recv()
                except SocketClosed as closed:
                    wait = state.wait or _reconnect_after(closed.reason)

                    return _Ended(closed.code, closed.reason, "silence" if state.silent else "closed", wait, jittered=True)
                except (OSError, asyncio.TimeoutError) as failed:
                    return _Ended(1006, cause=type(failed).__name__)

                state.seen = self._clock.monotonic()

                try:
                    document = json.loads(frame)
                except (ValueError, RecursionError):
                    document = None

                if not isinstance(document, dict):
                    await self._deliver(state, Unknown(type="", raw={"frame": frame if isinstance(frame, str) else frame.decode("utf-8", "replace")}))
                    continue

                message = parse_message(document)

                if not greeted:
                    if not isinstance(message, Hello):
                        return _Ended(None, cause="the first message was not hello")
                    greeted = True
                    self._greeted_at = self._clock.monotonic()
                    self._unauthorized = 0
                    await self._subscribe_all(socket, message)

                if isinstance(message, (Hello, Reauthorized)):
                    if renewal is not None:
                        renewal.cancel()
                        helpers.remove(renewal)
                        renewal = None
                    if message.expires_at is not None and message.expires_at.timestamp() > self._clock.time():  # else the gateway closes the socket
                        renewal = asyncio.create_task(self._renew(socket, message.expires_at))
                        helpers.append(renewal)
                elif isinstance(message, Goodbye) and message.reconnect_after_ms:
                    state.wait = message.reconnect_after_ms / 1000
                elif isinstance(message, AccessChanged):
                    # The gateway has narrowed what it holds and does not widen it again: a reconnect sends it narrowed the same way.
                    over = self._narrow(self._access.changed(message))
                    self._over.update(command_id for command_id in over if command_id in self._queued)  # written first, as it was
                    self._give_up([command_id for command_id in over if command_id not in self._queued])
                elif isinstance(message, ErrorMessage) and message.code == "not_found" and message.id in self._resend:
                    # The subscribe reached the gateway after the change: it is sent once more, narrowed.
                    self._resend.discard(message.id)

                    await self._send_subscription(socket, message.id)

                    continue
                elif isinstance(message, Subscribed) and message.id is not None:
                    self._awaiting.discard(message.id)
                    self._resend.discard(message.id)

                    if message.id in self._withdrawn:
                        self._withdrawn.discard(message.id)

                        await self._unsubscribe_on(socket, message.id, message.subscription_id)
                    else:
                        self._ids[message.id] = message.subscription_id

                refusal = self._refusal(message) if isinstance(message, ErrorMessage) else None

                if refusal is not None:
                    self._ended = True  # before ``_deliver``, which waits while the queue is full

                await self._deliver(state, message)

                if refusal is not None:
                    raise refusal
        finally:
            if renewal is not None:
                renewal.cancel()

    def _refusal(self, message: ErrorMessage) -> Optional[StreamSubscriptionRefusedError]:
        """The error that ends the stream when ``message`` refuses a subscribe and no subscription is left, else ``None``."""
        refused = next((subscription for command_id, subscription in self._subscriptions if command_id == message.id), self._given_up.get(str(message.id)))

        if refused is None:  # it answers another command, or a subscription that was unsubscribed meanwhile
            return None

        self._refused.add(str(message.id))

        if any(command_id not in self._refused for command_id, _ in self._subscriptions):
            return None

        what = ", ".join(refused.channels) + (f" of {', '.join(refused.symbols)}" if refused.symbols else "")

        return StreamSubscriptionRefusedError(
            f"{self._endpoint}: the subscription to {what} was refused: {message.message or message.code} ({message.code}). No other subscription is left, so the stream ended.",
            subscription=refused,
            code=message.code,
        )

    async def _deliver(self, state: "_Link", message: Message) -> None:
        """Queues a message for the caller. While the queue is full nothing is read from the socket, so that time is not silence."""
        assert self._mailbox is not None
        state.blocked = True

        try:
            await self._mailbox.put(message)
        finally:
            state.blocked = False
            state.seen = self._clock.monotonic()

    async def _subscribe_all(self, socket: Socket, hello: Hello) -> None:
        self._ids.clear()
        self._refused.clear()
        self._given_up.clear()
        self._awaiting.clear()
        self._resend.clear()
        self._queued.clear()
        self._over.clear()
        self._over.update(self._narrow(self._access.greeted(hello.accounts)))  # what was taken away while disconnected
        subscriptions = list(self._subscriptions)
        self._ever_greeted = True
        self._greeted = True  # from here ``subscribe`` sends its own: it is not in the list taken above

        if self._commands is not None:
            self._commands.queue.extend(self._subscribing(command_id) for command_id, _ in subscriptions)
            await self._flush(socket, self._commands)

    async def _keepalive(self, socket: Socket, state: "_Link") -> None:
        """A JSON ping every ``ping_interval``; a socket that was silent for ``silence_timeout`` is dead and is closed."""
        number = 0
        ping_at = self._clock.monotonic() + self._ping_interval

        while True:
            # Wake for whichever comes first: the next ping, or the moment the socket has been silent too long.
            # While the consumer is behind nothing is read, so look again a silence later.
            heard = self._clock.monotonic() if state.blocked else state.seen
            wake = min(ping_at, heard + self._silence_timeout)
            await self._clock.sleep(max(wake - self._clock.monotonic(), 0.01))

            if not state.blocked and self._clock.monotonic() - state.seen >= self._silence_timeout:
                state.silent = True
                logger.debug("%s stream silent, reconnecting", self._endpoint)
                await socket.close(1000)

                return

            if self._clock.monotonic() < ping_at:
                continue

            ping_at = self._clock.monotonic() + self._ping_interval
            number += 1

            try:
                await socket.send(json.dumps({"op": "ping", "id": f"p{number}"}))
            except (SocketClosed, OSError):
                return

    async def _renew(self, socket: Socket, expires_at: datetime) -> None:
        """Opens a new session shortly before this one ends and hands this endpoint's new ticket to the socket."""
        left = expires_at.timestamp() - self._clock.time()
        # Never sooner than half the life left: a session shorter than ``renew_before`` must not renew in a loop.
        await self._clock.sleep(max(left - self._renew_before, left / 2, _MIN_RENEW_WAIT))

        while True:
            pause = 30.0

            try:
                session = await self._open_session()
                endpoint = getattr(session.endpoints, self._endpoint, None)

                if endpoint is not None:
                    renewal = {"op": "reauthorize", "id": "r1", "ticket": endpoint.ticket}
                    await self._post(socket, partial(dict, renewal), first=True)  # before the subscriptions that wait: the session ends on time

                return
            except (RateLimitError, ServerError, APIConnectionError, APITimeoutError) as failed:
                pause = max(pause, min(getattr(failed, "retry_after", None) or 0.0, _LONGEST_RETRY_AFTER))  # try again later, as late as the API asked
            except ConfigurationError as failed:
                if not getattr(failed, "from_token_provider", False):
                    return
            except ApiError as failed:
                if not _may_answer_next_time(failed):
                    return
            except (TradersPostError, SocketClosed, OSError):
                return  # a refusal a retry cannot fix, or a socket that is gone: the session ends on its own and the loop reconnects

            if self._clock.time() >= expires_at.timestamp():
                return

            await self._clock.sleep(pause)


def _missing_endpoint(endpoint: str) -> str:
    """Why a session has no ``endpoint``: ``market`` follows the token's scope, ``trading`` also needs an account that carries orders and positions."""
    if endpoint == "trading":
        return (
            "The session has no trading endpoint: the token has no stream:trading scope, or none of its accounts carries orders and positions "
            "(TradersPost Paper carries quotes only; a broker's own paper account streams orders and positions). "
            "Use a broker account that streams, or REST polling. A market stream still runs for quotes."
        )

    return f"The session has no {endpoint} endpoint: the token has no stream:market scope."


def _may_answer_next_time(error: ApiError) -> bool:
    """Whether a session request is worth repeating: the API timed out (408), or said yes with an answer that could not be read."""
    return error.status == 408 or (error.status is not None and 200 <= error.status < 300)


def _untrusted_certificate(error: BaseException) -> bool:
    """Whether a failed request failed because the server's certificate is not trusted: the TLS error is somewhere in the chain of causes."""
    seen: List[int] = []
    current: Optional[BaseException] = error

    while current is not None and id(current) not in seen:
        if isinstance(current, _ssl.SSLCertVerificationError):
            return True

        seen.append(id(current))
        current = current.__cause__  # not ``__context__``: that can be an error the caller was handling, which is not this call's

    return False


def _subscription_of(
    subscription: Optional[Subscription],
    channel: Optional[str],
    channels: Optional[Union[str, Sequence[str]]],
    symbols: Optional[Union[str, Sequence[str]]],
    accounts: Union[str, Sequence[str]],
    sources: Optional[Union[str, Sequence[str]]],
    asset_classes: Optional[Union[str, Sequence[str]]],
    events: Optional[Union[str, Sequence[str]]],
    min_interval_ms: Optional[int],
) -> Subscription:
    """The subscription of ``subscribe``: the object, or the one the keywords describe (not both)."""
    given = accounts != "all" or any(value is not None for value in (channel, channels, symbols, sources, asset_classes, events, min_interval_ms))

    if subscription is not None:
        if given:
            raise InvalidArgumentError("Pass a Subscription or keywords (channel=, symbols=...), not both.")

        return subscription

    return Subscription.of(
        channel,
        channels=channels,
        symbols=symbols,
        accounts=accounts,
        sources=sources,
        asset_classes=asset_classes,
        events=events,
        min_interval_ms=min_interval_ms,
    )


@dataclass
class _Link:
    seen: float
    wait: float = 0.0
    silent: bool = False
    blocked: bool = False


def _reconnect_after(reason: str) -> float:
    try:
        document = json.loads(reason)

        return float(document.get("reconnect_after_ms", 0)) / 1000 if isinstance(document, dict) else 0.0
    except (ValueError, TypeError, RecursionError):
        return 0.0


class SyncStream:
    """The blocking twin of :class:`Stream`, for code that does not use ``asyncio``: ``for message in client.stream(...)``.

    It runs the stream on an event loop in a background thread. Close it (or leave the ``with``) to stop the thread.
    """

    def __init__(self, build: Callable[[asyncio.AbstractEventLoop], Stream], *, on_close: Optional[Callable[["SyncStream"], None]] = None) -> None:
        self._on_close = on_close
        self._loop = asyncio.new_event_loop()
        self._thread = threading.Thread(target=self._loop.run_forever, name="traderspost-stream", daemon=True)
        self._thread.start()
        self._closed = False
        self._stream = build(self._loop)

    def _call(self, coroutine: Awaitable[Any]) -> Any:
        return asyncio.run_coroutine_threadsafe(_wrap(coroutine), self._loop).result()

    def __enter__(self) -> "SyncStream":
        self._call(self._stream.start())

        return self

    def __exit__(self, exc_type: Optional[type[BaseException]], exc: Optional[BaseException], traceback: Optional[TracebackType]) -> None:
        self.close()

    def __iter__(self) -> Iterator[Message]:
        return self

    def __next__(self) -> Message:
        if self._closed:
            raise StopIteration

        try:
            message: Message = self._call(self._stream.__anext__())
        except StopAsyncIteration:
            raise StopIteration from None

        return message

    @property
    def dropped_quotes(self) -> int:
        return self._stream.dropped_quotes

    @property
    def close_code(self) -> Optional[int]:
        return self._stream.close_code

    def subscribe(
        self,
        subscription: Optional[Subscription] = None,
        /,
        *,
        channel: Optional[str] = None,
        channels: Optional[Union[str, Sequence[str]]] = None,
        symbols: Optional[Union[str, Sequence[str]]] = None,
        accounts: Union[str, Sequence[str]] = "all",
        sources: Optional[Union[str, Sequence[str]]] = None,
        asset_classes: Optional[Union[str, Sequence[str]]] = None,
        events: Optional[Union[str, Sequence[str]]] = None,
        min_interval_ms: Optional[int] = None,
    ) -> Subscription:
        """Like :meth:`Stream.subscribe`: a :class:`Subscription`, or ``channel="quotes", symbols=[...]`` as keywords. Answers the subscription."""
        if self._closed:
            raise InvalidArgumentError("The stream has ended: make a new one with client.stream().")

        made: Subscription = self._call(
            self._stream.subscribe(
                subscription,
                channel=channel,
                channels=channels,
                symbols=symbols,
                accounts=accounts,
                sources=sources,
                asset_classes=asset_classes,
                events=events,
                min_interval_ms=min_interval_ms,
            )
        )

        return made

    def unsubscribe(self, subscription: Subscription) -> None:
        self._call(self._stream.unsubscribe(subscription))

    def resync(self, subscription: Subscription) -> None:
        self._call(self._stream.resync(subscription))

    def close(self) -> None:
        """Ends the stream and its thread. It is safe to call twice."""
        if self._closed:
            return

        self._closed = True

        try:
            self._call(self._stream.close())
        finally:
            self._loop.call_soon_threadsafe(self._loop.stop)
            self._thread.join(timeout=10)

            if not self._thread.is_alive():
                self._loop.close()

            if self._on_close is not None:
                self._on_close(self)


async def _wrap(awaitable: Awaitable[Any]) -> Any:
    return await awaitable

