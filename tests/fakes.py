"""A fake gateway and a fake clock: streaming tests need no network and no real time."""

import asyncio
import heapq
import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple, Union

from traderspost.models import StreamingSession
from traderspost.streaming import Socket, SocketClosed

WALL_START = 1_800_000_000.0


class FakeClock:
    """Virtual time: ``sleep`` waits until ``advance`` moves the clock past it."""

    def __init__(self) -> None:
        self.now = 0.0
        self._sleepers: List[Tuple[float, int, "asyncio.Future[None]"]] = []
        self._counter = 0

    def monotonic(self) -> float:
        return self.now

    def time(self) -> float:
        return WALL_START + self.now

    def iso(self, seconds_from_now: float) -> str:
        return datetime.fromtimestamp(self.time() + seconds_from_now, timezone.utc).isoformat().replace("+00:00", "Z")

    async def sleep(self, seconds: float) -> None:
        future: "asyncio.Future[None]" = asyncio.get_running_loop().create_future()
        self._counter += 1
        heapq.heappush(self._sleepers, (self.now + max(seconds, 0.0), self._counter, future))
        await future

    async def settle(self) -> None:
        for _ in range(30):
            await asyncio.sleep(0)

    async def advance(self, seconds: float) -> None:
        target = self.now + seconds
        await self.settle()

        while self._sleepers and self._sleepers[0][0] <= target:
            due, _, future = heapq.heappop(self._sleepers)
            self.now = max(self.now, due)

            if not future.done():
                future.set_result(None)
            await self.settle()

        self.now = target
        await self.settle()


class FakeSocket:
    def __init__(self) -> None:
        self.incoming: "asyncio.Queue[Union[str, SocketClosed]]" = asyncio.Queue()
        self.sent: List[Dict[str, Any]] = []
        self.closed_with: Optional[int] = None

    def push(self, message: Dict[str, Any]) -> None:
        self.incoming.put_nowait(json.dumps(message))

    def push_raw(self, frame: str) -> None:
        self.incoming.put_nowait(frame)

    def end(self, code: int, reason: str = "") -> None:
        self.incoming.put_nowait(SocketClosed(code, reason))

    async def recv(self) -> Union[str, bytes]:
        item = await self.incoming.get()

        if isinstance(item, SocketClosed):
            raise item

        return item

    async def send(self, data: str) -> None:
        self.sent.append(json.loads(data))

    async def close(self, code: int = 1000) -> None:
        if self.closed_with is None:
            self.closed_with = code
            self.incoming.put_nowait(SocketClosed(code))

    def ops(self, op: str) -> List[Dict[str, Any]]:
        return [command for command in self.sent if command.get("op") == op]


class FakeGateway:
    """Opens sessions (a new ticket every time) and sockets, and records what the stream asked for."""

    def __init__(self, clock: FakeClock, endpoint: str = "market") -> None:
        self.clock = clock
        self.endpoint = endpoint
        self.sessions = 0
        self.connects: List[Tuple[str, str, str]] = []
        self.sockets: List[FakeSocket] = []
        self.refuse: List[Exception] = []
        self.session_errors: List[Exception] = []
        self.both = False
        self.accounts: List[Dict[str, Any]] = []
        self.ticket_life = 60.0

    def make_session(self) -> StreamingSession:
        """One session request, as the API answers it: a new ticket per endpoint (``both`` adds the other endpoint's)."""
        self.sessions += 1

        if self.session_errors:
            raise self.session_errors.pop(0)

        expires_at = self.clock.iso(self.ticket_life)
        endpoints = {self.endpoint: {"url": f"wss://stream.test/{self.endpoint}", "ticket": f"ticket-{self.sessions}", "expires_at": expires_at}}

        if self.both:
            other = "trading" if self.endpoint == "market" else "market"
            endpoints[other] = {"url": f"wss://stream.test/{other}", "ticket": f"ticket-{self.sessions}-{other}", "expires_at": expires_at}

        return StreamingSession.model_validate(
            {
                "subprotocol": "traderspost.v1",
                "endpoints": endpoints,
                "accounts": self.accounts,
                "limits": {"max_connections": 2, "max_subscriptions": 25, "max_symbols": 100, "max_message_bytes": 16384},
            }
        )

    async def open_session(self) -> StreamingSession:
        return self.make_session()

    async def connect(self, url: str, subprotocol: str, ticket: str) -> Socket:
        self.connects.append((url, subprotocol, ticket))

        if self.refuse:
            raise self.refuse.pop(0)

        socket = FakeSocket()
        self.sockets.append(socket)

        return socket

    def hello(self, expires_in: float = 900.0) -> Dict[str, Any]:
        return {
            "type": "hello",
            "ts": self.clock.iso(0),
            "protocol": "traderspost.stream.v1",
            "session_id": "ses_1",
            "expires_at": self.clock.iso(expires_in),
            "heartbeat_interval_ms": 25000,
            "limits": {"max_subscriptions": 25, "max_symbols": 100, "max_message_bytes": 16384},
            "accounts": self.accounts,
            "sources": [],
        }


def quote(symbol: str = "AAPL", bid: str = "10.5") -> Dict[str, Any]:
    return {
        "type": "quote",
        "ts": "2027-01-01T00:00:00Z",
        "subscriptions": ["sub_1"],
        "source": {"source": "massive"},
        "data": {"symbol": symbol, "asset_class": "us_equity", "bid": bid, "ask": "10.6", "last": None, "mark": None, "quoted_at": None, "status": "realtime", "source": "massive"},
    }


def shared_frames() -> List[Dict[str, Any]]:
    """The real gateway frames every SDK is tested against (``real_frames.json``, the same file in each, from ``contract/real-frames.json``):
    each entry has the ``frame``, its ``endpoint`` and the facts every SDK asserts about it (``expect``)."""
    return list(json.loads((Path(__file__).parent / "real_frames.json").read_text())["frames"])


def real_frames() -> List[Dict[str, Any]]:
    """Frames the real gateway sent for a paper Alpaca account (ids replaced), in the order it sent them."""
    return [entry["frame"] for entry in shared_frames()]


def real_frame(kind: str, event: Optional[str] = None) -> Dict[str, Any]:
    """The real frame of a type (and an order event, or a snapshot's stream)."""
    for frame in real_frames():
        if frame["type"] == kind and (event is None or event in (frame.get("event"), frame.get("stream"))):
            return frame

    raise LookupError(f"no real {kind} frame {event}")


def order(seq: int) -> Dict[str, Any]:
    """A real ``filled`` order frame with another ``seq``."""
    frame = real_frame("order", "filled")
    frame["seq"] = seq

    return frame
