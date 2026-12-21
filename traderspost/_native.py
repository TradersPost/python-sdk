"""How the generated ``Async*`` operations await their request without a thread.

An operation builds its request, sends it and reads the answer, all in one synchronous generated call. The asynchronous client runs
that same call twice on the event loop's thread: the first time the transport does not send, it stops the call with :class:`_Needs`
(the request is built, with its Idempotency-Key); :func:`run` awaits the request on ``httpx`` (so cancelling the awaiting task cancels
the request), then runs the call again, and now the transport answers with what came, or raises what failed, through the same code
that maps answers and failures to the SDK's errors and sets ``retryable``. No worker thread is involved.
"""

from __future__ import annotations

from contextvars import ContextVar
from dataclasses import dataclass
from typing import Any, Awaitable, Callable, Optional, TypeVar

T = TypeVar("T")


class _Needs(BaseException):
    """Raised by the asynchronous transport on the first pass: carries how to send the request it was asked for."""

    def __init__(self, send: Callable[[], Awaitable[Any]], key: Optional[str]) -> None:
        super().__init__()
        self.send = send
        self.key = key


@dataclass(frozen=True)
class _Replay:
    """What the awaited request came to: an answer, or the transport error to raise; and the key it was sent with."""

    outcome: Any
    key: Optional[str]


_REPLAY: ContextVar[Optional[_Replay]] = ContextVar("traderspost_replay", default=None)


async def run(call: Callable[..., T], *args: Any, **kwargs: Any) -> T:
    """Awaits the synchronous operation ``call`` natively: see the module docstring."""
    try:
        return call(*args, **kwargs)
    except _Needs as needs:
        outcome = await needs.send()  # cancelling the task here cancels the request in flight
        key = needs.key

    token = _REPLAY.set(_Replay(outcome, key))

    try:
        return call(*args, **kwargs)
    finally:
        _REPLAY.reset(token)
