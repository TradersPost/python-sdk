"""The options one call can carry (``timeout=``, ``headers=``, ``on_response=``), and what ``on_response`` is given."""

from __future__ import annotations

import email.utils
import math
import re
import time
from contextvars import ContextVar
from dataclasses import dataclass
from typing import Any, Awaitable, Callable, Generic, Mapping, Optional, Tuple, TypeVar, Union

from traderspost.exceptions import FieldIssue, InvalidArgumentError

T = TypeVar("T")

Timeout = Union[float, Tuple[float, float]]

# Names the SDK owns: a per-call header never replaces them (the idempotency key has its own argument).
_PROTECTED = ("authorization", "user-agent", "content-type", "accept", "idempotency-key", "host")


_HEADER_NAME = re.compile(r"[!#$%&'*+\-.^_`|~0-9A-Za-z]+")
_HEADER_VALUE = re.compile(r"[\t\x20-\x7e]*")
_MAX_RETRY_AFTER = 315360000.0  # ten years: a larger wait is not one


def _parse_retry_after(value: Optional[str]) -> Optional[float]:
    """Seconds a ``Retry-After`` header asks for (as seconds or as a date), ``None`` when absent or unreadable."""
    if value is None:
        return None

    try:
        seconds = float(value)
    except ValueError:
        try:
            moment = email.utils.parsedate_to_datetime(value)
        except (TypeError, ValueError, IndexError, OverflowError, OSError):
            return None
        try:
            return min(max(moment.timestamp() - time.time(), 0.0), _MAX_RETRY_AFTER)
        except (ValueError, OverflowError, OSError):
            return None

    return min(seconds, _MAX_RETRY_AFTER) if math.isfinite(seconds) and seconds >= 0 else None


class _Facts:
    """What the headers of an answer say."""

    headers: Mapping[str, str]

    @property
    def request_id(self) -> Optional[str]:
        """The id to quote to support."""
        return self.headers.get("x-request-id")

    @property
    def idempotent_replayed(self) -> bool:
        """Whether the API answered a repeat of an earlier call with the same key instead of doing it again."""
        return self.headers.get("idempotent-replayed", "").lower() == "true"

    @property
    def retry_after(self) -> Optional[float]:
        """Seconds the API asks to wait, when it said so."""
        return _parse_retry_after(self.headers.get("retry-after"))


@dataclass(frozen=True)
class ResponseInfo(_Facts):
    """What ``on_response=`` receives: the status and headers (lower-cased names) of the final answer of the call, an error status included."""

    status: int
    headers: Mapping[str, str]


@dataclass(frozen=True)
class Response(_Facts, Generic[T]):
    """What a call answered, with the facts about the HTTP answer: ``client.with_response(client.orders.create, account_id, order)``."""

    data: T
    status: int
    headers: Mapping[str, str]


@dataclass(frozen=True)
class CallOptions:
    """The options of the call being made: see :func:`call_options`."""

    timeout: Optional[Timeout] = None
    headers: Optional[Mapping[str, str]] = None
    on_response: Optional[Callable[[ResponseInfo], Optional[Awaitable[None]]]] = None  # an awaitable only with `AsyncClient`


CALL_OPTIONS: ContextVar[Optional[CallOptions]] = ContextVar("traderspost_call_options", default=None)


def _bad(name: str, why: str) -> InvalidArgumentError:
    return InvalidArgumentError(f"{name}: {why}", errors=[FieldIssue(name, why)])


def _seconds(value: Any) -> bool:
    if isinstance(value, float):
        return math.isfinite(value) and value > 0

    return isinstance(value, int) and not isinstance(value, bool) and value > 0  # no conversion: a huge int does not fit a float


def call_options(timeout: Any = None, headers: Any = None, on_response: Any = None) -> Optional[CallOptions]:
    """The validated options of one call, ``None`` when it has none. A bad one raises :class:`InvalidArgumentError` before anything is sent."""
    if timeout is None and headers is None and on_response is None:
        return None

    if timeout is not None and not (_seconds(timeout) or (isinstance(timeout, tuple) and len(timeout) == 2 and all(_seconds(part) for part in timeout))):
        raise _bad("timeout", "Input should be a positive number of seconds, or a (connect, read) pair")

    if headers is not None:
        if not isinstance(headers, Mapping) or not all(isinstance(name, str) and isinstance(value, str) for name, value in headers.items()):
            raise _bad("headers", "Input should be a mapping of header names to string values")

        for name, value in headers.items():
            if not _HEADER_NAME.fullmatch(name):
                raise _bad("headers", f"{name!r} is not a header name")

            if not _HEADER_VALUE.fullmatch(value):
                raise _bad("headers", f"the value of {name} should be printable ASCII text")

        refused = [name for name in headers if name.lower() in _PROTECTED]

        if refused:
            raise _bad("headers", f"{refused[0]} is set by the SDK and cannot be replaced (the idempotency key has its own argument)")

    if on_response is not None and not callable(on_response):
        raise _bad("on_response", "Input should be a callable taking the response")

    return CallOptions(timeout, dict(headers) if headers is not None else None, on_response)
