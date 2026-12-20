"""The errors the client raises. Catch :class:`TradersPostError` for every failure of a call, or a subclass for one kind::

    try:
        client.strategies.get(strategy_id)
    except NotFoundError:
        ...
    except RateLimitError as error:
        time.sleep(error.retry_after or 1)
    except TradersPostError as error:
        print(error.status, error.code, error.request_id)

Switch on ``code`` (``not_found``, ``validation_failed``, ``rate_limited``...), never on ``message``: its wording can change.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, List, Mapping, Optional

from traderspost._generated.models.field_error import FieldError
from traderspost._generated.models.problem import Problem
from traderspost._generated.models.problem_errors_inner import ProblemErrorsInner

__all__ = [
    "APIConnectionError",
    "APITimeoutError",
    "AuthenticationError",
    "ConfigurationError",
    "ConflictError",
    "NotFoundError",
    "PermissionDeniedError",
    "FieldIssue",
    "InvalidArgumentError",
    "Problem",
    "RateLimitError",
    "ServerError",
    "StreamClosedError",
    "StreamFatalError",
    "StreamReplacedError",
    "TradersPostError",
    "ValidationFailedError",
]


def _alias_field() -> None:
    """The generated ``FieldError`` calls its ``field`` member ``var_field``; ``problem.errors[0].field`` works too."""
    FieldError.field = property(lambda self: self.var_field)  # type: ignore[attr-defined]
    ProblemErrorsInner.field = property(lambda self: getattr(self.actual_instance, "field", None))  # type: ignore[attr-defined]


_alias_field()


@dataclass(frozen=True)
class FieldIssue:
    """One thing that was not valid in a request: the ``field`` as you wrote it (``accounts[0].mode``) and why."""

    field: str
    message: str


class TradersPostError(Exception):
    """Base of every error of this client.

    Attributes:
        message: What happened, in a sentence (the problem's ``detail``, else its ``title``).
        status: The HTTP status, or ``None`` when no answer came (:class:`APIConnectionError`).
        code: The API's stable problem code (``not_found``, ``validation_failed``...), when the answer had one.
        problem: The parsed ``application/problem+json`` body, when the answer was one.
        request_id: The id to quote to support (from the problem, else the ``X-Request-Id`` header).
        retry_after: Seconds the API asks to wait before trying again, when it said so.
        headers: The response headers, lower-cased names.
        errors: What was not valid, one :class:`FieldIssue` per problem, on a 422.
    """

    def __init__(
        self,
        message: str,
        *,
        status: Optional[int] = None,
        code: Optional[str] = None,
        problem: Optional[Problem] = None,
        request_id: Optional[str] = None,
        retry_after: Optional[float] = None,
        headers: Optional[Mapping[str, str]] = None,
        errors: Optional[List[FieldIssue]] = None,
    ) -> None:
        super().__init__(message)
        self.message = message
        self.status = status
        self.code = code
        self.problem = problem
        self.request_id = request_id
        self.retry_after = retry_after
        self.headers: Mapping[str, str] = dict(headers or {})
        self.errors: List[FieldIssue] = list(errors or [])

    @property
    def retryable(self) -> bool:
        """Whether trying the same call again can succeed: a rate limit, a server error or a connection that failed."""
        return False

    @property
    def idempotency_key_kept(self) -> bool:
        """Whether the API kept this call's ``Idempotency-Key`` (``Idempotency-Key-Kept: true``): the key is spent, so send the same request
        again only with a new key, and only after you read the state (the orders, the positions) to see whether the first one took effect."""
        return self.headers.get("idempotency-key-kept", "").lower() == "true"

    def __str__(self) -> str:
        if self.status is None:
            return self.message
        return f"{self.status} {self.code}: {self.message}" if self.code else f"{self.status}: {self.message}"

    def __repr__(self) -> str:
        return f"{type(self).__name__}(status={self.status!r}, code={self.code!r}, message={self.message!r}, request_id={self.request_id!r})"


class ConfigurationError(TradersPostError, ValueError):
    """The client was built without what it needs (no token) or with a value it cannot use."""


class InvalidArgumentError(TradersPostError, ValueError):
    """Something you built or passed is not valid (a wrong type, a limit out of range, a malformed id, a model such as
    ``CreateOrderInput(quantity=10)``). Nothing was sent. ``errors`` lists each field (:class:`FieldIssue`), as a 422 does.

    It is a :class:`TradersPostError` (and a ``ValueError``, as the ``pydantic.ValidationError`` it replaces is), so one
    ``except TradersPostError`` covers the input you built, the call, and the answer.
    """


class AuthenticationError(TradersPostError):
    """401: the token is missing, invalid or expired."""


class PermissionDeniedError(TradersPostError):
    """403 (the token lacks a scope: see ``problem.required_scopes``) or 402 (the account's plan does not include this)."""


class NotFoundError(TradersPostError):
    """404: the thing does not exist, or is not the account's."""


class ConflictError(TradersPostError):
    """409: the request conflicts with the state of the thing (an idempotency key in progress, a locked entry...)."""


class ValidationFailedError(TradersPostError):
    """422: the request was refused for what it says; ``errors`` lists the fields (``field``, ``message``)."""


class RateLimitError(TradersPostError):
    """429: too many requests; ``retry_after`` is the seconds to wait."""

    @property
    def retryable(self) -> bool:
        return True


class ServerError(TradersPostError):
    """5xx: TradersPost or the broker failed. The call may or may not have been applied: read the state before repeating a write."""

    @property
    def retryable(self) -> bool:
        return True


class APIConnectionError(TradersPostError):
    """No answer came: the connection failed, was reset or was refused."""

    @property
    def retryable(self) -> bool:
        return True


class APITimeoutError(APIConnectionError):
    """No answer came in time (``timeout=`` of the client)."""


class StreamClosedError(TradersPostError):
    """A stream ended and is not reconnected. ``close_code`` is the WebSocket close code the server sent, ``reason`` the ``goodbye`` reason."""

    def __init__(self, message: str, *, close_code: Optional[int] = None, reason: Optional[str] = None) -> None:
        super().__init__(message, code=reason)
        self.close_code = close_code
        self.reason = reason


class StreamFatalError(StreamClosedError):
    """The server refused the stream for good: ``4400`` (a protocol error: fix the client) or ``4403`` (access removed). It is never retried."""


class StreamReplacedError(StreamClosedError):
    """``4409``: a newer connection of the same credential replaced this one. It is not reconnected unless ``reconnect_on_replaced=True``."""


def error_for(status: int, message: str, **details: Any) -> TradersPostError:
    """The error class for an HTTP status."""
    if status == 401:
        cls: type[TradersPostError] = AuthenticationError
    elif status in (402, 403):
        cls = PermissionDeniedError
    elif status == 404:
        cls = NotFoundError
    elif status == 409:
        cls = ConflictError
    elif status == 422:
        cls = ValidationFailedError
    elif status == 429:
        cls = RateLimitError
    elif status >= 500:
        cls = ServerError
    else:
        cls = TradersPostError

    return cls(message, status=status, **details)
