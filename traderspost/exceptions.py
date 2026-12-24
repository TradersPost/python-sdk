"""The errors the client raises. Catch :class:`TradersPostError` for every failure of a call, or a subclass for one kind::

    try:
        client.strategies.get(strategy_id)
    except NotFoundError:
        ...
    except RateLimitError as error:
        time.sleep(error.retry_after or 1)
    except ApiError as error:
        print(error.status, error.code, error.request_id)
    except TradersPostError as error:  # no answer, a timeout, a bad argument
        print(error.message, error.outcome_unknown)

Switch on ``code`` (``not_found``, ``validation_failed``, ``rate_limited``...), never on ``message``: its wording can change.
"""

from __future__ import annotations

import json
from dataclasses import dataclass
from typing import Any, List, Mapping, Optional

from traderspost._generated.models.field_error import FieldError
from traderspost._generated.models.problem import Problem
from traderspost._generated.models.problem_error import ProblemError

__all__ = [
    "APIConnectionError",
    "APITimeoutError",
    "ApiError",
    "AuthenticationError",
    "BadRequestError",
    "ConfigurationError",
    "ConflictError",
    "NotFoundError",
    "PaymentRequiredError",
    "PermissionDeniedError",
    "FieldIssue",
    "InvalidArgumentError",
    "Problem",
    "RateLimitError",
    "ServerError",
    "StreamClosedError",
    "StreamFatalError",
    "StreamReplacedError",
    "StreamSubscriptionRefusedError",
    "TradersPostError",
    "ValidationFailedError",
]


def _alias_field() -> None:
    """The generated ``FieldError`` calls its ``field`` member ``var_field``; ``problem.errors[0].field`` works too."""
    FieldError.field = property(lambda self: self.var_field)  # type: ignore[attr-defined]
    ProblemError.field = property(lambda self: getattr(self.actual_instance, "field", None))  # type: ignore[attr-defined]


_alias_field()


@dataclass(frozen=True)
class FieldIssue:
    """One thing that was not valid in a request: the ``field`` as you wrote it (``accounts[0].mode``) and why."""

    field: str
    message: str


class TradersPostError(Exception):
    """The root of every error of this client: catch it for any failure, or one of the branches below.

    ::

        TradersPostError
        +-- ApiError                the API answered with an error status (``status``, ``headers``, ``problem``, ``body``...)
        |   +-- BadRequestError         400
        |   +-- AuthenticationError     401
        |   +-- PaymentRequiredError    402
        |   +-- PermissionDeniedError   403 (``required_scopes``)
        |   +-- NotFoundError           404
        |   +-- ConflictError           409
        |   +-- ValidationFailedError   422 (``errors`` lists the refused fields)
        |   +-- RateLimitError          429
        |   +-- ServerError             5xx
        |       any other status (405, 410, 413...) is an ApiError itself
        +-- APIConnectionError      no whole answer came (refused, reset, DNS, TLS, cut off); ``__cause__`` is the underlying error
        +-- APITimeoutError         the deadline passed (headers or body); ``__cause__`` is the underlying error
        +-- ConfigurationError      the client was built wrongly (no token, a bad base URL): nothing was sent
        +-- InvalidArgumentError    something you passed or built is not valid: nothing was sent
        +-- StreamClosedError       a stream ended and is not reconnected

    Attributes (on every error):
        message: What happened, in a sentence (the problem's ``detail``, else its ``title``).
        code: The API's stable problem code (``not_found``, ``validation_failed``...), when the answer had one.
        errors: What was not valid, one :class:`FieldIssue` per problem (a 422, or an :class:`InvalidArgumentError`).
        retryable: Advisory, see below.
        outcome_unknown: Advisory, see below.

    The client **never retries** a call: you decide, from ``status``, ``code``, ``retry_after`` (seconds, from ``Retry-After`` as a
    number or a date; ``None`` when absent), ``headers`` and ``body`` of an :class:`ApiError`.

    ``retryable`` only says whether repeating the same call is safe (a write: with the same ``idempotency_key``). A read: after a 429,
    502, 503 or 504, or when no whole answer came (a timeout included). A write: after a 429, after a 503 with ``Retry-After`` that does not
    say ``outcome_unknown`` and is not ``Idempotency-Key-Kept: true`` and whose body could be read, and after a connection that failed before the request was sent;
    an order or position write (it acts at a broker) after a 429 or such a connection failure only, never after a 503. It is **false**
    for every other failure of a write and for every other 4xx. It is a hint: nothing is repeated for you.

    ``outcome_unknown`` is true only for a **write** (POST, PUT, PATCH, DELETE) that may have been applied and for which there is no
    definitive answer: a timeout or a lost connection after the request was sent, a stalled body, a bare 502, 503 or 504 (a 503 without
    ``Retry-After``, or one that says ``outcome_unknown`` or ``Idempotency-Key-Kept: true``), a 408, any 5xx of an order or position write (it
    acts at a broker), a 5xx of any write whose compressed body cannot be read,
    a 409 ``idempotency_in_progress`` or with no code, and a success answer that cannot be read. Otherwise it is never true for
    a read, for any other 4xx, or for a failure before the request was sent. An answer to a write whose body says ``outcome_unknown: true`` is
    believed whatever its status; a preview (dry run) is never unknown. ``retryable`` and ``outcome_unknown`` are never both true.
    A write answered 409 ``idempotency_in_progress`` (its key is in progress or kept) is unknown too: that answer does not say whether
    the first call was applied.
    A write answered with ``Idempotency-Key-Kept: true`` is unknown and not retryable, whatever its status.
    When ``outcome_unknown`` is true the call may have been applied: read the state, or repeat it with the same idempotency key; never
    repeat it with a new key.
    """

    def __init__(
        self,
        message: str,
        *,
        code: Optional[str] = None,
        errors: Optional[List[FieldIssue]] = None,
        retryable: bool = False,
        outcome_unknown: bool = False,
    ) -> None:
        super().__init__(message)
        self.message = message
        self.code = code
        self.errors: List[FieldIssue] = list(errors or [])
        self._retryable = retryable and not outcome_unknown
        self._outcome_unknown = outcome_unknown

    @property
    def retryable(self) -> bool:
        """Advisory: whether repeating the same call is safe (a write: with the same ``idempotency_key``). The client itself never retries;
        the caller decides. See the class docstring for when it is true."""
        return self._retryable

    @property
    def outcome_unknown(self) -> bool:
        """Whether a write may have been applied with no definitive answer: read the state, or repeat it with the same idempotency key;
        never with a new one. Never true together with :attr:`retryable`. See the class docstring."""
        return self._outcome_unknown

    def __str__(self) -> str:
        return self.message

    def __repr__(self) -> str:
        return f"{type(self).__name__}(code={self.code!r}, message={self.message!r})"


class _CallFailure(TradersPostError):
    """What an error of a call made to the API knows beyond the root: the idempotency key a write went with."""

    def __init__(self, message: str, *, idempotency_key: Optional[str] = None, **details: Any) -> None:
        super().__init__(message, **details)
        self.idempotency_key = idempotency_key


class ApiError(_CallFailure):
    """The API answered with an error status. Any status without a class of its own (405, 410, 413...) is raised as this one.

    Attributes:
        status: The HTTP status.
        problem: The parsed ``application/problem+json`` body, when the answer was one.
        request_id: The id to quote to support (from the problem, else the ``X-Request-Id`` header).
        retry_after: Seconds the API asks to wait before trying again, when it said so.
        headers: The response headers, lower-cased names.
        body: The raw text of the answer's body (what ``problem`` was parsed from). ``None`` for a success answer of an operation whose
            answer holds a secret (a webhook address, a stream ticket): no error keeps it.
        idempotency_key: For a write, the ``Idempotency-Key`` that was sent (yours, or the one the client made). Send it again with
            ``idempotency_key=error.idempotency_key`` to repeat the call without doing it twice.
    """

    def __init__(
        self,
        message: str,
        *,
        status: int,
        problem: Optional[Problem] = None,
        request_id: Optional[str] = None,
        retry_after: Optional[float] = None,
        headers: Optional[Mapping[str, str]] = None,
        body: Optional[str] = None,
        **details: Any,
    ) -> None:
        super().__init__(message, **details)
        self.status = status
        self.problem = problem
        self.request_id = request_id
        self.retry_after = retry_after
        self.headers: Mapping[str, str] = dict(headers or {})
        self.body = body

    @property
    def idempotency_key_kept(self) -> bool:
        """Whether the API kept this call's ``Idempotency-Key`` (``Idempotency-Key-Kept: true``): the key is spent, so send the same request
        again only with a new key, and only after you read the state (the orders, the positions) to see whether the first one took effect."""
        return self.headers.get("idempotency-key-kept", "").lower() == "true"

    def __str__(self) -> str:
        return f"{self.status} {self.code}: {self.message}" if self.code else f"{self.status}: {self.message}"

    def __repr__(self) -> str:
        return f"{type(self).__name__}(status={self.status!r}, code={self.code!r}, message={self.message!r}, request_id={self.request_id!r})"


class ConfigurationError(TradersPostError, ValueError):
    """The client was built without what it needs (no token) or with a value it cannot use. It is not an :class:`ApiError`: nothing was sent."""


class InvalidArgumentError(TradersPostError, ValueError):
    """Something you built or passed is not valid (a wrong type, a limit out of range, a malformed id, a model such as
    ``CreateOrderInput(quantity=10.5)``). Nothing was sent. ``errors`` lists each field (:class:`FieldIssue`), as a 422 does.

    It is a :class:`TradersPostError` (and a ``ValueError``, as the ``pydantic.ValidationError`` it replaces is), so one
    ``except TradersPostError`` covers the input you built, the call, and the answer.
    """


class BadRequestError(ApiError):
    """400: the request is malformed (an invalid cursor, for example). A 422 is a :class:`ValidationFailedError`, not a kind of this one."""


class AuthenticationError(ApiError):
    """401: the token is missing, invalid or expired."""


class PaymentRequiredError(ApiError):
    """402: the account's plan does not include this (``api_plan_required``...)."""


class PermissionDeniedError(ApiError):
    """403: the token lacks a scope (``required_scopes``) or may not do this."""

    @property
    def required_scopes(self) -> List[str]:
        """The scopes the call needed, when the answer says so (a 403 for a missing scope)."""
        try:
            fields = json.loads(self.body or "")
        except (ValueError, RecursionError):
            return []
        scopes = fields.get("required_scopes") if isinstance(fields, dict) else None

        return [scope for scope in scopes if isinstance(scope, str)] if isinstance(scopes, list) else []


class NotFoundError(ApiError):
    """404: the thing does not exist, or is not the account's."""


class ConflictError(ApiError):
    """409: the request conflicts with the state of the thing (an idempotency key in progress, a locked entry...)."""


class ValidationFailedError(ApiError):
    """422: the request was refused for what it says; ``errors`` lists the fields (``field``, ``message``)."""


class RateLimitError(ApiError):
    """429: too many requests; ``retry_after`` is the seconds to wait. ``retryable`` is true: nothing was applied. Wait ``retry_after`` seconds, then repeat the call yourself."""

    def __init__(self, message: str, **details: Any) -> None:
        details["retryable"] = True  # dropped by the root when the server says the outcome is unknown
        super().__init__(message, **details)


class ServerError(ApiError):
    """5xx: TradersPost or the broker failed. The call may or may not have been applied: read the state before repeating a write
    (``retryable`` is true for a read after a 502, 503 or 504, and for a write that does not act at a broker only after a 503 with ``Retry-After``;
    a bare 502, 503 or 504 on a write, and any 5xx on an order or position write, says ``outcome_unknown``)."""


class APIConnectionError(_CallFailure):
    """No whole answer came: the connection failed, was reset or was refused, or the answer began and was cut off. ``__cause__`` is the underlying error.
    ``retryable`` is true for a read, and for a write only when the request was never sent; a write that may have been sent says ``outcome_unknown``."""


class APITimeoutError(_CallFailure):
    """No whole answer came in time (``timeout=`` of the client or of the call; headers and body together). ``__cause__`` is the underlying error.
    For a write, ``outcome_unknown`` is true unless the connection was never made."""


class StreamClosedError(TradersPostError):
    """A stream ended and is not reconnected. ``close_code`` is the WebSocket close code the server sent, ``reason`` the ``goodbye`` reason."""

    def __init__(self, message: str, *, close_code: Optional[int] = None, reason: Optional[str] = None) -> None:
        super().__init__(message, code=reason)
        self.close_code = close_code
        self.reason = reason


class StreamFatalError(StreamClosedError):
    """The server refused the stream for good: ``4400`` (a protocol error: fix the client) or ``4403`` (access removed). It is never retried.

    ``status`` is the HTTP status of a refused WebSocket handshake, ``None`` when the stream ended for another reason."""

    def __init__(self, message: str, *, close_code: Optional[int] = None, reason: Optional[str] = None, status: Optional[int] = None) -> None:
        super().__init__(message, close_code=close_code, reason=reason)
        self.status = status


class StreamSubscriptionRefusedError(StreamClosedError):
    """The server refused a subscription and the stream has no other one, accepted or waiting, so there is nothing left to receive.
    ``subscription`` is the :class:`~traderspost.streaming.Subscription` that was refused, ``code`` the server's (``not_found``,
    ``insufficient_scope``, ``limit_exceeded``...). While another subscription is live, a refusal is only an ``ErrorMessage``."""

    def __init__(self, message: str, *, subscription: Any, code: str) -> None:
        super().__init__(message, reason=code)
        self.subscription = subscription


class StreamReplacedError(StreamClosedError):
    """``4409``: a newer connection of the same credential replaced this one. It is not reconnected unless ``reconnect_on_replaced=True``."""


def error_for(status: int, message: str, **details: Any) -> ApiError:
    """The error class for an HTTP status."""
    cls: type[ApiError]

    if status == 400:
        cls = BadRequestError
    elif status == 401:
        cls = AuthenticationError
    elif status == 402:
        cls = PaymentRequiredError
    elif status == 403:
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
        cls = ApiError

    return cls(message, status=status, **details)
