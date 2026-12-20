"""The TradersPost API client: the generated API classes behind ``client.<group>.<name>(...)``, with an Idempotency-Key on
every write, the retries the API invites honoring Retry-After, a pagination iterator and one typed error hierarchy."""

from __future__ import annotations

import asyncio
import email.utils
import json
import logging
import math
import os
import random
import time
import uuid
from contextvars import ContextVar
from dataclasses import dataclass
from types import TracebackType
from typing import Any, Awaitable, Callable, Generic, Iterator, List, Literal, Mapping, Optional, ParamSpec, Sequence, Tuple, TypeVar, Union
from urllib.parse import urlparse

import urllib3
from urllib3.exceptions import ConnectTimeoutError, HTTPError, NewConnectionError
from urllib3.exceptions import TimeoutError as Urllib3TimeoutError

from traderspost._generated.api_client import ApiClient
from traderspost._generated.configuration import Configuration
from traderspost._generated.exceptions import ApiException
from traderspost._generated.models.problem import Problem
from traderspost._operations import AsyncOperations, Operations
from traderspost._guard import AT_BROKER
from traderspost.models import StreamingSession
from traderspost.streaming import Clock, ConnectFactory, Stream, Subscription, SyncStream, gateway_origin
from traderspost.exceptions import APIConnectionError, APITimeoutError, ConfigurationError, FieldIssue, TradersPostError, error_for

_LOG = logging.getLogger("traderspost")
P = ParamSpec("P")
T = TypeVar("T")
VERSION = "0.1.0"
DEFAULT_BASE_URL = "https://api.traderspost.io"
DEFAULT_TIMEOUT = 30.0
DEFAULT_MAX_RETRIES = 2
TOKEN_ENVIRONMENT_VARIABLE = "TRADERSPOST_TOKEN"
BASE_URL_ENVIRONMENT_VARIABLE = "TRADERSPOST_BASE_URL"
GATEWAY_URL_ENVIRONMENT_VARIABLE = "TRADERSPOST_GATEWAY_URL"
_WRITES = {"POST", "PUT", "PATCH", "DELETE"}
_MAX_WAIT = 30.0

Timeout = Union[float, Tuple[float, float]]

# The answers of the calls made inside `with_response`: the final answer of each call is appended.
_CAPTURE: ContextVar[Optional[List[Any]]] = ContextVar("traderspost_capture", default=None)


@dataclass(frozen=True)
class Response(Generic[T]):
    """What a call answered, with the facts about the HTTP answer: ``client.with_response(client.orders.create, account_id, order)``."""

    data: T
    status: int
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
        return _parse_retry_after(self.headers.get("retry-after"))


def _response_of(holder: List[Any], data: T) -> Response[T]:
    raw = holder[-1] if holder else None
    headers = {str(name).lower(): str(value) for name, value in raw.headers.items()} if raw is not None else {}

    return Response(data, raw.status if raw is not None else 0, headers)


def _parse_retry_after(value: Optional[str]) -> Optional[float]:
    """Seconds a ``Retry-After`` header asks for (as seconds or as a date), ``None`` when absent or unreadable."""
    if value is None:
        return None

    try:
        seconds = float(value)
    except ValueError:
        try:
            moment = email.utils.parsedate_to_datetime(value)
        except (TypeError, ValueError, IndexError):
            return None
        return max(moment.timestamp() - time.time(), 0.0)

    return seconds if math.isfinite(seconds) and seconds >= 0 else None


def _retry_delay(retry_after: Optional[str], attempt: int) -> float:
    """Seconds to wait: Retry-After, at most 30; else an exponential backoff (0.5 s, 1 s, 2 s... up to 8 s) with jitter."""
    asked = _parse_retry_after(retry_after)

    if asked is not None:
        return min(asked, _MAX_WAIT)

    backoff = min(0.5 * 2**attempt, 8.0)

    return random.uniform(backoff / 2, backoff)


def _retryable(method: str, response: Any, at_broker: bool = False) -> bool:
    """Whether the API invites a retry of this answer.

    A 429 is always retried. A 503 is retried when it carries Retry-After and does not say ``outcome_unknown`` (the API says a
    503 without it, or with it, may have been applied). A read is also retried after a 502 or 504. A write is never retried
    after a 502 or 504: the broker may have received it, and a missed order is better than a second one. A call that acts at a broker
    (an order, a modify, a position close) is retried after a 429 only: the API's own rate limit, so nothing reached the broker.
    """
    if response.status == 429:
        return True

    if at_broker:
        return False

    if method.upper() not in _WRITES and response.status in (502, 503, 504):
        return not _says_outcome_unknown(response)

    if response.status != 503 or response.getheader("Retry-After") is None:
        return False

    return not _says_outcome_unknown(response)


def _says_outcome_unknown(response: Any) -> bool:
    try:
        body = json.loads(response.data)
    except (TypeError, ValueError):
        return False

    return isinstance(body, dict) and body.get("outcome_unknown") is True


def _timed_out(error: BaseException) -> bool:
    return isinstance(error, Urllib3TimeoutError) and not isinstance(error, NewConnectionError)


def _sent_nothing(error: BaseException) -> bool:
    """A connection error that happened before the request left: safe to repeat even for a write."""
    return isinstance(error, (NewConnectionError, ConnectTimeoutError))


class _ApiClient(ApiClient):
    """The generated client with this SDK's behavior: key, timeout, retries and errors."""

    def __init__(self, configuration: Configuration, timeout: Optional[Timeout], max_retries: int, user_agent: str) -> None:
        super().__init__(configuration)
        self.user_agent = user_agent
        self._timeout = timeout
        self._max_retries = max_retries
        self._sleep: Callable[[float], None] = time.sleep

    def call_api(self, method, url, header_params=None, body=None, post_params=None, _request_timeout=None):  # type: ignore[no-untyped-def]
        headers = dict(header_params or {})
        write = method.upper() in _WRITES
        at_broker = AT_BROKER.get()
        parts = urlparse(url)

        if write and "dry_run=true" not in url and not any(name.lower() == "idempotency-key" for name in headers):
            headers["Idempotency-Key"] = str(uuid.uuid4())

        timeout = _request_timeout if _request_timeout is not None else self._timeout
        attempt = 0

        while True:
            try:
                response = super().call_api(method, url, headers, body, post_params, timeout)
            except ApiException as error:
                if error.status not in (0, None):
                    raise
                raise _connection_error(parts.netloc, error) from error
            except HTTPError as error:
                if attempt < self._max_retries and (not write or _sent_nothing(error)):
                    _LOG.debug("%s %s: %s; retrying (attempt %d)", method, parts.path, type(error).__name__, attempt + 1)
                    self._sleep(_retry_delay(None, attempt))
                    attempt += 1
                    continue
                if _timed_out(error):
                    raise APITimeoutError(f"The request to {parts.netloc} timed out.") from error
                raise _connection_error(parts.netloc, error) from error

            _LOG.debug("%s %s -> %s (attempt %d, request id %s)", method, parts.path, response.status, attempt + 1, response.getheader("X-Request-Id"))  # type: ignore[no-untyped-call]

            if attempt >= self._max_retries or response.status not in (429, 502, 503, 504):
                return self._answered(response)

            response.read()  # type: ignore[no-untyped-call]

            if not _retryable(method, response, at_broker):
                return self._answered(response)

            delay = _retry_delay(response.getheader("Retry-After"), attempt)  # type: ignore[no-untyped-call]
            _LOG.debug("%s %s: retrying in %.1fs (attempt %d of %d)", method, parts.path, delay, attempt + 1, self._max_retries)
            self._sleep(delay)
            attempt += 1

    def _answered(self, response: Any) -> Any:
        holder = _CAPTURE.get()

        if holder is not None:
            holder.append(response)

        return response

    def response_deserialize(self, response_data, response_types_map=None):  # type: ignore[no-untyped-def]
        if 200 <= response_data.status <= 299:
            return super().response_deserialize(response_data, response_types_map)

        raise _problem_error(response_data)


def _connection_error(host: str, error: BaseException) -> APIConnectionError:
    """Names the host and the cause, never the request."""
    cause = str(getattr(error, "reason", None) or error).strip().splitlines()[0] if str(error).strip() else type(error).__name__

    return APIConnectionError(f"Could not reach {host or 'the API'}: {cause[:300]}")


def _problem_error(response: Any) -> TradersPostError:
    """The error for a non-2xx answer: the typed class of its status, with the problem body, request id and Retry-After."""
    raw = response.data if isinstance(response.data, (bytes, bytearray)) else b""
    headers = {str(name).lower(): str(value) for name, value in response.headers.items()}
    body: Any = None

    try:
        body = json.loads(raw) if raw else None
    except ValueError:
        body = None

    problem: Optional[Problem] = None

    if isinstance(body, dict):
        try:
            problem = Problem.from_dict(body)
        except ValueError:
            problem = None

    fields: dict[str, Any] = body if isinstance(body, dict) else {}
    detail = fields.get("detail") or fields.get("title")
    request_id = fields.get("request_id") or headers.get("x-request-id")
    code = fields.get("code")

    entries = fields.get("errors")
    issues = [
        FieldIssue(entry["field"], entry["message"])
        for entry in (entries if isinstance(entries, list) else [])
        if isinstance(entry, dict) and isinstance(entry.get("field"), str) and isinstance(entry.get("message"), str)
    ]

    return error_for(
        response.status,
        detail if isinstance(detail, str) and detail else f"HTTP {response.status}",
        code=code if isinstance(code, str) else None,
        problem=problem,
        request_id=request_id if isinstance(request_id, str) else None,
        retry_after=_parse_retry_after(headers.get("retry-after")),
        headers=headers,
        errors=issues,
    )


def _resolve_base_url(base_url: Optional[str]) -> str:
    return (base_url or os.environ.get(BASE_URL_ENVIRONMENT_VARIABLE) or DEFAULT_BASE_URL).rstrip("/")


def _resolve_gateway_url(gateway_url: Optional[str]) -> Optional[str]:
    """The gateway the streams connect to instead of the address a session names (validated), or ``None``."""
    chosen = gateway_url or os.environ.get(GATEWAY_URL_ENVIRONMENT_VARIABLE)

    return gateway_origin(chosen) if chosen and chosen.strip() else None


def _build(
    token: Optional[str],
    base_url: Optional[str],
    timeout: Optional[Timeout],
    max_retries: int,
    http_client: Optional[urllib3.PoolManager],
    user_agent: Optional[str],
) -> _ApiClient:
    secret = token if token is not None else os.environ.get(TOKEN_ENVIRONMENT_VARIABLE, "")

    if not secret.strip():
        raise ConfigurationError(f"No API token: pass token=... or set the {TOKEN_ENVIRONMENT_VARIABLE} environment variable.")

    if max_retries < 0:
        raise ConfigurationError("max_retries must be 0 (no retries) or more.")

    configuration = Configuration(host=_resolve_base_url(base_url), access_token=secret.strip())
    configuration.retries = False  # urllib3 would also retry a GET on 429 behind our back; this client owns retries
    agent = f"traderspost-python/{VERSION}" + (f" {user_agent}" if user_agent else "")
    api_client = _ApiClient(configuration, timeout, max_retries, agent)

    if http_client is not None:
        api_client.rest_client.pool_manager = http_client

    return api_client


class Client(Operations):
    """The TradersPost API. One client is safe to share between threads; close it (or use it as a context manager) when done.

    Args:
        token: A personal API token or an OAuth access token. Left out, the ``TRADERSPOST_TOKEN`` environment variable.
        base_url: The API. Left out, the ``TRADERSPOST_BASE_URL`` environment variable, else ``https://api.traderspost.io``.
        timeout: Seconds a request may take (30 by default), or a ``(connect, read)`` pair; ``None`` waits forever.
        max_retries: How often a call is repeated after a 429, a 503 that invites it, or a lost connection (2 by default, 0 turns it off).
        http_client: A ``urllib3.PoolManager`` to send the requests with (proxies, certificates, a test double). It is not closed by
            :meth:`close`.
        user_agent: Text added to the ``User-Agent`` header, for example ``"my-bot/1.2"``.
        gateway_url: Where :meth:`stream` connects instead of the address a streaming session names (a staging or local gateway, a relay):
            ``"wss://relay.internal:8443"``. Its scheme, host and port replace those of the session's address. Left out, the
            ``TRADERSPOST_GATEWAY_URL`` environment variable, else the session's own address.

    Example::

        with Client() as client:
            for strategy in client.strategies.list_all(owned=True):
                print(strategy.id, strategy.name)
    """

    def __init__(
        self,
        token: Optional[str] = None,
        *,
        base_url: Optional[str] = None,
        timeout: Optional[Timeout] = DEFAULT_TIMEOUT,
        max_retries: int = DEFAULT_MAX_RETRIES,
        http_client: Optional[urllib3.PoolManager] = None,
        user_agent: Optional[str] = None,
        gateway_url: Optional[str] = None,
    ) -> None:
        self._base_url = _resolve_base_url(base_url)
        self._gateway_url = _resolve_gateway_url(gateway_url)
        self._owns_http_client = http_client is None
        self._api_client = _build(token, base_url, timeout, max_retries, http_client, user_agent)
        super().__init__(self._api_client)

    def close(self) -> None:
        """Closes the connections this client opened (an ``http_client`` you passed is yours to close)."""
        if self._owns_http_client:
            self._api_client.rest_client.pool_manager.clear()

    def __enter__(self) -> "Client":
        return self

    def __exit__(self, exc_type: Optional[type[BaseException]], exc: Optional[BaseException], traceback: Optional[TracebackType]) -> None:
        self.close()

    def __repr__(self) -> str:
        return f"Client(base_url={self._base_url!r})"

    def stream(
        self,
        endpoint: Literal["market", "trading"],
        subscriptions: Union[Subscription, Sequence[Subscription]],
        *,
        connect: Optional[ConnectFactory] = None,
        clock: Optional[Clock] = None,
        queue_size: int = 1000,
        reconnect_on_replaced: bool = False,
        gateway_url: Optional[str] = None,
    ) -> SyncStream:
        """A real-time stream you read with a plain ``for`` loop: ``with client.stream("market", Subscription.quotes(["AAPL"])) as stream``.

        It runs on a background thread. Needs ``pip install "traderspost[streaming]"``. The async twin is :meth:`AsyncClient.stream`.

        ``connect=`` replaces the WebSocket library (the contract is in :mod:`traderspost.streaming`); ``gateway_url=`` overrides the client's.
        """

        def build(loop: asyncio.AbstractEventLoop) -> Stream:
            async def open_session() -> StreamingSession:
                return await loop.run_in_executor(None, self.streaming.open)

            return Stream(
                endpoint,
                subscriptions,
                open_session=open_session,
                connect=connect,
                clock=clock,
                queue_size=queue_size,
                reconnect_on_replaced=reconnect_on_replaced,
                gateway_url=gateway_url or self._gateway_url,
            )

        return SyncStream(build)

    def with_response(self, call: Callable[P, T], /, *args: P.args, **kwargs: P.kwargs) -> Response[T]:
        """Makes a call and answers its result together with the HTTP answer (status, headers, request id, replay flag)::

            answer = client.with_response(client.orders.create, account_id, order)
            answer.data, answer.request_id, answer.idempotent_replayed
        """
        holder: List[Any] = []
        token = _CAPTURE.set(holder)

        try:
            data = call(*args, **kwargs)
        finally:
            _CAPTURE.reset(token)

        return _response_of(holder, data)

    @staticmethod
    def paginate(list_call: Callable[..., Any], **params: Any) -> Iterator[Any]:
        """Every item of a list, following ``next_cursor`` until ``has_more`` is false. Prefer ``client.strategies.list_all(...)``,
        which is typed; this works with any list method: ``Client.paginate(client.strategies.list, owned=True)``."""
        cursor = None
        while True:
            page = list_call(**params, cursor=cursor)
            yield from page.data
            if not page.pagination.has_more or not page.pagination.next_cursor:
                return
            cursor = page.pagination.next_cursor


class AsyncClient(AsyncOperations):
    """The same API for ``asyncio``: every method is a coroutine and ``list_all`` an async iterator.

    The requests run on worker threads, one per call in flight, so the event loop never blocks. Arguments are those of :class:`Client`.

    Example::

        async with AsyncClient() as client:
            async for strategy in client.strategies.list_all(owned=True):
                print(strategy.id, strategy.name)
    """

    def __init__(
        self,
        token: Optional[str] = None,
        *,
        base_url: Optional[str] = None,
        timeout: Optional[Timeout] = DEFAULT_TIMEOUT,
        max_retries: int = DEFAULT_MAX_RETRIES,
        http_client: Optional[urllib3.PoolManager] = None,
        user_agent: Optional[str] = None,
        gateway_url: Optional[str] = None,
    ) -> None:
        self._client = Client(
            token, base_url=base_url, timeout=timeout, max_retries=max_retries, http_client=http_client, user_agent=user_agent, gateway_url=gateway_url
        )
        super().__init__(self._client)

    async def aclose(self) -> None:
        """Closes the connections this client opened."""
        self._client.close()

    async def __aenter__(self) -> "AsyncClient":
        return self

    async def __aexit__(self, exc_type: Optional[type[BaseException]], exc: Optional[BaseException], traceback: Optional[TracebackType]) -> None:
        await self.aclose()

    def __repr__(self) -> str:
        return f"AsyncClient(base_url={self._client._base_url!r})"

    def stream(
        self,
        endpoint: Literal["market", "trading"],
        subscriptions: Union[Subscription, Sequence[Subscription]],
        *,
        connect: Optional[ConnectFactory] = None,
        clock: Optional[Clock] = None,
        queue_size: int = 1000,
        reconnect_on_replaced: bool = False,
        gateway_url: Optional[str] = None,
    ) -> Stream:
        """A real-time stream of ``"market"`` (quotes) or ``"trading"`` (orders and positions) messages: ``async with client.stream(...) as stream``.

        Needs ``pip install "traderspost[streaming]"``. See :mod:`traderspost.streaming` for what the stream does for you, for the
        contract of ``connect=`` (another WebSocket library) and for ``gateway_url=`` (it overrides the client's).
        """
        return Stream(
            endpoint,
            subscriptions,
            open_session=self.streaming.open,
            connect=connect,
            clock=clock,
            queue_size=queue_size,
            reconnect_on_replaced=reconnect_on_replaced,
            gateway_url=gateway_url or self._client._gateway_url,
        )

    async def with_response(self, call: Callable[P, Awaitable[T]], /, *args: P.args, **kwargs: P.kwargs) -> Response[T]:
        """Like :meth:`Client.with_response`: ``await client.with_response(client.orders.create, account_id, order)``."""
        holder: List[Any] = []
        token = _CAPTURE.set(holder)

        try:
            data = await call(*args, **kwargs)
        finally:
            _CAPTURE.reset(token)

        return _response_of(holder, data)
