"""The TradersPost API client: the generated API classes behind ``client.<group>.<name>(...)``, with an Idempotency-Key on
every write, a timeout over the whole answer, a pagination iterator and one typed error hierarchy. The client never retries a call: the
caller decides, with what the errors expose (status, headers, ``retry_after``, the body, the idempotency key that was sent)."""

from __future__ import annotations

import asyncio
import json
import logging
import os
import ssl
import time
import uuid
from contextvars import ContextVar
from types import TracebackType
from typing import Any, Awaitable, Callable, Dict, Iterator, List, Literal, Optional, ParamSpec, Sequence, Tuple, TypeVar, Union
from urllib.parse import urlparse

import urllib3
from urllib3.exceptions import ConnectTimeoutError, HTTPError, NewConnectionError, ProxyError, SSLError
from urllib3.exceptions import TimeoutError as Urllib3TimeoutError

try:
    import httpx
except ImportError:  # the async extra is not installed: only AsyncClient needs it
    httpx = None  # type: ignore[assignment]

from traderspost._generated.api_client import ApiClient
from traderspost._generated.configuration import Configuration
from traderspost._generated.exceptions import ApiException
from traderspost._generated.models.problem import Problem
from traderspost._operations import AsyncOperations, Operations
from traderspost._guard import AT_BROKER
from traderspost._options import CALL_OPTIONS, Response, ResponseInfo, Timeout, _parse_retry_after
from traderspost._transport import Transport
from traderspost._native import _REPLAY, _Needs
from traderspost.streaming import Clock, ConnectFactory, SessionShare, Stream, Subscription, SyncStream, gateway_origin, shared_async_opener, shared_opener, websockets_connect
from traderspost.exceptions import APIConnectionError, APITimeoutError, ConfigurationError, FieldIssue, TradersPostError, error_for

_LOG = logging.getLogger("traderspost")
P = ParamSpec("P")
T = TypeVar("T")
VERSION = "0.2.0"
DEFAULT_BASE_URL = "https://api.traderspost.io"
DEFAULT_TIMEOUT = 30.0
TOKEN_ENVIRONMENT_VARIABLE = "TRADERSPOST_TOKEN"
BASE_URL_ENVIRONMENT_VARIABLE = "TRADERSPOST_BASE_URL"  # read by from_env() only, never by the constructor
GATEWAY_URL_ENVIRONMENT_VARIABLE = "TRADERSPOST_GATEWAY_URL"  # read by from_env() only, never by the constructor
_WRITES = {"POST", "PUT", "PATCH", "DELETE"}

# The answers of the calls made inside `with_response`: the final answer of each call is appended.
_CAPTURE: ContextVar[Optional[List[Any]]] = ContextVar("traderspost_capture", default=None)


def _response_of(holder: List[Any], data: T) -> Response[T]:
    raw = holder[-1] if holder else None
    headers = {str(name).lower(): str(value) for name, value in raw.headers.items()} if raw is not None else {}

    return Response(data, raw.status if raw is not None else 0, headers)


def _advice(write: bool, at_broker: bool, response: Any = None, failure: Optional[BaseException] = None) -> Tuple[bool, bool]:
    """``(retryable, outcome_unknown)``: the single rule behind both advisory flags of an error (the client never retries). They are never both true.

    A read may be repeated after a 429, 502, 503 or 504, and after a failure with no answer; its outcome is never unknown. A write may be
    repeated (with the same idempotency key) only where nothing can have been applied: after a 429 (the API's own rate limit), after a 503
    that carries Retry-After and says neither ``outcome_unknown`` nor ``Idempotency-Key-Kept: true``, and after a connection that failed before the request was sent.
    A call that acts at a broker (an order, a modify, a position close) may be repeated after a 429 or such a connection failure only:
    a 503 there may have reached the broker. The outcome of a write is unknown where it may have been applied and nothing says
    it was not: a bare 502, 503 or 504, a 503 that says so, a timeout, a lost connection or a stalled body after the request was sent,
    and a 408. For a call at a broker any 5xx (500 included) and a 408 say so, whatever Retry-After or the body says. A missed order is better than a second one.
    """
    if failure is not None:
        sent_nothing = _sent_nothing(failure)

        return (not write or sent_nothing), (write and not sent_nothing)

    status = response.status

    if status == 429:
        return True, False

    if not write:
        return status in (502, 503, 504), False

    if at_broker and (status >= 500 or status == 408):  # an order or position write: any 5xx and a 408 may have reached the broker
        return False, True

    if status in (502, 503, 504):
        kept = (response.getheader("Idempotency-Key-Kept") or "").lower() == "true"
        repeat = not at_broker and status == 503 and response.getheader("Retry-After") is not None and not _says_outcome_unknown(response) and not kept

        return repeat, not repeat

    return False, status == 408


def _says_outcome_unknown(response: Any) -> bool:
    try:
        body = json.loads(response.data)
    except (TypeError, ValueError):
        return False

    return isinstance(body, dict) and body.get("outcome_unknown") is True


class _DeadlineExceeded(Exception):
    """The attempt's deadline (headers and body together) passed on the asynchronous transport."""


# What a transport raises when no answer, or no whole answer, came: urllib3 for the synchronous client, httpx for the asynchronous one.
_TRANSPORT_ERRORS: Tuple[type[BaseException], ...] = (HTTPError, _DeadlineExceeded) + ((httpx.HTTPError,) if httpx is not None else ())


def _timed_out(error: BaseException) -> bool:
    if isinstance(error, _DeadlineExceeded) or (httpx is not None and isinstance(error, httpx.TimeoutException)):
        return True

    return isinstance(error, Urllib3TimeoutError) and not isinstance(error, NewConnectionError)


def _sent_nothing(error: BaseException) -> bool:
    """A connection error that happened before the request left: safe to repeat even for a write."""
    if httpx is not None and isinstance(error, (httpx.ConnectError, httpx.ConnectTimeout, httpx.PoolTimeout)):
        return True

    return isinstance(error, (NewConnectionError, ConnectTimeoutError, ProxyError, SSLError))


def _total_seconds(timeout: Optional[Timeout]) -> Optional[float]:
    """The seconds one attempt may take, headers and body together: the number, or the connect and read of a pair added up; ``None`` waits forever."""
    if timeout is None:
        return None

    if isinstance(timeout, (int, float)):
        return float(timeout)

    if isinstance(timeout, tuple) and len(timeout) == 2 and timeout[0] is not None and timeout[1] is not None:
        return float(timeout[0]) + float(timeout[1])

    return None


def _read_body(response: Any, deadline: Optional[float]) -> None:
    """Reads the whole body of an answer whose headers arrived, inside the same guard as the request, so that a stalled or broken
    body is a timeout or a connection failure like a stalled start, and a trickling body is cut at the attempt's deadline.

    The generated methods read the body again after ``call_api``; they get what was read here (``response.data``).
    """
    raw = response.response

    if not isinstance(raw, urllib3.response.BaseHTTPResponse):
        response.read()  # a test double of the pool answers a whole body already

        return

    connection = getattr(raw, "connection", None)
    chunks: List[bytes] = []

    try:
        while True:
            if deadline is not None:
                remaining = deadline - time.monotonic()

                if remaining <= 0:
                    raise urllib3.exceptions.ReadTimeoutError(None, None, "The body of the answer did not arrive in time.")  # type: ignore[arg-type]

                sock = getattr(connection, "sock", None)

                if sock is not None:
                    sock.settimeout(remaining)  # a read blocks for the rest of the deadline at most, not for a whole idle timeout

            chunk = raw.read1(65536)  # what has arrived, so that the deadline is checked between chunks

            if not chunk:
                break

            chunks.append(chunk)
    except BaseException:
        raw.close()
        raise

    response.data = b"".join(chunks)


class _ApiClient(Transport):
    """The generated client with this SDK's behavior: key, timeout over the whole answer and errors. It sends each call once."""

    def __init__(self, configuration: Configuration, timeout: Optional[Timeout], user_agent: str) -> None:
        super().__init__(configuration)
        self.user_agent = user_agent
        self._timeout = timeout

    def call_api(self, method, url, header_params=None, body=None, post_params=None, _request_timeout=None):  # type: ignore[no-untyped-def]
        headers = dict(header_params or {})
        write = method.upper() in _WRITES
        at_broker = AT_BROKER.get()
        parts = urlparse(url)

        if write and "dry_run=true" not in url and not any(name.lower() == "idempotency-key" for name in headers):
            replay = _REPLAY.get()  # the second run of an asynchronous operation sends nothing: its key is the one the request went with
            headers["Idempotency-Key"] = replay.key if replay is not None and replay.key else str(uuid.uuid4())

        options = CALL_OPTIONS.get()

        if options is not None and options.headers:
            names = {name.lower() for name in options.headers}
            headers = {name: value for name, value in headers.items() if name.lower() not in names} | dict(options.headers)

        timeout = options.timeout if options is not None and options.timeout is not None else (_request_timeout if _request_timeout is not None else self._timeout)
        total = _total_seconds(timeout)
        key = next((value for name, value in headers.items() if name.lower() == "idempotency-key"), None) if write else None
        deadline = None if total is None else time.monotonic() + total

        try:
            response = self._exchange(method, url, headers, body, post_params, timeout, deadline)
        except ApiException as error:
            if error.status not in (0, None):
                raise
            raise _connection_error(parts.netloc, error, False, False, key) from error  # the generated layer wraps a TLS failure: nothing was sent, and repeating cannot fix it
        except _TRANSPORT_ERRORS as error:
            repeat, unknown = _advice(write, at_broker, failure=error)

            if _timed_out(error):
                raise APITimeoutError(f"The request to {parts.netloc} timed out.", retryable=repeat, outcome_unknown=unknown, idempotency_key=key) from error
            raise _connection_error(parts.netloc, error, repeat, unknown, key) from error

        _LOG.debug("%s %s -> %s (request id %s)", method, parts.path, response.status, response.getheader("X-Request-Id"))

        response.traderspost_retryable, response.traderspost_outcome_unknown = _advice(write, at_broker, response)
        response.traderspost_idempotency_key = key

        if options is not None and options.on_response is not None:
            options.on_response(ResponseInfo(response.status, {str(name).lower(): str(value) for name, value in response.headers.items()}))

        return self._answered(response)

    def _exchange(self, method: str, url: str, headers: Dict[str, str], body: Any, post_params: Any, timeout: Optional[Timeout], deadline: Optional[float]) -> Any:
        """One request on the transport, answered with its whole body read: urllib3 here, httpx in the asynchronous client."""
        response = ApiClient.call_api(self, method, url, headers, body, post_params, timeout)
        _read_body(response, deadline)

        return response

    def _answered(self, response: Any) -> Any:
        holder = _CAPTURE.get()

        if holder is not None:
            holder.append(response)

        return response

    def response_deserialize(self, response_data, response_types_map=None):  # type: ignore[no-untyped-def]
        if 200 <= response_data.status <= 299:
            return super().response_deserialize(response_data, response_types_map)

        raise _problem_error(response_data)


# --- The asynchronous transport -------------------------------------------------------------------------------------------------------
#
# ``AsyncClient`` sends its requests with ``httpx.AsyncClient``, awaited on the caller's event loop and nowhere else: no worker thread.
# The generated operations are synchronous code that builds the request, calls ``call_api`` and reads the answer; ``traderspost._native``
# runs them twice (see there), and this transport is what stops the first run and answers the second. Cancelling the awaiting task
# cancels the request: httpx closes the connection, so the call does not complete on the caller's side.


class _BufferedResponse:
    """An answer whose whole body was read, as the generated code expects it (``status``, ``headers``, ``data``, ``getheader``)."""

    def __init__(self, status: int, reason: str, headers: Any, data: bytes) -> None:
        self.status = status
        self.reason = reason
        self.headers = headers
        self.data = data

    def read(self) -> bytes:
        return self.data

    def getheaders(self) -> Any:
        return self.headers

    def getheader(self, name: str, default: Optional[str] = None) -> Optional[str]:
        return self.headers.get(name, default)  # type: ignore[no-any-return]


def _httpx_timeout(timeout: Optional[Timeout]) -> "httpx.Timeout":
    """The phases httpx bounds itself; the whole attempt is bounded by the deadline of :meth:`_BridgeApiClient._fetch`."""
    if isinstance(timeout, (int, float)):
        return httpx.Timeout(float(timeout))

    if isinstance(timeout, tuple) and len(timeout) == 2 and timeout[0] is not None and timeout[1] is not None:
        return httpx.Timeout(connect=float(timeout[0]), read=float(timeout[1]), write=float(timeout[1]), pool=float(timeout[0]))

    return httpx.Timeout(None)


class _BridgeApiClient(_ApiClient):
    """The same call logic as :class:`_ApiClient` (key, errors, advice), with the request sent by ``httpx.AsyncClient`` on the event loop."""

    def __init__(self, configuration: Configuration, timeout: Optional[Timeout], user_agent: str, http: "httpx.AsyncClient") -> None:
        super().__init__(configuration, timeout, user_agent)
        self._http = http

    def _exchange(self, method: str, url: str, headers: Dict[str, str], body: Any, post_params: Any, timeout: Optional[Timeout], deadline: Optional[float]) -> Any:
        replay = _REPLAY.get()

        if replay is None:  # the first run of the operation: stop it here, and let ``run`` await the request
            key = next((value for name, value in headers.items() if name.lower() == "idempotency-key"), None)

            raise _Needs(lambda: self._attempt(method, url, headers, body, timeout), key)

        if isinstance(replay.outcome, BaseException):
            raise replay.outcome

        return replay.outcome

    async def _attempt(self, method: str, url: str, headers: Dict[str, str], body: Any, timeout: Optional[Timeout]) -> Any:
        """The answer, or the transport error as a value for the second run to raise through the shared error mapping."""
        try:
            return await self._fetch(method, url, headers, body, timeout)
        except _TRANSPORT_ERRORS as error:
            return error

    async def _fetch(self, method: str, url: str, headers: Dict[str, str], body: Any, timeout: Optional[Timeout]) -> _BufferedResponse:
        content = json.dumps(body) if body is not None else None

        async def exchange() -> _BufferedResponse:
            async with self._http.stream(method, url, headers=headers, content=content, timeout=_httpx_timeout(timeout)) as answer:
                data = await answer.aread()

                return _BufferedResponse(answer.status_code, answer.reason_phrase, answer.headers, data)

        total = _total_seconds(timeout)

        if total is None:
            return await exchange()

        try:
            return await asyncio.wait_for(exchange(), total)
        except asyncio.TimeoutError:
            raise _DeadlineExceeded("The answer (start and body) did not arrive in time.") from None


def _connection_error(host: str, error: BaseException, retryable: bool = False, outcome_unknown: bool = False, idempotency_key: Optional[str] = None) -> APIConnectionError:
    """Names the host and the cause, never the request."""
    cause = str(getattr(error, "reason", None) or error).strip().splitlines()[0] if str(error).strip() else type(error).__name__

    return APIConnectionError(f"Could not reach {host or 'the API'}: {cause[:300]}", retryable=retryable, outcome_unknown=outcome_unknown, idempotency_key=idempotency_key)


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
        retryable=getattr(response, "traderspost_retryable", False),
        outcome_unknown=getattr(response, "traderspost_outcome_unknown", False),
        idempotency_key=getattr(response, "traderspost_idempotency_key", None),
        body=raw.decode("utf-8", errors="replace"),
    )


def _resolve_base_url(base_url: Optional[str]) -> str:
    """The API address: the argument, else production. Never an environment variable: a stray one must not point a real token elsewhere."""
    return (base_url or DEFAULT_BASE_URL).rstrip("/")


def _resolve_gateway_url(gateway_url: Optional[str]) -> Optional[str]:
    """The gateway the streams connect to instead of the address a session names (validated), or ``None``. Never an environment variable."""
    return gateway_origin(gateway_url) if gateway_url and gateway_url.strip() else None


def _trust(ca_bundle: Optional[Union[str, "os.PathLike[str]"]]) -> Optional[ssl.SSLContext]:
    """The TLS context that trusts the system's authorities and, in addition, those of the PEM file ``ca_bundle`` (a private development CA)."""
    if ca_bundle is None:
        return None

    path = os.fspath(ca_bundle)

    try:
        context = ssl.create_default_context()
        context.load_verify_locations(cafile=path)
    except (OSError, ssl.SSLError) as error:
        raise ConfigurationError(f"ca_bundle {path!r} is not a readable PEM file of certificates: {error}") from None

    return context


def _from_environment(name: str) -> Optional[str]:
    """What the environment variable says, ``None`` when it is not set or is empty."""
    value = os.environ.get(name, "").strip()

    return value or None


def _build(
    token: Optional[str],
    base_url: Optional[str],
    timeout: Optional[Timeout],
    http_client: Optional[urllib3.PoolManager],
    user_agent: Optional[str],
    bridge: Optional["httpx.AsyncClient"] = None,
    trust: Optional[ssl.SSLContext] = None,
) -> _ApiClient:
    secret = token if token is not None else os.environ.get(TOKEN_ENVIRONMENT_VARIABLE, "")

    if not secret.strip():
        raise ConfigurationError(f"No API token: pass token=... or set the {TOKEN_ENVIRONMENT_VARIABLE} environment variable.")

    configuration = Configuration(host=_resolve_base_url(base_url), access_token=secret.strip())
    configuration.retries = False  # urllib3 must not retry behind our back: this client never retries
    agent = f"traderspost-python/{VERSION}" + (f" {user_agent}" if user_agent else "")
    api_client = _ApiClient(configuration, timeout, agent) if bridge is None else _BridgeApiClient(configuration, timeout, agent, bridge)

    if http_client is not None:
        api_client.rest_client.pool_manager = http_client
    elif trust is not None and bridge is None:
        api_client.rest_client.pool_manager = urllib3.PoolManager(ssl_context=trust, retries=False)

    return api_client


class Client(Operations):
    """The TradersPost API. One client is safe to share between threads; close it (or use it as a context manager) when done.

    Args:
        token: A personal API token or an OAuth access token. Left out, the ``TRADERSPOST_TOKEN`` environment variable.
        base_url: The API, ``https://api.traderspost.io`` when left out. The constructor never reads an environment variable for it (only :meth:`from_env` does).
        timeout: Seconds one attempt may take, response headers and body together (30 by default), or a ``(connect, read)`` pair (added up); ``None`` waits forever.
        http_client: A ``urllib3.PoolManager`` to send the requests with (proxies, certificates, a test double). It is not closed by
            :meth:`close`.
        user_agent: Text added to the ``User-Agent`` header, for example ``"my-bot/1.2"``.
        ca_bundle: Path of a PEM file with the certificate authority to trust **in addition to** the system's (a development stack with its own
            CA): it applies to the requests and to the streams of this client. Not with ``http_client`` (give that one its own trust).
        gateway_url: Where :meth:`stream` connects instead of the address a streaming session names (a staging or local gateway, a relay):
            ``"wss://relay.internal:8443"``. Its scheme, host and port replace those of the session's address. Left out, the session's own address. No
            environment variable sets it.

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
        http_client: Optional[urllib3.PoolManager] = None,
        user_agent: Optional[str] = None,
        gateway_url: Optional[str] = None,
        ca_bundle: Optional[Union[str, "os.PathLike[str]"]] = None,
    ) -> None:
        if ca_bundle is not None and http_client is not None:
            raise ConfigurationError("Pass ca_bundle or http_client, not both: an http_client carries its own trust (urllib3.PoolManager(ca_certs=...)).")

        self._base_url = _resolve_base_url(base_url)
        self._gateway_url = _resolve_gateway_url(gateway_url)
        self._trust = _trust(ca_bundle)
        self._owns_http_client = http_client is None
        self._api_client = self._make_api_client(token, base_url, timeout, http_client, user_agent)
        self._sessions = SessionShare(lambda: self.streaming.open())  # the streams of this client share one session request
        super().__init__(self._api_client)

    def _make_api_client(self, token: Optional[str], base_url: Optional[str], timeout: Optional[Timeout], http_client: Optional[urllib3.PoolManager], user_agent: Optional[str]) -> _ApiClient:
        return _build(token, base_url, timeout, http_client, user_agent, trust=self._trust)

    @classmethod
    def from_env(cls, token: Optional[str] = None, *, base_url: Optional[str] = None, gateway_url: Optional[str] = None, **options: Any) -> "Client":
        """A client set up from the environment, **for development, tests and the CI of your own app**; an app your customers run uses the
        plain constructor, which never reads the address from the environment.

        It reads ``TRADERSPOST_TOKEN``, ``TRADERSPOST_BASE_URL`` (the API) and ``TRADERSPOST_GATEWAY_URL`` (the stream gateway), and nothing else;
        a variable that is empty counts as not set, and an argument you pass wins over its variable. ``options`` are those of the constructor
        (``timeout``, ``ca_bundle``...).
        """
        return cls(
            token if token is not None else _from_environment(TOKEN_ENVIRONMENT_VARIABLE),
            base_url=base_url if base_url is not None else _from_environment(BASE_URL_ENVIRONMENT_VARIABLE),
            gateway_url=gateway_url if gateway_url is not None else _from_environment(GATEWAY_URL_ENVIRONMENT_VARIABLE),
            **options,
        )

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
            return Stream(
                endpoint,
                subscriptions,
                open_session=shared_opener(self._sessions, endpoint, clock),
                connect=connect or (websockets_connect(ssl=self._trust) if self._trust is not None else None),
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
        """Every item of a list, following ``next_cursor`` until ``has_more`` is false (or the answer has no cursor, or repeats the one
        it was sent: a server that never advances ends the walk instead of looping). One page is fetched when the previous one is used up. Prefer ``client.strategies.list_all(...)``,
        which is typed; this works with any list method: ``Client.paginate(client.strategies.list, owned=True)``."""
        cursor = None
        while True:
            page = list_call(**params, cursor=cursor)
            yield from page.data
            if not page.pagination.has_more or not page.pagination.next_cursor or page.pagination.next_cursor == cursor:
                return
            cursor = page.pagination.next_cursor


class _BridgedClient(Client):
    """The synchronous facade the asynchronous client builds its operations from; its requests go through ``httpx.AsyncClient``."""

    def __init__(self, token: Optional[str], http: "httpx.AsyncClient", **options: Any) -> None:
        self._http = http
        super().__init__(token, **options)

    def _make_api_client(self, token: Optional[str], base_url: Optional[str], timeout: Optional[Timeout], http_client: Optional[urllib3.PoolManager], user_agent: Optional[str]) -> _ApiClient:
        return _build(token, base_url, timeout, None, user_agent, bridge=self._http)  # the requests go through httpx: its own trust


class AsyncClient(AsyncOperations):
    """The same API for ``asyncio``: every method is a coroutine and ``list_all`` an async iterator.

    The requests are sent with ``httpx.AsyncClient`` on your event loop (``pip install "traderspost[async]"``), and **cancelling a call
    cancels its request**: ``asyncio.wait_for(client.orders.create(...), 5)`` or ``task.cancel()`` closes the connection of a request still
    in flight, so it does not complete on your side. A request that already reached the server may still have been applied there: read
    the state before repeating a write. Arguments are those of :class:`Client`, except ``http_client``, an ``httpx.AsyncClient`` of
    yours (proxies, certificates, a test transport), which :meth:`aclose` does not close.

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
        http_client: Optional["httpx.AsyncClient"] = None,
        user_agent: Optional[str] = None,
        gateway_url: Optional[str] = None,
        ca_bundle: Optional[Union[str, "os.PathLike[str]"]] = None,
    ) -> None:
        if httpx is None:
            raise ConfigurationError('AsyncClient needs the httpx library: pip install "traderspost[async]"')

        if ca_bundle is not None and http_client is not None:
            raise ConfigurationError("Pass ca_bundle or http_client, not both: an http_client carries its own trust (httpx.AsyncClient(verify=context)).")

        self._owns_http_client = http_client is None
        self._http = http_client if http_client is not None else httpx.AsyncClient(follow_redirects=False, verify=_trust(ca_bundle) or True)
        self._client = _BridgedClient(token, self._http, base_url=base_url, timeout=timeout, user_agent=user_agent, gateway_url=gateway_url, ca_bundle=ca_bundle)
        super().__init__(self._client)
        self._sessions = SessionShare(async_opener=lambda: self.streaming.open())  # the streams of this client share one session request

    @classmethod
    def from_env(cls, token: Optional[str] = None, *, base_url: Optional[str] = None, gateway_url: Optional[str] = None, **options: Any) -> "AsyncClient":
        """Like :meth:`Client.from_env`: a client set up from ``TRADERSPOST_TOKEN``, ``TRADERSPOST_BASE_URL`` and ``TRADERSPOST_GATEWAY_URL``, for
        development, tests and the CI of your own app (an empty variable is not set; an argument you pass wins)."""
        return cls(
            token if token is not None else _from_environment(TOKEN_ENVIRONMENT_VARIABLE),
            base_url=base_url if base_url is not None else _from_environment(BASE_URL_ENVIRONMENT_VARIABLE),
            gateway_url=gateway_url if gateway_url is not None else _from_environment(GATEWAY_URL_ENVIRONMENT_VARIABLE),
            **options,
        )

    async def aclose(self) -> None:
        """Closes the connections this client opened (an ``http_client`` you passed is yours to close)."""
        if self._owns_http_client:
            await self._http.aclose()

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
            open_session=shared_async_opener(self._sessions, endpoint, clock),
            connect=connect or (websockets_connect(ssl=self._client._trust) if self._client._trust is not None else None),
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
