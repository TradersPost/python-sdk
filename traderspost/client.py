"""The TradersPost API client: the generated API classes behind ``client.<group>.<name>(...)``, with an
Idempotency-Key on every write, the retries the API invites (a 429, and a 503 that carries Retry-After and does not say
``outcome_unknown``) honoring Retry-After, a pagination iterator and typed problem errors."""

from __future__ import annotations

import email.utils
import json
import math
import time
import uuid
from typing import Any, Callable, Iterator, Optional

from traderspost._operations import Operations
from traderspost._generated.api_client import ApiClient
from traderspost._generated.configuration import Configuration
from traderspost._generated.exceptions import ApiException

VERSION = "0.1.0"
USER_AGENT = f"traderspost-python/{VERSION}"
DEFAULT_BASE_URL = "https://api.traderspost.io"
_WRITES = {"POST", "PUT", "PATCH", "DELETE"}
_RETRIED = {429, 503}


class ProblemError(ApiException):
    """A non-2xx answer: ``status`` is the HTTP status, ``code`` the API's stable error code, ``problem`` the whole
    ``application/problem+json`` body. Switch on ``code``, not on ``detail``."""

    def __init__(self, status: int, problem: dict[str, Any], body: Optional[str], request_id: Optional[str]) -> None:
        super().__init__(status=status, reason=problem.get("title"), body=body)
        self.problem = problem
        self.request_id = request_id
        self.message = problem.get("detail") or problem.get("title") or f"HTTP {status}"

    @property
    def code(self) -> Optional[str]:
        code = self.problem.get("code")
        return code if isinstance(code, str) else None

    def __str__(self) -> str:
        return f"{self.status} {self.code}: {self.message}"


def _retry_delay(retry_after: Optional[str], attempt: int) -> float:
    """Seconds to wait: Retry-After as seconds or as a date, at most 30; the backoff when it is missing or cannot be read."""
    backoff = min(0.5 * 2**attempt, 8.0)

    if retry_after is None:
        return backoff

    try:
        seconds = float(retry_after)
    except ValueError:
        try:
            moment = email.utils.parsedate_to_datetime(retry_after)
        except (TypeError, ValueError, IndexError):
            return backoff
        return min(max(moment.timestamp() - time.time(), 0.0), 30.0)

    if not math.isfinite(seconds) or seconds < 0:
        return backoff

    return min(seconds, 30.0)


def _retryable(response: Any) -> bool:
    """A 429, or a 503 with Retry-After whose body does not say ``outcome_unknown``: the API says a 503 without Retry-After or with
    ``outcome_unknown`` may have been applied, and a retry of a write must not follow it."""
    if response.status == 429:
        return True

    if response.status != 503 or response.getheader("Retry-After") is None:
        return False

    try:
        body = json.loads(response.data)
    except (TypeError, ValueError):
        return True

    return not (isinstance(body, dict) and body.get("outcome_unknown") is True)


class _ApiClient(ApiClient):
    def __init__(self, configuration: Configuration, max_retries: int, sleep: Callable[[float], None]) -> None:
        super().__init__(configuration)
        self.user_agent = USER_AGENT
        self._max_retries = max_retries
        self._sleep = sleep

    def call_api(self, method, url, header_params=None, body=None, post_params=None, _request_timeout=None):  # type: ignore[no-untyped-def]
        headers = dict(header_params or {})

        if method.upper() in _WRITES and not any(name.lower() == "idempotency-key" for name in headers):
            headers["Idempotency-Key"] = str(uuid.uuid4())

        attempt = 0
        while True:
            response = super().call_api(method, url, headers, body, post_params, _request_timeout)

            if response.status not in _RETRIED or attempt >= self._max_retries:
                return response

            response.read()  # type: ignore[no-untyped-call]

            if not _retryable(response):
                return response

            self._sleep(_retry_delay(response.getheader("Retry-After"), attempt))  # type: ignore[no-untyped-call]
            attempt += 1

    def response_deserialize(self, response_data, response_types_map=None):  # type: ignore[no-untyped-def]
        try:
            return super().response_deserialize(response_data, response_types_map)
        except ApiException as error:
            if isinstance(error, ProblemError):
                raise
            body = error.body if isinstance(error.body, str) else None
            try:
                problem = json.loads(body) if body else {}
            except ValueError:
                problem = {}
            if not isinstance(problem, dict):
                problem = {}
            request_id = response_data.getheader("X-Request-Id")
            raise ProblemError(response_data.status, problem, body, request_id) from error


class Client(Operations):
    """``Client(token="...").orders.create(id, create_order_input, dry_run=True)``"""

    def __init__(
        self,
        token: str,
        base_url: str = DEFAULT_BASE_URL,
        max_retries: int = 3,
        sleep: Callable[[float], None] = time.sleep,
    ) -> None:
        configuration = Configuration(host=base_url.rstrip("/"), access_token=token)
        configuration.retries = False  # urllib3 would also retry a GET on 429 behind our back; this client owns retries
        super().__init__(_ApiClient(configuration, max_retries, sleep))

    @staticmethod
    def paginate(list_call: Callable[..., Any], **params: Any) -> Iterator[Any]:
        """Every item of a list, following ``next_cursor`` until ``has_more`` is false:
        ``for strategy in Client.paginate(client.strategies.list, owned=True)``."""
        cursor = None
        while True:
            page = list_call(**params, cursor=cursor)
            yield from page.data
            if not page.pagination.has_more or not page.pagination.next_cursor:
                return
            cursor = page.pagination.next_cursor
