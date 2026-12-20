# TradersPost Python SDK

The Python client for the [TradersPost API](https://docs.traderspost.io). Use it to
read and change your account, strategies, subscriptions, orders and positions from Python code.

| | |
|---|---|
| Package | `traderspost` (PyPI) |
| Requires | Python 3.10 or newer |
| API | `https://api.traderspost.io`, version 1 (`/v1`) |
| Status | **Preview.** Not published to PyPI yet. |

## Install

Until the package is published to PyPI, install it from the repository:

```bash
pip install "git+https://github.com/TradersPost/traderspost-python.git"
```

Once published: `pip install traderspost`. (Installing from a clone with `pip install .` leaves `build/` and `*.egg-info` beside the sources; git ignores both.)

## Authentication

Every call sends `Authorization: Bearer <token>`. A token is one of:

- a **personal API token**, made in your account settings, for your own account;
- an **OAuth access token**, which a trader's approval gives your app, for the accounts that approved it.

A token acts for one account and carries the scopes it was given. Live trading needs `write:trading:live`; the default scopes
cover reading, configuration and paper trading. Keep tokens out of source control: read them from the environment.

## Quick start

```python
from traderspost import Client

client = Client()  # reads the token from TRADERSPOST_TOKEN

for strategy in client.strategies.list_all(owned=True):
    print(strategy.id, strategy.name)
```

[`examples/quickstart.py`](examples/quickstart.py) is this snippet, and CI compiles it.
[`examples/dry_run_order.py`](examples/dry_run_order.py) lists strategies, then previews an order.

## Configuration

```python
import urllib3

from traderspost import Client

client = Client(
    token="...",                                # default: the TRADERSPOST_TOKEN environment variable
    base_url="https://api.traderspost.io",     # default: the TRADERSPOST_BASE_URL environment variable, else this
    timeout=30.0,                               # seconds, or a (connect, read) pair; default 30
    max_retries=2,                              # default 2; 0 turns retries off
    http_client=urllib3.PoolManager(retries=False),  # your own pool: proxies, certificates, a test double
    user_agent="my-bot/1.2",                    # appended to the User-Agent
)
```

`Client()` sends your token to `https://api.traderspost.io` unless `base_url` or `TRADERSPOST_BASE_URL` names another server: set
`TRADERSPOST_BASE_URL` first when you try the examples against a test or local environment.

Without a token (argument or environment) the constructor raises `ConfigurationError`: the client never sends an empty bearer.
A client is safe to share between threads. Close it when you are done, or use it as a context manager (`with Client() as client:`);
a pool you pass in yourself is yours to close. Using a client after `close()` simply opens new connections.

## Calls and types

`client.<group>.<name>(...)` mirrors the API: `client.strategies.get(strategy_id)`, `client.orders.create(account_id, order)`.
Required arguments come first; every optional one is keyword-only. Requests and answers are typed models
(`from traderspost.models import CreateOrderInput, OrderSide`), and the package ships `py.typed`. Decimal amounts are strings:

```python
from traderspost.models import CreateOrderInput, OrderSide, OrderTypeValue

order = client.orders.create(
    account_id,
    CreateOrderInput(symbol="AAPL", side=OrderSide.BUY, order_type=OrderTypeValue.MARKET, quantity="10"),
)
```

For `asyncio`, use `AsyncClient`: the same calls as coroutines, and `async for` over `list_all`. It runs each request on a worker
thread, so the event loop never blocks.

```python
async with AsyncClient() as client:
    async for strategy in client.strategies.list_all(owned=True):
        print(strategy.name)
```

A parameter the API reads as a comma separated list (`symbols`) takes a Python list too: `client.quotes.list(account_id, ["AAPL", "MSFT"])`.

## Pagination

A list call answers one page. `list_all` yields every item and fetches the next page when you need it:

```python
for order in client.orders.list_all(account_id, limit=100):
    ...
```

`client.<group>.list(cursor=...)` answers one page (`page.data`, `page.pagination.next_cursor`) when you want to keep the cursor.

## Dry runs

A write that can be previewed comes as two methods: `enable` answers what was done, `preview_enable` answers what it would do and
changes nothing.

```python
preview = client.strategies.preview_enable(strategy_id)   # nothing changes
result = client.strategies.enable(strategy_id)             # the write
```

## Errors

Every failure of a call is a `TradersPostError`, including an argument the client refuses before sending anything
(`InvalidArgumentError`, also a `ValueError`: `strategy_id: Input should be a valid UUID`). Building a model yourself
(`CreateOrderInput(quantity=10)`) raises pydantic's own `ValidationError`. Catch the subclass you care about:

```python
from traderspost import AuthenticationError, NotFoundError, RateLimitError, TradersPostError, ValidationFailedError

try:
    client.strategies.get(strategy_id)
except NotFoundError:
    ...                                          # 404
except ValidationFailedError as error:           # 422
    for issue in error.errors:
        print(issue.field, issue.message)
except RateLimitError as error:                  # 429, after the retries
    print("wait", error.retry_after)
except AuthenticationError:                      # 401: the token is missing, invalid or expired
    ...
except TradersPostError as error:
    print(error.status, error.code, error.request_id)
```

| Class | When |
|---|---|
| `AuthenticationError` | 401 |
| `PermissionDeniedError` | 403 (missing scope), 402 (plan) |
| `NotFoundError` | 404 |
| `ConflictError` | 409 |
| `ValidationFailedError` | 422, with `errors` (`field`, `message`) |
| `RateLimitError` | 429, with `retry_after` |
| `ServerError` | 5xx |
| `APIConnectionError`, `APITimeoutError` | no answer came |
| `InvalidArgumentError` | an argument that is not valid; nothing was sent |
| `ConfigurationError` | the client was built without a token or with a bad value |

An error has `status`, `code` (the API's stable code: switch on it, not on the message), `message`, `problem` (the parsed
problem body), `request_id` (quote it to support), `retry_after`, `headers` and `retryable`.

## The HTTP answer

A call answers the model. To see the HTTP answer too (request id, headers, whether a key replayed an earlier call), wrap the call:

```python
answer = client.with_response(client.orders.create, account_id, order)
print(answer.data, answer.status, answer.request_id, answer.idempotent_replayed)
```

`AsyncClient.with_response` does the same for coroutines. Set `logging.getLogger("traderspost").setLevel(logging.DEBUG)` to log each
request, status, request id and retry (never the token or a body).

An enum value this version does not know (a new status the server sends) is kept as the raw string and never fails the call;
the known values are typed members (`order.status == "filled"` and `OrderStatus.FILLED` both work).

## Retries and idempotency

Every write (`POST`, `PUT`, `PATCH`, `DELETE`) carries an `Idempotency-Key`, a random UUID per call; pass `idempotency_key="..."` to
choose it. A retry of the call sends the same key, so the API answers the first result and nothing is done twice.

The client retries up to `max_retries` times with exponential backoff and jitter, honoring `Retry-After`:

- a 429 and a 503 that carries `Retry-After`, for reads and writes;
- a 502, 503 or 504 for reads;
- a connection that failed before any request was sent, for reads and writes; a lost connection after the request was sent, for reads only.

An order create or modify and a position close (and their previews) act at a broker, so they are retried only after a 429 (the API's own rate limit: nothing reached the broker) or a connection that failed before the request was sent, never after a 502, 503 or 504, a timeout or a lost connection.

It never retries another 4xx, a 503 that says `outcome_unknown`, or a write after a 502 or 504 (the broker may have received it): a
missed order is better than a second one. Read the state, then decide.

## Testing your code

The client and its resources are plain classes, so a test needs no network. Either put a double in place of the client:

```python
from unittest.mock import create_autospec

from traderspost import Client


def count_enabled(client: Client) -> int:
    return sum(1 for _ in client.strategies.list_all(enabled=True))


def test_with_a_double_of_the_client():
    client = create_autospec(Client, instance=True)
    client.strategies.list_all.return_value = iter(["momentum", "mean-reversion"])

    assert count_enabled(client) == 2
```

(`from traderspost.resources import Strategies` and the other resource classes are there to `create_autospec` one group.)

Or keep the real client and answer at the HTTP level with the `http_client` argument:

```python
import json
from unittest.mock import MagicMock

page = {"data": [], "pagination": {"limit": 100, "has_more": False, "next_cursor": None}}
pool = MagicMock()
pool.request.return_value = MagicMock(status=200, reason="OK", headers={}, data=json.dumps(page).encode())

assert count_enabled(Client("test-token", http_client=pool)) == 0
```

## Versioning

The package follows semantic versioning. Until 1.0 a minor release may change the API; the changes are listed in the release notes.

## Documentation

- [API reference and guides](https://docs.traderspost.io)
- [The `tp` command line](https://github.com/TradersPost/traderspost-cli), for the same API from a terminal

## Licence

Licensed under the [Apache License 2.0](LICENSE).

## About this repository

Most of it is generated by a pinned OpenAPI Generator from the API description and is rewritten on every sync: do not edit
generated files by hand, because a sync replaces them. It is kept in step with the API by pull requests from the TradersPost
team. Report a problem with this SDK by [opening an issue](../../issues); for the API or your account, contact TradersPost support. Security problems: see [SECURITY.md](SECURITY.md).
