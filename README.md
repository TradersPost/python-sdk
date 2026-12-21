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

Once published: `pip install traderspost`. For `AsyncClient` add the `async` extra: `pip install "traderspost[async]"` (it brings `httpx`); for [streaming](#streaming) add `streaming` (it brings `websockets`), or both: `pip install "traderspost[async,streaming]"`. (Installing from a clone with `pip install .` leaves `build/` and `*.egg-info` beside the sources; git ignores both.)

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
    base_url="https://api.traderspost.io",     # default; this argument, or the variable through Client.from_env() only
    gateway_url="wss://relay.internal:8443",    # streams only: another gateway than the one a session names
    timeout=30.0,                               # seconds for the whole answer, headers and body (a pair adds up); default 30
    http_client=urllib3.PoolManager(retries=False),  # your own pool: proxies, certificates, a test double (an httpx.AsyncClient for AsyncClient)
    user_agent="my-bot/1.2",                    # appended to the User-Agent
    ca_bundle="/path/to/ca.pem",                # a private certificate authority to trust in addition to the system's (REST and streams)
)
```

`Client()` sends your token to `https://api.traderspost.io` unless you pass `base_url=` for another server (a test or local environment).
The plain constructor reads only `TRADERSPOST_TOKEN` from the environment: a stray `TRADERSPOST_BASE_URL` or `TRADERSPOST_GATEWAY_URL` is ignored, so a real token never goes to another server by accident. For another environment see the next section (`Client.from_env()` reads them when you ask).

Without a token (argument or environment) the constructor raises `ConfigurationError`: the client never sends an empty bearer.
A client is safe to share between threads. Close it when you are done, or use it as a context manager (`with Client() as client:`);
a pool you pass in yourself is yours to close. Using a client after `close()` simply opens new connections.

## Another environment (development and testing)

A customer's app needs no configuration: `Client()` talks to production (`https://api.traderspost.io`). To use a development or staging stack, point the client at it in one of three explicit ways. The plain constructor never reads an address from the environment, so a real token cannot be sent to another server by accident.

1. **Options.** `base_url=` is the API and `gateway_url=` the stream gateway (left out, the address the streaming session names).
2. **`Client.from_env()` / `AsyncClient.from_env()`**, for development, tests and the CI of your own app (a customer-facing app uses the plain constructor). It reads `TRADERSPOST_TOKEN`, `TRADERSPOST_BASE_URL` and `TRADERSPOST_GATEWAY_URL`, and nothing else. An argument you pass wins over its variable, and an empty variable counts as not set. The other options (`timeout`, `ca_bundle`...) are passed as keywords.
3. **A private certificate authority** (a dev stack with its own CA): `ca_bundle="/path/to/ca.pem"` trusts that CA **in addition to** the system's, for the requests and for the streams of the client (`Client` and `AsyncClient`). The standard `SSL_CERT_FILE` variable works too, for the REST client (urllib3), for `httpx` and for the stream socket, and so does your own transport: `http_client=urllib3.PoolManager(ca_certs=...)` (or an `httpx.AsyncClient(verify=context)`), and `connect=websockets_connect(ssl=context)` for one stream. Pass `ca_bundle` **or** `http_client`, not both. A certificate that is not trusted raises `APIConnectionError` (with the `ssl` error as `__cause__`) and ends a stream with `StreamFatalError`: no retry fixes it. Never turn verification off: the token travels in every request.

```python
from traderspost import Client

client = Client("tp_pat_dev", base_url="https://api.dev.example.test", gateway_url="wss://stream.dev.example.test", ca_bundle="/path/to/dev-ca.pem")
from_the_environment = Client.from_env(ca_bundle="/path/to/dev-ca.pem")
```

## Calls and types

`client.<group>.<name>(...)` mirrors the API: `client.strategies.get(strategy_id)`, `client.orders.create(account_id, order)`.
Required arguments come first; every optional one is keyword-only. Requests and answers are typed models
(`from traderspost.models import CreateOrderInput, OrderSide`), and the package ships `py.typed`. Decimal amounts are strings:

```python
from traderspost.models import CreateOrderInput, OrderSide, OrderType

order = client.orders.create(
    account_id,
    CreateOrderInput(symbol="AAPL", side=OrderSide.BUY, order_type=OrderType.MARKET, quantity="10"),
)
```

For `asyncio`, use `AsyncClient`: the same calls as coroutines, and `async for` over `list_all`. 
`AsyncClient` sends its requests with `httpx` (an optional extra: `pip install "traderspost[async]"`; the synchronous `Client` needs only urllib3), on your event loop. **Cancelling a call cancels its request**: `task.cancel()` or `asyncio.wait_for(client.orders.create(...), 5)` closes the connection of the request still in flight, so it does not complete on your side. A request that had already reached the server may still have been applied there: read the state before repeating a write. The timeout covers the headers and the body, and an error carries the same fields as the synchronous client. Pass `http_client=` an `httpx.AsyncClient` of yours for proxies, certificates or a test transport; it is not closed by `aclose()`. No worker thread is used: the request is awaited on your loop (the operation's request is built and its answer read on the loop's thread; a name that is not an IP address is resolved by asyncio's own resolver thread, as for any asyncio program).

```python
async with AsyncClient() as client:
    async for strategy in client.strategies.list_all(owned=True):
        print(strategy.name)
```

A parameter the API reads as a comma separated list (`symbols`) takes a Python list too: `client.quotes.list(account_id, ["AAPL", "MSFT"])`.

### Ids, decimals and unknown values

* **Ids.** A parameter that takes a record id accepts the string a model holds or a `uuid.UUID`: `client.strategies.get(strategy.id)` and `client.strategies.get(UUID(strategy.id))` are the same call, and a native `UUID` is sent lowercase and hyphenated. Models keep ids as strings (a broker's order id is not a UUID).
* **Decimals.** Answers keep decimal fields as strings, losslessly. A model you build also takes a `decimal.Decimal` or an `int` for a decimal field (`CreateOrderInput(quantity=Decimal("0.1") + Decimal("0.2"))` sends `"0.3"`): it is written as the exact plain decimal string, never in scientific notation (`Decimal("1E+30")` is `"1000000000000000000000000000000"`), and negative zero is written as `"0"`. A `float` is refused (`InvalidArgumentError`): it has already rounded. The decimals are converted when the model is built, and the type checkers accept them (`Union[str, Decimal, int]` for the decimal fields of the input models; answers stay `str`). Pass a model, not a `dict`: a `Decimal` inside a nested plain `dict` is not converted.
* **Unknown enum values.** A value the server adds later never fails the call and is not a made-up member: the field keeps the raw `str` (`order.status == "future_status"`), and it is written back unchanged (`to_dict()`, `to_json()`). A known value is the enum member, which is a `str` too, so `order.status == "filled"` and `order.status == OrderStatus.FILLED` both work. A filter you pass as an argument (`status=`) must be a value this version knows.

## Per-call options

Every call also takes these keyword-only options, after its own arguments (the Python spelling of one options object):

| Option | Meaning |
|---|---|
| `timeout=` | This call's deadline in seconds, headers **and** body (or a `(connect, read)` pair). It replaces the client's `timeout` for this call only. |
| `idempotency_key=` | Writes only (a read has no such argument: passing one is a `TypeError`). It replaces the automatic key. |
| `headers=` | Extra request headers for this call (a trace id). `Authorization`, `Content-Type`, `Accept` and `Idempotency-Key` cannot be replaced: asking to is an `InvalidArgumentError`, nothing is sent. |
| `on_response=` | A callable that receives a `ResponseInfo` (`status`, `headers`, `request_id`, `idempotent_replayed`, `retry_after`) of the final answer, an error status included. `client.with_response(call, ...)` still answers the data together with the HTTP facts. |

```python
client.orders.create(
    account_id,
    order,
    idempotency_key="signal-4711",
    timeout=5,
    headers={"X-Trace-Id": "trace-42"},
    on_response=lambda info: print(info.status, info.request_id),
)
```

A bad option raises `InvalidArgumentError` before anything is sent. `list_all` passes the options to each page request. Cancelling an `AsyncClient` call is cancelling its task (`task.cancel()`, `asyncio.wait_for`): there is no cancel option. There is no `max_retries`: the SDK never retries.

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
(`InvalidArgumentError`, also a `ValueError`: `strategy_id: Input should be a valid UUID`) and a model you build with a value that is
not valid (`CreateOrderInput(quantity=10.5)`: a float has already rounded; pass a string, a `Decimal` or an `int`). Catch the branch you care about:

```python
from traderspost import ApiError, AuthenticationError, NotFoundError, RateLimitError, TradersPostError, ValidationFailedError

try:
    client.strategies.get(strategy_id)
except NotFoundError:
    ...                                          # 404
except ValidationFailedError as error:           # 422
    for issue in error.errors:
        print(issue.field, issue.message)
except RateLimitError as error:                  # 429
    print("wait", error.retry_after)
except AuthenticationError:                      # 401: the token is missing, invalid or expired
    ...
except ApiError as error:                         # any other status: 400, 405, 410, 413...
    print(error.status, error.code, error.request_id)
except TradersPostError as error:                # no answer, a timeout, a bad argument
    print(error.message, error.outcome_unknown)
```

```
TradersPostError                      the root: message, code, errors, retryable, outcome_unknown
├── ApiError                          the API answered: status, headers, problem, body, request_id, retry_after, idempotency_key
│   ├── BadRequestError               400
│   │   └── ValidationFailedError     422, with errors (field, message)
│   ├── AuthenticationError           401
│   ├── PaymentRequiredError          402 (the plan)
│   ├── PermissionDeniedError         403 (required_scopes)
│   ├── NotFoundError                 404
│   ├── ConflictError                 409
│   ├── RateLimitError                429, with retry_after
│   └── ServerError                   5xx
│                                     any other status (405, 410, 413...) is an ApiError itself: never lost
├── APIConnectionError                no answer came (refused, reset, DNS, TLS); __cause__ is the underlying error
├── APITimeoutError                   the deadline passed (headers or body); __cause__ is the underlying error
├── ConfigurationError                the client was built without a token or with a bad value: nothing was sent
├── InvalidArgumentError              an argument or a model that is not valid, with errors (field, message): nothing was sent
└── StreamClosedError                 a stream ended and is not reconnected (StreamFatalError, StreamReplacedError), with close_code
```

A local error (`ConfigurationError`, `InvalidArgumentError`) is outside the `ApiError` branch and has none of its fields (no `status`,
`headers`, `retry_after`). An `APIConnectionError` and an `APITimeoutError` have no status either, but carry the `idempotency_key` of a write.

Every error has `message`, `code` (the API's stable code: switch on it, not on the message), `errors`, `retryable` and `outcome_unknown` (advisory hints: the SDK never retries, see Retries and idempotency). An `ApiError` also has `status`, `problem` (the parsed
problem body), `request_id` (quote it to support), `retry_after`, `headers`, `body` (the raw text) and `idempotency_key` (of a write); `PermissionDeniedError` adds `required_scopes`.

**`outcome_unknown`** is on every error. It is true only for a write (`POST`, `PUT`, `PATCH`, `DELETE`) that may have been applied and for
which there is no definitive answer: a timeout or a lost connection after the request was sent, a stalled body, a bare 502, 503 or 504
(a 503 without `Retry-After`, or with `outcome_unknown` or `Idempotency-Key-Kept: true`), and a 408. For an order or position write (place, modify or cancel an order, cancel all orders, close a position or all positions, and their previews) any 5xx (500 included) and a 408 say so, whatever `Retry-After` or the body says, and `retryable` is false. It is never true for a read, for any
other 4xx, or for a failure before the request was sent, and it is never true together with `retryable`. When `outcome_unknown` is true the call may have been applied: read the state, or repeat it with the same idempotency key; never repeat it with a new key.

## The HTTP answer

A call answers the model. To see the HTTP answer too (request id, headers, whether a key replayed an earlier call), wrap the call:

```python
answer = client.with_response(client.orders.create, account_id, order)
print(answer.data, answer.status, answer.request_id, answer.idempotent_replayed)
```

`AsyncClient.with_response` does the same for coroutines. Set `logging.getLogger("traderspost").setLevel(logging.DEBUG)` to log each
request, status and request id (never the token or a body).

## Streaming

Real-time quotes (the `market` endpoint) and orders and positions (the `trading` endpoint) come over WebSockets. Install the extra:

```sh
pip install "traderspost[streaming]"
```

A stream is an async iterator of typed messages (`QuoteUpdate`, `OrderUpdate`, `PositionUpdate`, `Snapshot`, `AccountStatus`...; decimals are strings). It opens a new session for every connection (the `market` and `trading` streams of one client that connect within 10 seconds share one session request, each taking its own ticket once), subscribes, pings, renews its session before it ends, and reconnects with a back-off, subscribing again each time (it stops on a refused upgrade with a 4xx other than 408 and 429; a 401 gets one more try with a fresh session), so the loop just reads:

```python
import asyncio

from traderspost import AsyncClient
from traderspost.stream_messages import QuoteUpdate, Reconnecting
from traderspost.streaming import Subscription


async def main() -> None:
    async with AsyncClient() as client:
        async with client.stream("market", Subscription.quotes(["AAPL", "BTC-USD"])) as stream:
            async for message in stream:
                if isinstance(message, QuoteUpdate):
                    print(message.data.symbol, message.data.bid, message.data.ask)
                elif isinstance(message, Reconnecting):
                    print("reconnecting in", round(message.delay, 1), "seconds")


asyncio.run(main())
```

Without asyncio, the same stream is a plain `for` loop on a background thread (`Client` instead of `AsyncClient`):

```python
from traderspost import Client, StreamFatalError
from traderspost.stream_messages import OrderUpdate, PositionUpdate, Snapshot
from traderspost.streaming import Subscription

client = Client()

try:
    with client.stream("trading", Subscription.trading()) as stream:
        for message in stream:
            if isinstance(message, Snapshot):
                print("snapshot of", message.stream, "with", len(message.data), "items")
            elif isinstance(message, OrderUpdate):
                print(message.event, message.data.symbol, message.data.status, message.data.filled_quantity)
            elif isinstance(message, PositionUpdate):
                print("position", message.data.symbol, message.data.quantity)
except StreamFatalError as error:
    print("the stream was refused:", error.close_code)
```

* A message type or field this version does not know never breaks the stream: it arrives as `Unknown` (with the raw JSON), and an enum value it does not know is kept as the raw string.
* `Reconnecting` tells you the socket ended: what you hold from it is stale, and the new connection starts with new snapshots. Its `close_code` is the WebSocket close code (`1006` when the connection was lost without one) and `None` when there was no socket (the session or the handshake failed: `cause` says which).
* Add subscriptions while it runs with `await stream.subscribe(Subscription.quotes(["MSFT"]))` or with the protocol's own fields, `await stream.subscribe(channel="quotes", symbols=["MSFT"])`; it answers the `Subscription` that `unsubscribe` takes.
* **Only a TradersPost Paper account?** Paper is an account like any other, and it streams quotes only (not orders or positions). A token with only Paper gets a session with the `market` endpoint and the Paper account in `accounts` (channels `["quotes"]`), and quotes for `accounts` `"all"` or for its id arrive tagged with that id. `sources` still name TradersPost's own feeds (`Subscription.quotes(["AAPL"], sources=["massive"])`). `client.stream("trading", ...)` raises `StreamFatalError` (close code `4403`, never retried, no socket opened) when the session has no trading endpoint: the token lacks `stream:trading` or none of its accounts carries orders and positions. Use a broker account that streams (a broker's own paper account works) or REST polling. A `stream:trading`-only token with nothing that streams orders or positions has no session at all (`ValidationFailedError`, `no_streamable_accounts`).
* `gateway_url=` on the client connects to another gateway than the one a session names. `connect=` replaces the WebSocket library: an `async def connect(url, subprotocol, ticket)` that returns a `Socket` whose `recv` and `send` raise `SocketClosed(code)` when the connection ends, and that raises `HandshakeError(status)` when the upgrade is refused (see `help(traderspost.streaming)`).
* `4400` and `4403` raise `StreamFatalError` and are never retried. `4409` (a newer connection replaced this one) raises `StreamReplacedError`: reconnecting would take it back, so pass `reconnect_on_replaced=True` to opt in. `4410` (nothing to watch) ends the loop.
* The queue holds 1000 messages (`queue_size=`). When you read slower than the quotes arrive, the oldest quotes are dropped (`stream.dropped_quotes` counts them). Orders, positions and snapshots are never dropped: the stream stops reading the socket until you catch up.
* `await stream.close()` (or leaving the `async with`) is safe to call twice and from a cancelled task, and it releases the socket and every task. Pass `connect=` and `clock=` to a stream to test your code without a network or real time.
* The stream never uses the reconnect of the `websockets` library: a ticket works once, so every connection needs a new session.

## Retries and idempotency

**The SDK never retries a call: handle a failure yourself.** One call is one request. A timeout, a 429, a 5xx or a lost connection raises
at once, and the error holds what you need to decide: `status`, every response header (`headers`, lower-cased names), the parsed problem
(`problem`) and the raw text of the body (`body`), `request_id`, `retry_after` (seconds, read from `Retry-After` as a number or as a date;
`None` when absent), and, for a write, the `idempotency_key` that was sent. A failure with no answer (`APIConnectionError`,
`APITimeoutError`) carries the underlying error as `__cause__`. The `timeout` covers the whole answer, headers and body.

Every write (`POST`, `PUT`, `PATCH`, `DELETE`) carries an `Idempotency-Key`, a random UUID per call; pass `idempotency_key="..."` to choose
it. To repeat a write, send it again with the **same** key (`error.idempotency_key`, or your own): the API answers the first result and
nothing is done twice. A new key is a new call.

```python
import time

from traderspost import ApiError, RateLimitError, TradersPostError

try:
    client.orders.create(account_id, order, idempotency_key="signal-4711")
except RateLimitError as error:
    time.sleep(error.retry_after or 1)          # seconds, from Retry-After (a number or a date); None when absent
    client.orders.create(account_id, order, idempotency_key=error.idempotency_key)  # the same key: nothing is done twice
except TradersPostError as error:
    print(error.message, error.retryable, error.outcome_unknown)    # no answer, a timeout...
```

`error.retryable` is an advisory hint, derived from the status and the kind of call. It is true only where repeating the same call (a write:
with the same idempotency key) is safe, and the SDK never acts on it. A read: after a 429, 502, 503 or 504, or when no answer came (a timeout
included). A write: after a 429, after a 503 with `Retry-After` that does not say `outcome_unknown` and is not `Idempotency-Key-Kept: true`,
and after a connection that failed before the request was sent. An order create or modify and a position close (and their previews) act at a
broker: after a 429 or such a connection failure only, never after a 503. It is false for every other failure of a write and for every other 4xx; for a write after a bare 502, 503 or 504, a timeout, a
lost connection or a stalled body (it may have been applied) `outcome_unknown` is true instead: read the state first in those cases, because a missed order is
better than a second one. When `outcome_unknown` is true the call may have been applied: read the state, or repeat it with the same idempotency key; never repeat it with a new key.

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
