# TradersPost Python SDK

The Python client for the [TradersPost API](https://docs.traderspost.io). Use it to
read and change your account, strategies, subscriptions, orders and positions from Python code.

| Property | Value |
|---|---|
| Package | `traderspost` (PyPI) |
| Requires | Python 3.10 or newer |
| API | `https://api.traderspost.io`, version 1 (`/v1`) |
| Status | **Preview.** Version 0.5.0 is published to PyPI. |

## Install

```bash
pip install traderspost
```

For `AsyncClient` add the `async` extra: `pip install "traderspost[async]"` (it brings `httpx`); for [streaming](#streaming) add `streaming` (it brings `websockets`), or both: `pip install "traderspost[async,streaming]"`. (Installing from a clone with `pip install .` leaves `build/` and `*.egg-info` beside the sources; git ignores both.)

## Authentication

Every call sends `Authorization: Bearer <token>`. A token is one of:

- a **personal API token**, made in your account settings, for your own account;
- an **OAuth access token**, which a trader's approval gives your app, for the accounts that approved it.

A token acts for one account and carries the scopes it was given. Live trading needs `write:trading:live`; the default scopes
cover reading, configuration and paper trading. Keep tokens out of source control: read them from the environment. When you
pass no token, `Client()` reads `TRADERSPOST_TOKEN`; with neither, building the client raises `ConfigurationError`,
and no call ever sends an empty bearer.

**The default API is production.** Unless you point it elsewhere with `base_url=`, the client talks to `https://api.traderspost.io`, and a token for a live account trades with real money: set it before you run an example against a
development or staging host, or the token goes to production. The only environment variable the client reads for its
settings is `TRADERSPOST_TOKEN`: no variable changes the address, so a stray one cannot send your token to another server.
A token without `write:trading:live` cannot place a live order whatever the address.

## Sign in with OAuth

An app that acts for other people asks each person to approve it instead of asking for their tokens: the OAuth 2.1 authorization code
flow with PKCE (`S256`), which the API supports with refresh tokens and apps that register themselves. The result is an OAuth access
token for [Authentication](#authentication): the account of the person who approved, and the scopes they approved.
`OAuth` has one call for each step and needs neither a token nor a client. It sends nothing for the steps that need no server.

1. **Make the helpers** with your app: `OAuth(OAuthConfig(client_id=...))`. An app is a client id you registered (`oauth.register(name, redirect_uris)`), or the
   `https` address of a file it hosts (`ClientMetadataDocument` writes it). A server other than production says where its sign-in
   page is: read it with `oauth.discover()` and give it to the helpers with `config.with_metadata(metadata)`. Reading it checks that
   the server's `issuer` is exactly the address you asked, character for character. The helpers use `https` for every address; plain
   `http` is accepted only for `localhost`, `127.0.0.1` and `[::1]`.
2. **Build the authorization request** with `oauth.new_authorization_request(redirect_uri, scopes)`: the address to send the person to, the redirect address you
   registered, and the scopes you ask for (`Scope` and `Scope.defaults()`; leave them out and the request names none, which the API reads as the
   two read scopes only; the helpers' default set, which you pass yourself, is read, configuration, paper trading and the two streams,
   never live trading). It returns `url`, `state` and `code_verifier`. Keep the state and the
   code verifier on your server, in the person's session, **never in the address or the browser**.
3. **Send the person to the address.** They sign in to TradersPost and approve or refuse.
4. **Read the redirect** with `parse_callback(callback_url, state, issuer)`: it gives the code only when the state is the one you kept and the answer
   comes from the authorization server you asked (the `iss` of RFC 9207). A redirect that repeats `state`, `iss` or `code` is refused.
   When the person said no, or anything is wrong, it raises `OAuthError`, and the code is not used.
5. **Trade the code for tokens** with `oauth.exchange(code, redirect_uri, code_verifier)` and the code verifier. A code works once: using it twice is an
   `invalid_grant` that also revokes the tokens it gave. If the call ends without an answer (a connection or timeout error, or a call
   you cancelled or aborted), or with an answer that cannot be used (a proxy's 5xx, not JSON, too large), the server may already have
   spent the code: start the sign-in again rather than send it twice.
6. **Use the access token** as the token of the client, where you would pass a personal API token ([Authentication](#authentication)).
7. **Renew it** with `oauth.refresh(refresh_token)` before it ends (`tokens.expired(margin_seconds)` (the margin is in seconds) says when). The refresh token changes at each renewal:
   **store the new one**, and keep the tokens like passwords. A renewal may ask for fewer scopes than the approval gave, never more.
   A renewal that ends without an answer (a connection or timeout error, or a call you cancelled or aborted), or with an answer that
   cannot be used (a proxy's 5xx, not JSON, too large), may already have spent the old refresh token, and sending a spent one again
   revokes the whole grant: sign the person in again instead of retrying with it.
   A program that renews by itself (a token provider) therefore forgets the refresh token before it sends it, and keeps the new tokens in
   memory before it stores them, so a failure of either step never sends a spent token. It lets a renewal that has started finish and
   keeps its tokens, also when the caller that needed them gives up or the program is about to end.
   Programs that share one stored token need a lock that all of them take. Under it, each reads the stored tokens again and renews only
   if those have expired. It stores them **without** the refresh token before it sends it, so none is there to be sent twice, and stores
   the new tokens before it lets the lock go. If the renewal fails, it puts the old token back and never sends it again itself: another
   program, or a restart, may try it once. A program that finds no refresh token signs the person in again.

The tokens come back as `TokenSet`. The SDK does not store them, does not renew them by itself and does not listen for the
redirect: your app does, in the way its kind of app does it (a web page, a command line tool on a loopback address, a private-use
address scheme on a phone). Printing a `TokenSet` or turning it into JSON leaves the
tokens out on purpose (`json.dumps` refuses it, while `dataclasses.asdict` and `pickle` keep the tokens: never log one that way), so store the access token, the refresh token, the expiry and the scopes yourself
(in an encrypted store, like a password) and rebuild the `TokenSet` from them with `TokenSet(access_token=..., refresh_token=..., scopes=..., expires_at=...)`.

**A server-side app with a secret** (a confidential app) passes it to the helpers (`OAuthConfig(client_id=..., client_secret=...)`, with `client_auth=ClientAuthMethod.CLIENT_SECRET_BASIC` for HTTP Basic), which send it in the body of the
token request, or as HTTP Basic when you choose that: never both. Keep the secret out of source control, as for a token. A public app (a program people
install, a single-page app) has no secret and relies on PKCE.

**Errors.** Every refusal of an OAuth endpoint is `OAuthError`, and it is not an error of a call of the API. It carries
`code`, `description`, `status`, `retry_after` and `challenge`: `invalid_grant` (a code or refresh token that is used, expired or revoked: sign the person in again),
`invalid_client` (a wrong secret), `invalid_scope`, `invalid_target`, and `temporarily_unavailable` with the wait it asks for when the
token endpoint's limit of 30 requests a minute for each app and address is passed. A server that cannot be reached is the connection or
timeout error of the SDK, as for any call. The helpers never follow a redirect, because a token request carries a secret: an answer that is
a redirect is a `bad_response`. If you give the helpers your own HTTP client, it must not follow redirects either.

An access token lasts one hour, so a program that runs longer, a stream above all, gives the client a `token_provider` instead of a
token: a function that returns the current access token (with `AsyncClient` it may be an `async def`). It is called before every
request and before every streaming session is opened (the first connection, each renewal and each reconnect). The SDK keeps nothing
of what it returns and renews nothing by itself: keep the `TokenSet`, refresh it when `expired` and return `access_token`. A refresh
token works once, so forget it before you send it (a refresh that fails may have spent it: the person signs in again), and keep the new
tokens in memory before you store them. A provider that raises or returns nothing fails that call with a `ConfigurationError` (yours
is its `__cause__`) before anything is sent. A stream that has never connected ends with
that error; once it has connected, a reconnect or a renewal asks the provider again after its back-off.

The `threading.Lock` in the example covers one process. Gunicorn, uWSGI and Celery workers are several: each keeps its own copy of the
tokens, so give `Store` a lock that all of them take (on a file or a database row), held until the new tokens are stored. Under it,
read the stored tokens again, renew only if those have expired too, and take the refresh token out of the store before you send it, as
the example does. Open the lock and build the client after the fork: workers that inherit an open lock file share its lock, and both
send the same refresh token.

With `AsyncClient` the wait for an `async def` provider counts against the timeout of the call: past it the call raises
`APITimeoutError` with nothing sent (`retryable`). The client never cancels your provider, because it may be waiting for a refresh
that other calls share: give it a timeout of its own, or each call leaves one more waiting while it hangs. A shared refresh that
something else cancels is a `ConfigurationError` for the calls that waited for it. A provider that blocks, with `Client` or
without `await`, is not covered by the timeout.

```python
"""Signs a person in with OAuth (authorization code + PKCE) and renews the token. Nothing is sent to a real server: the credentials are
fake and the token endpoint is a stand-in. For an asyncio app see `oauth_async.py`."""

import json
import threading
from dataclasses import replace
from typing import Any, Callable, Iterator, Optional, Set
from urllib.parse import quote

from traderspost import APIConnectionError, APITimeoutError, Client, OAuth, OAuthConfig, OAuthError, Scope, TokenSet, parse_callback

ISSUER = "https://api.traderspost.io"  # the `issuer` of oauth.discover(); read it once and keep it
REDIRECT_URI = "https://app.example/callback"


class FakeAnswer:
    status = 200
    headers = {"Content-Type": "application/json"}

    def __init__(self, count: int) -> None:
        self._body = json.dumps(
            {
                "access_token": f"example-access-token-{count}",
                "token_type": "Bearer",
                "expires_in": 3600,
                "refresh_token": f"example-refresh-token-{count}",
                "scope": "read:account read:trading",
            }
        ).encode()

    def stream(self, size: int) -> Iterator[bytes]:
        yield self._body

    def close(self) -> None:
        pass

    def release_conn(self) -> None:
        pass


class FakeServer:
    """A stand-in for the token endpoint, so this program sends nothing. Leave `http_client` out in your app."""

    def __init__(self) -> None:
        self.count = 0

    def request(self, method: str, url: str, **options: Any) -> FakeAnswer:
        self.count += 1

        return FakeAnswer(self.count)


class Store:
    """Stands for your encrypted store of the tokens, which every process that uses them shares."""

    def __init__(self, tokens: TokenSet) -> None:
        self.lock = threading.Lock()  # in several processes, a lock that holds across them (a file or database lock)
        self.tokens = tokens

    def load(self) -> TokenSet:
        return self.tokens

    def save(self, tokens: TokenSet) -> None:
        self.tokens = tokens


def renewing_provider(oauth: OAuth, store: Store, tokens: TokenSet, margin: float = 60) -> Callable[[], str]:
    """A `token_provider` that renews the token when it is (nearly) expired. A refresh token works once, and sending a spent one
    revokes the grant for every process, so it is out of the store while it is sent, and this process sends it once."""
    sent: Set[str] = set()
    unsaved: Optional[TokenSet] = None  # renewed here, but the store did not take them

    def access_token() -> str:
        nonlocal tokens, unsaved

        with store.lock:
            if tokens.expired(margin):
                saved = store.load()  # read again under the lock: another process may have renewed already

                if unsaved is not None and not saved.refresh_token:
                    saved = unsaved

                if saved.access_token != tokens.access_token and not saved.expired(margin):
                    tokens = saved
                else:
                    if not saved.refresh_token or saved.refresh_token in sent:
                        raise RuntimeError("Sign in again: there is no refresh token that is safe to send.")

                    sent.add(saved.refresh_token)
                    store.save(replace(saved, refresh_token=""))

                    try:
                        tokens = oauth.refresh(saved.refresh_token)
                    except BaseException:
                        store.save(saved)  # put back: another process, or a restart, may try it once
                        raise

                    try:
                        store.save(tokens)
                        unsaved = None
                    except Exception as error:  # this process now holds the only copy
                        print("The new tokens are not stored:", error)
                        unsaved = tokens

                    print("Renewed, with", ", ".join(tokens.scopes))

            return tokens.access_token

    return access_token


def main() -> None:
    # 1. Make the helpers with your app (a client id you registered). They need no token and no client. A confidential app adds client_secret=...
    oauth = OAuth(OAuthConfig(client_id="example-app", http_client=FakeServer()))

    # 2. Build the authorization request: keep `state` and `code_verifier` on your server, in the person's session, and send them to `url`.
    request = oauth.new_authorization_request(REDIRECT_URI, Scope.defaults())
    print("Send the person to", request.url.split("?")[0])

    # 3. The person approves, and the server sends them back to your redirect address. Here is that address, made up.
    callback_url = f"{REDIRECT_URI}?code=example-code&state={quote(request.state)}&iss={quote(ISSUER, safe='')}"

    try:
        # 4. Read the redirect: the code comes back only for your state and the server you asked.
        code = parse_callback(callback_url, request.state, ISSUER)

        # 5. Trade the code (it works once) for tokens.
        tokens = oauth.exchange(code, REDIRECT_URI, request.code_verifier)

        # 6. Give the client a function that returns the current access token: it is called before every request and every streaming
        #    session. The margin is 2 hours here only so that the fake 1 hour token takes the renewal; in your app leave it out.
        store = Store(tokens)
        access_token = renewing_provider(oauth, store, tokens, margin=7200)

        client = Client(token_provider=access_token, base_url="https://api.example.test")
        print("Signed in with", ", ".join(tokens.scopes), "for", type(client).__name__)

        access_token()  # what the client calls; called once by hand so that this program renews

        with store.lock:  # before the program ends, wait for a renewal another thread (a stream's, say) may be running
            pass
    except OAuthError as error:  # the person said no (access_denied), a wrong state, a refused code or refresh token
        print(error.code, error.description, error.status)
        raise
    except (APIConnectionError, APITimeoutError) as error:  # no answer from the server
        print(error)
        raise


if __name__ == "__main__":
    main()
```

With `asyncio`, wait for a running renewal before the program ends: `asyncio.run` cancels what is left, and a renewal cut off after
it was sent loses the grant.

```python
"""Renews an OAuth token from an asyncio program, given the tokens of a sign in (see `oauth.py`). Nothing is sent to a real server: the
credentials are fake and the token endpoint is a stand-in."""

import asyncio
from dataclasses import replace
from datetime import datetime, timedelta, timezone
from typing import Optional, Set

import httpx

from traderspost import APIConnectionError, APITimeoutError, AsyncClient, AsyncOAuth, OAuthConfig, OAuthError, TokenSet


def token_endpoint(request: httpx.Request) -> httpx.Response:
    """A stand-in for the token endpoint, so this program sends nothing. Leave `http_client` out in your app."""
    return httpx.Response(200, json={"access_token": "example-access-token-2", "token_type": "Bearer", "expires_in": 3600, "refresh_token": "example-refresh-token-2"})


class Store:
    """Stands for your encrypted store of the tokens, which every process that uses them shares."""

    def __init__(self, tokens: TokenSet) -> None:
        self.tokens = tokens

    def load(self) -> TokenSet:
        return self.tokens

    def save(self, tokens: TokenSet) -> None:
        self.tokens = tokens


class Tokens:
    def __init__(self, oauth: AsyncOAuth, store: Store, tokens: TokenSet) -> None:
        self.oauth = oauth
        self.store = store
        self.tokens = tokens
        self.sent: Set[str] = set()  # the refresh tokens this process has sent
        self.unsaved: Optional[TokenSet] = None  # renewed here, but the store did not take them
        self.renewing: Optional["asyncio.Task[None]"] = None

    async def access_token(self) -> str:
        """The `token_provider`: every call that finds the token expired waits for the one renewal."""
        if self.tokens.expired(60):
            if self.renewing is None or self.renewing.done():
                self.renewing = asyncio.create_task(self.renew())

            await asyncio.shield(self.renewing)  # a caller that is cancelled leaves the renewal running

        return self.tokens.access_token

    async def renew(self) -> None:
        # Processes that share the store take a lock they all share here (a database row lock, say), and hold it to the end.
        saved = self.store.load()  # read again under the lock: another process may have renewed already

        if self.unsaved is not None and not saved.refresh_token:
            saved = self.unsaved

        if saved.access_token != self.tokens.access_token and not saved.expired(60):
            self.tokens = saved

            return

        if not saved.refresh_token or saved.refresh_token in self.sent:
            raise RuntimeError("Sign in again: there is no refresh token that is safe to send.")

        self.sent.add(saved.refresh_token)
        self.store.save(replace(saved, refresh_token=""))  # sending a spent one revokes the grant for every process

        try:
            self.tokens = await self.oauth.refresh(saved.refresh_token)
        except BaseException:
            self.store.save(saved)  # put back: another process, or a restart, may try it once
            raise

        try:
            self.store.save(self.tokens)
            self.unsaved = None
        except Exception as error:  # this process now holds the only copy
            print("The new tokens are not stored:", error)
            self.unsaved = self.tokens

    async def close(self) -> None:
        """Call this before the program ends: `asyncio.run` cancels what is still running, and a renewal cut off after it was sent
        leaves you without a refresh token."""
        if self.renewing is None:
            return

        await asyncio.wait({self.renewing})  # does not cancel it

        error = None if self.renewing.cancelled() else self.renewing.exception()

        if self.renewing.cancelled() or isinstance(error, (OAuthError, APIConnectionError, APITimeoutError)):
            print("The last renewal did not finish, so sign in again:", error)
        elif error is not None:
            raise error


async def main() -> None:
    async with httpx.AsyncClient(transport=httpx.MockTransport(token_endpoint)) as fake:
        async with AsyncOAuth(OAuthConfig(client_id="example-app", http_client=fake)) as oauth:
            expired = TokenSet(access_token="example-access-token-1", refresh_token="example-refresh-token-1", expires_at=datetime.now(timezone.utc) - timedelta(minutes=1))
            tokens = Tokens(oauth, Store(expired), expired)

            try:
                async with AsyncClient(token_provider=tokens.access_token, base_url="https://api.example.test"):
                    print("Renewed to", "a new token" if await tokens.access_token() != expired.access_token else "the same token")
            finally:
                await tokens.close()


if __name__ == "__main__":
    asyncio.run(main())
```

[`examples/oauth.py`](examples/oauth.py) and [`examples/oauth_async.py`](examples/oauth_async.py) are type-checked by CI. `OAuth` is synchronous; `AsyncOAuth` has the same calls as coroutines for an asyncio app.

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
    http_client=urllib3.PoolManager(retries=False),  # your own pool: proxies, certificates, a test double (an httpx.AsyncClient for AsyncClient); with urllib3, timeout then bounds each read while the answer starts
    user_agent="my-bot/1.2",                    # appended to the User-Agent
    # ca_bundle="/path/to/ca.pem",              # instead of http_client: a private certificate authority to trust in addition to the system's (REST and streams)
)
```

A write that got no answer through a pool or client of yours (`http_client`) has an unknown outcome and is not `retryable`, a
refused connection included: only the SDK's own client can tell that nothing was sent. The client never retries, and tells a
`urllib3` pool of yours not to. An `httpx.AsyncClient` of yours, or anything else that repeats a request by itself, must not: an
error tells only about the last attempt, and you would not know how many orders the server saw. Closing a blocking stream cannot
cut a session request made through your own pool: it ends when that request's timeout does.

The same in every SDK:

- **Token.** Pass it as `token=`, or set `TRADERSPOST_TOKEN`; [Authentication](#authentication) says what happens with neither.
- **Production by default.** The client calls `https://api.traderspost.io` unless you set `base_url=`; [Another environment](#another-environment-development-and-testing) shows the options and the opt-in helper that read an address.
- **Gateway.** `gateway_url=` moves the streams only (a path on it, such as a proxy at `/tp`, is kept in front of the stream path); left out, a stream connects to the address its streaming session names. The ticket is sent to that host: name only one you trust.
- **Timeout.** 30 seconds by default, for the headers and the body of one request.
- **Sharing.** A client is safe to share between threads. Close it when you are done, or use it as a context manager (`with Client() as client:`); a pool you pass in yourself is yours to close. Using a client after `close()` simply opens new connections.

## Types

Requests and answers are typed models. In every SDK ids are strings (a broker's order id is not a UUID: pass a model's `id` back as it
is), decimal amounts such as prices and quantities are strings in the answers, so no digit is lost, and a value the API adds to an enum
later never fails reading an answer ([Versioning](#versioning)). How a request writes a decimal is under [Decimals](#decimals). Python spells the rest as follows.

`client.<group>.<name>(...)` mirrors the API: `client.strategies.get(strategy_id)`, `client.orders.create(account_id, order)`.
Required arguments come first; every optional one is keyword-only. Requests and answers are typed models
(`from traderspost.models import CreateOrderInput, OrderSide`), and the package ships `py.typed`. A request is built from a model:

```python
from traderspost.models import CreateOrderInput, OrderSide, OrderType

order = client.orders.create(
    account_id,
    CreateOrderInput(symbol="AAPL", side=OrderSide.BUY, order_type=OrderType.MARKET, quantity="10"),
)
```

For `asyncio`, use `AsyncClient`: the same calls as coroutines, and `async for` over `list_all`.
`AsyncClient` sends its requests with `httpx` (an optional extra: `pip install "traderspost[async]"`; the synchronous `Client` needs only urllib3), on your event loop. Cancelling a call is under [Per-call options](#per-call-options). An error carries the same fields as the synchronous client. Pass `http_client=` an `httpx.AsyncClient` of yours for proxies, certificates or a test transport; it is not closed by `aclose()`. No worker thread is used: the request is awaited on your loop (the operation's request is built and its answer read on the loop's thread; a name that is not an IP address is resolved by asyncio's own resolver thread, as for any asyncio program).

```python
async with AsyncClient() as client:
    async for strategy in client.strategies.list_all(owned=True):
        print(strategy.name)
```

A parameter the API reads as a comma separated list (`symbols`) takes a Python list too: `client.quotes.list(account_id, ["AAPL", "MSFT"])`.

### Ids and unknown values

* **Ids.** A parameter that takes a record id accepts the string a model holds or a `uuid.UUID`: `client.strategies.get(strategy.id)` and `client.strategies.get(UUID(strategy.id))` are the same call, and a native `UUID` is sent lowercase and hyphenated. Models keep ids as strings.
* **Enum values.** A value the server adds later is not a made-up member (see Versioning). A known value is the enum member, which is a `str` too, so `order.status == "filled"` and `order.status == OrderStatus.FILLED` both work. A filter you pass as an argument (`status=`) must be a value this version knows.

## Another environment (development and testing)

A client talks to production unless you say otherwise ([Authentication](#authentication)). Pointing it elsewhere is always explicit, in one of
three ways, and the SDK never reads an address from the environment on its own.

1. **Options**: `base_url=` for the API and `gateway_url=` for the stream gateway (see [Configuration](#configuration)).
2. **The opt-in helper** `Client.from_env()` / `AsyncClient.from_env()` reads `TRADERSPOST_TOKEN`, `TRADERSPOST_BASE_URL` and `TRADERSPOST_GATEWAY_URL`, and nothing else, when you call it. An argument you pass wins over its variable. An empty variable counts as unset. The other options (`timeout`, `ca_bundle`...) are passed as keywords. It is for development, tests and the CI of your own app; a customer-facing app uses the plain constructor.
3. **A private certificate authority** (a development stack with its own CA): `ca_bundle="/path/to/ca.pem"` trusts that CA **in addition to** the system's, for the requests and for the streams of the client (`Client` and `AsyncClient`). The standard `SSL_CERT_FILE` variable works too, for the REST client (urllib3), for `httpx` and for the stream socket, and so does your own transport: `http_client=urllib3.PoolManager(ca_certs=...)` (or an `httpx.AsyncClient(verify=context)`), and `connect=websockets_connect(ssl=context)` for one stream. Pass `ca_bundle` **or** `http_client`, not both. A certificate that is not trusted raises `APIConnectionError` (with the `ssl` error as `__cause__`) and ends a stream with `StreamFatalError`: no retry fixes it.

Trust the CA rather than turning certificate verification off: the token travels in every request.

```python
"""Points the client at a development or staging stack with a private certificate authority. Nothing here runs against the API."""

from traderspost import AsyncClient, Client

# 1. Options: the address is only ever what you pass.
client = Client("tp_pat_dev", base_url="https://api.dev.example.test", gateway_url="wss://stream.dev.example.test", ca_bundle="/path/to/dev-ca.pem")

# 2. For development, tests and the CI of your own app: the variables TRADERSPOST_TOKEN, TRADERSPOST_BASE_URL and TRADERSPOST_GATEWAY_URL,
#    read only when you call from_env (an argument still wins; an empty variable is not set).
from_the_environment = Client.from_env(ca_bundle="/path/to/dev-ca.pem")


async def asynchronous() -> None:
    async with AsyncClient.from_env() as other:
        await other.account.get()
```

## Pagination

A list call answers one page: `page.data` holds the items and `page.pagination.next_cursor` the cursor of the next page. To walk every item without handling cursors, use `list_all`, which yields every item. It requests a page only when the loop needs one, so you can stop early and the requests stop with you: nothing is read ahead, and no helper collects everything (each page is one request, so you decide how many to make). It keeps the filters you set, `limit` sets the size of a page, and the walk ends when the API says there is no next page or a page repeats its cursor. An error from the API raises from the loop. Quotes and the expirations and strikes of options are not paged, so there is no next page to ask for: a call quotes at most 25 symbols, and strikes are the 12 rows nearest the current price unless you ask for more (200 at most).

```python
for order in client.orders.list_all(account_id, limit=100):
    ...
```

`client.<group>.list(cursor=...)` answers one page when you want to keep the cursor.

## Per-call options

The options of a call apply to that call only; the client is untouched.

Every call also takes these keyword-only options, after its own arguments (the Python spelling of one options object):

| Option | Meaning |
|---|---|
| `timeout=` | This call's deadline, for the headers **and** the body, instead of the client's. In seconds, or a `(connect, read)` pair. |
| `idempotency_key=` | A write only: the key this call is sent with, instead of the random one. A read or a preview given one is a `TypeError` (the argument does not exist), since a key means nothing there. |
| `headers=` | Extra request headers for this call (a trace id). `Authorization`, `Content-Type`, `Accept`, `User-Agent` and `Idempotency-Key` are the SDK's (add to the User-Agent with the client's own option): naming one is an invalid-argument error, and nothing is sent. The error is an `InvalidArgumentError`. |
| `on_response=` | A callback that receives the status, the headers and the request id of the final answer, an error answer included. It receives a `ResponseInfo` (`status`, `headers`, `request_id`, `idempotent_replayed`, `retry_after`). If it raises after a read, its exception reaches you unchanged; after a write you get the answer's own error (an error status) or an `ApiError` with `outcome_unknown` (a success), with the idempotency key and your exception as its cause. `AsyncClient` also takes an `async def` and awaits it; `Client` refuses one with `InvalidArgumentError`. |
| Cancelling: cancelling the task | An `AsyncClient` call is cancelled by cancelling its task (`task.cancel()`, `asyncio.wait_for(client.orders.create(...), 5)`): there is no cancel option. Cancelling closes the connection of the request still in flight, so it does not complete on your side; a request that had already reached the server may still have been applied there, so read the state before repeating a write. The `CancelledError` of a write has `idempotency_key` and `outcome_unknown`. |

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

`list_all` passes the options to every page request. There is no per-call retry option: the SDK never retries.

A bad option raises `InvalidArgumentError` before anything is sent.

## Dry runs

An operation that changes something and can be previewed comes as two methods: `enable` does it and answers what
it came to, and `preview_enable` sends the same request as a dry run (`dry_run=true`), changes **nothing** and answers
what the call would do. The API wraps a dry run as `{dry_run, result, preview}`; the SDK takes the member out for you, so a preview
is a model of its own (such as `StrategyTogglePreview`), never an envelope you have to take apart. A preview needs the same scopes
as the write. It changes nothing, so it takes no idempotency key.

```python
"""Lists your strategies, then previews an order (nothing is sent to the broker)."""

import os
from uuid import UUID

from traderspost import ApiError, Client, TradersPostError
from traderspost.models import CreateOrderInput, OrderSide, OrderType

client = Client()  # TRADERSPOST_TOKEN; pass base_url=... for another server

for strategy in client.strategies.list_all(owned=True):
    print(strategy.id, strategy.name)

account = os.environ.get("TRADERSPOST_CONNECTION_ACCOUNT_ID")

if account:
    order = CreateOrderInput(symbol="AAPL", side=OrderSide.BUY, order_type=OrderType.MARKET, quantity="1")

    try:
        print(client.orders.preview_create(UUID(account), order))
    except ApiError as error:
        print(error.status, error.code, error.message)
        raise
    except TradersPostError as error:  # no answer, a timeout, a bad argument
        print(error.message)
        raise
```

A preview takes the same arguments as the write, minus `idempotency_key` (a dry run sends no key).

## Errors

Every failure of a call is a `TradersPostError`, including an argument the client refuses before sending anything (`InvalidArgumentError`, also a `ValueError`: `strategy_id: Input should be a valid UUID`) and a model you build with a value that is not valid (`CreateOrderInput(quantity=10.5)`: a float has already rounded; pass a string, a `Decimal` or an `int`).

API errors share the branch `ApiError`, with a subclass for each status in the table below; any other status is `ApiError` itself, so no refusal is lost. Connection, timeout, configuration and invalid-argument errors are outside that branch: no whole answer arrived, or nothing was sent.

| Status | Class | When |
|---|---|---|
| 400 | `BadRequestError` | the request is malformed (a cursor that is not one, a body that is not JSON) |
| 401 | `AuthenticationError` | the token is missing, wrong, expired or revoked |
| 402 | `PaymentRequiredError` | the plan does not include it |
| 403 | `PermissionDeniedError` | the token lacks a scope (`required_scopes` names them), or the account may not do this |
| 404 | `NotFoundError` | there is no such thing on this account |
| 409 | `ConflictError` | the call conflicts with the state, or its `Idempotency-Key` is in use by a call still running (`idempotency_in_progress`) |
| 422 | `ValidationFailedError` | a value is refused: `errors` lists each field and why; the list is empty when the whole request is refused (`order_refused`, `idempotency_key_reused`), so switch on the code |
| 429 | `RateLimitError` | too many requests; `retry_after` says how long the API asks to wait |
| 5xx | `ServerError` | the API or a broker behind it failed |
| any other (405, 410, 413, ...) | `ApiError` itself | a refusal without a kind of its own |
| none | `APIConnectionError` | no whole answer arrived: refused, reset, cut off, DNS, TLS |
| none | `APITimeoutError` | the deadline passed, before the headers or while the body was read |
| none | `ConfigurationError` | the client was built without a token, or with an option that cannot work: nothing was sent |
| none | `InvalidArgumentError` | an argument the client refuses before sending it: nothing was sent |

Catch the branch you care about:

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
except ApiError as error:                        # any other status: 400, 405, 410, 413...
    print(error.status, error.code, error.request_id)
except TradersPostError as error:                # no answer, a timeout, a bad argument
    print(error.message, error.outcome_unknown)
```

What an error holds (the status, the headers, the body and the problem only when the API answered):

| Member | Holds |
|---|---|
| `status` | the HTTP status |
| `code` | the API's stable problem code (`not_found`, `validation_failed`, `rate_limited`, ...): switch on it, not on the message |
| `message` | what happened in a sentence: the problem's `detail`, else its `title`. It never holds the headers or the body, so it is safe to log. |
| `problem` | the parsed `application/problem+json` body |
| `request_id` | the id to quote to TradersPost support (the problem's, else the `X-Request-Id` header) |
| `retry_after` | how long the API asked to wait, from `Retry-After` as seconds or as an HTTP date (a float; `None` when absent) |
| `headers` | all the headers of the answer |
| `body` | the body of the answer, not parsed |
| `idempotency_key` | for a write, the `Idempotency-Key` it was sent with (yours, or the one the SDK made), also when no whole answer came; empty for a read |
| `retryable` | advice: whether sending the same call again is safe (below) |
| `outcome_unknown` | whether a write may have been applied (below) |

`TradersPostError` is the root and holds `message`, `code`, `errors`, `retryable` and `outcome_unknown` for every error. An `ApiError` adds `status`, `problem`, `request_id`, `retry_after`, `headers`, `body` and `idempotency_key`, and `idempotency_key_kept` (true when the API kept the key of the failed call: the key is spent, so repeat the request only with a new key, and only after reading the state); `PermissionDeniedError` adds `required_scopes`.

A local error (`ConfigurationError`, `InvalidArgumentError`, both also a `ValueError`) is outside the `ApiError` branch and has none of its members (no `status`, `headers`, `retry_after`). `InvalidArgumentError` lists what was not valid in `errors` (`field`, `message`), as a 422 does. An `APIConnectionError` and an `APITimeoutError` have no status either, but carry the `idempotency_key` of a write, and `__cause__` is the underlying error.

A write whose HTTP client raises anything before an answer is an `APIConnectionError` (or `APITimeoutError`) of unknown outcome, and through an `http_client` of yours a refused connection is one too; with an `http_client` of yours nothing is chained to it, and its message names the class of what was raised. An empty list filter (`symbols=[]`, `symbols=""`) is an `InvalidArgumentError`: the API would answer 422 to it, so it is not sent.

The `field` names in the `errors` of a refused request are the API's own (`limit_price`, `accounts[0].mode`).

A stream that ended and is not reconnected raises a `StreamClosedError` (also a `TradersPostError`) with `close_code`: a `StreamFatalError` for 4400 (a protocol error: fix the client) or 4403 (access removed), a `StreamReplacedError` for 4409.

`body` is `None` on any error about a success answer that holds a secret (`strategies.get_webhook`, `strategies.rotate_webhook`, `streaming.open`): the message says it was left out, and nothing chained to the error carries it. When your `on_response` raises for one of these, it is not chained either; the message names its class. An `OAuthError` never has the body. No error message repeats what a success answer held.

`retryable` is advice only: the SDK never retries a call, you decide. **`outcome_unknown`** is true only for a write that may have been applied and for which there is no definitive answer: a problem body that says `outcome_unknown: true` marks a write so on any status, a `4xx` included, as is a write answered `409` `idempotency_in_progress` (or a `409` whose body names no code), and a read and a preview never are; [Retries and idempotency](#retries-and-idempotency) says when, and what to do then.

## Retries and idempotency

**The SDK never retries a call: handle a failure yourself.** One call is one request: no repeat, no backoff, no sleeping on `Retry-After`, and no
option to turn retries on. Whether to repeat a call, when and how many times is yours to decide. A timeout, a `429`, a `5xx` or a lost connection
fails the call at once with an error (`TradersPostError`), and it holds what you need to decide (see [Errors](#errors)). A failure with no whole answer (`APIConnectionError`, `APITimeoutError`) carries the underlying error as `__cause__`. A repeated key of `rotate_webhook` is the exception to the first result being answered: the new URL is a secret and is not kept, so the call raises an `ApiError` with the code `secret_not_replayed`. So does any answer to a rotation (not a dry run) without a URL. Read the URL with `strategies.get_webhook()`, and do not rotate again with a new key. The timeout covers
the whole answer, headers and body.

Every write (`POST`, `PUT`, `PATCH`, `DELETE`) carries an `Idempotency-Key`: a random UUID for each call, or yours (`idempotency_key="..."`). The error of a
failed write names the key it was sent with (`error.idempotency_key`). To repeat a write, send it again with the **same** key: the API answers the first
result if the call was applied and applies it once if not, so nothing is done twice. A new key is a new call. The API keeps a key for 24 hours and answers a
repeated key with the first result and the header `Idempotent-Replayed: true`. One answer is not repeated in full: the new URL of a rotated
strategy webhook is a secret, so a repeated key of that call says the rotation was applied and leaves the URL out, and the SDK reports it as an
error with the code `secret_not_replayed`. Read the URL with the get-webhook call (`GET /v1/strategies/{id}/webhook`); do not
rotate again with a new key, which replaces the URL again. A call that failed before anything was applied does not use its key up. When
the answer says the key is kept (`Idempotency-Key-Kept: true`) the call may have been applied: the same key is refused with a `409`
`idempotency_in_progress` until the first call is settled, so read the state first. A missed order is better than a duplicate one.

```python
import time

from traderspost import RateLimitError, TradersPostError

try:
    client.orders.create(account_id, order, idempotency_key="signal-4711")
except RateLimitError as error:
    time.sleep(error.retry_after or 1)          # seconds, from Retry-After (a number or a date); None when absent
    client.orders.create(account_id, order, idempotency_key=error.idempotency_key)  # the same key: nothing is done twice
except TradersPostError as error:
    print(error.message, error.retryable, error.outcome_unknown)    # no answer, a timeout...
```

`error.retryable` is **advice only**, and the SDK never acts on it. It is true only where repeating the same call (a write: with the same idempotency key)
is safe:

- A read: after a `429`, `502`, `503` or `504`, and when no whole answer came (a timeout included).
- A write: only after a `429`, after a `503` that carries `Retry-After` and does not say `outcome_unknown` or `Idempotency-Key-Kept: true`, and after a
  connection that failed before the request was sent (host not found, connection refused).
- A write that reaches a broker (placing, modifying or cancelling an order, cancelling all orders, closing a position, closing all positions, and the
  previews of them): only after a `429` (the API's own rate limit, nothing reached the broker) or a connection that failed before the request was sent,
  never after a `503`.
- It is false for a write after a bare `502`, `503` or `504`, a timeout, a lost connection or a body that stalled (it may have been applied: read the
  state, then decide), and for every other `4xx`.

`error.outcome_unknown` is true only for a **write** that may have been applied, with no definitive answer. A problem body that says
`outcome_unknown: true`, or an answer with `Idempotency-Key-Kept: true`, marks a write unknown on **any** status, a `422` or a `500` included. It is also true for a write after a timeout, a lost connection or a
stalled body once the request was sent, a success answer that cannot be read, a `408`, or a bare `502`, `503` or `504` (a `503` without `Retry-After`); a `500` or any other `5xx` never counts on its own for a write that does not reach a broker. For a write
that reaches a broker (the list above) any `5xx` (`500`, `502`, `503` with or without `Retry-After`, `504`) and a `408` leave the outcome unknown,
whatever `Retry-After` or the body say: the API cannot tell whether the order reached the broker. A `5xx` whose
compressed body cannot be read leaves any write of unknown outcome, also with `Retry-After`: the unread body may have said so. It is never true for a read or a preview (a dry run
changes nothing), whatever the answer says, nor for a failure before the request was sent, nor for a `429` or another `4xx` whose body and headers do not say it
(one exception, below), and never together with the advice to retry. **When the
outcome is unknown the call may have been applied: read the state, or repeat it with the same idempotency key; never repeat it with a new key.**

The exception is a write answered `409` `idempotency_in_progress`, or a `409` whose body names no code: its outcome is unknown too, because the answer does not say whether the first
call was applied. That code comes when a key is used again while the first call is still running (also when the HTTP library underneath sent the same request
a second time over a connection that had died), or when the key was kept by a call that may have been applied. With `Retry-After` the first call is
still running: wait that long and send the same request with the same key. Without `Retry-After` the same key is not run again: read the state, and
only if the change did not happen send it with a new key.

A preview (a dry run) changes nothing and is sent without an `Idempotency-Key`.

## The HTTP answer

A call answers the model, not the HTTP response. To read how the API answered (the status, the headers such as the rate limit, the request id to quote when you ask for help, and whether a repeated write was answered from its saved result by its `Idempotency-Key`), wrap the call in `client.with_response`:

```python
answer = client.with_response(client.orders.create, account_id, order)
print(answer.data, answer.status, answer.request_id, answer.idempotent_replayed)
```

`answer.data` is what the call answers; the rest is `status`, `headers`, `request_id`, `idempotent_replayed` and `retry_after`. `AsyncClient.with_response` does the same for coroutines.

A call that fails gives you an error that carries the status, the headers and the request id (see Errors).

Set `logging.getLogger("traderspost").setLevel(logging.DEBUG)` to log each request, status and request id (never the token or a body).

## Decimals

Money, quantities and prices are decimal strings on the wire and stay strings in every answer, so no digit is rounded or lost (`"190.45"`). The API takes a plain decimal in a request: digits, an optional minus sign and a fraction, no exponent. A model you build also takes a `decimal.Decimal` or an `int` for a decimal field (`CreateOrderInput(quantity=Decimal("0.1") + Decimal("0.2"))` sends `"0.3"`). It is written as the exact plain decimal string, never in scientific notation (`Decimal("1E+30")` is `"1000000000000000000000000000000"`), and negative zero is written as `"0"`. A `float` is refused (`InvalidArgumentError`): it has already rounded. The decimals are converted when the model is built, and the type checkers accept them (`Union[str, Decimal, int]` for the decimal fields of the input models; answers stay `str`). Pass a model, not a `dict`: a `Decimal` inside a nested plain `dict` is not converted.

Do not build an amount from a binary float: `0.1 + 0.2` is not `0.3`.

## Streaming

Streaming gives you real-time **quotes, orders and positions** over WebSockets, as typed messages. It speaks the protocol of the
[streaming guide](https://docs.traderspost.io/docs/developer-resources/public-api-streaming), and a stream only reads: it never places,
changes or cancels an order. Decimals are strings, as everywhere in the SDK.

The API has two endpoints, one for market data and one for trading, and the token needs the scope of each one you use:

| Endpoint | Carries | Scope |
|---|---|---|
| market | `quotes` | `stream:market` |
| trading | `orders` and `positions` | `stream:trading` |

A **session** (`POST /v1/streaming/sessions`) lists the endpoints your token may use with one single-use **ticket** for each, the
`accounts` it can carry (with the `channels` each may receive) and the `limits` of your plan. The SDK opens a session for every connection,
connects each socket with its ticket, subscribes, and opens only the sockets your subscriptions need: quotes use the market endpoint,
orders and positions the trading endpoint. A plan allows a few connections for each endpoint (the `limits` of the session say how many), and
a newer connection beyond that closes the oldest with `4409`.

Install the extra, which adds the WebSocket library (`websockets`):

```sh
pip install "traderspost[streaming]"
```

`client.stream("market", ...)` follows quotes and `client.stream("trading", ...)` orders and positions, one stream for each endpoint. A stream
is an async iterator of typed messages (`QuoteUpdate`, `OrderUpdate`, `PositionUpdate`, `Snapshot`, `AccountStatus`...) with the session,
the subscriptions, the pings and the reconnects taken care of, so the loop just reads:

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

- A message type or field this version does not know never breaks the stream: it arrives as `Unknown` (with the raw JSON), and an enum value it does not know is kept as the raw string.
- `gateway_url=` on the client connects to another gateway than the one a session names. `connect=` replaces the WebSocket library: an `async def connect(url, subprotocol, ticket)` that returns a `Socket` whose `recv` and `send` raise `SocketClosed(code)` when the connection ends, and that raises `HandshakeError(status)` when the upgrade is refused (see `help(traderspost.streaming)`).
- The stream never uses the reconnect of the `websockets` library: a ticket works once, so every connection needs a new session.

### Subscriptions

A subscription names what to watch:

- `quotes` take `symbols`, and optionally `min_interval_ms`: at most one quote of a symbol in that many milliseconds (the latest one).
- `orders` and `positions` take the `accounts` to follow, and can be narrowed by asset class and, for orders, by event.
- `accounts` is `"all"` (the default, accounts added later included) or a list of connection account ids.
- `sources` are TradersPost's own market data feeds (`massive`, `traderspost`: the `hello` lists them) for `quotes`. They are not accounts,
  they need no account at all, and naming only `sources` leaves `accounts` out.

Every subscription is sent again after each reconnect, so you subscribe once. A subscription over the limits of your plan is refused.

The gateway limits how fast commands may arrive, so the SDK paces what it sends: more than 15 subscriptions take a moment to start (100
take about 11 seconds), and so they do again after a reconnect. Those already accepted deliver meanwhile.

`Subscription.quotes(symbols, accounts=..., sources=..., min_interval_ms=...)` and `Subscription.trading(orders=..., positions=..., accounts=..., asset_classes=..., events=...)` build one.
Add subscriptions while the stream runs with `await stream.subscribe(Subscription.quotes(["MSFT"]))` (no `await` on a stream of `Client`) or with the protocol's own fields, `await stream.subscribe(channel="quotes", symbols=["MSFT"])`; it answers the `Subscription` that `unsubscribe` and `resync` take.

The keywords of `subscribe` are `channel` (one) or `channels` (several) of `"quotes"`, `"orders"` and `"positions"`, then `symbols`, `accounts`, `sources`, `asset_classes`, `events` and `min_interval_ms`; where a list of names is taken, one string is one name (`symbols="AAPL"`). A `Subscription` together with keywords, or an unknown channel, raises `InvalidArgumentError`. `await stream.unsubscribe(made)` removes one; a stream of `Client` has the same `subscribe`, `unsubscribe` and `resync`, without `await`.

### TradersPost Paper accounts

A TradersPost Paper account is an account like any other, and it **streams quotes only**: its `channels` are `["quotes"]`, there is no
orders or positions stream for it, and naming it for them is refused by the gateway with `insufficient_scope`. A token whose only streamable
account is a Paper account (with `stream:market`) therefore gets a **market-only session**: the market endpoint, no trading endpoint. Its
quotes arrive tagged with the Paper account's id, for `accounts` `"all"` or for its id. `sources` stay available to name TradersPost's own
feeds. For orders and positions, stream a broker account that carries them (a broker's own paper account works), or poll the REST API
for the Paper account.

A subscription to orders or positions on a session with no trading endpoint (the token lacks `stream:trading`, or none of its accounts
carries orders and positions) is never retried: the stream ends at once, without connecting, with an error that says the session has no
trading endpoint. A token with only `stream:trading` and no account that streams orders or positions has no session at all: the API
answers `422` `no_streamable_accounts`.

`Subscription.quotes(["AAPL"])` (accounts `"all"`) or `Subscription.quotes(["AAPL"], accounts=[paper_account_id])` delivers the Paper account's quotes, tagged with its id. TradersPost's own feeds are named with `sources`, and need no account:

```python
Subscription.quotes(["AAPL"], sources=["massive"])
```

`client.stream("trading", ...)` on a session with no trading endpoint raises `StreamFatalError` (close code `4403`, never retried, no socket opened), and a token with only `stream:trading` and no account that streams orders or positions gets a `ValidationFailedError` with the code `no_streamable_accounts` when the session is opened.

### Staying connected

You read messages; the stream does the rest, for each socket on its own:

- **A new session for every connection**, because a ticket works once. It connects with the subprotocol `traderspost.v1` and the ticket,
  waits for `hello`, and subscribes. The market and the trading socket that connect together share one session request (it holds a ticket
  for each endpoint); a reconnect always opens a session of its own.
- **It notices a dead connection**: a `ping` every 20 seconds, and 60 seconds with nothing received end the socket and reconnect.
- **It renews the session** (about 15 minutes long) with `reauthorize` three minutes before it ends, using a new session's ticket, without
  dropping the socket. A renewal that fails is not asked again at once: the socket ends with its session and the reconnect opens the next.
- **It reconnects with a back-off**: before attempt `n` it waits `min(30 s, 1 s * 2^n)` plus up to a second of jitter, and starts again
  from the first wait only after a connection stayed up for 30 seconds. It never waits less than one second, even after a clean
  close, a `goodbye` of 0 ms or a `Retry-After` of 0, so a server that closes at once cannot make a tight loop. `goodbye.reconnect_after_ms`
  (with jitter) and the `Retry-After` of a refused session or handshake (seconds or a date, honored in full up to an hour) can only make the
  wait longer. Closing the stream ends a wait at once.
- **It tells you what it does**: every SDK reports a reconnect in its own messages, so a stream that cannot connect is never silent.

Delivery is at most once and there is no replay. After every reconnect the trading stream begins with new **snapshots** of orders and
positions: replace what you hold with a snapshot, do not merge it (a large state arrives in chunks that share a `seq`). Quotes have no
snapshots: the next quote replaces the last. Each order and position event carries a `seq` that rises by one for each account and stream,
so a `seq` that skips means you missed something: ask for new snapshots.

`Reconnecting` tells you the socket ended: what you hold from it is stale, and the new connection starts with new snapshots. Its `attempt` counts from 1, `delay` is the wait in seconds, and `close_code` is the WebSocket close code (`1006` when the connection was lost without one) and `None` when there was no socket (the session or the handshake failed: `cause` says which, and `error` is what was raised, with a failing token provider's own exception as its `__cause__`).

The `market` and `trading` streams of one client that connect within 10 seconds share one session request, each taking its own ticket once (when it has more than 10 seconds left). After a gap in `seq`, `await stream.resync(subscription)` asks for new snapshots of an orders or positions subscription.

### Close codes and refusals

| Close | Means | The stream |
|---|---|---|
| `4403` | access removed (a revoked token, a lost scope) | stops with an error, no retry |
| `4400` | protocol error | stops with an error, no retry |
| `4410` | idle: nothing subscribed, or no ping answered | reconnects while you have a subscription there; otherwise ends that endpoint (a new subscribe opens it again, unless it was the last one and the stream has ended) |
| `4409` | a newer connection of yours replaced this one | stops with an error (both endpoints, when one stream carries both), unless you ask to reconnect: two programs that share a token would otherwise replace each other for ever |
| any other (`1006`, `4401`, `4408`, `4429`, `4500`, `4503`, `4509`...) | the connection ended | reconnects with the back-off, new session |

A session the API refuses with any 4xx but 408 and 429 (a revoked token, a missing scope, streaming not enabled, no streamable account),
and a WebSocket handshake refused with such a 4xx, end the stream with that error: asking again gets the same answer. A 429, a 5xx, a
refused connection and a lost one are waited out and tried again. The one exception is a handshake refused with `401` (an expired or used
ticket): it gets one more try with a fresh session, a second `401` in a row ends the stream, and a connection that reached `hello` gives the
retry back.

A subscription the server refuses (an `error` in answer to a subscribe) ends the stream with that error when it leaves nothing to watch: no
accepted and no pending subscription. While another subscription is live, the refusal arrives as a message and the stream goes on. Either way the
error says which subscription was refused.

- `4400` and `4403` raise `StreamFatalError` (its `close_code` says which) and are never retried. So does a handshake refused with a 4xx other than 408 and 429, once a 401 has had its second try.
- `4409` raises `StreamReplacedError`: reconnecting would take the stream back, so pass `reconnect_on_replaced=True` to opt in.
- `4410` (idle) reconnects while a subscription is left to serve. With none it ends the loop: a later `subscribe` raises `InvalidArgumentError`, so make a new stream.
- A subscription the server refuses (an `ErrorMessage`) when no other one is accepted or waiting raises `StreamSubscriptionRefusedError` (a `StreamClosedError`) after that message: its `subscription` is the refused `Subscription` and its `code` the server's. While another subscription is live, the refusal is only the message.
- A session the API refuses raises the usual error of its status (an invalid token is an `AuthenticationError`).

After `access.changed` takes an account away, the stream goes on with the accounts that are left, and after a reconnect it asks only for those. An account that comes back must be subscribed again.

### Slow readers

Quotes are conflated by design: you get the latest quote of a symbol, not every tick (ticks of one symbol within about 16 ms arrive as the
latest, and `min_interval_ms` paces them further). Between the socket and your code there is a bounded queue of 1000 messages.
Orders, positions and snapshots are never dropped silently. A reader that stays far behind is handled by the server, which sends only the latest quote
of each symbol and, at a backlog of about 2 MiB, closes the socket with `4509`; the stream reconnects and the snapshots bring you up to date.

The queue is `queue_size=` long. When you read slower than the quotes arrive, the oldest quotes in it are dropped and `stream.dropped_quotes` counts them. Orders, positions and snapshots are never dropped: the stream stops reading the socket until you catch up.

### Closing

Close the stream when you are done: it closes the sockets, ends every wait and releases its tasks or threads. Closing it twice
is safe. The SDK never writes a ticket or a token to an error message, a message or a log.

`await stream.close()` (or leaving the `async with`) is safe to call from a cancelled task. A stream of `Client` closes with `stream.close()` or by leaving its `with`. Closing the client (`close()`, `aclose()` or leaving its `with`) ends the streams it opened.

### Messages

| Message | Meaning |
|---|---|
| `Hello`, `Subscribed`, `Reauthorized`, `Pong`, `Goodbye`, `ErrorMessage` | The protocol's own messages |
| `QuoteUpdate` | A quote (`data.bid`, `data.ask`... are decimal strings) |
| `OrderUpdate`, `PositionUpdate` | A change on the trading endpoint, with a `seq` that rises by one: a gap means you missed something |
| `Snapshot` | The full state of `orders` or `positions`; replace what you hold |
| `AccountStatus`, `SourceStatus`, `AccessChanged` | State of an upstream connection, and the accounts you may stream |
| `Reconnecting` | Made by the stream: the socket ended and a new connection follows after `delay` seconds |
| `Unknown` | A type this version does not know, or one that does not read as its type: `raw` is the JSON |

### Another WebSocket library, or a test double

The default connector uses `websockets` (`traderspost.streaming.websockets_connect(open_timeout=10.0, max_size=2**20, ssl=None)` builds it; call it to change a setting or to pass an `ssl.SSLContext`). To use `aiohttp`, `httpx-ws` or a fake, pass your own `connect=` to `client.stream`:

```python
from traderspost.streaming import HandshakeError, Socket, SocketClosed

async def connect(url: str, subprotocol: str, ticket: str) -> Socket:
    """Open the socket: offer `subprotocol` and send the header `Authorization: Bearer <ticket>`."""
    ...
```

* The stream calls it for every connection, with the `url` the session names (moved to your `gateway_url` when one is set), the subprotocol (`traderspost.v1`) and the single-use `ticket`. Never log or keep the ticket.
* It returns an object with `async recv() -> str | bytes`, `async send(data: str)` and `async close(code: int = 1000)`.
* `recv` and `send` **must raise `SocketClosed(code, reason)`** when the connection ends, with the close code the peer sent (`1006` when it sent none). The stream decides what to do from the code: `4400` and `4403` are fatal, `4409` raises `StreamReplacedError`, `4410` with nothing subscribed ends the iteration, the others reconnect.
* A server that refuses the upgrade with an HTTP status must make `connect` raise `HandshakeError(status, retry_after=None)`: a 4xx other than 408 and 429 is fatal, the others reconnect after `retry_after` seconds when it is given, else after the back-off. Any other `OSError` or timeout is a failed connect and is retried; a certificate the system does not trust ends the stream with `StreamFatalError`.
* Do not turn on a keep-alive of the library that closes the socket: the stream sends the protocol's own `ping` and watches the silence itself.

### Testing

Pass `connect=` (a factory that returns a fake `Socket`) and `clock=` (`monotonic()`, `time()` and `async sleep()`) to a stream to test your code without a network or real time.

## Testing your code

Code that uses the SDK is tested without a network, at one of two levels:

- **Put a double in place of the client**, or of the one group of calls your code uses, and the test decides what each call answers.
- **Keep the real client and replace its transport**: pass the `http_client` argument, a `urllib3.PoolManager` or a stand-in for one. The SDK's own code (decoding, errors, `retryable`, `outcome_unknown`) then
  runs against the answers you script, and nothing leaves the process.

Whichever you use, a good test double never reaches the network (a test needs no real token: any non-empty string builds a client); answers the
calls the test scripted and fails on any other, so a test never reaches the network by accident; and can answer a call with a failure built the way the
SDK builds one (a status, a code, `retry after`, the `retryable` and `outcome_unknown` advice), so the code that handles a failure is tested too. The SDK never retries, so a scripted failure is one call: a test of your own retry counts the calls itself.

The client and its resources are plain classes, so `create_autospec` makes a double of the whole client:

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

(`from traderspost.resources import Strategies` and the other resource classes are there to `create_autospec` one group.) To test a failure, make a
call raise an error you build: `RateLimitError("Too many requests", status=429, retry_after=2.0)`.

Or keep the real client and answer at the HTTP level with the `http_client` argument:

```python
import json
from unittest.mock import MagicMock

page = {"data": [], "pagination": {"limit": 100, "has_more": False, "next_cursor": None}}
pool = MagicMock()
pool.request.return_value = MagicMock(status=200, reason="OK", headers={}, data=json.dumps(page).encode())

assert count_enabled(Client("test-token", http_client=pool)) == 0
```

## Safe trading

- **Preview a write before you send it.** An operation that can be previewed has a `preview` twin that changes nothing and answers
  what the write would do (`client.orders.preview_create(...)` next to `client.orders.create(...)`); see [Dry runs](#dry-runs).
- **Send your own idempotency key on every order you may repeat.** Every write carries an `Idempotency-Key`: a random one the client
  makes, or yours (`idempotency_key="signal-4711"`). The same key and the same request answer the first result and place nothing
  twice (the API keeps a key for 24 hours), so a program that restarts after an unknown outcome repeats the order with the key it
  used. A new call with a new key is a new order.
- **Decimal amounts (quantities, prices) are strings**, so nothing is rounded on the way; see [Decimals](#decimals).
- **Errors are `application/problem+json`** (RFC 9457) with a stable `code` (`error.code`): switch on it, never on
  the message.
- **Do not log webhook URLs or stream tickets.** The object you ask for holds the real value, and what your program logs is up to
  it. Anyone with a webhook URL can send signals to the strategy.
- **The SDK never retries a call.** It sends each call once; the `retryable` and `outcome_unknown` flags of an error are advice for you to act
  on, spelled as the language does (see [Retries and idempotency](#retries-and-idempotency)).

## Versioning

The SDK follows [semantic versioning](https://semver.org): a patch release never changes the API. While it is in preview (`0.x`) a
minor version may change the API, so pin the minor version you use; every release is listed in the releases of the repository.

The API it talks to is versioned in the path (`/v1`), and a new version of this SDK never changes what `/v1` does. `/v1` changes only
in ways that keep working code working: a new member in an answer and a new value of an enumeration are not breaking changes, so the SDK
reads them instead of failing.

A value an enum gets later stays the raw `str` (`order.status == "future_status"`) and is written back unchanged (`to_dict()`, `to_json()`); a member of an answer that the models do not know is ignored.

`traderspost.__version__` is the version of the package.

## Documentation

- [API reference and guides](https://docs.traderspost.io)
- [The `tp` command line](https://github.com/TradersPost/traderspost-cli), for the same API from a terminal

## Licence

Licensed under the [Apache License 2.0](LICENSE).

## About this repository

Most of it is generated by a pinned OpenAPI Generator from the API description and is rewritten on every sync: do not edit
generated files by hand, because a sync replaces them. It is kept in step with the API by pull requests from the TradersPost
team. Report a problem with this SDK by [opening an issue](../../issues); for the API or your account, contact TradersPost support. Security problems: see [SECURITY.md](SECURITY.md).
