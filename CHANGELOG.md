# Changelog

What changed in this SDK, newest first.

## Unreleased

### 2026-12-24 (API description 0cbb87a8ad0e)

**Breaking changes**

- An async response callback is awaited or refused, never ignored: TypeScript and Python's `AsyncClient` now await it, and its failure fails the call. Python's `Client` refuses a coroutine function, and C# refuses an `async void` lambda for `OnResponse`, `ConfigureWebSocket` and `AddTradersPost` with an `ArgumentException`.
- A base URL with credentials, a query or a fragment is refused: The client, and the OAuth helpers for a query or a fragment, raise a configuration error instead of using such an address. Use an `http` or `https` address with a host; the token is the only credential sent.
- Closing the client ends the streams it opened: Keep the client open for as long as you read a stream from it.
- A 409 with no readable code leaves a write of unknown outcome: Such an answer may mean that the first call with this key is still running or was applied. Read the state, or repeat the call with the same idempotency key, never a new one.
- An empty list in a stream subscription is no longer read as all: An empty list of sources, asset classes or events was left out, which the server reads as every one (PHP: sources only). It is now sent for the server to refuse, or refused at once in Java: leave the list out (`nil`, `None`) to mean all.
- A success answer that holds no object is an error, on a read too: An empty, `null` or otherwise unusable 2xx body raises the SDK's error instead of being returned as an empty result. For a write the outcome is unknown.
- A per-call header the SDK owns, such as Host, is refused: Naming `Host` in the headers of a call (in Go, `X-Idempotency-Key` in `WithHeaders`) raises the invalid-argument error and sends nothing. For an idempotency key use the SDK's own option.
- A write the API calls unknown or kept is unknown on any status, 429 too: A write whose answer says `outcome_unknown: true` or carries `Idempotency-Key-Kept: true` is now of unknown outcome and not retryable on any status, a 429 included. Read the state, or repeat the call with the same idempotency key.
- The SDK no longer follows a redirect: An order, its idempotency key, the token and a stream ticket are never sent to another address: a 3xx is an error, on a REST call or a stream handshake. Turn redirects off in an HTTP client you pass yourself.
- A write your own HTTP client fails without an answer is of unknown outcome: Your HTTP client may have sent the request more than once, so the SDK no longer takes its error as proof that nothing was sent, and does not advise a retry. Read the state, or repeat the call with the same idempotency key, never a new one.
- Python: newer urllib3, pydantic and typing-extensions are required: The package now needs `urllib3>=2.5`, `pydantic>=2.10` and `typing-extensions>=4.12.2`; older releases follow redirects, fail to import or fail calls.
- A webhook rotation answered without the new URL raises secret_not_replayed: A repeated idempotency key leaves the new URL out of the answer, which could come back as a blank address or a decoding error. Read the URL with the get-webhook call and do not rotate again; in Swift, a `switch` over every `TradersPostError.Kind` needs `.secretNotReplayed`.
- A response callback that throws after a write raises an SDK error: The error keeps the idempotency key and says whether the write may have been applied; Ruby raises `CallbackError`. What the callback threw is the cause, except where the answer holds a secret, so catch the SDK's error rather than your own exception.
- A token or header outside printable ASCII is refused before anything is sent: A token or user agent suffix with such a character is refused when the client is built, and an idempotency key or per-call header when the call is made, so a header is never dropped or cut and no error quotes the token.

**Fixed**

- A stream account id in upper case is accepted: The server compares ids exactly and answered `not_found`. The SDK now sends them in lower case.
- A stream waits as long as the server asks before it reconnects: The back-off no longer restarts at once when a server accepts and drops connections, and a `Retry-After` on a refused handshake or a short `goodbye` wait no longer shortens it.
- A call made inside a callback no longer takes the outer call's options: A call made from a response callback or a token provider could use the idempotency key, headers or timeout of the call it ran inside.
- Closing a stream no longer hangs on a slow server or token provider: Closing drops the socket or cancels the session request that is under way instead of waiting for it.
- A connection that never opens is not an unknown outcome: A write that timed out before its connection was open is reported as not sent, with the client the SDK builds. In Swift this is so on Apple platforms only.
- An id that is empty, "." or ".." is refused before anything is sent: Such an id would have made the call reach another route. The call now raises the invalid-argument error and sends nothing.
- An empty symbols or asset classes filter is refused before it is sent: It raises the invalid-argument error instead of being answered with a 422. Leave the filter out to mean all.
- Errors no longer carry an answer that holds a secret: An error about a success answer with a webhook URL, stream tickets or OAuth tokens has no body, and no message quotes the text of a successful answer. A refused gateway, proxy or redirect address is not repeated where it may hold a password.
- A session end that is past or unreadable schedules no renewal: The stream connects and reads, where it could ask for one new session after another or fail to connect.
- An idle close reconnects while something is subscribed: A stream closed with 4410 ended even though it still had a subscription, so its updates stopped. It now reconnects, and ends only when nothing is subscribed.
- Python: a change built from JSON sends only the members the JSON has: A settings change read from a dictionary or JSON could clear settings it did not name.
- A write is called not sent only when that is certain: Where the HTTP library cannot show that the request never left, for example when a reused connection dies and the second attempt cannot connect, the outcome is now unknown and the write is not advised as retryable. This covers Swift on Linux, where a write with no answer is always unknown.
- An error answer of an unexpected shape raises the SDK's own error: Valid JSON with a field of the wrong type, as a proxy might send, or JSON nested very deeply could raise a raw language error without the idempotency key. It is now an ordinary SDK error that says whether the outcome is unknown.
- Python: a single string is one name, not a list of letters: Subscriptions, list filters and OAuth scopes and redirect URIs take a string as one value. An empty name, bytes or a value that is not text is refused.
- A quotes subscription without symbols is refused at once: The server refuses it, with or without `sources`. The SDK now says so when the subscription is made or added.
- A stream stops asking for an account whose access was removed: After `access.changed`, or a `hello` that no longer lists an account, the account is taken out of the subscriptions that are sent again. Subscribe it again if it comes back.
- Many subscriptions are no longer refused for arriving too fast: A stream sends 15 commands at once, then one every 125 ms, the pace the server accepts. A hundred subscriptions take about 11 seconds to start, and again after a reconnect.
- A stream survives a session answer or message it cannot read: A session call answered 408, cut off or unreadable is asked again or fails with the SDK's own error. A session answer, and in Ruby, TypeScript, C# and Java a message, over 1 MiB is no longer read into memory.
- A ping interval or silence limit of zero is refused: A zero or negative value could make a stream drop its connection over and over.
- New tokens are kept when the connection breaks after the answer: A token answer that arrived whole is used, so a rotated refresh token is not lost and you do not have to sign in again.
- The call's timeout covers the token provider: A token provider that hangs no longer holds a call for ever: the call fails with a timeout and nothing is sent.
- An error answer that cannot be unpacked keeps its status: A compressed error body that cannot be unpacked no longer hides the status of the answer behind a connection or decoding failure. After a 5xx of that kind a write is of unknown outcome and not retryable, also with `Retry-After`.
- Printing a model no longer shows a webhook URL or a stream ticket: Debug and string output masks both. The properties, and in most languages their JSON, still hold the values, so do not log those.

### 2026-12-22 (API description 0cbb87a8ad0e)

**Breaking changes**

- TypeScript and Python: a wholly refused stream now raises an error: When the server refuses a subscription and no other one is accepted or waiting, the stream ends with `StreamSubscriptionRefusedError`, which names it. It used to stay open and silent. While another subscription is live, the error is only a message.

**New**

- Sign in with OAuth: the helpers for every step: Every SDK now has the OAuth authorization code flow with PKCE that the API supports: build the authorization request, read the redirect (state and issuer checked), trade the code for tokens, renew them, read the server's settings and register an app. Public apps and apps with a secret both work, scopes are typed, a refusal is an `OAuthError` with its code, status and wait, and every address must be `https`. The helpers need no token or client, and the SDK does not store or renew tokens for you.
- Positions have a current price; option positions and orders name their contract: A position now has `current_price`, null when the broker gives none. An option position has `underlying_symbol`, `strike_price`, `option_type` and `expiration_date`, and an option order and its legs add `underlying_symbol` and `strike_price`. All are null for anything that is not an option, and streamed orders and positions carry them too.
- TypeScript and Python: give the client a function that returns the token: `tokenProvider` (`token_provider` in Python) is called before every request and streaming session, so an OAuth token can be renewed while your program runs. Pass it or `token`, never both. A provider that fails stops the call before anything is sent. A stream that never connected ends with the error; a connected one asks again.

**Fixed**

- A 409 idempotency_in_progress on a write is an unknown outcome: That answer does not say whether the first call was applied, so the error now reports outcome unknown and carries the key. Do not place the order again under a new key: with Retry-After, wait and repeat with the same key, otherwise read the state first.
- A null member of an order is left out of the request: A member set to null (`stopPrice: null`, `stop_price=None`, `SetStopPriceNull()`) was sent as null, so repeating an order with its idempotency key could be refused as a different request. Null members of order and position requests are no longer sent.
- Python: a call started from on_response is sent: With `AsyncClient`, a task created inside `on_response` took the answer of the call that was running and sent nothing. It now sends its own request.
- A cancelled or interrupted write says which idempotency key it used: The CancelledError or KeyboardInterrupt that stops a write now has the attributes idempotency_key and outcome_unknown (True): the write may have been applied. Read the state, or repeat it with that key.
- Reading a stream slowly no longer drops the connection: While the message queue was full, the stream took its own pause in reading for silence from the server and closed a healthy socket after 60 seconds.
- Python: a zero timeout is refused and an untrusted certificate says why: `Client(timeout=0)` made every call time out; it now raises `ConfigurationError`. A request refused for its certificate says so, names `ca_bundle=`, and has the `ssl` error as its `__cause__`, where it said only "SSLError".
- Python: a PoolManager you pass sends each call once: urllib3's own retries could send a cancel or a close again when the first got no answer. The client now turns retries and redirects off on every request, also through your own `http_client`; an `AsyncClient` follows no redirect either.
- The reconnect notice of a stream carries what failed: When a session or a connection cannot be opened, the reconnect notice now has the error itself, not only a sentence: a token provider's own error is reachable through it.
- A huge or negative Retry-After is read safely: A `Retry-After` is read as at most ten years, so a hostile number can no longer overflow a duration or fail the call, and a negative value is no advice at all. The error still carries the wait for you to read.
- A short stream session is no longer renewed in a tight loop: A session that lasts less than the renewal lead, or looks that way because your clock is ahead, is renewed after half the time left, and never sooner than ten seconds.
- A stream waits at most an hour because a server asked: A stream that is refused with a `Retry-After` waits the time the server asked for, but never more than one hour, so a wrong or hostile value cannot park the stream for years. The other SDKs already did this.
- A subscription made while the stream connects is sent once: subscribe() called after the socket opened and before the server's `hello` sent the subscription twice. It is now sent once, after `hello`.
- The token provider examples never send a spent refresh token again: They forget the refresh token before they send it and keep the new tokens in memory before they store them, so a failed refresh or store never revokes the sign-in.
- TypeScript and Python: an empty id and an answer without a result raise: A call with an empty id is refused before anything is sent. A write answered with a 2xx that carries no result raises an error with the idempotency key and an unknown outcome, instead of returning nothing or an error without them.
- TypeScript and Python: an answer that says the outcome is unknown is believed: `outcomeUnknown` (`outcome_unknown`) is now true for a write whenever the API's problem body says so, whatever the status. A read and a preview are never unknown.
- TypeScript and Python: a TLS error after sending is an unknown outcome: A write cut off by a TLS error other than an untrusted certificate is no longer reported as not sent: it may have been applied, so `outcome_unknown` is true and `retryable` false. Read the state, or repeat it with the same idempotency key.
- TypeScript and Python: errors and printed clients never show the token: A token holding a line break, or from a provider any control character, is refused before any call, so no HTTP library error can repeat it, and printing a TypeScript client no longer shows the token.
- An unreadable answer to a write is an API error with its idempotency key: A successful status with a body the SDK cannot read (HTML, cut off, the wrong shape) now raises ApiError with code unexpected_response, the idempotency key and outcome unknown, not a parser error. A preview's outcome is not unknown.
- Unsubscribing before the server answers is no longer ignored: An unsubscribe made before the `subscribed` answer arrived did nothing on the server. It is now sent as soon as the answer brings the subscription's id.

### 2026-12-21 (API description e01f41e68979)

**Breaking changes**

- A gateway URL with a path keeps it as a prefix: `gateway_url="https://proxy.example/tp"` is now accepted and reaches the stream at `/tp/<stream path>`, the way the path of `base_url` is kept for REST; a trailing slash adds no second one. It used to be refused with a `ConfigurationError`.
- A per-call User-Agent header is refused: `headers=` on a call refuses `User-Agent`, like `Authorization`, `Content-Type`, `Accept` and `Idempotency-Key`, with an `InvalidArgumentError`. Add to it with the `user_agent=` client option.
- A 422 is no longer a kind of 400: `ValidationFailedError` (422) now extends `ApiError` directly, like every other status class, so `except BadRequestError` no longer catches it.

**New**

- Install the SDK from its package registry: The README and the documentation now install the SDK from its registry (`pip install traderspost`, `npm install @traderspost/sdk`, `composer require traderspost/sdk`, `gem install traderspost`, `cargo add traderspost`, a Maven dependency on `io.traderspost:traderspost-sdk`, `dotnet add package TradersPost`, and `go get` for Go), instead of from a checkout of the repository.
- The Python SDK imports about 1.5 times faster: `import traderspost` no longer builds the validation schema of every model and every API call up front: each is built the first time it is used, which costs a millisecond or two. Models, errors and decoded values behave as before: an argument with a value the API does not know is still refused with `InvalidArgumentError`, and a value the API adds later in an answer is still kept as the string it sent.

**Fixed**

- The description says a preview takes no Idempotency-Key: The description of the `dry_run` parameter and of the `Idempotency-Key` header now say that a preview changes nothing and reserves no key, so there is no key to send with it. The behaviour of the API and the SDK methods is unchanged.

### 2026-12-21 (API description 9b82f676c0e3)

**New**

- TradersPost Paper accounts stream quotes: A TradersPost Paper account now streams quotes like any other account: it is listed in the session's accounts with the quotes channel, and its quotes arrive tagged with its id. With the market scope a session opens even when no account carries orders or positions, with only the market endpoint. Orders and positions still need a broker account that streams.

**Fixed**

- A missing trading endpoint is explained: Asking for orders or positions when the session has no trading endpoint now says why: the token lacks the trading scope or no account carries orders and positions. It used to blame only the scope.
- The Python SDK closes its TLS connection when a stream closes: A stream over TLS no longer leaves an unclosed transport behind when the server closes the connection first, which Python 3.10 reported as a ResourceWarning.
- The READMEs match the code: The README of each SDK is corrected where it described something the code no longer does: supported versions, error classes, streaming helpers and links to the documentation.

