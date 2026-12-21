# Changelog

What changed in this SDK, newest first.

## Unreleased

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

