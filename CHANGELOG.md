# Changelog

What changed in this SDK, newest first.

## Unreleased

### 2026-12-21 (API description 9b82f676c0e3)

**New**

- TradersPost Paper accounts stream quotes: A TradersPost Paper account now streams quotes like any other account: it is listed in the session's accounts with the quotes channel, and its quotes arrive tagged with its id. With the market scope a session opens even when no account carries orders or positions, with only the market endpoint. Orders and positions still need a broker account that streams.

**Fixed**

- A missing trading endpoint is explained: Asking for orders or positions when the session has no trading endpoint now says why: the token lacks the trading scope or no account carries orders and positions. It used to blame only the scope.
- The Python SDK closes its TLS connection when a stream closes: A stream over TLS no longer leaves an unclosed transport behind when the server closes the connection first, which Python 3.10 reported as a ResourceWarning.
- The READMEs match the code: The README of each SDK is corrected where it described something the code no longer does: supported versions, error classes, streaming helpers and links to the documentation.

