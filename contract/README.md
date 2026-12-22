# Contract fixtures shared by every SDK

`server.js` and `fixtures.json` are the mock of the REST API the contract tests of all nine SDKs talk to (see `sdks/README.md`).
`real-frames.json` is the same idea for the stream: **one** set of real gateway frames that every SDK's streaming tests read, so all
nine are checked against exactly the same bytes and the same expectations.

## `real-frames.json`

```json
{
    "version": 1,
    "frames": [
        { "name": "order.filled", "endpoint": "trading", "origin": "captured", "frame": { "type": "order", "...": "..." }, "expect": { "type": "order", "event": "filled", "...": "..." } }
    ]
}
```

- `frame` is a frame exactly as the gateway sent it on the wire (snake_case, decimals as strings), after sanitizing. The SDK recording
  a capture adds an `endpoint` to each event; that is moved out of the frame to the entry (`trading` or `market`).
- `name` is `type[.event|.stream|.state|.code]`, with `#2`, `#3` for a repeat. Frames are in the order the gateway sent them.
- `origin` is `captured` (a frame of a real session) or `observed` (the gateway was seen to send it in a real session, but only the
  decoded fields were logged, so the frame is written back in wire form; `note` says how).
- `expect` is what every SDK asserts about the frame once it is read as its typed message. **Written once, tested in all nine.**

Content: one clean session of an Alpaca paper account streaming orders and positions (hello, subscribe answer, an orders and a positions
snapshot with `reason`/`part`/`parts`/`as_of`, the lifecycle of orders created, updated, replaced, canceled and filled with their `fill`,
a position change with a null `average_entry_price` and the same position with `closed: true`), a market session streaming `BTC-USD`
quotes (the quote source is a crypto account of the user who captured it: the only other account kept, and only on the market endpoint),
the `account.status` states `connecting` and `open`, and the `not_found` error `Unknown account.` (the socket stays open). The one
frame the real session never produced and that is therefore not here is an order `partially_filled`.

### The facts

`expect.type` is the frame's `type`; the rest depends on it. Every SDK maps its typed message to these names and compares the whole
object (`seq` and the counts are numbers, everything else is text, `null` where the frame has none):

| type | facts |
|---|---|
| `hello` | `heartbeat_interval_ms`, `accounts` (how many) |
| `subscribed` | `subscription_id` |
| `snapshot` | `stream`, `seq`, `reason`, `part`, `parts`, `items` (how many), `symbol` (of the first) |
| `order` | `event`, `seq`, `id`, `status`, `symbol`, `quantity`, `filled_quantity`, `fill_price` (null without a `fill`) |
| `position` | `seq`, `symbol`, `side`, `closed`, `quantity`, `average_entry_price` |
| `quote` | `symbol`, `bid`, `ask`, `broker_slug` (of the source) |
| `account.status` | `state`, `channel` |
| `error` | `code`, `message` |

Where a test depends on the data (a count, an id), change the test, not the data, unless the data is wrong.

### Where the copies are, and the rules

The SDKs are published from their own repositories, so each carries the file in its test tree. `bin/dev sdk:frames` writes the copies
(`bin/dev sdk:generate` does too), `bin/dev sdk:compose` always lays the canonical file down (whatever the committed copy holds) and
`bin/dev sdk:generate --check` (CI) fails when a copy differs from this file, **or when this file is not sanitized**. Never edit a copy.

| SDK | Copy |
|---|---|
| typescript | `test/real-frames.json` |
| python | `tests/real_frames.json` |
| go | `testdata/real_frames.json` |
| php | `tests/Streaming/fixtures/real-frames.json` |
| ruby | `contract_tests/fixtures/real_frames.json` |
| rust | `contract-tests/tests/fixtures/real_frames.json` |
| java | `contract-tests/src/test/resources/real-frames.json` (classpath `/real-frames.json`) |
| csharp | `tests/TradersPost.Contract.Tests/real-frames.json` (copied to the output directory) |
| swift | `Tests/ContractTests/real-frames.json` (a SwiftPM resource of the test target, read with `Bundle.module`) |

### A new capture

Record the events a stream client saw (a JSON list, each event with its `endpoint`), then:

```bash
bin/dev sdk:sanitize-frames capture.json --keep alpaca:paper --keep crypto-com:live@market
bin/dev sdk:frames
```

`sdk:sanitize-frames` drops what is not a wire frame (the SDK's own `stream.connected` and the like), drops every frame and every
`accounts` entry of an account that is not named by `--keep` (`broker:mode`, or `broker:mode@endpoint` for one endpoint only), keeps the
first two quotes, replaces **every** UUID by `00000000-0000-4000-8000-0000000000NN` and every session id by `ses_000000000000000000NN`,
numbered in the order they first appear (so the same real id is the same placeholder, and a capture always sanitizes the same way), and
carries over the `expect` of a frame of the same name and the `observed` frames of the existing file. A frame with no `expect` fails the
check: write what every SDK must assert about it. The file is only written when the audit finds nothing.

The audit (also run by `sdk:generate --check`) fails on: a UUID or a session id that is not a placeholder, an e-mail address, the name of a
person or a company, a TradersPost host, any URL, an account suffix (`e973`, `ITY3`), a broker account number, an API token or JWT, any
string of 32 or more letters and digits, and a frame that still carries `endpoint`. It never prints the value it found, only where.

## OAuth: `oauth-vectors.json` and the OAuth part of `server.js`

`oauth-vectors.json` is the OAuth counterpart of `real-frames.json`: **one** set of facts every SDK's OAuth tests read (the PKCE pair of
RFC 7636, the seven scopes and the default six, what a redirect URL must give for each of the callback cases, and the `Authorization`
header of a `client_secret_basic` request for a client id and secret that need encoding). The file is copied into each SDK's tests by
`bin/dev sdk:generate` (`--check` fails when a copy differs); edit only `sdks/contract/oauth-vectors.json`.

`server.js` also plays the authorization server: `/.well-known/*`, `/oauth/register` (JSON only) and `/oauth/token`. Its test values:

| Value | Meaning |
|---|---|
| client `contract-public`, `contract-confidential` (secret `contract-secret`), `contract-limited` | a public app, an app with a secret (body or Basic), an app that always gets `429` with `Retry-After: 1` |
| code `contract-code`, `contract-used-code` | a good code, a used one (`invalid_grant`) |
| refresh token `contract-refresh`, `contract-revoked` | a good one (answers `contract-refresh-2`), a revoked one |
| refresh token `contract-rot-<chain>.<n>` | a rotating chain: each is good once and answers `.<n+1>`; using an old one revokes the chain; `/__reset` clears the chains |

A refresh may ask only for scopes within the grant (`read:account read:trading`).

The mock is as strict as the real server (`src/OAuth`): any other client id is a public client, and a secret sent for it is `invalid_client`;
HTTP Basic credentials are decoded like PHP's `urldecode` (`+` is a space; a bad escape is kept as it is), a Basic header with a body
`client_secret` or a different body `client_id` is `invalid_request`, and a header that is not base64 of `id:secret` is `invalid_client`; a
missing `grant_type`, `client_id`, `code`, `redirect_uri`, `code_verifier` or `refresh_token` is `invalid_request`, but a `code_verifier`
that is not 43 to 128 unreserved characters is `invalid_grant`; `resource` is the API address with or without the trailing slash; every
answer carries `Cache-Control: no-store` and `Pragma: no-cache`; `/oauth/register` applies the real redirect URI policy (https, loopback
`http` for `localhost`, `127.0.0.1` and `[::1]` only, or a private-use scheme with a dot and a path; no userinfo, fragment or browser
scheme), at most 20 URIs and a `client_name` of at most 100 bytes, and answers a body that is not a JSON object with
`invalid_client_metadata`. A request the mock cannot answer is a `500` for that request and never stops the server.
`sh selftest.sh http://127.0.0.1:8089` probes each of these rules against a running mock.
