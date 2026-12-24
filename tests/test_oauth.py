"""The OAuth helpers against a local server that records what it was sent (no network, no real time)."""

import asyncio
import base64
import json
import threading
import unittest
from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler
from pathlib import Path
from typing import Any, Dict, List, Optional
from urllib.parse import parse_qs, parse_qsl, urlsplit

import traderspost
from traderspost import (
    APIConnectionError,
    APITimeoutError,
    AsyncOAuth,
    ClientAuthMethod,
    ClientMetadataDocument,
    ConfigurationError,
    InvalidArgumentError,
    OAuth,
    OAuthConfig,
    OAuthError,
    OAuthMetadata,
    RegisteredClient,
    Scope,
    TokenSet,
    code_challenge,
    new_code_verifier,
    parse_callback,
    resource_metadata_url,
)
from local_server import LocalServer
from traderspost.client import VERSION
from traderspost.oauth import _join_scopes

VECTORS = json.loads((Path(__file__).parent / "oauth_vectors.json").read_text())
GOOD_TOKEN = '{"access_token":"a1","token_type":"Bearer","expires_in":3600,"refresh_token":"r2","scope":"read:account read:trading"}'
REDIRECT = "https://app.example/cb"


class FakeServer:
    """Answers every request with ``status``, ``reply`` and ``headers``, and keeps the last request."""

    def __init__(self, status: int = 200, reply: str = GOOD_TOKEN, headers: Optional[Dict[str, str]] = None) -> None:
        self.status = status
        self.reply = reply
        self.headers = headers or {}
        self.requests: List[Dict[str, Any]] = []
        outer = self

        class Handler(BaseHTTPRequestHandler):
            def _answer(self) -> None:
                length = int(self.headers.get("Content-Length") or 0)
                body = self.rfile.read(length).decode() if length else ""
                outer.requests.append({"method": self.command, "path": self.path, "headers": {k.lower(): v for k, v in self.headers.items()}, "body": body})
                payload = outer.reply.encode()
                self.send_response(outer.status)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(payload)))

                for name, value in outer.headers.items():
                    self.send_header(name, value)

                self.end_headers()
                self.wfile.write(payload)

            do_GET = do_POST = _answer

            def log_message(self, *args: Any) -> None:
                pass

        self.http = LocalServer(Handler)
        self.url = f"http://127.0.0.1:{self.http.server_address[1]}"

    def close(self) -> None:
        self.http.close()

    @property
    def last(self) -> Dict[str, Any]:
        return self.requests[-1]

    @property
    def form(self) -> Dict[str, str]:
        return dict(parse_qsl(self.last["body"]))


class OAuthTestCase(unittest.TestCase):
    def serve(self, status: int = 200, reply: str = GOOD_TOKEN, headers: Optional[Dict[str, str]] = None) -> FakeServer:
        server = FakeServer(status, reply, headers)
        self.addCleanup(server.close)

        return server

    def oauth(self, server: FakeServer, **config: Any) -> OAuth:
        helpers = OAuth(OAuthConfig(base_url=server.url, **config))
        self.addCleanup(helpers.close)

        return helpers


class PureHelpersTest(unittest.TestCase):
    def test_the_code_challenge_is_the_one_of_the_rfc7636_example(self) -> None:
        self.assertEqual(VECTORS["pkce"]["challenge"], code_challenge(VECTORS["pkce"]["verifier"]))

    def test_a_code_verifier_is_random_and_allowed_by_the_standard(self) -> None:
        first, second = new_code_verifier(), new_code_verifier()

        self.assertRegex(first, r"^[A-Za-z0-9\-._~]{43}$")
        self.assertNotEqual(first, second)

    def test_the_scopes_and_the_defaults_are_the_ones_of_the_api(self) -> None:
        self.assertEqual(VECTORS["scopes"], [scope.value for scope in Scope])
        self.assertEqual(VECTORS["defaultScopes"], [scope.value for scope in Scope.defaults()])
        self.assertEqual("read:account write:trading:live", _join_scopes([Scope.READ_ACCOUNT, "write:trading:live"]))

    def test_the_redirect_is_read_as_the_vectors_say(self) -> None:
        callbacks = VECTORS["callbacks"]
        failures = {"state": "state_mismatch", "issuer": "issuer_mismatch", "code": "missing_code"}

        for case in callbacks["cases"]:
            with self.subTest(case["name"]):
                if "code" in case:
                    self.assertEqual(case["code"], parse_callback(case["url"], callbacks["state"], callbacks["issuer"]))
                    continue

                with self.assertRaises(OAuthError) as raised:
                    parse_callback(case["url"], callbacks["state"], callbacks["issuer"])

                self.assertEqual(0, raised.exception.status)

                if "error" in case:
                    self.assertEqual((case["error"], case.get("description", "")), (raised.exception.code, raised.exception.description))
                else:
                    self.assertEqual(failures[case["failure"]], raised.exception.code)

    def test_a_callback_needs_the_state_and_the_issuer_to_compare_with(self) -> None:
        with self.assertRaises(InvalidArgumentError):
            parse_callback("https://a.example/cb?code=x", "", "https://api.example")

        with self.assertRaises(InvalidArgumentError):
            parse_callback("https://a.example/cb?code=x&state=s", "s", "")

    def test_the_shared_retry_after_parser_is_bounded(self) -> None:
        from traderspost._options import _parse_retry_after

        self.assertEqual(315360000.0, _parse_retry_after("1e30"))
        self.assertEqual(315360000.0, _parse_retry_after("9223372036854775807"))
        self.assertEqual(315360000.0, _parse_retry_after("Fri, 31 Dec 9999 23:59:59 GMT"))
        self.assertIsNone(_parse_retry_after("-1"))
        self.assertIsNone(_parse_retry_after("nan"))
        self.assertEqual(0.0, _parse_retry_after("Thu, 01 Jan 1970 00:00:00 GMT"))

    def test_a_callback_that_is_not_an_absolute_address_is_an_invalid_argument(self) -> None:
        for url in ("", "/cb?code=x&state=s&iss=https%3A%2F%2Fapi.example", "cb?code=x", "http://[::1"):
            with self.subTest(url), self.assertRaises(InvalidArgumentError):
                parse_callback(url, "s", "https://api.example")

        self.assertEqual("x", parse_callback("com.example.app:/oauth2redirect?code=x&state=s&iss=https%3A%2F%2Fapi.example", "s", "https://api.example"))

    def test_the_resource_metadata_of_a_challenge(self) -> None:
        self.assertEqual("https://x/custom", resource_metadata_url('Bearer realm="api", error="invalid_token", resource_metadata="https://x/custom"'))
        self.assertIsNone(resource_metadata_url('Bearer realm="api"'))

    def test_the_tokens_are_not_in_the_text_of_a_token_set(self) -> None:
        tokens = TokenSet(access_token="secret-access", refresh_token="secret-refresh", scopes=["read:account"])

        self.assertNotIn("secret", repr(tokens))
        self.assertNotIn("secret", str(tokens))
        self.assertFalse(tokens.expired())
        self.assertTrue(TokenSet(access_token="a", expires_at=datetime.now(timezone.utc) - timedelta(seconds=1)).expired())
        self.assertTrue(TokenSet(access_token="a", expires_at=datetime.now(timezone.utc) + timedelta(minutes=1)).expired(120))

    def test_the_basic_header_is_the_one_of_the_vector(self) -> None:
        vector = VECTORS["basic"]
        server = FakeServer()
        self.addCleanup(server.close)
        helpers = OAuth(OAuthConfig(base_url=server.url, client_id=vector["clientId"], client_secret=vector["clientSecret"], client_auth=ClientAuthMethod.CLIENT_SECRET_BASIC))
        self.addCleanup(helpers.close)

        helpers.refresh("r1")

        self.assertEqual(vector["authorization"], server.last["headers"]["authorization"])
        self.assertEqual(vector["encoded"], base64.b64decode(vector["authorization"].removeprefix("Basic ")).decode())

    def test_a_client_metadata_document_is_validated_and_written_as_a_public_app(self) -> None:
        document = ClientMetadataDocument("https://app.example/oauth/client.json", "My app", [REDIRECT])
        decoded = json.loads(document.to_json())

        self.assertEqual("none", decoded["token_endpoint_auth_method"])
        self.assertEqual(["authorization_code", "refresh_token"], decoded["grant_types"])
        self.assertEqual(["code"], decoded["response_types"])
        self.assertEqual("My app", decoded["client_name"])
        self.assertNotIn("client_uri", decoded)
        self.assertNotIn("logo_uri", decoded)
        self.assertEqual("https://app.example", json.loads(ClientMetadataDocument("https://app.example/c.json", "x", [REDIRECT], client_uri="https://app.example").to_json())["client_uri"])

        for bad in (
            ClientMetadataDocument("http://app.example/c.json", "x", [REDIRECT]),
            ClientMetadataDocument("https://app.example", "x", [REDIRECT]),
            ClientMetadataDocument("https://app.example/c.json#f", "x", [REDIRECT]),
            ClientMetadataDocument("https://app.example/c.json#", "x", [REDIRECT]),
            ClientMetadataDocument("https://app.example/c#x.json", "x", [REDIRECT]),
            ClientMetadataDocument("https://app.example/c.json", "", [REDIRECT]),
            ClientMetadataDocument("https://app.example/c.json", "x", []),
            ClientMetadataDocument("https://app.example/c.json", "x", [REDIRECT] * 21),
        ):
            with self.assertRaises(InvalidArgumentError):
                bad.to_dict()

    def test_nothing_that_prints_shows_a_secret(self) -> None:
        secret = "sEcReT-value"
        config = OAuthConfig(client_id="x", client_secret=secret)
        request = OAuth(OAuthConfig(client_id="x")).new_authorization_request(REDIRECT)
        shown = [
            RegisteredClient(client_id="x", client_secret=secret),
            config,
            TokenSet(access_token=secret, refresh_token=secret),
            OAuth(config),
            request,
            OAuthError("invalid_grant", "nothing", status=400),
        ]

        for value in shown:
            for text in (repr(value), str(value), f"{value}", f"{value!r}", format(value, "")):
                self.assertNotIn(secret, text, type(value).__name__)

        self.assertNotIn(request.code_verifier, repr(request))
        self.assertNotIn(request.code_verifier, str(request))
        self.assertNotIn(secret, str(OAuth(config.with_metadata(OAuthMetadata()))))
        self.assertNotIn(secret, repr(AsyncOAuth(config)))

    def test_the_configuration_is_checked_when_the_helpers_are_made(self) -> None:
        for config in (
            OAuthConfig(base_url="api.example"),
            OAuthConfig(base_url="http://api.example"),
            OAuthConfig(base_url="https://"),
            OAuthConfig(base_url="ftp://127.0.0.1"),
            OAuthConfig(token_endpoint="http://api.example/oauth/token"),
            OAuthConfig(registration_endpoint="http://api.example/oauth/register"),
            OAuthConfig(authorization_endpoint="http://api.example/oauth/authorize"),
            OAuthConfig(token_endpoint="https://api.example/oauth/token#f"),
            OAuthConfig(registration_endpoint="https://api.example/oauth/register#"),
            OAuthConfig(authorization_endpoint="https://api.example/oauth/authorize#f"),
            OAuthConfig(client_id="a", client_auth="client_secret_basic"),
            OAuthConfig(client_id="a", client_auth="private_key_jwt"),
            OAuthConfig(client_id="a", client_secret="s", client_auth="client_secret_post", ca_bundle="x.pem", http_client=object()),
        ):
            with self.assertRaises(ConfigurationError):
                OAuth(config)

        self.assertIs(ClientAuthMethod.CLIENT_SECRET_POST, OAuth(OAuthConfig(client_id="a", client_secret="s")).config.client_auth)
        self.assertIs(ClientAuthMethod.NONE, OAuth(OAuthConfig(client_id="a")).config.client_auth)

    def test_every_address_is_https_but_the_machine_you_are_on(self) -> None:
        for base in ("https://api.example", "http://localhost", "http://LOCALHOST:8080", "http://127.0.0.1:8089", "http://[::1]:8089"):
            with self.subTest(base):
                OAuth(OAuthConfig(client_id="a", base_url=base))
                AsyncOAuth(OAuthConfig(client_id="a", base_url=base))

        for base in ("http://api.example", "http://localhost.example", "http://127.0.0.2", "http://notlocalhost", "http://app.localhost"):
            with self.subTest(base), self.assertRaises(ConfigurationError):
                OAuth(OAuthConfig(client_id="a", base_url=base))

        with self.assertRaises(ConfigurationError):
            AsyncOAuth(OAuthConfig(client_id="a", base_url="http://api.example"))

        for metadata in (
            OAuthMetadata(authorization_endpoint="http://app.example/authorize"),
            OAuthMetadata(token_endpoint="http://api.example/oauth/token"),
            OAuthMetadata(registration_endpoint="ftp://api.example/register"),
        ):
            with self.subTest(metadata), self.assertRaises(ConfigurationError):
                OAuthConfig(client_id="a").with_metadata(metadata)

        OAuthConfig(client_id="a").with_metadata(OAuthMetadata(authorization_endpoint="http://[::1]:1/authorize", token_endpoint="https://api.example/oauth/token"))

        with self.assertRaises(InvalidArgumentError):
            OAuth(OAuthConfig(client_id="a")).protected_resource_at("http://api.example/.well-known/oauth-protected-resource")

    def test_oauth_is_not_an_api_error(self) -> None:
        self.assertTrue(issubclass(OAuthError, traderspost.TradersPostError))
        self.assertFalse(issubclass(OAuthError, traderspost.ApiError))

    def test_only_a_429_is_retryable(self) -> None:
        for status, retryable in ((429, True), (503, False), (500, False), (400, False), (0, False)):
            self.assertIs(retryable, OAuthError("x", status=status).retryable, status)


class AuthorizationRequestTest(unittest.TestCase):
    def test_an_authorization_request_carries_pkce_and_a_state(self) -> None:
        request = OAuth(OAuthConfig(client_id="app-1")).new_authorization_request(REDIRECT, [Scope.READ_ACCOUNT, Scope.WRITE_TRADING_LIVE], resource="https://api.traderspost.io/")
        parts = urlsplit(request.url)
        query = {name: value[0] for name, value in parse_qs(parts.query).items()}

        self.assertEqual("https://app.traderspost.io/oauth/authorize", f"{parts.scheme}://{parts.netloc}{parts.path}")
        self.assertEqual(
            {
                "response_type": "code",
                "client_id": "app-1",
                "redirect_uri": REDIRECT,
                "scope": "read:account write:trading:live",
                "state": request.state,
                "code_challenge": code_challenge(request.code_verifier),
                "code_challenge_method": "S256",
                "resource": "https://api.traderspost.io/",
            },
            query,
        )
        self.assertGreaterEqual(len(request.state), 32)
        self.assertRegex(request.code_verifier, r"^[A-Za-z0-9\-._~]{43}$")
        self.assertNotIn(request.code_verifier, repr(request))

    def test_without_scopes_they_are_left_out_and_a_given_state_is_kept(self) -> None:
        request = OAuth(OAuthConfig(client_id="app-1")).new_authorization_request(REDIRECT, state="mine")
        query = parse_qs(urlsplit(request.url).query)

        self.assertNotIn("scope", query)
        self.assertEqual(["mine"], query["state"])
        self.assertNotIn("scope", parse_qs(urlsplit(OAuth(OAuthConfig(client_id="app-1")).new_authorization_request(REDIRECT, []).url).query))

    def test_a_request_needs_a_client_id_and_a_redirect_uri(self) -> None:
        with self.assertRaises(InvalidArgumentError):
            OAuth(OAuthConfig()).new_authorization_request(REDIRECT)

        with self.assertRaises(InvalidArgumentError):
            OAuth(OAuthConfig(client_id="app-1")).new_authorization_request("")

    def test_another_server_needs_its_sign_in_page(self) -> None:
        config = OAuthConfig(client_id="app-1", base_url="http://127.0.0.1:9")

        with self.assertRaises(InvalidArgumentError):
            OAuth(config).new_authorization_request(REDIRECT)

        request = OAuth(config.with_metadata(OAuthMetadata(authorization_endpoint="http://127.0.0.1:9/oauth/authorize"))).new_authorization_request(REDIRECT)

        self.assertTrue(request.url.startswith("http://127.0.0.1:9/oauth/authorize?"))

        with self.assertRaises(InvalidArgumentError):
            OAuth(OAuthConfig()).new_authorization_request(REDIRECT)


class SyncOAuthTest(OAuthTestCase):
    def test_a_public_app_exchanges_the_code_with_its_client_id_and_the_verifier_and_no_secret(self) -> None:
        server = self.serve()
        verifier = VECTORS["pkce"]["verifier"]
        tokens = self.oauth(server, client_id="app-1").exchange("c1", REDIRECT, verifier, resource="https://api.traderspost.io/")

        self.assertEqual(
            {"grant_type": "authorization_code", "code": "c1", "redirect_uri": REDIRECT, "code_verifier": verifier, "client_id": "app-1", "resource": "https://api.traderspost.io/"},
            server.form,
        )
        self.assertNotIn("authorization", server.last["headers"])
        self.assertEqual("/oauth/token", server.last["path"])
        self.assertEqual("application/x-www-form-urlencoded", server.last["headers"]["content-type"])
        self.assertEqual("application/json", server.last["headers"]["accept"])
        self.assertEqual(f"traderspost-python/{VERSION}", server.last["headers"]["user-agent"])
        self.assertEqual(("a1", "Bearer", "r2", ["read:account", "read:trading"]), (tokens.access_token, tokens.token_type, tokens.refresh_token, tokens.scopes))
        assert tokens.expires_at is not None
        self.assertGreater(tokens.expires_at, datetime.now(timezone.utc) + timedelta(minutes=59))
        self.assertFalse(tokens.expired())
        self.assertTrue(tokens.expired(7200))

    def test_a_confidential_app_sends_its_secret_in_the_body_or_as_basic_never_both(self) -> None:
        server = self.serve()
        verifier = VECTORS["pkce"]["verifier"]
        self.oauth(server, client_id="app 1", client_secret="s:3cret").exchange("c", REDIRECT, verifier)

        self.assertEqual(("s:3cret", "app 1"), (server.form["client_secret"], server.form["client_id"]))
        self.assertNotIn("authorization", server.last["headers"])

        self.oauth(server, client_id="app 1", client_secret="s:3cret", client_auth=ClientAuthMethod.CLIENT_SECRET_BASIC).exchange("c", REDIRECT, verifier)
        header = server.last["headers"]["authorization"]

        self.assertEqual("app+1:s%3A3cret", base64.b64decode(header.removeprefix("Basic ")).decode())
        self.assertNotIn("client_secret", server.form)
        self.assertNotIn("client_id", server.form)

    def test_a_secret_without_a_method_is_client_secret_post_on_the_wire(self) -> None:
        server = self.serve()
        self.oauth(server, client_id="app-1", client_secret="s3").refresh("r1")

        self.assertEqual({"grant_type": "refresh_token", "refresh_token": "r1", "client_id": "app-1", "client_secret": "s3"}, server.form)
        self.assertNotIn("authorization", server.last["headers"])

    def test_a_refresh_keeps_the_old_refresh_token_when_the_answer_has_none_and_can_ask_for_fewer_scopes(self) -> None:
        server = self.serve(reply='{"access_token":"a9","token_type":"Bearer","expires_in":60,"scope":"read:account"}')
        tokens = self.oauth(server, client_id="app-1").refresh("r1", [Scope.READ_ACCOUNT])

        self.assertEqual({"grant_type": "refresh_token", "refresh_token": "r1", "scope": "read:account", "client_id": "app-1"}, server.form)
        self.assertEqual(("a9", "r1"), (tokens.access_token, tokens.refresh_token))

    def test_an_error_of_the_token_endpoint_is_an_oauth_error_with_the_status_the_challenge_and_the_wait(self) -> None:
        server = self.serve(429, '{"error":"temporarily_unavailable","error_description":"Too many requests."}', {"Retry-After": "7", "WWW-Authenticate": 'Basic realm="oauth"'})

        with self.assertRaises(OAuthError) as raised:
            self.oauth(server, client_id="app-1").refresh("r1")

        error = raised.exception
        self.assertEqual(("temporarily_unavailable", 429, 7.0, 'Basic realm="oauth"', "Too many requests."), (error.code, error.status, error.retry_after, error.challenge, error.description))
        self.assertIn("temporarily_unavailable", str(error))
        self.assertNotIn("r1", str(error))

    def test_an_answer_that_is_not_oauth_is_a_bad_response(self) -> None:
        for status, reply in ((500, "<html>oops</html>"), (200, "not json"), (200, "[1]"), (200, '{"token_type":"Bearer"}')):
            with self.subTest(status=status, reply=reply):
                with self.assertRaises(OAuthError) as raised:
                    self.oauth(self.serve(status, reply), client_id="app-1").refresh("r1")

                self.assertEqual(("bad_response", status), (raised.exception.code, raised.exception.status))

    def test_a_secondary_field_of_the_wrong_type_never_loses_the_tokens(self) -> None:
        for reply in (
            '{"access_token":"a1","token_type":null,"expires_in":"3600","scope":null,"refresh_token":null}',
            '{"access_token":"a1","token_type":5,"expires_in":[1],"scope":7,"refresh_token":{}}',
            '{"access_token":"a1","expires_in":3600.5}',
            '{"access_token":"a1","token_type":"bearer","expires_in":true}',
        ):
            with self.subTest(reply):
                tokens = self.oauth(self.serve(reply=reply), client_id="app-1").refresh("r1")

                self.assertEqual(("a1", "r1"), (tokens.access_token, tokens.refresh_token))

        tokens = self.oauth(self.serve(reply='{"access_token":"a1","token_type":null,"expires_in":"3600","scope":null}'), client_id="app-1").exchange("c", REDIRECT, VECTORS["pkce"]["verifier"])

        self.assertEqual(([], "Bearer"), (tokens.scopes, tokens.token_type))
        assert tokens.expires_at is not None
        self.assertFalse(tokens.expired())
        self.assertTrue(tokens.expired(7200))

    def test_only_a_bearer_token_is_accepted(self) -> None:
        for kind in ("BEARER", "bearer", "Bearer"):
            self.assertEqual("a1", self.oauth(self.serve(reply='{"access_token":"a1","token_type":"%s"}' % kind), client_id="app-1").refresh("r1").access_token)

        self.assertEqual("a1", self.oauth(self.serve(reply='{"access_token":"a1","token_type":""}'), client_id="app-1").refresh("r1").access_token)

        for kind in ("MAC", "DPoP"):
            with self.subTest(kind), self.assertRaises(OAuthError) as raised:
                self.oauth(self.serve(reply='{"access_token":"a1","token_type":"%s"}' % kind), client_id="app-1").refresh("r1")

            self.assertEqual("bad_response", raised.exception.code)

    def test_a_hostile_expires_in_gives_a_bounded_expiry_or_none(self) -> None:
        limit = datetime.now(timezone.utc) + timedelta(seconds=315360000 + 60)

        for value in ("1e30", "9223372036854775807", "1" + "0" * 400, "1e400", '"1e30"', '"inf"'):
            with self.subTest(value):
                tokens = self.oauth(self.serve(reply='{"access_token":"a1","expires_in":%s}' % value), client_id="app-1").refresh("r1")

                if tokens.expires_at is not None:
                    self.assertLess(tokens.expires_at, limit)

                self.assertFalse(tokens.expired())

        for value in ("-1", "0", "-1e30", '"-5"', '"-inf"', "-1" + "0" * 400, "0.0"):
            with self.subTest(value):
                tokens = self.oauth(self.serve(reply='{"access_token":"a1","expires_in":%s}' % value), client_id="app-1").refresh("r1")

                self.assertIsNotNone(tokens.expires_at)
                self.assertTrue(tokens.expired(), value)

        for value in ('"NaN"', '"abc"', "null", "[]", "true"):
            with self.subTest(value):
                self.assertIsNone(self.oauth(self.serve(reply='{"access_token":"a1","expires_in":%s}' % value), client_id="app-1").refresh("r1").expires_at)

        huge = self.oauth(self.serve(reply='{"access_token":"a1","expires_in":1e30}'), client_id="app-1").refresh("r1")
        assert huge.expires_at is not None
        self.assertGreater(huge.expires_at, datetime.now(timezone.utc) + timedelta(seconds=315360000 - 60))

    def test_retry_after_is_read_as_seconds_or_a_date_and_is_bounded(self) -> None:
        later = (datetime.now(timezone.utc) + timedelta(seconds=90)).strftime("%a, %d %b %Y %H:%M:%S GMT")
        cases = {"7": (7.0, 7.0), later: (60.0, 90.0), "1e30": (315360000.0, 315360000.0), "9223372036854775807": (315360000.0, 315360000.0), "-5": None, "nan": None, "inf": None, "soon": None}

        for header, expected in cases.items():
            with self.subTest(header):
                with self.assertRaises(OAuthError) as raised:
                    self.oauth(self.serve(429, '{"error":"temporarily_unavailable"}', {"Retry-After": header}), client_id="app-1").refresh("r1")

                self.assertTrue(raised.exception.retryable)

                if expected is None:
                    self.assertIsNone(raised.exception.retry_after)
                else:
                    assert raised.exception.retry_after is not None
                    self.assertTrue(expected[0] <= raised.exception.retry_after <= expected[1] + 1, raised.exception.retry_after)

        with self.assertRaises(OAuthError) as raised:
            self.oauth(self.serve(503, '{"error":"temporarily_unavailable"}', {"Retry-After": "5"}), client_id="app-1").refresh("r1")

        self.assertFalse(raised.exception.retryable)

    def test_no_redirect_is_followed(self) -> None:
        target = self.serve()
        redirecting = self.serve(307, "", {"Location": target.url + "/oauth/token"})

        with self.assertRaises(OAuthError) as raised:
            self.oauth(redirecting, client_id="app-1", client_secret="s").refresh("r1")

        self.assertEqual(("bad_response", 307), (raised.exception.code, raised.exception.status))
        self.assertEqual([], target.requests, "the redirect was followed, with the secret")

    def test_a_connection_failure_is_the_clients_error_not_an_oauth_error(self) -> None:
        with self.assertRaises(APIConnectionError) as raised:
            OAuth(OAuthConfig(client_id="a", base_url="http://127.0.0.1:1")).discover()

        self.assertNotIsInstance(raised.exception, OAuthError)

    def test_a_timeout_is_the_clients_timeout_error(self) -> None:
        hold = threading.Event()
        self.addCleanup(hold.set)

        class Slow(BaseHTTPRequestHandler):
            def do_GET(self) -> None:
                hold.wait(5)

            def log_message(self, *args: Any) -> None:
                pass

        slow = LocalServer(Slow)
        self.addCleanup(slow.close)

        with self.assertRaises(APITimeoutError):
            OAuth(OAuthConfig(base_url=f"http://127.0.0.1:{slow.server_address[1]}", timeout=0.3)).discover()

    def test_an_answer_that_trickles_is_cut_at_the_timeout(self) -> None:
        stop = threading.Event()
        self.addCleanup(stop.set)

        class Trickle(BaseHTTPRequestHandler):
            def do_GET(self) -> None:
                self.send_response(200)
                self.send_header("Content-Length", "1000")
                self.end_headers()

                try:
                    while not stop.wait(0.1):  # each read succeeds well inside the timeout
                        self.wfile.write(b" ")
                except OSError:
                    pass

            def log_message(self, *args: Any) -> None:
                pass

        trickle = LocalServer(Trickle)
        self.addCleanup(trickle.close)
        raised: List[BaseException] = []

        def discover() -> None:
            try:
                OAuth(OAuthConfig(base_url=f"http://127.0.0.1:{trickle.server_address[1]}", timeout=0.3)).discover()
            except BaseException as error:
                raised.append(error)

        call = threading.Thread(target=discover, daemon=True)
        call.start()
        call.join(5)

        self.assertFalse(call.is_alive(), "the timeout did not end the request")
        self.assertIsInstance(raised[0], APITimeoutError)

    def test_a_timeout_too_large_for_a_float_is_capped(self) -> None:
        self.assertEqual(3600.0, OAuth(OAuthConfig(timeout=10**400)).config.timeout)

    def test_the_arguments_are_checked_before_anything_is_sent(self) -> None:
        server = self.serve()
        helpers = self.oauth(server, client_id="app-1")
        verifier = VECTORS["pkce"]["verifier"]

        for call in (
            lambda: helpers.exchange("", REDIRECT, verifier),
            lambda: helpers.exchange("c", "", verifier),
            lambda: helpers.exchange("c", REDIRECT, "short"),
            lambda: helpers.refresh(""),
            lambda: helpers.register(None, []),
            lambda: helpers.register(None, [REDIRECT], "client_secret_basic"),
        ):
            with self.assertRaises(InvalidArgumentError):
                call()

        self.assertEqual([], server.requests)

    def test_discovery_and_registration_read_and_send_what_the_standards_say(self) -> None:
        server = self.serve()
        server.reply = (
            '{"issuer":"' + server.url + '","authorization_endpoint":"https://app.example/oauth/authorize","token_endpoint":"https://api.example/oauth/token",'
            '"registration_endpoint":"https://api.example/oauth/register","scopes_supported":["read:account"],"authorization_response_iss_parameter_supported":true,'
            '"client_id_metadata_document_supported":true}'
        )
        helpers = self.oauth(server)
        meta = helpers.discover()

        self.assertEqual("/.well-known/oauth-authorization-server", server.last["path"])
        self.assertEqual(
            (server.url, ["read:account"], True, True),
            (meta.issuer, meta.scopes_supported, meta.authorization_response_iss_parameter_supported, meta.client_id_metadata_document_supported),
        )
        self.assertNotIn("authorization", server.last["headers"])
        self.assertEqual("https://api.example/oauth/token", helpers.config.with_metadata(meta).token_endpoint)

        server.status, server.reply = 201, '{"client_id":"new-1","client_secret":"s3","client_secret_expires_at":0,"redirect_uris":["https://app.example/cb"],"token_endpoint_auth_method":"client_secret_post"}'
        registered = helpers.register("My app", [REDIRECT], "client_secret_post")

        self.assertEqual(("new-1", "s3"), (registered.client_id, registered.client_secret))
        self.assertEqual(("POST", "/oauth/register", "application/json"), (server.last["method"], server.last["path"], server.last["headers"]["content-type"]))
        self.assertEqual({"redirect_uris": [REDIRECT], "token_endpoint_auth_method": "client_secret_post", "client_name": "My app"}, json.loads(server.last["body"]))

        server.reply = "{}"

        with self.assertRaises(OAuthError) as raised:
            helpers.register(None, [REDIRECT])

        self.assertEqual("bad_response", raised.exception.code)

    def test_a_server_that_names_another_issuer_or_none_is_not_believed(self) -> None:
        server = self.serve()

        for issuer in ('"https://evil.example"', '"' + server.url + '/x"', '"' + server.url + '/"', "null", "7", '""'):
            with self.subTest(issuer):
                server.reply = '{"issuer":%s,"token_endpoint":"https://evil.example/token"}' % issuer

                with self.assertRaises(OAuthError) as raised:
                    self.oauth(server).discover()

                self.assertEqual("bad_response", raised.exception.code)

        server.reply = '{"token_endpoint":"https://evil.example/token"}'

        with self.assertRaises(OAuthError) as raised:
            self.oauth(server).discover()

        self.assertEqual("bad_response", raised.exception.code)

        server.reply = '{"issuer":"' + server.url + '"}'
        self.assertEqual(server.url, self.oauth(server).discover().issuer)

    def test_the_protected_resource_is_read_from_the_default_address_or_the_one_a_challenge_names(self) -> None:
        server = self.serve(reply='{"resource":"https://api.example/","authorization_servers":["https://api.example"],"bearer_methods_supported":["header"]}')
        helpers = self.oauth(server)

        self.assertEqual(["https://api.example"], helpers.protected_resource().authorization_servers)
        self.assertEqual("/.well-known/oauth-protected-resource", server.last["path"])

        named = resource_metadata_url(f'Bearer realm="api", resource_metadata="{server.url}/custom"')
        assert named is not None
        helpers.protected_resource_at(named)

        self.assertEqual("/custom", server.last["path"])

    def test_an_answer_over_the_cap_is_not_read_whole(self) -> None:
        server = self.serve(reply='{"access_token":"' + "x" * (2 << 20) + '"}')

        with self.assertRaises(OAuthError) as raised:
            self.oauth(server, client_id="app-1").refresh("r1")

        self.assertEqual("bad_response", raised.exception.code)


class RoundTwoTest(OAuthTestCase):
    def test_a_repeated_state_issuer_or_code_is_refused_whatever_its_values(self) -> None:
        base = "https://app.example.test/cb?"
        issuer = "https%3A%2F%2Fapi.example.test"
        cases = {
            "state_mismatch": f"{base}code=abc&state=s-1&state=s-1&iss={issuer}",
            "issuer_mismatch": f"{base}code=abc&state=s-1&iss={issuer}&iss={issuer}",
            "missing_code": f"{base}code=abc&code=abc&state=s-1&iss={issuer}",
        }

        for failure, url in cases.items():
            with self.subTest(failure), self.assertRaises(OAuthError) as raised:
                parse_callback(url, "s-1", "https://api.example.test")

            self.assertEqual(failure, raised.exception.code)

        with self.assertRaises(OAuthError) as raised:  # the person's refusal comes before a repeated code
            parse_callback(f"{base}error=access_denied&error=x&code=a&code=b&state=s-1&iss={issuer}", "s-1", "https://api.example.test")

        self.assertEqual("access_denied", raised.exception.code)

    def test_discovery_needs_the_issuer_to_equal_the_base_url_exactly(self) -> None:
        server = self.serve()

        server.reply = '{"issuer":"' + server.url + '/"}'

        with self.assertRaises(OAuthError) as raised:
            OAuth(OAuthConfig(base_url=server.url + "/")).discover()

        self.assertEqual("bad_response", raised.exception.code)
        self.assertIn("exactly", raised.exception.description)

        server.reply = '{"issuer":"' + server.url + '"}'
        self.assertEqual(server.url, OAuth(OAuthConfig(base_url=server.url + "/")).discover().issuer)

    def test_a_dot_localhost_name_is_not_the_machine_you_are_on(self) -> None:
        for base in ("http://app.localhost", "http://a.b.localhost:8080"):
            with self.subTest(base), self.assertRaises(ConfigurationError):
                OAuth(OAuthConfig(base_url=base))

        for url in ("http://app.localhost/authorize",):
            with self.assertRaises(ConfigurationError):
                OAuthConfig().with_metadata(OAuthMetadata(authorization_endpoint=url))

    def test_an_address_with_user_information_or_unsafe_characters_is_refused_without_being_printed(self) -> None:
        bad = (
            "https://user:pw-secret@api.example",
            "https://user@api.example",
            "http://evil.example\\@localhost/oauth/token",
            "https://api.example\\@localhost",
            "https://api.example/a b",
            "https://api.example/\x00",
            "https://api.example/\n",
            "https://api.example/\x7f",
            " https://api.example",
        )

        for base in bad:
            with self.subTest(base):
                with self.assertRaises(ConfigurationError) as raised:
                    OAuth(OAuthConfig(base_url=base))

                self.assertNotIn("pw-secret", str(raised.exception))

                with self.assertRaises(ConfigurationError):
                    OAuth(OAuthConfig(token_endpoint=base))

                with self.assertRaises(InvalidArgumentError):
                    OAuth(OAuthConfig()).protected_resource_at(base)

                with self.assertRaises(InvalidArgumentError):
                    asyncio.run(AsyncOAuth(OAuthConfig()).protected_resource_at(base))

    def test_the_host_the_transport_reads_is_the_host_the_check_read(self) -> None:
        from traderspost.oauth import _require_https

        for url in ("http://localhost:80@evil.example/x", "http://evil.example#@localhost/x", "http://evil.example?@localhost/"):
            with self.subTest(url), self.assertRaises(ConfigurationError):
                _require_https(url, "address")

    def test_a_connection_failure_names_the_host_and_port_and_chains_no_request(self) -> None:
        with self.assertRaises(APIConnectionError) as raised:
            OAuth(OAuthConfig(client_id="a", client_secret="s3cret", base_url="http://127.0.0.1:1")).refresh("r1")

        self.assertIn("127.0.0.1:1", str(raised.exception))
        self.assertIsNone(raised.exception.__cause__)
        self.assertIsNone(raised.exception.__context__)

    def test_an_expires_in_of_zero_or_less_is_expired_now_and_a_huge_margin_is_safe(self) -> None:
        tokens = self.oauth(self.serve(reply='{"access_token":"a1","expires_in":0}'), client_id="app-1").refresh("r1")

        self.assertTrue(tokens.expired())
        self.assertTrue(TokenSet(access_token="a", expires_at=datetime.now(timezone.utc) + timedelta(days=1)).expired(1e300))
        self.assertTrue(TokenSet(access_token="a", expires_at=datetime.now(timezone.utc) + timedelta(days=1)).expired(float("inf")))
        self.assertFalse(TokenSet(access_token="a", expires_at=datetime.now(timezone.utc) + timedelta(days=1)).expired(float("-inf")))
        self.assertFalse(TokenSet(access_token="a").expired(float("inf")))

    def test_an_oversize_answer_is_a_bad_response_and_the_token_type_is_the_servers(self) -> None:
        with self.assertRaises(OAuthError) as raised:
            self.oauth(self.serve(reply='{"access_token":"a","pad":"' + "x" * (1 << 20) + '"}'), client_id="app-1").refresh("r1")

        self.assertEqual("bad_response", raised.exception.code)
        self.assertEqual("bearer", self.oauth(self.serve(reply='{"access_token":"a","token_type":"bearer"}'), client_id="app-1").refresh("r1").token_type)

    def test_a_timeout_is_a_positive_finite_number_of_seconds_and_at_most_an_hour(self) -> None:
        for timeout in (0, -1, 0.0, float("nan"), float("inf"), float("-inf"), True, "5", (0, 5), (5, -1), (1, 2, 3), (None, 5), []):
            with self.subTest(repr(timeout)), self.assertRaises(ConfigurationError):
                OAuth(OAuthConfig(timeout=timeout))  # type: ignore[arg-type]

            with self.assertRaises(ConfigurationError):
                AsyncOAuth(OAuthConfig(timeout=timeout))  # type: ignore[arg-type]

        self.assertEqual(3600.0, OAuth(OAuthConfig(timeout=1e9)).config.timeout)
        self.assertEqual((10.0, 3600.0), OAuth(OAuthConfig(timeout=(10, 99999))).config.timeout)
        self.assertEqual(30, OAuth(OAuthConfig(timeout=30)).config.timeout)
        with self.assertRaises(ConfigurationError):
            OAuth(OAuthConfig(timeout=None))

    def test_a_client_metadata_document_is_checked_the_way_the_server_checks_it(self) -> None:
        good = "https://app.example/oauth/client.json"
        ClientMetadataDocument(good, "x" * 100, [REDIRECT, "http://127.0.0.1:8080/cb", "http://localhost/cb", "http://[::1]:9/cb", "com.example.app:/oauth2redirect"]).to_dict()
        long_id = "https://app.example/" + "a" * 100

        for client_id in (
            good + "?x=1",
            "https://user@app.example/c.json",
            "https://user:pw@app.example/c.json",
            "https://app.example/./c.json",
            "https://app.example/a/../c.json",
            "https://app.example/%2e%2e/c.json",
            "https://app.example/a/%2E/c.json",
            long_id,
            "https://app.example/c.json?",
        ):
            with self.subTest(client_id), self.assertRaises(InvalidArgumentError):
                ClientMetadataDocument(client_id, "x", [REDIRECT]).to_dict()

        self.assertEqual("https://app.example/", ClientMetadataDocument("https://app.example/", "x", [REDIRECT]).to_dict()["client_id"], "the server accepts a path of just /")
        self.assertEqual(100, len("https://app.example/" + "a" * 80))
        ClientMetadataDocument("https://app.example/" + "a" * 80, "x", [REDIRECT]).to_dict()

        with self.assertRaises(InvalidArgumentError):
            ClientMetadataDocument(good, "x" * 101, [REDIRECT]).to_dict()

        for redirect in (
            "http://app.example/cb",
            "http://app.localhost/cb",
            "ftp://app.example/cb",
            "javascript:alert(1)",
            "https://user@app.example/cb",
            "https://app.example/cb#f",
            "app.example/cb",
            "mailto:me@example.com",
            "myapp:/cb",
            "com.example.app:",
            "https://app.example/" + "a" * 2048,
            "",
        ):
            with self.subTest(redirect), self.assertRaises(InvalidArgumentError):
                ClientMetadataDocument(good, "x", [redirect]).to_dict()

    def test_a_registration_with_floats_or_wrong_types_keeps_the_secret(self) -> None:
        server = self.serve(
            201,
            '{"client_id":"new-1","client_secret":"s3","client_id_issued_at":1.7e9,"client_secret_expires_at":1.5,"client_name":5,'
            '"redirect_uris":"x","grant_types":[1],"response_types":null,"token_endpoint_auth_method":[]}',
        )
        registered = self.oauth(server).register("n", [REDIRECT], "client_secret_post")

        self.assertEqual(
            ("new-1", "s3", 0, 0, "", []),
            (registered.client_id, registered.client_secret, registered.client_id_issued_at, registered.client_secret_expires_at, registered.client_name, registered.redirect_uris),
        )

    def test_a_blank_field_of_the_discovery_document_keeps_the_endpoint_you_set(self) -> None:
        config = OAuthConfig(client_id="a", token_endpoint="https://mine.example/token", authorization_endpoint="https://mine.example/authorize", registration_endpoint="https://mine.example/register")
        merged = config.with_metadata(OAuthMetadata(token_endpoint="", authorization_endpoint="https://theirs.example/authorize"))

        self.assertEqual(
            ("https://mine.example/token", "https://theirs.example/authorize", "https://mine.example/register"),
            (merged.token_endpoint, merged.authorization_endpoint, merged.registration_endpoint),
        )

    def test_a_missing_refresh_token_or_code_is_an_invalid_argument_before_anything_is_sent(self) -> None:
        server = self.serve()
        helpers = self.oauth(server, client_id="app-1")

        for call in (lambda: helpers.refresh(None), lambda: helpers.refresh(""), lambda: helpers.exchange(None, REDIRECT, VECTORS["pkce"]["verifier"])):  # type: ignore[arg-type]
            with self.assertRaises(InvalidArgumentError):
                call()

        self.assertEqual([], server.requests)

    def test_a_token_set_is_rebuilt_from_what_you_stored_and_refreshes(self) -> None:
        server = self.serve()
        stored = self.oauth(server, client_id="app-1").exchange("c", REDIRECT, VECTORS["pkce"]["verifier"])
        saved = json.dumps({"access": stored.access_token, "refresh": stored.refresh_token, "at": stored.expires_at.isoformat() if stored.expires_at else None, "scopes": stored.scopes})
        data = json.loads(saved)
        rebuilt = TokenSet(access_token=data["access"], token_type="Bearer", refresh_token=data["refresh"], scopes=data["scopes"], expires_at=datetime.fromisoformat(data["at"]))

        self.assertEqual(stored, rebuilt)
        self.assertEqual("a1", self.oauth(server, client_id="app-1").refresh(rebuilt.refresh_token).access_token)
        self.assertEqual("r2", server.form["refresh_token"])


class AsyncOAuthTest(unittest.IsolatedAsyncioTestCase):
    def serve(self, status: int = 200, reply: str = GOOD_TOKEN, headers: Optional[Dict[str, str]] = None) -> FakeServer:
        server = FakeServer(status, reply, headers)
        self.addCleanup(server.close)

        return server

    async def test_the_flow_sends_what_the_sync_one_sends(self) -> None:
        server = self.serve()
        verifier = VECTORS["pkce"]["verifier"]

        async with AsyncOAuth(OAuthConfig(base_url=server.url, client_id="app 1", client_secret="s:3cret", client_auth="client_secret_basic")) as helpers:
            tokens = await helpers.exchange("c1", REDIRECT, verifier)

            self.assertEqual("a1", tokens.access_token)
            self.assertEqual("app+1:s%3A3cret", base64.b64decode(server.last["headers"]["authorization"].removeprefix("Basic ")).decode())
            self.assertEqual(f"traderspost-python/{VERSION}", server.last["headers"]["user-agent"])
            self.assertNotIn("client_id", server.form)
            self.assertEqual("/oauth/token", server.last["path"])

            renewed = await helpers.refresh("r1", [Scope.READ_ACCOUNT])
            self.assertEqual("read:account", server.form["scope"])
            self.assertEqual("a1", renewed.access_token)

    async def test_errors_and_no_redirects(self) -> None:
        refusing = self.serve(429, '{"error":"temporarily_unavailable"}', {"Retry-After": "3"})

        async with AsyncOAuth(OAuthConfig(base_url=refusing.url, client_id="app-1")) as helpers:
            with self.assertRaises(OAuthError) as raised:
                await helpers.refresh("r1")

        self.assertEqual(("temporarily_unavailable", 429, 3.0), (raised.exception.code, raised.exception.status, raised.exception.retry_after))

        target = self.serve()
        redirecting = self.serve(307, "", {"Location": target.url + "/oauth/token"})

        async with AsyncOAuth(OAuthConfig(base_url=redirecting.url, client_id="app-1")) as helpers:
            with self.assertRaises(OAuthError) as raised:
                await helpers.refresh("r1")

        self.assertEqual(("bad_response", 307), (raised.exception.code, raised.exception.status))
        self.assertEqual([], target.requests)

        async with AsyncOAuth(OAuthConfig(base_url="http://127.0.0.1:1", client_id="app-1")) as helpers:
            with self.assertRaises(APIConnectionError):
                await helpers.discover()

    async def test_the_answers_are_read_as_the_sync_ones_are(self) -> None:
        for status, reply in (
            (500, "<html>oops</html>"),
            (200, "not json"),
            (200, "[1]"),
            (200, '{"token_type":"Bearer"}'),
            (200, '{"access_token":"' + "x" * (2 << 20) + '"}'),
            (200, '{"access_token":"a","token_type":"MAC"}'),
        ):
            with self.subTest(status=status, reply=reply[:20]):
                async with AsyncOAuth(OAuthConfig(base_url=self.serve(status, reply).url, client_id="app-1")) as helpers:
                    with self.assertRaises(OAuthError) as raised:
                        await helpers.refresh("r1")

                self.assertEqual(("bad_response", status), (raised.exception.code, raised.exception.status))

        async with AsyncOAuth(OAuthConfig(base_url=self.serve(reply='{"access_token":"a1","token_type":null,"expires_in":"1e30","scope":null}').url, client_id="app-1")) as helpers:
            tokens = await helpers.refresh("r1")

        self.assertEqual("a1", tokens.access_token)
        assert tokens.expires_at is not None
        self.assertLess(tokens.expires_at, datetime.now(timezone.utc) + timedelta(seconds=315360000 + 60))

        async with AsyncOAuth(OAuthConfig(base_url=self.serve(429, '{"error":"temporarily_unavailable"}', {"Retry-After": "1e30"}).url, client_id="app-1")) as helpers:
            with self.assertRaises(OAuthError) as raised:
                await helpers.refresh("r1")

        self.assertEqual((315360000.0, True), (raised.exception.retry_after, raised.exception.retryable))

        server = self.serve()
        vector = VECTORS["basic"]

        async with AsyncOAuth(OAuthConfig(base_url=server.url, client_id=vector["clientId"], client_secret=vector["clientSecret"], client_auth="client_secret_basic")) as helpers:
            await helpers.refresh("r1")

        self.assertEqual(vector["authorization"], server.last["headers"]["authorization"])

        server = self.serve(201, '{"client_id":"new-1"}')

        async with AsyncOAuth(OAuthConfig(base_url=server.url)) as helpers:
            await helpers.register("My app", [REDIRECT], "client_secret_post")

            with self.assertRaises(InvalidArgumentError):
                await helpers.register("My app", [REDIRECT], "client_secret_basic")

        self.assertEqual({"redirect_uris": [REDIRECT], "token_endpoint_auth_method": "client_secret_post", "client_name": "My app"}, json.loads(server.last["body"]))
        self.assertEqual(1, len(server.requests))

    async def test_discovery_registration_and_the_pure_helpers(self) -> None:
        server = self.serve()
        server.reply = '{"issuer":"' + server.url + '","authorization_endpoint":"https://a/authorize"}'

        async with AsyncOAuth(OAuthConfig(base_url=server.url)) as helpers:
            meta = await helpers.discover()
            self.assertEqual(server.url, meta.issuer)

            server.reply = '{"issuer":"https://evil.example"}'

            with self.assertRaises(OAuthError) as raised:
                await helpers.discover()

            self.assertEqual("bad_response", raised.exception.code)

            with self.assertRaises(InvalidArgumentError):
                await helpers.protected_resource_at("http://api.example/x")

            server.reply = '{"resource":"r","authorization_servers":["https://api.example"]}'
            self.assertEqual(["https://api.example"], (await helpers.protected_resource()).authorization_servers)

            server.reply = '{"client_id":"new-1"}'
            self.assertEqual("new-1", (await helpers.register("n", [REDIRECT])).client_id)

            with self.assertRaises(InvalidArgumentError):
                await helpers.exchange("c", REDIRECT, "short")

        self.assertEqual(code_challenge(VECTORS["pkce"]["verifier"]), helpers.code_challenge(VECTORS["pkce"]["verifier"]))

    async def test_a_timeout_is_the_clients_timeout_error(self) -> None:
        async def never(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
            await reader.read()  # until the client gives up and leaves
            writer.close()

        slow = await asyncio.start_server(never, "127.0.0.1", 0)
        self.addAsyncCleanup(self._close, slow)
        port = slow.sockets[0].getsockname()[1]

        async with AsyncOAuth(OAuthConfig(base_url=f"http://127.0.0.1:{port}", timeout=0.3)) as helpers:
            with self.assertRaises(APITimeoutError):
                await helpers.discover()

    @staticmethod
    async def _close(server: asyncio.AbstractServer) -> None:
        server.close()


class OAuthSecretAnswerTest(OAuthTestCase):
    """A token or registration answer holds a secret: no error, and nothing chained to one, carries it."""

    def test_an_answer_that_is_not_json_is_on_no_chain(self) -> None:
        for reply in ('{"access_token":"s3cret-marker", oops', "[\"s3cret-marker\"]"):
            server = self.serve(reply=reply)

            for call in (lambda at=server: self.oauth(at).refresh("r1"), lambda at=server: self.oauth(at).register("x", [REDIRECT])):
                with self.assertRaises(OAuthError) as raised:
                    call()

                self.assertIsNone(raised.exception.__cause__)
                self.assertIsNone(raised.exception.__context__)
                self.assertNotIn("s3cret-marker", str(raised.exception))

    def test_the_issuer_of_a_metadata_document_is_not_repeated(self) -> None:
        server = self.serve(reply='{"issuer":"https://s3cret-marker.example"}')

        with self.assertRaises(OAuthError) as raised:
            self.oauth(server).discover()

        self.assertNotIn("s3cret-marker", str(raised.exception))


class OAuthBaseUrlTest(unittest.TestCase):
    def test_a_base_url_with_a_query_or_a_fragment_is_refused(self) -> None:
        for bad in ("https://host.test?x=1", "https://host.test/p?", "https://host.test#f"):
            with self.assertRaises(ConfigurationError, msg=bad):
                OAuth(OAuthConfig(base_url=bad, client_id="c"))


if __name__ == "__main__":
    unittest.main()
