"""The shared behaviour tables of ``oauth_vectors.json``, run through the public API of the OAuth helpers: every case of every table is driven from the
file, so the nine SDKs cannot drift apart."""

import dataclasses
import json
import unittest
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional

import traderspost
from traderspost import AsyncOAuth, ClientMetadataDocument, ConfigurationError, InvalidArgumentError, OAuth, OAuthConfig, OAuthError, OAuthMetadata, Scope, TokenSet
from traderspost._options import _parse_retry_after

from test_oauth import REDIRECT, OAuthTestCase

VECTORS = json.loads((Path(__file__).parent / "oauth_vectors.json").read_text())
CAP = VECTORS["capSeconds"]


def cases(table: str) -> List[Dict[str, Any]]:
    return VECTORS[table]["cases"]


class StubPool:
    """Stands in for the transport: answers every request with an empty JSON object, so a call that is accepted proceeds without a network."""

    class Answer:
        status = 200
        headers: Dict[str, str] = {}

        def stream(self, size: int) -> List[bytes]:
            return [b"{}"]

        def close(self) -> None:
            pass

        def release_conn(self) -> None:
            pass

    def request(self, *args: Any, **kwargs: Any) -> "StubPool.Answer":
        return StubPool.Answer()


def leaks(case: Dict[str, Any], error: BaseException) -> bool:
    return "pw" in str(error) or "user:" in str(error)


class AddressesTest(unittest.TestCase):
    def check(self, case: Dict[str, Any], build: Callable[[str], Any], refused: type) -> None:
        if case["ok"]:
            build(case["url"])
            return

        with self.assertRaises(refused, msg=case["name"]) as raised:
            build(case["url"])

        self.assertFalse(leaks(case, raised.exception), case["name"])

    def test_every_address_as_a_base_url(self) -> None:
        for case in cases("addresses"):
            with self.subTest(case["name"]):
                self.check(case, lambda url: OAuth(OAuthConfig(client_id="a", base_url=url)), ConfigurationError)
                self.check(case, lambda url: AsyncOAuth(OAuthConfig(client_id="a", base_url=url)), ConfigurationError)

    def test_every_address_as_an_endpoint(self) -> None:
        for case in cases("addresses"):
            for endpoint in ("authorization_endpoint", "token_endpoint", "registration_endpoint"):
                with self.subTest(f"{case['name']} as {endpoint}"):

                    if case["url"] != "":  # a blank field of the server's document keeps the configured endpoint (test_a_blank_field_of_the_discovery_document_keeps_the_endpoint_you_set)
                        self.check(case, lambda url, name=endpoint: OAuthConfig(client_id="a").with_metadata(OAuthMetadata(**{name: url})), ConfigurationError)

                    self.check(case, lambda url, name=endpoint: OAuthConfig(client_id="a", **{name: url}).with_metadata(OAuthMetadata()), ConfigurationError)
                    self.check(case, lambda url, name=endpoint: OAuth(OAuthConfig(client_id="a", **{name: url})), ConfigurationError)

    def test_an_empty_endpoint_is_refused_and_none_is_not_set(self) -> None:
        for endpoint in ("authorization_endpoint", "token_endpoint", "registration_endpoint"):
            with self.subTest(endpoint):
                with self.assertRaises(ConfigurationError):
                    OAuth(OAuthConfig(client_id="a", **{endpoint: ""}))

                self.assertIsNone(getattr(OAuthConfig(client_id="a"), endpoint))
                OAuth(OAuthConfig(client_id="a", **{endpoint: None})).close()

    def test_every_address_as_the_argument_of_protected_resource_at(self) -> None:
        for case in cases("addresses"):
            with self.subTest(case["name"]):
                helpers = OAuth(OAuthConfig(client_id="a", http_client=StubPool()))
                self.addCleanup(helpers.close)
                self.check(case, lambda url, helpers=helpers: helpers.protected_resource_at(url), InvalidArgumentError)


class TokenAnswersTest(OAuthTestCase):
    def token(self, body: Dict[str, Any]) -> TokenSet:
        return self.oauth(self.serve(reply=json.dumps(body)), client_id="app-1").exchange("c", REDIRECT, "v" * 43)

    def test_every_lifetime(self) -> None:
        for case in cases("lifetimes"):
            with self.subTest(case["name"]):
                body: Dict[str, Any] = {"access_token": "at"}

                if not case.get("absent"):
                    body["expires_in"] = case["expiresIn"]

                before = datetime.now(timezone.utc)
                tokens = self.token(body)
                expect = case["expect"]

                if expect == "none":
                    self.assertIsNone(tokens.expires_at)
                    self.assertFalse(tokens.expired())
                    self.assertFalse(tokens.expired(10 ** 12))
                elif expect == "now":
                    self.assertTrue(tokens.expired())
                else:
                    seconds = CAP if expect == "capped" else expect
                    assert tokens.expires_at is not None
                    self.assertAlmostEqual((tokens.expires_at - before).total_seconds(), seconds, delta=2)
                    self.assertFalse(tokens.expired(0))
                    self.assertTrue(tokens.expired(seconds + 60))

    def test_every_token_answer(self) -> None:
        for case in cases("tokens"):
            with self.subTest(case["name"]):
                if "failure" in case:
                    with self.assertRaises(OAuthError) as raised:
                        self.token(case["body"])

                    self.assertEqual(case["failure"], raised.exception.code)
                    continue

                expect = case["expect"]
                tokens = self.token(case["body"])

                self.assertEqual(expect["accessToken"], tokens.access_token)
                self.assertEqual(expect["tokenType"], tokens.token_type)
                self.assertEqual(expect["refreshToken"] or "", tokens.refresh_token)  # an absent refresh token is "" in Python
                self.assertEqual(expect["scopes"], tokens.scopes)
                self.assertEqual(expect["expires"] == "set", tokens.expires_at is not None)

    def test_every_registration_answer(self) -> None:
        for case in cases("registrations"):
            with self.subTest(case["name"]):
                helpers = self.oauth(self.serve(201, json.dumps(case["body"])))

                if "failure" in case:
                    with self.assertRaises(OAuthError) as raised:
                        helpers.register("App", [REDIRECT])

                    self.assertEqual(case["failure"], raised.exception.code)
                    continue

                client = helpers.register("App", [REDIRECT])

                self.assertEqual(case["expect"]["clientId"], client.client_id)
                self.assertEqual(case["expect"]["clientSecret"] or "", client.client_secret)  # an absent secret is "" in Python

    def test_every_retry_after_on_the_oauth_endpoints_and_the_shared_parser(self) -> None:
        for case in cases("retryAfter"):
            with self.subTest(case["name"]):
                server = self.serve(429, '{"error":"temporarily_unavailable"}', {"Retry-After": case["header"]})

                with self.assertRaises(OAuthError) as raised:
                    self.oauth(server, client_id="app-1").refresh("r1")

                expect = case["expect"]
                shared = _parse_retry_after(case["header"])

                if expect == "none":
                    self.assertIsNone(raised.exception.retry_after)
                    self.assertIsNone(shared)
                else:
                    seconds = CAP if expect == "capped" else expect
                    self.assertEqual(seconds, raised.exception.retry_after)
                    self.assertEqual(seconds, shared)


class ClientMetadataTest(unittest.TestCase):
    def test_every_document(self) -> None:
        for case in cases("clientMetadata"):
            with self.subTest(case["name"]):
                document = ClientMetadataDocument(case["clientId"], case["clientName"], list(case["redirectUris"]))

                if case["ok"]:
                    self.assertEqual(case["clientId"], json.loads(document.to_json())["client_id"], case["name"])
                else:
                    with self.assertRaises(InvalidArgumentError, msg=case["name"]):
                        document.to_json()


class ClientNameLengthTest(unittest.TestCase):
    def test_the_length_counts_utf_8_bytes_like_the_server(self) -> None:
        for name, ok in (("é" * 50, True), ("é" * 51, False), ("a" * 100, True), ("a" * 101, False)):
            with self.subTest(len(name.encode("utf-8"))):
                document = ClientMetadataDocument("https://app.example.test/client.json", name, ["https://app.example.test/cb"])

                if ok:
                    self.assertEqual(name, json.loads(document.to_json())["client_name"])
                else:
                    with self.assertRaises(InvalidArgumentError):
                        document.to_json()


class ManifestTest(unittest.TestCase):
    """Every name the manifest lists for Python exists in the public API."""

    API = VECTORS["api"]

    def python(self, entry: Optional[Dict[str, Optional[str]]]) -> Optional[str]:
        return None if entry is None else entry["python"]

    def holders(self) -> List[Any]:
        return [traderspost, OAuth, AsyncOAuth, OAuthConfig, ClientMetadataDocument, Scope, TokenSet]

    def test_the_operations_exist(self) -> None:
        for key, names in self.API["operations"].items():
            name = self.python(names)

            if name is None:
                continue

            with self.subTest(key):
                found = [holder for holder in self.holders() if hasattr(holder, name)]
                self.assertTrue(found, f"{key}: {name} is not in the public API")

                if key not in ("construct", "newCodeVerifier", "codeChallenge", "parseCallback", "resourceMetadataUrl", "defaultScopes"):
                    self.assertTrue(callable(getattr(found[0], name)))

    def test_the_types_exist_in_the_package(self) -> None:
        for key, names in self.API["types"].items():
            name = self.python(names)

            if name is not None:
                with self.subTest(key):
                    self.assertTrue(hasattr(traderspost, name), f"{key}: {name}")
                    self.assertIn(name, traderspost.__all__)

    def test_the_error_codes_are_the_values_of_the_members(self) -> None:
        self.assertEqual(self.API["errorCodes"], [code for code in self.API["errorCodeNames"]])

        for code, names in self.API["errorCodeNames"].items():
            with self.subTest(code):
                self.assertEqual(code, getattr(OAuthError, self.python(names)))
                self.assertEqual(code, OAuthError(code).code)

    def test_the_fields_exist(self) -> None:
        error = OAuthError("bad_response", "d", status=1, retry_after=1.0, challenge="c")

        for key, names in self.API["errorFields"].items():
            with self.subTest(f"error {key}"):
                self.assertTrue(hasattr(error, self.python(names)))

        for table, cls in (("tokenSetFields", TokenSet), ("authorizationRequestFields", traderspost.AuthorizationRequest), ("registeredClientFields", traderspost.RegisteredClient)):
            fields = {field.name for field in dataclasses.fields(cls)}

            for key, names in self.API[table].items():
                with self.subTest(f"{table} {key}"):
                    self.assertIn(self.python(names), fields)

    def test_the_scopes_have_their_names_and_values(self) -> None:
        for value, names in self.API["scopes"].items():
            name = self.python(names)

            with self.subTest(value):
                if value == "defaults":
                    self.assertEqual(VECTORS["defaultScopes"], [scope.value for scope in getattr(Scope, name)()])
                else:
                    self.assertEqual(value, getattr(Scope, name).value)

        self.assertEqual({v for v in self.API["scopes"] if v != "defaults"}, {scope.value for scope in Scope})


if __name__ == "__main__":
    unittest.main()
