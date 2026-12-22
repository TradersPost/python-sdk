"""Contract tests of the OAuth helpers against the shared mock of the API (`contract/server.js`): set CONTRACT_BASE_URL, or they are skipped."""

import json
import os
import unittest
import urllib.request
from typing import Any, List
from urllib.parse import parse_qsl, quote, urlsplit

from traderspost import AsyncOAuth, ClientAuthMethod, OAuth, OAuthConfig, OAuthError, Scope, code_challenge, new_code_verifier, parse_callback

BASE_URL = os.environ.get("CONTRACT_BASE_URL", "").rstrip("/")
REDIRECT = "https://app.example/cb"


def mock(path: str) -> Any:
    with urllib.request.urlopen(BASE_URL + path) as response:
        return json.load(response)


def bodies_to(path: str) -> List[str]:
    return [request["body"] for request in mock("/__requests") if request["path"] == path]


@unittest.skipUnless(BASE_URL, "CONTRACT_BASE_URL is not set: start `node contract/server.js` and set it to run the contract tests")
class OAuthContractTest(unittest.TestCase):
    def setUp(self) -> None:
        mock("/__reset")

    def oauth(self, **config: Any) -> OAuth:
        helpers = OAuth(OAuthConfig(base_url=BASE_URL, **config))
        self.addCleanup(helpers.close)

        return helpers

    def test_signing_in_from_the_authorization_request_to_a_refreshed_token(self) -> None:
        meta = self.oauth(client_id="contract-public").discover()

        self.assertTrue(meta.authorization_response_iss_parameter_supported)
        self.assertTrue(meta.token_endpoint.endswith("/oauth/token"))

        helpers = OAuth(OAuthConfig(base_url=BASE_URL, client_id="contract-public").with_metadata(meta))
        request = helpers.new_authorization_request(REDIRECT, Scope.defaults())

        self.assertTrue(request.url.startswith(meta.authorization_endpoint + "?"), request.url)

        code = parse_callback(f"{REDIRECT}?code=contract-code&state={quote(request.state)}&iss={quote(meta.issuer, safe='')}", request.state, meta.issuer)
        tokens = helpers.exchange(code, REDIRECT, request.code_verifier)

        self.assertEqual(("contract-access-1", "contract-refresh"), (tokens.access_token, tokens.refresh_token))
        self.assertFalse(tokens.expired())
        sent = dict(parse_qsl(bodies_to("/oauth/token")[0]))
        challenge = dict(parse_qsl(urlsplit(request.url).query))["code_challenge"]
        self.assertEqual(request.code_verifier, sent["code_verifier"])
        self.assertEqual(challenge, code_challenge(sent["code_verifier"]))

        renewed = helpers.refresh(tokens.refresh_token, [Scope.READ_ACCOUNT])

        self.assertEqual(("contract-access-2", "contract-refresh-2", 1), (renewed.access_token, renewed.refresh_token, len(renewed.scopes)))

    def test_a_confidential_app_proves_itself_as_post_or_basic_and_a_wrong_secret_is_refused(self) -> None:
        for method in (ClientAuthMethod.CLIENT_SECRET_POST, ClientAuthMethod.CLIENT_SECRET_BASIC):
            with self.subTest(method=method.value):
                self.oauth(client_id="contract-confidential", client_secret="contract-secret", client_auth=method).refresh("contract-refresh")

                with self.assertRaises(OAuthError) as raised:
                    self.oauth(client_id="contract-confidential", client_secret="wrong", client_auth=method).refresh("contract-refresh")

                self.assertEqual(("invalid_client", 401), (raised.exception.code, raised.exception.status))
                self.assertEqual(method is ClientAuthMethod.CLIENT_SECRET_BASIC, raised.exception.challenge.startswith("Basic"), raised.exception.challenge)

    def test_the_errors_of_the_token_endpoint_are_oauth_errors(self) -> None:
        helpers = self.oauth(client_id="contract-public")
        verifier = new_code_verifier()
        cases = {
            "a used code": (lambda: helpers.exchange("contract-used-code", REDIRECT, verifier), "invalid_grant"),
            "a revoked refresh token": (lambda: helpers.refresh("contract-revoked"), "invalid_grant"),
            "a scope the grant never had": (lambda: helpers.refresh("contract-refresh", ["read:everything"]), "invalid_scope"),
            "another resource": (lambda: helpers.refresh("contract-refresh", resource="https://other.example/"), "invalid_target"),
        }

        for name, (call, code) in cases.items():
            with self.subTest(name), self.assertRaises(OAuthError) as raised:
                call()

            self.assertEqual((code, 400), (raised.exception.code, raised.exception.status))

        with self.assertRaises(OAuthError) as raised:
            self.oauth(client_id="contract-limited").refresh("contract-refresh")

        self.assertEqual(("temporarily_unavailable", 429, 1.0), (raised.exception.code, raised.exception.status, raised.exception.retry_after))

    def test_the_refresh_token_rotates_and_an_old_one_revokes_the_chain(self) -> None:
        helpers = self.oauth(client_id="contract-public")
        chain = "contract-rot-python"

        first = helpers.refresh(f"{chain}.0")

        self.assertEqual(f"{chain}.1", first.refresh_token)
        self.assertEqual(f"{chain}.2", helpers.refresh(first.refresh_token).refresh_token)

        for token in (f"{chain}.0", f"{chain}.2"):
            with self.subTest(token), self.assertRaises(OAuthError) as raised:
                helpers.refresh(token)

            self.assertEqual(("invalid_grant", 400), (raised.exception.code, raised.exception.status))

    def test_registering_an_app_and_reading_the_protected_resource(self) -> None:
        helpers = self.oauth()
        public = helpers.register("My app", [REDIRECT])

        self.assertEqual(("contract-public", ""), (public.client_id, public.client_secret))
        self.assertEqual("contract-secret", helpers.register(None, [REDIRECT], "client_secret_post").client_secret)

        with self.assertRaises(OAuthError) as raised:
            helpers.register(None, ["https://a.example/cb"] * 21)

        self.assertEqual("invalid_redirect_uri", raised.exception.code)
        self.assertEqual(1, len(helpers.protected_resource().authorization_servers))


@unittest.skipUnless(BASE_URL, "CONTRACT_BASE_URL is not set: start `node contract/server.js` and set it to run the contract tests")
class AsyncOAuthContractTest(unittest.IsolatedAsyncioTestCase):
    async def test_the_async_helpers_sign_in_and_refresh(self) -> None:
        mock("/__reset")

        async with AsyncOAuth(OAuthConfig(base_url=BASE_URL, client_id="contract-public")) as helpers:
            meta = await helpers.discover()
            request = AsyncOAuth(OAuthConfig(base_url=BASE_URL, client_id="contract-public").with_metadata(meta)).new_authorization_request(REDIRECT)
            code = parse_callback(f"{REDIRECT}?code=contract-code&state={quote(request.state)}&iss={quote(meta.issuer, safe='')}", request.state, meta.issuer)
            tokens = await helpers.exchange(code, REDIRECT, request.code_verifier)
            self.assertEqual("contract-access-1", tokens.access_token)
            self.assertEqual("contract-access-2", (await helpers.refresh(tokens.refresh_token)).access_token)

            with self.assertRaises(OAuthError) as raised:
                await helpers.exchange("contract-used-code", REDIRECT, new_code_verifier())

            self.assertEqual("invalid_grant", raised.exception.code)


if __name__ == "__main__":
    unittest.main()
