"""Contract tests: the generated client and the Client facade against the shared mock of the API (`contract/server.js`).

They need the mock: set CONTRACT_BASE_URL (CI sets http://127.0.0.1:8089); without it they are skipped.
"""
import json
import os
import unittest
import urllib.request
from uuid import UUID

from traderspost import Client, ProblemError
from traderspost._generated import ApiClient, Configuration
from traderspost._generated.api.account_api import AccountApi
from traderspost._generated.api.strategies_api import StrategiesApi
from traderspost._generated.exceptions import UnauthorizedException
from traderspost._generated.models.strategies_enable_previewed import StrategiesEnablePreviewed

BASE_URL = os.environ.get("CONTRACT_BASE_URL", "").rstrip("/")
TOKEN = "contract-test-token"
STRATEGY_ID = UUID("5b1f0a3e-6c2d-4e8a-9b7f-1d2c3e4f5a6b")  # the generated client types the id as a UUID
KEY = "key-123"


def mock(path):
    with urllib.request.urlopen(BASE_URL + path) as response:
        return json.load(response)


@unittest.skipUnless(BASE_URL, "CONTRACT_BASE_URL is not set: start `node contract/server.js` and set it to run the contract tests")
class ContractTest(unittest.TestCase):
    def setUp(self):
        mock("/__reset")

    def generated(self, token):
        return ApiClient(Configuration(host=BASE_URL, access_token=token))

    def test_generated_account_get_sends_the_bearer_token_and_parses_the_account(self):
        account = AccountApi(self.generated(TOKEN)).account_get()

        self.assertEqual("9a4c2e17-3d58-4b60-a1f9-7c0e5d8b3a26", account.id)
        self.assertEqual("Wage Capital", account.name)
        self.assertTrue(account.is_active)
        self.assertEqual("America/New_York", account.timezone)
        seen = mock("/__requests")
        self.assertEqual(["GET"], [r["method"] for r in seen])
        self.assertEqual("/v1/account", seen[0]["path"])
        self.assertEqual("Bearer " + TOKEN, seen[0]["headers"]["authorization"])

    def test_generated_account_get_with_a_wrong_token_raises_unauthorized(self):
        with self.assertRaises(UnauthorizedException) as raised:
            AccountApi(self.generated("wrong-token")).account_get()

        self.assertEqual(401, raised.exception.status)
        self.assertEqual("invalid_token", json.loads(raised.exception.body)["code"])

    def test_generated_strategies_enable_passes_the_idempotency_key(self):
        outcome = StrategiesApi(self.generated(TOKEN)).strategies_enable(STRATEGY_ID, idempotency_key=KEY)

        self.assertTrue(outcome.actual_instance.result.enabled)
        self.assertTrue(outcome.actual_instance.result.changed)
        seen = mock("/__requests")
        self.assertEqual(1, len(seen))
        self.assertEqual("POST", seen[0]["method"])
        self.assertEqual("/v1/strategies/%s/enable" % STRATEGY_ID, seen[0]["path"])
        self.assertEqual(KEY, seen[0]["headers"]["idempotency-key"])
        self.assertEqual("Bearer " + TOKEN, seen[0]["headers"]["authorization"])

    def test_generated_strategies_enable_dry_run_answers_the_previewed_branch(self):
        outcome = StrategiesApi(self.generated(TOKEN)).strategies_enable(STRATEGY_ID, dry_run=True)

        previewed = outcome.actual_instance
        self.assertIsInstance(previewed, StrategiesEnablePreviewed)
        self.assertTrue(previewed.dry_run)
        self.assertIsNone(previewed.result)
        self.assertEqual(1, len(previewed.preview.would_change))
        self.assertEqual("b80bb774-0288-4fda-81f2-01890375a60c", str(previewed.preview.would_change[0].id))
        self.assertEqual("Momentum", previewed.preview.would_change[0].name)
        seen = mock("/__requests")
        self.assertEqual(["/v1/strategies/%s/enable" % STRATEGY_ID], [r["path"] for r in seen])
        self.assertEqual("POST", seen[0]["method"])
        self.assertEqual({"dry_run": "true"}, seen[0]["query"])

    def test_facade_account_get(self):
        account = Client(token=TOKEN, base_url=BASE_URL).account.get()

        self.assertEqual("Wage Capital", account.name)
        self.assertTrue(account.is_active)

    def test_facade_identifies_itself_with_the_traderspost_python_user_agent(self):
        Client(token=TOKEN, base_url=BASE_URL).account.get()

        seen = mock("/__requests")
        self.assertTrue(seen[0]["headers"]["user-agent"].startswith("traderspost-python/0.1.0"), seen[0]["headers"]["user-agent"])

    def test_facade_account_get_with_a_wrong_token_raises_a_problem(self):
        with self.assertRaises(ProblemError) as raised:
            Client(token="wrong-token", base_url=BASE_URL).account.get()

        self.assertEqual(401, raised.exception.status)
        self.assertEqual("invalid_token", raised.exception.code)

    def test_facade_strategies_enable_passes_the_idempotency_key(self):
        outcome = Client(token=TOKEN, base_url=BASE_URL).strategies.enable(STRATEGY_ID, idempotency_key=KEY)

        self.assertTrue(outcome.actual_instance.result.changed)
        seen = mock("/__requests")
        self.assertEqual(["/v1/strategies/%s/enable" % STRATEGY_ID], [r["path"] for r in seen])
        self.assertEqual(KEY, seen[0]["headers"]["idempotency-key"])


if __name__ == "__main__":
    unittest.main()
