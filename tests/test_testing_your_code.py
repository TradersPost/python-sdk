"""The two ways the README shows to test code that uses the client without a network."""
import json
import unittest
from unittest.mock import MagicMock, create_autospec

from traderspost import Client


def count_enabled(client: Client) -> int:
    return sum(1 for _ in client.strategies.list_all(enabled=True))


class TestingYourCodeTest(unittest.TestCase):
    def test_with_a_double_of_the_client(self) -> None:
        client = create_autospec(Client, instance=True)
        client.strategies.list_all.return_value = iter(["momentum", "mean-reversion"])

        self.assertEqual(2, count_enabled(client))
        client.strategies.list_all.assert_called_once_with(enabled=True)

    def test_with_an_http_client_that_answers(self) -> None:
        page = {"data": [], "pagination": {"limit": 100, "has_more": False, "next_cursor": None}}
        pool = MagicMock()
        pool.request.return_value = MagicMock(status=200, reason="OK", headers={}, data=json.dumps(page).encode())

        self.assertEqual(0, count_enabled(Client("test-token", http_client=pool)))
        self.assertEqual(("GET", "https://api.traderspost.io/v1/strategies?enabled=true"), pool.request.call_args.args[:2])

    def test_the_resources_have_classes_to_spec_against(self) -> None:
        from traderspost.resources import Strategies

        strategies = create_autospec(Strategies, instance=True)
        strategies.preview_enable.return_value = "preview"

        self.assertEqual("preview", strategies.preview_enable("id"))


if __name__ == "__main__":
    unittest.main()
