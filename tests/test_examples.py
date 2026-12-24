"""The token examples, run as a program would copy them: what becomes of a shared refresh token when something fails."""

import contextlib
import importlib.util
import io
import os
import unittest
from datetime import datetime, timedelta, timezone
from types import ModuleType
from typing import Any, List

from traderspost import APIConnectionError, TokenSet

HTTPX = importlib.util.find_spec("httpx") is not None
EXAMPLES = os.path.join(os.path.dirname(__file__), "..", "examples")


def example(name: str) -> ModuleType:
    spec = importlib.util.spec_from_file_location(f"example_{name}", os.path.join(EXAMPLES, f"{name}.py"))
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)

    return module


def expired(number: int, refresh: str) -> TokenSet:
    return TokenSet(access_token=f"access-{number}", refresh_token=refresh, expires_at=datetime.now(timezone.utc) - timedelta(minutes=1))


class Endpoint:
    """Answers each refresh with the next pair of tokens, or fails, and keeps what it was sent."""

    def __init__(self) -> None:
        self.sent: List[str] = []
        self.down = False

    def refresh(self, refresh_token: str) -> TokenSet:
        self.sent.append(refresh_token)

        if self.down:
            raise APIConnectionError("down")

        return TokenSet(access_token=f"access-{len(self.sent) + 1}", refresh_token=f"refresh-{len(self.sent) + 1}", expires_at=datetime.now(timezone.utc) + timedelta(hours=1))


class AsyncEndpoint(Endpoint):
    async def refresh(self, refresh_token: str) -> TokenSet:  # type: ignore[override]
        return Endpoint.refresh(self, refresh_token)


def failing_to_save_new_tokens(store: Any) -> Any:
    """The store takes the write that removes the refresh token, then fails for the new tokens."""
    save = store.save

    def fail(tokens: TokenSet) -> None:
        if tokens.refresh_token:
            raise OSError("disk full")

        save(tokens)

    return fail


class SyncExampleTest(unittest.TestCase):
    def setUp(self) -> None:
        self.module = example("oauth")
        self.store = self.module.Store(expired(1, "refresh-1"))
        self.endpoint = Endpoint()

    def provider(self) -> Any:
        return self.module.renewing_provider(self.endpoint, self.store, self.store.load())

    def test_the_token_is_not_in_the_store_while_it_is_sent_and_is_put_back_when_that_fails(self) -> None:
        seen: List[str] = []
        refresh = self.endpoint.refresh

        def watching(token: str) -> TokenSet:
            seen.append(self.store.load().refresh_token)

            return refresh(token)

        self.endpoint.refresh = watching  # type: ignore[method-assign]
        self.endpoint.down = True
        first, other = self.provider(), self.provider()

        with self.assertRaises(APIConnectionError):
            first()

        self.assertEqual(([""], "refresh-1"), (seen, self.store.load().refresh_token))

        with self.assertRaises(RuntimeError):  # this process never sends it again
            first()

        with self.assertRaises(APIConnectionError):  # another may try it once
            other()

        self.assertEqual(["refresh-1", "refresh-1"], self.endpoint.sent)

    def test_a_process_whose_save_failed_keeps_working_and_another_is_asked_to_sign_in(self) -> None:
        first, other = self.provider(), self.provider()
        self.store.save = failing_to_save_new_tokens(self.store)

        with contextlib.redirect_stdout(io.StringIO()):
            self.assertEqual("access-2", first())

        with self.assertRaises(RuntimeError):
            other()

        self.assertEqual("access-2", first())
        self.assertEqual(["refresh-1"], self.endpoint.sent)


@unittest.skipUnless(HTTPX, "httpx is not installed: pip install 'traderspost[async]'")
class AsyncExampleTest(unittest.IsolatedAsyncioTestCase):
    def setUp(self) -> None:
        self.module = example("oauth_async")
        self.store = self.module.Store(expired(1, "refresh-1"))
        self.endpoint = AsyncEndpoint()

    def tokens(self) -> Any:
        return self.module.Tokens(self.endpoint, self.store, self.store.load())

    async def test_a_failed_refresh_puts_the_token_back_and_this_process_never_sends_it_again(self) -> None:
        self.endpoint.down = True
        first, other = self.tokens(), self.tokens()

        with self.assertRaises(APIConnectionError):
            await first.access_token()

        self.assertEqual("refresh-1", self.store.load().refresh_token)

        with self.assertRaises(RuntimeError):
            await first.access_token()

        with self.assertRaises(APIConnectionError):
            await other.access_token()

        self.assertEqual(["refresh-1", "refresh-1"], self.endpoint.sent)

    async def test_a_process_whose_save_failed_keeps_working_and_another_is_asked_to_sign_in(self) -> None:
        first, other = self.tokens(), self.tokens()
        self.store.save = failing_to_save_new_tokens(self.store)

        with contextlib.redirect_stdout(io.StringIO()):
            self.assertEqual("access-2", await first.access_token())

        with self.assertRaises(RuntimeError):
            await other.access_token()

        self.assertEqual("access-2", await first.access_token())
        await first.close()
        self.assertEqual(["refresh-1"], self.endpoint.sent)


if __name__ == "__main__":
    unittest.main()
