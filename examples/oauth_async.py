"""Renews an OAuth token from an asyncio program, given the tokens of a sign in (see `oauth.py`). Nothing is sent to a real server: the
credentials are fake and the token endpoint is a stand-in."""

import asyncio
from dataclasses import replace
from datetime import datetime, timedelta, timezone
from typing import Optional, Set

import httpx

from traderspost import APIConnectionError, APITimeoutError, AsyncClient, AsyncOAuth, OAuthConfig, OAuthError, TokenSet


def token_endpoint(request: httpx.Request) -> httpx.Response:
    """A stand-in for the token endpoint, so this program sends nothing. Leave `http_client` out in your app."""
    return httpx.Response(200, json={"access_token": "example-access-token-2", "token_type": "Bearer", "expires_in": 3600, "refresh_token": "example-refresh-token-2"})


class Store:
    """Stands for your encrypted store of the tokens, which every process that uses them shares."""

    def __init__(self, tokens: TokenSet) -> None:
        self.tokens = tokens

    def load(self) -> TokenSet:
        return self.tokens

    def save(self, tokens: TokenSet) -> None:
        self.tokens = tokens


class Tokens:
    def __init__(self, oauth: AsyncOAuth, store: Store, tokens: TokenSet) -> None:
        self.oauth = oauth
        self.store = store
        self.tokens = tokens
        self.sent: Set[str] = set()  # the refresh tokens this process has sent
        self.unsaved: Optional[TokenSet] = None  # renewed here, but the store did not take them
        self.renewing: Optional["asyncio.Task[None]"] = None

    async def access_token(self) -> str:
        """The `token_provider`: every call that finds the token expired waits for the one renewal."""
        if self.tokens.expired(60):
            if self.renewing is None or self.renewing.done():
                self.renewing = asyncio.create_task(self.renew())

            await asyncio.shield(self.renewing)  # a caller that is cancelled leaves the renewal running

        return self.tokens.access_token

    async def renew(self) -> None:
        # Processes that share the store take a lock they all share here (a database row lock, say), and hold it to the end.
        saved = self.store.load()  # read again under the lock: another process may have renewed already

        if self.unsaved is not None and not saved.refresh_token:
            saved = self.unsaved

        if saved.access_token != self.tokens.access_token and not saved.expired(60):
            self.tokens = saved

            return

        if not saved.refresh_token or saved.refresh_token in self.sent:
            raise RuntimeError("Sign in again: there is no refresh token that is safe to send.")

        self.sent.add(saved.refresh_token)
        self.store.save(replace(saved, refresh_token=""))  # sending a spent one revokes the grant for every process

        try:
            self.tokens = await self.oauth.refresh(saved.refresh_token)
        except BaseException:
            self.store.save(saved)  # put back: another process, or a restart, may try it once
            raise

        try:
            self.store.save(self.tokens)
            self.unsaved = None
        except Exception as error:  # this process now holds the only copy
            print("The new tokens are not stored:", error)
            self.unsaved = self.tokens

    async def close(self) -> None:
        """Call this before the program ends: `asyncio.run` cancels what is still running, and a renewal cut off after it was sent
        leaves you without a refresh token."""
        if self.renewing is None:
            return

        await asyncio.wait({self.renewing})  # does not cancel it

        error = None if self.renewing.cancelled() else self.renewing.exception()

        if self.renewing.cancelled() or isinstance(error, (OAuthError, APIConnectionError, APITimeoutError)):
            print("The last renewal did not finish, so sign in again:", error)
        elif error is not None:
            raise error


async def main() -> None:
    async with httpx.AsyncClient(transport=httpx.MockTransport(token_endpoint)) as fake:
        async with AsyncOAuth(OAuthConfig(client_id="example-app", http_client=fake)) as oauth:
            expired = TokenSet(access_token="example-access-token-1", refresh_token="example-refresh-token-1", expires_at=datetime.now(timezone.utc) - timedelta(minutes=1))
            tokens = Tokens(oauth, Store(expired), expired)

            try:
                async with AsyncClient(token_provider=tokens.access_token, base_url="https://api.example.test"):
                    print("Renewed to", "a new token" if await tokens.access_token() != expired.access_token else "the same token")
            finally:
                await tokens.close()


if __name__ == "__main__":
    asyncio.run(main())
