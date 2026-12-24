"""Signs a person in with OAuth (authorization code + PKCE) and renews the token. Nothing is sent to a real server: the credentials are
fake and the token endpoint is a stand-in. For an asyncio app see `oauth_async.py`."""

import json
import threading
from dataclasses import replace
from typing import Any, Callable, Iterator, Optional, Set
from urllib.parse import quote

from traderspost import APIConnectionError, APITimeoutError, Client, OAuth, OAuthConfig, OAuthError, Scope, TokenSet, parse_callback

ISSUER = "https://api.traderspost.io"  # the `issuer` of oauth.discover(); read it once and keep it
REDIRECT_URI = "https://app.example/callback"


class FakeAnswer:
    status = 200
    headers = {"Content-Type": "application/json"}

    def __init__(self, count: int) -> None:
        self._body = json.dumps(
            {
                "access_token": f"example-access-token-{count}",
                "token_type": "Bearer",
                "expires_in": 3600,
                "refresh_token": f"example-refresh-token-{count}",
                "scope": "read:account read:trading",
            }
        ).encode()

    def stream(self, size: int) -> Iterator[bytes]:
        yield self._body

    def close(self) -> None:
        pass

    def release_conn(self) -> None:
        pass


class FakeServer:
    """A stand-in for the token endpoint, so this program sends nothing. Leave `http_client` out in your app."""

    def __init__(self) -> None:
        self.count = 0

    def request(self, method: str, url: str, **options: Any) -> FakeAnswer:
        self.count += 1

        return FakeAnswer(self.count)


class Store:
    """Stands for your encrypted store of the tokens, which every process that uses them shares."""

    def __init__(self, tokens: TokenSet) -> None:
        self.lock = threading.Lock()  # in several processes, a lock that holds across them (a file or database lock)
        self.tokens = tokens

    def load(self) -> TokenSet:
        return self.tokens

    def save(self, tokens: TokenSet) -> None:
        self.tokens = tokens


def renewing_provider(oauth: OAuth, store: Store, tokens: TokenSet, margin: float = 60) -> Callable[[], str]:
    """A `token_provider` that renews the token when it is (nearly) expired. A refresh token works once, and sending a spent one
    revokes the grant for every process, so it is out of the store while it is sent, and this process sends it once."""
    sent: Set[str] = set()
    unsaved: Optional[TokenSet] = None  # renewed here, but the store did not take them

    def access_token() -> str:
        nonlocal tokens, unsaved

        with store.lock:
            if tokens.expired(margin):
                saved = store.load()  # read again under the lock: another process may have renewed already

                if unsaved is not None and not saved.refresh_token:
                    saved = unsaved

                if saved.access_token != tokens.access_token and not saved.expired(margin):
                    tokens = saved
                else:
                    if not saved.refresh_token or saved.refresh_token in sent:
                        raise RuntimeError("Sign in again: there is no refresh token that is safe to send.")

                    sent.add(saved.refresh_token)
                    store.save(replace(saved, refresh_token=""))

                    try:
                        tokens = oauth.refresh(saved.refresh_token)
                    except BaseException:
                        store.save(saved)  # put back: another process, or a restart, may try it once
                        raise

                    try:
                        store.save(tokens)
                        unsaved = None
                    except Exception as error:  # this process now holds the only copy
                        print("The new tokens are not stored:", error)
                        unsaved = tokens

                    print("Renewed, with", ", ".join(tokens.scopes))

            return tokens.access_token

    return access_token


def main() -> None:
    # 1. Make the helpers with your app (a client id you registered). They need no token and no client. A confidential app adds client_secret=...
    oauth = OAuth(OAuthConfig(client_id="example-app", http_client=FakeServer()))

    # 2. Build the authorization request: keep `state` and `code_verifier` on your server, in the person's session, and send them to `url`.
    request = oauth.new_authorization_request(REDIRECT_URI, Scope.defaults())
    print("Send the person to", request.url.split("?")[0])

    # 3. The person approves, and the server sends them back to your redirect address. Here is that address, made up.
    callback_url = f"{REDIRECT_URI}?code=example-code&state={quote(request.state)}&iss={quote(ISSUER, safe='')}"

    try:
        # 4. Read the redirect: the code comes back only for your state and the server you asked.
        code = parse_callback(callback_url, request.state, ISSUER)

        # 5. Trade the code (it works once) for tokens.
        tokens = oauth.exchange(code, REDIRECT_URI, request.code_verifier)

        # 6. Give the client a function that returns the current access token: it is called before every request and every streaming
        #    session. The margin is 2 hours here only so that the fake 1 hour token takes the renewal; in your app leave it out.
        store = Store(tokens)
        access_token = renewing_provider(oauth, store, tokens, margin=7200)

        client = Client(token_provider=access_token, base_url="https://api.example.test")
        print("Signed in with", ", ".join(tokens.scopes), "for", type(client).__name__)

        access_token()  # what the client calls; called once by hand so that this program renews

        with store.lock:  # before the program ends, wait for a renewal another thread (a stream's, say) may be running
            pass
    except OAuthError as error:  # the person said no (access_denied), a wrong state, a refused code or refresh token
        print(error.code, error.description, error.status)
        raise
    except (APIConnectionError, APITimeoutError) as error:  # no answer from the server
        print(error)
        raise


if __name__ == "__main__":
    main()
