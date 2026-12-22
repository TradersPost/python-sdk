"""Signs a person in with OAuth (authorization code + PKCE) and renews the token. Nothing is sent to a real server: the credentials are
fake and the token endpoint is a stand-in. Use `AsyncOAuth` the same way in an asyncio app."""

import json
import threading
from typing import Any, Iterator, Optional
from urllib.parse import quote

from traderspost import APIConnectionError, APITimeoutError, Client, OAuth, OAuthConfig, OAuthError, Scope, parse_callback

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
    #    session. It renews the token when it is (nearly) expired; store the new refresh token, since it changes at each renewal. The
    #    margin is 2 hours here only so that the fake 1 hour token takes this path; in your app use a minute or two.
    renewing = threading.Lock()  # one renewal at a time: sending a spent refresh token again revokes the grant
    unsent: Optional[str] = tokens.refresh_token  # the refresh token that was never sent

    def access_token() -> str:
        global tokens, unsent

        with renewing:
            if tokens.expired(7200):
                if unsent is None:
                    raise RuntimeError("Sign in again: there is no refresh token that is safe to send.")

                spent, unsent = unsent, None  # never sent twice, whatever becomes of the refresh
                tokens = oauth.refresh(spent)  # in memory first
                unsent = tokens.refresh_token  # then store all of it here
                print("Renewed, with", ", ".join(tokens.scopes))

            return tokens.access_token

    client = Client(token_provider=access_token, base_url="https://api.example.test")
    print("Signed in with", ", ".join(tokens.scopes), "for", type(client).__name__)

    access_token()  # what the client calls; called once by hand so that this program renews
except OAuthError as error:  # the person said no (access_denied), a wrong state, a refused code or refresh token
    print(error.code, error.description, error.status)
    raise
except (APIConnectionError, APITimeoutError) as error:  # no answer from the server
    print(error)
    raise
