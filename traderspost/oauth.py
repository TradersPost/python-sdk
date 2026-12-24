"""OAuth sign-in for an app that acts for other people: the authorization-code flow with PKCE (OAuth 2.1), without a token and without a
:class:`~traderspost.Client`. Pass the access token it returns to ``Client(token)``.

::

    oauth = OAuth(OAuthConfig(client_id="my-app"))
    request = oauth.new_authorization_request("https://app.example/cb", Scope.defaults())
    # keep request.state and request.code_verifier in the user's session, send the person to request.url ...
    code = parse_callback(callback_url, request.state, issuer)  # issuer: the ``issuer`` of ``oauth.discover()``
    tokens = oauth.exchange(code, "https://app.example/cb", request.code_verifier)
    client = Client(tokens.access_token)

    # later, before ``tokens.expired(60)`` says so:
    tokens = oauth.refresh(tokens.refresh_token)  # the refresh token rotates: store the new one

:class:`OAuth` is synchronous (``urllib3``), :class:`AsyncOAuth` is the same for ``asyncio`` (``httpx``, ``pip install "traderspost[async]"``).
The requests carry no bearer token and follow **no redirect** (a token request holds a secret and is never repeated elsewhere); a failure to
reach the server is an :class:`~traderspost.APIConnectionError` or :class:`~traderspost.APITimeoutError`, not an :class:`OAuthError`.
"""

from __future__ import annotations

import asyncio
import base64
import dataclasses
import hashlib
import hmac
import json
import math
import re
import secrets
import time
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from enum import Enum
from types import TracebackType
from typing import Any, Dict, List, Mapping, Optional, Sequence, Tuple, Union
from urllib.parse import parse_qsl, quote_plus, unquote, urlencode, urlsplit

import urllib3
from urllib3.exceptions import DecodeError

from traderspost._deadline import bounded, until
from traderspost._guard import names
from traderspost._options import Timeout, _parse_retry_after, _seconds
from traderspost.client import (
    DEFAULT_BASE_URL,
    DEFAULT_TIMEOUT,
    VERSION,
    _connection_error,
    _DeadlineExceeded,
    _httpx_timeout,
    _drop_identity,
    _read_chunks,
    _timed_out,
    _total_seconds,
    _TRANSPORT_ERRORS,
    _trust,
)
try:
    import httpx
except ImportError:  # the async extra is not installed: only AsyncOAuth needs it
    httpx = None  # type: ignore[assignment]

from traderspost.exceptions import APITimeoutError, ConfigurationError, InvalidArgumentError, TradersPostError

__all__ = [
    "AsyncOAuth",
    "AuthorizationRequest",
    "ClientAuthMethod",
    "ClientMetadataDocument",
    "DEFAULT_AUTHORIZATION_URL",
    "OAuth",
    "OAuthConfig",
    "OAuthError",
    "OAuthMetadata",
    "ProtectedResourceMetadata",
    "RegisteredClient",
    "Scope",
    "TokenSet",
    "code_challenge",
    "new_code_verifier",
    "parse_callback",
    "resource_metadata_url",
]

DEFAULT_AUTHORIZATION_URL = "https://app.traderspost.io/oauth/authorize"
_BODY_LIMIT = 1 << 20  # an OAuth endpoint's answer is small: a larger one is not one of theirs
_MAX_SECONDS = 315360000  # ten years: the most an ``expires_in`` counts for
_LOOPBACK = ("localhost", "127.0.0.1", "::1")
_MAX_TIMEOUT = 3600.0  # an hour: the most one OAuth request may be given
_UNSAFE_ADDRESS = re.compile(r"[\x00-\x20\x7f\\]")  # whitespace, control characters and a backslash: parsers read an address with them differently
_MAX_CLIENT_ID_LENGTH = 100
_MAX_CLIENT_NAME_LENGTH = 100
_MAX_REDIRECT_URI_LENGTH = 2048
_BROWSER_SCHEMES = ("javascript", "vbscript", "data", "blob", "file", "filesystem", "about", "ftp", "ws", "wss")
_VERIFIER = re.compile(r"^[A-Za-z0-9\-._~]{43,128}$")
_RESOURCE_METADATA = re.compile(r'resource_metadata="([^"]+)"', re.IGNORECASE)


class Scope(str, Enum):
    """A permission an OAuth app asks for and a token carries. A token acts for one account and only within its scopes."""

    READ_ACCOUNT = "read:account"
    READ_TRADING = "read:trading"
    WRITE_CONFIG = "write:config"
    WRITE_TRADING_PAPER = "write:trading:paper"
    WRITE_TRADING_LIVE = "write:trading:live"
    STREAM_MARKET = "stream:market"
    STREAM_TRADING = "stream:trading"

    def __str__(self) -> str:
        return self.value

    @classmethod
    def defaults(cls) -> List["Scope"]:
        """The scopes to ask for when the app has no reason to ask for more: everything except trading with real money, which an app asks for
        on purpose with ``Scope.WRITE_TRADING_LIVE``."""
        return [cls.READ_ACCOUNT, cls.READ_TRADING, cls.WRITE_CONFIG, cls.WRITE_TRADING_PAPER, cls.STREAM_MARKET, cls.STREAM_TRADING]


def _join_scopes(scopes: Union[str, Sequence[Union[Scope, str]]]) -> str:
    return " ".join(scope.value if isinstance(scope, Scope) else scope for scope in names(scopes, "scopes") or ())


class ClientAuthMethod(str, Enum):
    """How a confidential app proves itself at the token endpoint."""

    NONE = "none"  # a public app: it sends only its client id and relies on PKCE
    CLIENT_SECRET_POST = "client_secret_post"  # client_id and client_secret in the body of the token request
    CLIENT_SECRET_BASIC = "client_secret_basic"  # HTTP Basic: the form-encoded id and secret, joined by a colon, in Base64

    def __str__(self) -> str:
        return self.value


class OAuthError(TradersPostError):
    """What the OAuth helpers raise when an endpoint refuses the request (RFC 6749 section 5.2: ``code`` is ``invalid_grant``,
    ``invalid_client``, ``invalid_scope``, ``invalid_target``, ``temporarily_unavailable``...), when the person refused the approval
    (``access_denied`` on the redirect), or when the redirect is not the answer to this request (``state_mismatch``, ``issuer_mismatch``,
    ``missing_code``). ``bad_response`` is an answer that is not the JSON the standard describes. It is not an :class:`~traderspost.ApiError`.
    A failure to reach the server is not one: it is an :class:`~traderspost.APIConnectionError` or :class:`~traderspost.APITimeoutError`.

    Attributes:
        code: The ``error`` of the answer, or one of the codes above that the client itself finds.
        description: The ``error_description``, for a person to read.
        status: The HTTP status of the answer, 0 for an error found on a redirect.
        retry_after: Seconds the server asked to wait (the 429 of the token endpoint, at most ten years), ``None`` when it did not say.
        retryable: True exactly for a 429: the request was refused before anything was spent, so repeating it after ``retry_after`` is safe.
        challenge: The ``WWW-Authenticate`` header of the answer, which names the scheme a client must authenticate with.
    """

    STATE_MISMATCH = "state_mismatch"
    ISSUER_MISMATCH = "issuer_mismatch"
    MISSING_CODE = "missing_code"
    BAD_RESPONSE = "bad_response"

    def __init__(self, code: str, description: str = "", *, status: int = 0, retry_after: Optional[float] = None, challenge: str = "") -> None:
        message = f"oauth {code}" + (f": {description}" if description else "") + (f" (HTTP {status})" if status else "")
        super().__init__(message, code=code, retryable=status == 429)  # a 429 does not spend the code
        self.description = description
        self.status = status
        self.retry_after = retry_after
        self.challenge = challenge

    def __repr__(self) -> str:
        return f"OAuthError(code={self.code!r}, description={self.description!r}, status={self.status!r})"


# --- Values ------------------------------------------------------------------------------------------------------------------------


def _strings(value: Any) -> List[str]:
    return [item for item in value if isinstance(item, str)] if isinstance(value, list) else []


def _string(value: Any) -> str:
    return value if isinstance(value, str) else ""


@dataclass(frozen=True)
class OAuthMetadata:
    """What the authorization server says about itself (RFC 8414)."""

    issuer: str = ""
    authorization_endpoint: str = ""
    token_endpoint: str = ""
    registration_endpoint: str = ""
    scopes_supported: List[str] = field(default_factory=list)
    response_types_supported: List[str] = field(default_factory=list)
    grant_types_supported: List[str] = field(default_factory=list)
    code_challenge_methods_supported: List[str] = field(default_factory=list)
    token_endpoint_auth_methods_supported: List[str] = field(default_factory=list)
    authorization_response_iss_parameter_supported: bool = False
    client_id_metadata_document_supported: bool = False

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> "OAuthMetadata":
        return cls(
            issuer=_string(data.get("issuer")),
            authorization_endpoint=_string(data.get("authorization_endpoint")),
            token_endpoint=_string(data.get("token_endpoint")),
            registration_endpoint=_string(data.get("registration_endpoint")),
            scopes_supported=_strings(data.get("scopes_supported")),
            response_types_supported=_strings(data.get("response_types_supported")),
            grant_types_supported=_strings(data.get("grant_types_supported")),
            code_challenge_methods_supported=_strings(data.get("code_challenge_methods_supported")),
            token_endpoint_auth_methods_supported=_strings(data.get("token_endpoint_auth_methods_supported")),
            authorization_response_iss_parameter_supported=data.get("authorization_response_iss_parameter_supported") is True,
            client_id_metadata_document_supported=data.get("client_id_metadata_document_supported") is True,
        )


@dataclass(frozen=True)
class ProtectedResourceMetadata:
    """What the API says about itself as a resource (RFC 9728): which authorization servers issue its tokens."""

    resource: str = ""
    authorization_servers: List[str] = field(default_factory=list)
    scopes_supported: List[str] = field(default_factory=list)
    bearer_methods_supported: List[str] = field(default_factory=list)

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> "ProtectedResourceMetadata":
        return cls(
            resource=_string(data.get("resource")),
            authorization_servers=_strings(data.get("authorization_servers")),
            scopes_supported=_strings(data.get("scopes_supported")),
            bearer_methods_supported=_strings(data.get("bearer_methods_supported")),
        )


@dataclass(frozen=True)
class RegisteredClient:
    """The app the server made (RFC 7591). ``client_secret`` is in the answer once; it is not in ``repr`` or ``str``."""

    client_id: str
    client_secret: str = field(default="", repr=False)
    client_id_issued_at: int = 0
    client_secret_expires_at: int = 0
    client_name: str = ""
    redirect_uris: List[str] = field(default_factory=list)
    grant_types: List[str] = field(default_factory=list)
    response_types: List[str] = field(default_factory=list)
    token_endpoint_auth_method: str = ""

    def __str__(self) -> str:
        return f"RegisteredClient(client_id={self.client_id!r}, client_name={self.client_name!r})"


@dataclass(frozen=True)
class AuthorizationRequest:
    """The sign-in page to send the person to, and what to keep until they come back. Keep ``code_verifier`` and ``state`` where the
    redirect can find them (a session on the server, never the browser's address)."""

    url: str
    """The page to send the person to."""
    state: str
    """To be compared with the ``state`` of the redirect (:func:`parse_callback` does)."""
    code_verifier: str = field(repr=False)
    """The secret half of the PKCE pair; :meth:`OAuth.exchange` sends it."""


@dataclass(frozen=True)
class TokenSet:
    """What the token endpoint gives: store it, and use ``access_token`` with ``Client(token)``. Its ``repr`` and ``str`` never show the tokens.

    To keep it between requests, store ``access_token``, ``refresh_token``, ``expires_at`` and ``scopes`` yourself and rebuild it with
    ``TokenSet(access_token=..., refresh_token=..., scopes=..., expires_at=...)``; ``OAuth.refresh(tokens.refresh_token)`` then renews it.
    """

    access_token: str = field(repr=False)
    token_type: str = ""
    refresh_token: str = field(default="", repr=False)
    """Renews the access token; it is replaced at each renewal, so store the new one. Empty when the grant has none."""
    scopes: List[str] = field(default_factory=list)
    """What the token may do, which can be less than was asked."""
    expires_at: Optional[datetime] = None
    """When the access token stops working (UTC), from the time of the answer; ``None`` when the server did not say. An ``expires_in`` of
    zero or less means it is already expired."""

    def expired(self, margin_seconds: float = 0) -> bool:
        """Whether the access token is past ``expires_at``, or will be within ``margin_seconds``: renew before a call, not after the 401.
        A margin of any size is safe (a huge one is simply expired)."""
        if self.expires_at is None:
            return False

        return (self.expires_at - datetime.now(timezone.utc)).total_seconds() <= margin_seconds

    def __str__(self) -> str:
        return repr(self)


@dataclass(frozen=True)
class ClientMetadataDocument:
    """The JSON an app hosts at its own https address to use that address as its client id, with no registration
    (``client_id_metadata_document_supported``). The server fetches it when someone first approves the app. It is always a public app."""

    client_id: str
    """The address the document is served from: https, with a path, no query, no fragment, no user information, no ``.`` or ``..`` segment,
    and at most 100 characters."""
    client_name: str
    redirect_uris: List[str]
    client_uri: str = ""
    logo_uri: str = ""

    def to_dict(self) -> Dict[str, Any]:
        """Validates the document the way the server does and returns it with the fixed fields a public app has."""
        _check_document_address(self.client_id)

        if not self.client_name.strip() or len(self.client_name.encode("utf-8")) > _MAX_CLIENT_NAME_LENGTH:
            raise InvalidArgumentError(f"A client metadata document needs a client_name of at most {_MAX_CLIENT_NAME_LENGTH} bytes (UTF-8).")

        if not 1 <= len(self.redirect_uris) <= 20:
            raise InvalidArgumentError("A client metadata document needs 1 to 20 redirect_uris.")

        for redirect_uri in self.redirect_uris:
            _check_redirect_uri(redirect_uri)

        document: Dict[str, Any] = {"client_id": self.client_id, "client_name": self.client_name, "redirect_uris": list(self.redirect_uris)}

        if self.client_uri:
            document["client_uri"] = self.client_uri

        if self.logo_uri:
            document["logo_uri"] = self.logo_uri

        document.update(grant_types=["authorization_code", "refresh_token"], response_types=["code"], token_endpoint_auth_method="none")

        return document

    def to_json(self) -> str:
        """The document to serve at ``client_id``."""
        return json.dumps(self.to_dict())


def _check_document_address(client_id: str) -> None:
    problem = InvalidArgumentError(
        "The client id of a client metadata document is the https address it is served from: a path, no query, fragment or user information, "
        "no dot segment, at most 100 characters."
    )

    if not client_id or len(client_id) > _MAX_CLIENT_ID_LENGTH or _UNSAFE_ADDRESS.search(client_id) or "#" in client_id:
        raise problem

    try:
        parts = urlsplit(client_id)
        _ = parts.port
    except ValueError:
        raise problem from None

    if parts.scheme != "https" or not parts.hostname or not parts.path or parts.query or "?" in client_id or "@" in parts.netloc:
        raise problem

    if any(unquote(segment) in (".", "..") for segment in parts.path.split("/")):
        raise problem


def _check_redirect_uri(redirect_uri: Any) -> None:
    """The redirect policy of the server: https, http for the machine you are on, or a private-use scheme such as ``com.example.app:/cb``."""
    if not isinstance(redirect_uri, str) or not redirect_uri or len(redirect_uri) > _MAX_REDIRECT_URI_LENGTH:
        raise InvalidArgumentError("A redirect URI is a non-empty address of at most 2048 characters.")

    try:
        parts = urlsplit(redirect_uri)
        host = (parts.hostname or "").lower()
        _ = parts.port
    except ValueError:
        raise InvalidArgumentError("A redirect URI must be an address.") from None

    scheme = parts.scheme.lower()

    if not scheme:
        raise InvalidArgumentError("Each redirect URI must have a scheme and host.")

    if parts.fragment or "#" in redirect_uri:
        raise InvalidArgumentError("A redirect URI must not contain a fragment.")

    if not host:
        # RFC 8252 section 7.1: an app scheme is a reverse domain name with a path and no authority; web and browser schemes need a host.
        if scheme in ("http", "https") or scheme in _BROWSER_SCHEMES or "." not in scheme or "@" in parts.netloc or not parts.path:
            raise InvalidArgumentError("Each redirect URI must have a scheme and host.")

        return

    if "@" in parts.netloc:
        raise InvalidArgumentError("A redirect URI must not contain user information.")

    if scheme == "http" and host not in _LOOPBACK:
        raise InvalidArgumentError("A redirect URI may use http only for loopback hosts.")

    if scheme in _BROWSER_SCHEMES:
        raise InvalidArgumentError("A redirect URI must use https, loopback http, or an application scheme.")


# --- PKCE, the authorization request and the redirect ------------------------------------------------------------------------------


def new_code_verifier() -> str:
    """A random PKCE code verifier (RFC 7636): 43 characters of the unreserved set, from 32 random bytes."""
    return _random_token(32)


def code_challenge(verifier: str) -> str:
    """The S256 challenge of a verifier: the Base64 URL encoding, without padding, of its SHA-256."""
    return base64.urlsafe_b64encode(hashlib.sha256(verifier.encode("utf-8")).digest()).rstrip(b"=").decode("ascii")


def _random_token(size: int) -> str:
    return base64.urlsafe_b64encode(secrets.token_bytes(size)).rstrip(b"=").decode("ascii")


def _same(left: str, right: str) -> bool:
    return hmac.compare_digest(left.encode("utf-8"), right.encode("utf-8"))


def parse_callback(callback_url: str, state: str, issuer: str) -> str:
    """Reads the address the person came back to and returns the authorization code.

    It refuses, with an :class:`OAuthError` and before anything else, a redirect whose ``state`` is not the one of the request
    (``state_mismatch``) or whose ``iss`` is not the issuer of the authorization server (``issuer_mismatch``, RFC 9207); a ``state``, ``iss``
    or ``code`` that is repeated is refused the same way (``state_mismatch``, ``issuer_mismatch``, ``missing_code``). Then it raises the
    server's own refusal (``access_denied`` when the person said no) or, when there is none, returns the code. ``issuer`` is the ``issuer``
    of :meth:`OAuth.discover`. The code works once. A custom URL scheme (``com.example.app:/oauth2redirect?...``) is read like any other.
    """
    if not state or not issuer:
        raise InvalidArgumentError("parse_callback needs the state of the request and the issuer of the server.")

    try:
        address = urlsplit(callback_url)
    except ValueError as error:
        raise InvalidArgumentError(f"The redirect is not an address: {error}") from None

    if not address.scheme:
        raise InvalidArgumentError("The redirect is not an absolute address (it has no scheme).")

    query = address.query

    values: Dict[str, str] = {}
    repeated = set()

    for name, value in parse_qsl(query, keep_blank_values=True):
        if name in values:
            repeated.add(name)

        values.setdefault(name, value)

    if "state" in repeated or not _same(values.get("state", ""), state):
        raise OAuthError(OAuthError.STATE_MISMATCH, "The redirect does not belong to the sign-in that was started, so it was ignored.")

    if "iss" in repeated or not _same(values.get("iss", ""), issuer):
        raise OAuthError(OAuthError.ISSUER_MISMATCH, f"The redirect came from another authorization server than {issuer}.")

    if values.get("error"):
        raise OAuthError(values["error"], values.get("error_description", ""))

    if "code" in repeated or not values.get("code"):
        raise OAuthError(OAuthError.MISSING_CODE, "The redirect carries no code.")

    return values["code"]


def resource_metadata_url(www_authenticate: str) -> Optional[str]:
    """The ``resource_metadata`` of the ``WWW-Authenticate`` header of a 401 or 403 (RFC 9728), where a client that knows only the API finds
    its authorization server; ``None`` when the header does not carry one. ``ApiError.headers["www-authenticate"]`` has the header."""
    match = _RESOURCE_METADATA.search(www_authenticate or "")

    return match.group(1) if match else None


# --- The helpers -------------------------------------------------------------------------------------------------------------------


@dataclass(frozen=True)
class OAuthConfig:
    """The app and the server the OAuth helpers talk for.

    Attributes:
        client_id: The app: a registered id, or the https address of its client metadata document.
        client_secret: The secret of a confidential app, ``None`` for a public one. Keep it out of source control. Not shown by ``repr``.
        client_auth: How the secret is sent: the default is ``ClientAuthMethod.CLIENT_SECRET_POST`` with a secret, else ``NONE``.
        base_url: The API address; the token and registration endpoints are found under it unless named below.
        timeout: Seconds for one request (headers and body together), or a ``(connect, read)`` pair, at most 3600; zero, negative, ``None`` and non-finite values are refused.
        http_client: Sends the requests: a ``urllib3.PoolManager`` for :class:`OAuth`, an ``httpx.AsyncClient`` for :class:`AsyncOAuth`
            (proxies, certificates, a test double). It is never closed by the helpers. It follows no redirect, whatever its own setting.
        ca_bundle: A PEM file of certificate authorities to trust in addition to the system's (not together with ``http_client``).
        authorization_endpoint: Overrides the sign-in page (``None`` leaves it derived; an empty string is refused); :meth:`with_metadata` sets the three endpoints from what the server said.
        token_endpoint: Overrides ``{base_url}/oauth/token`` (``None`` leaves it derived; an empty string is refused).
        registration_endpoint: Overrides ``{base_url}/oauth/register`` (``None`` leaves it derived; an empty string is refused).
    """

    client_id: str = ""
    client_secret: Optional[str] = field(default=None, repr=False)
    client_auth: Optional[Union[ClientAuthMethod, str]] = None
    base_url: str = DEFAULT_BASE_URL
    timeout: Optional[Timeout] = DEFAULT_TIMEOUT
    http_client: Any = field(default=None, repr=False)
    ca_bundle: Any = None
    authorization_endpoint: Optional[str] = None
    token_endpoint: Optional[str] = None
    registration_endpoint: Optional[str] = None

    def with_metadata(self, metadata: OAuthMetadata) -> "OAuthConfig":
        """The configuration with the endpoints the server announced (see :meth:`OAuth.discover`). Raises
        :class:`~traderspost.ConfigurationError` for an endpoint that is not ``https`` (``http`` only for the machine you are on). An
        endpoint the document leaves out or leaves blank does not replace one you set."""
        return _checked(
            dataclasses.replace(
                self,
                authorization_endpoint=metadata.authorization_endpoint if metadata.authorization_endpoint else self.authorization_endpoint,
                token_endpoint=metadata.token_endpoint if metadata.token_endpoint else self.token_endpoint,
                registration_endpoint=metadata.registration_endpoint if metadata.registration_endpoint else self.registration_endpoint,
            )
        )


def _require_https(url: str, what: str, argument: bool = False) -> None:
    """``https``, or ``http`` for the machine you are on (``localhost``, ``127.0.0.1``, ``[::1]``): a token request holds a secret and a
    sign-in page is trusted. No user information, whitespace, control character or backslash, and the host that the transport (urllib3)
    reads is the host this check read. A refused ``argument`` is an :class:`InvalidArgumentError`, a refused configuration is a
    :class:`ConfigurationError`."""
    error = InvalidArgumentError if argument else ConfigurationError

    if _UNSAFE_ADDRESS.search(url):
        raise error(f"The {what} must not contain whitespace, control characters or a backslash.")

    try:
        parts = urlsplit(url)
        host = (parts.hostname or "").lower()
        port = parts.port
    except ValueError:
        raise error(f"The {what} must be an https address.") from None

    if not parts.netloc or not host:
        raise error(f"The {what} must be an https address.")

    if "@" in parts.netloc:
        raise error(f"The {what} must not contain user information.")

    try:
        transport = urllib3.util.parse_url(url)
    except ValueError:
        raise error(f"The {what} must be an https address.") from None

    if (transport.host or "").strip("[]").lower() != host or transport.port != port:
        raise error(f"The {what} is not read the same way everywhere: write it as scheme://host[:port]/path.")

    if parts.scheme == "https":
        return

    if parts.scheme == "http" and host in _LOOPBACK:
        return

    raise error(f"The {what} must be an https address (http only for localhost, 127.0.0.1 and [::1]).")


def _origin(url: str) -> str:
    """The host and port of an address, for a message: never its user information."""
    try:
        parts = urlsplit(url)
        host, port = parts.hostname or "", parts.port
    except ValueError:
        return "the server"

    return (f"[{host}]" if ":" in host else host) + (f":{port}" if port else "")


def _timeout_of(timeout: Optional[Timeout]) -> Timeout:
    """The timeout of the configuration: a positive, finite number of seconds (or a ``(connect, read)`` pair of them), at most an hour;
    ``None`` is refused, like in every SDK: no request may wait forever."""
    values = timeout if isinstance(timeout, tuple) else (timeout,)
    problem = ConfigurationError("The timeout must be a positive, finite number of seconds (or a (connect, read) pair of them), and is capped at 3600.")

    if isinstance(timeout, tuple) and len(timeout) != 2:
        raise problem

    checked = []

    for value in values:
        if not _seconds(value):  # no conversion before the cap: a huge int does not fit a float
            raise problem

        checked.append(float(min(value, _MAX_TIMEOUT)))  # type: ignore[type-var,arg-type]

    return tuple(checked) if isinstance(timeout, tuple) else checked[0]  # type: ignore[return-value]


def _checked(config: OAuthConfig) -> OAuthConfig:
    for what, url in (
        ("sign-in (authorization) address", config.authorization_endpoint),
        ("token endpoint", config.token_endpoint),
        ("registration endpoint", config.registration_endpoint),
    ):
        if url is not None:
            _require_https(url, what)

            if "#" in url:  # what is added to it would be part of the fragment, which is not sent
                raise ConfigurationError(f"The {what} must not hold a fragment (#).")

    return config


class _Core:
    """What :class:`OAuth` and :class:`AsyncOAuth` share: the requests they build and the answers they read."""

    def __init__(self, config: OAuthConfig) -> None:
        base_url = config.base_url.rstrip("/")

        _require_https(config.base_url, "base URL of the OAuth helpers")

        if "?" in config.base_url or "#" in config.base_url:  # paths are added to it, and it is the issuer
            raise ConfigurationError("The base URL of the OAuth helpers must not have a query or a fragment.")

        _checked(config)
        timeout = _timeout_of(config.timeout)

        secret = config.client_secret or ""

        try:
            method = ClientAuthMethod(config.client_auth) if config.client_auth else (ClientAuthMethod.CLIENT_SECRET_POST if secret else ClientAuthMethod.NONE)
        except ValueError:
            raise ConfigurationError(f"Unknown client authentication method {config.client_auth!r}.") from None

        if method is not ClientAuthMethod.NONE and not secret:
            raise ConfigurationError(f"The client authentication method {method.value} needs a client secret.")

        if config.ca_bundle is not None and config.http_client is not None:
            raise ConfigurationError("Pass ca_bundle or http_client, not both: an http_client carries its own trust.")

        self._config = dataclasses.replace(config, base_url=base_url, client_auth=method, client_secret=secret or None, timeout=timeout)
        self._method = method
        self._secret = secret
        self._base_url = base_url

    def __repr__(self) -> str:
        return f"{type(self).__name__}(client_id={self._config.client_id!r}, base_url={self._base_url!r})"

    @property
    def config(self) -> OAuthConfig:
        return self._config

    # The pure helpers are also on the class, so ``oauth.parse_callback(...)`` reads like the rest.
    new_code_verifier = staticmethod(new_code_verifier)
    code_challenge = staticmethod(code_challenge)
    parse_callback = staticmethod(parse_callback)
    resource_metadata_url = staticmethod(resource_metadata_url)

    def new_authorization_request(
        self,
        redirect_uri: str,
        scopes: Optional[Union[str, Sequence[Union[Scope, str]]]] = None,
        state: Optional[str] = None,
        resource: Optional[str] = None,
    ) -> AuthorizationRequest:
        """Builds the authorization request with S256 PKCE and a random ``state``. It sends nothing.

        The sign-in page is the production one unless the configuration names another (:meth:`OAuthConfig.with_metadata`). Without
        ``scopes`` the ``scope`` is left out, and the server asks for the read scopes only (``read:account``, ``read:trading``).
        ``resource`` (RFC 8707) is the API address: the server accepts it with or without the trailing slash, so leave it out unless asked.
        """
        if not self._config.client_id:
            raise InvalidArgumentError("An authorization request needs the client_id of the app.")

        if not redirect_uri:
            raise InvalidArgumentError("An authorization request needs a redirect_uri.")

        endpoint = self._config.authorization_endpoint

        if endpoint is None:
            if self._base_url != DEFAULT_BASE_URL:
                raise InvalidArgumentError(f"Another server than {DEFAULT_BASE_URL} says where its sign-in page is: use discover() and OAuthConfig.with_metadata().")

            endpoint = DEFAULT_AUTHORIZATION_URL

        verifier = new_code_verifier()
        state = state or _random_token(24)
        query = [
            ("response_type", "code"),
            ("client_id", self._config.client_id),
            ("redirect_uri", redirect_uri),
            ("state", state),
            ("code_challenge", code_challenge(verifier)),
            ("code_challenge_method", "S256"),
        ]

        if scopes:
            query.append(("scope", _join_scopes(scopes)))

        if resource:
            query.append(("resource", resource))

        return AuthorizationRequest(url=endpoint + ("&" if "?" in endpoint else "?") + urlencode(query), state=state, code_verifier=verifier)

    # --- The requests ---

    def _get(self, url: str) -> Tuple[str, str, Dict[str, str], Optional[bytes]]:
        return "GET", url, {}, None

    def _register_request(self, name: Optional[str], redirect_uris: Union[str, Sequence[str]], client_auth: Union[ClientAuthMethod, str]) -> Tuple[str, str, Dict[str, str], Optional[bytes]]:
        if not redirect_uris:
            raise InvalidArgumentError("An app needs at least one redirect URI.")

        try:
            method = ClientAuthMethod(client_auth)
        except ValueError:
            method = ClientAuthMethod.CLIENT_SECRET_BASIC

        if method is ClientAuthMethod.CLIENT_SECRET_BASIC:
            raise InvalidArgumentError("An app registers with the client authentication method none or client_secret_post.")

        payload: Dict[str, Any] = {"redirect_uris": list(names(redirect_uris, "redirect_uris") or ()), "token_endpoint_auth_method": method.value}

        if name:
            payload["client_name"] = name

        url = self._config.registration_endpoint if self._config.registration_endpoint is not None else self._base_url + "/oauth/register"

        return "POST", url, {"Content-Type": "application/json"}, json.dumps(payload).encode("utf-8")

    def _exchange_request(self, code: str, redirect_uri: str, code_verifier: str, resource: Optional[str]) -> Tuple[str, str, Dict[str, str], Optional[bytes]]:
        if not code or not redirect_uri:
            raise InvalidArgumentError("An exchange needs the code and the redirect URI.")

        if not _VERIFIER.fullmatch(code_verifier or ""):
            raise InvalidArgumentError("The code verifier must be 43 to 128 characters of A-Z a-z 0-9 - . _ ~")

        form = [("grant_type", "authorization_code"), ("code", code), ("redirect_uri", redirect_uri), ("code_verifier", code_verifier)]

        if resource:
            form.append(("resource", resource))

        return self._token_request(form)

    def _refresh_request(self, refresh_token: str, scopes: Optional[Union[str, Sequence[Union[Scope, str]]]], resource: Optional[str]) -> Tuple[str, str, Dict[str, str], Optional[bytes]]:
        if not refresh_token:
            raise InvalidArgumentError("A refresh needs the refresh token.")

        form = [("grant_type", "refresh_token"), ("refresh_token", refresh_token)]

        if scopes:
            form.append(("scope", _join_scopes(scopes)))

        if resource:
            form.append(("resource", resource))

        return self._token_request(form)

    def _token_request(self, form: List[Tuple[str, str]]) -> Tuple[str, str, Dict[str, str], Optional[bytes]]:
        headers = {"Content-Type": "application/x-www-form-urlencoded"}
        client_id = self._config.client_id

        if self._method is ClientAuthMethod.CLIENT_SECRET_BASIC:
            # The id is in the Basic header, and Basic and a secret in the body are never both.
            credentials = _form_escape(client_id) + ":" + _form_escape(self._secret)
            headers["Authorization"] = "Basic " + base64.b64encode(credentials.encode("utf-8")).decode("ascii")
        elif self._method is ClientAuthMethod.CLIENT_SECRET_POST:
            form = form + [("client_id", client_id), ("client_secret", self._secret)]
        else:
            form = form + [("client_id", client_id)]

        url = self._config.token_endpoint if self._config.token_endpoint is not None else self._base_url + "/oauth/token"

        return "POST", url, headers, urlencode(form).encode("ascii")

    # --- The answers ---

    @staticmethod
    def _json(host: str, status: int, headers: Mapping[str, str], body: bytes) -> Dict[str, Any]:
        """A 2xx answer as a JSON object; any other status as an :class:`OAuthError`."""
        if len(body) > _BODY_LIMIT:
            raise OAuthError(OAuthError.BAD_RESPONSE, f"The answer of {host} is larger than {_BODY_LIMIT} bytes.", status=status)

        if status >= 300:
            code, description = OAuthError.BAD_RESPONSE, f"{host} answered {status} with no OAuth error"

            try:
                parsed = json.loads(body)
            except (ValueError, RecursionError):
                parsed = None

            if isinstance(parsed, dict) and isinstance(parsed.get("error"), str) and parsed["error"]:
                code, description = parsed["error"], _string(parsed.get("error_description"))

            raise OAuthError(code, description, status=status, retry_after=_parse_retry_after(headers.get("retry-after")), challenge=headers.get("www-authenticate", ""))

        reason = ""

        try:
            parsed = json.loads(body)
        except (ValueError, RecursionError) as error:
            reason = str(error)  # where it failed, not what it read

        if reason:  # raised outside the handler: the parser's error holds the document, and a token answer is a secret
            raise OAuthError(OAuthError.BAD_RESPONSE, f"The answer of {host} is not JSON: {reason}", status=status)

        if not isinstance(parsed, dict):
            raise OAuthError(OAuthError.BAD_RESPONSE, f"The answer of {host} is not a JSON object.", status=status)

        return parsed

    def _discovered(self, metadata: OAuthMetadata) -> OAuthMetadata:
        """RFC 8414 section 3.3: the document belongs to the server only when its ``issuer`` is the address it was read from."""
        if metadata.issuer != self._base_url:
            raise OAuthError(
                OAuthError.BAD_RESPONSE,
                f"The server described itself as {'another issuer' if metadata.issuer else 'nothing'}, not as {self._base_url}: the issuer must equal the base URL exactly "
                "(a trailing slash of the base URL is not part of it).",
            )

        return metadata

    @staticmethod
    def _registered(answer: Dict[str, Any], status: int) -> RegisteredClient:
        client_id = answer.get("client_id")

        if not isinstance(client_id, str) or not client_id:
            raise OAuthError(OAuthError.BAD_RESPONSE, "The registration answer has no client_id.", status=status)

        def number(name: str) -> int:
            value = answer.get(name)

            return value if isinstance(value, int) and not isinstance(value, bool) else 0

        return RegisteredClient(
            client_id=client_id,
            client_secret=_string(answer.get("client_secret")),
            client_id_issued_at=number("client_id_issued_at"),
            client_secret_expires_at=number("client_secret_expires_at"),
            client_name=_string(answer.get("client_name")),
            redirect_uris=_strings(answer.get("redirect_uris")),
            grant_types=_strings(answer.get("grant_types")),
            response_types=_strings(answer.get("response_types")),
            token_endpoint_auth_method=_string(answer.get("token_endpoint_auth_method")),
        )

    @staticmethod
    def _tokens(answer: Dict[str, Any], status: int, previous_refresh: str) -> TokenSet:
        access = answer.get("access_token")

        if not isinstance(access, str) or not access:
            raise OAuthError(OAuthError.BAD_RESPONSE, "The token answer has no access_token.", status=status)

        token_type = answer.get("token_type")  # absent, empty or not text: the endpoint gave a bearer token

        if isinstance(token_type, str) and token_type and token_type.lower() != "bearer":
            raise OAuthError(OAuthError.BAD_RESPONSE, "The token answer is not for a bearer token.", status=status)

        refresh = _string(answer.get("refresh_token")) or previous_refresh
        seconds = _expires_in(answer.get("expires_in"))
        now = datetime.now(timezone.utc)
        expires_at = None if seconds is None else now + timedelta(seconds=seconds)  # zero or less: expired now

        return TokenSet(
            access_token=access,
            token_type=token_type if isinstance(token_type, str) and token_type else "Bearer",
            refresh_token=refresh,
            scopes=_string(answer.get("scope")).split(),
            expires_at=expires_at,
        )


def _expires_in(value: Any) -> Optional[Union[int, float]]:
    """Seconds an access token lives, from a number or a numeric string, never more than ten years; zero for a zero or a negative one (the
    token is expired now); ``None`` (no expiry) for anything that is not a number: absent, null, not-a-number, unparseable."""
    if isinstance(value, str):
        try:
            value = float(value.strip())
        except ValueError:
            return None

    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None

    if isinstance(value, float) and math.isnan(value):
        return None

    return min(value, _MAX_SECONDS) if value > 0 else 0


def _form_escape(value: str) -> str:
    """The application/x-www-form-urlencoded encoding RFC 6749 asks for the Basic credentials: a space is ``+``, only ``A-Z a-z 0-9 - . _ ~``
    stay, every other byte is ``%XX`` (UTF-8, capital hex)."""
    return quote_plus(value, safe="-._~")


def _headers_of(raw: Any) -> Dict[str, str]:
    return {str(name).lower(): str(value) for name, value in raw.items()}


def _failure(request_url: str, method: str, error: BaseException) -> TradersPostError:
    """The SDK's connection or timeout error: never an OAuthError, and never the request (it may hold a secret)."""
    host = _origin(request_url)
    read = method == "GET"

    if _timed_out(error):
        return APITimeoutError(f"The OAuth request to {host} timed out.", retryable=read)

    return _connection_error(host, error, retryable=read)


def _whole(begun: List[Any]) -> bool:
    """Whether all of the JSON object of a success had come when the connection broke: its tokens are good, and the refresh token or
    code is spent. ``begun`` is the status, the headers and the chunks read, empty before the headers. A part of an object never parses."""
    try:
        return bool(begun) and 200 <= begun[0] < 300 and isinstance(json.loads(b"".join(begun[2])), dict)
    except (ValueError, RecursionError):
        return False


class OAuth(_Core):
    """The sign-in of an app that acts for other people: it builds the authorization request, reads the redirect, trades the code for
    tokens and renews them. It needs no token and no :class:`~traderspost.Client`: pass the access token it returns to ``Client(token)``.
    It is safe to share between threads; close it (or use it as a context manager) when done.

    Raises :class:`~traderspost.ConfigurationError` for a base URL or endpoint that is not ``https`` (``http`` only for ``localhost``,
    ``127.0.0.1`` and ``[::1]``), one with user information, whitespace or a backslash, a timeout that is not a positive finite number, or a secret method without a secret.
    """

    def __init__(self, config: OAuthConfig) -> None:
        super().__init__(config)
        self._owns_pool = config.http_client is None
        trust = _trust(config.ca_bundle)
        self._pool: Any = config.http_client if config.http_client is not None else bounded(urllib3.PoolManager(ssl_context=trust, retries=False))

    def close(self) -> None:
        """Closes the connections this object opened (an ``http_client`` you passed is yours to close)."""
        if self._owns_pool:
            self._pool.clear()

    def __enter__(self) -> "OAuth":
        return self

    def __exit__(self, exc_type: Optional[type[BaseException]], exc: Optional[BaseException], traceback: Optional[TracebackType]) -> None:
        self.close()

    def discover(self) -> OAuthMetadata:
        """Reads the authorization server's description from the API host (``/.well-known/oauth-authorization-server``)."""
        return self._discovered(OAuthMetadata.from_dict(self._call(*self._get(self._base_url + "/.well-known/oauth-authorization-server"))[1]))

    def protected_resource(self) -> ProtectedResourceMetadata:
        """Reads the API's description as a resource (``/.well-known/oauth-protected-resource``)."""
        return self.protected_resource_at(self._base_url + "/.well-known/oauth-protected-resource")

    def protected_resource_at(self, metadata_url: str) -> ProtectedResourceMetadata:
        """Reads it from the address a 401 named (see :func:`resource_metadata_url`); it must be ``https`` (``http`` only for the machine you are on)."""
        _require_https(metadata_url, "resource metadata address", argument=True)

        return ProtectedResourceMetadata.from_dict(self._call(*self._get(metadata_url))[1])

    def register(self, name: Optional[str], redirect_uris: Union[str, Sequence[str]], client_auth: Union[ClientAuthMethod, str] = ClientAuthMethod.NONE) -> RegisteredClient:
        """Makes an app (``POST /oauth/register``), with no login and no review. ``client_auth`` is ``"none"`` (a public app that uses PKCE)
        or ``"client_secret_post"`` (a confidential app that gets a secret). ``redirect_uris`` are 1 to 20 addresses: https, http on a
        loopback host, or a private-use scheme such as ``com.example.app:/oauth2redirect``. ``name`` is shown on the approval screen."""
        status, answer = self._call(*self._register_request(name, redirect_uris, client_auth))

        return self._registered(answer, status)

    def exchange(self, code: str, redirect_uri: str, code_verifier: str, resource: Optional[str] = None) -> TokenSet:
        """Trades the code for tokens. ``redirect_uri`` and ``code_verifier`` are those of the authorization request. A code works once:
        using it again is an ``invalid_grant`` that also revokes what it issued. A call that timed out, was cancelled, lost its connection or
        got an answer that cannot be used (a 5xx, not JSON, too large) may have spent the code: treat it as spent and sign in again."""
        status, answer = self._call(*self._exchange_request(code, redirect_uri, code_verifier, resource))

        return self._tokens(answer, status, "")

    def refresh(self, refresh_token: str, scopes: Optional[Union[str, Sequence[Union[Scope, str]]]] = None, resource: Optional[str] = None) -> TokenSet:
        """Renews the access token. The refresh token rotates: store the one in the result (a server that answers none keeps the old one
        valid, so the result carries it). ``scopes`` asks for fewer scopes than the grant has; a scope it never had is ``invalid_scope``.

        A call that timed out, was cancelled, lost its connection or got an answer that cannot be used (a 5xx, not JSON, too large) may
        have spent the refresh token: treat it as spent and sign the person in again. Processes that share a stored token take a lock,
        read it again and refresh only if it is still expired."""
        status, answer = self._call(*self._refresh_request(refresh_token, scopes, resource))

        return self._tokens(answer, status, refresh_token)

    def _call(self, method: str, url: str, extra_headers: Dict[str, str], body: Optional[bytes]) -> Tuple[int, Dict[str, Any]]:
        headers = {"Accept": "application/json", "User-Agent": f"traderspost-python/{VERSION}", **extra_headers}
        timeout = self._config.timeout
        assert timeout is not None  # the constructor refuses a configuration without one
        total = _total_seconds(timeout)
        deadline = None if total is None else time.monotonic() + total

        failure: Optional[TradersPostError] = None
        begun: List[Any] = []

        try:
            status, answered, data = self._exchange(method, url, headers, body, timeout, deadline, begun)
        except _TRANSPORT_ERRORS as error:
            if _whole(begun):
                status, answered, data = begun[0], begun[1], b"".join(begun[2])[: _BODY_LIMIT + 1]
            else:
                failure = _failure(url, method, error)

        if failure is not None:
            raise failure  # outside the handler: the error is not chained, and the request (a secret) it may hold stays out of the trace

        return status, self._json(_origin(url), status, answered, data)

    def _exchange(self, method: str, url: str, headers: Dict[str, str], body: Optional[bytes], timeout: Timeout, deadline: Optional[float], begun: List[Any]) -> Tuple[int, Dict[str, str], bytes]:
        if isinstance(timeout, (int, float)):
            wait = urllib3.Timeout(total=float(timeout))
        else:
            wait = urllib3.Timeout(connect=timeout[0], read=timeout[1])

        with until(deadline):
            response = self._pool.request(method, url, body=body, headers=headers, redirect=False, retries=False, timeout=wait, preload_content=False)

        try:
            if isinstance(response, urllib3.response.BaseHTTPResponse):
                _drop_identity(response)
                begun[:] = [int(response.status), _headers_of(response.headers), []]

                try:
                    data = _read_chunks(response, deadline, _BODY_LIMIT, begun[2])
                except DecodeError:  # an error answer still says its status
                    if response.status < 300:
                        raise

                    data = b""
            else:  # a test double of the pool answers a whole body already
                data = b"".join(response.stream(65536))
        finally:
            response.close()
            response.release_conn()

        return int(response.status), _headers_of(response.headers), data[: _BODY_LIMIT + 1]


class AsyncOAuth(_Core):
    """:class:`OAuth` for ``asyncio``: the same arguments, and every call is a coroutine. The requests are sent with ``httpx.AsyncClient``
    (``pip install "traderspost[async]"``); an ``http_client`` of yours must be one, and is never closed by :meth:`aclose`."""

    def __init__(self, config: OAuthConfig) -> None:
        if httpx is None:
            raise ConfigurationError('AsyncOAuth needs the httpx library: pip install "traderspost[async]"')

        super().__init__(config)
        self._owns_http_client = config.http_client is None
        self._http: Any = config.http_client if config.http_client is not None else httpx.AsyncClient(follow_redirects=False, verify=_trust(config.ca_bundle) or True)

    async def aclose(self) -> None:
        """Closes the connections this object opened (an ``http_client`` you passed is yours to close)."""
        if self._owns_http_client:
            await self._http.aclose()

    async def __aenter__(self) -> "AsyncOAuth":
        return self

    async def __aexit__(self, exc_type: Optional[type[BaseException]], exc: Optional[BaseException], traceback: Optional[TracebackType]) -> None:
        await self.aclose()

    async def discover(self) -> OAuthMetadata:
        """Like :meth:`OAuth.discover`."""
        return self._discovered(OAuthMetadata.from_dict((await self._call(*self._get(self._base_url + "/.well-known/oauth-authorization-server")))[1]))

    async def protected_resource(self) -> ProtectedResourceMetadata:
        """Like :meth:`OAuth.protected_resource`."""
        return await self.protected_resource_at(self._base_url + "/.well-known/oauth-protected-resource")

    async def protected_resource_at(self, metadata_url: str) -> ProtectedResourceMetadata:
        """Like :meth:`OAuth.protected_resource_at`."""
        _require_https(metadata_url, "resource metadata address", argument=True)

        return ProtectedResourceMetadata.from_dict((await self._call(*self._get(metadata_url)))[1])

    async def register(self, name: Optional[str], redirect_uris: Union[str, Sequence[str]], client_auth: Union[ClientAuthMethod, str] = ClientAuthMethod.NONE) -> RegisteredClient:
        """Like :meth:`OAuth.register`."""
        status, answer = await self._call(*self._register_request(name, redirect_uris, client_auth))

        return self._registered(answer, status)

    async def exchange(self, code: str, redirect_uri: str, code_verifier: str, resource: Optional[str] = None) -> TokenSet:
        """Like :meth:`OAuth.exchange`. A cancelled call may have spent the code too: treat it as spent."""
        status, answer = await self._call(*self._exchange_request(code, redirect_uri, code_verifier, resource))

        return self._tokens(answer, status, "")

    async def refresh(self, refresh_token: str, scopes: Optional[Union[str, Sequence[Union[Scope, str]]]] = None, resource: Optional[str] = None) -> TokenSet:
        """Like :meth:`OAuth.refresh`. A cancelled call may have spent the refresh token too: treat it as spent. ``asyncio.run`` cancels what is
        still running when the program ends, so wait for a running renewal first."""
        status, answer = await self._call(*self._refresh_request(refresh_token, scopes, resource))

        return self._tokens(answer, status, refresh_token)

    async def _call(self, method: str, url: str, extra_headers: Dict[str, str], body: Optional[bytes]) -> Tuple[int, Dict[str, Any]]:
        headers = {"Accept": "application/json", "User-Agent": f"traderspost-python/{VERSION}", **extra_headers}
        timeout = self._config.timeout

        async def exchange() -> Tuple[int, Dict[str, str], bytes]:
            async with self._http.stream(method, url, headers=headers, content=body, timeout=_httpx_timeout(timeout), follow_redirects=False) as answer:
                chunks: List[bytes] = []
                size = 0

                begun[:] = [int(answer.status_code), _headers_of(answer.headers), chunks]

                try:
                    async for chunk in answer.aiter_bytes():
                        chunks.append(chunk)
                        size += len(chunk)

                        if size > _BODY_LIMIT:
                            break
                except httpx.DecodingError:  # an error answer still says its status
                    if answer.status_code < 300:
                        raise

                    chunks.clear()

                return int(answer.status_code), _headers_of(answer.headers), b"".join(chunks)[: _BODY_LIMIT + 1]

        failure: Optional[TradersPostError] = None
        begun: List[Any] = []

        try:
            total = _total_seconds(timeout)

            try:
                status, answered, data = await (exchange() if total is None else asyncio.wait_for(exchange(), total))
            except asyncio.TimeoutError:
                raise _DeadlineExceeded("The answer (start and body) did not arrive in time.") from None
        except _TRANSPORT_ERRORS as error:
            if _whole(begun):
                status, answered, data = begun[0], begun[1], b"".join(begun[2])[: _BODY_LIMIT + 1]
            else:
                failure = _failure(url, method, error)

        if failure is not None:
            raise failure  # outside the handler: the error is not chained, and the request (a secret) it may hold stays out of the trace

        return status, self._json(_origin(url), status, answered, data)
