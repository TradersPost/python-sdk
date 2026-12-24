"""A development stack with its own certificate authority: ``ca_bundle=`` (and the standard ``SSL_CERT_FILE``) against a local TLS server
signed by a throwaway CA made in the test, for the REST client, the asynchronous client and the stream socket."""

import asyncio
import importlib.util
import json
import socket
import ssl
import threading
import unittest
from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any, List, Optional
from unittest import mock

import urllib3

from fakes import FakeClock, FakeGateway
from tls import OPENSSL, Authority, tolerate_refused_handshakes

from traderspost import APIConnectionError, AsyncClient, Client, ConfigurationError, StreamFatalError
from traderspost.stream_messages import Hello

HTTPX = importlib.util.find_spec("httpx") is not None
WEBSOCKETS = importlib.util.find_spec("websockets") is not None
STRATEGIES = {"data": [], "pagination": {"limit": 1, "has_more": False, "next_cursor": None}}


class Gateway:
    """A TLS REST server and a TLS WebSocket server (on its own thread), both with a certificate the authority signed."""

    def __init__(self, authority: Authority) -> None:
        self.authority = authority
        self.ready = threading.Event()
        self.ws_port = 0
        self.loop: Optional[asyncio.AbstractEventLoop] = None
        self.stop_ws: Optional[asyncio.Future[None]] = None
        self.thread = threading.Thread(target=self._run_ws, daemon=True)

        gateway = self

        class Handler(BaseHTTPRequestHandler):
            def _serve(self) -> None:
                self.rfile.read(int(self.headers.get("Content-Length") or 0))
                expires = (datetime.now(timezone.utc) + timedelta(seconds=900)).strftime("%Y-%m-%dT%H:%M:%SZ")
                session = {
                    "subprotocol": "traderspost.v1",
                    "endpoints": {"market": {"url": f"wss://127.0.0.1:{gateway.ws_port}/stream/market", "ticket": "ticket-1", "expires_at": expires}},
                    "accounts": [],
                    "limits": {"max_connections": 2, "max_subscriptions": 25, "max_symbols": 100, "max_message_bytes": 16384},
                }
                payload = json.dumps(session if self.command == "POST" else STRATEGIES).encode()
                self.send_response(201 if self.command == "POST" else 200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(payload)))
                self.end_headers()
                self.wfile.write(payload)

            do_GET = do_POST = _serve

            def log_message(self, *args: Any) -> None:
                pass

        class Server(ThreadingHTTPServer):
            daemon_threads = True

            def handle_error(self, request: Any, client_address: Any) -> None:
                pass  # a client that refuses the certificate ends the handshake: that is the test, not noise

        self.httpd = Server(("127.0.0.1", 0), Handler)
        self.httpd.socket = authority.server_context().wrap_socket(self.httpd.socket, server_side=True)
        self.url = f"https://127.0.0.1:{self.httpd.server_port}"
        threading.Thread(target=lambda: self.httpd.serve_forever(poll_interval=0.01), daemon=True).start()

        if WEBSOCKETS:
            self.thread.start()
            self.ready.wait(10)

    def _run_ws(self) -> None:
        from websockets.asyncio.server import serve

        async def handler(connection: Any) -> None:
            await connection.send(json.dumps(FakeGateway(FakeClock()).hello()))
            await connection.wait_closed()

        async def main() -> None:
            self.loop = asyncio.get_running_loop()
            tolerate_refused_handshakes(self.loop)
            self.stop_ws = self.loop.create_future()

            async with serve(handler, "127.0.0.1", 0, ssl=self.authority.server_context(), subprotocols=["traderspost.v1"]) as server:  # type: ignore[list-item]
                self.ws_port = server.sockets[0].getsockname()[1]
                self.ready.set()
                await self.stop_ws

        asyncio.run(main())

    def close(self) -> None:
        self.httpd.shutdown()
        self.httpd.server_close()

        if self.loop is not None and self.stop_ws is not None:
            self.loop.call_soon_threadsafe(self.stop_ws.set_result, None)
            self.thread.join(5)


@unittest.skipUnless(OPENSSL, "the openssl command is needed to make a throwaway authority")
class PrivateAuthorityTest(unittest.TestCase):
    def setUp(self) -> None:
        self.authority = Authority()
        self.addCleanup(self.authority.close)
        self.other = Authority()
        self.addCleanup(self.other.close)
        self.gateway = Gateway(self.authority)
        self.addCleanup(self.gateway.close)
        self.ca = str(self.authority.ca_file)

    def client(self, **options: Any) -> Client:
        client = Client("t0ken", base_url=self.gateway.url, **options)
        self.addCleanup(client.close)

        return client

    # --- the REST client ---------------------------------------------------------------------------------------------

    def test_ca_bundle_trusts_the_private_authority_in_addition_to_the_system(self) -> None:
        self.assertEqual([], self.client(ca_bundle=self.ca).strategies.list().data)
        self.assertEqual([], self.client(ca_bundle=self.authority.ca_file).strategies.list().data)  # a Path works too

    def test_without_it_or_with_another_authority_the_certificate_is_refused_and_nothing_is_retried(self) -> None:
        for options in ({}, {"ca_bundle": str(self.other.ca_file)}):
            with self.subTest(options=options), self.assertRaises(APIConnectionError) as caught:
                self.client(**options).strategies.list()

            self.assertIn("certificate is not trusted", str(caught.exception))  # the cause is named, the request never
            self.assertIn("ca_bundle=", str(caught.exception))
            self.assertIsInstance(caught.exception.__cause__, ssl.SSLCertVerificationError)
            self.assertFalse(caught.exception.retryable)
            self.assertFalse(caught.exception.outcome_unknown)

    def test_ssl_cert_file_works_for_the_rest_client_too(self) -> None:
        with mock.patch.dict("os.environ", {"SSL_CERT_FILE": self.ca}):
            self.assertEqual([], self.client().strategies.list().data)

    def test_an_http_client_with_its_own_trust_works(self) -> None:
        pool = urllib3.PoolManager(ca_certs=self.ca)

        self.assertEqual([], self.client(http_client=pool).strategies.list().data)

    def test_a_ca_bundle_that_cannot_be_used_is_a_configuration_error(self) -> None:
        with self.assertRaises(ConfigurationError):
            Client("t", ca_bundle=str(self.authority.ca_file.with_name("missing.pem")))

        garbage = self.authority.ca_file.with_name("garbage.pem")
        garbage.write_text("not a certificate")

        with self.assertRaises(ConfigurationError):
            Client("t", ca_bundle=str(garbage))

        with self.assertRaises(ConfigurationError):
            Client("t", ca_bundle=self.ca, http_client=urllib3.PoolManager())

    # --- the stream socket -------------------------------------------------------------------------------------------

    @unittest.skipUnless(WEBSOCKETS, "websockets is not installed")
    def test_a_stream_of_the_client_uses_the_ca_bundle_for_the_session_and_the_socket(self) -> None:
        with self.client(ca_bundle=self.ca).stream("market", _quotes()) as stream:
            first = next(iter(stream))

        self.assertIsInstance(first, Hello)

    @unittest.skipUnless(WEBSOCKETS, "websockets is not installed")
    def test_a_stream_without_the_authority_ends_with_a_typed_error(self) -> None:
        # the session request itself is refused first (the same certificate): no retry would fix it, so the stream ends instead of looping
        with self.assertRaises(StreamFatalError) as caught, self.client().stream("market", _quotes()) as stream:
            next(iter(stream))

        self.assertIn("ca_bundle", str(caught.exception))

    @unittest.skipUnless(HTTPX and WEBSOCKETS, "httpx and websockets are needed")
    def test_an_asynchronous_stream_without_the_authority_ends_with_a_typed_error_too(self) -> None:
        async def run() -> None:
            async with AsyncClient("t0ken", base_url=self.gateway.url) as client:
                async with client.stream("market", _quotes()) as stream:
                    await stream.__anext__()

        with self.assertRaises(StreamFatalError):
            asyncio.run(run())

    @unittest.skipUnless(WEBSOCKETS, "websockets is not installed")
    def test_ssl_cert_file_works_for_the_socket_and_the_session(self) -> None:
        with mock.patch.dict("os.environ", {"SSL_CERT_FILE": self.ca}), self.client().stream("market", _quotes()) as stream:
            self.assertIsInstance(next(iter(stream)), Hello)

    # --- the asynchronous client ---------------------------------------------------------------------------------------

    @unittest.skipUnless(HTTPX, "httpx is not installed")
    def test_the_asynchronous_client_takes_the_same_option_and_the_same_environment_variable(self) -> None:
        async def run() -> List[str]:
            seen: List[str] = []

            async with AsyncClient("t0ken", base_url=self.gateway.url, ca_bundle=self.ca) as client:
                seen.append(str(len((await client.strategies.list()).data)))

            with mock.patch.dict("os.environ", {"SSL_CERT_FILE": self.ca}):
                async with AsyncClient("t0ken", base_url=self.gateway.url) as client:
                    seen.append(str(len((await client.strategies.list()).data)))

            async with AsyncClient("t0ken", base_url=self.gateway.url) as client:
                try:
                    await client.strategies.list()
                except APIConnectionError as error:
                    seen.append("refused:" + ("certificate" in str(error).lower() or "ssl" in str(error).lower() or "verify" in str(error).lower()).__str__())

            return seen

        self.assertEqual(["0", "0", "refused:True"], asyncio.run(run()))

    @unittest.skipUnless(HTTPX, "httpx is not installed")
    def test_an_httpx_client_with_its_own_trust_works_and_cannot_be_combined_with_ca_bundle(self) -> None:
        import httpx

        async def run() -> int:
            async with httpx.AsyncClient(verify=ssl.create_default_context(cafile=self.ca)) as http:
                client = AsyncClient("t0ken", base_url=self.gateway.url, http_client=http)

                return len((await client.strategies.list()).data)

        self.assertEqual(0, asyncio.run(run()))

        with self.assertRaises(ConfigurationError):
            AsyncClient("t", ca_bundle=self.ca, http_client=httpx.AsyncClient())

    @unittest.skipUnless(HTTPX and WEBSOCKETS, "httpx and websockets are needed")
    def test_an_asynchronous_stream_uses_the_ca_bundle_for_the_session_and_the_socket(self) -> None:
        async def run() -> str:
            async with AsyncClient("t0ken", base_url=self.gateway.url, ca_bundle=self.ca) as client:
                async with client.stream("market", _quotes()) as stream:
                    return type(await stream.__anext__()).__name__

        self.assertEqual("Hello", asyncio.run(run()))


def _quotes() -> Any:
    from traderspost.streaming import Subscription

    return Subscription.quotes(["AAPL"])


class FromEnvironmentTest(unittest.TestCase):
    ENVIRONMENT = {"TRADERSPOST_TOKEN": "env-token", "TRADERSPOST_BASE_URL": "https://dev.example.test", "TRADERSPOST_GATEWAY_URL": "wss://relay.example.test:8443"}

    def test_the_plain_constructor_still_ignores_the_address_variables_and_from_env_honors_them(self) -> None:
        with mock.patch.dict("os.environ", self.ENVIRONMENT, clear=True):
            plain = Client()
            dev = Client.from_env()

        self.assertEqual("Client(base_url='https://api.traderspost.io')", repr(plain))
        self.assertIsNone(plain._gateway_url)
        self.assertEqual("Client(base_url='https://dev.example.test')", repr(dev))
        self.assertEqual("wss://relay.example.test:8443", dev._gateway_url)
        self.assertEqual("env-token", dev._api_client.configuration.access_token)

    def test_an_argument_wins_over_the_variable_and_an_empty_variable_is_not_set(self) -> None:
        with mock.patch.dict("os.environ", {**self.ENVIRONMENT, "TRADERSPOST_GATEWAY_URL": "  "}, clear=True):
            client = Client.from_env("mine", base_url="https://other.example.test", timeout=5)

        self.assertEqual("Client(base_url='https://other.example.test')", repr(client))
        self.assertEqual("mine", client._api_client.configuration.access_token)
        self.assertIsNone(client._gateway_url)

        with mock.patch.dict("os.environ", {"TRADERSPOST_TOKEN": "t", "TRADERSPOST_BASE_URL": ""}, clear=True):
            self.assertEqual("Client(base_url='https://api.traderspost.io')", repr(Client.from_env()))

    def test_from_env_reads_only_its_three_variables_and_still_needs_a_token(self) -> None:
        with mock.patch.dict("os.environ", {"TRADERSPOST_BASE_URL": "https://dev.example.test", "HTTPS_PROXY": "http://nope.invalid"}, clear=True):
            with self.assertRaises(ConfigurationError):
                Client.from_env()

    @unittest.skipUnless(HTTPX, "httpx is not installed")
    def test_the_asynchronous_client_has_the_same_helper(self) -> None:
        with mock.patch.dict("os.environ", self.ENVIRONMENT, clear=True):
            plain = AsyncClient()
            dev = AsyncClient.from_env(timeout=3)

        self.assertEqual("AsyncClient(base_url='https://api.traderspost.io')", repr(plain))
        self.assertEqual("AsyncClient(base_url='https://dev.example.test')", repr(dev))
        self.assertEqual("wss://relay.example.test:8443", dev._client._gateway_url)

@unittest.skipUnless(OPENSSL, "the openssl command is needed to make a throwaway authority")
class TlsFailureAfterSendingTest(unittest.TestCase):
    """A TLS error that comes after the request was read: the write may have been applied."""

    def setUp(self) -> None:
        self.authority = Authority()
        self.addCleanup(self.authority.close)
        self.context = self.authority.server_context()
        self.listener = socket.socket()
        self.listener.bind(("127.0.0.1", 0))
        self.listener.listen(8)
        self.addCleanup(self.listener.close)
        self.answer = b""

        def serve() -> None:
            while True:
                try:
                    connection, _ = self.listener.accept()
                except OSError:
                    return

                raw = connection.dup()
                with raw, self.context.wrap_socket(connection, server_side=True) as secured:
                    secured.recv(65536)

                    if self.answer:
                        secured.sendall(self.answer)

                    raw.sendall(b"\x17\x03\x03\x00\x20" + b"x" * 32)  # a record that does not decrypt
                    raw.recv(1)

        threading.Thread(target=serve, daemon=True).start()

    def fail_a_write(self) -> APIConnectionError:
        url = f"https://127.0.0.1:{self.listener.getsockname()[1]}"

        with Client("t0ken", base_url=url, ca_bundle=str(self.authority.ca_file), timeout=60) as client:
            with self.assertRaises(APIConnectionError) as caught:
                client.orders.cancel_all("00000000-0000-4000-8000-000000000000")

        return caught.exception

    def test_before_the_answer(self) -> None:
        error = self.fail_a_write()

        self.assertEqual((False, True), (error.retryable, error.outcome_unknown))

    def test_while_the_body_is_read(self) -> None:
        self.answer = b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 100\r\n\r\n{"
        error = self.fail_a_write()

        self.assertEqual((False, True), (error.retryable, error.outcome_unknown))



def another() -> ssl.SSLCertVerificationError:
    error = ssl.SSLCertVerificationError("another client's")
    error.verify_message = "self signed certificate"

    return error


@unittest.skipUnless(OPENSSL, "needs the openssl command line")
class AnotherErrorsCertificateTest(unittest.IsolatedAsyncioTestCase):
    """An order placed while another certificate error is being handled: only what happened to the order itself says whether it was sent."""

    def setUp(self) -> None:
        self.authority = Authority()
        self.addCleanup(self.authority.close)
        self.requests: List[bytes] = []
        listener = socket.socket()
        listener.bind(("127.0.0.1", 0))
        listener.listen(4)
        self.addCleanup(listener.close)
        self.url = f"https://127.0.0.1:{listener.getsockname()[1]}"
        context = self.authority.server_context()

        def serve() -> None:
            while True:
                try:
                    connection, _ = listener.accept()
                except OSError:
                    return

                with context.wrap_socket(connection, server_side=True) as tls_socket:
                    self.requests.append(tls_socket.recv(65536))
                    socket.socket.send(tls_socket, b"not a TLS record " * 8)  # past the TLS layer: the answer cannot be read

        threading.Thread(target=serve, daemon=True).start()

    def assert_unknown(self, error: APIConnectionError) -> None:
        self.assertTrue(self.requests, "the order reached the server")
        self.assertEqual((False, True), (error.retryable, error.outcome_unknown))
        self.assertNotIn("not trusted", str(error))

    def test_the_synchronous_client(self) -> None:
        client = Client("t0ken", base_url=self.url, ca_bundle=str(self.authority.ca_file))

        try:
            raise another()
        except ssl.SSLCertVerificationError:
            with self.assertRaises(APIConnectionError) as raised:
                client.strategies.enable("00000000-0000-0000-0000-000000000001")

        self.assert_unknown(raised.exception)

    @unittest.skipUnless(HTTPX, "httpx is not installed")
    async def test_the_asynchronous_client(self) -> None:
        async with AsyncClient("t0ken", base_url=self.url, ca_bundle=str(self.authority.ca_file)) as client:
            try:
                raise another()
            except ssl.SSLCertVerificationError:
                with self.assertRaises(APIConnectionError) as raised:
                    await client.strategies.enable("00000000-0000-0000-0000-000000000001")

        self.assert_unknown(raised.exception)


if __name__ == "__main__":
    unittest.main()
