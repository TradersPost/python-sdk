"""Behind a proxy, an order that reached it is never called unsent. Both clients, plain HTTP and through a ``CONNECT`` tunnel."""

import importlib.util
import os
import socket
import ssl
import threading
import unittest
from typing import Any, List, Optional
from unittest import mock

import urllib3
from tls import OPENSSL, Authority

from traderspost import APIConnectionError, APITimeoutError, AsyncClient, Client
from traderspost.client import _sent_nothing
from traderspost.models import CreateOrderInput

HTTPX = importlib.util.find_spec("httpx") is not None
ORDER_ID = "00000000-0000-4000-8000-000000000000"
ORDER = CreateOrderInput(symbol="AAPL", side="buy", order_type="market", quantity="1")
HOST = "127.0.0.1:9"  # never reached: the proxy answers for it


class DroppingProxy:
    """Reads a request and closes without an answer. With ``context`` it opens the ``CONNECT`` tunnel first and is the server inside it."""

    def __init__(self, context: Optional[ssl.SSLContext] = None) -> None:
        self.context = context
        self.requests: List[bytes] = []
        self.listener = socket.socket()
        self.listener.bind(("127.0.0.1", 0))
        self.listener.listen(8)
        self.url = f"http://127.0.0.1:{self.listener.getsockname()[1]}"
        threading.Thread(target=self._serve, daemon=True).start()

    @staticmethod
    def _read(connection: socket.socket) -> bytes:
        data = b""

        while b"\r\n\r\n" not in data:
            piece = connection.recv(65536)

            if not piece:
                break

            data += piece

        return data

    def _serve(self) -> None:
        while True:
            try:
                connection, _ = self.listener.accept()
            except OSError:
                return

            with connection:
                connection.settimeout(5)

                if self.context is None:
                    self.requests.append(self._read(connection))
                    continue

                self._read(connection)  # the CONNECT
                connection.sendall(b"HTTP/1.1 200 Connection established\r\n\r\n")

                with self.context.wrap_socket(connection, server_side=True) as tunnel:
                    self.requests.append(self._read(tunnel))

    def close(self) -> None:
        self.listener.close()


HELD: List[socket.socket] = []  # bound and not listening: a connection is refused, and nobody else is given the port


def refusing() -> str:
    """The address of a proxy that refuses the connection."""
    taken = socket.socket()
    taken.bind(("127.0.0.1", 0))
    HELD.append(taken)

    return f"http://127.0.0.1:{taken.getsockname()[1]}"


@unittest.skipUnless(OPENSSL, "needs the openssl command line")
class ProxyTest(unittest.IsolatedAsyncioTestCase):
    authority: Authority

    @classmethod
    def setUpClass(cls) -> None:
        cls.authority = Authority()
        cls.addClassCleanup(cls.authority.close)

    def proxy(self, tunnel: bool) -> DroppingProxy:
        proxy = DroppingProxy(self.authority.server_context() if tunnel else None)
        self.addCleanup(proxy.close)

        return proxy

    @staticmethod
    def base(tunnel: bool) -> str:
        return f"{'https' if tunnel else 'http'}://{HOST}"

    def pool(self, proxy: str) -> urllib3.ProxyManager:
        pool = urllib3.ProxyManager(proxy, ca_certs=str(self.authority.ca_file))
        self.addCleanup(pool.clear)

        return pool

    def test_an_order_through_a_urllib3_proxy_that_drops_it_is_unknown(self) -> None:
        for tunnel in (False, True):
            with self.subTest(tunnel=tunnel):
                proxy = self.proxy(tunnel)

                with self.assertRaises((APIConnectionError, APITimeoutError)) as raised:
                    Client("t0ken", base_url=self.base(tunnel), http_client=self.pool(proxy.url)).orders.create(ORDER_ID, ORDER)

                self.assertRegex(proxy.requests[0], rb"^POST \S*/v1/")
                self.assertEqual((False, True), (raised.exception.retryable, raised.exception.outcome_unknown))

    def test_only_a_connection_to_the_proxy_that_never_opened_counts_as_nothing_sent(self) -> None:
        for tunnel in (False, True):
            for proxy, expected in ((self.proxy(tunnel).url, False), (refusing(), True)):
                with self.subTest(tunnel=tunnel, refused=expected):
                    try:
                        self.pool(proxy).request("POST", self.base(tunnel) + "/v1/orders", body=b"{}", retries=False)
                    except urllib3.exceptions.HTTPError as error:
                        self.assertEqual(expected, _sent_nothing(error), repr(error))
                    else:
                        self.fail("the proxy answered")

    @unittest.skipUnless(HTTPX, "httpx is not installed: pip install 'traderspost[async]'")
    async def test_the_async_client_behind_the_proxy_of_the_environment(self) -> None:
        for tunnel in (False, True):
            for proxy, refused in ((self.proxy(tunnel), False), (None, True)):
                with self.subTest(tunnel=tunnel, refused=refused):
                    address = refusing() if proxy is None else proxy.url
                    environment: Any = {"HTTP_PROXY": address, "HTTPS_PROXY": address, "NO_PROXY": "", "no_proxy": "", "http_proxy": address, "https_proxy": address}

                    with mock.patch.dict(os.environ, environment):
                        async with AsyncClient("t0ken", base_url=self.base(tunnel), ca_bundle=str(self.authority.ca_file)) as client:
                            with self.assertRaises((APIConnectionError, APITimeoutError)) as raised:
                                await client.orders.create(ORDER_ID, ORDER)

                    self.assertEqual((refused, not refused), (raised.exception.retryable, raised.exception.outcome_unknown))

                    if proxy is not None:
                        self.assertIn(b"POST ", proxy.requests[0])


if __name__ == "__main__":
    unittest.main()
