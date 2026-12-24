"""An HTTP server on the loopback address that closes at once: it waits for a connection, never for a poll interval."""

import socket
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any, Type


class LocalServer(ThreadingHTTPServer):
    """Serves on its own thread from the moment it is made until ``close()``."""

    daemon_threads = True

    def __init__(self, handler: Type[BaseHTTPRequestHandler]) -> None:
        super().__init__(("127.0.0.1", 0), handler)
        self._closing = False
        self._thread = threading.Thread(target=self._accept, daemon=True)
        self._thread.start()

    def _accept(self) -> None:
        while not self._closing:
            self.handle_request()  # blocks until a connection arrives, as there is no timeout

    def verify_request(self, request: Any, client_address: Any) -> bool:
        return not self._closing

    def close(self) -> None:
        self._closing = True

        with socket.create_connection(self.server_address[:2], timeout=60):  # wakes the accept
            self._thread.join()

        self.server_close()
