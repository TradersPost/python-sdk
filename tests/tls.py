"""A throwaway certificate authority and a server certificate for 127.0.0.1, made with the openssl command line (tests that need it skip without it)."""

import asyncio
import shutil
import ssl
import subprocess
import tempfile
from pathlib import Path
from typing import Any, Dict, Optional

OPENSSL = shutil.which("openssl")


class Authority:
    def __init__(self) -> None:
        assert OPENSSL is not None
        self.directory = tempfile.TemporaryDirectory()
        root = Path(self.directory.name)
        self.ca_file = root / "ca.pem"
        self._run(
            "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-keyout", str(root / "ca.key"), "-out", str(self.ca_file), "-days", "2", "-subj", "/CN=SDK test CA",
            "-addext", "basicConstraints=critical,CA:TRUE", "-addext", "keyUsage=critical,keyCertSign,cRLSign", "-addext", "subjectKeyIdentifier=hash",
        )
        self._run("req", "-newkey", "rsa:2048", "-nodes", "-keyout", str(root / "server.key"), "-out", str(root / "server.csr"), "-subj", "/CN=127.0.0.1")
        (root / "san.cnf").write_text("subjectAltName=IP:127.0.0.1,DNS:localhost\nauthorityKeyIdentifier=keyid\nbasicConstraints=CA:FALSE\n")
        self._run(
            "x509", "-req", "-in", str(root / "server.csr"), "-CA", str(self.ca_file), "-CAkey", str(root / "ca.key"), "-CAcreateserial",
            "-out", str(root / "server.pem"), "-days", "2", "-extfile", str(root / "san.cnf"),
        )
        self.server_cert = root / "server.pem"
        self.server_key = root / "server.key"

    def _run(self, *arguments: str) -> None:
        subprocess.run([OPENSSL or "openssl", *arguments], check=True, capture_output=True)

    def server_context(self) -> ssl.SSLContext:
        context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        context.load_cert_chain(str(self.server_cert), str(self.server_key))

        return context

    def client_context(self, cafile: Optional[Path] = None) -> ssl.SSLContext:
        return ssl.create_default_context(cafile=str(cafile or self.ca_file))

    def close(self) -> None:
        self.directory.cleanup()


def tolerate_refused_handshakes(loop: asyncio.AbstractEventLoop) -> None:
    """On a test server's loop: a client that refuses the certificate ends the handshake with a reset, which asyncio reports on the server as
    "Error on transport creation for incoming connection". That is the point of those tests, so exactly that report is dropped; any other is shown."""

    def handle(running: asyncio.AbstractEventLoop, context: Dict[str, Any]) -> None:
        if context.get("message") == "Error on transport creation for incoming connection" and isinstance(context.get("exception"), ConnectionResetError):
            return

        running.default_exception_handler(context)

    loop.set_exception_handler(handle)
