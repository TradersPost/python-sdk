"""One deadline for the whole answer on urllib3. Its timeouts bound each read, so headers that arrive a byte at a time are never cut: here
the socket is shut down when the deadline passes, which also leaves no request running behind the error."""

import socket
import threading
import time
from contextlib import contextmanager
from contextvars import ContextVar
from typing import Any, Iterator, Optional

import urllib3
from urllib3.exceptions import ConnectTimeoutError

_DEADLINE: ContextVar[Optional[float]] = ContextVar("traderspost_deadline", default=None)


class Abort:
    """Cuts the request of one call from another thread: its socket is shut down, which wakes the read. Only a connection the SDK made
    reports its socket, so a request on a pool of the caller runs to its own end."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._socket: Any = None
        self._aborted = False

    def watch(self, sock: Any) -> None:
        with self._lock:
            self._socket = sock

            if self._aborted:
                _shut_down(sock)

    def abort(self) -> None:
        with self._lock:
            self._aborted = True
            _shut_down(self._socket)


_ABORT: ContextVar[Optional[Abort]] = ContextVar("traderspost_abort", default=None)


@contextmanager
def abortable(abort: Abort) -> Iterator[None]:
    """Lets ``abort`` cut the requests sent inside."""
    token = _ABORT.set(abort)

    try:
        yield
    finally:
        _ABORT.reset(token)
        abort.watch(None)  # the connection goes back to the pool: it is no longer this call's to cut


def _shut_down(sock: Any) -> None:
    if sock is None:
        return

    try:
        socket.socket.shutdown(sock, socket.SHUT_RDWR)  # wakes the read; the TLS object is left to the reader
    except OSError:
        pass


@contextmanager
def until(deadline: Optional[float]) -> Iterator[None]:
    """Bounds the wait for the start of the answers asked for inside, by ``time.monotonic()``."""
    token = _DEADLINE.set(deadline)

    try:
        yield
    finally:
        _DEADLINE.reset(token)


def _cut_at_the_deadline(connection: Any, start: Any) -> Any:
    deadline = _DEADLINE.get()
    sock = connection.sock
    abort = _ABORT.get()

    if abort is not None:
        abort.watch(sock)

    if deadline is None or sock is None:
        return start()

    expired = threading.Event()

    def expire() -> None:
        expired.set()
        _shut_down(sock)

    timer = threading.Timer(min(max(deadline - time.monotonic(), 0.0), threading.TIMEOUT_MAX), expire)
    timer.daemon = True
    timer.start()

    try:
        response = start()
    except Exception:
        if not expired.is_set():
            raise
    else:
        if not expired.is_set():  # headers cut short can still parse, so what was read after the deadline is dropped
            return response

        response.close()
    finally:
        timer.cancel()

    raise TimeoutError("The answer did not start in time.")


def _opening(connection: Any, connect: Any) -> None:
    """A timeout while the connection opens is a connect timeout: nothing was sent. urllib3 reads one of the TLS handshake as a read
    timeout, after which a write may have been applied."""
    try:
        connect()
    except socket.timeout as slow:
        raise ConnectTimeoutError(connection, "The connection did not open in time.") from slow


class _HTTPConnection(urllib3.connection.HTTPConnection):
    def getresponse(self) -> Any:
        return _cut_at_the_deadline(self, super().getresponse)


class _HTTPSConnection(urllib3.connection.HTTPSConnection):
    def connect(self) -> None:
        _opening(self, super().connect)

    def getresponse(self) -> Any:
        return _cut_at_the_deadline(self, super().getresponse)


class _HTTPPool(urllib3.HTTPConnectionPool):
    ConnectionCls = _HTTPConnection


class _HTTPSPool(urllib3.HTTPSConnectionPool):
    ConnectionCls = _HTTPSConnection


def bounded(pool_manager: Any) -> Any:
    """``pool_manager``, one the SDK made, with connections that obey :func:`until`. A pool of the caller is left as it is."""
    pool_manager.pool_classes_by_scheme = {"http": _HTTPPool, "https": _HTTPSPool}

    return pool_manager
