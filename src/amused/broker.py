"""Local status service and duplex provider connection."""

import asyncio
import contextlib
import errno
import fcntl
import logging
import os
from pathlib import Path
import socket
import stat
import struct
import time

from .listener import accept_retry_delay
from .wire import WireError, recv_frame, recv_frame_async, send_frame, send_frame_async


LOG = logging.getLogger(__name__)
IO_TIMEOUT = 10
MAX_CONNECTIONS = 64
MAX_PENDING_CALLS = 64
SUPPORTED_OPERATIONS = frozenset({"status.get"})


class RpcError(Exception):
    def __init__(self, code, message, data=None):
        super().__init__(message)
        self.code = code
        self.data = data


def _request(rid, method, params):
    return {"jsonrpc": "2.0", "id": rid, "method": method, "params": params}


def _result(message, rid):
    if (message.get("jsonrpc") != "2.0" or message.get("id") != rid
            or "method" in message or ("result" in message) == ("error" in message)):
        raise WireError("invalid RPC response")
    if "error" in message:
        error = message["error"]
        if (not isinstance(error, dict) or type(error.get("code")) is not int
                or not isinstance(error.get("message"), str)):
            raise WireError("invalid RPC error")
        raise RpcError(error["code"], error["message"], error.get("data"))
    return message["result"]


def _peer_number(rid):
    if not isinstance(rid, str) or not rid.startswith("p") or not 2 <= len(rid) <= 21:
        raise WireError("invalid peer request ID")
    digits = rid[1:]
    if not digits.isascii() or not digits.isdecimal() or digits.startswith("0"):
        raise WireError("invalid peer request ID")
    number = int(digits)
    if number >= 1 << 64:
        raise WireError("peer request ID overflow")
    return number


class Peer:
    """The sole socket reader resolves replies independently of provider handlers."""

    def __init__(self, sock, status, can_provide, *, operations=SUPPORTED_OPERATIONS):
        self.socket = sock
        self.status = status
        self.can_provide = can_provide
        self.operations = SUPPORTED_OPERATIONS.intersection(operations)
        self.role = None
        self.write_lock = asyncio.Lock()
        self.pending = {}
        self.core_number = 0
        self.peer_number = 0

    async def _write(self, message):
        async with asyncio.timeout(IO_TIMEOUT), self.write_lock:
            await send_frame_async(self.socket, message)

    async def call(self, method, params, *, timeout=IO_TIMEOUT):
        if self.role != "provider":
            raise WireError("peer did not register as a provider")
        async with asyncio.timeout(timeout):
            # Assign IDs under the writer lock so sequence and wire order agree.
            async with self.write_lock:
                if len(self.pending) >= MAX_PENDING_CALLS:
                    raise RpcError(-32000, "too many unanswered calls", {"kind": "busy"})
                self.core_number += 1
                rid = f"c{self.core_number}"
                waiter = asyncio.get_running_loop().create_future()
                self.pending[rid] = waiter
                try:
                    await send_frame_async(self.socket, _request(rid, method, params))
                except WireError:
                    # Encoding rejected our request before writing any bytes.
                    self.pending.pop(rid, None)
                    raise
                except BaseException:
                    self.pending.pop(rid, None)
                    self.socket.shutdown(socket.SHUT_RDWR)
                    raise
            # A timeout cancels the waiter. Keep its ID until the reader drains
            # the late reply or the connection closes.
            return await waiter

    async def read_one(self):
        message, fd = await recv_frame_async(self.socket)
        if fd is not None:
            os.close(fd)
            raise WireError("unexpected descriptor on broker input")
        rid = message.get("id")
        if "method" not in message:
            waiter = self.pending.pop(rid, None) if isinstance(rid, str) else None
            if waiter is None:
                raise WireError("unmatched RPC response")
            try:
                result = _result(message, rid)
            except (WireError, RpcError) as exc:
                if not waiter.cancelled():
                    waiter.set_exception(exc)
                if isinstance(exc, WireError):
                    raise
            else:
                if not waiter.cancelled():
                    waiter.set_result(result)
            return
        if message.get("jsonrpc") != "2.0":
            raise WireError("invalid RPC version")
        if (not isinstance(message["method"], str) or not message["method"]
                or "result" in message or "error" in message):
            raise WireError("malformed RPC request")
        if "id" not in message:
            if self.role is None:
                raise WireError("hello required before notifications")
            if not isinstance(message.get("params", {}), dict):
                raise WireError("notification params must be an object")
            # No operation in this milestone consumes peer notifications.
            # Late transfer controls and unknown notifications have no reply.
            return
        number = _peer_number(rid)
        if number <= self.peer_number:
            raise WireError("out-of-order or malformed request")
        self.peer_number = number
        reply = {"jsonrpc": "2.0", "id": rid}
        try:
            reply["result"] = self._dispatch(message["method"], message.get("params", {}))
        except RpcError as exc:
            reply["error"] = {"code": exc.code, "message": str(exc)}
            if exc.data is not None:
                reply["error"]["data"] = exc.data
        await self._write(reply)

    def _dispatch(self, method, params):
        if not isinstance(params, dict):
            raise RpcError(-32602, "expected an object for params")
        if self.role is None:
            if method != "hello":
                raise RpcError(-32001, "hello required")
            if type(params.get("version")) is not int or params["version"] != 1:
                raise RpcError(-32002, "unsupported version")
            role = params.get("role")
            if role not in ("client", "provider"):
                raise RpcError(-32602, "unknown role")
            if role == "provider" and not self.can_provide:
                raise RpcError(-32003, "provider role denied")
            self.role = role
            return {"version": 1, "role": role, "grants": {"operations": sorted(self.operations)}}
        if method not in SUPPORTED_OPERATIONS:
            raise RpcError(-32601, "unknown method")
        if method not in self.operations:
            raise RpcError(-32003, "operation denied")
        if params:
            raise RpcError(-32602, "status.get expects empty params")
        return self.status()

    def disconnected(self):
        for future in self.pending.values():
            if not future.done():
                future.cancel()


async def _handle(sock, status, provider_uids, on_provider):
    with sock:
        creds = sock.getsockopt(socket.SOL_SOCKET, socket.SO_PEERCRED, struct.calcsize("iII"))
        _, uid, _ = struct.unpack("iII", creds)
        peer = Peer(sock, status, uid in provider_uids and on_provider is not None)
        service = None
        try:
            async with asyncio.timeout(IO_TIMEOUT):
                while peer.role is None:
                    await peer.read_one()
            if peer.role == "provider":
                async def run_provider():
                    try:
                        await on_provider(peer)
                    finally:
                        sock.shutdown(socket.SHUT_RDWR)
                service = asyncio.create_task(run_provider())
            while True:
                # The handshake and individual frames have deadlines. A
                # negotiated connection can remain idle between requests.
                await peer.read_one()
        except (OSError, EOFError, WireError, TimeoutError) as exc:
            if isinstance(exc, WireError):
                # A callback can catch its error and run before service cleanup.
                sock.shutdown(socket.SHUT_RDWR)
            LOG.debug("local peer closed (%s)", type(exc).__name__)
        finally:
            peer.disconnected()
            if service:
                # Deliver a final reply even if EOF followed in the same read cycle.
                await asyncio.sleep(0)
                if not service.done():
                    service.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await service


@contextlib.contextmanager
def _listener(path):
    # Hold the lock through cleanup. A second daemon must not unlink a live socket.
    lock = os.open(str(path) + ".lock", os.O_CREAT | os.O_NOFOLLOW | os.O_RDWR, 0o600)
    try:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        try:
            old = path.lstat()
        except FileNotFoundError:
            old = None
        if old is not None:
            if not stat.S_ISSOCK(old.st_mode) or old.st_uid != os.geteuid():
                raise FileExistsError(f"refusing to replace {path}")
            with socket.socket(socket.AF_UNIX) as probe:
                probe.settimeout(1)
                if probe.connect_ex(str(path)) != errno.ECONNREFUSED:
                    raise OSError(f"socket already in use: {path}")
            path.unlink()
        with socket.socket(socket.AF_UNIX) as sock:
            sock.bind(str(path))
            try:
                path.chmod(0o660)
                sock.listen()
                sock.setblocking(False)
                yield sock
            finally:
                path.unlink(missing_ok=True)
    finally:
        os.close(lock)


@contextlib.asynccontextmanager
async def serve_local(path, status_callback, *, provider_uids=(), on_provider=None):
    """Serve status to peers admitted by the socket ACL. Provider access is opt-in."""
    path = Path(path)
    clients = set()
    with _listener(path) as listener:
        def finished(task):
            clients.discard(task)
            if not task.cancelled() and task.exception() is not None:
                LOG.error("local peer handler failed (%s)", type(task.exception()).__name__)

        async def accept():
            while True:
                try:
                    sock, _ = await asyncio.get_running_loop().sock_accept(listener)
                except OSError as exc:
                    await asyncio.sleep(accept_retry_delay(exc))
                    continue
                if len(clients) >= MAX_CONNECTIONS:
                    sock.close()
                    continue
                task = asyncio.create_task(_handle(sock, status_callback, provider_uids, on_provider))
                clients.add(task)
                task.add_done_callback(finished)

        try:
            async with asyncio.TaskGroup() as group:
                pump = group.create_task(accept())
                try:
                    yield
                finally:
                    pump.cancel()
        finally:
            for task in clients:
                task.cancel()
            await asyncio.gather(*clients, return_exceptions=True)


class _StatusIO:
    """Use one monotonic budget for connect, hello, and the status exchange."""

    def __init__(self, sock):
        self.sock = sock
        self.deadline = time.monotonic() + IO_TIMEOUT

    def set_remaining_timeout(self):
        remaining = self.deadline - time.monotonic()
        if remaining <= 0:
            raise TimeoutError("status deadline exceeded")
        self.sock.settimeout(remaining)

    def recvmsg(self, *args):
        self.set_remaining_timeout()
        return self.sock.recvmsg(*args)

    def send(self, data):
        self.set_remaining_timeout()
        return self.sock.send(data)


def _status_call(stream, rid, method, params):
    send_frame(stream, _request(rid, method, params))
    reply, fd = recv_frame(stream)
    if fd is not None:
        os.close(fd)
        raise WireError("unexpected descriptor on status response")
    return _result(reply, rid)


def _check_status_hello(result):
    if (not isinstance(result, dict) or type(result.get("version")) is not int
            or result["version"] != 1 or result.get("role") != "client"):
        raise WireError("expected a version 1 client hello response")
    grants = result.get("grants")
    operations = grants.get("operations") if isinstance(grants, dict) else None
    if (not isinstance(operations, list)
            or any(not isinstance(name, str) or not name for name in operations)):
        raise WireError("hello grants.operations must be an array of operation names")
    if "status.get" not in operations:
        raise RpcError(-32003, "status.get not granted")


def read_status(path):
    with socket.socket(socket.AF_UNIX) as sock:
        stream = _StatusIO(sock)
        stream.set_remaining_timeout()
        sock.connect(str(path))
        hello = _status_call(stream, "p1", "hello", {"version": 1, "role": "client"})
        _check_status_hello(hello)
        return _status_call(stream, "p2", "status.get", {})
