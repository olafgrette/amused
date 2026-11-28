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
import subprocess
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


class PeerWriteError(ConnectionError):
    """No further frame can be written safely on this socket."""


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

    def __init__(self, sock, status, can_provide, *, operations=SUPPORTED_OPERATIONS, api=None,
                 uid=None, namespaces=frozenset()):
        self.socket = sock
        self.status = status
        self.can_provide = can_provide
        self.api = api
        self.uid = uid
        self.namespaces = namespaces
        self.description_revision = 0
        self.description_changed = asyncio.Event()
        self.description_changed.set()
        supported = api.operations if api else SUPPORTED_OPERATIONS
        self.operations = supported.intersection(operations)
        self.role = None
        self.write_lock = asyncio.Lock()
        self.pending = {}
        self.core_number = 0
        self.peer_number = 0
        self.tasks = set()
        self.transfers = None
        self.awaiting_reply = set()
        self.closed = False

    def session(self):
        if self.api is None or self.closed:
            raise RpcError(-32004, "no registered Muse session", {"kind": "unavailable"})
        return self.api.session()

    def spawn(self, coro):
        if self.closed:
            coro.close()
            raise PeerWriteError("control connection closed")
        if len(self.tasks) >= MAX_PENDING_CALLS:
            coro.close()
            raise RpcError(-32000, "peer capacity reached", {"kind": "busy"})
        task = asyncio.create_task(coro)
        self.tasks.add(task)
        task.add_done_callback(self._task_finished)
        return task

    def _task_finished(self, task):
        self.tasks.discard(task)
        if not task.cancelled() and (exc := task.exception()) is not None:
            LOG.debug("local peer operation ended (%s)", type(exc).__name__)
            # A writer failure can strand other requests with a partial frame.
            with contextlib.suppress(OSError):
                self.socket.shutdown(socket.SHUT_RDWR)

    async def _write(self, message, fd=None):
        try:
            async with asyncio.timeout(IO_TIMEOUT), self.write_lock:
                handoff, fd = fd, None
                try:
                    await send_frame_async(self.socket, message, handoff)
                except (OSError, asyncio.CancelledError) as exc:
                    with contextlib.suppress(OSError):
                        self.socket.shutdown(socket.SHUT_RDWR)
                    if isinstance(exc, asyncio.CancelledError):
                        raise
                    raise PeerWriteError("control writer interrupted") from exc
        except TimeoutError as exc:
            # Even before byte zero, losing a required reply or terminal frame
            # leaves the other peer waiting on an otherwise healthy connection.
            self.close()
            raise PeerWriteError("control writer deadline expired") from exc
        finally:
            if fd is not None:
                os.close(fd)

    async def reply(self, rid, result, fd=None):
        await self._write({"jsonrpc": "2.0", "id": rid, "result": result}, fd)
        self.awaiting_reply.discard(rid)

    async def error(self, rid, code, message, data=None):
        error = {"code": code, "message": message}
        if data is not None:
            error["data"] = data
        await self._write({"jsonrpc": "2.0", "id": rid, "error": error})

    async def notify(self, method, params):
        await self._write({"jsonrpc": "2.0", "method": method, "params": params})

    async def _run_operation(self, rid, method, params):
        self.awaiting_reply.add(rid)
        try:
            await self.api.handle(self, rid, method, params)
        except PeerWriteError:
            raise
        except RpcError as exc:
            if rid in self.awaiting_reply:
                await self.error(rid, exc.code, str(exc), exc.data)
        except WireError as exc:
            # Local reply encoding failed before reaching the socket.
            if rid in self.awaiting_reply:
                await self.error(rid, -32603, str(exc), {"kind": "invalid_result"})
        except Exception as exc:
            LOG.error("operator method %s raised %s", method, type(exc).__name__)
            if rid in self.awaiting_reply:
                await self.error(rid, -32603, "operator method failed", {"kind": "internal"})
        finally:
            self.awaiting_reply.discard(rid)

    async def call(self, method, params, *, timeout=IO_TIMEOUT, before_send=None):
        """Run before_send synchronously under the writer lock, before encoding or sending."""
        if self.role != "provider":
            raise WireError("peer did not register as a provider")
        async with asyncio.timeout(timeout):
            # Assign IDs under the writer lock so sequence and wire order agree.
            async with self.write_lock:
                if self.closed:
                    raise RpcError(-32004, "provider disconnected", {"kind": "unavailable"})
                if len(self.pending) >= MAX_PENDING_CALLS:
                    raise RpcError(-32000, "too many unanswered calls", {"kind": "busy"})
                if before_send is not None:
                    before_send()
                self.core_number += 1
                rid = f"c{self.core_number}"
                waiter = asyncio.get_running_loop().create_future()
                self.pending[rid] = waiter
                try:
                    await send_frame_async(self.socket, _request(rid, method, params))
                except WireError as exc:
                    # Encoding rejected our request before writing any bytes.
                    self.pending.pop(rid, None)
                    if before_send is not None:
                        raise RpcError(-32602, "unavailable: invalid provider request",
                                       {"kind": "unavailable"}) from exc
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
        if self.closed:
            raise EOFError("local peer revoked")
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
            if self.transfers and message["method"] in ("transfer.cancel", "transfer.source_done"):
                self.transfers.control(message["method"], message.get("params", {}))
            if self.role == "provider" and message["method"] == "provider.commands_changed":
                self.withdraw_commands()
            return
        number = _peer_number(rid)
        if number <= self.peer_number:
            raise WireError("out-of-order or malformed request")
        self.peer_number = number
        reply = {"jsonrpc": "2.0", "id": rid}
        try:
            method = message["method"]
            params = message.get("params", {})
            if self.role and self.api and method in self.api.methods:
                if not isinstance(params, dict):
                    raise RpcError(-32602, "expected an object for params")
                if method == "transfer.open":
                    self.api.start_transfer(self, rid, params)
                else:
                    if method not in self.operations:
                        raise RpcError(-32003, "operation denied", {"kind": "denied"})
                    self.spawn(self._run_operation(rid, method, params))
                return
            reply["result"] = self._dispatch(method, params)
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
            grants = {"operations": sorted(self.operations)}
            if role == "provider" and self.namespaces:
                grants["namespaces"] = sorted(self.namespaces)
            return {"version": 1, "role": role, "grants": grants}
        if method not in SUPPORTED_OPERATIONS:
            raise RpcError(-32601, "unknown method")
        if method not in self.operations:
            raise RpcError(-32003, "operation denied")
        if params:
            raise RpcError(-32602, "status.get expects empty params")
        return self.status()

    def request_description(self):
        """Fence older replies before scheduling the next provider.describe."""
        self.description_revision += 1
        self.description_changed.set()

    def withdraw_commands(self):
        providers = getattr(self.api, "providers", None)
        if self.role == "provider" and providers is not None:
            providers.withdraw(self)
            self.request_description()

    def disconnected(self):
        if self.closed:
            return
        self.closed = True
        self.withdraw_commands()
        for future in self.pending.values():
            if not future.done():
                future.cancel()

    def close(self):
        self.disconnected()
        with contextlib.suppress(OSError):
            self.socket.shutdown(socket.SHUT_RDWR)


async def _handle(peer, on_provider):
    with peer.socket as sock:
        service = None
        try:
            async with asyncio.timeout(IO_TIMEOUT):
                while peer.role is None:
                    await peer.read_one()
            if peer.role == "provider" and on_provider is not None:
                async def run_provider():
                    try:
                        await on_provider(peer)
                    finally:
                        with contextlib.suppress(OSError):
                            sock.shutdown(socket.SHUT_RDWR)
                service = asyncio.create_task(run_provider())
            while True:
                # The handshake and individual frames have deadlines. A
                # negotiated connection can remain idle between requests.
                await peer.read_one()
        except (OSError, EOFError, WireError, TimeoutError) as exc:
            LOG.debug("local peer closed (%s)", type(exc).__name__)
        finally:
            peer.close()
            tasks = list(peer.tasks)
            for task in tasks:
                task.cancel()
            if tasks:
                _, pending = await asyncio.wait(tasks, timeout=IO_TIMEOUT)
                for task in pending:
                    task.cancel()
                if pending:
                    LOG.warning("%d operator tasks exceeded their cleanup deadline", len(pending))
            if peer.transfers:
                await peer.transfers.close()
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


def _peer_uid(sock):
    _, uid, _ = struct.unpack("iII", sock.getsockopt(
        socket.SOL_SOCKET, socket.SO_PEERCRED, struct.calcsize("iII")))
    return uid


async def _set_acl(path, option, entries):
    command = ["setfacl", option, entries, "--", path]
    process = await asyncio.create_subprocess_exec(*command)
    try:
        async with asyncio.timeout(5):
            if await process.wait():
                raise subprocess.CalledProcessError(process.returncode, command)
    finally:
        # Reap the child before releasing the listener lock. It must never
        # change an ACL on a replacement daemon's socket.
        if process.returncode is None:
            with contextlib.suppress(ProcessLookupError):
                process.kill()
            await process.wait()


class _SocketACL:
    def __init__(self, path):
        self.path = path
        self.installed = {}
        self.wanted = None
        self.task = None

    def replace(self, wanted, group):
        self.wanted = wanted
        if self.task is None or self.task.done():
            self.task = group.create_task(self.reconcile())
        # A caller may stop waiting. The socket owner still owes the update.
        return asyncio.shield(self.task)

    async def reconcile(self):
        while self.wanted is not None:
            wanted, self.wanted = self.wanted, None
            confirmed = {uid for uid, granted in self.installed.items() if granted}
            for option, uids in (("-x", self.installed.keys() - wanted), ("-m", wanted - confirmed)):
                if not uids:
                    continue
                suffix = ":rw" if option == "-m" else ""
                entries = ",".join(f"u:{uid}{suffix}" for uid in sorted(uids))
                try:
                    await _set_acl(self.path, option, entries)
                except (OSError, subprocess.SubprocessError) as exc:
                    # The filesystem may have changed even after a timeout.
                    self.installed.update(dict.fromkeys(uids, False))
                    action = "grant" if option == "-m" else "remove"
                    LOG.error("could not %s local socket ACL entries: %s", action, exc)
                else:
                    if option == "-m":
                        self.installed.update(dict.fromkeys(uids, True))
                    else:
                        for uid in uids:
                            del self.installed[uid]
                if self.wanted is not None:
                    break  # Plan the next batch from the most recent grants.


@contextlib.asynccontextmanager
async def serve_local(path, status_callback, *, provider_uids=(), on_provider=None,
                      api=None, operator_uid=None, provider_grants=None):
    """Yield a synchronous grant replacer. Await its return value to wait for socket ACLs."""
    path = Path(path)
    clients = {}
    grants = {}
    acl = _SocketACL(path)
    providers = getattr(api, "providers", None)
    if on_provider is None and providers is not None:
        on_provider = api.inspect_provider
    with _listener(path) as listener:

        def replace_grants(replacement):
            nonlocal grants
            grants = {uid: frozenset(namespaces) for uid, namespaces in replacement.items()}
            for peer in clients.values():
                if peer.closed:
                    continue
                peer.can_provide = can_provide(peer.uid)
                if peer.role == "provider" and not peer.can_provide:
                    peer.namespaces = frozenset()
                    peer.close()
                else:
                    namespaces = grants.get(peer.uid, frozenset())
                    if namespaces != peer.namespaces:
                        peer.namespaces = namespaces
                        if peer.role == "provider" and providers is not None:
                            providers.retain_authorized(peer)
                            peer.request_description()
            # Apply application revocation before touching filesystem permissions.
            wanted = (grants.keys() | {operator_uid}) - {None, os.geteuid()}
            return acl.replace(wanted, group)

        def can_provide(uid):
            return ((api is not None and uid == operator_uid)
                    or (on_provider is not None and (uid in grants or uid in provider_uids)))

        def at_capacity(uid):
            if len(clients) >= MAX_CONNECTIONS:
                return True
            if uid == operator_uid:
                return False
            # Reserve half the slots for provider-eligible and operator UIDs.
            # Only the operator can take the last quarter when configured.
            if operator_uid is not None:
                nonoperators = sum(peer.uid != operator_uid for peer in clients.values())
                if nonoperators >= MAX_CONNECTIONS * 3 // 4:
                    return True
            if not can_provide(uid) and (on_provider is not None or operator_uid is not None):
                ordinary = sum(not peer.can_provide and peer.uid != operator_uid for peer in clients.values())
                return ordinary >= MAX_CONNECTIONS // 2
            return False

        def finished(task):
            clients.pop(task).socket.close()
            if not task.cancelled() and task.exception() is not None:
                LOG.error("local peer handler failed (%s)", type(task.exception()).__name__)

        async def accept():
            while True:
                try:
                    sock, _ = await asyncio.get_running_loop().sock_accept(listener)
                except OSError as exc:
                    await asyncio.sleep(accept_retry_delay(exc))
                    continue
                try:
                    uid = _peer_uid(sock)
                except OSError:
                    sock.close()
                    continue
                if at_capacity(uid):
                    sock.close()
                    continue
                operator = api is not None and uid == operator_uid
                peer = Peer(sock, status_callback, can_provide(uid), api=api, uid=uid,
                            namespaces=grants.get(uid, frozenset()),
                            operations=api.operations if operator else SUPPORTED_OPERATIONS)
                task = asyncio.create_task(_handle(peer, on_provider))
                clients[task] = peer
                task.add_done_callback(finished)

        try:
            async with asyncio.TaskGroup() as group:
                pump = group.create_task(accept())
                try:
                    # Once the context enters, initial grants have been applied
                    # and their filesystem ACLs have been attempted.
                    await replace_grants(provider_grants or {})
                    yield replace_grants
                finally:
                    pump.cancel()
                    if acl.task is not None:
                        acl.task.cancel()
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
