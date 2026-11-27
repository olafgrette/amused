"""Broker-only system.run over a systemd-activated Unix listener."""

import contextlib
import logging
import os
import pwd
import socket
import struct
import subprocess
import threading
import time

from musegadget.executor import (
    Account, DEFAULT_TIMEOUT_S, DRAIN_S, Executor, KILL_GRACE_S, MAX_OUTPUT_BYTES,
    MAX_TIMEOUT_S, error,
)
from musegadget.link_client import encode_message

from .listener import accept_retry_delay
from .wire import WireError, recv_frame, send_frame


DEFAULT_SOCKET = "/run/amused-shell.sock"
MAX_ACTIVE = 4
FRAME_TIMEOUT_S = 5
MAX_CALL_MS = MAX_TIMEOUT_S * 1000 + 5000
_UCRED = struct.Struct("iII")
LOG = logging.getLogger(__name__)


class _DeadlineIO:
    """Apply a single budget across all fragments of a wire frame."""

    def __init__(self, sock: socket.socket, deadline_ns: int):
        self.sock = sock
        self.deadline_ns = deadline_ns

    def set_remaining_timeout(self):
        remaining = self.deadline_ns - time.monotonic_ns()
        if remaining <= 0:
            raise TimeoutError("runner deadline exceeded")
        self.sock.settimeout(remaining / 1_000_000_000)

    def recvmsg(self, *args):
        self.set_remaining_timeout()
        return self.sock.recvmsg(*args)

    def send(self, data):
        self.set_remaining_timeout()
        return self.sock.send(data)


def _recv_plain(stream):
    message, fd = recv_frame(stream)
    if fd is not None:
        os.close(fd)
        raise WireError("shell runner does not accept file descriptors")
    return message


def _reserve(sock, deadline):
    handshake_deadline = time.monotonic_ns() + FRAME_TIMEOUT_S * 1_000_000_000
    stream = _DeadlineIO(sock, min(deadline, handshake_deadline))
    try:
        # A full runner can send busy and close immediately after accept.
        with contextlib.suppress(BrokenPipeError, ConnectionResetError):
            send_frame(stream, {"method": "shell.reserve"})
        reply = _recv_plain(stream)
    except (OSError, EOFError, WireError):
        return error("unavailable: runner did not admit the call")
    if reply in ({"ready": True}, error("busy: shell runner is full"), error("unsupported shell runner method")):
        return reply
    return error("unavailable: invalid runner admission")


class RunnerClient:
    """Interrupt broker waits on shutdown. Accepted commands keep their own deadline."""

    def __init__(self):
        self._lock = threading.Lock()
        self._sockets = set()
        self._stopped = False

    def stop(self):
        with self._lock:
            self._stopped = True
            for sock in self._sockets:
                with contextlib.suppress(OSError):
                    sock.shutdown(socket.SHUT_RDWR)

    @contextlib.contextmanager
    def _connection(self):
        with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as sock:
            sock.setblocking(False)
            sock.connect(os.environ.get("AMUSED_RUNNER_SOCKET", DEFAULT_SOCKET))
            with self._lock:
                if self._stopped:
                    raise ConnectionAbortedError("broker stopping")
                self._sockets.add(sock)
            try:
                yield sock
            finally:
                with self._lock:
                    self._sockets.remove(sock)

    def invoke(self, params: dict, timeout_ms: int | None) -> dict:
        if timeout_ms is None:
            timeout_ms = MAX_CALL_MS
        if type(timeout_ms) is not int or timeout_ms <= 0:
            return error("invalid or expired shell deadline")
        deadline = time.monotonic_ns() + min(timeout_ms, MAX_CALL_MS) * 1_000_000
        request = {"method": "system.run", "params": params, "deadline_ns": deadline}
        # A previous-version runner rejects the reservation without executing
        # anything. Only that explicit rejection permits a legacy connection.
        for reserve in (True, False):
            try:
                with self._connection() as sock:
                    if reserve:
                        admission = _reserve(sock, deadline)
                        if admission == error("unsupported shell runner method"):
                            continue
                        if admission != {"ready": True}:
                            return admission
                    stream = _DeadlineIO(sock, deadline)
                    try:
                        send_frame(stream, request)
                        reply = _recv_plain(stream)
                    except (OSError, EOFError, WireError) as exc:
                        return error(f"outcome_unknown: no valid shell runner reply ({type(exc).__name__})")
                    return _shell_result(reply)
            except OSError as exc:
                return error(f"unavailable: shell runner connection failed ({exc.strerror or str(exc)})")


def invoke_shell(params: dict, timeout_ms: int | None) -> dict:
    return RunnerClient().invoke(params, timeout_ms)


def _shell_result(reply):
    if reply.get("ok") is False and isinstance(reply.get("error"), str):
        return error(reply["error"][:512])
    payload = reply.get("payload")
    if (reply.get("ok") is True and isinstance(payload, dict)
            and all(isinstance(payload.get(k), str) for k in ("stdout", "stderr"))
            and type(payload.get("exit_code")) is int
            and all(type(payload.get(k)) is bool for k in ("truncated", "timed_out"))):
        result = {"ok": True, "payload": payload}
        if len(encode_message(result)) > 2 * MAX_OUTPUT_BYTES + 1024:
            return error("outcome_unknown: oversized shell runner reply")
        return result
    return error("outcome_unknown: malformed shell runner reply")


def _run(request: dict, executor: Executor) -> dict:
    if request.get("method") != "system.run":
        return error("unsupported shell runner method")
    params = request.get("params")
    if not isinstance(params, dict) or params.keys() - {"command", "cwd", "timeout_ms"}:
        return error("invalid system.run parameters")
    command = params.get("command")
    cwd = params.get("cwd")
    if cwd is None:
        cwd = executor.account.home
    if not isinstance(command, str) or not command.strip() or "\0" in command:
        return error("invalid shell command")
    if not isinstance(cwd, str) or "\0" in cwd:
        return error("invalid working directory")
    requested_ms = params.get("timeout_ms")
    if requested_ms is None:
        requested_ms = DEFAULT_TIMEOUT_S * 1000
    if type(requested_ms) is not int or requested_ms <= 0:
        return error("invalid command timeout_ms")
    deadline = request.get("deadline_ns")
    if type(deadline) is not int:
        return error("missing shell deadline")
    remaining_ms = (deadline - time.monotonic_ns()) // 1_000_000
    if remaining_ms <= 0:
        return error("deadline exceeded before shell dispatch")
    # Reserve a pipe drain and reply first, then allow time for SDK child
    # reaping. Short budgets still get execution time and a hard caller deadline.
    drain_ms = min(int(DRAIN_S * 1000) + 100, remaining_ms * 3 // 4)
    reap_ms = min(int(2 * KILL_GRACE_S * 1000), (remaining_ms - drain_ms) // 4)
    run_ms = min(requested_ms, remaining_ms - drain_ms - reap_ms, MAX_TIMEOUT_S * 1000)
    try:
        result = executor.system_run({
            "command": command, "cwd": os.path.join(executor.account.home, cwd),
            "timeout_ms": run_ms,
        }, run_ms)
    except UnicodeError:
        return error("command or working directory has invalid encoding")
    except subprocess.TimeoutExpired:
        # TimeoutExpired includes the shell command in its text.
        return error("outcome_unknown: shell runner could not reap the command")
    if result.get("ok") is False:
        return error(result["error"][:512])
    return result


def _handle(conn, executor, slots):
    try:
        with conn:
            try:
                frame = _DeadlineIO(conn, time.monotonic_ns() + FRAME_TIMEOUT_S * 1_000_000_000)
                request = _recv_plain(frame)
                if request == {"method": "shell.reserve"}:
                    send_frame(frame, {"ready": True})
                    request = _recv_plain(frame)
                result = _run(request, executor)
                frame = _DeadlineIO(conn, time.monotonic_ns() + FRAME_TIMEOUT_S * 1_000_000_000)
                send_frame(frame, result)
            except (EOFError, ConnectionError, TimeoutError, WireError):
                # One request per connection. An incomplete exchange is never retried.
                return
    finally:
        slots.release()


def serve(listener: socket.socket, broker_uid: int) -> None:
    executor = Executor(Account.current())
    slots = threading.BoundedSemaphore(MAX_ACTIVE)
    while True:
        try:
            conn, _ = listener.accept()
        except OSError as exc:
            time.sleep(accept_retry_delay(exc))
            continue
        try:
            creds = conn.getsockopt(socket.SOL_SOCKET, socket.SO_PEERCRED, _UCRED.size)
            _, uid, _ = _UCRED.unpack(creds)
            if uid != broker_uid:
                conn.close()
                continue
            if not slots.acquire(blocking=False):
                # One small response on a fresh socket. Never block admission
                # on a caller that is too slow to consume a rejection.
                conn.setblocking(False)
                send_frame(conn, error("busy: shell runner is full"))
                conn.close()
                continue
            try:
                threading.Thread(target=_handle, args=(conn, executor, slots), daemon=True).start()
            except (OSError, RuntimeError):
                slots.release()
                raise
        except (OSError, RuntimeError) as exc:
            conn.close()
            LOG.warning("shell runner admission failed (%s)", type(exc).__name__)


def main() -> None:
    if os.environ.get("LISTEN_PID") != str(os.getpid()) or os.environ.get("LISTEN_FDS") != "1":
        raise SystemExit("expected one systemd-activated listener")
    try:
        broker_uid = pwd.getpwnam("amused").pw_uid
    except KeyError:
        raise SystemExit("the amused service account is missing") from None
    if os.getuid() in (0, broker_uid) or os.geteuid() != os.getuid():
        raise SystemExit("shell runner requires a separate non-root login UID")
    with socket.socket(fileno=3) as listener:
        listener.set_inheritable(False)
        if (listener.family != socket.AF_UNIX or listener.type != socket.SOCK_STREAM
                or not listener.getsockopt(socket.SOL_SOCKET, socket.SO_ACCEPTCONN)):
            raise SystemExit("expected a listening Unix stream socket")
        serve(listener, broker_uid)
