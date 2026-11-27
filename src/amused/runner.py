"""Broker-only system.run over a systemd-activated Unix listener."""

import os
import pwd
import socket
import struct
import subprocess
import threading
import time

from musegadget.executor import (
    Account, DEFAULT_TIMEOUT_S, Executor, MAX_OUTPUT_BYTES, MAX_TIMEOUT_S, error,
)
from musegadget.link_client import encode_message

from .wire import WireError, recv_frame, send_frame


DEFAULT_SOCKET = "/run/amused-shell.sock"
MAX_ACTIVE = 4
FRAME_TIMEOUT_S = 5
MAX_CALL_MS = MAX_TIMEOUT_S * 1000 + 5000
_UCRED = struct.Struct("iII")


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


def invoke_shell(params: dict, timeout_ms: int | None) -> dict:
    """Submit one command as the broker. Never replay after a lost reply."""
    if timeout_ms is None:
        timeout_ms = MAX_CALL_MS
    if type(timeout_ms) is not int or timeout_ms <= 0:
        return error("invalid or expired shell deadline")
    deadline = time.monotonic_ns() + min(timeout_ms, MAX_CALL_MS) * 1_000_000
    request = {"method": "system.run", "params": params, "deadline_ns": deadline}
    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as sock:
        stream = _DeadlineIO(sock, deadline)
        try:
            stream.set_remaining_timeout()
            sock.connect(os.environ.get("AMUSED_RUNNER_SOCKET", DEFAULT_SOCKET))
        except OSError as exc:
            reason = exc.strerror or type(exc).__name__
            return error(f"unavailable: shell runner connection failed ({reason})")
        try:
            send_frame(stream, request)
            reply = _recv_plain(stream)
        except (OSError, EOFError, WireError) as exc:
            return error(f"outcome_unknown: no valid shell runner reply ({type(exc).__name__})")
        if reply.get("ok") is True and isinstance(reply.get("payload"), dict):
            result = {"ok": True, "payload": reply["payload"]}
            # The login UID controls its end of this connection. Enforce the
            # SDK's two stream budgets plus room for the shell result fields.
            if len(encode_message(result)) > 2 * MAX_OUTPUT_BYTES + 1024:
                return error("outcome_unknown: oversized shell runner reply")
            return result
        if reply.get("ok") is False and isinstance(reply.get("error"), str):
            return error(reply["error"][:512])
        return error("outcome_unknown: malformed shell runner reply")


def _run(request: dict, executor: Executor) -> dict:
    if request.get("method") != "system.run":
        return error("unsupported shell runner method")
    params = request.get("params")
    if not isinstance(params, dict) or params.keys() - {"command", "cwd", "timeout_ms"}:
        return error("invalid system.run parameters")
    command = params.get("command")
    cwd = params.get("cwd", executor.account.home)
    if not isinstance(command, str) or not command.strip() or "\0" in command:
        return error("invalid shell command")
    if not isinstance(cwd, str) or "\0" in cwd:
        return error("invalid working directory")
    requested_ms = params.get("timeout_ms", DEFAULT_TIMEOUT_S * 1000)
    if type(requested_ms) is not int or requested_ms <= 0:
        return error("invalid command timeout_ms")
    deadline = request.get("deadline_ns")
    if type(deadline) is not int:
        return error("missing shell deadline")
    remaining_ms = (deadline - time.monotonic_ns()) // 1_000_000
    if remaining_ms <= 0:
        return error("deadline exceeded before shell dispatch")
    # The SDK polls a killed group at 50 ms intervals. Allow several polls and
    # a write before the caller's transport deadline, even on short invocations.
    remaining_ms -= min(250, remaining_ms // 2)
    run_ms = min(requested_ms, remaining_ms, MAX_TIMEOUT_S * 1000)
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
        slots.acquire()  # Backpressure at accept; queued commands retain their absolute deadline.
        conn, _ = listener.accept()
        creds = conn.getsockopt(socket.SOL_SOCKET, socket.SO_PEERCRED, _UCRED.size)
        _, uid, _ = _UCRED.unpack(creds)
        if uid != broker_uid:
            conn.close()
            slots.release()
            continue
        threading.Thread(target=_handle, args=(conn, executor, slots), daemon=True).start()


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
