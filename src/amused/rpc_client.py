"""A duplex local RPC client and the `amused rpc` NDJSON interface."""

import argparse
import asyncio
import contextlib
import io
import json
import logging
import math
import os
from pathlib import Path
import socket
import stat
import sys
import tempfile

from .broker import MAX_PENDING_CALLS, RpcError, _peer_number, _request, _result
from .wire import MAX_FRAME, WireError, recv_frame_async, send_frame_async


_CHUNK = 65536
_DEFAULT_TIMEOUT = object()
_MAX_COUNT = (1 << 53) - 1
_READ_ONLY = {"status.get", "identity.get", "device.describe", "chat.lookup", "vm.download",
              "chat.tts", "call.capabilities", "call.output"}
LOG = logging.getLogger(__name__)


def _count(value):
    return type(value) is int and 0 <= value <= _MAX_COUNT


def _validate_method(message):
    if (message.get("jsonrpc") != "2.0" or not isinstance(message.get("method"), str)
            or not message["method"] or not isinstance(message.get("params", {}), dict)
            or "result" in message or "error" in message):
        raise WireError("invalid RPC request or notification")


def _validate_reply(message, rid):
    try:
        _result(message, rid)
    except RpcError:
        pass  # A structured error is a valid reply.


async def _ready(fd, *, write=False):
    loop = asyncio.get_running_loop()
    ready = loop.create_future()
    register = loop.add_writer if write else loop.add_reader
    remove = loop.remove_writer if write else loop.remove_reader

    def wake():
        if not ready.done():
            ready.set_result(None)

    register(fd, wake)
    try:
        await ready
    finally:
        remove(fd)


async def _read(fd):
    while True:
        try:
            return os.read(fd, _CHUNK)
        except BlockingIOError:
            await _ready(fd)


async def _write(fd, data):
    view = memoryview(data)
    while view:
        try:
            written = os.write(fd, view)
        except BlockingIOError:
            await _ready(fd, write=True)
        else:
            if not written:
                raise OSError("short write")
            view = view[written:]


@contextlib.contextmanager
def _local_file(direction, path, expected):
    """Pin the source or create same-filesystem staging before sending the open."""
    if direction == "write":
        fd = os.open(path, os.O_RDONLY | os.O_NONBLOCK | os.O_NOCTTY)
        try:
            info = os.fstat(fd)
            if not stat.S_ISREG(info.st_mode):
                raise ValueError("input must be a regular file")
            if expected is not None and info.st_size != expected:
                raise ValueError("input size differs from expected_bytes")
            with os.fdopen(fd, "rb", closefd=False) as source:
                yield source
        finally:
            os.close(fd)
        return
    path = Path(path)
    try:
        path.lstat()
    except FileNotFoundError:
        pass
    else:
        raise FileExistsError(f"output already exists: {path}")
    with tempfile.NamedTemporaryFile(dir=path.parent, delete=False) as sink:
        try:
            yield sink
        finally:
            Path(sink.name).unlink(missing_ok=True)


class _Request:
    def __init__(self, operation, params, direction, emit):
        loop = asyncio.get_running_loop()
        self.operation = operation
        self.read_only = operation in _READ_ONLY or (
            operation in ("vm.http.download", "vm.request") and params.get("method", "GET") == "GET"
        )
        self.direction = direction
        self.emit = emit
        self.reply = loop.create_future()
        self.ended = loop.create_future()
        self.id = None
        self.fd = None
        self.abandoned = False
        self.reaper = None
        self.cancel_sent = False
        self.source_done = False
        self.copy = None

    def lost(self, cause):
        kind = "outcome_unknown"
        if self.read_only:
            kind = "timeout" if isinstance(cause, TimeoutError) else "disconnected"
        return RpcError(-32000, f"{self.operation}: {kind} ({cause})", {"kind": kind})

    def close_fd(self):
        if self.fd is not None:
            os.close(self.fd)
            self.fd = None


class RpcClient:
    """One negotiated connection. Concurrent calls share its reader and writer."""

    def __init__(self, path, role="client", timeout=60):
        if role not in ("client", "provider"):
            raise ValueError("unknown RPC role")
        if not math.isfinite(timeout) or timeout <= 0:
            raise ValueError("timeout must be positive and finite")
        self.path = path
        self.role = role
        self.timeout = timeout
        self.operations = frozenset()
        self._socket = None
        self._reader = None
        self._failure = None
        self._lock = asyncio.Lock()
        self._requests = {}
        self._slots = set()
        self._disk_slots = asyncio.Semaphore(MAX_PENDING_CALLS)
        self._disk_work = set()
        self._opens = {}
        self._callbacks = set()
        self._peer_number = 1
        self._core_number = 0
        self._notes = asyncio.Queue(MAX_PENDING_CALLS)
        self._changed = asyncio.Event()
        self._emit = None

    async def __aenter__(self):
        if self._socket is not None or self._failure is not None:
            raise RuntimeError("RpcClient requires a fresh connection")
        self._socket = socket.socket(socket.AF_UNIX)
        self._socket.setblocking(False)
        try:
            async with asyncio.timeout(self.timeout):
                await asyncio.get_running_loop().sock_connect(self._socket, str(self.path))
                hello = _request("p1", "hello", {"version": 1, "role": self.role})
                await send_frame_async(self._socket, hello)
                message, _ = await recv_frame_async(self._socket)
                result = _result(message, "p1")
                if (not isinstance(result, dict) or type(result.get("version")) is not int
                        or result["version"] != 1 or result.get("role") != self.role):
                    raise WireError("invalid negotiated version or role")
                grants = result.get("grants")
                names = grants.get("operations") if isinstance(grants, dict) else None
                if (not isinstance(names, list)
                        or any(not isinstance(name, str) or not name for name in names)):
                    raise WireError("invalid hello grants.operations")
                self.operations = frozenset(names)
        except BaseException:
            self._socket.close()
            self._socket = None
            raise
        self._reader = asyncio.create_task(self._read_loop())
        return self

    async def __aexit__(self, *exc):
        for request in self._slots:
            if request.direction:
                request.cancel_sent = True
                if request.copy is not None:
                    request.copy.cancel()
        self._disconnect(ConnectionError("client closed"))
        self._reader.cancel()
        await asyncio.gather(self._reader, return_exceptions=True)
        self._socket.close()
        if self._disk_work:
            await asyncio.wait(self._disk_work.copy(), timeout=self.timeout)

    def _disconnect(self, cause):
        if self._failure is not None:
            return
        self._failure = cause
        self._changed.set()
        with contextlib.suppress(OSError):
            self._socket.shutdown(socket.SHUT_RDWR)
        for request in list(self._requests.values()):
            # A confirmed terminal can precede EOF on both sockets. Let its
            # owner finish draining the pipe and publishing the local file.
            if not request.ended.done():
                request.close_fd()
            if not request.reply.done():
                request.reply.set_result(None)
            if not request.ended.done():
                request.ended.set_result(None)
            self._forget(request)
        self._callbacks.clear()

    def _forget(self, request):
        self._requests.pop(request.id, None)
        self._opens.pop(request.id, None)
        if request.reaper is not None:
            request.reaper.cancel()
        if request.abandoned:
            self._slots.discard(request)

    async def _read_loop(self):
        try:
            while self._failure is None:
                message, fd = await recv_frame_async(self._socket, pending_opens=self._opens)
                try:
                    rejection = self._receive(message, fd)
                except BaseException:
                    if fd is not None:
                        os.close(fd)
                    raise
                if rejection is not None:
                    async with asyncio.timeout(self.timeout), self._lock:
                        await self._write_frame(rejection)
                await asyncio.sleep(0)  # Give consumers a turn between buffered frames.
        except (EOFError, OSError, WireError) as exc:
            self._disconnect(exc)

    def _receive(self, message, fd):
        rid = message.get("id")
        if "method" not in message:
            request = self._requests.get(rid) if isinstance(rid, str) else None
            if request is None or request.reply.done():
                raise WireError("unmatched RPC response")
            _validate_reply(message, rid)
            if request.emit and not request.abandoned:
                request.emit(message)
            self._opens.pop(rid, None)
            if fd is None:
                self._forget(request)
            elif request.abandoned:
                os.close(fd)
            else:
                request.fd = fd
            request.reply.set_result(message)
            return
        _validate_method(message)
        if "id" in message:
            if self.role != "provider" or not isinstance(rid, str) or not rid.startswith("c"):
                raise WireError("unexpected core request")
            number = _peer_number("p" + rid[1:])
            if number <= self._core_number:
                raise WireError("out-of-order core request")
            self._core_number = number
            if len(self._callbacks) >= MAX_PENDING_CALLS:
                return _error(rid, RpcError(-32000, "too many callbacks", {"kind": "busy"}))
            self._callbacks.add(rid)
        elif message["method"] == "transfer.ended":
            params = message.get("params", {})
            rid = params.get("transfer")
            request = self._requests.get(rid) if isinstance(rid, str) else None
            if (request is None or not request.direction or not request.reply.done()
                    or request.ended.done()):
                raise WireError("unmatched transfer.ended")
            status = params.get("status")
            if status == "completed":
                if (not _count(params.get("bytes")) or not isinstance(params.get("result"), dict)
                        or (request.direction == "write" and not request.source_done)):
                    raise WireError("invalid completed transfer")
            elif (status not in ("cancelled", "failed", "outcome_unknown")
                  or not isinstance(params.get("reason"), str)):
                raise WireError("invalid transfer.ended")
            request.ended.set_result(message)
            if request.abandoned:
                self._forget(request)
            return
        if self._emit:
            self._emit(message)
        else:
            try:
                self._notes.put_nowait(message)
            except asyncio.QueueFull:
                raise WireError("notification queue full") from None
            self._changed.set()

    async def next_notification(self, timeout=_DEFAULT_TIMEOUT):
        """Return a raw application notification or provider callback, including early events.

        ``timeout`` omitted uses the client timeout; ``timeout=None`` waits
        indefinitely until a notification arrives or the socket closes
        (the stored failure is then raised); a finite value bounds the wait.
        """
        effective = self.timeout if timeout is _DEFAULT_TIMEOUT else timeout
        async with asyncio.timeout(effective):
            while self._notes.empty():
                if self._failure is not None:
                    raise self._failure
                self._changed.clear()
                await self._changed.wait()
            return self._notes.get_nowait()

    async def _write_frame(self, message):
        if self._failure is not None:
            raise self._failure
        try:
            await send_frame_async(self._socket, message)
        except (OSError, asyncio.CancelledError):
            # A partial frame cannot be retried or followed by another frame.
            self._disconnect(ConnectionError("control write interrupted"))
            raise

    async def send(self, message):
        """Send a notification or a response to a pending provider callback."""
        async with asyncio.timeout(self.timeout), self._lock:
            if "method" in message:
                _validate_method(message)
                if "id" in message or message["method"] in ("hello", "transfer.source_done"):
                    raise ValueError("client owns request IDs and source confirmation")
                if message["method"] == "transfer.cancel":
                    rid = message.get("params", {}).get("transfer")
                    _peer_number(rid)
                    request = self._requests.get(rid)
                    if request is not None and request.direction:
                        request.cancel_sent = True
                        if request.copy is not None:
                            request.copy.cancel()
            else:
                rid = message.get("id")
                if not isinstance(rid, str) or rid not in self._callbacks:
                    raise WireError("unmatched provider callback response")
                _validate_reply(message, rid)
            await self._write_frame(message)
            if "method" not in message:
                self._callbacks.discard(rid)

    async def call(self, method, params):
        """Return the result object or raise the broker's structured RpcError."""
        return await self._execute(_request(None, method, params))

    async def transfer(self, params, *, input_path=None, output_path=None):
        """Copy a regular file and return the entire confirmed transfer.ended params."""
        return await self._execute(_request(None, "transfer.open", params), input_path, output_path)

    @contextlib.contextmanager
    def _admit(self, request):
        # Reserve before opening local files or waiting for a stalled writer.
        if len(self._slots) >= MAX_PENDING_CALLS:
            raise RpcError(-32000, "too many pending requests", {"kind": "busy"})
        self._slots.add(request)
        try:
            yield
        finally:
            if not request.abandoned:
                self._slots.discard(request)

    async def _start(self, message, request):
        async with self._lock:
            if self._socket is None or self._failure is not None:
                raise RpcError(-32004, "client is disconnected", {"kind": "unavailable"})
            rid = message.get("id")
            if rid is None:
                rid = f"p{self._peer_number + 1}"
            number = _peer_number(rid)
            if number <= self._peer_number:
                raise WireError("request IDs must increase; p1 is reserved for hello")
            self._peer_number = number
            request.id = rid
            self._requests[rid] = request
            if request.direction:
                self._opens[rid] = request.direction
            try:
                await self._write_frame(dict(message, id=rid))
            except WireError:
                self._forget(request)
                request.id = None  # Encoding failed before dispatch.
                raise

    async def _execute(self, message, input_path=None, output_path=None, emit=None, dispatched=None):
        _validate_method(message)
        params = message.get("params", {})
        method = message["method"]
        if method == "hello":
            raise ValueError("hello is automatic and reserved for p1")
        direction = None
        operation = method
        expected = None
        local = contextlib.nullcontext()
        if method == "transfer.open":
            from .extras import TRANSFER_DIRECTIONS
            from .transfers import DIRECTIONS

            if (input_path is None) == (output_path is None):
                raise ValueError("transfer.open requires exactly one input or output path")
            direction = "write" if input_path is not None else "read"
            operation = params.get("op")
            if not isinstance(operation, str) or not operation:
                raise ValueError("transfer.open requires an op")
            # Future granted operations use the explicit file mapping. The
            # wire reader verifies the returned pipe against this request.
            if DIRECTIONS.get(operation, TRANSFER_DIRECTIONS.get(operation, direction)) != direction:
                raise ValueError("file mapping has wrong direction for transfer op")
            if "expected_bytes" in params:
                expected = params["expected_bytes"]
                if not _count(expected):
                    raise ValueError("invalid expected_bytes")
            local = _local_file(direction, input_path if direction == "write" else output_path,
                                expected)
        elif input_path is not None or output_path is not None:
            raise ValueError("file mappings apply only to transfer.open")
        if operation not in self.operations:
            raise RpcError(-32003, f"{operation} not granted", {"kind": "denied"})
        request = _Request(operation, params, direction, emit)
        with self._admit(request), local as file:
            if direction == "write" and expected is None:
                expected = os.fstat(file.fileno()).st_size
            try:
                async with asyncio.timeout(self.timeout):
                    await self._start(message, request)
                    if dispatched is not None:
                        dispatched.set()
                    response = await asyncio.shield(request.reply)
                    if response is None:
                        raise request.lost(self._failure)
                    result = _result(response, request.id)
                    if not direction:
                        return result
                    return await self._finish(request, file, output_path, expected)
            except TimeoutError as exc:
                if request.ended.done() and request.ended.result() is not None:
                    raise RpcError(-32000, "local transfer deadline exceeded",
                                   {"kind": "timeout", "transfer": request.id}) from exc
                if request.id is not None:
                    raise request.lost(TimeoutError("deadline exceeded")) from exc
                raise
            except OSError as exc:
                if request.id is not None and self._failure is not None and (
                        not request.reply.done() or request.reply.result() is None):
                    raise request.lost(exc) from exc
                raise
            finally:
                request.close_fd()
                if request.id in self._requests:
                    if request.ended.done():
                        self._forget(request)
                    else:
                        # Drain an abandoned response, including its FD, on this
                        # connection. Bound the reservation if the peer never answers.
                        request.abandoned = True
                        request.reaper = asyncio.get_running_loop().call_later(
                            self.timeout, self._disconnect, TimeoutError("abandoned request expired"))
                        try:
                            await self._cancel(request)
                        except (OSError, EOFError, WireError) as exc:
                            LOG.debug("could not send cancellation for %s: %s", request.id, exc)

    async def _cancel(self, request):
        if request.direction and not request.cancel_sent and self._failure is None:
            message = {"jsonrpc": "2.0", "method": "transfer.cancel",
                       "params": {"transfer": request.id}}
            await self.send(message)

    async def _disk_io(self, file, operation, *args):
        # A file syscall can outlive cancellation. Pin its descriptor and
        # charge its slot until the worker finishes, even if staging is unlinked.
        await self._disk_slots.acquire()
        try:
            fd = os.dup(file.fileno())

            def run():
                try:
                    return operation(fd, *args)
                finally:
                    os.close(fd)

            try:
                work = asyncio.get_running_loop().run_in_executor(None, run)
            except BaseException:
                os.close(fd)
                raise
        except BaseException:
            self._disk_slots.release()
            raise

        def finished(future):
            self._disk_work.discard(future)
            self._disk_slots.release()
            if not future.cancelled():
                future.exception()  # Observe an error even after the owner cancelled.

        self._disk_work.add(work)
        work.add_done_callback(finished)
        return await asyncio.shield(work)

    async def _copy(self, request, file, expected):
        fd, request.fd = request.fd, None
        if fd is None:
            raise request.lost(self._failure)
        count = 0
        try:
            os.set_blocking(fd, False)
            while True:
                if request.direction == "write":
                    data = await self._disk_io(file, os.read, _CHUNK)
                else:
                    data = await _read(fd)
                if not data:
                    break
                count += len(data)
                if count > _MAX_COUNT or (expected is not None and count > expected):
                    raise ValueError("transfer exceeds declared byte count")
                if request.direction == "write":
                    await _write(fd, data)
                elif await self._disk_io(file, os.write, data) != len(data):
                    raise OSError("short local file write")
        finally:
            os.close(fd)
        if request.direction == "write":
            if count != expected:
                raise ValueError("transfer byte count differs from expected_bytes")
            async with self._lock:
                if request.cancel_sent:
                    return count
                request.source_done = True
                await self._write_frame({"jsonrpc": "2.0", "method": "transfer.source_done",
                                         "params": {"transfer": request.id, "bytes": count}})
        return count

    def _terminal(self, request):
        message = request.ended.result()
        if message is None:
            raise request.lost(self._failure)
        params = message["params"]
        if params["status"] != "completed":
            if request.emit:
                request.emit(message)
            raise RpcError(-32010, params["reason"], {**params, "kind": params["status"]})
        return message

    async def _finish(self, request, file, output_path, expected):
        copy = asyncio.create_task(self._copy(request, file, expected))
        request.copy = copy
        try:
            if request.cancel_sent:
                request.close_fd()
                copy.cancel()
            await asyncio.wait((request.ended, copy), return_when=asyncio.FIRST_COMPLETED)
            if request.ended.done():
                self._terminal(request)
            try:
                count = await asyncio.shield(copy)
            except asyncio.CancelledError:
                if not request.cancel_sent or asyncio.current_task().cancelling():
                    raise
                await asyncio.shield(request.ended)
                self._terminal(request)
                raise RpcError(-32010, "local transfer cancelled", {"kind": "cancelled"}) from None
            except (OSError, ValueError) as local:
                if request.direction == "read" and request.read_only:
                    raise  # Local sink or overrun failure. _execute cancels and drains.
                # A pipe error can precede a terminal that settles remote side effects.
                if not request.ended.done():
                    await self._cancel(request)
                    await asyncio.shield(request.ended)
                try:
                    self._terminal(request)
                except RpcError as remote:
                    if isinstance(local, BrokenPipeError) or remote.data["kind"] == "outcome_unknown":
                        raise remote from local
                    raise local from remote
                raise
            await asyncio.shield(request.ended)
            message = self._terminal(request)
            # The broker closes the data pipe before reporting an upstream refusal.
            if request.direction == "read" and expected is not None and count != expected:
                raise ValueError("transfer byte count differs from expected_bytes")
            if count != message["params"]["bytes"]:
                raise WireError("local and terminal transfer counts differ")
            if output_path is not None:
                await self._disk_io(file, os.fsync)
                if request.cancel_sent:
                    raise RpcError(-32010, "local download cancelled", {"kind": "cancelled"})
                if os.fstat(file.fileno()).st_size != count:
                    raise OSError("staged file length differs from transfer")
                file.close()
                # link(2) atomically fails if another writer won the destination.
                # The staging context then removes our private directory entry.
                os.link(file.name, output_path)
            if request.emit:
                request.emit(message)
            return message["params"]
        finally:
            copy.cancel()
            await asyncio.gather(copy, return_exceptions=True)


def _json(text):
    def invalid(token):
        raise ValueError(f"invalid JSON constant {token}")

    try:
        message = json.loads(text, parse_constant=invalid)
    except RecursionError as exc:
        raise ValueError("JSON nested too deeply") from exc
    if not isinstance(message, dict):
        raise ValueError("expected a JSON object")
    return message


@contextlib.contextmanager
def _nonblocking(stream):
    try:
        fd = stream.fileno()
    except io.UnsupportedOperation:  # In-memory text stream.
        yield None
        return
    blocking = os.get_blocking(fd)
    os.set_blocking(fd, False)
    try:
        yield fd
    finally:
        os.set_blocking(fd, blocking)


async def _lines():
    pending = bytearray()
    with _nonblocking(sys.stdin) as fd:
        while True:
            chunk = sys.stdin.read(_CHUNK).encode() if fd is None else await _read(fd)
            parts = chunk.split(b"\n")
            for i, part in enumerate(parts):
                pending.extend(part)
                if len(pending) > MAX_FRAME:
                    raise ValueError("NDJSON line exceeds frame limit")
                if i + 1 < len(parts) or (not chunk and pending):
                    yield _json(pending.decode("utf-8"))
                    pending.clear()
            if not chunk:
                return


def _error(rid, exc):
    error = {"code": -32602, "message": str(exc)}
    if isinstance(exc, RpcError):
        error["code"] = exc.code
        if exc.data is not None:
            error["data"] = exc.data
    return {"jsonrpc": "2.0", "id": rid, "error": error}


async def _raw_request(client, message, paths, emit, dispatched=None):
    replied = False

    def observed(envelope):
        nonlocal replied
        emit(envelope)
        replied = True

    try:
        await client._execute(message, **paths, emit=observed, dispatched=dispatched)
    except (RpcError, OSError, EOFError, ValueError) as exc:
        if not replied:
            emit(_error(message["id"], exc))
        print(f"amused rpc {message['id']}: {exc}", file=sys.stderr)
        return 1
    finally:
        if dispatched is not None:
            dispatched.set()  # Preflight or send failure also releases the next stdin line.
    return 0


def _mappings(args):
    result = {}
    for direction, entries in (("input_path", args.input), ("output_path", args.output)):
        for entry in entries:
            rid, sep, path = entry.partition("=")
            if not sep or not path or _peer_number(rid) <= 1 or rid in result:
                raise ValueError("each file mapping requires a unique pN=PATH with N > 1")
            result[rid] = {direction: path}
    return result


async def _stream(client, mappings, emit):
    jobs = set()
    status = 0
    last_id = 1
    async with contextlib.aclosing(_lines()) as lines:
        line = asyncio.create_task(anext(lines, None))

        async def reject_callback(rid):
            try:
                await client.send(_error(rid, RpcError(-32000, "provider stdin closed")))
            except (OSError, EOFError, WireError) as exc:
                print(f"amused rpc {rid}: {exc}", file=sys.stderr)
                return 1
            return 0

        def unsolicited(message):
            emit(message)
            if line is None and "id" in message:
                jobs.add(asyncio.create_task(reject_callback(message["id"])))

        client._emit = unsolicited
        try:
            while line is not None or jobs:
                watch = jobs.copy()
                if line is not None:
                    watch.update((line, client._reader))
                done, _ = await asyncio.wait(watch, return_when=asyncio.FIRST_COMPLETED)
                for task in jobs.intersection(done):
                    jobs.remove(task)
                    status |= task.result()
                if line is None:
                    continue
                if line in done and line.result() is None:
                    line = None
                    for rid in list(client._callbacks):
                        jobs.add(asyncio.create_task(reject_callback(rid)))
                    continue
                if client._reader in done:
                    # Drain pending replies and report any unknown outcomes.
                    line.cancel()
                    await asyncio.gather(line, return_exceptions=True)
                    line = None
                    print(f"amused rpc: {client._failure}", file=sys.stderr)
                    status = 1
                    continue
                if line not in done:
                    continue
                message = line.result()
                if "method" in message and "id" in message:
                    rid = message["id"]
                    number = _peer_number(rid)
                    if number <= last_id:
                        raise ValueError("stream IDs must increase from p2; p1 is reserved")
                    last_id = number
                    if len(jobs) >= MAX_PENDING_CALLS:
                        emit(_error(rid, RpcError(-32000, "stream busy", {"kind": "busy"})))
                        status = 1
                    else:
                        # Serialize stdin frames while allowing replies and transfers to finish
                        # independently. In particular, cancel must follow its open on the wire.
                        dispatched = asyncio.Event()
                        job = _raw_request(client, message, mappings.pop(rid, {}), emit, dispatched)
                        jobs.add(asyncio.create_task(job))
                        await dispatched.wait()
                else:
                    await client.send(message)
                line = asyncio.create_task(anext(lines, None))
        finally:
            if line is not None:
                jobs.add(line)
            for task in jobs:
                task.cancel()
            await asyncio.gather(*jobs, return_exceptions=True)
    if mappings:
        raise ValueError("unused stream file mappings: " + ", ".join(mappings))
    return status


async def _raw_session(args, path, emit):
    client = RpcClient(path, role=args.role, timeout=args.timeout)
    if args.rpc_command == "stream":
        mappings = _mappings(args)
    else:
        message = _request("p2", args.method, _json(args.params))
    try:
        async with client:
            if args.rpc_command == "stream":
                return await _stream(client, mappings, emit)
            return await _raw_request(client, message, {"input_path": args.input,
                                                        "output_path": args.output}, emit)
    except RpcError as exc:
        if client._reader is None:
            emit(_error("p1", exc))
        raise


async def _raw_run(args, path):
    queue = asyncio.Queue(MAX_PENDING_CALLS)

    def emit(message):
        try:
            queue.put_nowait(message)
        except asyncio.QueueFull:
            raise WireError("stdout queue full") from None

    async def output():
        with _nonblocking(sys.stdout) as fd:
            while (message := await queue.get()) is not None:
                line = json.dumps(message, allow_nan=False, separators=(",", ":")) + "\n"
                if fd is None:
                    sys.stdout.write(line)
                else:
                    async with asyncio.timeout(args.timeout):
                        await _write(fd, line.encode())

    async def session():
        try:
            return await _raw_session(args, path, emit)
        except (OSError, ValueError, EOFError, RpcError) as exc:
            print(f"amused rpc: {exc}", file=sys.stderr)
            return 1

    writer = asyncio.create_task(output())
    runner = asyncio.create_task(session())
    try:
        done, _ = await asyncio.wait((writer, runner), return_when=asyncio.FIRST_COMPLETED)
        if writer in done:
            writer.result()
        status = await runner
        async with asyncio.timeout(args.timeout):
            await queue.put(None)
        await writer
        return status
    except (OSError, ValueError) as exc:
        print(f"amused rpc stdout: {exc}", file=sys.stderr)
        return 1
    finally:
        runner.cancel()
        writer.cancel()
        await asyncio.gather(runner, writer, return_exceptions=True)


def add_parsers(top_level_subparsers):
    rpc = top_level_subparsers.add_parser("rpc", help="Use the local JSON-RPC socket")
    commands = rpc.add_subparsers(dest="rpc_command", required=True)
    call = commands.add_parser("call", help="Print a JSON-RPC reply and exit")
    call.add_argument("method", metavar="METHOD")
    call.add_argument("--params", default="{}", help="JSON object (default: {})")
    paths = call.add_mutually_exclusive_group()
    paths.add_argument("--input", metavar="FILE", help="Source for a transfer.open upload")
    paths.add_argument("--output", metavar="FILE", help="New destination for a transfer.open download")
    stream = commands.add_parser(
        "stream", help="Exchange JSON-RPC envelopes on stdin/stdout",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        description="""Send one JSON-RPC object per line. The client negotiates hello as p1.
Use increasing peer request IDs from p2. A provider can answer cN callbacks
and make nested pN calls. Stdin EOF drains pending calls and transfers and
rejects unanswered callbacks.
Map transfer.open IDs to files. Upload confirmation is automatic. A successful
download terminal is printed after publication. Output files must be new.

amused rpc stream --role provider --output p3=download.bin
{"jsonrpc":"2.0","id":"p2","method":"status.get","params":{}}
{"jsonrpc":"2.0","id":"p3","method":"transfer.open","params":{"op":"vm.download","source":{"vm_path":"a"}}}""")
    for name in ("input", "output"):
        stream.add_argument(f"--{name}", metavar="pN=FILE", action="append", default=[],
                            help=f"Map an open request ID to its {name} file (repeatable)")
    for parser in (call, stream):
        parser.add_argument("--role", choices=("client", "provider"), default="client")
        parser.add_argument("--timeout", type=float, default=60,
                            help="Deadline per operation, in seconds (default: 60)")
        parser.set_defaults(raw_run=_raw_run)
