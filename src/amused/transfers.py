"""Broker-side Appendix D pipe transfers and their named terminal commands.

One ``Transfers`` instance serves one control connection. The broker's sole
reader calls ``start`` synchronously for each ``transfer.open`` so that a later
``transfer.cancel`` or ``transfer.source_done`` always finds the reservation,
and ``control`` for those notifications. ``close`` runs after the connection is
lost. Each open runs in a task owned by ``peer.spawn``.

A transfer ends exactly once. ``cancelled`` and ``failed`` mean core knows the
operation had no remote effect. A VM upload may have a remote effect as soon
as its request starts, because the VM API promises no rollback of a reset
partial POST. Without an explicit HTTP 4xx refusal, any later stop is then
``outcome_unknown``. Cancellation still resets an incomplete upload at once.
After the final upstream step is dispatched (the closing multipart delimiter,
or a chat send), cancellation no longer interrupts the wait for confirmation.
Nothing is replayed.
"""

import asyncio
import contextlib
import json
import logging
import os
from pathlib import Path
import re
import secrets
import stat
import time
from urllib.parse import quote
import uuid

from musegadget.link_client import (
    APP_ID, IMAGE_MIME_TYPES, MAX_IMAGE_BYTES, MAX_VOICE_BYTES, HttpStreamError,
    RequestRejected, acknowledgement, check_image,
)
from musegadget.noise import Header
from musegadget.streaming import HTTPStatusError

from .broker import RpcError


LOG = logging.getLogger(__name__)

OPERATIONS = ("vm.download", "vm.upload", "chat.image", "chat.voice", "chat.tts")
# The pipe end the peer receives: "read" for downloads, "write" for uploads.
DIRECTIONS = {"vm.download": "read", "vm.upload": "write", "chat.image": "write",
              "chat.voice": "write", "chat.tts": "read"}

OPEN_ERROR = -32010
MAX_BYTE_COUNT = (1 << 53) - 1
# Host defaults (Appendix B). Each active transfer holds one core pipe end
# and one task until its terminal decision.
MAX_ACTIVE_PER_PEER = 4
MAX_ACTIVE_TOTAL = 16
# Image, voice, and extras uploads are buffered whole before dispatch.
# Admission reserves the operation's full limit against this shared budget.
MAX_STAGED_TOTAL = 8 * 1024 * 1024
TRANSFER_DEADLINE = 300
# Appendix D lets source_done trail EOF. A producer that vanishes after
# closing its pipe must not hold a slot until the full deadline.
SOURCE_DONE_GRACE = 10
# How long a cancelled transfer waits for an in-progress SDK send to finish.
SEND_GRACE = 5
DISCONNECT_GRACE = SEND_GRACE + 1
LIMITS = {
    "vm.download": 256 * 1024 * 1024,
    "vm.upload": 256 * 1024 * 1024,
    "chat.image": MAX_IMAGE_BYTES,
    "chat.voice": MAX_VOICE_BYTES,
    "chat.tts": 64 * 1024 * 1024,
}
EXTRA_DOWNLOAD_LIMIT = 256 * 1024 * 1024
EXTRA_UPLOAD_LIMIT = 1024 * 1024
# StreamingRequest.send_body accepts at most 64 KiB per call.
CHUNK_BYTES = 64 * 1024
MAX_RESULT_BYTES = 64 * 1024
MAX_REASON = 256
MAX_VM_PATH_BYTES = 4096
MAX_ID_CHARS = 256
MAX_FILENAME_CHARS = 255
MAX_TEXT_BYTES = 64 * 1024
MAX_RESPONSE_DRAIN = 64 * 1024

_STAGED = frozenset({"chat.image", "chat.voice"})
_PARAMS = {
    "vm.download": ({"source"}, set()),
    "vm.upload": ({"vm_path"}, {"overwrite"}),
    "chat.image": ({"text", "mime"}, {"filename", "output_modality"}),
    "chat.voice": (set(), {"text", "output_modality", "device"}),
    "chat.tts": ({"message_id"}, set()),
}


# Same syntax as the chat operations.
_SESSION_ID = re.compile(r"[A-Za-z0-9-]{1,64}")
_DEVICE = re.compile(r"[A-Za-z0-9-]{1,64}")
_MEDIA = frozenset({"chat.image", "chat.voice"})
# RpcError kinds by which an extras callback reports a known noncommit.
_NONCOMMIT_KINDS = frozenset({"invalid_target", "rejected", "denied"})


class _Reject(Exception):
    def __init__(self, kind, message):
        super().__init__(message)
        self.kind = kind


class _Failure(Exception):
    """A known local validation or I/O failure."""


def _bounded(text):
    text = str(text) or "error"
    return text if len(text) <= MAX_REASON else text[:MAX_REASON - 1] + "…"


def _check_id(params, key):
    value = params.get(key)
    if not isinstance(value, str) or not 0 < len(value) <= MAX_ID_CHARS or not value.isprintable():
        raise _Reject("invalid_target", f"{key} must be a printable string")


def _destination(params):
    """A side-chat ID, or None for the main chat. Exactly one must be named."""
    if ("main" in params) == ("session_id" in params):
        raise _Reject("invalid_target", "name exactly one destination: session_id or main")
    if "main" in params:
        if params["main"] is not True:
            raise _Reject("invalid_target", "main must be true")
        return None
    value = params["session_id"]
    if not isinstance(value, str) or not _SESSION_ID.fullmatch(value):
        raise _Reject("invalid_target", "session_id must be letters, digits and dashes")
    return value


def _check_text(params, key, *, required):
    value = params.get(key)
    if value is None and not required:
        return
    if not isinstance(value, str) or len(value.encode("utf-8", "surrogatepass")) > MAX_TEXT_BYTES:
        raise _Reject("invalid", f"{key} must be a string of at most {MAX_TEXT_BYTES} bytes")


def _check_vm_path(path):
    if (not isinstance(path, str) or not path or path.startswith("/")
            or len(path.encode("utf-8", "surrogatepass")) > MAX_VM_PATH_BYTES
            or not path.isprintable() or '"' in path or "\\" in path):
        raise _Reject("invalid_target", "vm_path must be a printable relative path")
    if any(part in ("", ".", "..") for part in path.split("/")):
        raise _Reject("invalid_target", "vm_path has an empty, '.', or '..' segment")
    try:
        path.encode("utf-8")
    except UnicodeEncodeError:
        raise _Reject("invalid_target", "vm_path must be valid UTF-8") from None


def _validate(op, params):
    required, optional = _PARAMS[op]
    keys = set(params) - {"op", "expected_bytes"}
    if op in _MEDIA:
        _destination(params)
        keys -= {"main", "session_id"}
    if not required <= keys or keys - required - optional:
        raise _Reject("invalid", f"{op} takes {sorted(required)} and optional {sorted(optional)}")
    if op == "vm.download":
        source = params["source"]
        if not isinstance(source, dict) or set(source) != {"vm_path"}:
            raise _Reject("invalid_target", 'source must be {"vm_path": "…"}')
        _check_vm_path(source["vm_path"])
    elif op == "vm.upload":
        _check_vm_path(params["vm_path"])
        if "overwrite" in params and type(params["overwrite"]) is not bool:
            raise _Reject("invalid", "overwrite must be a boolean")
    elif op in _MEDIA:
        _check_text(params, "text", required=op == "chat.image")
        if params.get("output_modality", "text") not in ("text", "voice"):
            raise _Reject("invalid", "output_modality must be text or voice")
        if op == "chat.image":
            if params["mime"] not in IMAGE_MIME_TYPES:
                raise _Reject("invalid", f"mime must be one of {', '.join(IMAGE_MIME_TYPES)}")
            filename = params.get("filename")
            if filename is not None and (
                    not isinstance(filename, str) or not 0 < len(filename) <= MAX_FILENAME_CHARS
                    or not filename.isprintable()):
                raise _Reject("invalid", "filename must be a short printable string")
        device = params.get("device")
        if device is not None and (not isinstance(device, str) or not _DEVICE.fullmatch(device)):
            raise _Reject("invalid", "device must be letters, digits and dashes")
    else:
        _check_id(params, "message_id")


def _receipt(sent, session_id):
    """Validate a chat send acknowledgement like the chat operations do.

    Raises RequestRejected for an HTTP refusal and _Failure for an accepted
    request without a usable receipt.
    """
    try:
        outer = acknowledgement(sent)
    except ValueError:
        raise _Failure("Muse accepted the request without an acknowledgement") from None
    inner = outer.get("result", outer)
    if not isinstance(inner, dict):
        raise _Failure("Muse accepted the request without an acknowledgement")
    message_id = inner.get("message_id")
    if not isinstance(message_id, str) or not message_id:
        raise _Failure("Muse acknowledgement omitted the user message ID")
    if session_id is not None and (inner.get("session_id") != session_id
                                   or inner.get("is_thread") is not True):
        raise _Failure("Muse acknowledgement did not confirm the side chat")
    return inner


def _http_headers(*headers):
    return [*headers, Header("x-request-id", str(uuid.uuid4())), Header("x-app-id", APP_ID)]


async def _uninterrupted(awaitable, *, discard=None):
    """Let one SDK send finish within a bounded grace before honoring cancellation.

    Interrupting ``LinkSession._send_encrypted`` mid-frame closes the whole
    Noise session, and ``StreamingRequest`` sends call it directly. A send
    that completes within ``SEND_GRACE`` keeps the session usable. A stalled
    send is then cancelled, and the SDK closes its failed link for the service
    to reconnect. ``discard`` releases a result that arrives during deferred
    cancellation, such as a newly opened stream.
    """
    task = asyncio.ensure_future(awaitable)
    try:
        return await asyncio.shield(task)
    except asyncio.CancelledError:
        loop = asyncio.get_running_loop()
        deadline = loop.time() + SEND_GRACE
        while not task.done():
            remaining = deadline - loop.time()
            if remaining <= 0:
                task.cancel()
            try:
                await asyncio.wait({task}, timeout=remaining if remaining > 0 else None)
            except asyncio.CancelledError:
                pass
        if not task.cancelled():
            if task.exception() is None and discard is not None:
                await discard(task.result())
            else:
                task.exception()
        raise


async def _close_stream(stream):
    """Reset an incomplete request now; a no-op after EOF in both directions.

    A failed reset means the session is already failing. It must not replace
    the transfer's own terminal decision.
    """
    try:
        await _uninterrupted(stream.aclose())
    except (ConnectionError, OSError) as exc:
        LOG.debug("could not reset VM file stream (%s)", type(exc).__name__)


async def _fd_ready(fd, write):
    loop = asyncio.get_running_loop()
    future = loop.create_future()

    def ready():
        if not future.done():
            future.set_result(None)

    (loop.add_writer if write else loop.add_reader)(fd, ready)
    try:
        await future
    finally:
        (loop.remove_writer if write else loop.remove_reader)(fd)


async def _pipe_read(fd, size):
    while True:
        try:
            return os.read(fd, size)
        except BlockingIOError:
            await _fd_ready(fd, False)


async def _pipe_write(fd, data):
    view = memoryview(data)
    while view:
        try:
            view = view[os.write(fd, view):]
        except BlockingIOError:
            await _fd_ready(fd, True)


class _Transfer:
    def __init__(self, rid, params):
        self.rid = rid
        self.params = params
        self.op = None
        self.access = None
        self.limit = 0
        self.expected = None
        self.staged = 0
        self.deadline = time.monotonic() + TRANSFER_DEADLINE
        self.session = None
        self.reject = None
        self.task = None
        # queued -> replying -> running -> done
        self.phase = "queued"
        self.stop = None
        # Upstream may have received mutating bytes / the final step is dispatched.
        self.remote_possible = False
        self.confirming = False
        self.source_bytes = None
        self.source_seen = asyncio.Event()
        self.core_fd = None
        self.counted = False


class Transfers:
    """Pipe transfers for one control connection.

    Peer interface: ``operations``, ``session()`` (raises ``RpcError`` when
    unavailable), ``spawn(coro)``, and the coroutines ``reply(rid, result,
    fd=fd)`` (always takes ``fd``), ``error(rid, code, message, data)`` and
    ``notify(method, params)``. ``extras`` supplies ``TRANSFER_DIRECTIONS``
    and the ``download``/``upload`` callbacks for its operations. An upload
    callback reports a known noncommit by raising ``RpcError`` with
    ``data.kind`` ``invalid_target``, ``rejected`` or ``denied``; any other
    failure after its dispatch is ``outcome_unknown``.
    """

    _active_total = 0
    _staged_total = 0

    def __init__(self, peer, *, extras=None):
        if extras is None:
            from . import extras
        self.peer = peer
        self.extras = extras
        self.records = {}
        self.closed = False

    # -- broker entry points -------------------------------------------------

    def start(self, rid, params):
        """Reserve ``rid`` now and run its admission in a ``peer.spawn`` task."""
        record = self._reserve(rid, params)
        operation = self._run(record)
        try:
            task = self.peer.spawn(operation)
        except BaseException:
            # Ownership transfers only when spawn succeeds.
            operation.close()
            self._release(record)
            raise
        if record.task is None:
            record.task = task

    async def open(self, rid, params):
        """Reserve and run in the caller's task. Use ``start`` from the reader."""
        await self._run(self._reserve(rid, params))

    def control(self, method, params):
        """Apply ``transfer.cancel`` or ``transfer.source_done``. Unknown IDs are ignored."""
        rid = params.get("transfer") if isinstance(params, dict) else None
        record = self.records.get(rid) if isinstance(rid, str) else None
        if record is None:
            return
        if method == "transfer.cancel":
            self._interrupt(record, "cancelled", "cancelled by peer")
        elif method == "transfer.source_done":
            count = params.get("bytes")
            if record.access != "write":
                self._interrupt(record, "failed", "source_done is only valid for uploads")
            elif type(count) is not int or not 0 <= count <= MAX_BYTE_COUNT:
                self._interrupt(record, "failed", "invalid source_done byte count")
            elif record.source_bytes is None:
                record.source_bytes = count
                record.source_seen.set()
            elif record.source_bytes != count:
                self._interrupt(record, "failed", "conflicting source_done byte counts")

    async def close(self):
        """Stop every transfer of a lost connection and release its resources."""
        self.closed = True
        current = asyncio.current_task()
        tasks = []
        for record in list(self.records.values()):
            if record.stop is None:
                record.stop = ("failed", "control connection closed")
            if record.task is not None and record.task is not current and not record.task.done():
                record.task.cancel()
                tasks.append(record.task)
        if tasks:
            _, pending = await asyncio.wait(tasks, timeout=DISCONNECT_GRACE)
            if pending:
                LOG.warning("%d transfer tasks still cleaning up after disconnect", len(pending))
        for record in list(self.records.values()):
            # An SDK call may still be unwinding. Its task owns the FD and
            # quota until _run's finally. A task cancelled before its first
            # instruction never entered that finally and needs cleanup here.
            if record.task is None or record.task.done():
                self._release(record)

    # -- admission -----------------------------------------------------------

    @property
    def operations(self):
        """Transfer op -> peer pipe access. Core operations take precedence."""
        return {**self.extras.TRANSFER_DIRECTIONS, **DIRECTIONS}

    def _reserve(self, rid, params):
        record = _Transfer(rid, params)
        try:
            self._admit(record)
        except _Reject as exc:
            record.reject = (exc.kind, str(exc))
            return record
        self.records[rid] = record
        record.counted = True
        Transfers._active_total += 1
        Transfers._staged_total += record.staged
        return record

    def _admit(self, record):
        params = record.params
        if self.closed:
            raise _Reject("unavailable", "control connection closed")
        if record.rid in self.records:
            raise _Reject("invalid", "transfer ID already in use")
        if not isinstance(params, dict):
            raise _Reject("invalid", "params must be an object")
        op = params.get("op")
        access = self.operations.get(op) if isinstance(op, str) else None
        if access is None:
            raise _Reject("invalid", "unknown transfer operation")
        if op not in self.peer.operations:
            raise _Reject("denied", f"{op} not granted")
        if access not in ("read", "write"):
            raise _Reject("unavailable", f"{op} declares an unknown pipe access")
        record.op, record.access = op, access
        if op in DIRECTIONS:
            _validate(op, params)
            record.limit = LIMITS[op]
            record.staged = record.limit if op in _STAGED else 0
        else:
            record.limit = EXTRA_DOWNLOAD_LIMIT if access == "read" else EXTRA_UPLOAD_LIMIT
            record.staged = record.limit if access == "write" else 0
        expected = params.get("expected_bytes")
        if expected is not None:
            if type(expected) is not int or not 0 <= expected <= MAX_BYTE_COUNT:
                raise _Reject("invalid", "expected_bytes must be a nonnegative integer")
            if expected > record.limit:
                raise _Reject("limit", f"expected_bytes exceeds the {record.limit}-byte limit")
            record.expected = expected
        if len(self.records) >= MAX_ACTIVE_PER_PEER:
            raise _Reject("limit", "too many active transfers on this connection")
        if Transfers._active_total >= MAX_ACTIVE_TOTAL:
            raise _Reject("limit", "too many active transfers")
        if Transfers._staged_total + record.staged > MAX_STAGED_TOTAL:
            raise _Reject("limit", "staging memory exhausted")
        record.session = self._session()
        if record.session is None:
            raise _Reject("unavailable", "Muse session is not connected")

    def _interrupt(self, record, status, reason):
        # A dispatched final step runs to its own confirmation or deadline.
        if record.phase == "done" or record.confirming or record.stop is not None:
            return
        record.stop = (status, reason)
        if record.phase == "running" and record.task is not None:
            record.task.cancel()

    def _release(self, record):
        if record.core_fd is not None:
            os.close(record.core_fd)
            record.core_fd = None
        if record.counted:
            record.counted = False
            Transfers._active_total -= 1
            Transfers._staged_total -= record.staged
        if self.records.get(record.rid) is record:
            del self.records[record.rid]

    # -- lifecycle -----------------------------------------------------------

    async def _run(self, record):
        record.task = asyncio.current_task()
        try:
            if self.closed:
                return
            if record.reject is None and record.stop is not None:
                status, reason = record.stop
                record.reject = ("cancelled" if status == "cancelled" else "invalid", reason)
            if record.reject is None:
                try:
                    read_end, write_end = os.pipe2(os.O_CLOEXEC)
                except OSError as exc:
                    record.reject = ("limit", f"cannot allocate pipe: {exc.strerror}")
            if record.reject is not None:
                record.phase = "done"
                await self._send_error(record.rid, *record.reject)
                return
            client_fd = write_end if record.access == "write" else read_end
            record.core_fd = read_end if record.access == "write" else write_end
            os.set_blocking(record.core_fd, False)
            # Commit point: from here the success reply and one terminal follow.
            record.phase = "replying"
            try:
                await self.peer.reply(record.rid, {"transfer": record.rid, "fd": record.access},
                                      fd=client_fd)
            except (OSError, ValueError, TimeoutError) as exc:
                LOG.debug("transfer %s reply failed (%s)", record.rid, type(exc).__name__)
                record.phase = "done"
                return
            record.phase = "running"
            if record.stop is not None:
                status, payload = record.stop[0], {"reason": record.stop[1]}
            else:
                status, payload = await self._execute(record)
            record.phase = "done"
            # A download consumer sees EOF before it reads the terminal result.
            os.close(record.core_fd)
            record.core_fd = None
            if not self.closed:
                await self._send_ended(record, status, payload)
        finally:
            record.phase = "done"
            self._release(record)

    async def _execute(self, record):
        try:
            async with asyncio.timeout_at(self._loop_deadline(record)):
                result, count = await self._operation(record)
            try:
                encoded = json.dumps(result, allow_nan=False, separators=(",", ":"))
            except (TypeError, ValueError, RecursionError):
                encoded = None
            if not isinstance(result, dict) or encoded is None or len(encoded) > MAX_RESULT_BYTES:
                raise _Failure("operation returned an invalid or oversized result")
            return "completed", {"bytes": count, "result": result}
        except asyncio.CancelledError:
            # Re-raise unless the only pending cancellation is _interrupt's.
            if self.closed or record.stop is None or asyncio.current_task().uncancel() > 0:
                raise
            status, reason = record.stop
            if record.remote_possible:
                return "outcome_unknown", {"reason": f"{reason} after upload bytes may have "
                                                     "reached Muse"}
            return status, {"reason": reason}
        except TimeoutError:
            reason, no_effect = "transfer deadline exceeded", False
        except (HTTPStatusError, HttpStreamError, RequestRejected) as exc:
            reason = f"Muse refused the request: HTTP {exc.status}"
            no_effect = exc.status is not None and 400 <= exc.status < 500
        except RpcError as exc:
            kind = exc.data.get("kind") if isinstance(exc.data, dict) else None
            reason, no_effect = str(exc), kind in _NONCOMMIT_KINDS
        except _Failure as exc:
            reason, no_effect = str(exc), False
        except (OSError, ValueError, BufferError) as exc:
            reason, no_effect = str(exc) or type(exc).__name__, False
        except Exception as exc:  # noqa: BLE001 - extras are a plugin boundary
            LOG.exception("transfer %s (%s) failed", record.rid, record.op)
            reason, no_effect = f"internal error ({type(exc).__name__})", False
        status = "outcome_unknown" if record.remote_possible and not no_effect else "failed"
        return status, {"reason": reason}

    @staticmethod
    def _loop_deadline(record):
        loop = asyncio.get_running_loop()
        return loop.time() + max(0, record.deadline - time.monotonic())

    async def _send_error(self, rid, kind, message):
        try:
            await self.peer.error(rid, OPEN_ERROR, _bounded(message), {"kind": kind})
        except (OSError, ValueError, TimeoutError) as exc:
            LOG.debug("transfer %s rejection undeliverable (%s)", rid, type(exc).__name__)

    async def _send_ended(self, record, status, payload):
        params = {"transfer": record.rid, "status": status}
        if "reason" in payload:
            params["reason"] = _bounded(payload["reason"])
        else:
            params.update(payload)
        try:
            await self.peer.notify("transfer.ended", params)
        except (OSError, ValueError, TimeoutError) as exc:
            LOG.debug("transfer %s terminal undeliverable (%s)", record.rid, type(exc).__name__)

    # -- byte movement -------------------------------------------------------

    def _session(self):
        """The live upstream session, or None when the peer reports it unavailable."""
        try:
            return self.peer.session()
        except RpcError:
            return None

    def _check_session(self, record):
        if self._session() is not record.session:
            raise _Failure("Muse session changed during the transfer")

    async def _produce(self, record, chunk, total):
        if record.phase != "running" or record.core_fd is None:
            raise _Failure("transfer is no longer running")
        total += len(chunk)
        if total > record.limit:
            raise _Failure(f"source exceeds the {record.limit}-byte limit")
        if record.expected is not None and total > record.expected:
            raise _Failure("source is longer than expected_bytes")
        try:
            await _pipe_write(record.core_fd, chunk)
        except BrokenPipeError:
            raise _Failure("peer closed the download pipe") from None
        return total

    @staticmethod
    def _check_total(record, total):
        if record.expected is not None and total != record.expected:
            raise _Failure("byte count does not match expected_bytes")

    async def _drain(self, record, sink):
        """Copy the upload pipe to sink, then require EOF and a matching source_done."""
        total = 0
        while True:
            chunk = await _pipe_read(record.core_fd, CHUNK_BYTES)
            if not chunk:
                break
            total += len(chunk)
            if total > record.limit:
                raise _Failure(f"source exceeds the {record.limit}-byte limit")
            if record.expected is not None and total > record.expected:
                raise _Failure("source is longer than expected_bytes")
            await sink(chunk)
        try:
            async with asyncio.timeout(SOURCE_DONE_GRACE):
                await record.source_seen.wait()
        except TimeoutError:
            raise _Failure("pipe reached EOF without source_done") from None
        if record.source_bytes != total:
            raise _Failure("source_done byte count does not match the pipe")
        self._check_total(record, total)
        return total

    async def _stage(self, record):
        data = bytearray()

        async def sink(chunk):
            data.extend(chunk)

        total = await self._drain(record, sink)
        return bytes(data), total

    # -- operations ----------------------------------------------------------

    async def _operation(self, record):
        params = record.params
        session = record.session
        if record.op not in DIRECTIONS:
            return await self._extra(record)
        self._check_session(record)
        if record.op == "vm.download":
            return await self._vm_download(record, params["source"]["vm_path"])
        if record.op == "vm.upload":
            return await self._vm_upload(record, params["vm_path"], params.get("overwrite", False))
        if record.op == "chat.tts":
            total = 0
            async with contextlib.aclosing(session.stream_tts(params["message_id"])) as chunks:
                async for chunk in chunks:
                    total = await self._produce(record, chunk, total)
            self._check_total(record, total)
            return {}, total
        data, total = await self._stage(record)
        session_id = params.get("session_id")
        if record.op == "chat.image":
            check_image(data, params["mime"])
            self._check_session(record)
            record.remote_possible = record.confirming = True
            sent = await session.send_image(
                data, params["mime"], session_id, message=params["text"],
                filename=params.get("filename"),
                output_modality=params.get("output_modality", "text"))
        else:
            if not data:
                raise _Failure("the voice note is empty")
            self._check_session(record)
            record.remote_possible = record.confirming = True
            sent = await session.send_voice(
                data, session_id, message=params.get("text", ""),
                output_modality=params.get("output_modality"), device=params.get("device"))
        return _receipt(sent, session_id), total

    async def _vm_download(self, record, vm_path):
        path = "/fs/raw/" + quote(vm_path, safe="/")
        stream = await _uninterrupted(record.session.stream_request(
            "GET", path, headers=_http_headers(Header("Accept", "application/octet-stream"))),
            discard=_close_stream)
        total = 0
        try:
            await _uninterrupted(stream.half_close())
            await stream.wait_response()
            async for chunk in stream:
                total = await self._produce(record, chunk, total)
        finally:
            await _close_stream(stream)
        self._check_total(record, total)
        return {}, total

    async def _vm_upload(self, record, vm_path, overwrite):
        boundary = "amused-" + secrets.token_hex(16)
        filename = vm_path.rsplit("/", 1)[-1]

        def field(name, value):
            return (f'--{boundary}\r\nContent-Disposition: form-data; name="{name}"\r\n\r\n'
                    f"{value}\r\n")

        preamble = field("path", vm_path)
        if overwrite:
            preamble += field("overwrite", "true")
        preamble += (f'--{boundary}\r\nContent-Disposition: form-data; name="file"; '
                     f'filename="{filename}"\r\nContent-Type: application/octet-stream\r\n\r\n')
        stream = None

        def refused():
            # An HTTP 4xx head before the body ends is an explicit noncommit.
            if stream is not None and stream.status is not None and not 200 <= stream.status < 300:
                raise HTTPStatusError(stream.status, b"")

        async def begin():
            nonlocal stream
            self._check_session(record)
            # Start upstream only once the producer has supplied data or a
            # validated EOF, so an early stop cannot leave a partial POST.
            record.remote_possible = True
            stream = await _uninterrupted(record.session.stream_request(
                "POST", "/fs/upload", headers=_http_headers(
                    Header("Content-Type", f"multipart/form-data; boundary={boundary}"))),
                discard=_close_stream)
            await _uninterrupted(stream.send_body(preamble.encode()))

        async def sink(chunk):
            if stream is None:
                await begin()
            refused()
            await _uninterrupted(stream.send_body(chunk))

        try:
            total = await self._drain(record, sink)
            if stream is None:
                await begin()
            refused()
            self._check_session(record)
            record.confirming = True
            await _uninterrupted(stream.send_body(f"\r\n--{boundary}--\r\n".encode(),
                                                  end_body=True))
            await stream.wait_response()
            drained = 0
            while drained < MAX_RESPONSE_DRAIN:
                chunk = await stream.read()
                if chunk is None:
                    break
                drained += len(chunk)
        finally:
            if stream is not None:
                await _close_stream(stream)
        return {"vm_path": vm_path}, total

    async def _extra(self, record):
        params = dict(record.params)
        if record.access == "read":
            total = 0

            async def write(chunk):
                nonlocal total
                if not isinstance(chunk, (bytes, bytearray, memoryview)):
                    raise TypeError("extras download must write bytes")
                self._check_session(record)
                total = await self._produce(record, bytes(chunk), total)

            self._check_session(record)
            result = await self.extras.download(self.peer, params, write)
            self._check_total(record, total)
            return result, total
        data, total = await self._stage(record)
        self._check_session(record)
        record.remote_possible = record.confirming = True
        return await self.extras.upload(self.peer, params, data), total


# -- named terminal commands -------------------------------------------------

def _input_file(value):
    path = Path(value)
    try:
        info = path.stat()
    except OSError as exc:
        raise ValueError(f"cannot read {value}: {exc.strerror}") from None
    if not stat.S_ISREG(info.st_mode):
        raise ValueError(f"{value} is not a regular file")
    if not os.access(path, os.R_OK):
        raise ValueError(f"{value} is not readable")
    return str(path), info.st_size


def _output_file(value):
    """Refuse to replace anything. The client creates the file as the caller."""
    path = Path(value)
    if os.path.lexists(path):
        raise ValueError(f"{value} already exists")
    parent = path.parent
    if not parent.is_dir():
        raise ValueError(f"{parent} is not a directory")
    if not os.access(parent, os.W_OK | os.X_OK):
        raise ValueError(f"{parent} is not writable")
    return str(path)


async def _run_download(args, client):
    output = _output_file(args.output)
    params = {"op": "vm.download", "source": {"vm_path": args.vm_path}}
    if args.expected_bytes is not None:
        params["expected_bytes"] = args.expected_bytes
    return await client.transfer(params, output_path=output)


async def _run_upload(args, client):
    path, size = _input_file(args.input)
    params = {"op": "vm.upload", "vm_path": args.vm_path, "expected_bytes": size}
    if args.overwrite:
        params["overwrite"] = True
    return await client.transfer(params, input_path=path)


def _media_params(op, args, size):
    params = {"op": op, "expected_bytes": size}
    params.update({"main": True} if args.main else {"session_id": args.session})
    for key in ("text", "mime", "filename", "output_modality", "device"):
        value = getattr(args, key, None)
        if value is not None:
            params[key] = value
    return params


async def _run_image(args, client):
    path, size = _input_file(args.input)
    return await client.transfer(_media_params("chat.image", args, size), input_path=path)


async def _run_voice(args, client):
    path, size = _input_file(args.input)
    return await client.transfer(_media_params("chat.voice", args, size), input_path=path)


async def _run_tts(args, client):
    output = _output_file(args.output)
    return await client.transfer({"op": "chat.tts", "message_id": args.message_id},
                                 output_path=output)


def _byte_count(value):
    count = int(value)
    if not 0 <= count <= MAX_BYTE_COUNT:
        raise ValueError("byte count out of range")
    return count


def _add_timeout(parser):
    # The client deadline covers open, copy and the terminal result. Outlast
    # the broker's transfer deadline so its own terminal decision arrives.
    parser.add_argument("--timeout", type=float, default=TRANSFER_DEADLINE + 30,
                        help="Whole-operation deadline in seconds "
                             f"(default {TRANSFER_DEADLINE + 30})")


def _add_destination(parser):
    group = parser.add_mutually_exclusive_group(required=True)
    group.add_argument("--session", help="Side-chat session ID")
    group.add_argument("--main", action="store_true", help="The main chat")


def add_parsers(sdk_subparsers):
    """Add the ``file`` and ``media`` groups. Each leaf sets ``sdk_run(args, client)``."""
    files = sdk_subparsers.add_parser("file", help="Move files to and from the Muse VM")
    file_commands = files.add_subparsers(dest="file_command", required=True)
    download = file_commands.add_parser("download", help="Copy a VM file to a new local file")
    download.add_argument("--vm-path", required=True, help="Path relative to the VM file root")
    download.add_argument("--output", required=True, help="New local file to create")
    download.add_argument("--expected-bytes", type=_byte_count)
    _add_timeout(download)
    download.set_defaults(sdk_run=_run_download)
    upload = file_commands.add_parser("upload", help="Copy a local file to the VM")
    upload.add_argument("--vm-path", required=True, help="Path relative to the VM file root")
    upload.add_argument("--input", required=True, help="Local regular file to send")
    upload.add_argument("--overwrite", action="store_true", help="Replace an existing VM file")
    _add_timeout(upload)
    upload.set_defaults(sdk_run=_run_upload)

    media = sdk_subparsers.add_parser("media", help="Send images and voice, or fetch TTS audio")
    media_commands = media.add_subparsers(dest="media_command", required=True)
    image = media_commands.add_parser("image", help="Send text and one image as a chat message")
    _add_destination(image)
    image.add_argument("--text", required=True)
    image.add_argument("--mime", required=True, choices=IMAGE_MIME_TYPES)
    image.add_argument("--filename", help="Filename label on the message (not a VM path)")
    image.add_argument("--output-modality", choices=("text", "voice"))
    image.add_argument("--input", required=True, help="Image file, 2 MiB at most")
    _add_timeout(image)
    image.set_defaults(sdk_run=_run_image)
    voice = media_commands.add_parser("voice", help="Send a WAV voice note as a chat message")
    _add_destination(voice)
    voice.add_argument("--text", help="Optional instructions sent with the audio")
    voice.add_argument("--output-modality", choices=("text", "voice"))
    voice.add_argument("--device", help="Reply style hint, such as mcu-wearable")
    voice.add_argument("--input", required=True, help="WAV file, 2 MiB at most")
    _add_timeout(voice)
    voice.set_defaults(sdk_run=_run_voice)
    tts = media_commands.add_parser("tts", help="Save MP3 speech for a voice-modality reply")
    tts.add_argument("--message-id", required=True, help="Assistant message ID")
    tts.add_argument("--output", required=True, help="New local MP3 file to create")
    _add_timeout(tts)
    tts.set_defaults(sdk_run=_run_tts)
