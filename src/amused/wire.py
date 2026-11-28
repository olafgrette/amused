"""Linux Unix-stream framing shared by the broker and its local peers."""

import array
import asyncio
import fcntl
import json
import os
import socket
import stat
import struct
from contextlib import closing


MAX_FRAME = 1024 * 1024
FRAME_TIMEOUT = 10
_LENGTH = struct.Struct(">I")
_ANCILLARY_SPACE = socket.CMSG_SPACE(array.array("i").itemsize)


class WireError(ValueError):
    """The connection cannot safely carry another frame."""


def _reject_constant(token):
    raise WireError(f"invalid JSON constant {token}")


def _unique_object(pairs):
    obj = dict(pairs)
    if len(obj) != len(pairs):
        raise WireError("duplicate JSON key")
    return obj


def decode_json_object(data):
    """Decode a UTF-8 protocol object, rejecting duplicate keys and non-JSON constants."""
    try:
        message = json.loads(data.decode("utf-8"), parse_constant=_reject_constant,
                             object_pairs_hook=_unique_object)
    except (ValueError, RecursionError) as exc:
        raise WireError("invalid JSON frame") from exc
    if not isinstance(message, dict):
        raise WireError("expected a JSON object")
    return message


def _encode(message):
    if not isinstance(message, dict):
        raise WireError("expected an object")
    try:
        data = json.dumps(message, allow_nan=False, separators=(",", ":")).encode()
    except (ValueError, TypeError, RecursionError) as exc:
        raise WireError("invalid JSON frame") from exc
    if len(data) > MAX_FRAME:
        raise WireError("frame too large")
    return _LENGTH.pack(len(data)) + data


def _read_chunk(sock, size, allow_fd):
    data, ancillary, flags, _ = sock.recvmsg(
        size, _ANCILLARY_SPACE, socket.MSG_CMSG_CLOEXEC
    )
    rights = []
    invalid = bool(flags & socket.MSG_CTRUNC)
    for level, kind, payload in ancillary:
        if (level, kind) != (socket.SOL_SOCKET, socket.SCM_RIGHTS):
            invalid = True
            continue
        values = array.array("i")
        usable = len(payload) - len(payload) % values.itemsize
        values.frombytes(payload[:usable])
        rights.extend(values)
        invalid |= usable != len(payload)
    if invalid or len(rights) > int(allow_fd) or (rights and not data):
        for fd in rights:
            os.close(fd)
        raise WireError("invalid or misplaced ancillary data")
    if not data:
        raise EOFError("control socket closed")
    return data, rights[0] if rights else None


def _check_fd(message, fd, expected_direction):
    if expected_direction is None and fd is None:
        return
    result = message.get("result")
    if (fd is None or expected_direction not in ("read", "write")
            or not isinstance(result, dict) or message.get("jsonrpc") != "2.0"
            or not isinstance(message.get("id"), str)
            or result.get("transfer") != message["id"]
            or result.get("fd") != expected_direction
            or "error" in message or "method" in message):
        raise WireError("descriptor and transfer response do not match")
    flags = fcntl.fcntl(fd, fcntl.F_GETFL)
    access = flags & os.O_ACCMODE
    direction = {os.O_RDONLY: "read", os.O_WRONLY: "write"}.get(access)
    if (flags & os.O_PATH or not stat.S_ISFIFO(os.fstat(fd).st_mode) or direction is None
            or expected_direction != direction):
        raise WireError("wrong pipe type or direction")


class _Reader:
    def __init__(self, pending_opens):
        self.pending_opens = pending_opens
        self.header = bytearray()
        self.body = bytearray()
        self.fd = None

    def begin(self, sock):
        if not self.header:
            first, self.fd = _read_chunk(sock, 1, True)
            self.header.extend(first)

    def read(self, sock):
        self.begin(sock)
        try:
            while len(self.header) < _LENGTH.size:
                chunk, _ = _read_chunk(sock, _LENGTH.size - len(self.header), False)
                self.header.extend(chunk)
            length, = _LENGTH.unpack(self.header)
            if not 0 < length <= MAX_FRAME:
                raise WireError("invalid frame length")
            while len(self.body) < length:
                chunk, _ = _read_chunk(sock, min(65536, length - len(self.body)), False)
                self.body.extend(chunk)
        except EOFError as exc:
            raise WireError("truncated control frame") from exc
        message = decode_json_object(self.body)
        rid = message.get("id")
        expected = None
        if (isinstance(rid, str) and self.pending_opens is not None
                and "result" in message and "method" not in message):
            expected = self.pending_opens.get(rid)
        _check_fd(message, self.fd, expected)
        fd, self.fd = self.fd, None
        return message, fd

    def close(self):
        if self.fd is not None:
            os.close(self.fd)
            self.fd = None


class _Writer:
    def __init__(self, data, fd):
        self.data = memoryview(data)
        self.fd = fd

    def write(self, sock):
        if self.fd is not None:
            rights = array.array("i", [self.fd])
            if sock.sendmsg([self.data[:1]], [(socket.SOL_SOCKET, socket.SCM_RIGHTS, rights)]) != 1:
                raise ConnectionError("descriptor handoff did not advance")
            self.close()
            self.data = self.data[1:]
        while self.data:
            size = sock.send(self.data)
            if size == 0:
                raise ConnectionError("frame write did not advance")
            self.data = self.data[size:]

    def close(self):
        if self.fd is not None:
            os.close(self.fd)
            self.fd = None


def _writer(message, fd):
    try:
        if fd is not None:
            result = message.get("result")
            _check_fd(message, fd, result.get("fd") if isinstance(result, dict) else None)
        return _Writer(_encode(message), fd)
    except BaseException:
        if fd is not None:
            os.close(fd)
        raise


def recv_frame(sock, *, pending_opens=None):
    """Read one frame. Only the named pending opens can return an owned pipe FD."""
    with closing(_Reader(pending_opens)) as reader:
        return reader.read(sock)


def send_frame(sock, message, fd=None):
    """Send one frame. Ownership of fd passes to this function even on failure."""
    with closing(_writer(message, fd)) as writer:
        writer.write(sock)


async def _when_ready(sock, operation, *, write=False):
    loop = asyncio.get_running_loop()
    register = loop.add_writer if write else loop.add_reader
    remove = loop.remove_writer if write else loop.remove_reader
    while True:
        try:
            return operation(sock)
        except BlockingIOError:
            future = loop.create_future()
            fileno = sock.fileno()

            def ready():
                if not future.done():
                    future.set_result(None)

            register(fileno, ready)
            try:
                await future
            finally:
                remove(fileno)


async def recv_frame_async(sock, *, pending_opens=None):
    """Allow an idle connection. Bound the time to finish a started frame."""
    with closing(_Reader(pending_opens)) as reader:
        await _when_ready(sock, reader.begin)
        async with asyncio.timeout(FRAME_TIMEOUT):
            return await _when_ready(sock, reader.read)


async def send_frame_async(sock, message, fd=None):
    """Write one frame. The caller serializes writers and transfers FD ownership."""
    with closing(_writer(message, fd)) as writer:
        async with asyncio.timeout(FRAME_TIMEOUT):
            await _when_ready(sock, writer.write, write=True)
