import argparse
import asyncio
import inspect
import itertools
import os
from pathlib import Path
import tempfile
import types
import unittest
from unittest.mock import patch

from musegadget.link_client import HttpStreamError, LinkSession
from musegadget.noise import ApplicationResponse, BodyChunk, Reset, ServiceFrame

from amused import transfers
from amused.broker import RpcError
from amused.transfers import OPERATIONS, Transfers


PIPE_PLUS = 300 * 1024  # larger than the default 64 KiB pipe capacity
PNG = b"\x89PNG\r\n\x1a\n" + bytes(range(256)) * 4
NO_EXTRAS = types.SimpleNamespace(TRANSFER_DIRECTIONS={})


def open_fds():
    return len(os.listdir("/proc/self/fd"))


class WireSession:
    """Run the pinned LinkSession.stream_request and StreamingRequest over a
    recorded transport. Responses arrive through StreamingRequest.on_frame."""

    stream_request = LinkSession.stream_request

    def __init__(self, *, status=200, body=(), respond="end", hold=False, delays=None,
                 stall=()):
        self._requests = {}
        self._transport = self
        self.ids = itertools.count(1, 2)
        self.frames = []
        self.status, self.body, self.respond_on, self.hold = status, list(body), respond, hold
        self.delays, self.stall = delays or {}, set(stall)
        self.cancelled_send = False
        self.held = []

    # Transport methods called by the SDK.
    def start_stream_request(self, method, path, headers=None):
        stream_id = next(self.ids)
        self.frames.append(("start", stream_id, method, path, headers))
        return types.SimpleNamespace(stream_id=stream_id)

    def encrypt_body_chunk(self, stream_id, data, end_body=False):
        self.frames.append(("body", stream_id, bytes(data), end_body))

    def encrypt_reset(self, stream_id, reason=""):
        self.frames.append(("reset", stream_id))

    async def _send_encrypted(self, encrypt, *, check=None):
        if check is not None:
            check()
        encrypt()
        frame = self.frames[-1]
        try:
            if frame[0] in self.stall:
                await asyncio.get_running_loop().create_future()
            await asyncio.sleep(self.delays.get(frame[0], 0.001))
        except asyncio.CancelledError:
            # The real session closes itself when a send is interrupted.
            self.cancelled_send = True
            raise
        if frame[0] == "body" and (frame[3] or self.respond_on == "first"):
            if self.hold:
                self.held.append(frame[1])
            else:
                asyncio.get_running_loop().call_soon(self.respond, frame[1])

    def respond(self, stream_id, *, lose=False):
        stream = self._requests.get(stream_id)
        if stream is None or stream.status is not None:
            return
        if lose:
            stream.on_frame(ServiceFrame.reset(stream_id, Reset(reason="lost")))
            return
        stream.on_frame(ServiceFrame.response(stream_id, ApplicationResponse(
            status=self.status, body=b"", end_body=not self.body)))
        for index, chunk in enumerate(self.body):
            stream.on_frame(ServiceFrame.body_chunk(stream_id, BodyChunk(
                data=chunk, end_body=index == len(self.body) - 1)))

    def sent_body(self):
        return b"".join(f[2] for f in self.frames if f[0] == "body")

    def ended(self):
        return any(f[0] == "body" and f[3] for f in self.frames)

    def reset(self):
        return any(f[0] == "reset" for f in self.frames)

    def kinds(self):
        return [f[0] for f in self.frames]


class ChatSession:
    """Chat sends checked against the pinned LinkSession signatures."""

    def __init__(self):
        self.sent = []
        self.result = {"ok": True, "status": 200, "response": {
            "message_id": "U1", "session_id": "S-1", "is_thread": True}}
        self.hold = None
        self.tts = [b"ID3", b"x" * PIPE_PLUS]

    async def _send(self, method, *args, **kwargs):
        inspect.signature(method).bind(self, *args, **kwargs)
        self.sent.append((method.__name__, args, kwargs))
        if self.hold is not None:
            await self.hold
        if isinstance(self.result, BaseException):
            raise self.result
        return self.result

    async def send_image(self, *args, **kwargs):
        return await self._send(LinkSession.send_image, *args, **kwargs)

    async def send_voice(self, *args, **kwargs):
        return await self._send(LinkSession.send_voice, *args, **kwargs)

    async def stream_tts(self, message_id):
        for chunk in self.tts:
            await asyncio.sleep(0)
            yield chunk


class FakePeer:
    """Mirrors broker.Peer: async reply/error/notify, spawn, RpcError sessions."""

    def __init__(self, operations=OPERATIONS, session=None):
        self.operations = frozenset(operations)
        self.current = session if session is not None else ChatSession()
        self.events = []
        self.fds = {}
        self.tasks = set()
        self.ended = {}
        self.reply_error = None

    def session(self):
        if self.current is None:
            raise RpcError(-32004, "gadget is not registered", {"kind": "unavailable"})
        return self.current

    def spawn(self, coro):
        task = asyncio.get_running_loop().create_task(coro)
        self.tasks.add(task)
        return task

    async def reply(self, rid, result, fd=None):
        if self.reply_error is not None:
            os.close(fd)
            raise self.reply_error
        self.events.append(("reply", rid, result))
        self.fds[rid] = fd

    async def error(self, rid, code, message, data=None):
        self.events.append(("error", rid, code, message, data))

    async def notify(self, method, params):
        self.events.append(("notify", method, params))
        self.ended.setdefault(params["transfer"], asyncio.get_running_loop().create_future())
        self.ended[params["transfer"]].set_result(params)

    async def terminal(self, rid):
        future = self.ended.setdefault(rid, asyncio.get_running_loop().create_future())
        async with asyncio.timeout(5):
            return await future

    async def settle(self):
        await asyncio.gather(*self.tasks, return_exceptions=True)

    def errors(self):
        return [event for event in self.events if event[0] == "error"]


async def read_all(fd):
    loop = asyncio.get_running_loop()
    data = bytearray()
    with os.fdopen(fd, "rb", buffering=0) as stream:
        while chunk := await loop.run_in_executor(None, stream.read, 65536):
            data.extend(chunk)
    return bytes(data)


async def write_all(fd, data, *, close=True):
    def run():
        view = memoryview(data)
        while view:
            view = view[os.write(fd, view):]
        if close:
            os.close(fd)
    await asyncio.get_running_loop().run_in_executor(None, run)


async def until(condition):
    async with asyncio.timeout(2):
        while not condition():
            await asyncio.sleep(0)


class Base(unittest.IsolatedAsyncioTestCase):
    extras = NO_EXTRAS
    operations = OPERATIONS

    def setUp(self):
        self.fds = open_fds()
        self.peer = FakePeer(self.operations)
        self.transfers = Transfers(self.peer, extras=self.extras)

    async def asyncTearDown(self):
        await self.transfers.close()
        await self.peer.settle()
        self.assertEqual(Transfers._active_total, 0)
        self.assertEqual(Transfers._staged_total, 0)
        self.assertEqual(open_fds(), self.fds)

    async def opened(self, rid, params):
        self.transfers.start(rid, params)
        await until(lambda: rid in self.peer.fds or any(e[1] == rid for e in self.peer.errors()))
        return self.peer.fds.pop(rid, None)

    async def upload(self, rid, params, data, *, done=True, count=None):
        fd = await self.opened(rid, params)
        await write_all(fd, data)
        if done:
            self.transfers.control("transfer.source_done",
                                   {"transfer": rid, "bytes": len(data) if count is None else count})
        return await self.peer.terminal(rid)

    def wire(self, **options):
        self.peer.current = WireSession(**options)
        return self.peer.current


class VmTransferTests(Base):
    async def test_download_larger_than_pipe_and_empty(self):
        for rid, payload in (("p1", os.urandom(PIPE_PLUS)), ("p2", b"")):
            with self.subTest(size=len(payload)):
                wire = self.wire(body=[payload[i:i + 70000] for i in range(0, len(payload), 70000)])
                fd = await self.opened(rid, {"op": "vm.download", "source": {"vm_path": "a b/c.bin"},
                                             "expected_bytes": len(payload)})
                self.assertEqual(await read_all(fd), payload)
                self.assertEqual(await self.peer.terminal(rid), {
                    "transfer": rid, "status": "completed", "bytes": len(payload), "result": {}})
                self.assertEqual(wire.frames[0][2:4], ("GET", "/fs/raw/a%20b/c.bin"))
                self.assertEqual(wire.kinds(), ["start", "body"])  # no reset after EOF
        self.assertEqual([event[0] for event in self.peer.events],
                         ["reply", "notify", "reply", "notify"])

    async def test_download_http_refusal_and_length_mismatch_fail(self):
        wire = self.wire(status=404, body=[b"not found"])
        fd = await self.opened("p1", {"op": "vm.download", "source": {"vm_path": "missing"}})
        self.assertEqual(await read_all(fd), b"")
        self.assertEqual(await self.peer.terminal("p1"), {
            "transfer": "p1", "status": "failed", "reason": "Muse refused the request: HTTP 404"})
        self.assertNotIn("reset", wire.kinds())
        self.wire(body=[b"abcd"])
        fd = await self.opened("p2", {"op": "vm.download", "source": {"vm_path": "x"},
                                      "expected_bytes": 3})
        await read_all(fd)
        self.assertEqual((await self.peer.terminal("p2"))["status"], "failed")

    async def test_download_reader_closing_fails_and_resets(self):
        wire = self.wire(body=[b"x" * 65536] * 8)
        fd = await self.opened("p1", {"op": "vm.download", "source": {"vm_path": "x"}})
        os.close(fd)
        self.assertEqual((await self.peer.terminal("p1"))["status"], "failed")
        self.assertEqual(wire._requests, {})

    async def test_upload_either_order_withholds_delimiter_until_source_done(self):
        for rid, early in (("p1", False), ("p2", True)):
            with self.subTest(source_done_first=early):
                wire = self.wire(body=[b'{"ok":true}'])
                data = os.urandom(PIPE_PLUS)
                fd = await self.opened(rid, {"op": "vm.upload", "vm_path": "runs/t.bin",
                                             "expected_bytes": len(data), "overwrite": True})
                if early:
                    for _ in range(2):
                        self.transfers.control("transfer.source_done",
                                               {"transfer": rid, "bytes": len(data)})
                await write_all(fd, data)
                await asyncio.sleep(0.05)
                if not early:
                    self.assertFalse(wire.ended())
                    self.transfers.control("transfer.source_done",
                                           {"transfer": rid, "bytes": len(data)})
                self.assertEqual(await self.peer.terminal(rid), {
                    "transfer": rid, "status": "completed", "bytes": len(data),
                    "result": {"vm_path": "runs/t.bin"}})
                start = wire.frames[0]
                self.assertEqual(start[2:4], ("POST", "/fs/upload"))
                content_type = next(h.value for h in start[4] if h.key == "Content-Type")
                boundary = content_type.split("boundary=")[1]
                body = wire.sent_body()
                self.assertTrue(body.endswith(f"\r\n--{boundary}--\r\n".encode()))
                self.assertIn(b'name="path"\r\n\r\nruns/t.bin\r\n', body)
                self.assertIn(b'name="overwrite"\r\n\r\ntrue\r\n', body)
                self.assertIn(data, body)
                self.assertNotIn("reset", wire.kinds())

    async def test_empty_upload_starts_upstream_only_after_validation(self):
        wire = self.wire()
        fd = await self.opened("p1", {"op": "vm.upload", "vm_path": "empty", "expected_bytes": 0})
        os.close(fd)
        await asyncio.sleep(0.05)
        self.assertEqual(wire.frames, [])
        self.transfers.control("transfer.source_done", {"transfer": "p1", "bytes": 0})
        ended = await self.peer.terminal("p1")
        self.assertEqual((ended["status"], ended["bytes"]), ("completed", 0))

    async def test_upload_aborted_before_any_upstream_byte_is_clean(self):
        wire = self.wire()
        fd = await self.opened("p1", {"op": "vm.upload", "vm_path": "x"})
        self.transfers.control("transfer.cancel", {"transfer": "p1"})
        self.assertEqual(await self.peer.terminal("p1"),
                         {"transfer": "p1", "status": "cancelled", "reason": "cancelled by peer"})
        os.close(fd)
        with patch.object(transfers, "SOURCE_DONE_GRACE", 0.05):
            ended = await self.upload("p2", {"op": "vm.upload", "vm_path": "x"}, b"", done=False)
        self.assertEqual(ended, {"transfer": "p2", "status": "failed",
                                 "reason": "pipe reached EOF without source_done"})
        self.assertEqual(wire.frames, [])

    async def test_partial_remote_body_without_confirmation_is_unknown(self):
        cases = (
            ("cancel", {}),
            ("vanished", {}),
            ("short count", {}),
            ("expected mismatch", {"expected_bytes": 9}),
        )
        for index, (case, extra) in enumerate(cases, 1):
            rid = f"p{index}"
            with self.subTest(case=case), patch.object(transfers, "SOURCE_DONE_GRACE", 0.05):
                wire = self.wire()
                fd = await self.opened(rid, {"op": "vm.upload", "vm_path": "x", **extra})
                await write_all(fd, b"partial", close=case != "cancel")
                if case == "cancel":
                    await until(lambda: b"partial" in wire.sent_body())
                    self.transfers.control("transfer.cancel", {"transfer": rid})
                elif case == "short count":
                    self.transfers.control("transfer.source_done", {"transfer": rid, "bytes": 3})
                elif case == "expected mismatch":
                    self.transfers.control("transfer.source_done", {"transfer": rid, "bytes": 7})
                ended = await self.peer.terminal(rid)
                if case == "cancel":
                    os.close(fd)
                self.assertEqual(ended["status"], "outcome_unknown", ended)
                self.assertFalse(wire.ended())
                self.assertTrue(wire.reset())  # reset at once, not at the deadline
                self.assertFalse(wire.cancelled_send)
                self.assertEqual(wire._requests, {})

    async def test_stalled_send_is_aborted_after_grace(self):
        wire = self.wire(stall={"body"})
        with patch.object(transfers, "SEND_GRACE", 0.1):
            fd = await self.opened("p1", {"op": "vm.upload", "vm_path": "x"})
            await write_all(fd, b"abc", close=False)
            await until(lambda: "body" in wire.kinds())
            loop = asyncio.get_running_loop()
            started = loop.time()
            self.transfers.control("transfer.cancel", {"transfer": "p1"})
            ended = await self.peer.terminal("p1")
            self.assertLess(loop.time() - started, 1)
        os.close(fd)
        self.assertEqual(ended["status"], "outcome_unknown")
        self.assertTrue(wire.cancelled_send)

    async def test_stalled_send_cannot_outlive_close(self):
        wire = self.wire(stall={"body"})
        with patch.object(transfers, "SEND_GRACE", 0.1):
            fd = await self.opened("p1", {"op": "vm.upload", "vm_path": "x"})
            await write_all(fd, b"abc", close=False)
            await until(lambda: "body" in wire.kinds())
            async with asyncio.timeout(1):
                await self.transfers.close()
        os.close(fd)
        self.assertTrue(wire.cancelled_send)
        self.assertEqual(self.peer.ended, {})

    async def test_stream_opened_during_pending_cancel_is_closed(self):
        wire = self.wire(delays={"start": 0.05})
        fd = await self.opened("p1", {"op": "vm.upload", "vm_path": "x"})
        await write_all(fd, b"abc", close=False)
        await until(lambda: "start" in wire.kinds())
        self.transfers.control("transfer.cancel", {"transfer": "p1"})
        ended = await self.peer.terminal("p1")
        os.close(fd)
        self.assertEqual(ended["status"], "outcome_unknown")
        self.assertEqual(wire.kinds(), ["start", "reset"])
        self.assertEqual(wire._requests, {})
        self.assertFalse(wire.cancelled_send)

    async def test_lost_ack_after_dispatch_and_http_rejections(self):
        for rid, options, lose, status in (
            ("p1", {"hold": True}, True, "outcome_unknown"),
            ("p2", {"status": 403}, False, "failed"),
            ("p3", {"status": 500}, False, "outcome_unknown"),
            ("p4", {"status": 409, "respond": "first"}, False, "failed"),
        ):
            with self.subTest(rid=rid):
                wire = self.wire(**options)
                fd = await self.opened(rid, {"op": "vm.upload", "vm_path": "x"})
                await write_all(fd, b"abc")
                self.transfers.control("transfer.source_done", {"transfer": rid, "bytes": 3})
                if lose:
                    await until(lambda: wire.held)
                    # Confirmation is in flight: cancellation no longer interrupts.
                    self.transfers.control("transfer.cancel", {"transfer": rid})
                    wire.respond(wire.held[0], lose=True)
                ended = await self.peer.terminal(rid)
                self.assertEqual(ended["status"], status, ended)
                if options.get("respond") == "first":
                    self.assertFalse(wire.ended())

    async def test_confirmed_upload_survives_late_cancel(self):
        wire = self.wire(hold=True)
        fd = await self.opened("p1", {"op": "vm.upload", "vm_path": "x"})
        await write_all(fd, b"abc")
        self.transfers.control("transfer.source_done", {"transfer": "p1", "bytes": 3})
        await until(lambda: wire.held)
        self.transfers.control("transfer.cancel", {"transfer": "p1"})
        wire.respond(wire.held[0])
        self.assertEqual((await self.peer.terminal("p1"))["status"], "completed")

    async def test_upload_deadline_without_source_done_never_succeeds(self):
        wire = self.wire()
        with patch.object(transfers, "TRANSFER_DEADLINE", 0.2):
            fd = await self.opened("p1", {"op": "vm.upload", "vm_path": "x"})
            await write_all(fd, b"abc", close=False)
            ended = await self.peer.terminal("p1")
        os.close(fd)
        self.assertEqual(ended, {"transfer": "p1", "status": "outcome_unknown",
                                 "reason": "transfer deadline exceeded"})
        self.assertFalse(wire.ended())
        self.assertTrue(wire.reset())
        self.assertFalse(wire.cancelled_send)

    async def test_conflicting_source_done_before_data_fails_cleanly(self):
        self.wire()
        fd = await self.opened("p1", {"op": "vm.upload", "vm_path": "x"})
        self.transfers.control("transfer.source_done", {"transfer": "p1", "bytes": 3})
        self.transfers.control("transfer.source_done", {"transfer": "p1", "bytes": 4})
        ended = await self.peer.terminal("p1")
        os.close(fd)
        self.assertEqual(ended, {"transfer": "p1", "status": "failed",
                                 "reason": "conflicting source_done byte counts"})

    async def test_cancel_before_open_rejects_without_fd_or_terminal(self):
        self.transfers.start("p1", {"op": "vm.upload", "vm_path": "x"})
        self.transfers.control("transfer.cancel", {"transfer": "p1"})
        self.transfers.control("transfer.cancel", {"transfer": "p1"})
        await self.peer.settle()
        self.assertEqual(self.peer.events, [("error", "p1", -32010, "cancelled by peer",
                                             {"kind": "cancelled"})])
        # Late and unknown controls allocate nothing.
        self.transfers.control("transfer.cancel", {"transfer": "p1"})
        self.transfers.control("transfer.source_done", {"transfer": "p9", "bytes": 1})
        self.assertEqual(self.transfers.records, {})

    async def test_close_releases_running_transfers(self):
        wire = self.wire(hold=True)
        fd = await self.opened("p1", {"op": "vm.download", "source": {"vm_path": "x"}})
        fd2 = await self.opened("p2", {"op": "vm.upload", "vm_path": "y"})
        await write_all(fd2, b"abc", close=False)
        await asyncio.sleep(0.05)
        await self.transfers.close()
        self.assertEqual(self.transfers.records, {})
        self.assertEqual(self.peer.ended, {})
        self.assertFalse(wire.cancelled_send)
        self.assertEqual(wire._requests, {})
        os.close(fd)
        os.close(fd2)
        # A late open on a closed connection allocates nothing and sends nothing.
        self.transfers.start("p3", {"op": "vm.upload", "vm_path": "y"})
        await self.peer.settle()
        self.assertEqual(self.peer.errors(), [])

    async def test_reply_failure_consumes_fd_without_terminal(self):
        wire = self.wire()
        self.peer.reply_error = ConnectionResetError()
        self.transfers.start("p1", {"op": "vm.upload", "vm_path": "x"})
        await self.peer.settle()
        self.assertEqual(self.peer.events, [])
        self.assertEqual(wire.frames, [])


class AdmissionTests(Base):
    operations = {"vm.download", "chat.image"}

    async def test_open_rejections(self):
        image = {"op": "chat.image", "text": "", "mime": "image/png"}
        cases = (
            ({"op": "vm.upload", "vm_path": "x"}, "denied"),
            ({"op": "nope"}, "invalid"),
            ([], "invalid"),
            ({"op": "vm.download", "source": {"vm_path": "../etc"}}, "invalid_target"),
            ({"op": "vm.download", "source": {"vm_path": "/abs"}}, "invalid_target"),
            ({"op": "vm.download", "source": "x"}, "invalid_target"),
            ({"op": "vm.download", "source": {"vm_path": "x"}, "extra": 1}, "invalid"),
            ({"op": "vm.download", "source": {"vm_path": "x"}, "expected_bytes": True}, "invalid"),
            ({"op": "vm.download", "source": {"vm_path": "x"}, "expected_bytes": -1}, "invalid"),
            ({"op": "vm.download", "source": {"vm_path": "x"}, "expected_bytes": 1 << 53},
             "invalid"),
            ({"op": "vm.download", "source": {"vm_path": "x"}, "expected_bytes": 1 << 40}, "limit"),
            (image, "invalid_target"),
            (image | {"main": True, "session_id": "S"}, "invalid_target"),
            (image | {"main": False}, "invalid_target"),
            (image | {"session_id": "a b"}, "invalid_target"),
            (image | {"main": True, "mime": "image/bmp"}, "invalid"),
            (image | {"main": True, "output_modality": "video"}, "invalid"),
            (image | {"main": True, "filename": ""}, "invalid"),
            (image | {"main": True, "device": "x"}, "invalid"),
            (image | {"main": True, "expected_bytes": transfers.MAX_IMAGE_BYTES + 1}, "limit"),
        )
        for index, (params, kind) in enumerate(cases, 1):
            self.transfers.start(f"p{index}", params)
        await self.peer.settle()
        self.assertEqual([event[4]["kind"] for event in self.peer.events],
                         [kind for _, kind in cases])
        self.assertTrue(all(event[2] == -32010 for event in self.peer.events))

    async def test_media_destinations_are_admitted(self):
        for rid, destination in (("p1", {"session_id": "S-1"}), ("p2", {"main": True})):
            fd = await self.opened(rid, {"op": "chat.image", "text": "", "mime": "image/png",
                                         **destination})
            self.assertIsNotNone(fd)
            os.close(fd)

    async def test_unavailable_session_is_an_open_error(self):
        self.peer.current = None
        self.transfers.start("p1", {"op": "vm.download", "source": {"vm_path": "x"}})
        await self.peer.settle()
        self.assertEqual(self.peer.events, [("error", "p1", -32010, "Muse session is not connected",
                                             {"kind": "unavailable"})])

    async def test_disconnected_peer_releases_reservation_before_task_start(self):
        from amused.broker import PeerWriteError

        def disconnected(operation):
            raise PeerWriteError("control connection closed")

        self.peer.spawn = disconnected
        with self.assertRaises(PeerWriteError):
            self.transfers.start("p1", {"op": "vm.download", "source": {"vm_path": "x"}})
        self.assertEqual(self.transfers.records, {})
        self.assertEqual(Transfers._active_total, 0)

    async def test_busy_spawn_releases_reservation(self):
        def busy(coro):
            coro.close()
            raise RpcError(-32000, "peer capacity reached", {"kind": "busy"})

        self.peer.spawn = busy
        with self.assertRaises(RpcError):
            self.transfers.start("p1", {"op": "vm.download", "source": {"vm_path": "x"}})
        self.assertEqual(self.transfers.records, {})

    async def test_active_and_staged_quotas_span_connections(self):
        hold = []
        self.peer.current = WireSession(hold=True)
        params = {"op": "vm.download", "source": {"vm_path": "x"}}
        for index in range(transfers.MAX_ACTIVE_PER_PEER):
            self.transfers.start(f"p{index + 1}", params)
        self.transfers.start("p9", params)
        await asyncio.sleep(0.05)
        self.assertEqual(self.peer.errors()[-1][4], {"kind": "limit"})
        hold.extend(self.peer.fds.values())
        others = [Transfers(FakePeer(), extras=NO_EXTRAS) for _ in range(4)]
        image = {"op": "chat.image", "main": True, "text": "", "mime": "image/png"}
        with patch.object(transfers, "MAX_ACTIVE_TOTAL", 6):
            for other in others[:3]:
                other.start("p1", image)
        with patch.object(transfers, "MAX_STAGED_TOTAL", 4 * transfers.MAX_IMAGE_BYTES):
            for rid in ("p1", "p2", "p3"):
                others[3].start(rid, image)
        await asyncio.sleep(0.05)
        self.assertEqual(others[2].peer.errors()[0][4], {"kind": "limit"})
        self.assertEqual(others[3].peer.errors()[0][4], {"kind": "limit"})
        for other in others:
            await other.close()
            hold.extend(other.peer.fds.values())
            await other.peer.settle()
        for fd in hold:
            os.close(fd)


class MediaTests(Base):
    async def test_image_options_one_send_and_late_cancel(self):
        session = self.peer.current
        session.hold = asyncio.get_running_loop().create_future()
        fd = await self.opened("p1", {"op": "chat.image", "session_id": "S-1", "text": "hi",
                                      "mime": "image/png", "filename": "cat.png",
                                      "output_modality": "voice", "expected_bytes": len(PNG)})
        await write_all(fd, PNG)
        self.transfers.control("transfer.source_done", {"transfer": "p1", "bytes": len(PNG)})
        await until(lambda: session.sent)
        self.transfers.control("transfer.cancel", {"transfer": "p1"})
        session.hold.set_result(None)
        self.assertEqual(await self.peer.terminal("p1"), {
            "transfer": "p1", "status": "completed", "bytes": len(PNG),
            "result": {"message_id": "U1", "session_id": "S-1", "is_thread": True}})
        self.assertEqual(session.sent, [("send_image", (PNG, "image/png", "S-1"), {
            "message": "hi", "filename": "cat.png", "output_modality": "voice"})])

    async def test_image_outcomes_after_dispatch(self):
        params = {"op": "chat.image", "main": True, "text": "", "mime": "image/png"}
        for rid, result, status in (
            ("p1", ConnectionError("lost"), "outcome_unknown"),
            ("p2", {"ok": False, "status": 400, "response": None}, "failed"),
            ("p3", {"ok": False, "status": 503, "response": None}, "outcome_unknown"),
            ("p4", {"ok": True, "status": 200, "response": "text"}, "outcome_unknown"),
            ("p5", {"ok": True, "status": 200, "response": {}}, "outcome_unknown"),
            ("p6", {"ok": True, "status": 200, "response": {"result": {"message_id": ""}}},
             "outcome_unknown"),
            ("p7", {"ok": True, "status": 200, "response": {"result": {"message_id": "U2"}}},
             "completed"),
        ):
            with self.subTest(rid=rid):
                self.peer.current.result = result
                self.assertEqual((await self.upload(rid, params, PNG))["status"], status)
        self.assertEqual(self.peer.current.sent[0][1][2], None)  # main chat
        self.assertEqual(len(self.peer.current.sent), 7)
        side = params | {"session_id": "S-2"}
        del side["main"]
        for rid, ack in (("p8", {"message_id": "U3", "session_id": "S-1", "is_thread": True}),
                         ("p9", {"message_id": "U3", "session_id": "S-2"})):
            with self.subTest(rid=rid):
                self.peer.current.result = {"ok": True, "status": 200, "response": ack}
                self.assertEqual((await self.upload(rid, side, PNG))["status"], "outcome_unknown")
        with patch.object(transfers, "TRANSFER_DEADLINE", 0.2):
            self.peer.current.hold = asyncio.get_running_loop().create_future()
            self.assertEqual((await self.upload("p10", params, PNG))["status"], "outcome_unknown")

    async def test_image_validation_and_bounds_fail_before_send(self):
        params = {"op": "chat.image", "main": True, "text": "", "mime": "image/png"}
        self.assertEqual((await self.upload("p1", params, b""))["status"], "failed")
        fd = await self.opened("p2", params)

        def overflow():
            try:
                while True:
                    os.write(fd, b"x" * 65536)
            except BrokenPipeError:
                pass
            finally:
                os.close(fd)

        await asyncio.get_running_loop().run_in_executor(None, overflow)
        ended = await self.peer.terminal("p2")
        self.assertEqual(ended["status"], "failed")
        self.assertIn("limit", ended["reason"])
        self.assertEqual(self.peer.current.sent, [])

    async def test_stale_session_fails_before_dispatch(self):
        fd = await self.opened("p1", {"op": "chat.image", "main": True, "text": "",
                                      "mime": "image/png"})
        old = self.peer.current
        self.peer.current = ChatSession()
        await write_all(fd, PNG)
        self.transfers.control("transfer.source_done", {"transfer": "p1", "bytes": len(PNG)})
        self.assertEqual(await self.peer.terminal("p1"), {
            "transfer": "p1", "status": "failed",
            "reason": "Muse session changed during the transfer"})
        self.assertEqual(old.sent + self.peer.current.sent, [])

    async def test_voice_options_and_tts(self):
        wav = b"RIFF....WAVEfmt "
        self.peer.current.result = {"ok": True, "status": 200, "response": {}}
        empty = await self.upload("p0", {"op": "chat.voice", "main": True}, wav)
        self.assertEqual(empty, {"transfer": "p0", "status": "outcome_unknown",
                                 "reason": "Muse acknowledgement omitted the user message ID"})
        self.peer.current.sent.clear()
        self.peer.current.result = ChatSession().result
        ended = await self.upload("p1", {"op": "chat.voice", "main": True, "text": "note",
                                         "output_modality": "voice", "device": "mcu-wearable"}, wav)
        self.assertEqual(ended["status"], "completed")
        self.assertEqual(self.peer.current.sent, [("send_voice", (wav, None), {
            "message": "note", "output_modality": "voice", "device": "mcu-wearable"})])
        fd = await self.opened("p2", {"op": "chat.tts", "message_id": "A1"})
        self.assertEqual(await read_all(fd), b"".join(self.peer.current.tts))
        self.assertEqual((await self.peer.terminal("p2"))["status"], "completed")

    async def test_tts_http_error(self):
        async def refused(message_id):
            raise HttpStreamError(404, "/voice/tts-stream")
            yield b""

        self.peer.current.stream_tts = refused
        fd = await self.opened("p1", {"op": "chat.tts", "message_id": "A1"})
        os.close(fd)
        self.assertEqual((await self.peer.terminal("p1"))["status"], "failed")


class ExtrasTests(Base):
    operations = {"x.get", "x.put", "x.odd", "vm.upload"}

    def setUp(self):
        async def download(peer, params, write):
            await write(b"he")
            await write(memoryview(b"llo"))
            return {"name": params["name"]}

        async def upload(peer, params, data):
            self.uploaded = data
            return {"stored": len(data)}

        self.extras = types.SimpleNamespace(
            TRANSFER_DIRECTIONS={"x.get": "read", "x.put": "write", "x.odd": "both",
                                 "vm.upload": "read"},
            download=download, upload=upload)
        super().setUp()

    async def test_disconnect_is_bounded_while_upstream_cleanup_owns_the_pipe(self):
        started, release = asyncio.Event(), asyncio.Event()

        async def download(peer, params, write):
            started.set()
            try:
                await asyncio.Future()
            finally:
                await release.wait()

        self.extras.download = download
        fd = await self.opened("p1", {"op": "x.get"})
        try:
            await started.wait()
            with patch.object(transfers, "DISCONNECT_GRACE", 0.02), self.assertLogs(
                    "amused.transfers", "WARNING"):
                async with asyncio.timeout(1):
                    await self.transfers.close()
            self.assertEqual(Transfers._active_total, 1)
        finally:
            release.set()
            os.close(fd)
        await self.peer.settle()
        self.assertEqual(Transfers._active_total, 0)

    async def test_extras_dispatch(self):
        self.transfers.start("p1", {"op": "x.get", "name": "n"})
        self.transfers.start("p2", {"op": "x.put", "expected_bytes": 3})
        self.transfers.start("p3", {"op": "x.odd"})
        self.transfers.start("p4", {"op": "vm.upload", "vm_path": "x"})
        await asyncio.sleep(0.05)
        self.assertEqual(self.peer.errors(), [("error", "p3", -32010,
                                               "x.odd declares an unknown pipe access",
                                               {"kind": "unavailable"})])
        replies = {event[1]: event[2] for event in self.peer.events if event[0] == "reply"}
        self.assertEqual(replies["p4"]["fd"], "write")  # core operations win
        self.assertEqual(await read_all(self.peer.fds.pop("p1")), b"hello")
        self.assertEqual(await self.peer.terminal("p1"), {
            "transfer": "p1", "status": "completed", "bytes": 5, "result": {"name": "n"}})
        await write_all(self.peer.fds.pop("p2"), b"abc")
        self.transfers.control("transfer.source_done", {"transfer": "p2", "bytes": 3})
        self.assertEqual((await self.peer.terminal("p2"))["result"], {"stored": 3})
        self.assertEqual(self.uploaded, b"abc")
        os.close(self.peer.fds.pop("p4"))

    async def test_extras_upload_crash_is_unknown_and_stale_download_fails(self):
        async def crash(peer, params, data):
            raise RuntimeError("boom")

        async def stale(peer, params, write):
            self.peer.current = ChatSession()
            await write(b"x")
            return {}

        self.extras.upload, self.extras.download = crash, stale
        self.transfers.start("p1", {"op": "x.put"})
        await asyncio.sleep(0.05)
        await write_all(self.peer.fds.pop("p1"), b"a")
        self.transfers.control("transfer.source_done", {"transfer": "p1", "bytes": 1})
        with self.assertLogs("amused.transfers", "ERROR"):
            self.assertEqual((await self.peer.terminal("p1"))["status"], "outcome_unknown")
        self.transfers.start("p2", {"op": "x.get"})
        await asyncio.sleep(0.05)
        os.close(self.peer.fds.pop("p2"))
        self.assertEqual((await self.peer.terminal("p2"))["status"], "failed")


class ExtrasNoncommitTests(Base):
    operations = {"x.put"}

    async def test_rpc_error_kinds_classify_noncommit(self):
        raised = {}

        async def upload(peer, params, data):
            raise raised["error"]

        self.transfers.extras = types.SimpleNamespace(
            TRANSFER_DIRECTIONS={"x.put": "write"}, upload=upload)
        for rid, error, status in (
            ("p1", RpcError(-32003, "denied", {"kind": "denied"}), "failed"),
            ("p2", RpcError(-32602, "bad target", {"kind": "invalid_target"}), "failed"),
            ("p3", RpcError(-32000, "HTTP 403", {"kind": "rejected"}), "failed"),
            ("p4", RpcError(-32000, "timed out", {"kind": "timeout"}), "outcome_unknown"),
            ("p5", RpcError(-32000, "no data"), "outcome_unknown"),
            ("p6", ValueError("ambiguous"), "outcome_unknown"),
        ):
            with self.subTest(rid=rid):
                raised["error"] = error
                ended = await self.upload(rid, {"op": "x.put"}, b"abc")
                self.assertEqual((ended["status"], ended["reason"]), (status, str(error)))


class RealExtrasTests(Base):
    """The production extras module behind the real Transfers interface."""

    extras = None
    operations = {"vm.request.upload"}

    async def test_upload_prevalidation_refusal_is_a_known_noncommit(self):
        ended = await self.upload("p1", {"op": "vm.request.upload", "service": "daemon",
                                         "method": "POST", "path": "/fs/upload"}, b"abc")
        self.assertEqual(ended["status"], "failed", ended)


class FakeClient:
    def __init__(self):
        self.calls = []

    async def transfer(self, params, **paths):
        self.calls.append((params, paths))
        return {"transfer": "p2", "status": "completed", "bytes": 0, "result": {}}


class ParserTests(unittest.IsolatedAsyncioTestCase):
    def parse(self, argv):
        parser = argparse.ArgumentParser()
        transfers.add_parsers(parser.add_subparsers(dest="sdk", required=True))
        return parser.parse_args(argv)

    async def test_named_commands_build_transfer_params(self):
        client = FakeClient()
        with tempfile.TemporaryDirectory() as tmp:
            source = Path(tmp) / "in.png"
            source.write_bytes(PNG)
            src, out, size = str(source), str(Path(tmp) / "out.bin"), len(PNG)
            for argv, params, paths in (
                (["file", "download", "--vm-path", "a/b", "--output", out],
                 {"op": "vm.download", "source": {"vm_path": "a/b"}}, {"output_path": out}),
                (["file", "upload", "--vm-path", "a/b", "--input", src, "--overwrite"],
                 {"op": "vm.upload", "vm_path": "a/b", "expected_bytes": size,
                  "overwrite": True}, {"input_path": src}),
                (["media", "image", "--session", "S", "--text", "t", "--mime", "image/png",
                  "--filename", "f.png", "--output-modality", "voice", "--input", src],
                 {"op": "chat.image", "session_id": "S", "text": "t", "mime": "image/png",
                  "filename": "f.png", "output_modality": "voice", "expected_bytes": size},
                 {"input_path": src}),
                (["media", "voice", "--main", "--device", "mcu-wearable", "--input", src],
                 {"op": "chat.voice", "main": True, "device": "mcu-wearable",
                  "expected_bytes": size}, {"input_path": src}),
                (["media", "tts", "--message-id", "A1", "--output", out],
                 {"op": "chat.tts", "message_id": "A1"}, {"output_path": out}),
            ):
                with self.subTest(argv=argv[:2]):
                    args = self.parse(argv)
                    result = await args.sdk_run(args, client)
                    self.assertEqual(result["status"], "completed")
                    self.assertEqual(client.calls[-1], (params, paths))
            self.assertEqual({params["op"] for params, _ in client.calls}, set(OPERATIONS))
            self.assertEqual(self.parse(["media", "tts", "--message-id", "A", "--output", out,
                                         "--timeout", "900"]).timeout, 900)
            self.assertGreater(self.parse(["file", "download", "--vm-path", "a", "--output", out])
                               .timeout, transfers.TRANSFER_DEADLINE)

    def test_media_destination_is_required_and_exclusive(self):
        for argv in (["media", "voice", "--input", "x"],
                     ["media", "voice", "--main", "--session", "S", "--input", "x"]):
            with self.subTest(argv=argv), self.assertRaises(SystemExit), \
                    open(os.devnull, "w") as devnull, patch("sys.stderr", new=devnull):
                self.parse(argv)

    async def test_named_commands_validate_local_files(self):
        client = FakeClient()
        with tempfile.TemporaryDirectory() as tmp:
            existing = Path(tmp) / "exists"
            existing.write_bytes(b"")
            for argv in (
                ["file", "download", "--vm-path", "a", "--output", str(existing)],
                ["file", "download", "--vm-path", "a", "--output", f"{tmp}/missing/out"],
                ["media", "tts", "--message-id", "A", "--output", tmp],
                ["file", "upload", "--vm-path", "a", "--input", tmp],
                ["file", "upload", "--vm-path", "a", "--input", f"{tmp}/missing"],
            ):
                with self.subTest(argv=argv), self.assertRaises(ValueError):
                    args = self.parse(argv)
                    await args.sdk_run(args, client)
        self.assertEqual(client.calls, [])


if __name__ == "__main__":
    unittest.main()
