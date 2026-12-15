import argparse
import asyncio
import base64
from contextlib import asynccontextmanager, redirect_stdout
import io
import json
from pathlib import Path
from types import SimpleNamespace
import struct
import tempfile
import unittest
from unittest.mock import patch
import wave

from musegadget.link_client import DeviceDescription, HttpStream, LinkSession
from musegadget.noise import ApplicationResponse, BodyChunk, DecryptedFrame, Header, ResetCode
from musegadget.streaming import MAX_SEND_BYTES, StreamingRequest
from musegadget.voice_call import FRAME_SAMPLES, SAMPLE_RATE

from amused import extras
from amused.broker import RpcError


def _make_wav_bytes(pcm: bytes, *, channels: int = 1, sampwidth: int = 2, framerate: int = SAMPLE_RATE) -> bytes:
    buf = io.BytesIO()
    with wave.open(buf, "wb") as w:
        w.setparams((channels, sampwidth, framerate, 0, "NONE", "not compressed"))
        w.writeframes(pcm)
    return buf.getvalue()


def _audible_pcm(samples: int = FRAME_SAMPLES, amplitude: int = 4000) -> bytes:
    return struct.pack(f"<{samples}h", *([amplitude, -amplitude] * (samples // 2)))


class _FakeTransport:
    def __init__(self) -> None:
        self._next_id = 1
        self.sent_chunks: list[tuple[int, bytes, bool]] = []
        self.resets: list[tuple[int, str]] = []
        self.started: list[tuple[int, str, str, list[Header]]] = []

    def start_stream_request(self, method: str, path: str, *, service: str = "daemon", headers=None):
        sid = self._next_id
        self._next_id += 1
        self.started.append((sid, method, path, list(headers or ())))
        return type("Encrypted", (), {"stream_id": sid, "frames": (b"start",)})()

    def encrypt_body_chunk(self, stream_id: int, data: bytes, *, service: str = "daemon", end_body: bool = False):
        self.sent_chunks.append((stream_id, bytes(data), end_body))
        return (b"chunk",)

    def encrypt_reset(self, stream_id: int, *, service: str = "daemon", reason: str = "", code=ResetCode.CANCELLED):
        self.resets.append((stream_id, reason))
        return (b"reset",)


class _FakeSession:
    """In-process fake LinkSession driving real SDK StreamingRequest and HttpStream objects."""

    def __init__(self, *, registered: bool = True, node_id: str = "homelink-abcdef") -> None:
        self.registered = asyncio.Event()
        if registered:
            self.registered.set()
        self._device = DeviceDescription(node_id, "Test Host", "0.1.0", {})
        self._transport = _FakeTransport()
        self._requests: dict[int, StreamingRequest] = {}
        self.request_calls: list[dict] = []
        self.stream_http_calls: list[dict] = []
        self.request_handler = None
        self.stream_http_handler = None
        self.on_stream_open = None
        self.on_body_chunk = None

    async def _send_encrypted(self, encrypt, *, check=None):
        if check is not None:
            check()
        result = encrypt()
        if self.on_body_chunk is not None and self._transport.sent_chunks:
            # Notify hook when a new body chunk was just appended.
            sid, data, end_body = self._transport.sent_chunks[-1]
            if result == (b"chunk",):
                await self.on_body_chunk(sid, data, end_body)
        return result

    async def request(self, method: str, path: str, body: bytes = b"", *, headers=None, timeout: float = 60, service: str = "daemon") -> dict:
        call = {
            "method": method,
            "path": path,
            "body": bytes(body),
            "headers": list(headers or ()),
            "timeout": timeout,
            "service": service,
        }
        self.request_calls.append(call)
        if self.request_handler is not None:
            return await self.request_handler(call)
        return {"ok": True, "status": 200, "response": {"ok": True, "result": {"ok": True}}}

    @asynccontextmanager
    async def stream_http(self, method: str, path: str, body: bytes = b"", *, headers=(), max_buffer_bytes: int = 1024 * 1024):
        call = {
            "method": method,
            "path": path,
            "body": bytes(body),
            "headers": list(headers or ()),
            "max_buffer_bytes": max_buffer_bytes,
        }
        self.stream_http_calls.append(call)
        stream = HttpStream(max_buffer_bytes)
        if self.stream_http_handler is not None:
            await self.stream_http_handler(call, stream)
        else:
            stream.on_frame(
                DecryptedFrame(
                    "response",
                    1,
                    ApplicationResponse(status=200, headers=[Header("Content-Type", "application/octet-stream")], body=b"ok", end_body=True),
                )
            )
        try:
            yield stream
        finally:
            stream.close()

    async def stream_request(self, method: str, path: str, *, headers=None, max_buffer_bytes: int = 2 * 1024 * 1024, max_buffer_chunks: int = 256) -> StreamingRequest:
        encrypted = self._transport.start_stream_request(method, path, headers=headers)
        stream = StreamingRequest(
            self,
            encrypted.stream_id,
            max_buffer_bytes=max_buffer_bytes,
            max_buffer_chunks=max_buffer_chunks,
        )
        self._requests[encrypted.stream_id] = stream
        if self.on_stream_open is not None:
            await self.on_stream_open(stream, method, path, list(headers or ()))
        return stream


class _FakePeer:
    """In-process peer implementing the broker contract for extras.py."""

    def __init__(self, session) -> None:
        self._session = session
        self.replies: dict[str, object] = {}
        self.notifications: asyncio.Queue = asyncio.Queue()
        self.notification_log: list[dict] = []
        self.tasks: set[asyncio.Task] = set()

    def session(self):
        return self._session

    async def reply(self, rid, result) -> None:
        self.replies[rid] = result

    async def notify(self, method: str, params: dict) -> None:
        envelope = {"jsonrpc": "2.0", "method": method, "params": params}
        self.notification_log.append(envelope)
        await self.notifications.put(envelope)

    def spawn(self, coro) -> asyncio.Task:
        task = asyncio.create_task(coro)
        self.tasks.add(task)
        task.add_done_callback(self.tasks.discard)
        return task

    async def call(self, method: str, params: dict, rid: str = "p1"):
        self.replies.pop(rid, None)
        await extras.handle(self, rid, method, params)
        return self.replies[rid]

    async def disconnect(self) -> None:
        tasks = list(self.tasks)
        for task in tasks:
            task.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)


class _HarnessClient:
    """CLI client adapter wired directly to _FakePeer + extras.handle/download/upload."""

    def __init__(self, peer: _FakePeer) -> None:
        self.peer = peer
        self._seq = 0

    async def call(self, method: str, params: dict):
        self._seq += 1
        return await self.peer.call(method, params, rid=f"p{self._seq}")

    async def next_notification(self) -> dict:
        return await self.peer.notifications.get()

    async def transfer(self, params: dict, *, input_path: str | None = None, output_path: str | None = None) -> dict:
        self._seq += 1
        tid = f"p{self._seq}"
        op = params["op"]
        direction = extras.TRANSFER_DIRECTIONS[op]
        if direction == "write":
            assert input_path is not None and output_path is None
            data = Path(input_path).read_bytes()
            result = await extras.upload(self.peer, params, data)
            return {"transfer": tid, "status": "completed", "bytes": len(data), "result": result}
        assert output_path is not None and input_path is None
        buf = bytearray()

        async def write(chunk: bytes) -> None:
            buf.extend(chunk)

        result = await extras.download(self.peer, params, write)
        Path(output_path).write_bytes(bytes(buf))
        return {"transfer": tid, "status": "completed", "bytes": len(buf), "result": result}


class VmRequestValidationTests(unittest.TestCase):
    def test_allowlisted_targets_and_canonicalization(self):
        svc, verb, path, headers, _ = extras.validate_vm_request(
            "gadget", "GET", "/api/gadget/me", {"Accept": "application/json"}, mode="request",
        )
        self.assertEqual((svc, verb, path), ("gadget", "GET", "/api/gadget/me"))
        self.assertEqual(headers, [Header("Accept", "application/json")])

        svc, verb, path, headers, _ = extras.validate_vm_request(
            "daemon",
            "GET",
            "/fs/raw/artwork/T1/my%20sticker.png",
            {"range": "bytes=0-1023"},
            mode="stream_http",
        )
        self.assertEqual((svc, verb, path), ("daemon", "GET", "/fs/raw/artwork/T1/my%20sticker.png"))
        self.assertEqual(headers, [Header("Range", "bytes=0-1023")])

        svc, verb, path, _, _ = extras.validate_vm_request(
            "daemon",
            "GET",
            "/fs/raw/artwork/T1/my%20sticker.png",
            {"range": "bytes=0-1023"},
            mode="stream_request",
        )
        self.assertEqual((svc, verb, path), ("daemon", "GET", "/fs/raw/artwork/T1/my%20sticker.png"))

        svc, verb, path, _, _ = extras.validate_vm_request(
            "daemon", "GET", "/chat/history?limit=10&session_id=side-1", None, mode="request",
        )
        self.assertEqual(path, "/chat/history?limit=10&session_id=side-1")

        svc, verb, path, _, _ = extras.validate_vm_request(
            "daemon", "GET", "/api/voice/tts-stream?message_id=msg_123", None, mode="stream_http",
        )
        self.assertEqual(path, "/api/voice/tts-stream?message_id=msg_123")

    def test_denies_unlisted_services_methods_targets_and_path_bypasses(self):
        cases = [
            # Disallowed services
            ("vault", "GET", "/chat/history", None, "request"),
            ("sentinel", "GET", "/chat/history", None, "request"),
            ("authd", "GET", "/chat/history", None, "request"),
            ("gadget", "GET", "/api/gadget/me", None, "stream_http"),
            ("gadget", "GET", "/api/gadget/me", None, "stream_request"),
            # Disallowed routes / owner-only endpoints / internal control stream
            ("gadget", "POST", "/api/gadget/control", None, "request"),
            ("daemon", "POST", "/fs/read", None, "request"),
            ("daemon", "POST", "/fs/write", None, "request"),
            ("daemon", "POST", "/chat/stream", None, "request"),
            ("daemon", "GET", "/voice/calls/media-endpoint", None, "request"),
            ("daemon", "POST", "/voice/calls/join", None, "request"),
            ("daemon", "DELETE", "/fs/raw/a.txt", None, "request"),
            ("daemon", "GET", "/admin/secret", None, "request"),
            # Buffered GET /fs/raw must be denied (binary route requires pipe transfer).
            ("daemon", "GET", "/fs/raw/artwork/cover.png", None, "request"),
            # Dot-segment, encoded slash, encoded query/fragment, double-encoding bypasses
            ("daemon", "GET", "/fs/raw/../secret", None, "stream_http"),
            ("daemon", "GET", "/fs/raw/a/../../secret", None, "stream_http"),
            ("daemon", "GET", "/fs/raw/./secret", None, "stream_http"),
            ("daemon", "GET", "/fs/raw/%2e%2e/secret", None, "stream_http"),
            ("daemon", "GET", "/fs/raw/%2E%2E/secret", None, "stream_http"),
            ("daemon", "GET", "/fs/raw/.%2e/secret", None, "stream_http"),
            ("daemon", "GET", "/fs/raw/%252e%252e/secret", None, "stream_http"),
            ("daemon", "GET", "/fs/raw/a%2fb", None, "stream_http"),
            ("daemon", "GET", "/fs/raw/a%5cb", None, "stream_http"),
            ("daemon", "GET", "/fs/raw/a\\b", None, "stream_http"),
            ("daemon", "GET", "/fs/raw/a%00b", None, "stream_http"),
            ("daemon", "GET", "/fs/raw/a%3fx=1", None, "stream_http"),
            ("daemon", "GET", "/fs/raw/a%23frag", None, "stream_http"),
            ("daemon", "GET", "/fs/raw/a?x=1", None, "stream_http"),
            ("daemon", "GET", "/fs/raw/a#frag", None, "stream_http"),
            ("daemon", "GET", "/fs/raw/", None, "stream_http"),
            ("daemon", "GET", "/fs/raw//a", None, "stream_http"),
            ("gadget", "GET", "/api/%67adget/me", None, "request"),
            ("daemon", "GET", "/chat/history%3flimit=1", None, "request"),
            ("daemon", "GET", "/chat/history?limit=1&evil=1", None, "request"),
            ("daemon", "GET", "/chat/history?limit=1&limit=2", None, "request"),
            ("daemon", "GET", "/chat/history?limit=0", None, "request"),
            ("daemon", "GET", "/chat/history?limit=1%26x=2", None, "request"),
            ("daemon", "GET", "/api/voice/tts-stream", None, "stream_http"),
            ("daemon", "GET", "/api/voice/tts-stream?message_id=m1%26x=2", None, "stream_http"),
            ("daemon", "POST", "/voice/realtime", None, "stream_request"),
            # Credential and header injection
            ("daemon", "GET", "/chat/history", {"Authorization": "Bearer stolen"}, "request"),
            ("daemon", "GET", "/chat/history", {"Cookie": "sid=1"}, "request"),
            ("daemon", "GET", "/chat/history", {"X-App-Id": "hatch-web"}, "request"),
            ("daemon", "GET", "/chat/history", {"X-Request-Id": "forged"}, "request"),
            ("daemon", "GET", "/chat/history", {"Host": "evil.example"}, "request"),
            ("daemon", "GET", "/chat/history", {"Accept": "application/json\r\nX-Evil: 1"}, "request"),
            ("daemon", "GET", "/chat/history", {"Range": "bytes=0-10"}, "request"),
            ("daemon", "GET", "/fs/raw/a.txt", {"Range": "bytes=10-5"}, "stream_http"),
            ("daemon", "GET", "/fs/raw/a.txt", [{"key": "Accept", "value": "*/*"}, {"key": "accept", "value": "*/*"}], "stream_http"),
            ("daemon", "POST", "/fs/upload", {"Content-Type": "application/octet-stream"}, "request_upload"),
        ]
        for svc, verb, path, headers, mode in cases:
            with self.subTest(svc=svc, verb=verb, path=path, headers=headers, mode=mode):
                with self.assertRaises(RpcError):
                    extras.validate_vm_request(svc, verb, path, headers, mode=mode)


class VmRequestRuntimeTests(unittest.IsolatedAsyncioTestCase):
    async def test_disconnecting_requester_during_sdk_frame_preserves_shared_link(self):
        session = LinkSession(noise_host="example.org", vm_id="test", vm_auth_token="test",
                              device=DeviceDescription("test", "test", "1", {}), run_command=lambda *_: {})
        session.registered.set()
        session._running = True
        sending = asyncio.Event()
        resume = asyncio.Event()

        async def send(frame):
            sending.set()
            await resume.wait()
            session._requests[1].done.set_result((200, b"{}"))

        async def close():
            self.fail("cancelling one RPC closed the registered SDK link")

        session._ws = SimpleNamespace(send=send, close=close)
        session._transport = SimpleNamespace(encrypt_http_request=lambda *_a, **_kw:
                                            SimpleNamespace(stream_id=1, frames=(b"head",)))
        peer = _FakePeer(session)
        task = asyncio.create_task(peer.call("vm.request", {"path": "/chat/history"}))
        await asyncio.wait_for(sending.wait(), 1)
        task.cancel()
        await asyncio.sleep(0)
        resume.set()
        with self.assertRaises(asyncio.CancelledError):
            await asyncio.wait_for(task, 1)
        self.assertFalse(session._closed)
        self.assertTrue((await peer.call("vm.request", {"path": "/chat/history"}))["ok"])

    async def test_pending_opens_count_toward_quota_and_release_on_failure(self):
        session = _FakeSession()
        peer = _FakePeer(session)
        all_entered = asyncio.Event()
        release = asyncio.Event()
        calls = 0

        async def hold(stream, method, path, headers):
            nonlocal calls
            calls += 1
            if calls == extras.MAX_PEER_STREAMS:
                all_entered.set()
            await release.wait()
            raise ConnectionError("fixture open failed")

        session.on_stream_open = hold
        pending = [asyncio.create_task(peer.call("vm.stream.open", {"path": "/chat/history"}))
                   for _ in range(extras.MAX_PEER_STREAMS)]
        try:
            await asyncio.wait_for(all_entered.wait(), 1)
            with self.assertRaises(RpcError) as limit:
                await asyncio.wait_for(peer.call("vm.stream.open", {"path": "/chat/history"}), 1)
            self.assertEqual(limit.exception.data["kind"], "limit")
        finally:
            release.set()
            await asyncio.gather(*pending, return_exceptions=True)
        self.assertEqual(calls, extras.MAX_PEER_STREAMS)
        session.on_stream_open = None
        opened = await peer.call("vm.stream.open", {"path": "/chat/history"})
        await peer.call("vm.stream.close", {"stream": opened["stream"]})
        await peer.disconnect()

    async def test_buffered_refused_head_blocks_ndjson_and_filters_response_headers(self):
        session = _FakeSession()
        peer = _FakePeer(session)

        async def refused(stream, *args):
            stream.on_frame(DecryptedFrame("response", stream.stream_id, ApplicationResponse(
                status=403, headers=[Header("sEt-CoOkIe", "fixture"), Header("Content-Type", "application/json")],
                body=b'{"error":"not an event"}\n', end_body=True)))

        session.on_stream_open = refused
        opened = await peer.call("vm.stream.open", {"path": "/chat/history"})
        with self.assertRaises(RpcError) as err:
            await peer.call("vm.stream.ndjson", {"stream": opened["stream"]})
        self.assertEqual(err.exception.data["status"], 403)
        self.assertEqual(err.exception.data["headers"], [{"key": "Content-Type", "value": "application/json"}])
        self.assertEqual(peer.notification_log, [])
        await peer.disconnect()

    async def test_upload_distinguishes_preflight_refusal_and_uncertain_outcome(self):
        session = _FakeSession()
        peer = _FakePeer(session)
        params = {"op": "vm.request.upload", "path": "/fs/upload"}
        with self.assertRaises(RpcError) as invalid:
            await extras.upload(peer, params, b"data")
        self.assertEqual(invalid.exception.data["kind"], "invalid_target")
        self.assertEqual(len(session.request_calls), 0)
        params["headers"] = {"Content-Type": "multipart/form-data; boundary=sample"}
        for status, kind in ((403, "rejected"), (503, "outcome_unknown")):
            async def refused(call):
                return {"status": status, "ok": False, "response": {}}
            session.request_handler = refused
            with self.assertRaises(RpcError) as refused_error:
                await extras.upload(peer, params, b"data")
            self.assertEqual(refused_error.exception.data["kind"], kind)
        self.assertEqual(len(session.request_calls), 2)

    async def test_buffered_request_preserves_status_and_response_and_rejects_binary_blobs(self):
        session = _FakeSession()

        async def handle_req(call):
            if call["service"] == "gadget" and call["path"] == "/api/gadget/me":
                return {"ok": True, "status": 200, "response": {"result": {"muse_name": "Nova"}}}
            return {"ok": False, "status": 404, "response": {"error": "not found"}}

        session.request_handler = handle_req
        peer = _FakePeer(session)

        res = await peer.call("vm.request", {"service": "gadget", "method": "GET", "path": "/api/gadget/me"})
        self.assertEqual(res["ok"], True)
        self.assertEqual(res["status"], 200)
        self.assertEqual(res["response"], {"result": {"muse_name": "Nova"}})

        res404 = await peer.call("vm.request", {"method": "GET", "path": "/chat/history?limit=1"})
        self.assertEqual(res404["ok"], False)
        self.assertEqual(res404["status"], 404)

        with self.assertRaises(RpcError):
            await peer.call(
                "vm.request",
                {"method": "POST", "path": "/voice/end-call", "body_b64": "AAAA"},
            )

    async def test_mutating_timeout_and_disconnect_report_outcome_unknown(self):
        session = _FakeSession()
        peer = _FakePeer(session)

        for exc in (TimeoutError("late"), ConnectionError("drop")):
            async def fail_req(call, err=exc):
                raise err

            session.request_handler = fail_req
            with self.subTest(exc=type(exc).__name__):
                with self.assertRaises(RpcError) as post_err:
                    await peer.call("vm.request", {"method": "POST", "path": "/voice/end-call", "json": {"call_id": "c1"}})
                self.assertEqual(post_err.exception.data["kind"], "outcome_unknown")

                with self.assertRaises(RpcError) as get_err:
                    await peer.call("vm.request", {"method": "GET", "path": "/chat/history?limit=1"})
                self.assertNotEqual(get_err.exception.data["kind"], "outcome_unknown")

        # POST stream wait_response timeout reports outcome_unknown.
        opened = await peer.call("vm.stream.open", {"method": "POST", "path": "/chat/subscribe"})
        with self.assertRaises(RpcError) as stream_err:
            await peer.call("vm.stream.wait_response", {"stream": opened["stream"], "timeout": 0.02})
        self.assertEqual(stream_err.exception.data["kind"], "outcome_unknown")
        await peer.call("vm.stream.close", {"stream": opened["stream"]})

    async def test_http_download_and_request_upload_use_pipes_and_preserve_headers(self):
        session = _FakeSession()
        payload = b"\x00\xffbinary-file-data" * 2048

        async def handle_stream_http(call, stream: HttpStream):
            stream.on_frame(
                DecryptedFrame(
                    "response",
                    1,
                    ApplicationResponse(
                        status=206,
                        headers=[Header("Content-Type", "image/png"), Header("Content-Range", f"bytes 0-{len(payload)-1}/*")],
                        body=payload[:512],
                        end_body=False,
                    ),
                )
            )
            stream.on_frame(DecryptedFrame("body_chunk", 1, BodyChunk(data=payload[512:], end_body=True)))

        async def handle_req(call):
            return {"ok": True, "status": 201, "response": {"uploaded": len(call["body"])}}

        session.stream_http_handler = handle_stream_http
        session.request_handler = handle_req
        peer = _FakePeer(session)

        received = bytearray()

        async def write(chunk: bytes):
            received.extend(chunk)

        dl = await extras.download(
            peer,
            {"op": "vm.http.download", "path": "/fs/raw/artwork/cover.png", "headers": {"Range": "bytes=0-65535"}},
            write,
        )
        self.assertEqual(bytes(received), payload)
        self.assertEqual(dl["status"], 206)
        self.assertEqual(dl["ok"], True)
        self.assertEqual(dl["bytes"], len(payload))
        self.assertEqual(dl["headers"][0], {"key": "Content-Type", "value": "image/png"})

        body = b"--testbound\r\n...\r\n--testbound--\r\n"
        up = await extras.upload(
            peer,
            {
                "op": "vm.request.upload",
                "method": "POST",
                "path": "/fs/upload",
                "headers": {"Content-Type": "multipart/form-data; boundary=testbound"},
            },
            body,
        )
        self.assertEqual(up["status"], 201)
        self.assertEqual(up["response"], {"uploaded": len(body)})

    async def test_duplex_streaming_request_binary_pipes_ndjson_and_disconnect_cleanup(self):
        session = _FakeSession()
        opened_streams: list[StreamingRequest] = []

        async def on_open(stream: StreamingRequest, method: str, path: str, headers):
            opened_streams.append(stream)

        session.on_stream_open = on_open
        peer = _FakePeer(session)

        # 1. Binary upload (>64 KiB chunked) + binary download via StreamingRequest pipes.
        opened = await peer.call(
            "vm.stream.open",
            {
                "method": "POST",
                "path": "/fs/upload",
                "headers": {"Content-Type": "multipart/form-data; boundary=b1"},
            },
        )
        sid = opened["stream"]
        big_upload = b"X" * (MAX_SEND_BYTES + 123)
        wres = await extras.upload(peer, {"op": "vm.stream.write", "stream": sid, "end_body": True}, big_upload)
        self.assertEqual(wres["bytes"], len(big_upload))
        self.assertEqual(len(session._transport.sent_chunks), 2)
        self.assertEqual(session._transport.sent_chunks[0][2], False)
        self.assertEqual(session._transport.sent_chunks[1][2], True)

        stream = opened_streams[-1]
        stream.on_frame(
            DecryptedFrame(
                "response",
                stream.stream_id,
                ApplicationResponse(status=200, headers=[Header("X-Echo", "yes")], body=b"abc", end_body=False),
            )
        )
        stream.on_frame(DecryptedFrame("body_chunk", stream.stream_id, BodyChunk(data=b"def", end_body=True)))

        out = bytearray()

        async def write(chunk: bytes):
            out.extend(chunk)

        rres = await extras.download(peer, {"op": "vm.stream.read", "stream": sid}, write)
        self.assertEqual(bytes(out), b"abcdef")
        self.assertEqual(rres["status"], 200)
        self.assertEqual(rres["headers"], [{"key": "X-Echo", "value": "yes"}])
        await peer.call("vm.stream.close", {"stream": sid})

        # 2. Fragmented NDJSON via real read_ndjson + notifications.
        opened2 = await peer.call("vm.stream.open", {"method": "POST", "path": "/chat/subscribe"})
        sid2 = opened2["stream"]
        await peer.call("vm.stream.send", {"stream": sid2, "json": {"session_id": "s1"}, "end_body": True})
        stream2 = opened_streams[-1]
        stream2.on_frame(
            DecryptedFrame(
                "response",
                stream2.stream_id,
                ApplicationResponse(status=200, headers=[Header("Content-Type", "application/x-ndjson")], body=b'{"n":1', end_body=False),
            )
        )
        started = await peer.call("vm.stream.ndjson", {"stream": sid2})
        self.assertEqual(started["status"], 200)
        stream2.on_frame(DecryptedFrame("body_chunk", stream2.stream_id, BodyChunk(data=b'}\n{"n":2}\n', end_body=True)))

        ev1 = await asyncio.wait_for(peer.notifications.get(), 1)
        ev2 = await asyncio.wait_for(peer.notifications.get(), 1)
        ended = await asyncio.wait_for(peer.notifications.get(), 1)
        self.assertEqual(ev1["params"]["record"], {"n": 1})
        self.assertEqual(ev2["params"]["record"], {"n": 2})
        self.assertEqual(ended["method"], "vm.stream.ended")
        self.assertEqual(ended["params"]["ok"], True)
        self.assertEqual(ended["params"]["records"], 2)
        await peer.call("vm.stream.close", {"stream": sid2})

        # 3. Non-2xx status preserved without leaking raw body in control frames.
        opened3 = await peer.call("vm.stream.open", {"method": "GET", "path": "/fs/raw/missing.bin"})
        sid3 = opened3["stream"]
        stream3 = opened_streams[-1]
        stream3.on_frame(
            DecryptedFrame(
                "response",
                stream3.stream_id,
                ApplicationResponse(status=404, headers=[Header("Content-Type", "text/plain")], body=b"secret-body", end_body=True),
            )
        )
        resp3 = await peer.call("vm.stream.wait_response", {"stream": sid3})
        self.assertEqual(resp3["ok"], False)
        self.assertEqual(resp3["status"], 404)
        self.assertNotIn("secret-body", json.dumps(resp3))

        # 4. Stream quota enforced and abrupt peer disconnect closes open streams via peer.spawn cleanup.
        opened4 = await peer.call("vm.stream.open", {"method": "GET", "path": "/chat/history?limit=1"})
        stream4 = opened_streams[-1]
        for _ in range(extras.MAX_PEER_STREAMS - 2):
            await peer.call("vm.stream.open", {"method": "GET", "path": "/chat/history?limit=1"})
        with self.assertRaises(RpcError) as quota_err:
            await peer.call("vm.stream.open", {"method": "GET", "path": "/chat/history?limit=1"})
        self.assertEqual(quota_err.exception.code, -32010)
        resets_before = len(session._transport.resets)
        await peer.disconnect()
        self.assertTrue(stream4._close_complete)
        self.assertGreater(len(session._transport.resets), resets_before)

    async def test_unregistered_session_fails_closed(self):
        peer = _FakePeer(_FakeSession(registered=False))
        with self.assertRaises(RpcError) as caught:
            await peer.call("vm.request", {"method": "GET", "path": "/chat/history"})
        self.assertEqual(caught.exception.code, -32004)


class VoiceCallTests(unittest.IsolatedAsyncioTestCase):
    def _wire_voice_vm(self, session: _FakeSession, *, reject_status: int | None = None):
        state = {"stream": None, "events": [], "ready_sent": False, "call_id": None}

        async def on_open(stream: StreamingRequest, method: str, path: str, headers):
            state["stream"] = stream

        async def on_chunk(sid: int, data: bytes, end_body: bool):
            stream = state["stream"]
            if stream is None or sid != stream.stream_id or not data:
                return
            for line in data.splitlines():
                if not line:
                    continue
                ev = json.loads(line)
                state["events"].append(ev)
                if ev.get("type") == "hatch.voice.call.start":
                    state["call_id"] = ev["call_id"]
                    if reject_status is not None:
                        stream.on_frame(
                            DecryptedFrame(
                                "response",
                                sid,
                                ApplicationResponse(status=reject_status, headers=[], body=b"denied", end_body=True),
                            )
                        )
                        return
                    stream.on_frame(
                        DecryptedFrame(
                            "response",
                            sid,
                            ApplicationResponse(
                                status=200,
                                headers=[Header("Content-Type", "application/x-ndjson")],
                                body=(
                                    json.dumps(
                                        {
                                            "type": "hatch.voice.session",
                                            "call_id": ev["call_id"],
                                            "session_id": "voice-sess-1",
                                            "thread_id": ev.get("thread_id") or "thread-1",
                                        }
                                    ).encode()
                                    + b"\n"
                                ),
                                end_body=False,
                            ),
                        )
                    )
                    state["ready_sent"] = True

        session.on_stream_open = on_open
        session.on_body_chunk = on_chunk
        return state

    def _push_vm_event(self, stream: StreamingRequest, event: dict, *, end_body: bool = False) -> None:
        raw = json.dumps(event, separators=(",", ":")).encode() + b"\n"
        stream.on_frame(DecryptedFrame("body_chunk", stream.stream_id, BodyChunk(data=raw, end_body=end_body)))

    async def test_realtime_voice_call_pcm_pipes_structured_events_and_remote_stop(self):
        session = _FakeSession(node_id="homelink-123456")
        vm = self._wire_voice_vm(session)
        peer = _FakePeer(session)

        started = await peer.call(
            "call.start",
            {"thread_id": "thread-42", "idle_timeout": 5.0, "overall_timeout": 15.0},
        )
        handle = started["call"]
        self.assertEqual(started["session_id"], "voice-sess-1")
        self.assertEqual(started["thread_id"], "thread-42")
        self.assertEqual(vm["events"][0]["device_id"], "homelink-123456")
        self.assertNotIn("device", vm["events"][0])
        self.assertIs(vm["events"][0]["screen"], False)

        # Start output pipe drain concurrently.
        out_pcm = bytearray()

        async def write_out(chunk: bytes):
            out_pcm.extend(chunk)

        out_task = asyncio.create_task(extras.download(peer, {"op": "call.output", "call": handle}, write_out))

        # Upload WAV input via pipe (and verify bad WAV format is rejected).
        in_pcm = _audible_pcm(FRAME_SAMPLES)
        bad_wav = _make_wav_bytes(in_pcm, framerate=16000)
        with self.assertRaises(RpcError) as refused:
            await extras.upload(peer, {"op": "call.input", "call": handle, "format": "wav"}, bad_wav)
        self.assertEqual(refused.exception.data["kind"], "invalid_target")

        in_res = await extras.upload(
            peer,
            {"op": "call.input", "call": handle, "format": "wav", "eof": True},
            _make_wav_bytes(in_pcm),
        )
        self.assertEqual(in_res["bytes"], len(in_pcm))
        self.assertEqual(in_res["eof"], True)

        # Feed structured VoiceCall events + reply PCM + session_control stop.
        reply_pcm = _audible_pcm(FRAME_SAMPLES, amplitude=2500)
        stream = vm["stream"]
        self._push_vm_event(stream, {"type": "hatch.voice.turn_started", "submission_message_id": "sub1", "item_id": "item1"})
        self._push_vm_event(stream, {"type": "response.created", "response": {"id": "resp1", "submission_message_id": "sub1"}})
        self._push_vm_event(stream, {"type": "response.output_audio_transcript.delta", "delta": "Hello "})
        self._push_vm_event(stream, {"type": "response.output_audio_transcript.done", "transcript": "Hello Olaf"})
        self._push_vm_event(
            stream,
            {
                "type": "continuous_audio_video.delta",
                "response_id": "prov1",
                "audio_delta": {
                    "format": {"type": "audio/pcm", "rate": SAMPLE_RATE},
                    "num_channels": 1,
                    "audio_frames": base64.b64encode(reply_pcm).decode("ascii"),
                },
            },
        )
        self._push_vm_event(stream, {"type": "response.done", "response": {"id": "resp1", "status": "completed"}})
        self._push_vm_event(stream, {"type": "hatch.voice.turn_settled", "response_message_id": "sub1", "async_handoffs_pending": 0})
        self._push_vm_event(
            stream,
            {
                "type": "conversation.item.added",
                "item": {"type": "session_control", "call_id": "ctrl-1", "name": "stop"},
            },
            end_body=True,
        )

        # Collect notifications until call.ended.
        seen_events = []
        ended = None
        async with asyncio.timeout(5):
            while True:
                env = await peer.notifications.get()
                if env["method"] == "call.event":
                    seen_events.append(env["params"])
                elif env["method"] == "call.ended":
                    ended = env["params"]
                    break

        dl_res = await asyncio.wait_for(out_task, 5)
        self.assertEqual(bytes(out_pcm), reply_pcm)
        self.assertEqual(dl_res["bytes"], len(reply_pcm))
        self.assertEqual(dl_res["end_call_acknowledged"], True)
        self.assertEqual(ended["reason"], "remote_stop")
        self.assertEqual(ended["ok"], True)
        self.assertEqual(ended["end_call_acknowledged"], True)

        # Verify structured event types and that NO binary PCM blob crossed control frames.
        types = [ev["type"] for ev in seen_events]
        self.assertIn("working", types)
        self.assertIn("response_started", types)
        self.assertIn("transcript_delta", types)
        self.assertIn("transcript_done", types)
        self.assertIn("audio_chunk", types)
        self.assertIn("response_done", types)
        audio_events = [ev for ev in seen_events if ev["type"] == "audio_chunk"]
        self.assertEqual(audio_events[0]["bytes"], len(reply_pcm))
        self.assertNotIn("pcm", audio_events[0])
        self.assertNotIn("audio", audio_events[0])

        # Verify explicit /voice/end-call was sent.
        end_calls = [req for req in session.request_calls if req["path"] == "/voice/end-call"]
        self.assertEqual(len(end_calls), 1)
        end_body = json.loads(end_calls[0]["body"])
        self.assertEqual(end_body["call_id"], started["call_id"])

    async def test_end_call_without_remote_ack_has_unknown_outcome_in_both_receipts(self):
        session = _FakeSession()
        self._wire_voice_vm(session)
        peer = _FakePeer(session)
        started = await peer.call("call.start", {})
        async def lose_ack(call):
            raise ConnectionError("response lost after remote accept")
        session.request_handler = lose_ack
        ended = await peer.call("call.end", {"call": started["call"]})
        self.assertFalse(ended["ok"])
        self.assertFalse(ended["end_call_acknowledged"])
        self.assertEqual(ended["kind"], "outcome_unknown")
        async with asyncio.timeout(1):
            while True:
                envelope = await peer.notifications.get()
                if envelope["method"] == "call.ended":
                    self.assertEqual(envelope["params"], ended)
                    break
        self.assertEqual(sum(call["path"] == "/voice/end-call" for call in session.request_calls), 1)
        await peer.disconnect()

    async def test_explicit_barge_in_and_call_end(self):
        session = _FakeSession()
        vm = self._wire_voice_vm(session)
        peer = _FakePeer(session)

        started = await peer.call("call.start", {"idle_timeout": 5.0, "overall_timeout": 15.0})
        handle = started["call"]
        stream = vm["stream"]

        self._push_vm_event(stream, {"type": "response.created", "response": {"id": "resp-open"}})
        self._push_vm_event(
            stream,
            {
                "type": "continuous_audio_video.delta",
                "response_id": "prov-open",
                "audio_delta": {
                    "format": {"type": "audio/pcm", "rate": SAMPLE_RATE},
                    "num_channels": 1,
                    "audio_frames": base64.b64encode(_audible_pcm(FRAME_SAMPLES * 4)).decode("ascii"),
                },
            },
        )
        await asyncio.sleep(0.03)

        barge = await peer.call("call.barge_in", {"call": handle})
        self.assertEqual(barge["ok"], True)
        cancels = [ev for ev in vm["events"] if ev.get("type") == "response.cancel"]
        self.assertTrue(cancels)
        self.assertEqual(cancels[-1]["response_id"], "resp-open")

        # Complete stream EOF when end-call runs so cleanup drains cleanly.
        async def end_handler(call):
            if call["path"] == "/voice/end-call":
                stream.on_frame(DecryptedFrame("body_chunk", stream.stream_id, BodyChunk(data=b"", end_body=True)))
            return {"ok": True, "status": 200, "response": {"ok": True, "result": {"ok": True}}}

        session.request_handler = end_handler
        ended = await peer.call("call.end", {"call": handle})
        self.assertEqual(ended["reason"], "client_end")
        self.assertEqual(ended["ok"], True)
        self.assertEqual(ended["end_call_acknowledged"], True)

    async def test_peer_disconnect_runs_bounded_end_call_cleanup(self):
        session = _FakeSession()
        vm = self._wire_voice_vm(session)
        peer = _FakePeer(session)

        async def end_handler(call):
            if (
                call["path"] == "/voice/end-call"
                and vm["stream"] is not None
                and not vm["stream"].ended
            ):
                vm["stream"].on_frame(DecryptedFrame("body_chunk", vm["stream"].stream_id, BodyChunk(data=b"", end_body=True)))
            return {"ok": True, "status": 200, "response": {"ok": True, "result": {"ok": True}}}

        session.request_handler = end_handler
        await peer.call("call.start", {"idle_timeout": 5.0, "overall_timeout": 15.0})
        await peer.disconnect()
        end_calls = [req for req in session.request_calls if req["path"] == "/voice/end-call"]
        self.assertEqual(len(end_calls), 1)

    async def test_failed_admission_cleans_up_without_ghost_call(self):
        session = _FakeSession()
        self._wire_voice_vm(session, reject_status=403)
        peer = _FakePeer(session)

        with self.assertRaises(RpcError):
            await peer.call("call.start", {"ready_timeout": 2.0, "cleanup_timeout": 1.0})
        self.assertEqual(extras._peer_state(peer).active_calls, {})
        self.assertEqual(extras._peer_state(peer).finished_calls, {})
        self.assertTrue(peer.notifications.empty())

    async def test_capabilities_reports_helpers_and_optional_deps_without_audio_actions(self):
        peer = _FakePeer(_FakeSession())
        with patch("musegadget.voice_audio.LiveAudio", side_effect=AssertionError("must not open LiveAudio")):
            caps = await peer.call("call.capabilities", {})
        self.assertEqual(caps["realtime_voice"]["supported"], True)
        self.assertEqual(caps["realtime_voice"]["interactive_audio"], False)
        self.assertIn("LinkSession.request", caps["helpers"])
        self.assertIn("VoiceCall", " ".join(caps["helpers"].keys()))
        deps = caps["optional_dependencies"]
        for name in ("live_audio", "video_call", "wake_word", "ble_pairing"):
            self.assertIn(name, deps)
            self.assertEqual(deps[name]["enabled_in_broker"], False)


class CliExtrasTests(unittest.IsolatedAsyncioTestCase):
    def _build_parser(self):
        parser = argparse.ArgumentParser(prog="amused sdk")
        sub = parser.add_subparsers(dest="group", required=True)
        extras.add_parsers(sub)
        return parser

    async def _run_cli(self, client, argv: list[str]) -> tuple[int, str]:
        parser = self._build_parser()
        args = parser.parse_args(argv)
        buf = io.StringIO()
        with redirect_stdout(buf):
            code = await args.sdk_run(args, client)
        return code, buf.getvalue()

    async def test_cli_emits_ndjson_records_before_subscription_ends(self):
        peer = _FakePeer(_FakeSession())
        client = _HarnessClient(peer)
        output = io.StringIO()
        async def feed():
            yield {"method": "vm.stream.event", "params": {"stream": "s1", "record": {"n": 1}}}
            self.assertIn('{"n":1}', output.getvalue())
            yield {"method": "vm.stream.ended", "params": {"stream": "s1", "ok": True}}
        events = feed()
        async def respond(method, params):
            return {"stream": "s1", "ok": True}
        client.call = respond
        client.next_notification = events.__anext__
        args = self._build_parser().parse_args(["request", "stream", "--path", "/chat/history", "--ndjson"])
        with redirect_stdout(output):
            self.assertEqual(await args.sdk_run(args, client), 0)
        self.assertEqual(json.loads(output.getvalue())["records"], [{"n": 1}])

    async def test_cli_request_send_download_and_stream_ndjson(self):
        session = _FakeSession()

        async def handle_req(call):
            return {"ok": True, "status": 200, "response": {"path": call["path"], "len": len(call["body"])}}

        async def handle_stream_http(call, stream: HttpStream):
            stream.on_frame(
                DecryptedFrame(
                    "response",
                    1,
                    ApplicationResponse(status=200, headers=[Header("Content-Type", "application/octet-stream")], body=b"BIN!", end_body=True),
                )
            )

        async def on_open(stream: StreamingRequest, method: str, path: str, headers):
            if path == "/chat/subscribe":
                stream.on_frame(
                    DecryptedFrame(
                        "response",
                        stream.stream_id,
                        ApplicationResponse(status=200, headers=[Header("Content-Type", "application/x-ndjson")], body=b'{"ev":1}\n', end_body=True),
                    )
                )

        session.request_handler = handle_req
        session.stream_http_handler = handle_stream_http
        session.on_stream_open = on_open

        peer = _FakePeer(session)
        client = _HarnessClient(peer)

        code, out = await self._run_cli(client, ["request", "send", "--service", "gadget", "--path", "/api/gadget/me"])
        self.assertEqual(code, 0)
        self.assertEqual(json.loads(out)["status"], 200)

        with tempfile.TemporaryDirectory() as tmp:
            in_file = Path(tmp) / "up.bin"
            in_file.write_bytes(b"multipart-bytes")
            code, out = await self._run_cli(
                client,
                [
                    "request",
                    "send",
                    "--method",
                    "POST",
                    "--path",
                    "/fs/upload",
                    "--header",
                    "Content-Type: multipart/form-data; boundary=xyz",
                    "--input",
                    str(in_file),
                ],
            )
            self.assertEqual(code, 0)
            self.assertEqual(json.loads(out)["result"]["response"]["len"], 15)

            out_file = Path(tmp) / "down.bin"
            code, out = await self._run_cli(
                client,
                ["request", "download", "--path", "/fs/raw/sample.bin", "--output", str(out_file)],
            )
            self.assertEqual(code, 0)
            self.assertEqual(out_file.read_bytes(), b"BIN!")

        code, out = await self._run_cli(
            client,
            ["request", "stream", "--method", "POST", "--path", "/chat/subscribe", "--json", "{}", "--ndjson"],
        )
        self.assertEqual(code, 0)
        parsed = json.loads(out)
        self.assertEqual(parsed["records"], [{"ev": 1}])
        self.assertEqual(parsed["ended"]["ok"], True)

    async def test_cli_call_capabilities_and_noninteractive_wav_run(self):
        session = _FakeSession()
        voice_tests = VoiceCallTests()
        vm = voice_tests._wire_voice_vm(session)
        peer = _FakePeer(session)
        client = _HarnessClient(peer)

        code, out = await self._run_cli(client, ["call", "capabilities"])
        self.assertEqual(code, 0)
        self.assertEqual(json.loads(out)["realtime_voice"]["supported"], True)

        reply_pcm = _audible_pcm(FRAME_SAMPLES, amplitude=1800)

        async def end_handler(call):
            if (
                call["path"] == "/voice/end-call"
                and vm["stream"] is not None
                and not vm["stream"].ended
            ):
                vm["stream"].on_frame(DecryptedFrame("body_chunk", vm["stream"].stream_id, BodyChunk(data=b"", end_body=True)))
            return {"ok": True, "status": 200, "response": {"ok": True, "result": {"ok": True}}}

        session.request_handler = end_handler

        with tempfile.TemporaryDirectory() as tmp:
            in_wav = Path(tmp) / "in.wav"
            out_wav = Path(tmp) / "out.wav"
            in_wav.write_bytes(_make_wav_bytes(_audible_pcm(FRAME_SAMPLES)))

            # Reject already-existing or identical output paths before admitting a call.
            with self.assertRaisesRegex(ValueError, "already exists"):
                await self._run_cli(client, ["call", "run", "--in-wav", str(in_wav), "--out-wav", str(in_wav)])

            async def feed_reply():
                while vm["stream"] is None or not vm["ready_sent"]:
                    await asyncio.sleep(0.01)
                voice_tests._push_vm_event(vm["stream"], {"type": "response.created", "response": {"id": "r1"}})
                voice_tests._push_vm_event(
                    vm["stream"],
                    {
                        "type": "continuous_audio_video.delta",
                        "response_id": "p1",
                        "audio_delta": {
                            "format": {"type": "audio/pcm", "rate": SAMPLE_RATE},
                            "num_channels": 1,
                            "audio_frames": base64.b64encode(reply_pcm).decode("ascii"),
                        },
                    },
                )
                voice_tests._push_vm_event(
                    vm["stream"],
                    {"type": "conversation.item.added", "item": {"type": "session_control", "call_id": "c1", "name": "stop"}},
                    end_body=True,
                )

            feeder = asyncio.create_task(feed_reply())
            try:
                code, out = await self._run_cli(
                    client,
                    ["call", "run", "--in-wav", str(in_wav), "--out-wav", str(out_wav), "--idle-timeout", "5"],
                )
            finally:
                await feeder

            self.assertEqual(code, 0)
            result = json.loads(out)
            self.assertEqual(result["ended"]["reason"], "remote_stop")
            self.assertEqual(result["output"]["status"], "completed")
            with wave.open(str(out_wav), "rb") as reader:
                self.assertEqual(
                    (reader.getnchannels(), reader.getsampwidth(), reader.getframerate(), reader.getcomptype()),
                    (1, 2, SAMPLE_RATE, "NONE"),
                )
                self.assertEqual(reader.readframes(reader.getnframes()), reply_pcm)

    async def test_end_to_end_real_broker_transfers_and_rpc_client(self):
        import os
        from amused.broker import serve_local
        from amused.operator_api import OperatorAPI
        from amused.providers import ProviderRegistry
        from amused.rpc_client import RpcClient

        session = _FakeSession(node_id="homelink-e2e123")
        voice_tests = VoiceCallTests()
        vm = voice_tests._wire_voice_vm(session)
        reply_pcm = _audible_pcm(FRAME_SAMPLES, amplitude=2200)
        dl_bytes = b"\x89PNG\r\n\x1a\n" + b"\xab" * 4096

        async def handle_req(call):
            if call["service"] == "gadget" and call["path"] == "/api/gadget/me":
                return {"ok": True, "status": 200, "response": {"result": {"muse_name": "E2E"}}}
            if call["path"] == "/voice/end-call" and vm["stream"] is not None and not vm["stream"].ended:
                vm["stream"].on_frame(DecryptedFrame("body_chunk", vm["stream"].stream_id, BodyChunk(data=b"", end_body=True)))
            return {"ok": True, "status": 200, "response": {"ok": True, "result": {"ok": True}}}

        async def handle_stream_http(call, stream: HttpStream):
            stream.on_frame(
                DecryptedFrame(
                    "response",
                    1,
                    ApplicationResponse(status=200, headers=[Header("Content-Type", "image/png")], body=dl_bytes, end_body=True),
                )
            )

        session.request_handler = handle_req
        session.stream_http_handler = handle_stream_http

        service = SimpleNamespace(shell=SimpleNamespace(session=session))
        fake_host = SimpleNamespace(providers=ProviderRegistry(), service=service)
        api = OperatorAPI(fake_host)

        with tempfile.TemporaryDirectory() as tmp:
            sock_path = Path(tmp) / "control.sock"
            async with serve_local(sock_path, lambda: {"state": "registered"}, api=api, operator_uid=os.getuid()):
                async with RpcClient(sock_path, timeout=10) as client:
                    # 1. Buffered VM request over real Unix socket; GET /fs/raw denied in buffered mode.
                    code, out = await self._run_cli(client, ["request", "send", "--service", "gadget", "--path", "/api/gadget/me"])
                    self.assertEqual(code, 0)
                    self.assertEqual(json.loads(out)["response"]["result"]["muse_name"], "E2E")

                    with self.assertRaises(RpcError) as raw_denied:
                        await self._run_cli(client, ["request", "send", "--path", "/fs/raw/artwork/img.png"])
                    self.assertEqual(raw_denied.exception.code, -32003)

                    # 2. HTTP stream download over real SCM_RIGHTS pipe FD; existing output refused.
                    img_out = Path(tmp) / "img.png"
                    code, out = await self._run_cli(
                        client,
                        ["request", "download", "--path", "/fs/raw/artwork/img.png", "--output", str(img_out)],
                    )
                    self.assertEqual(code, 0)
                    self.assertEqual(img_out.read_bytes(), dl_bytes)
                    self.assertEqual(json.loads(out)["result"]["headers"], [{"key": "Content-Type", "value": "image/png"}])
                    with self.assertRaisesRegex(ValueError, "already exists"):
                        await self._run_cli(
                            client,
                            ["request", "download", "--path", "/fs/raw/artwork/img.png", "--output", str(img_out)],
                        )

                    # 3. Upload timeout through real Transfers + RpcClient reports outcome_unknown.
                    async def timeout_upload(call):
                        if call["path"] == "/fs/upload":
                            raise TimeoutError("upstream upload stalled")
                        return await handle_req(call)

                    session.request_handler = timeout_upload
                    up_file = Path(tmp) / "part.bin"
                    up_file.write_bytes(b"--b\r\nhi\r\n--b--\r\n")
                    with self.assertRaises(RpcError) as up_unknown:
                        await self._run_cli(
                            client,
                            [
                                "request",
                                "send",
                                "--method",
                                "POST",
                                "--path",
                                "/fs/upload",
                                "--header",
                                "Content-Type: multipart/form-data; boundary=b",
                                "--input",
                                str(up_file),
                            ],
                        )
                    self.assertEqual(up_unknown.exception.data["kind"], "outcome_unknown")

                    async def denied_upload(call):
                        return {"ok": False, "status": 403, "response": {"error": "refused"}}

                    session.request_handler = denied_upload
                    with self.assertRaises(RpcError) as up_denied:
                        await client.transfer(
                            {"op": "vm.request.upload", "method": "POST", "path": "/fs/upload",
                             "headers": {"Content-Type": "multipart/form-data; boundary=b"}},
                            input_path=str(up_file))
                    self.assertEqual(up_denied.exception.data["kind"], "failed")
                    self.assertIn("HTTP 403", str(up_denied.exception))
                    session.request_handler = handle_req

                    # 4. Noninteractive WAV VoiceCall > 1 MiB (reconciles 1 MiB EXTRA_UPLOAD_LIMIT via chunked call.input).
                    in_wav = Path(tmp) / "large.wav"
                    out_wav = Path(tmp) / "a.wav"
                    # > 1 MiB PCM so CLI splits across 2 <= 1 MiB frame-aligned call.input transfers.
                    large_pcm = _audible_pcm(FRAME_SAMPLES) + b"\0" * (extras.MAX_PCM_TRANSFER_BYTES)
                    in_wav.write_bytes(_make_wav_bytes(large_pcm))
                    self.assertGreater(in_wav.stat().st_size, extras.MAX_UPLOAD_BYTES)

                    async def feed_reply():
                        while vm["stream"] is None or not vm["ready_sent"]:
                            await asyncio.sleep(0.01)
                        voice_tests._push_vm_event(vm["stream"], {"type": "response.created", "response": {"id": "r-e2e"}})
                        voice_tests._push_vm_event(
                            vm["stream"],
                            {
                                "type": "continuous_audio_video.delta",
                                "response_id": "p-e2e",
                                "audio_delta": {
                                    "format": {"type": "audio/pcm", "rate": SAMPLE_RATE},
                                    "num_channels": 1,
                                    "audio_frames": base64.b64encode(reply_pcm).decode("ascii"),
                                },
                            },
                        )
                        voice_tests._push_vm_event(
                            vm["stream"],
                            {"type": "conversation.item.added", "item": {"type": "session_control", "call_id": "c-e2e", "name": "stop"}},
                            end_body=True,
                        )

                    feeder = asyncio.create_task(feed_reply())
                    try:
                        code, out = await self._run_cli(
                            client,
                            ["call", "run", "--in-wav", str(in_wav), "--out-wav", str(out_wav), "--idle-timeout", "5"],
                        )
                    finally:
                        await feeder

                    self.assertEqual(code, 0)
                    parsed = json.loads(out)
                    self.assertIsInstance(parsed["input"], list)
                    self.assertEqual(len(parsed["input"]), 2)
                    self.assertEqual(parsed["ended"]["reason"], "remote_stop")
                    self.assertEqual(parsed["ended"]["end_call_acknowledged"], True)
                    with wave.open(str(out_wav), "rb") as reader:
                        self.assertEqual(reader.readframes(reader.getnframes()), reply_pcm)
                    # Verify no staging temp directories were left behind.
                    self.assertEqual([p.name for p in Path(tmp).glob(".amused-*")], [])

                    # 5. Atomic no-overwrite WAV publication cleans up staging if destination races into existence.
                    race_out = Path(tmp) / "raced.wav"
                    vm["stream"] = None
                    vm["ready_sent"] = False

                    async def feed_and_race():
                        while vm["stream"] is None or not vm["ready_sent"]:
                            await asyncio.sleep(0.01)
                        race_out.write_bytes(b"preexisting-sentinel")
                        voice_tests._push_vm_event(
                            vm["stream"],
                            {"type": "conversation.item.added", "item": {"type": "session_control", "call_id": "c-race", "name": "stop"}},
                            end_body=True,
                        )

                    small_wav = Path(tmp) / "small.wav"
                    small_wav.write_bytes(_make_wav_bytes(_audible_pcm(FRAME_SAMPLES)))
                    racer = asyncio.create_task(feed_and_race())
                    try:
                        with self.assertRaises(FileExistsError):
                            await self._run_cli(
                                client,
                                ["call", "run", "--in-wav", str(small_wav), "--out-wav", str(race_out), "--idle-timeout", "5"],
                            )
                    finally:
                        await racer
                    self.assertEqual(race_out.read_bytes(), b"preexisting-sentinel")
                    self.assertEqual([p.name for p in Path(tmp).glob(".amused-*")], [])


if __name__ == "__main__":
    unittest.main()
