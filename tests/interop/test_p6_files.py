"""Real Rust transfers over the Python broker. The remote VM is a private Noise peer."""

import asyncio
import base64
from email.parser import BytesParser
import fcntl
import json
import os
from pathlib import Path
import random
import subprocess
import tempfile
import time
import unittest
from unittest.mock import patch
import uuid
import wave
import zlib

from musegadget import config, identity, muse_api, service, tls
from musegadget.link_client import LinkSession
from musegadget.noise import BodyChunk, Reset, ServiceFrame
from musegadget.noise.transport import decode_request_envelope

from amused import host
from amused.broker import Peer, serve_local
from amused.operator_api import OperatorAPI
from tests.interop import test_p5_chat as p5


SESSION = "p6-side"
TEXT = "This is a file transfer check."
PNG = base64.b64decode("iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAIAAACQd1PeAAAADElEQVR4nGPg"
                       "CWkCAAFSAOMZP9FhAAAAAElFTkSuQmCC")
BINARY = bytes(range(256)) * 2048 + b"\r\n\x00\xff"
LARGE_IMAGE_BYTES = 4 * 1024 * 1024


class FileMuse(p5.FakeMuse):
    """Share P5's handshake, registration channel and response encoder. Expose
    request body chunks and resets so tests can stop a stream inside a body."""

    def __init__(self):
        super().__init__()
        self.starts = []

    async def send(self, data):
        if self.decoder is None:
            return await super().send(data)
        assembled = self.frames.decode(self.decoder.decrypt_with_ad(b"", data))
        if assembled is None:
            return
        frame = decode_request_envelope(assembled)
        if frame.stream_id == self.control_id and frame.kind == "body_chunk":
            for message in self.messages.feed(frame.value.data):
                self.control.put_nowait(message)
        elif frame.kind == "request" and frame.value.path == "/api/gadget/control":
            self.control_id = frame.stream_id
            self.respond(frame.stream_id, 200, end=False)
        elif frame.kind == "request" and frame.value.path == "/api/gadget/me":
            self.respond(frame.stream_id, 200, {"result": {"muse_name": "fixture"}})
        else:
            if frame.kind == "request":
                self.starts.append(frame.value.path)
            self.requests.put_nowait(frame)

    def body(self, stream, data, end=False):
        self.deliver(ServiceFrame.body_chunk(stream, BodyChunk(data=data, end_body=end)))

    def download(self, stream, data):
        self.respond(stream, 200, end=not data)
        for offset in range(0, len(data), 32 * 1024):
            part = data[offset:offset + 32 * 1024]
            self.body(stream, part, end=offset + len(part) == len(data))


class RustFileTests(unittest.IsolatedAsyncioTestCase):
    @classmethod
    def setUpClass(cls):
        crate = Path(os.environ.get("AMUSED_SDK_RS_DIR", p5.ROOT.parent / "amused-sdk-rs")).resolve()
        target = Path(os.environ.get("CARGO_TARGET_DIR", crate / "target")).resolve()
        subprocess.run(["cargo", "build", "--locked", "--offline", "--example", "p6_files",
                        "--target-dir", target], cwd=crate, check=True)
        cls.example = target / "debug/examples/p6_files"

    registration = p5.RustChatTests.registration
    launch = p5.RustChatTests.launch

    async def asyncSetUp(self):
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.socket = self.root / "control.sock"
        self.output = self.root / "output"
        self.output.mkdir()
        self.enterContext(patch.dict(os.environ, {config.STATE_DIR_ENV: str(self.root),
                                                  config.SDK_TOKEN_ENV: ""}))
        ident = identity.load_or_create(self.root)
        config.save_json(config.PAIRING_FILE, {"node_id": ident.node_id,
                         "access_token": "fixture", "refresh_token": "fixture",
                         "access_token_saved_at": int(time.time())})
        vm = {"vm_id": "fixture", "vm_name": "fixture", "vm_auth_token": "fixture", "is_default": True}
        self.enterContext(patch.object(muse_api, "fetch_vms_with_status", return_value=([vm], 200)))
        self.enterContext(patch.object(muse_api, "refresh_device_token",
                                       side_effect=AssertionError("unexpected token refresh")))
        self.enterContext(patch.object(tls, "client_context"))
        self.links = asyncio.Queue()

        async def open_socket(_session):
            link = FileMuse()
            self.links.put_nowait(link)
            return link

        self.enterContext(patch.object(LinkSession, "_open", open_socket))
        self.enterContext(patch.object(host, "CATALOG_COALESCE_S", 0.01))
        self.enterContext(patch.object(host, "HEALTHY_SESSION_S", 0))
        self.enterContext(patch.object(service, "HEALTHY_SESSION_S", 0))
        self.enterContext(patch.object(service, "HEALTHY_RECONNECT_S", 0))
        self.host = host.Host(self.root)
        self.api = OperatorAPI(self.host)
        self.opens = self.enterContext(patch.object(self.api, "start_transfer",
                                                    wraps=self.api.start_transfer))
        self.capacities = []
        reply = Peer.reply

        async def observe_pipe(peer, rid, result, fd=None):
            if fd is not None:
                self.capacities.append(fcntl.fcntl(fd, fcntl.F_GETPIPE_SZ))
            await reply(peer, rid, result, fd)

        self.enterContext(patch.object(Peer, "reply", observe_pipe))
        await self.enterAsyncContext(serve_local(self.socket, self.host.status, api=self.api,
            operator_uid=os.getuid(), provider_grants={os.getuid(): {"p6"}},
            on_provider=self.api.inspect_provider))
        task = asyncio.create_task(self.host.run())

        async def stop():
            self.host.stop()
            await asyncio.wait_for(task, 5)

        self.addAsyncCleanup(stop)
        self.link = await self.registration({"system.run"})

    async def request(self, method, path):
        frame = await self.link.requests.get()
        self.assertEqual(frame.kind, "request")
        self.assertEqual((frame.value.verb, frame.value.path), (method, path))
        return frame

    async def raw_download(self, vm):
        request = await self.request("GET", "/fs/raw/" + vm)
        end = await self.link.requests.get()
        self.assertEqual((end.stream_id, end.kind, end.value),
                         (request.stream_id, "body_chunk", BodyChunk(data=b"", end_body=True)))
        return request.stream_id

    async def finished(self, proc):
        stdout, stderr = await proc.communicate()
        self.assertEqual(proc.returncode, 0, stderr.decode())
        return json.loads(stdout)

    async def failed(self, proc, *reasons):
        stdout, stderr = await proc.communicate()
        self.assertEqual((proc.returncode, stdout), (1, b""), stderr.decode())
        for reason in reasons:
            self.assertIn(reason, stderr.decode())

    async def multipart_upload(self):
        post = await self.request("POST", "/fs/upload")
        headers = {h.key.lower(): h.value for h in post.value.headers}
        body = bytearray(post.value.body)
        while True:
            frame = await self.link.requests.get()
            self.assertEqual((frame.stream_id, frame.kind), (post.stream_id, "body_chunk"))
            body.extend(frame.value.data)
            if frame.value.end_body:
                break
        mime = BytesParser().parsebytes(b"Content-Type: " + headers["content-type"].encode()
                                        + b"\r\n\r\n" + body)
        self.assertFalse(mime.defects)
        fields = {part.get_param("name", header="Content-Disposition"):
                  part.get_payload(decode=True) for part in mime.get_payload()}
        return post.stream_id, fields

    async def test_fifo_sources_fail_before_transfer_open(self):
        fifo = self.root / "no-writer"
        os.mkfifo(fifo, 0o600)
        for args in (("upload", "unused.bin", fifo), ("image", SESSION, fifo, TEXT),
                     ("voice", SESSION, fifo)):
            with self.subTest(mode=args[0]):
                async with asyncio.timeout(3):
                    await self.failed(await self.launch(*args), "input must be a regular file")
        self.opens.assert_not_called()
        self.assertEqual(self.link.starts, [])

    async def test_provider_rejects_fifo_before_nested_download(self):
        fifo = self.root / "no-writer"
        os.mkfifo(fifo, 0o600)
        vm, dest = "p6/unused.bin", self.output / "unused.bin"
        await self.launch("provider", SESSION, vm, dest, fifo, TEXT)
        self.link = await self.registration({"system.run", "p6.files"})
        self.link.control_message({"id": "fifo", "method": "link.invoke", "command": "p6.files",
                                   "params": {"source": {"vm_path": vm}}, "timeout_ms": 5000})
        async with asyncio.timeout(3):
            self.assertEqual(await self.link.control.get(), {"id": "fifo", "method": "link.result",
                             "ok": False, "error": "input must be a regular file"})
        self.opens.assert_not_called()
        self.assertEqual(self.link.starts, [])
        self.assertFalse(dest.exists())

    async def test_empty_and_binary_round_trip(self):
        async with asyncio.timeout(15):
            for name, data in (("empty", b""), ("binary", BINARY)):
                with self.subTest(name=name):
                    source, dest = self.root / name, self.output / name
                    source.write_bytes(data)
                    vm = "p6/" + name
                    proc = await self.launch("upload", vm, source)
                    stream, fields = await self.multipart_upload()
                    self.assertEqual(fields, {"path": vm.encode(), "file": data})
                    self.link.respond(stream, 200)
                    self.assertEqual(await self.finished(proc), {"bytes": len(data), "result": {"vm_path": vm}})
                    proc = await self.launch("download", vm, dest)
                    stream = await self.raw_download(vm)
                    self.assertFalse(dest.exists())
                    self.link.download(stream, fields["file"])
                    self.assertEqual(await self.finished(proc), {"bytes": len(data), "result": {}})
                    self.assertEqual(dest.read_bytes(), data)
            self.assertEqual(len(self.capacities), 4)
            self.assertGreater(len(BINARY), max(self.capacities))
            self.assertEqual(self.link.starts, ["/fs/upload", "/fs/raw/p6/empty",
                                                "/fs/upload", "/fs/raw/p6/binary"])

    async def test_status_and_cancel_while_download_is_stalled(self):
        async with asyncio.timeout(10):
            proc = await self.launch("cancel-download", "stalled")
            stream = await self.raw_download("stalled")
            self.link.respond(stream, 200, end=False)
            # Rust consumes only the first byte. The remaining writes cannot
            # finish before status.get and transfer.cancel on the same socket.
            self.assertGreater(len(BINARY) - 1, self.capacities[0])
            self.link.body(stream, BINARY)
            reset = await self.link.requests.get()
            self.assertEqual((reset.stream_id, reset.kind), (stream, "reset"))
            self.assertEqual(await self.finished(proc),
                             {"first_byte": BINARY[0], "registered": True, "ended": "cancelled"})
            self.assertEqual(self.link.starts, ["/fs/raw/stalled"])

    async def test_partial_upload_resets_without_finishing_remote_body(self):
        source = self.root / "partial.bin"
        source.write_bytes(BINARY)
        start = self.api.start_transfer
        partial = BINARY[:len(BINARY) // 2]

        def shorten(peer, rid, params):
            self.assertEqual(params["expected_bytes"], len(BINARY))
            os.truncate(source, len(partial))  # After stat, before the Rust caller receives its FD.
            return start(peer, rid, params)

        async with asyncio.timeout(10):
            with patch.object(self.api, "start_transfer", shorten):
                proc = await self.launch("upload", "partial.bin", source)
                post = await self.request("POST", "/fs/upload")
                chunks = bytearray()
                while True:
                    frame = await self.link.requests.get()
                    self.assertEqual(frame.stream_id, post.stream_id)
                    if frame.kind == "reset":
                        break
                    self.assertEqual(frame.kind, "body_chunk")
                    self.assertFalse(frame.value.end_body)
                    chunks.extend(frame.value.data)
                prefix = chunks.split(b"Content-Type: application/octet-stream\r\n\r\n", 1)[1]
                self.assertTrue(prefix and partial.startswith(prefix))
                await self.failed(proc, "transfer outcome unknown")
            self.assertEqual(self.link.starts, ["/fs/upload"])

    async def test_partial_download_is_never_published(self):
        async with asyncio.timeout(10):
            dest = self.output / "partial.bin"
            proc = await self.launch("download", "partial.bin", dest)
            stream = await self.raw_download("partial.bin")
            self.link.respond(stream, 200, end=False)
            self.link.body(stream, BINARY[:32 * 1024])
            while not any(p.stat().st_size for p in self.output.iterdir()):
                await asyncio.sleep(0.005)
            self.assertFalse(dest.exists())
            self.link.deliver(ServiceFrame.reset(stream, Reset(reason="injected loss")))
            await self.failed(proc, "failed")
            self.assertEqual(list(self.output.iterdir()), [])

    async def media_post(self, kind, data, text=None):
        post = await self.request("POST", p5.SEND)
        body = json.loads(post.value.body)
        self.assertEqual((body["session_id"], body["device_id"]), (SESSION, self.host.node_id))
        items = body["items"]
        if text is not None:
            self.assertEqual(body["message"], text)
            self.assertEqual(items[:-1], [{"type": "text", "text": text}])
        else:
            self.assertEqual(len(items), 1)
        item = items[-1]
        self.assertEqual((item["type"], item["mime_type"]), kind)
        self.assertEqual(base64.b64decode(item["data_base64"], validate=True), data)
        return post.stream_id

    def ack(self, stream):
        result = {"is_thread": True, "session_id": SESSION, "message_id": "msg-" + str(stream)}
        self.link.respond(stream, 200, {"result": result})
        return result

    async def large_image_upload(self):
        # Insert a private ancillary chunk before IEND. Distinct bytes across
        # chunks make reordered or repeated writes visible in the comparison.
        size = LARGE_IMAGE_BYTES - len(PNG) - 12
        chunk = b"paDd" + random.Random(6).randbytes(size)
        data = (PNG[:-12] + size.to_bytes(4, "big") + chunk
                + zlib.crc32(chunk).to_bytes(4, "big") + PNG[-12:])
        png = self.root / "large.png"
        png.write_bytes(data)
        proc = await self.launch("image", SESSION, png, TEXT)
        stream, fields = await self.multipart_upload()
        self.assertEqual(set(fields), {"path", "file"})  # No overwrite field.
        self.assertTrue(fields["file"] == data, "uploaded bytes differ from the source PNG")
        vm_path = fields["path"].decode()
        file_id = uuid.UUID(Path(vm_path).stem)
        self.assertEqual(file_id.version, 4)
        self.assertEqual(vm_path, f"amused/{SESSION}/{file_id}.png")
        self.opens.assert_called_once()
        self.assertEqual(self.opens.call_args.args[2]["op"], "vm.upload")
        return proc, stream, vm_path

    async def image_reference_post(self, vm_path):
        post = await self.request("POST", p5.SEND)
        body = json.loads(post.value.body)
        self.assertEqual((body["session_id"], body["device_id"]), (SESSION, self.host.node_id))
        self.assertNotIn("items", body)
        self.assertEqual(body["message"], f"This message references the image at VM path `{vm_path}`.\n\n{TEXT}")
        return post.stream_id

    async def test_large_image_upload_then_reference_message(self):
        async with asyncio.timeout(20):
            calls = self.enterContext(patch.object(self.api, "handle", wraps=self.api.handle))
            proc, upload, vm_path = await self.large_image_upload()
            self.link.respond(upload, 200)
            post = await self.image_reference_post(vm_path)
            ack = self.ack(post)
            self.assertEqual(await self.finished(proc),
                             {"bytes": LARGE_IMAGE_BYTES, "result": {**ack, "vm_path": vm_path}})
            self.assertEqual([call.args[2] for call in calls.await_args_list], ["chat.send_text"])
            self.assertEqual(self.link.starts, ["/fs/upload", p5.SEND])

    async def test_large_image_lost_upload_ack_stops_before_chat(self):
        async with asyncio.timeout(20):
            proc, upload, vm_path = await self.large_image_upload()
            self.link.deliver(ServiceFrame.reset(upload, Reset(reason="lost upload acknowledgement")))
            await self.failed(proc, "transfer outcome unknown", vm_path)
            self.assertEqual(self.link.starts, ["/fs/upload"])

    async def test_large_image_lost_chat_ack_reports_confirmed_file(self):
        async with asyncio.timeout(20):
            proc, upload, vm_path = await self.large_image_upload()
            self.link.respond(upload, 200)
            post = await self.image_reference_post(vm_path)
            self.link.deliver(ServiceFrame.reset(post, Reset(reason="lost chat acknowledgement")))
            await self.failed(proc, f"image uploaded to {vm_path}", "chat send outcome unknown")
            self.assertEqual(self.link.starts, ["/fs/upload", p5.SEND])

    async def test_lost_image_ack_has_no_replay(self):
        async with asyncio.timeout(10):
            png = self.root / "image.png"
            png.write_bytes(PNG)
            proc = await self.launch("image", SESSION, png, TEXT)
            stream = await self.media_post(("image", "image/png"), PNG, TEXT)
            # The endpoint has received the complete post. Its receipt never reaches core.
            self.link.deliver(ServiceFrame.reset(stream, Reset(reason="lost acknowledgement")))
            await self.failed(proc, "transfer outcome unknown")
            self.assertEqual(self.link.starts, [p5.SEND])

    async def test_lost_vm_upload_ack_has_no_replay(self):
        async with asyncio.timeout(10):
            data = self.root / "payload"
            data.write_bytes(BINARY)
            source = self.root / "input-link"
            source.symlink_to(data)
            vm = "p6/lost-ack.bin"
            proc = await self.launch("upload", vm, source)
            stream, fields = await self.multipart_upload()
            self.assertEqual(fields, {"path": vm.encode(), "file": BINARY})
            self.link.deliver(ServiceFrame.reset(stream, Reset(reason="lost upload acknowledgement")))
            await self.failed(proc, "transfer outcome unknown")
            self.opens.assert_called_once()
            self.assertEqual(self.link.starts, ["/fs/upload"])

    async def test_voice_upload_and_tts_download(self):
        async with asyncio.timeout(10):
            wav = self.root / "voice.wav"
            with wave.open(str(wav), "wb") as recording:
                recording.setparams((1, 2, 8000, 0, "NONE", ""))
                recording.writeframes(bytes(160))
            voice = wav.read_bytes()
            proc = await self.launch("voice", SESSION, wav)
            stream = await self.media_post(("file", "audio/wav"), voice)
            ack = self.ack(stream)
            self.assertEqual(await self.finished(proc), {"bytes": len(voice), "result": ack})

            mp3 = self.output / "speech.mp3"
            speech = b"ID3\x04\x00\x00" + bytes(range(256))
            proc = await self.launch("tts", "assistant-1", mp3)
            tts_path = "/api/voice/tts-stream?message_id=assistant-1"
            get = await self.request("GET", tts_path)
            self.link.download(get.stream_id, speech)
            self.assertEqual(await self.finished(proc), {"bytes": len(speech), "result": {}})
            self.assertEqual(mp3.read_bytes(), speech)
            self.assertEqual(self.link.starts, [p5.SEND, tts_path])

    async def test_witness_provider_download_and_image_share_invocation_connection(self):
        async with asyncio.timeout(15):
            png = self.root / "image.png"
            png.write_bytes(PNG)
            vm, dest = "p6/fixture.bin", self.output / "fixture.bin"
            proc = await self.launch("provider", SESSION, vm, dest, png, TEXT)
            self.link = await self.registration({"system.run", "p6.files"})
            self.link.control_message({"id": "nested", "method": "link.invoke", "command": "p6.files",
                                       "params": {"source": {"vm_path": vm}}, "timeout_ms": 5000})
            self.assertEqual(json.loads(await proc.stdout.readline()), {"type": "invoke", "command": "p6.files"})
            stream = await self.raw_download(vm)
            self.assertFalse(dest.exists())
            self.link.download(stream, BINARY)
            post = await self.media_post(("image", "image/png"), PNG, TEXT)
            self.assertEqual(dest.read_bytes(), BINARY)
            ack = self.ack(post)
            result = {"download": {"bytes": len(BINARY), "result": {}},
                      "image": {"bytes": len(PNG), "result": ack}}
            self.assertEqual(await self.link.control.get(), {"id": "nested", "method": "link.result",
                                                             "ok": True, "payload": result})
            self.assertEqual(json.loads(await proc.stdout.readline()), {"type": "result", "result": result})
            peer = self.host.providers._routes["p6.files"].peer
            self.assertEqual([(call.args[0], call.args[2]["op"]) for call in self.opens.call_args_list],
                             [(peer, "vm.download"), (peer, "chat.image")])
            self.assertEqual(self.link.starts, ["/fs/raw/" + vm, p5.SEND])
