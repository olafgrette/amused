"""Rust chat over a private broker socket. Only the remote Muse is simulated.

VM discovery returns a fixture. An in-memory WebSocket replaces the TLS
connection and its trust-store check. The pinned SDK performs its Noise
handshake, registers, dispatches invokes and handles HTTP streams. The host
reconnects on a catalog change with shorter test timers.
"""

import asyncio
import json
import os
from pathlib import Path
import subprocess
import tempfile
import time
import unittest
from unittest.mock import patch

from musegadget import config, identity, muse_api, service, tls
from musegadget.link_client import LinkSession, MessageDecoder, encode_message
from musegadget.noise import (
    ApplicationResponse, BodyChunk, NoiseFrameDecoder, NoiseXXResponder, ServiceFrame,
    encode_noise_frames,
)
from musegadget.noise.transport import decode_request_envelope, encode_response_envelope

from amused import host
from amused.broker import Peer, serve_local
from amused.operator_api import OperatorAPI


ROOT = Path(__file__).resolve().parents[2]
SESSION = "p5-side"
SUBSCRIBE = "/chat/subscribe"
SEND = "/chat/stream"


class FakeMuse:
    """One VM WebSocket. The test controls when Muse accepts each chat request."""

    def __init__(self):
        self.inbound = asyncio.Queue()
        self.requests = asyncio.Queue()
        self.control = asyncio.Queue()
        self.posts = []
        self.subscriptions = {}
        self.responder = NoiseXXResponder()
        self.responder.initialize()
        self.sent_message2 = False
        self.encoder = self.decoder = None
        self.frames = NoiseFrameDecoder()
        self.messages = MessageDecoder()
        self.control_id = None

    async def recv(self):
        data = await self.inbound.get()
        if data is None:
            raise EOFError("VM WebSocket closed")
        return data

    async def close(self):
        self.inbound.put_nowait(None)

    async def send(self, data):
        if not self.sent_message2:
            self.inbound.put_nowait(self.responder.read_message1_and_write_message2(data))
            self.sent_message2 = True
            return
        if self.decoder is None:
            self.responder.read_message3(data)
            self.encoder, self.decoder = self.responder.split()
            return
        assembled = self.frames.decode(self.decoder.decrypt_with_ad(b"", data))
        if assembled is None:
            return
        frame = decode_request_envelope(assembled)
        if frame.kind == "reset":
            self.subscriptions.pop(frame.stream_id, None)
            return  # LinkSession closes lookup and subscription HTTP streams.
        if frame.stream_id == self.control_id:
            for message in self.messages.feed(frame.value.data):
                self.control.put_nowait(message)
        elif frame.value.path == "/api/gadget/control":
            self.control_id = frame.stream_id
            self.respond(frame.stream_id, 200, end=False)
        elif frame.value.path == "/api/gadget/me":
            self.respond(frame.stream_id, 200, {"result": {"muse_name": "fixture"}})
        else:
            if frame.value.path == SEND:
                self.posts.append(json.loads(frame.value.body))
            self.requests.put_nowait(frame)

    def deliver(self, frame):
        for chunk in encode_noise_frames(encode_response_envelope(frame)):
            self.inbound.put_nowait(self.encoder.encrypt_with_ad(b"", chunk))

    def respond(self, stream, status, value=None, *, end=True):
        body = json.dumps(value).encode() if value is not None else b""
        self.deliver(ServiceFrame.response(stream, ApplicationResponse(
            status=status, body=body, end_body=end)))

    def control_message(self, message):
        self.deliver(ServiceFrame.body_chunk(self.control_id, BodyChunk(data=encode_message(message))))

    def event(self, stream, name, *, session=SESSION, **payload):
        body = {"type": "event", "event": name, "session_id": session,
                "payload": {"session_id": session, **payload}}
        self.deliver(ServiceFrame.body_chunk(stream, BodyChunk(data=json.dumps(body).encode() + b"\n")))

    def publish_reply(self, session, parent, message_id, text):
        recipients = [stream for stream, chat in self.subscriptions.items() if chat == session]
        for stream in recipients:
            self.event(stream, "message.assistant", session=session, message_id=message_id,
                       display_text=text, reply_to_message_id=parent)
            self.event(stream, "task.status", session=session, status="completed",
                       reply_to_message_id=parent)
        return len(recipients)

    def ack(self, stream, message_id):
        self.respond(stream, 200, {"result": {"message_id": message_id,
                                              "session_id": SESSION, "is_thread": True}})


class RustChatTests(unittest.IsolatedAsyncioTestCase):
    @classmethod
    def setUpClass(cls):
        crate = Path(os.environ.get("AMUSED_SDK_RS_DIR", ROOT.parent / "amused-sdk-rs")).resolve()
        target = Path(os.environ.get("CARGO_TARGET_DIR", crate / "target")).resolve()
        subprocess.run(["cargo", "build", "--locked", "--offline", "--example", "p5_chat",
                        "--target-dir", target], cwd=crate, check=True)
        cls.example = target / "debug/examples/p5_chat"

    async def asyncSetUp(self):
        root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.socket = root / "control.sock"
        self.enterContext(patch.dict(os.environ, {config.STATE_DIR_ENV: str(root),
                                                  config.SDK_TOKEN_ENV: ""}))
        ident = identity.load_or_create(root)
        config.save_json(config.PAIRING_FILE, {"node_id": ident.node_id,
                         "access_token": "fixture", "refresh_token": "fixture",
                         "access_token_saved_at": int(time.time())})
        vm = {"vm_id": "fixture", "vm_name": "fixture", "vm_auth_token": "fixture", "is_default": True}
        self.enterContext(patch.object(muse_api, "fetch_vms_with_status", return_value=([vm], 200)))
        self.enterContext(patch.object(muse_api, "refresh_device_token",
                                       side_effect=AssertionError("unexpected token refresh")))
        self.enterContext(patch.object(tls, "client_context"))
        self.links = asyncio.Queue()

        async def open_socket(session):
            link = FakeMuse()
            self.links.put_nowait(link)
            return link

        self.enterContext(patch.object(LinkSession, "_open", open_socket))
        self.enterContext(patch.object(host, "CATALOG_COALESCE_S", 0.01))
        self.enterContext(patch.object(host, "HEALTHY_SESSION_S", 0))
        self.enterContext(patch.object(service, "HEALTHY_SESSION_S", 0))
        self.enterContext(patch.object(service, "HEALTHY_RECONNECT_S", 0))

        self.host = host.Host(root)
        api = OperatorAPI(self.host)
        self.operations = []
        self.activity = asyncio.Queue()
        handle = api.handle
        notify = Peer.notify

        def record(peer, method, params):
            self.operations.append((peer, method))
            self.activity.put_nowait((method, params))

        async def observe_operation(peer, rid, method, params):
            record(peer, method, params)
            await handle(peer, rid, method, params)
            if method == "chat.send_text":
                self.operations.append((peer, "send acknowledged"))

        async def observe_notification(peer, method, params):
            await notify(peer, method, params)
            record(peer, method, params)

        self.enterContext(patch.object(api, "handle", observe_operation))
        self.enterContext(patch.object(Peer, "notify", observe_notification))
        await self.enterAsyncContext(serve_local(self.socket, self.host.status, api=api,
            operator_uid=os.getuid(), provider_grants={os.getuid(): {"p5"}},
            on_provider=api.inspect_provider))
        task = asyncio.create_task(self.host.run())

        async def stop():
            self.host.stop()
            await asyncio.wait_for(task, 5)

        self.addAsyncCleanup(stop)
        self.link = await self.registration({"system.run"})

    async def registration(self, commands):
        async with asyncio.timeout(5):
            link = await self.links.get()
            register = await link.control.get()
            self.assertEqual(register["method"], "link.register")
            self.assertEqual(set(register["params"]["commands_v2"]), commands)
            link.control_message({"id": register["id"], "ok": True})
            await self.host.service.shell.session.wait_registered()
            self.assertTrue(self.host.status()["catalog"]["synchronized"])
            return link

    async def launch(self, *args):
        proc = await asyncio.create_subprocess_exec(
            self.example, self.socket, *args, stdout=subprocess.PIPE, stderr=subprocess.PIPE)

        async def stop():
            if proc.returncode is None:
                proc.kill()
                await proc.communicate()

        self.addAsyncCleanup(stop)
        return proc

    async def request(self, path, text=None):
        frame = await self.link.requests.get()
        self.assertEqual((frame.kind, frame.value.verb, frame.value.path), ("request", "POST", path))
        body = json.loads(frame.value.body)
        self.assertEqual(body["session_id"], SESSION)
        if path == SEND:
            self.assertEqual(body["device_id"], self.host.node_id)
            self.assertEqual(body["output_modality"], "text")
            if text is not None:
                self.assertEqual(body["message"], text)
        return frame.stream_id

    async def start_turn(self, text, *, exists, timeout_ms=5000):
        proc = await self.launch("send", SESSION, text, str(timeout_ms))
        lookup = await self.request(SUBSCRIBE)
        self.assertEqual([p.role for p, method in self.operations if method == "chat.lookup"], ["client"])
        self.link.respond(lookup, 200 if exists else 404, end=not exists)
        return proc

    async def subscribe(self):
        stream = await self.request(SUBSCRIBE)
        self.link.subscriptions[stream] = SESSION
        self.link.respond(stream, 200, end=False)
        return stream

    async def existing_turn(self, text):
        proc = await self.start_turn(text, exists=True)
        stream = await self.subscribe()
        post = await self.request(SEND, text)
        methods = [method for _, method in self.operations]
        self.assertLess(methods.index("chat.ready"), methods.index("chat.send_text"))
        return proc, post, stream

    async def ack_record(self, proc, mid):
        self.assertEqual(json.loads(await proc.stdout.readline()),
                         {"type": "ack", "message_id": mid, "session_id": SESSION})

    async def check_reply(self, proc):
        stdout, stderr = await proc.communicate()
        self.assertEqual(proc.returncode, 0, stderr)
        self.assertEqual([json.loads(line) for line in stdout.splitlines()],
                         [{"type": "reply", "text": "answer", "message_ids": ["A-right"]}])

    async def test_fresh_chat_sends_once_before_subscribing(self):
        async with asyncio.timeout(10):
            proc = await self.start_turn("first", exists=False)
            self.link.ack(await self.request(SEND, "first"), "U-new")
            await self.ack_record(proc, "U-new")
            await self.subscribe()
            methods = [method for _, method in self.operations]
            self.assertLess(methods.index("send acknowledged"), methods.index("chat.subscribe"))
            self.assertEqual(self.link.publish_reply(SESSION, "U-new", "A-right", "answer"), 1)
            await self.check_reply(proc)
            self.assertEqual([p["message"] for p in self.link.posts], ["first"])

    async def test_existing_chat_ready_before_send_and_correlates_events_before_ack(self):
        async with asyncio.timeout(10):
            proc, post, stream = await self.existing_turn("second")
            # The saved row below establishes the parent of this early start.
            self.link.event(stream, "delta.message_start", message_id="A-right")
            self.link.event(stream, "message.assistant", message_id="A-foreign",
                            display_text="other chat", session="p5-other", reply_to_message_id="U-existing")
            self.link.event(stream, "message.assistant", message_id="A-stale",
                            display_text="old turn", reply_to_message_id="U-old")
            # A delayed correction for the preceding user can arrive after our
            # own user row. Both events belong to this same subscription.
            self.link.event(stream, "message.user", message_id="U-old")
            self.link.event(stream, "delta.message_start", message_id="A-old")
            self.link.event(stream, "message.user", message_id="U-existing")
            self.link.event(stream, "message.assistant", message_id="A-old",
                            display_text="corrected answer to the previous user")
            self.assertEqual(self.link.publish_reply(SESSION, "U-existing", "A-right", "answer"), 1)
            # Hold the upstream send ACK until all early chat.event frames are on
            # the local socket. The client can route them only after binding the ACK.
            while True:
                method, params = await self.activity.get()
                if method == "chat.event" and params["event"]["event"] == "task.status":
                    break
            self.link.ack(post, "U-existing")
            await self.ack_record(proc, "U-existing")
            await self.check_reply(proc)
            self.assertEqual([p["message"] for p in self.link.posts], ["second"])

    async def test_complete_reply_and_stream_eof_before_send_ack(self):
        async with asyncio.timeout(10):
            proc, post, stream = await self.existing_turn("early answer")
            for _ in range(36):
                self.link.event(stream, "delta.text_append", message_id="A-right",
                                reply_to_message_id="U-existing", text="x")
            self.link.publish_reply(SESSION, "U-existing", "A-right", "answer")
            self.link.deliver(ServiceFrame.body_chunk(stream, BodyChunk(data=b"", end_body=True)))
            while True:
                method, params = await self.activity.get()
                self.assertNotEqual(method, "chat.unsubscribe", "stream retired before the send ACK")
                if method == "chat.terminated":
                    self.assertEqual(params["reason"], "closed")
                    break
            self.link.ack(post, "U-existing")
            await self.ack_record(proc, "U-existing")
            await self.check_reply(proc)
            self.assertEqual([p["message"] for p in self.link.posts], ["early answer"])

    async def test_missed_first_reply_preserves_ack_and_never_resends(self):
        async with asyncio.timeout(8):
            proc = await self.start_turn("missed", exists=False, timeout_ms=1000)
            self.link.ack(await self.request(SEND, "missed"), "U-new")
            # Publish in the delivery gap. The later subscription starts with no history.
            self.assertEqual(self.link.publish_reply(SESSION, "U-new", "A-lost", "missed reply"), 0)
            await self.ack_record(proc, "U-new")
            await self.subscribe()
            stdout, stderr = await proc.communicate()
            self.assertEqual(proc.returncode, 1)
            self.assertEqual(stdout, b"")
            self.assertRegex(stderr.decode().lower(), r"timeout|timed out|deadline")
            self.assertEqual([p["message"] for p in self.link.posts], ["missed"])

    async def test_stalled_subscription_overflows_and_send_ack_still_arrives(self):
        async with asyncio.timeout(10):
            proc, post, stream = await self.existing_turn("stalled")
            # The Rust follower cannot drain until the send has an ACK.
            for index in range(128):
                self.link.event(stream, "agent.status", index=index, activity_code="working")
            while True:
                method, params = await self.activity.get()
                if method == "chat.unsubscribe" or (method == "chat.event" and
                        params["event"]["payload"].get("index") == 127):
                    break
            self.link.ack(post, "U-existing")
            await self.ack_record(proc, "U-existing")
            stdout, stderr = await proc.communicate()
            self.assertEqual(proc.returncode, 1)
            self.assertEqual(stdout, b"")
            self.assertIn("slow consumer", stderr.decode())
            self.assertEqual([p["message"] for p in self.link.posts], ["stalled"])

    async def test_four_concurrent_invokes_share_provider_socket_for_nested_sends(self):
        async with asyncio.timeout(10):
            await self.launch("provider", SESSION)
            self.link = await self.registration({"system.run", "p5.send"})
            markers = [f"nested-{i}" for i in range(4)]
            for marker in markers:
                self.link.control_message({"id": marker, "method": "link.invoke", "command": "p5.send",
                                           "params": {"text": marker}, "timeout_ms": 5000})
            # No ACK is released until all four posts reach Muse. Serial invokes
            # or nested operations waiting for an invoke slot cannot pass here.
            streams = [await self.request(SEND) for _ in markers]
            sent = [p["message"] for p in self.link.posts]
            self.assertCountEqual(sent, markers)
            self.assertTrue(self.host.service._invoke_slots.locked())
            self.assertTrue(self.link.control.empty())
            peer = self.host.providers._routes["p5.send"].peer
            self.assertEqual([p for p, method in self.operations if method == "chat.send_text"],
                             [peer] * 4)
            for stream, marker in reversed(list(zip(streams, sent, strict=True))):
                self.link.ack(stream, "U-" + marker)
            results = [await self.link.control.get() for _ in markers]
            self.assertCountEqual([r["id"] for r in results], markers)
            for result in results:
                marker = result["id"]
                self.assertEqual(result, {"id": marker, "method": "link.result", "ok": True,
                                 "payload": {"message_id": "U-" + marker, "session_id": SESSION}})
            self.assertCountEqual([p["message"] for p in self.link.posts], markers)

    async def test_catalog_reconnect_terminates_accepted_turn(self):
        async with asyncio.timeout(10):
            proc, post, _ = await self.existing_turn("in flight")
            self.link.ack(post, "U-existing")
            await self.ack_record(proc, "U-existing")
            await self.launch("provider", SESSION)
            replacement = await self.registration({"system.run", "p5.send"})
            self.assertIsNot(replacement, self.link)
            while True:
                method, params = await self.activity.get()
                if method == "chat.terminated":
                    break
            self.assertEqual((params["session_id"], params["ready"], params["reason"], params["error_kind"]),
                             (SESSION, True, "error", "ConnectionError"))
            stdout, stderr = await proc.communicate()
            self.assertEqual(proc.returncode, 1)
            self.assertEqual(stdout, b"")
            self.assertIn("chat subscription ended: error", stderr.decode())
            self.assertEqual([p["message"] for p in self.link.posts + replacement.posts], ["in flight"])
