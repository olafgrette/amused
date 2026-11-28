import asyncio
import json
import os
from pathlib import Path
import pwd
import socket
import sys
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from amused.broker import Peer, serve_local
from amused.catalog import SDK_OPERATIONS
from amused.operator_api import OperatorAPI, operator_uid
from amused.providers import ProviderRegistry
from amused.rpc_client import RpcClient
from amused.wire import recv_frame_async, send_frame_async


class OperatorGrantTests(unittest.TestCase):
    def test_catalog_covers_every_operator_grant(self):
        api = OperatorAPI(SimpleNamespace(providers=ProviderRegistry()))
        documented = {grant for row in SDK_OPERATIONS for grant in row["grants"]}
        self.assertEqual(set(api.operations) - documented, set())
        for row in SDK_OPERATIONS:
            self.assertTrue(row["command"] and row["sdk"] and row["acceptance"])

    def test_config_is_opt_in_and_rejects_unknown_principals(self):
        with tempfile.TemporaryDirectory() as tmp, patch.dict(os.environ, clear=True):
            config = Path(tmp) / "operator"
            self.assertIsNone(operator_uid(config))
            config.write_text("unused-amused-test-account\n")
            with self.assertRaisesRegex(ValueError, "unknown"):
                operator_uid(config)
            config.write_text("root\n")
            with self.assertRaisesRegex(ValueError, "non-root"):
                operator_uid(config)
            config.write_text(pwd.getpwuid(os.getuid()).pw_name + "\n")
            self.assertEqual(operator_uid(config), os.getuid())


class LocalOperatorTests(unittest.IsolatedAsyncioTestCase):
    async def test_opt_in_sdk_crash_report_is_recorded_under_the_service_lock(self):
        from amused import host
        from musegadget import error_report

        with tempfile.TemporaryDirectory() as tmp:
            directory = Path(tmp)
            with patch.object(host.Host, "run", side_effect=RuntimeError("private fixture detail")):
                with self.assertRaises(ExceptionGroup) as raised:
                    await host.serve(directory, directory / "socket", report_crashes=True)
                self.assertIsInstance(raised.exception.exceptions[0], RuntimeError)
            record = (directory / error_report.RECORD_FILE).read_text()
            self.assertIn("RuntimeError", record)
            self.assertNotIn("private fixture detail", record)

    async def cli(self, path, *args, expect=0):
        proc = await asyncio.create_subprocess_exec(
            sys.executable, "-m", "amused.cli", *args,
            stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
            env={**os.environ, "AMUSED_SOCKET": str(path)},
        )
        try:
            stdout, stderr = await proc.communicate()
        finally:
            if proc.returncode is None:
                proc.kill()
                await proc.wait()
        self.assertEqual(proc.returncode, expect, (stdout, stderr))
        return [json.loads(line) for line in stdout.splitlines()]

    async def test_ungranted_socket_peer_cannot_call_or_claim_the_operator_role(self):
        class API:
            methods = {"chat.send_text", "transfer.open"}
            operations = {"chat.send_text", "vm.upload", "status.get"}

            async def handle(self, *_):
                raise AssertionError("ungranted request reached the SDK")

        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "broker.sock"
            # The test UID owns this socket. It has no operator grant.
            async with serve_local(path, dict, api=API(), operator_uid=os.getuid() + 1), asyncio.timeout(3):
                with socket.socket(socket.AF_UNIX) as sock:
                    sock.setblocking(False)
                    await asyncio.get_running_loop().sock_connect(sock, str(path))

                    async def request(rid, method, params):
                        await send_frame_async(sock, {"jsonrpc": "2.0", "id": rid,
                                                      "method": method, "params": params})
                        return (await recv_frame_async(sock))[0]

                    refused = await request("p1", "hello", {"version": 1, "role": "provider"})
                    self.assertEqual(refused["error"]["code"], -32003)
                    hello = await request("p2", "hello", {"version": 1, "role": "client"})
                    self.assertEqual(hello["result"]["grants"]["operations"], ["status.get"])
                    denied = await request("p3", "chat.send_text", {"text": "ignored"})
                    self.assertEqual(denied["error"]["data"]["kind"], "denied")

    async def test_provider_keeps_operator_grants_after_describe_fails(self):
        identity = {"node_id": "fixture", "ble_name": "fixture", "setup_node_id": "setup"}
        api = OperatorAPI(SimpleNamespace(providers=ProviderRegistry(),
                                          identity=SimpleNamespace(**identity)))
        call = Peer.call
        for refuse, reason in ((True, "unknown method"), (False, "provider.describe timed out")):
            with self.subTest(reason=reason), tempfile.TemporaryDirectory() as tmp:

                async def bounded_describe(peer, method, params):
                    return await call(peer, method, params, timeout=2 if refuse else 0.02)

                path = Path(tmp) / "control.sock"
                with patch.object(Peer, "call", bounded_describe):
                    async with serve_local(path, dict, api=api, operator_uid=os.getuid()), asyncio.timeout(3):
                        async with RpcClient(path, role="provider") as client:
                            describe = await client.next_notification()
                            self.assertEqual(describe["method"], "provider.describe")
                            if refuse:
                                await client.send({"jsonrpc": "2.0", "id": describe["id"],
                                                   "error": {"code": -32601, "message": "unknown method"}})
                            rejected = await client.next_notification()
                            self.assertEqual(rejected["method"], "provider.description_rejected")
                            self.assertEqual(rejected["params"], {"reason": reason})
                            self.assertEqual(await client.call("identity.get", {}), identity)

    async def test_handler_error_is_scoped_to_its_request(self):
        class API:
            methods = {"test.fail"}
            operations = {"test.fail", "status.get"}

            async def handle(self, peer, rid, method, params):
                raise ValueError("sensitive upstream text")

        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "control.sock"
            async with serve_local(path, dict, api=API(), operator_uid=os.getuid()), asyncio.timeout(2):
                with socket.socket(socket.AF_UNIX) as sock:
                    sock.setblocking(False)
                    await asyncio.get_running_loop().sock_connect(sock, str(path))
                    for rid, method, params in [
                        ("p1", "hello", {"version": 1, "role": "client"}),
                        ("p2", "test.fail", {}),
                        ("p3", "status.get", {}),
                    ]:
                        await send_frame_async(sock, {"jsonrpc": "2.0", "id": rid,
                                                      "method": method, "params": params})
                        response, _ = await recv_frame_async(sock)
                        if rid == "p2":
                            self.assertEqual(response["error"]["code"], -32603)
                            self.assertNotIn("sensitive", str(response))
                        else:
                            self.assertIn("result", response)

    async def test_packaged_commands_match_raw_on_the_same_socket(self):
        from musegadget.identity import Identity
        from musegadget.link_client import DeviceDescription

        class Host:
            service = None
            identity = Identity("02:00:00:00:aa:bb")
            providers = ProviderRegistry()

            @staticmethod
            def status():
                return {"registered": False, "state": "unpaired"}

        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "control.sock"
            host = Host()
            async with serve_local(path, host.status, api=OperatorAPI(host),
                                   operator_uid=os.getuid()), asyncio.timeout(10):
                named, = await self.cli(path, "sdk", "status")
                raw, = await self.cli(path, "rpc", "call", "status.get", "--params", "{}")
                self.assertEqual(named, host.status())
                self.assertEqual(raw["result"], named)
                identity, = await self.cli(path, "sdk", "identity")
                self.assertEqual(identity["node_id"], host.identity.node_id)
                self.assertEqual(identity["ble_name"], host.identity.ble_name)
                registered = asyncio.Event()
                registered.set()
                session = SimpleNamespace(registered=registered, muse_name="Fixture")
                device = DeviceDescription(host.identity.node_id, "Example", "1", {})
                host.service = SimpleNamespace(shell=SimpleNamespace(session=session),
                                               describe=lambda: device)
                description, = await self.cli(path, "sdk", "describe")
                self.assertEqual(description, {"device": device.register_params(), "muse_name": "Fixture"})

    async def test_media_bytes_cross_the_real_broker_and_cli_in_both_directions(self):
        class Session:
            def __init__(self):
                self.registered = asyncio.Event()
                self.registered.set()
                self.pictures = []

            async def send_image(self, data, mime_type, session_id, **options):
                self.pictures.append((data, mime_type, session_id, options["message"]))
                return {"ok": True, "status": 200, "response": {"message_id": "U1",
                        "session_id": session_id, "is_thread": True}}

            async def stream_tts(self, message_id):
                self.asserted_message = message_id
                for _ in range(5):
                    yield b"audio" * 16384

        session = Session()
        service = SimpleNamespace(shell=SimpleNamespace(session=session))
        host = SimpleNamespace(providers=ProviderRegistry(), service=service)
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "control.sock"
            pic = Path(tmp) / "input.png"
            audio = Path(tmp) / "reply.mp3"
            png = b"\x89PNG\r\n\x1a\n" + os.urandom(160000)
            pic.write_bytes(png)
            async with serve_local(path, dict, api=OperatorAPI(host), operator_uid=os.getuid()):
                async with asyncio.timeout(10):
                    sent, = await self.cli(path, "sdk", "media", "image", "--input", str(pic),
                                           "--mime", "image/png", "--session", "media-test",
                                           "--text", "sample")
                    self.assertEqual(sent["result"]["message_id"], "U1")
                    self.assertEqual(session.pictures, [(png, "image/png", "media-test", "sample")])
                    got, = await self.cli(path, "sdk", "media", "tts", "--message-id", "A1",
                                          "--output", str(audio))
                    self.assertEqual(session.asserted_message, "A1")
                    self.assertEqual(audio.read_bytes(), b"audio" * (16384 * 5))
                    self.assertEqual(got["bytes"], audio.stat().st_size)

    async def test_first_turn_ack_reply_and_interruption_across_real_cli(self):
        class Session:
            def __init__(self):
                self.sends = 0
                self.registered = asyncio.Event()
                self.registered.set()

            async def open_side_chat(self, session_id):
                return SimpleNamespace(session_id=session_id, exists=False)

            async def send_chat(self, text, session_id, **options):
                self.sends += 1
                return {"ok": True, "status": 200, "response": {"result": {
                    "session_id": session_id, "is_thread": True, "message_id": "U1"}}}

            async def subscribe_chat(self, session_id, *, opened):
                opened.set()
                await asyncio.sleep(0.02)
                if session_id == "interrupted":
                    raise ConnectionError("fixture link closed")
                for name, data in [
                    ("message.assistant", {"message_id": "A1", "display_text": "fresh value"}),
                    ("task.status", {"status": "completed"}),
                ]:
                    yield {"event": name, "session_id": session_id, "type": "event",
                           "payload": {"session_id": session_id, "reply_to_message_id": "U1", **data}}
                await asyncio.Event().wait()

        session = Session()
        service = SimpleNamespace(shell=SimpleNamespace(session=session))
        host = SimpleNamespace(providers=ProviderRegistry(), service=service)
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "control.sock"
            async with serve_local(path, dict, api=OperatorAPI(host), operator_uid=os.getuid()):
                async with asyncio.timeout(12):
                    async def send(sid, expect):
                        return await self.cli(path, "sdk", "chat", "send", "--session", sid,
                                              "--text", "read the fixture", "--wait", "--timeout",
                                              "5", expect=expect)

                    ack, reply = await send("fresh", 0)
                    self.assertEqual(ack["ack"]["session_id"], "fresh")
                    self.assertEqual(reply["reply"], "fresh value")
                    self.assertIn("A1", reply["message_ids"])
                    ack, error = await send("interrupted", 1)
                    self.assertEqual(ack["ack"]["session_id"], "interrupted")
                    self.assertEqual(error["type"], "error")
                    self.assertEqual(session.sends, 2)
