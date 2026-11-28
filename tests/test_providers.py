import asyncio
from copy import deepcopy
import socket
import time
import unittest
from unittest.mock import patch

from musegadget.link_client import MAX_CONTROL_MESSAGE_BYTES, encode_message

from amused.broker import Peer, RpcError
from amused.providers import ProviderRegistry
from amused.wire import recv_frame_async, send_frame_async


NAME = "p4.probe"
SPEC = {"description": "Probe", "required": {"text": {"description": "Text", "type": "string"}},
        "optional": {}}


class ProviderTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.registry = ProviderRegistry()
        self.peer, self.socket = self.provider("p4")

    def provider(self, *namespaces):
        local, remote = socket.socketpair()
        for sock in (local, remote):
            self.enterContext(sock)
            sock.setblocking(False)
        peer = Peer(local, dict, True)
        peer.role = "provider"
        peer.namespaces = frozenset(namespaces)
        return peer, remote

    def publish(self, peer=None, commands=None):
        self.registry.replace(peer or self.peer, {"commands": {NAME: SPEC} if commands is None else commands})
        return self.registry.commands()

    def invoke(self, acknowledged, *, budget=3):
        return asyncio.create_task(self.registry.invoke(
            NAME, {"text": "test"}, time.monotonic() + budget, acknowledged))

    async def request(self, sock):
        async with asyncio.timeout(1):
            msg, fd = await recv_frame_async(sock)
        self.assertIsNone(fd)
        self.assertEqual(msg["method"], "provider.invoke")
        self.assertEqual(msg["params"]["command"], NAME)
        self.assertEqual(msg["params"]["args"], {"text": "test"})
        return msg

    async def reply(self, peer, sock, req, **fields):
        async with asyncio.timeout(1):
            await asyncio.gather(peer.read_one(),
                                 send_frame_async(sock, {"jsonrpc": "2.0", "id": req["id"], **fields}))

    def test_changes_and_snapshots(self):
        changed = self.registry.changed
        self.assertFalse(changed.is_set())
        self.publish(commands={})
        self.assertFalse(changed.is_set())
        spec = deepcopy(SPEC)
        del spec["optional"]
        snapshot = self.publish(commands={NAME: spec})
        self.assertEqual(snapshot, {NAME: SPEC})
        self.assertTrue(changed.is_set())
        changed.clear()
        self.publish()
        self.assertFalse(changed.is_set())
        snapshot[NAME]["required"]["text"]["type"] = "number"
        spec["required"]["text"]["type"] = "array"
        self.assertEqual(self.registry.commands(), {NAME: SPEC})
        self.registry.withdraw(self.peer)
        self.assertTrue(changed.is_set())
        self.assertEqual(self.registry.commands(), {})
        changed.clear()
        self.registry.withdraw(self.peer)
        self.assertFalse(changed.is_set())

    def test_invalid_replacement_withdraws_only_its_peer(self):
        other, _ = self.provider("app")
        self.publish(other, {"app.keep": SPEC})
        param = SPEC["required"]["text"]
        for bad in (
            None, [], {}, {"commands": []}, {"commands": {}, "revision": 1},
            {"commands": {"probe": SPEC}}, {"commands": {"p4.bad-name": SPEC}},
            {"commands": {"p4." + "x" * 62: SPEC}}, {"commands": {NAME: None}},
            {"commands": {NAME: {"description": " "}}}, {"commands": {NAME: {**SPEC, "exec": []}}},
            {"commands": {NAME: {**SPEC, "required": []}}},
            {"commands": {NAME: {**SPEC, "required": {"text": {**param, "type": []}}}}},
            {"commands": {NAME: {**SPEC, "required": {"text": {**param, "type": "date"}}}}},
            {"commands": {NAME: {**SPEC, "optional": {"text": param}}}},
            {"commands": {NAME: {**SPEC, "optional": {"q": {"type": "number"}}}}},
            {"commands": {NAME: {**SPEC, "timeout_ms": True}}},
            {"commands": {NAME: {**SPEC, "timeout_ms": 0}}},
        ):
            with self.subTest(bad=bad):
                self.publish()
                self.registry.changed.clear()
                with self.assertRaises(RpcError) as caught:
                    self.registry.replace(self.peer, bad)
                self.assertEqual(caught.exception.data["kind"], "invalid_description")
                self.assertTrue(self.registry.changed.is_set())
                self.assertEqual(self.registry.commands(), {"app.keep": SPEC})

    def test_namespace_grants_and_conflicts(self):
        owner, _ = self.provider("p4", "system", "file", "device", "link", "device_tools")
        self.publish(owner)
        self.registry.changed.clear()
        with self.assertRaises(RpcError) as caught:
            self.publish(commands={"p4.another": SPEC, NAME: SPEC})
        self.assertEqual(caught.exception.data["kind"], "conflict")
        self.assertFalse(self.registry.changed.is_set())
        self.publish(commands={"p4.another": SPEC})
        with self.assertRaisesRegex(RpcError, "already has a provider"):
            self.publish(commands={"p4.another": SPEC, NAME: SPEC})
        self.assertEqual(self.registry.commands(), {NAME: SPEC})
        for forbidden in ("system.run", "system.other", "file.x", "device.x", "link.x", "p4extra.other"):
            with self.subTest(forbidden=forbidden), self.assertRaises(RpcError) as denied:
                self.publish(owner, {forbidden: SPEC})
            self.assertEqual(denied.exception.data["kind"], "denied")
        self.publish(owner, {"device_tools.x": SPEC})
        self.registry.withdraw(owner)
        self.publish(commands={NAME: SPEC, "p4.multi.part": SPEC})
        self.peer.closed = True
        with self.assertRaisesRegex(RpcError, "disconnected"):
            self.publish()
        self.assertEqual(self.registry.commands(), {})

    async def test_grant_changes_retain_claims_and_queued_calls_for_authorized_routes(self):
        other, _ = self.provider("metrics")
        self.publish(other, {"metrics.other": SPEC})
        self.peer.namespaces = frozenset({"p4", "metrics"})
        acknowledged = self.publish(commands={NAME: SPEC, "metrics.old": SPEC})
        async with self.peer.write_lock:
            kept = self.invoke(acknowledged)
            revoked = asyncio.create_task(self.registry.invoke(
                "metrics.old", {}, time.monotonic() + 3, acknowledged))
            await asyncio.sleep(0)
            self.registry.changed.clear()
            self.peer.namespaces |= {"new"}
            self.registry.retain_authorized(self.peer)
            self.assertFalse(self.registry.changed.is_set())
            competitor, _ = self.provider("p4")
            with self.assertRaisesRegex(RpcError, "already has a provider"):
                self.publish(competitor)
            self.peer.namespaces -= {"metrics"}
            self.registry.retain_authorized(self.peer)
            self.assertEqual(self.registry.commands(), {NAME: SPEC, "metrics.other": SPEC})
            self.assertTrue(self.registry.changed.is_set())
            self.registry.changed.clear()
            self.registry.retain_authorized(self.peer)
            self.assertFalse(self.registry.changed.is_set())
        req = await self.request(self.socket)
        await self.reply(self.peer, self.socket, req, result={"owner": "original"})
        self.assertEqual((await kept)["payload"], {"owner": "original"})
        self.assertIn("unavailable", (await revoked)["error"])
        self.assertEqual(self.peer.core_number, 1)
        self.assertEqual(competitor.core_number, 0)

    def test_registration_budget_includes_all_routes_shell_and_encoding(self):
        near_limit = {"description": "x" * (MAX_CONTROL_MESSAGE_BYTES - 500)}
        escaped = {"description": "🐈" * (MAX_CONTROL_MESSAGE_BYTES // 12)}
        for spec in (near_limit, escaped):
            with self.assertRaisesRegex(RpcError, "registration budget"):
                self.publish(commands={NAME: spec})
        other, _ = self.provider("app")
        self.publish(other, {"app.keep": SPEC})
        self.publish()

        def reject(commands):
            self.assertEqual(set(commands), {"app.keep", "p4.new"})
            raise ValueError("too large " * 10_000)

        self.registry.validate_registration = reject
        with self.assertRaisesRegex(RpcError, "too large") as caught:
            self.publish(commands={"p4.new": SPEC})
        self.assertLessEqual(len(str(caught.exception)), 512)
        self.assertEqual(self.registry.commands(), {"app.keep": SPEC})

    async def test_compatible_reconnect_and_incompatible_acknowledgement(self):
        acknowledged = self.publish()
        self.registry.withdraw(self.peer)
        self.assertIn("unavailable", (await self.invoke(acknowledged))["error"])
        other, sock = self.provider("p4")
        self.publish(other, {NAME: {**SPEC, "description": "Different contract"}})
        self.assertIn("unavailable", (await self.invoke(acknowledged))["error"])
        self.publish(other)
        call = self.invoke(acknowledged)
        req = await self.request(sock)
        await self.reply(other, sock, req, result={"receipt": [1, False]})
        self.assertEqual(await call, {"ok": True, "payload": {"receipt": [1, False]}})
        self.assertEqual(self.peer.core_number, 0)
        self.assertEqual(other.core_number, 1)

    async def test_writer_admission_rechecks_withdrawal_regrant_and_session_loss(self):
        successor, _ = self.provider("p4")
        for change in ("disconnect", "regrant", "session", "replace", "grant removal", "new owner"):
            with self.subTest(change=change):
                acknowledged = self.publish()
                async with self.peer.write_lock:
                    call = self.invoke(acknowledged)
                    await asyncio.sleep(0)
                    self.assertFalse(call.done())
                    if change == "disconnect":
                        self.peer.closed = True
                    elif change == "regrant":
                        self.registry.withdraw(self.peer)
                        self.publish()
                    elif change == "session":
                        acknowledged.clear()
                    elif change == "replace":
                        self.publish(commands={NAME: {**SPEC, "description": "New"}})
                    elif change == "grant removal":
                        self.peer.namespaces = frozenset()
                    else:
                        self.registry.withdraw(self.peer)
                        self.publish(successor)
                self.assertIn("unavailable", (await call)["error"])
                self.assertEqual(self.peer.core_number, 0)
                self.assertEqual(successor.core_number, 0)
                self.peer.closed = False
                self.peer.namespaces = frozenset({"p4"})

    async def test_deadline_includes_writer_wait_and_declared_timeout(self):
        acknowledged = self.publish(commands={NAME: {**SPEC, "timeout_ms": 1000}})
        with patch("amused.providers.time") as clock:
            clock.monotonic.return_value = 10.0
            async with self.peer.write_lock:
                call = asyncio.create_task(self.registry.invoke(NAME, {"text": "test"}, 20.0, acknowledged))
                await asyncio.sleep(0)
                clock.monotonic.return_value = 10.25
            request = await self.request(self.socket)
            self.assertEqual(request["params"]["timeout_ms"], 750)
            await self.reply(self.peer, self.socket, request, result={})
            self.assertTrue((await call)["ok"])

    async def test_expiry_before_and_after_send(self):
        acknowledged = self.publish()
        async with self.peer.write_lock:
            self.assertIn("unavailable", (await self.invoke(acknowledged, budget=0.02))["error"])
        self.assertEqual(self.peer.core_number, 0)
        call = self.invoke(acknowledged, budget=0.05)
        req = await self.request(self.socket)
        self.assertIn("outcome_unknown", (await call)["error"])
        await self.reply(self.peer, self.socket, req, result={"late": True})
        self.assertEqual(self.peer.core_number, 1)

    async def test_sent_call_stays_with_original_peer_on_disconnect_or_replacement(self):
        for disconnect in (False, True):
            with self.subTest(disconnect=disconnect):
                first, sock = self.provider("p4")
                acknowledged = self.publish(first)
                call = self.invoke(acknowledged)
                req = await self.request(sock)
                self.registry.withdraw(first)
                successor, _ = self.provider("p4")
                self.publish(successor)
                if disconnect:
                    first.disconnected()
                    self.assertIn("outcome_unknown", (await call)["error"])
                else:
                    await self.reply(first, sock, req, result={"owner": "first"})
                    self.assertEqual((await call)["payload"], {"owner": "first"})
                self.assertEqual((first.core_number, successor.core_number), (1, 0))
                self.registry.withdraw(successor)

    async def test_bounded_sdk_results_and_errors(self):
        acknowledged = self.publish()
        for fields, expected in (
            ({"result": []}, "non-object"),
            ({"result": {"emoji": "🐈" * (MAX_CONTROL_MESSAGE_BYTES // 12)}}, "exceeds"),
            ({"error": {"code": 18, "message": "rejected " * 5000}}, "rejected"),
        ):
            with self.subTest(expected=expected):
                call = self.invoke(acknowledged)
                req = await self.request(self.socket)
                await self.reply(self.peer, self.socket, req, **fields)
                result = await call
                self.assertFalse(result["ok"])
                self.assertIn(expected, result["error"])
                self.assertLessEqual(len(result["error"]), 512)
                self.assertLess(len(encode_message(result)), MAX_CONTROL_MESSAGE_BYTES)

    async def test_sdk_callback_error_classes_are_bounded_and_never_replayed(self):
        acknowledged = self.publish()
        with patch("amused.broker.MAX_PENDING_CALLS", 0):
            result = await self.invoke(acknowledged)
        self.assertTrue(result["error"].startswith("unavailable: busy:"))
        self.assertEqual(self.peer.core_number, 0)

        message = "provider callback failed"
        for index, (code, kind, expected) in enumerate((
            (-32000, "busy", "unavailable: busy: " + message),
            (-32603, "panic", "outcome_unknown: panic: " + message),
            (-32603, "too_large", "outcome_unknown: too_large: " + message),
            (-32603, "unavailable", message),
            (-32000, "panic", message),
            (-32603, ["busy"], message),
        ), start=1):
            with self.subTest(code=code, kind=kind):
                call = self.invoke(acknowledged)
                req = await self.request(self.socket)
                await self.reply(self.peer, self.socket, req, error={
                    "code": code, "message": message + "x" * 700,
                    "data": {"kind": kind, "detail": "private provider detail"},
                })
                result = await call
                self.assertEqual(result, {"ok": False, "error": (expected + "x" * 700)[:512]})
                self.assertEqual(self.peer.core_number, index)
