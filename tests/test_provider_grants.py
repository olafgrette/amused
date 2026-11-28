import asyncio
import json
import os
from pathlib import Path
import socket
import sys
import tempfile
import time
from types import SimpleNamespace
import unittest
from unittest.mock import AsyncMock, patch

from amused.broker import Peer, PeerWriteError, RpcError, serve_local
from amused.grants import read_provider_grants
from amused.operator_api import OperatorAPI
from amused.providers import ProviderRegistry
from amused.rpc_client import RpcClient
from amused.wire import recv_frame_async, send_frame_async


class ProviderConfigTests(unittest.TestCase):
    def setUp(self):
        self.path = Path(self.enterContext(tempfile.TemporaryDirectory())) / "providers.json"
        accounts = {"app": 23451, "alias": 23451, "other": 23452, "root": 0}
        self.enterContext(patch("amused.grants.pwd.getpwnam", side_effect=lambda name:
                                SimpleNamespace(pw_uid=accounts[name], pw_shell="/usr/sbin/nologin")))

    def test_missing_and_service_accounts(self):
        self.assertEqual(read_provider_grants(self.path), {})
        self.path.write_text(json.dumps({"providers": {"app": ["p4", "test_2"], "other": []}}))
        self.assertEqual(read_provider_grants(self.path),
                         {23451: frozenset({"p4", "test_2"}), 23452: frozenset()})

    def test_rejects_invalid_shape_or_principals_as_a_whole(self):
        for data in ('[]', '{}', '{"providers": []}', '{"providers": {}, "other": {}}',
                     '{"providers": {"app": ["p4"], "app": []}}',
                     '{"providers": {"app": ["p4"], "alias": ["p5"]}}',
                     '{"providers": {"app": ["p4"], "unknown": ["p5"]}}',
                     '{"providers": {"root": ["p4"]}}', '{"providers": {"app": "p4"}}'):
            with self.subTest(data=data):
                self.path.write_text(data)
                with self.assertRaises(ValueError):
                    read_provider_grants(self.path)
        for names in (["a.b"], ["*"], ["system"], ["file"], ["device"], ["link"],
                      [None], [["p4"]], ["p4", "p4"], ["A"]):
            with self.subTest(names=names):
                self.path.write_text(json.dumps({"providers": {"app": names}}))
                with self.assertRaisesRegex(ValueError, "namespace"):
                    read_provider_grants(self.path)

    def test_rejects_unsafe_config_without_blocking(self):
        self.path.write_text('{"providers": {}}')
        self.path.chmod(0o666)
        with self.assertRaisesRegex(ValueError, "unsafe"):
            read_provider_grants(self.path)
        self.path.chmod(0o600)
        with patch("amused.grants.os.fstat", return_value=SimpleNamespace(
                st_uid=os.geteuid() + 2, st_size=1, st_mode=self.path.stat().st_mode)):
            with self.assertRaisesRegex(ValueError, "unsafe"):
                read_provider_grants(self.path)
        self.path.write_bytes(b" " * 65537)
        with self.assertRaisesRegex(ValueError, "unsafe"):
            read_provider_grants(self.path)
        link = self.path.with_name("symlink")
        link.symlink_to(self.path)
        with self.assertRaises(OSError):
            read_provider_grants(link)
        fifo = self.path.with_name("fifo")
        os.mkfifo(fifo)
        with self.assertRaisesRegex(ValueError, "unsafe"):
            read_provider_grants(fifo)


APP = 23451
OTHER = 23452
OPERATOR = 23453
CHANGED = {"jsonrpc": "2.0", "method": "provider.commands_changed"}


class LocalProviderTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.path = Path(self.enterContext(tempfile.TemporaryDirectory())) / "control.sock"
        self.registry = ProviderRegistry()
        identity = SimpleNamespace(node_id="node", ble_name="host", setup_node_id="setup")
        self.api = OperatorAPI(SimpleNamespace(providers=self.registry, identity=identity))
        self.exec_process = asyncio.create_subprocess_exec
        self.acl = self.enterContext(patch("amused.broker.asyncio.create_subprocess_exec"))
        self.acl.return_value = SimpleNamespace(returncode=0, wait=AsyncMock(return_value=0))
        self.grants = {APP: {"p4", "test"}, OTHER: {"independent", "p4"}}
        self.replace = await self.enterAsyncContext(serve_local(
            self.path, dict, api=self.api, operator_uid=OPERATOR, provider_grants=self.grants))
        # Only replace the SO_PEERCRED lookup. All protocol traffic and
        # connection lifetimes below use separate Unix stream sockets.
        self.credentials = self.enterContext(patch("amused.broker._peer_uid"))

    async def connect(self, uid, role="provider"):
        self.credentials.return_value = uid
        return await self.enterAsyncContext(RpcClient(self.path, role=role, timeout=2))

    async def describe(self, client):
        request = await client.next_notification()
        self.assertEqual(request["method"], "provider.describe")
        return request["id"]

    async def reply(self, client, rid, *names):
        await client.send({"jsonrpc": "2.0", "id": rid, "result": {
            "commands": {name: {"description": "test"} for name in names}}})

    async def publish(self, client, *names):
        rid = await self.describe(client)
        self.registry.changed.clear()
        await self.reply(client, rid, *names)
        await asyncio.wait_for(self.registry.changed.wait(), 2)
        self.assertTrue(set(names) <= self.registry.commands().keys())

    async def rejection(self, client, reason):
        rejected = await client.next_notification()
        self.assertEqual(rejected["method"], "provider.description_rejected")
        self.assertIn(reason, rejected["params"]["reason"])

    async def test_hello_uses_credentials_and_advertises_sorted_namespaces(self):
        for uid in (APP, APP + 9):
            self.credentials.return_value = uid
            with self.subTest(uid=uid), socket.socket(socket.AF_UNIX) as sock:
                sock.setblocking(False)
                async with asyncio.timeout(2):
                    await asyncio.get_running_loop().sock_connect(sock, str(self.path))
                    await send_frame_async(sock, {"jsonrpc": "2.0", "method": "hello", "id": "p1",
                                                  "params": {"version": 1, "role": "provider",
                                                             "uid": OPERATOR, "namespaces": ["spoofed"]}})
                    hello, _ = await recv_frame_async(sock)
                if uid == APP:
                    self.assertEqual(hello["result"]["grants"],
                                     {"operations": ["status.get"], "namespaces": ["p4", "test"]})
                else:
                    self.assertEqual(hello["error"]["code"], -32003)
        client = await self.connect(APP)
        self.assertEqual(await client.call("status.get", {}), {})
        # Exercise broker authorization even when the caller ignores its hello grants.
        client.operations = self.api.operations
        with self.assertRaises(RpcError) as denied:
            await client.call("chat.send_text", {"text": "fixture"})
        self.assertEqual(denied.exception.data, {"kind": "denied"})
        source = self.path.with_name("empty")
        source.touch()
        with self.assertRaises(RpcError) as denied:
            await client.transfer({"op": "vm.upload"}, input_path=source)
        self.assertEqual(denied.exception.code, -32010)
        self.assertEqual(denied.exception.data, {"kind": "denied"})

    async def test_conflict_preserves_owner_and_unrelated_routes(self):
        owner = await self.connect(APP)
        contender = await self.connect(OTHER)
        independent = await self.connect(OTHER)
        await self.publish(owner, "p4.probe")
        await self.publish(independent, "independent.probe")
        await self.reply(contender, await self.describe(contender), "p4.probe")
        await self.rejection(contender, "already has a provider")
        self.assertEqual(await contender.call("status.get", {}), {})
        self.assertEqual(set(self.registry.commands()), {"p4.probe", "independent.probe"})
        await owner.send(CHANGED)
        stale = await self.describe(owner)
        self.assertEqual(set(self.registry.commands()), {"independent.probe"})
        await contender.send(CHANGED)
        await self.publish(contender, "p4.probe")
        await self.reply(owner, stale, "p4.probe")
        await self.rejection(owner, "already has a provider")

    async def test_changes_coalesce_and_late_describe_cannot_own_routes(self):
        client = await self.connect(APP)
        oldest = await self.describe(client)
        await client.send(CHANGED)
        second = await self.describe(client)
        for _ in range(6):
            await client.send(CHANGED)
        await client.call("status.get", {})
        with self.assertRaises(TimeoutError):
            await client.next_notification(timeout=0.02)
        await self.reply(client, second, "p4.stale")
        await self.publish(client, "p4.current")
        await self.reply(client, oldest, "p4.oldest")
        await client.call("status.get", {})
        self.assertEqual(set(self.registry.commands()), {"p4.current"})

    async def test_reload_preserves_contested_ownership_through_rediscovery(self):
        owner = await self.connect(APP)
        contender = await self.connect(OTHER)
        await self.publish(owner, "p4.probe", "test.old")
        acknowledged = self.registry.commands()
        self.replace({**self.grants, APP: {"p4", "test", "metrics"}})
        stale = await self.describe(owner)
        self.assertEqual(self.registry.commands(), acknowledged)
        await self.reply(contender, await self.describe(contender), "p4.probe")
        await self.rejection(contender, "already has a provider")
        self.replace({**self.grants, APP: {"p4"}})
        self.assertEqual(set(self.registry.commands()), {"p4.probe"})
        current = await self.describe(owner)
        await self.reply(owner, stale, "test.old")
        await owner.call("status.get", {})
        call = asyncio.create_task(self.registry.invoke("p4.probe", {}, time.monotonic() + 2, acknowledged))
        request = await owner.next_notification()
        self.assertEqual(request["method"], "provider.invoke")
        await owner.send({"jsonrpc": "2.0", "id": request["id"], "result": {"owner": True}})
        self.assertEqual(await call, {"ok": True, "payload": {"owner": True}})
        await self.reply(owner, current, "p4.probe")
        await owner.call("status.get", {})
        self.assertEqual(set(self.registry.commands()), {"p4.probe"})

    async def test_reload_withdraws_immediately_and_failed_acl_cleanup_cannot_authorize(self):
        owner = await self.connect(APP)
        independent = await self.connect(OTHER)
        await self.publish(owner, "p4.probe")
        await self.publish(independent, "independent.probe")
        self.replace(self.grants)
        self.assertEqual(set(self.registry.commands()), {"independent.probe", "p4.probe"})
        self.replace({APP: {"new"}, OTHER: self.grants[OTHER]})
        self.assertEqual(set(self.registry.commands()), {"independent.probe"})
        stale = await self.describe(owner)
        self.replace(self.grants)
        await self.publish(owner, "p4.current")
        await self.reply(owner, stale, "new.stale")
        await owner.call("status.get", {})
        self.assertEqual(set(self.registry.commands()), {"independent.probe", "p4.current"})
        self.acl.side_effect = OSError("ACL fixture")
        with self.assertLogs("amused.broker", "ERROR") as logs:
            await self.replace({OTHER: self.grants[OTHER]})
        self.assertIn("remove local socket ACL", logs.output[0])
        self.assertEqual(self.acl.call_args.args[1:3], ("-x", f"u:{APP}"))
        self.assertEqual(set(self.registry.commands()), {"independent.probe"})
        with self.assertRaises((EOFError, OSError)):
            await owner.next_notification()
        with self.assertRaises(RpcError) as refused:
            await self.connect(APP)
        self.assertEqual(refused.exception.code, -32003)
        status = await self.connect(APP, role="client")
        self.assertEqual(status.operations, {"status.get"})
        status.operations = self.api.operations
        with self.assertRaises(RpcError) as denied:
            await status.call("chat.send_text", {})
        self.assertEqual(denied.exception.data, {"kind": "denied"})
        self.acl.side_effect = None
        await self.replace({OTHER: self.grants[OTHER]})
        self.assertEqual(self.acl.call_args.args[1:3], ("-x", f"u:{APP}"))

    async def test_operator_keeps_p3_operations_without_implicit_publish(self):
        client = await self.connect(OPERATOR)
        await self.reply(client, await self.describe(client), "p4.probe")
        await self.rejection(client, "namespace denied")
        self.assertEqual((await client.call("identity.get", {}))["node_id"], "node")
        self.replace({**self.grants, OPERATOR: {"p4"}})
        await self.publish(client, "p4.probe")
        self.replace(self.grants)
        self.assertEqual(self.registry.commands(), {})
        await self.reply(client, await self.describe(client), "p4.probe")
        await self.rejection(client, "namespace denied")
        self.assertEqual((await client.call("identity.get", {}))["node_id"], "node")

    async def test_operator_status_during_acl_change_and_coalesced_reloads(self):
        status = await self.connect(OPERATOR, role="client")
        owner = await self.connect(APP)
        await self.publish(owner, "p4.probe")
        started = asyncio.get_running_loop().create_future()
        success = self.acl.return_value

        async def launch(_, option, *args):
            if option == "-x":
                process = await self.exec_process(
                    sys.executable, "-c", "import sys; sys.stdin.buffer.read(1)",
                    stdin=asyncio.subprocess.PIPE)
                started.set_result(process)
                return process
            return success

        self.acl.reset_mock()
        self.acl.side_effect = launch
        latest = {OTHER: self.grants[OTHER]}
        batch = self.replace({**latest, APP + 10: {"early"}})
        self.assertEqual(self.registry.commands(), {})
        child = await asyncio.wait_for(started, 2)
        try:
            waiting = self.replace({**latest, APP + 11: {"intermediate"}})
            waiting.cancel()
            self.replace({**latest, APP + 12: {"latest"}})
            self.assertEqual((await status.call("identity.get", {}))["node_id"], "node")
            self.assertEqual(await status.call("status.get", {}), {})
            with self.assertRaises(RpcError):
                await self.connect(APP)
            self.assertFalse(batch.done())
            self.assertEqual(self.acl.await_count, 1)
        finally:
            child.stdin.close()
        await asyncio.wait_for(batch, 2)
        self.assertEqual([call.args[1:3] for call in self.acl.await_args_list],
                         [("-x", f"u:{APP}"), ("-m", f"u:{APP + 12}:rw")])

    async def test_shutdown_reaps_pending_acl_before_releasing_socket(self):
        path = self.path.with_name("second.sock")
        started = asyncio.get_running_loop().create_future()

        async def launch(*args):
            child = await self.exec_process(sys.executable, "-c", "import time; time.sleep(60)")
            started.set_result(child)
            return child

        self.acl.side_effect = launch
        async with asyncio.timeout(3):
            async with serve_local(path, dict) as replace:
                replace({APP: {"p4"}})
                child = await started
            self.assertIsNotNone(child.returncode)
            self.assertFalse(path.exists())

    async def test_admission_reserves_provider_and_operator_capacity(self):
        with patch("amused.broker.MAX_CONNECTIONS", 4):
            for _ in range(2):
                await self.connect(APP + 7, role="client")
            with self.assertRaises((EOFError, OSError)):
                await self.connect(APP + 7, role="client")
            provider = await self.connect(APP)
            await self.publish(provider, "p4.probe")
            with self.assertRaises((EOFError, OSError)):
                await self.connect(OTHER)
            operator = await self.connect(OPERATOR, role="client")
            self.assertEqual((await operator.call("identity.get", {}))["node_id"], "node")

    async def test_identity_retry_only_rechecks_live_provisional_rejections(self):
        provisional = RpcError(-32602, "provisional budget", {"kind": "pending_identity"})
        owner = await self.connect(APP)
        spoof = await self.connect(OTHER)
        with patch.object(self.registry, "validate_registration", side_effect=provisional):
            await self.reply(owner, await self.describe(owner), "p4.probe")
            await self.rejection(owner, "provisional budget")
        await spoof.send({"jsonrpc": "2.0", "id": await self.describe(spoof),
                          "error": {"code": -32602, "message": "fixture", "data": provisional.data}})
        await self.rejection(spoof, "fixture")
        self.api.retry_descriptions()
        await self.publish(owner, "p4.probe")
        self.api.retry_descriptions()
        for client in (owner, spoof):
            with self.assertRaises(TimeoutError):
                await client.next_notification(timeout=0.02)

    async def test_describe_transport_faults_close_only_the_bad_connection(self):
        self.credentials.return_value = APP
        with self.assertNoLogs("amused.broker", "ERROR"):
            async with asyncio.timeout(2):
                with socket.socket(socket.AF_UNIX) as sock:
                    sock.setblocking(False)
                    await asyncio.get_running_loop().sock_connect(sock, str(self.path))
                    await send_frame_async(sock, {"jsonrpc": "2.0", "id": "p1", "method": "hello",
                                                  "params": {"version": 1, "role": "provider"}})
                    await recv_frame_async(sock)
                    describe, _ = await recv_frame_async(sock)
                    await send_frame_async(sock, {"jsonrpc": "2.0", "id": describe["id"], "error": "bad"})
                    with self.assertRaises(EOFError):
                        await recv_frame_async(sock)
                client = await self.connect(APP)
                with patch.object(Peer, "notify", side_effect=PeerWriteError("fixture")):
                    await self.reply(client, await self.describe(client), "denied.probe")
                    with self.assertRaises((OSError, EOFError)):
                        await client.next_notification()
                replacement = await self.connect(APP)
                await self.publish(replacement, "p4.probe")
