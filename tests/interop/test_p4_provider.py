import asyncio
from contextlib import redirect_stdout
import io
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile
import time
from types import SimpleNamespace
import unittest
import uuid
from unittest.mock import Mock, patch

from amused.broker import RpcError, serve_local
from amused.operator_api import OperatorAPI
from amused.providers import ProviderRegistry


ROOT = Path(__file__).resolve().parents[2]
ACCEPTANCE = ROOT / "tests/acceptance"
sys.path.insert(0, str(ACCEPTANCE))
import p4_provider


class FixtureSession:
    def __init__(self, providers, format_reply=json.dumps):
        self.registered = asyncio.Event()
        self.registered.set()
        self.providers = providers
        self.catalog = {}
        self.prompt = None
        self.result = None
        self.format_reply = format_reply

    async def open_side_chat(self, session_id):
        return SimpleNamespace(session_id=session_id, exists=self.prompt is not None)

    async def send_chat(self, text, session_id, **options):
        if self.prompt is not None:
            raise AssertionError("second chat send")
        self.prompt = text
        match = re.search(r'argument challenge="([0-9a-f]{32})"', text)
        result = await self.providers.invoke("p4.probe", {"challenge": match[1]},
                                             time.monotonic() + 5, self.catalog)
        self.result = result["payload"]
        return {"status": 200, "ok": True, "response": {"result": {
            "message_id": "U1", "session_id": session_id, "is_thread": True,
        }}}

    async def subscribe_chat(self, session_id, *, opened):
        opened.set()
        for name, data in (
            ("message.user", {"message_id": "U1"}),
            ("message.assistant", {"message_id": "A1", "display_text": self.format_reply(self.result)}),
            ("task.status", {"status": "completed"}),
        ):
            yield {"event": name, "type": "event", "session_id": session_id,
                   "payload": {"session_id": session_id, "reply_to_message_id": "U1", **data}}
        await asyncio.Future()


class ProviderTests(unittest.IsolatedAsyncioTestCase):
    @classmethod
    def setUpClass(cls):
        crate = Path(os.environ.get("AMUSED_SDK_RS_DIR", ROOT.parent / "amused-sdk-rs")).resolve()
        target = Path(os.environ.get("CARGO_TARGET_DIR", crate / "target")).resolve()
        subprocess.run(["cargo", "build", "--locked", "--offline", "--example", "p4_provider",
                        "--target-dir", target], cwd=crate, check=True)
        cls.provider = target / "debug/examples/p4_provider"

    async def test_live_harness_on_private_socket(self):
        await self.check_harness(json.dumps)

    async def test_json_escaped_receipt_matches_the_provider_value(self):
        def escaped_reply(result):
            receipt = result["receipt"]
            escaped = receipt[:-1] + "\\u%04x" % ord(receipt[-1])
            return json.dumps(result).replace(receipt, escaped)

        await self.check_harness(escaped_reply)

    async def test_malformed_assistant_json_keeps_ack_and_fails_verdict(self):
        # A permissive decoder silently discards the first receipt in each case.
        for prefix, reason in (('{"receipt":NaN,', "invalid JSON number"),
                               ('{"receipt":"wrong",', "duplicate JSON member")):
            with self.subTest(reason=reason):
                await self.check_harness(lambda result: prefix + json.dumps(result)[1:], reason)

    async def check_harness(self, format_reply, failure=None):
        providers = ProviderRegistry()
        session = FixtureSession(providers, format_reply)
        shell = SimpleNamespace(session=session)
        host = SimpleNamespace(providers=providers, service=SimpleNamespace(shell=shell))
        api = OperatorAPI(host)
        observed = []

        def status():
            # Simulate the paired upstream acknowledging each observed description.
            session.catalog = providers.commands()
            names = ["system.run", *session.catalog]
            observed.append(names.copy())
            return {"registered": True, "node_id": "fixture", "catalog": {
                "local": names, "acknowledged": names, "synchronized": True,
            }}

        with tempfile.TemporaryDirectory() as tmp:
            sock = Path(tmp) / "control.sock"
            async with serve_local(sock, status, api=api, operator_uid=os.getuid(),
                                   provider_grants={os.getuid(): {"p4"}}, on_provider=api.inspect_provider):
                proc = await asyncio.to_thread(subprocess.run, [
                    sys.executable, ACCEPTANCE / "p4_provider.py", "--live",
                    "--cli", Path(sys.executable).with_name("amused"), "--node-id", "fixture",
                    "--provider", self.provider, "--timeout", "5",
                ], env={**os.environ, "AMUSED_SOCKET": str(sock)}, capture_output=True, timeout=30)
            self.assertEqual(proc.returncode, int(failure is not None), (proc.stdout, proc.stderr))
            verdict = json.loads(proc.stdout)
            self.assertIs(verdict["ok"], failure is None)
            self.assertEqual(verdict.get("reason"), failure)
            self.assertNotIn("cleanup_errors", verdict)
            self.assertEqual(verdict["message_id"], "U1")
            self.assertEqual(str(uuid.UUID(verdict["session"])), verdict["session"])
            self.assertIn("On gadget fixture, call p4.probe exactly once", session.prompt)
            self.assertNotIn(session.result["receipt"], session.prompt)
            self.assertNotIn(session.result["receipt"], proc.stdout.decode())
            self.assertIn(["system.run", "p4.probe"], observed)
            self.assertEqual(observed[-1], ["system.run"])

    async def test_typed_failures_and_fresh_receipts_over_socket(self):
        peer_ready = asyncio.get_running_loop().create_future()

        async def connect(peer):
            peer_ready.set_result(peer)
            await asyncio.Future()

        with tempfile.TemporaryDirectory() as tmp:
            sock = Path(tmp) / "control.sock"
            async with serve_local(sock, dict, provider_grants={os.getuid(): {"p4"}}, on_provider=connect):
                proc = await asyncio.create_subprocess_exec(
                    self.provider, sock, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
                try:
                    async with asyncio.timeout(5):
                        peer = await peer_ready
                        desc = await peer.call("provider.describe", {})
                        self.assertEqual(set(desc["commands"]), {"p4.probe"})
                        spec = desc["commands"]["p4.probe"]
                        self.assertEqual(set(spec["required"]), {"challenge"})
                        self.assertEqual(spec["required"]["challenge"]["type"], "string")
                        self.assertEqual(spec["optional"], {})
                        for args in ({}, {"challenge": 1}, {"challenge": "ok", "extra": False}):
                            with self.assertRaises(RpcError) as error:
                                await peer.call("provider.invoke", {
                                    "command": "p4.probe", "args": args, "timeout_ms": 500,
                                })
                            self.assertEqual(error.exception.code, -32602)
                        results = [await peer.call("provider.invoke", {
                            "command": "p4.probe", "args": {"challenge": "ok"}, "timeout_ms": 500,
                        }) for _ in range(2)]
                finally:
                    proc.terminate()
                    stdout, _ = await asyncio.wait_for(proc.communicate(), 5)
        self.assertNotEqual(results[0]["receipt"], results[1]["receipt"])
        events = [json.loads(line) for line in stdout.splitlines()]
        self.assertEqual(len([e for e in events if "request" in e]), 5)
        self.assertEqual([e["result"] for e in events if "result" in e], results)


class GuardTests(unittest.TestCase):
    def test_interrupted_ack_and_withdrawal_timeout_preserve_both_failures(self):
        secret = "private-receipt-" * 200
        session = str(uuid.uuid4())
        ack = {"type": "ack", "ack": {"result": {
            "message_id": "U1", "session_id": session, "is_thread": True}}}
        error = {"type": "error", "error": "interrupted", "detail": secret}
        lookup = {"type": "lookup", "session_id": session, "main": False, "exists": False}
        witness = Mock(returncode=0)
        witness.poll.return_value = None
        base = {"system.run"}

        def run_cli(command, *, stdout, **kwargs):
            self.assertEqual(command[1:6], ["sdk", "chat", "send", "--session", session])
            stdout.write((json.dumps(ack) + "\n" + json.dumps(error) + "\n").encode())
            return subprocess.CompletedProcess(command, 130)

        def wait_catalog(cli, node, timeout, provider=None):
            if provider is None:
                witness.stdin.close.assert_called_once_with()
                witness.wait.assert_called_once_with(timeout=3)
                raise TimeoutError(secret)

        with (
            patch.object(p4_provider.uuid, "uuid4", return_value=session),
            patch.object(p4_provider, "catalog", return_value=(True, base, base)),
            patch.object(p4_provider, "sdk", return_value=lookup),
            patch.object(p4_provider, "wait_catalog", side_effect=wait_catalog) as wait,
            patch.object(subprocess, "Popen", return_value=witness) as start,
            patch.object(subprocess, "run", side_effect=run_cli) as send,
            redirect_stdout(io.StringIO()) as output,
        ):
            code = p4_provider.main(["--live", "--node-id", "fixture", "--provider", "witness"])
        start.assert_called_once()
        send.assert_called_once()
        self.assertEqual(wait.call_count, 2)
        self.assertEqual(code, 1)
        self.assertEqual(json.loads(output.getvalue()), {
            "type": "verdict", "source": "live", "session": session, "ok": False,
            "message_id": "U1", "reason": "chat send failed (130, interrupted)",
            "cleanup_errors": {"withdrawal": "timeout"},
        })

    def test_partial_cli_output_survives_hard_timeout(self):
        ack = {"type": "ack", "ack": {"message_id": "U1", "session_id": "S1", "is_thread": True}}

        def timeout(command, *, stdout, **kwargs):
            stdout.write(json.dumps(ack).encode() + b"\n")
            raise subprocess.TimeoutExpired(command, 1)

        verdict = {}
        records = []
        with patch.object(subprocess, "run", side_effect=timeout) as send:
            with p4_provider.capture_failure(verdict, "reason"):
                p4_provider.send_turn("amused", "S1", "private", 1, records)
        send.assert_called_once()
        self.assertEqual(verdict, {"reason": "timeout"})
        self.assertEqual(p4_provider.acknowledged_id(records, "S1", "challenge", []), "U1")

    def test_ack_id_excludes_wrong_destination_and_private_or_unbounded_data(self):
        challenge, receipt = "a1" * 16, "b2" * 16
        trace = [{"request": {}}, {"result": {"receipt": receipt}}]
        for mid, sid, thread in (
            ("U1", "wrong", True), ("U1", "S1", False), ("U" * 1024, "S1", True),
            ("U\n1", "S1", True), ("U" + challenge, "S1", True), ("U" + receipt, "S1", True),
        ):
            records = [{"type": "ack", "ack": {"message_id": mid, "session_id": sid, "is_thread": thread}}]
            with self.subTest(mid=mid, sid=sid, thread=thread):
                self.assertIsNone(p4_provider.acknowledged_id(records, "S1", challenge, trace))

    def test_requires_live_opt_in_before_inspecting_gadget(self):
        with patch.object(p4_provider, "run") as run:
            with patch("sys.stderr"), self.assertRaises(SystemExit) as error:
                p4_provider.main(["--node-id", "fixture", "--provider", "p4_provider"])
        self.assertEqual(error.exception.code, 2)
        run.assert_not_called()

    def test_existing_chat_blocks_provider_launch(self):
        args = SimpleNamespace(cli="amused", node_id="fixture", timeout=1)
        baseline = {"system.run"}
        lookup = {"type": "lookup", "main": False, "session_id": "S1", "exists": True}
        with patch.object(p4_provider, "catalog", return_value=(True, baseline, baseline)):
            with patch.object(p4_provider, "sdk", return_value=lookup):
                with self.assertRaisesRegex(ValueError, "not fresh"):
                    p4_provider.run(args, {"session": "S1"})

    def test_waits_for_registered_acknowledgement_on_both_transitions(self):
        base = {"system.run"}
        published = base | {"p4.probe"}
        provider = SimpleNamespace(poll=lambda: None)
        for proc, snapshots in (
            (provider, [(True, published, base), (True, published, published)]),
            (None, [(True, base, published), (False, base, set()), (True, base, base)]),
        ):
            with self.subTest(proc=proc), patch.object(p4_provider, "catalog", side_effect=snapshots) as catalog:
                with patch.object(p4_provider.time, "sleep"):
                    p4_provider.wait_catalog("amused", "fixture", 1, proc)
                self.assertEqual(catalog.call_count, len(snapshots))

    def test_unclean_or_claimed_catalog_blocks_start(self):
        args = SimpleNamespace(cli="amused", node_id="fixture", timeout=1)
        for synchronized, local, ack in (
            (False, ["system.run"], ["system.run"]),
            (True, ["system.run", "p4.probe"], ["system.run"]),
            (True, ["system.run", "p4.probe"], ["system.run", "p4.probe"]),
        ):
            with self.subTest(ack=ack), patch.object(p4_provider, "sdk", return_value={
                    "node_id": "fixture", "registered": True,
                    "catalog": {"local": local, "acknowledged": ack, "synchronized": synchronized}}) as sdk:
                with self.assertRaises(ValueError):
                    p4_provider.run(args, {"session": "S1"})
                sdk.assert_called_once_with("amused", "status", timeout=1)

    def test_rejects_repeated_invocations_and_uncorrelated_or_changed_replies(self):
        receipt = "abc1" * 8
        result = {"challenge": "X", "receipt": receipt}
        events = [{"request": {"command": "p4.probe", "args": {"challenge": "X"}}},
                  {"result": result}]
        ack = {"type": "ack", "ack": {"message_id": "U1", "session_id": "S1", "is_thread": True}}
        reply = {"type": "reply", "reply": json.dumps(result), "message_ids": ["A1"]}
        for trace, session, answer in (
            (events * 2, "S1", reply),
            (events, "other", reply),
            (events, "S1", {**reply, "reply": json.dumps({**result, "challenge": "Y"})}),
            (events, "S1", {**reply, "reply": json.dumps({**result, "receipt": "invented"})}),
        ):
            with self.subTest(session=session, answer=answer), self.assertRaises(ValueError):
                p4_provider.verify(trace, [ack, answer], "X", session)


if __name__ == "__main__":
    unittest.main()
