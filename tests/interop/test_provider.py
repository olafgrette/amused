import array
import asyncio
import json
import os
from pathlib import Path
import socket
import struct
import subprocess
import tempfile
import time
import unittest
from unittest.mock import patch

from musegadget import config, identity, muse_api, tls
from musegadget.link_client import LinkSession, Outcome
from amused.broker import RpcError, serve_local
from amused.host import Host
from amused.operator_api import OperatorAPI
from amused.wire import recv_frame_async, send_frame_async


CORE_ROOT = Path(__file__).resolve().parents[2]
CRATE = Path(os.environ.get("AMUSED_SDK_RS_DIR", CORE_ROOT.parent / "amused-sdk-rs")).resolve()


class RustProviderTests(unittest.IsolatedAsyncioTestCase):
    @classmethod
    def setUpClass(cls):
        if not (CRATE / "Cargo.toml").is_file():
            raise FileNotFoundError(
                f"Rust SDK checkout missing at {CRATE}. Check out amused-sdk-rs next to amused "
                "or set AMUSED_SDK_RS_DIR to its directory."
            )
        target = Path(os.environ.get("CARGO_TARGET_DIR", CRATE / "target")).resolve()
        subprocess.run(
            ["cargo", "build", "--locked", "--example", "interop_provider", "--target-dir", target],
            cwd=CRATE, check=True,
        )
        cls.example = target / "debug/examples/interop_provider"

    async def launch(self, path, mode):
        proc = await asyncio.create_subprocess_exec(
            str(self.example), str(path), mode, stdout=subprocess.PIPE, stderr=subprocess.PIPE
        )
        async def stop():
            if proc.returncode is None:
                proc.kill()
                await proc.wait()
        self.addAsyncCleanup(stop)
        return proc

    async def test_sdk_registration_and_invoke_reach_the_live_rust_provider(self):
        """Only the upstream network is replaced. Exercise the pinned SDK callback thread."""
        root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.enterContext(patch.dict(os.environ, {config.STATE_DIR_ENV: str(root),
                                                  config.SDK_TOKEN_ENV: ""}))
        ident = identity.load_or_create(root)
        config.save_json(config.PAIRING_FILE, {"node_id": ident.node_id, "access_token": "fixture",
                         "refresh_token": "fixture", "access_token_saved_at": int(time.time())})
        host = Host(root)
        api = OperatorAPI(host)
        sessions = asyncio.Queue()
        results = asyncio.Queue()

        async def run_link(session, stop):
            sessions.put_nowait(session)
            await stop.wait()
            return Outcome.STOPPED

        async def capture(session, message):
            results.put_nowait(message)

        self.enterContext(patch.object(LinkSession, "run", run_link))
        self.enterContext(patch.object(LinkSession, "send", capture))
        self.enterContext(patch.object(LinkSession, "_read_muse_name"))
        self.enterContext(patch.object(tls, "client_context"))
        vm = {"vm_id": "test", "vm_name": "test", "vm_auth_token": "fixture", "is_default": True}
        self.enterContext(patch.object(muse_api, "fetch_vms_with_status", return_value=([vm], 200)))
        path = root / "control.sock"
        async with asyncio.timeout(10), serve_local(
            path, host.status, api=api, on_provider=api.inspect_provider,
            provider_grants={os.getuid(): frozenset({"test"})},
        ):
            await self.launch(path, "rpc")
            while "test.echo" not in host.status()["catalog"]["local"]:
                await asyncio.sleep(0.01)
            task = asyncio.create_task(host.run())
            try:
                session = await sessions.get()
                sent = session._device.register_message("registration")
                self.assertIn("test.echo", sent["params"]["commands_v2"])
                invoke = {"method": "link.invoke", "id": "before", "command": "test.echo",
                          "params": {"marker": "trace"}, "timeout_ms": 5000}
                session._handle(invoke)
                self.assertFalse((await results.get())["ok"])
                session._register_id = sent["id"]
                session._handle({"id": sent["id"], "ok": True})
                while "test.echo" not in host.status()["catalog"]["acknowledged"]:
                    await asyncio.sleep(0.01)
                session._handle({**invoke, "id": "after"})
                result = await results.get()
                self.assertEqual((result["method"], result["id"], result["ok"]),
                                 ("link.result", "after", True))
                self.assertEqual(result["payload"]["marker"], "trace")
                self.assertIn("test.echo", result["payload"]["status"]["catalog"]["acknowledged"])
                self.assertLessEqual(result["payload"]["timeout_ms"], 5000)
            finally:
                host.stop()
                await task

    async def test_rust_provider_uses_broker_during_invoke(self):
        before = len(os.listdir("/proc/self/fd"))
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "control.sock"
            exchange = asyncio.get_running_loop().create_future()

            async def exercise(peer):
                try:
                    desc = await peer.call("provider.describe", {})
                    self.assertEqual(desc, {"commands": {"test.echo": {
                        "description": "Phase 2 interop echo command",
                        "required": {"marker": {
                            "type": "string",
                            "description": "Nonempty marker echoed by test.echo",
                        }},
                        "optional": {},
                    }}})
                    with self.assertRaises(RpcError) as legacy:
                        await peer.call("provider.invoke", {
                            "command": "test.echo", "params": {}, "remaining_ms": 5000,
                        })
                    self.assertEqual(legacy.exception.code, -32602)
                    self.assertEqual(str(legacy.exception),
                                     "provider.invoke requires object 'args'")
                    result = await peer.call("provider.invoke", {
                        "command": "test.echo",
                        "args": {"marker": "interop-marker"},
                        "timeout_ms": 5000,
                    })
                    self.assertEqual(result, {
                        "status": {"state": "unpaired"},
                        "args": {"marker": "interop-marker"},
                        "marker": "interop-marker",
                        "timeout_ms": 5000,
                    })
                except Exception as exc:
                    exchange.set_exception(exc)
                else:
                    exchange.set_result(None)

            async with serve_local(path, lambda: {"state": "unpaired"},
                                   provider_uids={os.getuid()}, on_provider=exercise):
                proc = await self.launch(path, "rpc")
                await asyncio.wait_for(exchange, 10)
                _, stderr = await asyncio.wait_for(proc.communicate(), 10)
                self.assertEqual(proc.returncode, 0, stderr.decode())
        self.assertEqual(len(os.listdir("/proc/self/fd")), before)

    async def test_out_of_order_pipes_and_invalid_rights(self):
        expected_errors = {
            "extra": (
                r"^p[23] open failed: wire protocol error: "
                r"too many file descriptors \(2\) received on byte 0$"
            ),
            "missing": (
                r"^p[23] open failed: wire protocol error: "
                r"missing file descriptor on transfer\.open success response for p3$"
            ),
            "wrong-direction": (
                r"^p[23] open failed: wire protocol error: "
                r"received pipe access mode \(\d+\) does not match expected Read$"
            ),
            "opath": (
                r"^p[23] open failed: wire protocol error: "
                r"received descriptor is not a pipe \(FIFO\)$"
            ),
            "ended-before-open": (
                r"^p[23] open failed: wire protocol error: "
                r"transfer\.open response metadata mismatch: "
                r"terminal event before open reply for p3$"
            ),
            "bad-ended-result": (
                r"^invalid transfer\.ended params: "
            ),
        }
        for case in ("fds", "fragmented", *expected_errors):
            mode = "fds" if case in ("fds", "fragmented") else "malformed"
            with self.subTest(case=case), tempfile.TemporaryDirectory() as tmp:
                before = len(os.listdir("/proc/self/fd"))
                path = Path(tmp) / "fixture.sock"
                with socket.socket(socket.AF_UNIX) as server:
                    server.bind(str(path))
                    server.listen()
                    server.setblocking(False)
                    proc = await self.launch(path, mode)
                    async with asyncio.timeout(10):
                        sock, _ = await asyncio.get_running_loop().sock_accept(server)
                        with sock:
                            await self._file_exchange(sock, case, Path(tmp))
                        _, stderr = await proc.communicate()
                if case in ("fds", "fragmented"):
                    self.assertEqual(proc.returncode, 0, stderr.decode())
                else:
                    self.assertEqual(proc.returncode, 1)
                    # A Rust FD leak also exits 1 and includes the original
                    # error in its diagnostic. Require the anchored direct error.
                    self.assertRegex(stderr.decode().strip(), expected_errors[case])
                self.assertEqual(len(os.listdir("/proc/self/fd")), before)

    async def test_provider_requires_negotiated_role_and_grants(self):
        for result, reason in (
            ({"version": 1, "grants": {"operations": []}}, "missing hello role"),
            ({"version": 1, "role": "provider"}, "hello grants must be an object"),
            ({"version": 1, "role": "client", "grants": {"operations": []}},
             "unexpected hello role"),
        ):
            with self.subTest(reason=reason), tempfile.TemporaryDirectory() as tmp:
                before = len(os.listdir("/proc/self/fd"))
                path = Path(tmp) / "fixture.sock"
                with socket.socket(socket.AF_UNIX) as server:
                    server.bind(str(path))
                    server.listen()
                    server.setblocking(False)
                    proc = await self.launch(path, "rpc")
                    async with asyncio.timeout(5):
                        conn, _ = await asyncio.get_running_loop().sock_accept(server)
                        with conn:
                            hello, _ = await recv_frame_async(conn)
                            self.assertEqual(hello["method"], "hello")
                            await send_frame_async(conn, {"jsonrpc": "2.0", "id": hello["id"],
                                                          "result": result})
                            _, stderr = await proc.communicate()
                    self.assertEqual(proc.returncode, 1)
                    self.assertTrue(stderr.decode().startswith("rpc connect/hello failed:"))
                    self.assertIn(reason, stderr.decode())
                self.assertEqual(len(os.listdir("/proc/self/fd")), before)

    async def _send_raw(self, sock, data, fds=()):
        """Send raw bytes (with optional SCM_RIGHTS on the first accepted chunk) on a nonblocking socket."""
        view = memoryview(data)
        ancillary = (
            [(socket.SOL_SOCKET, socket.SCM_RIGHTS, array.array("i", fds))]
            if fds else []
        )
        loop = asyncio.get_running_loop()
        while view:
            try:
                sent = sock.sendmsg([view], ancillary) if ancillary else sock.send(view)
            except BlockingIOError:
                ready = loop.create_future()
                fileno = sock.fileno()
                loop.add_writer(
                    fileno, lambda: None if ready.done() else ready.set_result(None)
                )
                try:
                    await ready
                finally:
                    loop.remove_writer(fileno)
                continue
            self.assertGreater(sent, 0)
            view = view[sent:]
            ancillary = []

    async def _file_exchange(self, sock, case, tmp_dir):
        hello, fd = await recv_frame_async(sock)
        self.assertIsNone(fd)
        self.assertEqual(hello["method"], "hello")
        self.assertEqual(hello["params"], {"version": 1, "role": "provider"})
        await send_frame_async(sock, {"jsonrpc": "2.0", "id": hello["id"],
                                     "result": {"version": 1, "role": "provider",
                                                "grants": {"operations": ["vm.download"]}}})
        opens = []
        for _ in range(2):
            msg, fd = await recv_frame_async(sock)
            self.assertIsNone(fd)
            self.assertEqual(msg["method"], "transfer.open")
            opens.append((msg["id"], msg["params"]["source"]["vm_path"]))
        self.assertEqual(opens, [("p2", "two"), ("p3", "three")])
        if case == "ended-before-open":
            await send_frame_async(sock, {"jsonrpc": "2.0", "method": "transfer.ended",
                                         "params": {"transfer": "p3", "status": "completed",
                                                    "bytes": 5, "result": {}}})
            return
        for index, (rid, path) in enumerate(reversed(opens)):
            first = index == 0
            reply = {"jsonrpc": "2.0", "id": rid, "result": {"transfer": rid, "fd": "read"}}
            body = json.dumps(reply).encode()
            prefix = struct.pack(">I", len(body))
            rfd, wfd = os.pipe()
            if case == "wrong-direction" and first:
                # Pass the write end for a read reply. The real Python sender
                # rejects this locally, so inject it by hand.
                try:
                    await self._send_raw(sock, prefix[:1], [wfd])
                    await self._send_raw(sock, prefix[1:] + body)
                finally:
                    os.close(rfd)
                    os.close(wfd)
                return
            if case == "opath" and first:
                # Pass an O_PATH FIFO FD. Both real senders reject it locally.
                fifo = tmp_dir / "opath.fifo"
                os.mkfifo(fifo)
                opath_fd = os.open(fifo, os.O_PATH | os.O_CLOEXEC)
                try:
                    await self._send_raw(sock, prefix[:1], [opath_fd])
                    await self._send_raw(sock, prefix[1:] + body)
                finally:
                    os.close(opath_fd)
                    os.close(rfd)
                    os.close(wfd)
                return
            os.write(wfd, path.encode())
            os.close(wfd)
            try:
                if case == "missing" and first:
                    await send_frame_async(sock, reply)
                    return
                if case == "extra" and first:
                    # Supply a complete valid frame. Only the extra FD is invalid.
                    await self._send_raw(sock, prefix + body, [rfd, rfd])
                    return
                if case == "fragmented":
                    await self._send_raw(sock, prefix[:1], [rfd])
                    os.close(rfd)
                    rfd = None
                    for fragment in (prefix[1:2], prefix[2:], body[:7], body[7:]):
                        await self._send_raw(sock, fragment)
                        await asyncio.sleep(0)
                else:
                    # Legitimate handoff through the real Python wire sender.
                    # Ownership of rfd passes to send_frame_async.
                    owned_rfd, rfd = rfd, None
                    await send_frame_async(sock, reply, fd=owned_rfd)
            finally:
                if rfd is not None:
                    os.close(rfd)
            ended_result = "not-an-object" if case == "bad-ended-result" and not first else {}
            await send_frame_async(sock, {"jsonrpc": "2.0", "method": "transfer.ended",
                                         "params": {"transfer": rid, "status": "completed",
                                                    "bytes": len(path), "result": ended_result}})
