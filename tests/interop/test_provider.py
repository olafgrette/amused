import array
import asyncio
import json
import os
from pathlib import Path
import socket
import struct
import subprocess
import tempfile
import unittest

from amused.broker import serve_local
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

    async def test_rust_provider_uses_broker_during_invoke(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "control.sock"
            exchange = asyncio.get_running_loop().create_future()

            async def exercise(peer):
                try:
                    desc = await peer.call("provider.describe", {})
                    self.assertIn("test.echo", desc["commands"])
                    result = await peer.call("provider.invoke", {
                        "command": "test.echo", "params": {}, "remaining_ms": 5000,
                    })
                    self.assertEqual(result["status"], {"state": "unpaired"})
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

    async def test_out_of_order_pipes_and_invalid_rights(self):
        for mode in ("fds", "malformed"):
            with self.subTest(mode=mode), tempfile.TemporaryDirectory() as tmp:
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
                            await self._file_exchange(sock, mode)
                        _, stderr = await proc.communicate()
                if mode == "fds":
                    self.assertEqual(proc.returncode, 0, stderr.decode())
                else:
                    self.assertNotEqual(proc.returncode, 0)
                    self.assertIn("too many file descriptors", stderr.decode())
                self.assertEqual(len(os.listdir("/proc/self/fd")), before)

    async def _file_exchange(self, sock, mode):
        hello, fd = await recv_frame_async(sock)
        self.assertIsNone(fd)
        self.assertEqual(hello["method"], "hello")
        await send_frame_async(sock, {"jsonrpc": "2.0", "id": hello["id"],
                                     "result": {"version": 1, "role": "provider",
                                                "grants": {"operations": ["transfer.open"]}}})
        opens = []
        for _ in range(2):
            msg, fd = await recv_frame_async(sock)
            self.assertIsNone(fd)
            self.assertEqual(msg["method"], "transfer.open")
            opens.append((msg["id"], msg["params"]["source"]["vm_path"]))
        for rid, path in reversed(opens):
            reply = {"jsonrpc": "2.0", "id": rid, "result": {"transfer": rid, "fd": "read"}}
            body = json.dumps(reply).encode()
            prefix = struct.pack(">I", len(body))
            rfd, wfd = os.pipe()
            with os.fdopen(rfd, "rb"), os.fdopen(wfd, "wb") as writer:
                writer.write(path.encode())
                writer.flush()
                rights = [rfd, rfd] if mode == "malformed" else [rfd]
                ancillary = [(socket.SOL_SOCKET, socket.SCM_RIGHTS, array.array("i", rights))]
                if mode == "malformed":
                    # Supply a complete valid frame. Only the extra FD is invalid.
                    self.assertEqual(sock.sendmsg([prefix + body], ancillary), len(prefix) + len(body))
                    return
                self.assertEqual(sock.sendmsg([prefix[:1]], ancillary), 1)
                for fragment in (prefix[1:2], prefix[2:], body[:7], body[7:]):
                    await asyncio.get_running_loop().sock_sendall(sock, fragment)
                    await asyncio.sleep(0)
                await send_frame_async(sock, {"jsonrpc": "2.0", "method": "transfer.ended",
                                             "params": {"transfer": rid, "status": "completed",
                                                        "bytes": len(path), "result": {}}})
