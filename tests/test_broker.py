import asyncio
from contextlib import asynccontextmanager
import os
from pathlib import Path
import socket
import tempfile
import unittest
from unittest.mock import patch

from amused.broker import Peer, PeerWriteError, RpcError, read_status, serve_local
from amused.wire import WireError, recv_frame_async, send_frame_async


HELLO = {"version": 1, "role": "client", "grants": {"operations": ["status.get"]}}


class BrokerTests(unittest.IsolatedAsyncioTestCase):
    async def test_control_deadline_before_frame_write_disconnects_peer(self):
        local, remote = socket.socketpair()
        with local, remote, patch("amused.broker.IO_TIMEOUT", 0.02):
            local.setblocking(False)
            remote.setblocking(False)
            peer = Peer(local, lambda: {}, False)
            async with peer.write_lock:
                with self.assertRaises(PeerWriteError):
                    await peer.notify("transfer.ended", {"transfer": "p2", "status": "cancelled",
                                                         "reason": "cancelled by peer"})
            self.assertTrue(peer.closed)
            async with asyncio.timeout(1):
                self.assertEqual(await asyncio.get_running_loop().sock_recv(remote, 1), b"")

    @asynccontextmanager
    async def status_client(self):
        loop = asyncio.get_running_loop()
        with tempfile.TemporaryDirectory() as tmp, socket.socket(socket.AF_UNIX) as server:
            path = str(Path(tmp) / "status.sock")
            server.bind(path)
            server.listen()
            server.setblocking(False)
            async with asyncio.timeout(2):
                query = asyncio.create_task(asyncio.to_thread(read_status, path))
                try:
                    conn, _ = await loop.sock_accept(server)
                    with conn:
                        hello, _ = await recv_frame_async(conn)
                        self.assertEqual(hello, {"jsonrpc": "2.0", "method": "hello", "id": "p1",
                                                 "params": {"version": 1, "role": "client"}})
                        yield conn, query
                finally:
                    await asyncio.gather(query, return_exceptions=True)

    async def test_status_stops_after_invalid_or_denied_hello(self):
        for result, error in (
            (None, WireError),
            ({"role": "client", "grants": HELLO["grants"]}, WireError),
            (HELLO | {"version": True}, WireError),
            (HELLO | {"version": 2}, WireError),
            ({"version": 1, "grants": HELLO["grants"]}, WireError),
            (HELLO | {"role": "provider"}, WireError),
            ({"version": 1, "role": "client"}, WireError),
            (HELLO | {"grants": []}, WireError),
            (HELLO | {"grants": {}}, WireError),
            (HELLO | {"grants": {"operations": "status.get"}}, WireError),
            (HELLO | {"grants": {"operations": ["status.get", 1]}}, WireError),
            (HELLO | {"grants": {"operations": ["status.get", ""]}}, WireError),
            (HELLO | {"grants": {"operations": []}}, RpcError),
            (HELLO | {"grants": {"operations": ["vm.upload"]}}, RpcError),
        ):
            with self.subTest(result=result):
                async with self.status_client() as (conn, query):
                    await send_frame_async(conn, {"jsonrpc": "2.0", "id": "p1", "result": result})
                    self.assertEqual(await asyncio.get_running_loop().sock_recv(conn, 1), b"")
                    with self.assertRaises(error) as caught:
                        await query
                    if error is RpcError:
                        self.assertEqual(caught.exception.code, -32003)

    async def test_status_deadline_bounds_fragmented_hello_and_status(self):
        for stage in ("hello", "status"):
            with self.subTest(stage=stage), patch("amused.broker.time") as clock:
                clock.monotonic.return_value = 0
                with patch("amused.broker.IO_TIMEOUT", 10):
                    async with self.status_client() as (conn, query):
                        if stage == "status":
                            clock.monotonic.return_value = 9
                            await send_frame_async(conn, {"jsonrpc": "2.0", "id": "p1",
                                                          "result": HELLO})
                            self.assertEqual((await recv_frame_async(conn))[0]["method"], "status.get")
                        clock.monotonic.return_value = 11
                        await asyncio.get_running_loop().sock_sendall(conn, bytes([0]))
                        with self.assertRaisesRegex(TimeoutError, "status deadline exceeded"):
                            await query

    async def test_malformed_response_closes_connection_regardless_of_caller_state(self):
        for state, fields in (
            ("live", {"result": {}, "error": {"code": 1, "message": "both"}}),
            ("cancelled", {"error": {"code": True, "message": "bad code"}}),
            ("expired", {}),
        ):
            with self.subTest(state=state), tempfile.TemporaryDirectory() as tmp:
                loop = asyncio.get_running_loop()
                active = loop.create_future()

                async def provider(peer):
                    timeout = 0.02 if state == "expired" else 1
                    call = peer.call("provider.describe", {}, timeout=timeout)
                    active.set_result(asyncio.create_task(call))
                    await loop.create_future()

                path = Path(tmp) / "control.sock"
                service = serve_local(path, dict, provider_grants={os.getuid(): {"test"}},
                                      on_provider=provider)
                async with service, asyncio.timeout(2):
                    with socket.socket(socket.AF_UNIX) as peer:
                        peer.setblocking(False)
                        await loop.sock_connect(peer, str(path))
                        await send_frame_async(peer, {"jsonrpc": "2.0", "id": "p1", "method": "hello",
                                                      "params": {"version": 1, "role": "provider"}})
                        await recv_frame_async(peer)
                        request, _ = await recv_frame_async(peer)
                        task = await active
                        if state == "cancelled":
                            task.cancel()
                            with self.assertRaises(asyncio.CancelledError):
                                await task
                        if state == "expired":
                            with self.assertRaises(TimeoutError):
                                await task
                        await send_frame_async(peer, {"jsonrpc": "2.0", "id": request["id"], **fields})
                        self.assertEqual(await loop.sock_recv(peer, 1), b"")
                        if state == "live":
                            with self.assertRaises(WireError):
                                await task

    async def test_malformed_notifications_raise_wire_error(self):
        for fields in ({"method": ""}, {"method": "unknown", "params": []},
                       {"method": "unknown", "params": None}):
            tx, rx = socket.socketpair()
            with self.subTest(fields=fields), tx, rx:
                rx.setblocking(False)
                tx.setblocking(False)
                peer = Peer(rx, dict, True)
                peer.role = "provider"
                await send_frame_async(tx, {"jsonrpc": "2.0", **fields})
                with self.assertRaises(WireError):
                    await peer.read_one()

    async def test_status_preserves_rpc_error_data(self):
        def status():
            raise RpcError(-32000, "busy", {"kind": "busy"})

        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "control.sock"
            async with serve_local(path, status):
                with self.assertRaises(RpcError) as caught:
                    await asyncio.to_thread(read_status, path)
                self.assertEqual(caught.exception.data, {"kind": "busy"})
