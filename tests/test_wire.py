import array
import asyncio
import errno
import json
import os
from pathlib import Path
import socket
import struct
import tempfile
import unittest
from unittest.mock import patch

from amused.broker import Peer, RpcError, read_status, serve_local
from amused.wire import WireError, recv_frame, recv_frame_async, send_frame, send_frame_async


def handoff(rid):
    return {"jsonrpc": "2.0", "id": rid, "result": {"transfer": rid, "fd": "read"}}


def fd_count():
    return len(os.listdir("/proc/self/fd"))


class FrameTests(unittest.TestCase):
    def test_rejects_duplicate_command_names_before_decoding_description(self):
        body = b'{"jsonrpc":"2.0","id":"c1","result":{"commands":{"p4.probe":{},"p4.probe":{}}}}'
        tx, rx = socket.socketpair()
        with tx, rx:
            tx.sendall(struct.pack(">I", len(body)) + body)
            with self.assertRaises(WireError):
                recv_frame(rx)

    def test_reverse_order_and_cloexec(self):
        start = fd_count()
        tx, rx = socket.socketpair()
        with tx, rx:
            for rid in ("p8", "p7"):
                rfd, wfd = os.pipe()
                with os.fdopen(wfd, "wb") as stream:
                    stream.write(rid.encode())
                send_frame(tx, handoff(rid), rfd)
            for rid in ("p8", "p7"):
                message, fd = recv_frame(rx, pending_opens={"p7": "read", "p8": "read"})
                with os.fdopen(fd, "rb") as stream:
                    self.assertEqual(message, handoff(rid))
                    self.assertFalse(os.get_inheritable(fd))
                    self.assertEqual(stream.read(), rid.encode())
        self.assertEqual(fd_count(), start)

    def test_bad_handoff_owns_no_fds(self):
        body = json.dumps(handoff("p7")).encode()
        frame = struct.pack(">I", len(body)) + body
        for fault in ("missing", "extra", "truncated", "misplaced", "partial", "wrong_end",
                      "opath", "unsolicited", "wrong_request_direction"):
            with self.subTest(fault=fault), tempfile.TemporaryDirectory() as tmp:
                start = fd_count()
                tx, rx = socket.socketpair()
                rfd, wfd = os.pipe()
                opath_fd = None
                if fault == "opath":
                    fifo = Path(tmp) / "opath.fifo"
                    os.mkfifo(fifo)
                    opath_fd = os.open(fifo, os.O_PATH | os.O_CLOEXEC)
                try:
                    with tx, rx, os.fdopen(rfd, "rb"), os.fdopen(wfd, "wb"):
                        if fault == "missing":
                            tx.sendall(frame)
                        else:
                            count = {"extra": 2, "truncated": 8}.get(fault, 1)
                            fd = {"wrong_end": wfd, "opath": opath_fd}.get(fault, rfd)
                            rights = [(socket.SOL_SOCKET, socket.SCM_RIGHTS, array.array("i", [fd] * count))]
                            offset = 1 if fault == "misplaced" else 0
                            tx.sendall(frame[:offset])
                            tx.sendmsg([frame[offset:offset+1]], rights)
                            if fault != "partial":
                                tx.sendall(frame[offset+1:])
                        tx.shutdown(socket.SHUT_WR)
                        pending = {} if fault == "unsolicited" else {
                            "p7": "write" if fault == "wrong_request_direction" else "read",
                        }
                        with self.assertRaises(WireError):
                            recv_frame(rx, pending_opens=pending)
                finally:
                    if opath_fd is not None:
                        os.close(opath_fd)
                self.assertEqual(fd_count(), start)

    def test_send_frame_rejects_opath_fifo_and_closes_fd(self):
        with tempfile.TemporaryDirectory() as tmp:
            start = fd_count()
            fifo = Path(tmp) / "opath.fifo"
            os.mkfifo(fifo)
            opath_fd = os.open(fifo, os.O_PATH | os.O_CLOEXEC)
            tx, rx = socket.socketpair()
            with tx, rx:
                with self.assertRaisesRegex(WireError, "wrong pipe type or direction"):
                    send_frame(tx, handoff("p7"), opath_fd)
            self.assertEqual(fd_count(), start)

    def test_clean_eof_vs_midframe_eof(self):
        async def check_async():
            tx, rx = socket.socketpair()
            with tx, rx:
                rx.setblocking(False)
                tx.shutdown(socket.SHUT_WR)
                with self.assertRaises(EOFError):
                    await recv_frame_async(rx)

            for partial in (b"\x00\x00", struct.pack(">I", 10) + b"{"):
                start = fd_count()
                tx, rx = socket.socketpair()
                rfd, wfd = os.pipe()
                with tx, rx, os.fdopen(rfd, "rb"), os.fdopen(wfd, "wb"):
                    rx.setblocking(False)
                    tx.sendmsg(
                        [partial[:1]],
                        [(socket.SOL_SOCKET, socket.SCM_RIGHTS, array.array("i", [rfd]))],
                    )
                    tx.sendall(partial[1:])
                    tx.shutdown(socket.SHUT_WR)
                    with self.assertRaisesRegex(WireError, "truncated control frame"):
                        await recv_frame_async(rx, pending_opens={"p7": "read"})
                self.assertEqual(fd_count(), start)

        # Sync clean EOF vs mid-frame EOF.
        tx, rx = socket.socketpair()
        with tx, rx:
            tx.shutdown(socket.SHUT_WR)
            with self.assertRaises(EOFError):
                recv_frame(rx)
        tx, rx = socket.socketpair()
        with tx, rx:
            tx.sendall(struct.pack(">I", 10) + b"{")
            tx.shutdown(socket.SHUT_WR)
            with self.assertRaisesRegex(WireError, "truncated control frame"):
                recv_frame(rx)
        asyncio.run(check_async())

    def test_application_result_may_have_transfer_and_fd_fields(self):
        tx, rx = socket.socketpair()
        with tx, rx:
            data = {"jsonrpc": "2.0", "id": "c9", "result": {"transfer": "t", "fd": 32}}
            send_frame(tx, data)
            self.assertEqual(recv_frame(rx), (data, None))


class AsyncTests(unittest.IsolatedAsyncioTestCase):
    async def test_bad_local_call_and_capacity_preserve_pending_replies(self):
        tx, rx = socket.socketpair()
        with tx, rx, patch("amused.broker.MAX_PENDING_CALLS", 1):
            rx.setblocking(False)
            peer = Peer(rx, dict, True)
            peer.role = "provider"
            with self.assertRaisesRegex(WireError, "frame too large"):
                await peer.call("provider.invoke", {"args": "x" * (1024 * 1024)})
            first = asyncio.create_task(peer.call("provider.describe", {}))
            sent, _ = await asyncio.to_thread(recv_frame, tx)
            with self.assertRaises(RpcError) as busy:
                await peer.call("provider.describe", {})
            self.assertEqual(busy.exception.data, {"kind": "busy"})
            send_frame(tx, {"jsonrpc": "2.0", "id": sent["id"],
                            "error": {"code": -32603, "message": "callback failed", "data": {"kind": "panic"}}})
            await peer.read_one()
            with self.assertRaises(RpcError) as failed:
                await first
            self.assertEqual(failed.exception.data, {"kind": "panic"})
            self.assertFalse(peer.pending)

    async def test_empty_grants_deny_status_dispatch(self):
        tx, rx = socket.socketpair()
        with tx, rx:
            rx.setblocking(False)
            peer = Peer(rx, lambda: self.fail("unauthorized status dispatch"), True, operations=())
            send_frame(tx, {"jsonrpc": "2.0", "id": "p1", "method": "hello",
                            "params": {"version": 1, "role": "provider"}})
            await peer.read_one()
            self.assertEqual(recv_frame(tx)[0]["result"]["grants"], {"operations": []})
            send_frame(tx, {"jsonrpc": "2.0", "id": "p2", "method": "status.get"})
            await peer.read_one()
            self.assertEqual(recv_frame(tx)[0]["error"]["code"], -32003)

    async def test_negotiated_client_can_idle_between_calls(self):
        with tempfile.TemporaryDirectory() as tmp, patch("amused.broker.IO_TIMEOUT", 0.05):
            path = Path(tmp) / "control.sock"
            async with serve_local(path, lambda: {"state": "ready"}), asyncio.timeout(2):
                with socket.socket(socket.AF_UNIX) as client:
                    client.setblocking(False)
                    await asyncio.get_running_loop().sock_connect(client, str(path))
                    await send_frame_async(client, {"jsonrpc": "2.0", "id": "p1", "method": "hello",
                                                    "params": {"version": 1, "role": "client"}})
                    self.assertEqual((await recv_frame_async(client))[0]["result"]["role"], "client")
                    await asyncio.sleep(0.12)
                    await send_frame_async(client, {"jsonrpc": "2.0", "id": "p2", "method": "status.get"})
                    self.assertEqual((await recv_frame_async(client))[0]["result"], {"state": "ready"})

    async def test_accept_recovers_after_transient_failure(self):
        loop = asyncio.get_running_loop()
        accept = loop.sock_accept
        attempts = 0

        async def interrupted(sock):
            nonlocal attempts
            attempts += 1
            if attempts == 1:
                raise ConnectionAbortedError(errno.ECONNABORTED, "connection aborted")
            return await accept(sock)

        with tempfile.TemporaryDirectory() as tmp, patch.object(loop, "sock_accept", interrupted):
            path = Path(tmp) / "control.sock"
            async with serve_local(path, lambda: {"state": "registered"}):
                result = await asyncio.wait_for(asyncio.to_thread(read_status, path), 2)
                self.assertEqual(result["state"], "registered")

    async def test_version_negotiation_and_provider_admission(self):
        tx, rx = socket.socketpair()
        with tx, rx:
            rx.setblocking(False)
            peer = Peer(rx, dict, can_provide=False)
            for rid, version, role, code in (
                ("p1", 2, "client", -32002),
                ("p2", 1, "provider", -32003),
                ("p3", 1, "client", None),
            ):
                send_frame(tx, {"jsonrpc": "2.0", "id": rid, "method": "hello",
                                "params": {"version": version, "role": role}})
                await peer.read_one()
                reply, _ = recv_frame(tx)
                self.assertEqual(reply["id"], rid)
                if code is None:
                    self.assertEqual(reply["result"], {
                        "version": 1, "role": "client", "grants": {"operations": ["status.get"]},
                    })
                else:
                    self.assertEqual(reply["error"]["code"], code)
                    self.assertIsNone(peer.role)

    async def test_timeout_drains_late_reply_and_ignores_late_transfer_cancel(self):
        tx, rx = socket.socketpair()
        with tx, rx:
            rx.setblocking(False)
            peer = Peer(rx, lambda: {"state": "unpaired"}, can_provide=True)
            send_frame(tx, {"jsonrpc": "2.0", "id": "p1", "method": "hello",
                            "params": {"version": 1, "role": "provider"}})
            await peer.read_one()
            hello, _ = recv_frame(tx)
            self.assertEqual(hello["result"]["role"], "provider")
            for response in ({"result": {}}, {"error": {"code": -32603, "message": "late error",
                                                        "data": {"kind": "panic"}}}):
                with self.assertRaises(TimeoutError):
                    await peer.call("provider.invoke", {}, timeout=0.02)
                expired, _ = recv_frame(tx)
                send_frame(tx, {"jsonrpc": "2.0", "id": expired["id"], **response})
                await peer.read_one()
                self.assertFalse(peer.pending)
            send_frame(tx, {"jsonrpc": "2.0", "method": "transfer.cancel",
                            "params": {"transfer": "p9"}})
            await peer.read_one()
            send_frame(tx, {"jsonrpc": "2.0", "id": "p2", "method": "status.get"})
            await peer.read_one()
            status, _ = recv_frame(tx)
            self.assertEqual(status["result"], {"state": "unpaired"})
            active = asyncio.create_task(peer.call("provider.describe", {}))
            fresh, _ = await asyncio.to_thread(recv_frame, tx)
            send_frame(tx, {"jsonrpc": "2.0", "id": fresh["id"], "result": {"commands": {}}})
            await peer.read_one()
            self.assertEqual(await active, {"commands": {}})

    async def test_partial_frame_times_out_after_idle(self):
        tx, rx = socket.socketpair()
        with tx, rx, patch("amused.wire.FRAME_TIMEOUT", 0.02):
            rx.setblocking(False)
            waiting = asyncio.create_task(recv_frame_async(rx))
            await asyncio.sleep(0.04)
            self.assertFalse(waiting.done())
            tx.sendall(b"\x00")
            with self.assertRaises(TimeoutError):
                await asyncio.wait_for(waiting, 1)

    async def test_cancel_after_receiving_header_fd(self):
        start = fd_count()
        tx, rx = socket.socketpair()
        with tx, rx:
            rx.setblocking(False)
            rfd, wfd = os.pipe()
            with os.fdopen(rfd, "rb"), os.fdopen(wfd, "wb"):
                tx.sendmsg([bytes([0])], [(socket.SOL_SOCKET, socket.SCM_RIGHTS, array.array("i", [rfd]))])
                task = asyncio.create_task(recv_frame_async(rx))
                await asyncio.sleep(0)
                self.assertFalse(task.done())
                task.cancel()
                with self.assertRaises(asyncio.CancelledError):
                    await task
        self.assertEqual(fd_count(), start)

    async def test_local_status_and_exclusive_listener(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "control.sock"
            async with serve_local(path, lambda: {"state": "unpaired"}):
                self.assertEqual(await asyncio.to_thread(read_status, path), {"state": "unpaired"})
                with self.assertRaises(BlockingIOError):
                    async with serve_local(path, dict):
                        self.fail("second listener admitted")
                self.assertEqual(await asyncio.to_thread(read_status, path), {"state": "unpaired"})
            self.assertFalse(path.exists())
