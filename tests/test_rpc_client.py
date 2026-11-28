import argparse
import asyncio
from contextlib import asynccontextmanager
import io
import json
import os
from pathlib import Path
import select
import socket
import sys
import tempfile
import threading
from types import SimpleNamespace
import unittest
from unittest.mock import AsyncMock, patch

from musegadget.streaming import HTTPStatusError

from amused import cli, rpc_client
from amused.broker import RpcError, serve_local
from amused.operator_api import OperatorAPI
from amused.providers import ProviderRegistry
from amused.rpc_client import RpcClient, add_parsers
from amused.transfers import Transfers
from amused.wire import WireError, recv_frame_async, send_frame_async


def reply(rid, result):
    return {"jsonrpc": "2.0", "id": rid, "result": result}


def note(method, **params):
    return {"jsonrpc": "2.0", "method": method, "params": params}


def request(rid, method, **params):
    return dict(note(method, **params), id=rid)


def ended(rid, count):
    return note("transfer.ended", transfer=rid, status="completed", bytes=count,
                result={"receipt": rid})


async def receive(sock):
    frame, fd = await recv_frame_async(sock)
    assert fd is None
    return frame


async def grant(sock, *operations, role="client"):
    assert await receive(sock) == request("p1", "hello", role=role, version=1)
    await send_frame_async(sock, reply("p1", {"version": 1, "role": role,
                                              "grants": {"operations": list(operations)}}))


async def handoff(sock, rid, direction, fd):
    await send_frame_async(sock, reply(rid, {"transfer": rid, "fd": direction}), fd)


def parse(*args):
    parser = argparse.ArgumentParser()
    add_parsers(parser.add_subparsers(required=True))
    return parser.parse_args(["rpc", *args])


class ClientTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.directory = Path(directory.name)
        self.path = self.directory / "fixture.sock"

    @asynccontextmanager
    async def peer(self, exchange):
        before = len(os.listdir("/proc/self/fd"))
        with socket.socket(socket.AF_UNIX) as listener:
            listener.bind(str(self.path))
            listener.listen()
            listener.setblocking(False)

            async def serve():
                async with asyncio.timeout(4):
                    conn, _ = await asyncio.get_running_loop().sock_accept(listener)
                    with conn:
                        await exchange(conn)

            task = asyncio.create_task(serve())
            try:
                yield
            finally:
                await task
                self.path.unlink()
        self.assertEqual(len(os.listdir("/proc/self/fd")), before)

    async def test_hello_requires_version_role_and_explicit_grants(self):
        for fields in ({"version": True}, {"role": "provider"}, {"grants": None},
                       {"grants": {}}, {"grants": {"operations": "status.get"}},
                       {"grants": {"operations": [""]}}):
            async def peer(sock):
                await receive(sock)
                hello = {"version": 1, "role": "client", "grants": {"operations": []}}
                await send_frame_async(sock, reply("p1", hello | fields))

            with self.subTest(fields=fields):
                async with self.peer(peer):
                    with self.assertRaises(WireError):
                        async with RpcClient(self.path):
                            self.fail("invalid hello accepted")

    async def test_ungranted_operation_never_sent(self):
        async def peer(sock):
            await grant(sock)
            with self.assertRaises(EOFError):
                await receive(sock)

        async with self.peer(peer), RpcClient(self.path) as client:
            with self.assertRaises(RpcError) as error:
                await client.call("chat.send_text", {})
            self.assertEqual(error.exception.data, {"kind": "denied"})

    async def test_provider_callback_capacity(self):
        async def peer(sock):
            await grant(sock, role="provider")
            await send_frame_async(sock, request("c1", "provider.invoke"))
            await send_frame_async(sock, request("c2", "provider.invoke"))
            busy = await receive(sock)
            self.assertEqual((busy["id"], busy["error"]["data"]), ("c2", {"kind": "busy"}))
            await send_frame_async(sock, note("ready"))
            self.assertEqual(await receive(sock), reply("c1", 1))

        with patch("amused.rpc_client.MAX_PENDING_CALLS", 1):
            async with self.peer(peer), RpcClient(self.path, role="provider") as client:
                self.assertEqual(await client.next_notification(), request("c1", "provider.invoke"))
                self.assertEqual(await client.next_notification(), note("ready"))
                await client.send(reply("c1", 1))

    async def test_nested_provider_call_notifications_and_reversed_replies(self):
        callback = request("c1", "provider.describe")
        notification = note("chat.event", body="hello")
        async def peer(sock):
            await grant(sock, "chat.send_text", "status.get", role="provider")
            first = await receive(sock)
            await send_frame_async(sock, callback)
            nested = await receive(sock)
            await send_frame_async(sock, notification)
            await send_frame_async(sock, reply(nested["id"], "nested"))
            self.assertEqual(await receive(sock), reply("c1", {"ok": True}))
            await send_frame_async(sock, {"jsonrpc": "2.0", "id": first["id"], "error": {
                "code": -7, "message": "rejected", "data": {"details": [2]}}})

        async with self.peer(peer), RpcClient(self.path, role="provider") as client:
            first = asyncio.create_task(client.call("chat.send_text", {}))
            self.assertEqual(await client.next_notification(), callback)
            self.assertEqual(await client.call("status.get", {}), "nested")
            await client.send(reply("c1", {"ok": True}))
            self.assertEqual(await client.next_notification(), notification)
            with self.assertRaises(RpcError) as error:
                await first
            self.assertEqual((error.exception.code, error.exception.data), (-7, {"details": [2]}))
            with self.assertRaises(EOFError):
                await client.next_notification()

    async def test_lost_mutating_reply_reports_unknown(self):
        async def peer(sock):
            await grant(sock, "chat.send_text")
            self.assertEqual(await receive(sock), request("p2", "chat.send_text", text="once"))

        async with self.peer(peer), RpcClient(self.path) as client:
            with self.assertRaises(RpcError) as error:
                await client.call("chat.send_text", {"text": "once"})
            self.assertEqual(error.exception.data, {"kind": "outcome_unknown"})

    async def test_lost_http_transfer_uses_the_request_method(self):
        path = self.directory / "download"
        for op, params, kind in [
            ("vm.http.download", {}, "disconnected"),
            ("vm.http.download", {"method": "POST"}, "outcome_unknown"),
            ("call.output", {}, "disconnected"),
        ]:
            async def peer(sock):
                await grant(sock, op)
                self.assertEqual(await receive(sock),
                                 dict(request("p2", "transfer.open"), params={"op": op, **params}))

            with self.subTest(op=op, params=params):
                async with self.peer(peer), RpcClient(self.path) as client:
                    with self.assertRaises(RpcError) as error:
                        await client.transfer({"op": op, **params}, output_path=path)
                    self.assertEqual(error.exception.data["kind"], kind)
                self.assertFalse(path.exists())

    async def test_cancel_write_failure_preserves_original_upload_deadline(self):
        path = self.directory / "source"
        path.touch()
        async def peer(sock):
            await grant(sock, "vm.upload")
            self.assertEqual(await receive(sock), request("p2", "transfer.open", op="vm.upload"))
            with self.assertRaises(EOFError):
                await receive(sock)

        async with self.peer(peer), RpcClient(self.path, timeout=0.1) as client:
            with patch.object(client, "send", side_effect=BrokenPipeError("cancel write failed")) as send:
                with self.assertRaises(RpcError) as error:
                    await client.transfer({"op": "vm.upload"}, input_path=path)
                self.assertEqual(error.exception.data, {"kind": "outcome_unknown"})
                self.assertIn("deadline exceeded", str(error.exception))
                send.assert_awaited_once_with(note("transfer.cancel", transfer="p2"))

    async def test_timeout_after_dispatch_drains_late_reply_without_replay(self):
        timed_out = asyncio.Event()
        async def peer(sock):
            await grant(sock, "chat.send_text", "status.get")
            first = await receive(sock)
            self.assertEqual(first["method"], "chat.send_text")
            await timed_out.wait()
            await send_frame_async(sock, reply(first["id"], {"sent": "yes"}))
            status = await receive(sock)
            self.assertEqual(status, request("p3", "status.get"))
            await send_frame_async(sock, reply(status["id"], "ok"))

        async with self.peer(peer), RpcClient(self.path, timeout=0.15) as client:
            with self.assertRaises(RpcError) as error:
                await client.call("chat.send_text", {})
            self.assertEqual(error.exception.data, {"kind": "outcome_unknown"})
            timed_out.set()
            self.assertEqual(await client.call("status.get", {}), "ok")

    async def test_admission_and_cancellation_keep_connection_usable(self):
        received = asyncio.Event()
        proceed = asyncio.Event()
        async def peer(sock):
            await grant(sock, "status.get")
            first = await receive(sock)
            received.set()
            await proceed.wait()
            await send_frame_async(sock, reply(first["id"], {}))
            await send_frame_async(sock, note("drained"))
            next_call = await receive(sock)
            await send_frame_async(sock, reply(next_call["id"], {"ok": True}))

        with patch("amused.rpc_client.MAX_PENDING_CALLS", 1):
            async with self.peer(peer), RpcClient(self.path) as client:
                call = asyncio.create_task(client.call("status.get", {}))
                await received.wait()
                with self.assertRaises(RpcError) as error:
                    await client.call("status.get", {})
                self.assertEqual(error.exception.data["kind"], "busy")
                call.cancel()
                with self.assertRaises(asyncio.CancelledError):
                    await call
                proceed.set()
                await client.next_notification()
                self.assertEqual(await client.call("status.get", {}), {"ok": True})

    async def test_reversed_handoffs_terminal_before_pipe_eof(self):
        first, second = self.directory / "a", self.directory / "b"
        data = bytes(range(256)) * 1024
        check_staging, release = asyncio.Event(), asyncio.Event()
        async def peer(sock):
            await grant(sock, "vm.download", "status.get")
            opens = [await receive(sock), await receive(sock)]
            self.assertEqual([m["params"]["source"]["vm_path"] for m in opens], ["a", "b"])
            for req in reversed(opens):
                rid = req["id"]
                rfd, wfd = os.pipe()
                with os.fdopen(wfd, "wb") as pipe:
                    await handoff(sock, rid, "read", rfd)
                    if rid == "p2":
                        # Exercise staging, pipe backpressure, and live RPC
                        # while an already confirmed download still lacks EOF.
                        await send_frame_async(sock, ended(rid, len(data)))
                        check_staging.set()
                        status = await receive(sock)
                        await send_frame_async(sock, reply(status["id"], {}))
                        await release.wait()
                        await asyncio.to_thread(pipe.write, data)
                    else:
                        pipe.write(b"b")
                        await send_frame_async(sock, ended(rid, 1))

        async with self.peer(peer), RpcClient(self.path) as client:
            jobs = [asyncio.create_task(client.transfer(
                {"op": "vm.download", "source": {"vm_path": path.name}}, output_path=path))
                for path in (first, second)]
            await check_staging.wait()
            self.assertEqual(await client.call("status.get", {}), {})
            self.assertFalse(first.exists())
            release.set()
            a, b = await asyncio.gather(*jobs)
            self.assertEqual(a, ended("p2", len(data))["params"])
            self.assertEqual(b, ended("p3", 1)["params"])
            self.assertEqual(first.read_bytes(), data)
            self.assertEqual(second.read_bytes(), b"b")

    async def test_pending_open_does_not_authorize_fd_on_another_reply(self):
        path = self.directory / "target"
        async def peer(sock):
            await grant(sock, "vm.download", "status.get")
            self.assertEqual((await receive(sock))["method"], "transfer.open")
            status = await receive(sock)
            rfd, wfd = os.pipe()
            os.close(wfd)
            await handoff(sock, status["id"], "read", rfd)

        async with self.peer(peer), RpcClient(self.path) as client:
            results = await asyncio.gather(client.transfer({"op": "vm.download"}, output_path=path),
                                           client.call("status.get", {}), return_exceptions=True)
            for error in results:
                self.assertIsInstance(error, RpcError)
                self.assertIn("descriptor and transfer response do not match", str(error))
        self.assertEqual(list(self.directory.iterdir()), [])

    async def test_upload_requires_closed_writer_and_one_source_confirmation(self):
        path = self.directory / "source"
        for data in (b"", bytes(range(256)) * 1024):
            path.write_bytes(data)
            async def peer(sock):
                await grant(sock, "vm.upload", "status.get")
                msg = await receive(sock)
                rid = msg["id"]
                rfd, wfd = os.pipe()
                with os.fdopen(rfd, "rb") as pipe:
                    await handoff(sock, rid, "write", wfd)
                    self.assertEqual(await asyncio.to_thread(pipe.read), data)
                self.assertEqual(await receive(sock),
                                 note("transfer.source_done", transfer=rid, bytes=len(data)))
                await send_frame_async(sock, ended(rid, len(data)))
                next_call = await receive(sock)
                self.assertEqual(next_call["method"], "status.get")
                await send_frame_async(sock, reply(next_call["id"], {}))

            with self.subTest(size=len(data)):
                async with self.peer(peer), RpcClient(self.path) as client:
                    params = {"op": "vm.upload", "vm_path": "test", "expected_bytes": len(data)}
                    result = await client.transfer(params, input_path=path)
                    self.assertEqual(result, ended("p2", len(data))["params"])
                    await client.call("status.get", {})

    async def test_preflight_before_transfer_open(self):
        fifo = self.directory / "pipe"
        os.mkfifo(fifo)
        async def peer(sock):
            await grant(sock, "vm.upload", "vm.download")
            with self.assertRaises(EOFError):
                await receive(sock)

        async with self.peer(peer), RpcClient(self.path) as client:
            for params, paths in (
                ({"op": "vm.upload"}, {"input_path": self.directory / "missing"}),
                ({"op": "vm.upload"}, {"input_path": fifo}),
                ({"op": "vm.upload"}, {"input_path": self.directory}),
                ({"op": "vm.download"}, {"output_path": self.directory}),
                ({"op": "vm.download"}, {"output_path": Path(__file__)}),
                ({"op": "vm.download"}, {"input_path": fifo}),
                ({"op": "vm.stream.read"}, {"input_path": fifo}),
                ({"op": "vm.download"}, {"input_path": fifo, "output_path": fifo}),
                ({"op": "vm.upload", "expected_bytes": True}, {"input_path": fifo}),
                ({"op": "vm.upload", "expected_bytes": 9}, {"input_path": Path(__file__)}),
            ):
                with self.subTest(paths=paths), self.assertRaises((OSError, ValueError)):
                    await client.transfer(params, **paths)

    async def test_failed_download_discards_staging(self):
        path = self.directory / "target"
        for case in ("missing-fd", "ended-before-open", "lost", "failed", "bad-count",
                     "bad-result", "sink-error"):
            async def peer(sock):
                await grant(sock, "vm.download")
                rid = (await receive(sock))["id"]
                if case == "missing-fd":
                    await send_frame_async(sock, reply(rid, {"transfer": rid, "fd": "read"}))
                    return
                if case == "ended-before-open":
                    await send_frame_async(sock, ended(rid, 4))
                    return
                rfd, wfd = os.pipe()
                os.write(wfd, b"data")
                os.close(wfd)
                await handoff(sock, rid, "read", rfd)
                if case == "lost":
                    return
                terminal = ended(rid, 0 if case == "bad-count" else 4)
                if case == "bad-result":
                    terminal["params"]["result"] = False
                if case == "failed":
                    terminal = note("transfer.ended", transfer=rid, status="failed", reason="remote")
                await send_frame_async(sock, terminal)

            with self.subTest(case=case):
                async with self.peer(peer), RpcClient(self.path) as client:
                    with patch("amused.rpc_client.os.link", side_effect=OSError("sink")) as publish:
                        with self.assertRaises((RpcError, WireError, OSError)):
                            await client.transfer({"op": "vm.download"}, output_path=path)
                        self.assertEqual(publish.called, case == "sink-error")
                    self.assertFalse(path.exists())
                self.assertEqual(list(self.directory.iterdir()), [])

    async def test_concurrent_creator_keeps_its_file(self):
        path = self.directory / "target"
        async def peer(sock):
            await grant(sock, "vm.download")
            rid = (await receive(sock))["id"]
            path.write_bytes(b"concurrent file")
            rfd, wfd = os.pipe()
            os.close(wfd)
            await handoff(sock, rid, "read", rfd)
            await send_frame_async(sock, ended(rid, 0))

        async with self.peer(peer), RpcClient(self.path) as client:
            with self.assertRaises(FileExistsError):
                await client.transfer({"op": "vm.download"}, output_path=path)
        self.assertEqual(path.read_bytes(), b"concurrent file")
        self.assertEqual(list(self.directory.iterdir()), [path])

    async def test_download_refusal_after_short_eof_through_broker_and_cli(self):
        output = self.directory / "downloads"
        output.mkdir()
        path = output / "target"
        registered = asyncio.Event()
        registered.set()
        session = SimpleNamespace(registered=registered, stream_request=AsyncMock(
            side_effect=HTTPStatusError(404, b"")))
        service = SimpleNamespace(shell=SimpleNamespace(session=session))
        host = SimpleNamespace(providers=ProviderRegistry(), service=service)
        params = {"op": "vm.download", "source": {"vm_path": "missing"}, "expected_bytes": 100}
        reason = "Muse refused the request: HTTP 404"
        terminal = note("transfer.ended", transfer="p2", status="failed", reason=reason)

        # Both CLI entry points run their own event loop. Release the broker's
        # terminal frame only after the client observed EOF on the data pipe.
        loop = asyncio.get_running_loop()
        eof = asyncio.Event()
        read, send_ended = rpc_client._read, Transfers._send_ended

        async def observed_read(fd):
            data = await read(fd)
            if not data:
                loop.call_soon_threadsafe(eof.set)
            return data

        async def after_eof(transfers, record, status, payload):
            await asyncio.wait_for(eof.wait(), 2)
            await send_ended(transfers, record, status, payload)

        async with serve_local(self.path, dict, api=OperatorAPI(host), operator_uid=os.getuid()):
            for command in ("rpc", "sdk"):
                args = (["rpc", "call", "transfer.open", "--params", json.dumps(params)]
                        if command == "rpc" else
                        ["sdk", "file", "download", "--vm-path", "missing", "--expected-bytes", "100"])
                eof.clear()
                stdout, stderr = io.StringIO(), io.StringIO()
                with self.subTest(command=command), patch.dict(os.environ, AMUSED_SOCKET=str(self.path)), \
                        patch.object(rpc_client, "_read", observed_read), \
                        patch.object(Transfers, "_send_ended", after_eof), \
                        patch.object(RpcClient, "_cancel", autospec=True, side_effect=RpcClient._cancel) as cancel, \
                        patch.object(sys, "stdout", stdout), patch.object(sys, "stderr", stderr):
                    code = await asyncio.to_thread(cli.main, [*args, "--output", str(path),
                                                             "--timeout", "3"])
                    self.assertEqual(code, 1)
                    self.assertTrue(eof.is_set())
                    cancel.assert_not_awaited()
                    if command == "rpc":
                        self.assertEqual([json.loads(s) for s in stdout.getvalue().splitlines()],
                                         [reply("p2", {"transfer": "p2", "fd": "read"}), terminal])
                        self.assertIn(reason, stderr.getvalue())
                    else:
                        self.assertEqual(stdout.getvalue(), "")
                        self.assertEqual(json.loads(stderr.getvalue()), {"error": {
                            "code": -32010, "message": reason,
                            "data": {**terminal["params"], "kind": "failed"}}})
                    self.assertEqual(list(output.iterdir()), [])

    async def test_short_download_requires_terminal_and_expected_count(self):
        path = self.directory / "target"
        for completed in (False, True):
            async def peer(sock):
                await grant(sock, "vm.download")
                rid = (await receive(sock))["id"]
                rfd, wfd = os.pipe()
                os.close(wfd)
                await handoff(sock, rid, "read", rfd)
                if completed:
                    await send_frame_async(sock, ended(rid, 0))
                else:
                    self.assertEqual(await receive(sock), note("transfer.cancel", transfer=rid))
                    with self.assertRaises(EOFError):
                        await receive(sock)

            with self.subTest(completed=completed):
                async with self.peer(peer), RpcClient(self.path, timeout=0.15) as client:
                    with self.assertRaises(ValueError if completed else RpcError) as error:
                        await client.transfer({"op": "vm.download", "expected_bytes": 1},
                                              output_path=path)
                    if completed:
                        self.assertIn("expected_bytes", str(error.exception))
                    else:
                        self.assertEqual(error.exception.data, {"kind": "timeout"})
                self.assertEqual(list(self.directory.iterdir()), [])

    async def test_local_download_errors_cancel_without_waiting_for_terminal(self):
        path = self.directory / "target"
        async def peer(sock):
            await grant(sock, "vm.download")
            rid = (await receive(sock))["id"]
            rfd, wfd = os.pipe()
            with os.fdopen(wfd, "wb", buffering=0) as pipe:
                await handoff(sock, rid, "read", rfd)
                pipe.write(b"too long")
                self.assertEqual(await receive(sock), note("transfer.cancel", transfer=rid))
                with self.assertRaises(EOFError):
                    await receive(sock)

        for expected, exception, message in ((1, ValueError, "exceeds"), (8, OSError, "disk full")):
            with self.subTest(expected=expected):
                async with self.peer(peer), RpcClient(self.path, timeout=0.5) as client:
                    with patch.object(client, "_disk_io", side_effect=OSError("disk full")), \
                            self.assertRaisesRegex(exception, message):
                        await client.transfer({"op": "vm.download", "expected_bytes": expected},
                                              output_path=path)
                self.assertEqual(list(self.directory.iterdir()), [])

    async def test_mutating_download_overrun_preserves_unknown_outcome(self):
        path = self.directory / "target"
        async def peer(sock):
            await grant(sock, "vm.http.download")
            rid = (await receive(sock))["id"]
            rfd, wfd = os.pipe()
            with os.fdopen(wfd, "wb", buffering=0) as pipe:
                await handoff(sock, rid, "read", rfd)
                pipe.write(b"x")
                self.assertEqual(await receive(sock), note("transfer.cancel", transfer=rid))
                await send_frame_async(sock, note("transfer.ended", transfer=rid,
                                                  status="outcome_unknown", reason="lost POST reply"))

        async with self.peer(peer), RpcClient(self.path) as client:
            with self.assertRaisesRegex(RpcError, "lost POST reply") as raised:
                await client.transfer({"op": "vm.http.download", "method": "POST", "expected_bytes": 0},
                                      output_path=path)
            self.assertEqual(raised.exception.data["kind"], "outcome_unknown")
        self.assertEqual(list(self.directory.iterdir()), [])

    async def test_cancel_pending_open_drains_late_fd_and_terminal(self):
        opened = asyncio.Event()
        async def peer(sock):
            await grant(sock, "vm.download", "status.get")
            rid = (await receive(sock))["id"]
            opened.set()
            self.assertEqual(await receive(sock), note("transfer.cancel", transfer=rid))
            rfd, wfd = os.pipe()
            os.close(wfd)
            await handoff(sock, rid, "read", rfd)
            await send_frame_async(sock, note("transfer.ended", transfer=rid,
                                             status="cancelled", reason="requested"))
            msg = await receive(sock)
            await send_frame_async(sock, reply(msg["id"], 1))

        path = self.directory / "target"
        async with self.peer(peer), RpcClient(self.path) as client:
            task = asyncio.create_task(client.transfer({"op": "vm.download"}, output_path=path))
            await opened.wait()
            task.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await task
            self.assertEqual(await client.call("status.get", {}), 1)
            self.assertFalse(path.exists())

    async def test_confirmed_upload_with_lost_terminal_is_unknown(self):
        path = self.directory / "source"
        path.write_bytes(b"")
        async def peer(sock):
            await grant(sock, "chat.image")
            rid = (await receive(sock))["id"]
            rfd, wfd = os.pipe()
            with os.fdopen(rfd, "rb") as pipe:
                await handoff(sock, rid, "write", wfd)
                self.assertEqual(await receive(sock), note("transfer.source_done", transfer=rid,
                                                         bytes=0))
                self.assertEqual(pipe.read(), b"")

        async with self.peer(peer), RpcClient(self.path) as client:
            with self.assertRaises(RpcError) as error:
                await client.transfer({"op": "chat.image"}, input_path=path)
            self.assertEqual(error.exception.data["kind"], "outcome_unknown")

    async def test_changed_source_cancels_without_confirmation(self):
        path = self.directory / "source"
        path.write_bytes(b"original")
        async def peer(sock):
            await grant(sock, "vm.upload")
            rid = (await receive(sock))["id"]
            path.write_bytes(b"")
            rfd, wfd = os.pipe()
            with os.fdopen(rfd, "rb") as pipe:
                await handoff(sock, rid, "write", wfd)
                self.assertEqual(await asyncio.to_thread(pipe.read), b"")
            self.assertEqual(await receive(sock), note("transfer.cancel", transfer=rid))
            await send_frame_async(sock, note("transfer.ended", transfer=rid,
                                             status="cancelled", reason="requested"))

        async with self.peer(peer), RpcClient(self.path) as client:
            with self.assertRaisesRegex(ValueError, "expected_bytes"):
                await client.transfer({"op": "vm.upload", "expected_bytes": 8}, input_path=path)

    async def test_upload_cancel_after_commit_keeps_confirmed_receipt(self):
        path = self.directory / "source"
        path.touch()
        committed = asyncio.Event()
        async def peer(sock):
            await grant(sock, "vm.upload")
            rid = (await receive(sock))["id"]
            rfd, wfd = os.pipe()
            with os.fdopen(rfd, "rb"):
                await handoff(sock, rid, "write", wfd)
                self.assertEqual(await receive(sock), note("transfer.source_done", transfer=rid,
                                                          bytes=0))
            committed.set()
            self.assertEqual(await receive(sock), note("transfer.cancel", transfer=rid))
            await send_frame_async(sock, ended(rid, 0))

        async with self.peer(peer), RpcClient(self.path) as client:
            job = asyncio.create_task(client.transfer({"op": "vm.upload"}, input_path=path))
            await committed.wait()
            await client.send(note("transfer.cancel", transfer="p2"))
            self.assertEqual(await job, ended("p2", 0)["params"])

    async def test_stalled_pipe_after_completed_terminal_has_deadline(self):
        path = self.directory / "target"
        async def peer(sock):
            await grant(sock, "vm.download")
            rid = (await receive(sock))["id"]
            rfd, wfd = os.pipe()
            with os.fdopen(wfd, "wb"):
                await handoff(sock, rid, "read", rfd)
                await send_frame_async(sock, ended(rid, 0))
                with self.assertRaises(EOFError):
                    await receive(sock)

        async with self.peer(peer), RpcClient(self.path, timeout=0.15) as client:
            with self.assertRaises(RpcError) as error:
                await client.transfer({"op": "vm.download"}, output_path=path)
            self.assertEqual(error.exception.data, {"kind": "timeout", "transfer": "p2"})
        self.assertEqual(list(self.directory.iterdir()), [])

    async def test_cancel_during_local_finalization_preserves_control_and_destination(self):
        path = self.directory / "target"
        syncing = asyncio.Event()
        release = threading.Event()
        loop = asyncio.get_running_loop()

        def slow_sync(fd):
            loop.call_soon_threadsafe(syncing.set)
            if not release.wait(2):
                raise OSError("fixture sync deadline")

        async def peer(sock):
            await grant(sock, "status.get", "vm.download")
            rid = (await receive(sock))["id"]
            rfd, wfd = os.pipe()
            os.close(wfd)
            await handoff(sock, rid, "read", rfd)
            await send_frame_async(sock, ended(rid, 0))
            status = await receive(sock)
            await send_frame_async(sock, reply(status["id"], "ready"))
            with self.assertRaises(EOFError):
                await receive(sock)

        with patch("amused.rpc_client.os.fsync", side_effect=slow_sync):
            async with self.peer(peer), RpcClient(self.path) as client:
                job = asyncio.create_task(client.transfer({"op": "vm.download"}, output_path=path))
                try:
                    await asyncio.wait_for(syncing.wait(), 1)
                    self.assertEqual(await client.call("status.get", {}), "ready")
                    job.cancel()
                    with self.assertRaises(asyncio.CancelledError):
                        await job
                finally:
                    release.set()
        self.assertEqual(list(self.directory.iterdir()), [])

    async def run_raw(self, args, lines=""):
        out, err = io.StringIO(), io.StringIO()
        with patch.object(sys, "stdin", io.StringIO(lines)), patch.object(sys, "stdout", out), \
                patch.object(sys, "stderr", err):
            status = await args.raw_run(args, self.path)
        return status, [json.loads(line) for line in out.getvalue().splitlines()], err.getvalue()

    async def test_raw_call_outputs_broker_error_verbatim(self):
        response = {"jsonrpc": "2.0", "id": "p2", "error": {
            "code": -42, "message": "denied", "data": {"kind": "denied"}, "detail": "opaque"}}
        async def peer(sock):
            await grant(sock, "status.get")
            self.assertEqual(await receive(sock), request("p2", "status.get", custom=True))
            await send_frame_async(sock, response)

        async with self.peer(peer):
            status, frames, _ = await self.run_raw(parse("call", "status.get", "--params",
                                                         '{"custom":true}'))
            self.assertEqual(frames, [response])
            self.assertEqual(status, 1)

    async def test_raw_call_at_package_entrypoint(self):
        async def peer(sock):
            await grant(sock, "status.get")
            self.assertEqual(await receive(sock), request("p2", "status.get"))
            await send_frame_async(sock, reply("p2", {"state": "fixture"}))

        async with self.peer(peer):
            proc = await asyncio.create_subprocess_exec(
                sys.executable, "-m", "amused.cli", "rpc", "call", "status.get", "--params", "{}",
                env={**os.environ, "AMUSED_SOCKET": str(self.path)},
                stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE)
            try:
                stdout, stderr = await asyncio.wait_for(proc.communicate(), 3)
                self.assertEqual(proc.returncode, 0, stderr)
                self.assertEqual(json.loads(stdout), reply("p2", {"state": "fixture"}))
            finally:
                if proc.returncode is None:
                    proc.kill()
                    await proc.wait()

    async def test_raw_stream_preserves_ids_callbacks_notes_and_eof_drain(self):
        callback = request("c9", "provider.describe")
        client_note = note("custom.note", n=12)
        early_note = note("custom.ready")
        async def peer(sock):
            await grant(sock, "status.get", role="provider")
            await send_frame_async(sock, callback)
            self.assertEqual(await receive(sock), request("p4", "status.get"))
            self.assertEqual(await receive(sock), client_note)
            self.assertEqual(await receive(sock), reply("c9", {"commands": {}}))
            await send_frame_async(sock, early_note)
            await send_frame_async(sock, reply("p4", {"status": True}))

        async with self.peer(peer):
            rfd, wfd = os.pipe()
            delivered = asyncio.Event()

            class Output(io.StringIO):
                def write(self, data):
                    delivered.set()
                    return super().write(data)

            out = Output()
            args = parse("stream", "--role", "provider")
            with os.fdopen(rfd) as reader, os.fdopen(wfd, "w") as writer, \
                    patch.object(sys, "stdin", reader), patch.object(sys, "stdout", out):
                runner = asyncio.create_task(args.raw_run(args, self.path))
                await asyncio.wait_for(delivered.wait(), 1)
                for line in (request("p4", "status.get"), client_note,
                             reply("c9", {"commands": {}})):
                    print(json.dumps(line), file=writer)
                writer.close()
                self.assertEqual(await runner, 0)
                self.assertEqual([json.loads(line) for line in out.getvalue().splitlines()],
                                 [callback, early_note, reply("p4", {"status": True})])

    async def test_raw_stream_download_only_prints_control(self):
        path = self.directory / "download"
        async def peer(sock):
            await grant(sock, "vm.download")
            rid = (await receive(sock))["id"]
            rfd, wfd = os.pipe()
            os.write(wfd, b"\x00\xff\x00")
            os.close(wfd)
            await handoff(sock, rid, "read", rfd)
            await send_frame_async(sock, ended(rid, 3))

        async with self.peer(peer):
            method = request("p7", "transfer.open", op="vm.download", source={"vm_path": "a"})
            status, frames, _ = await self.run_raw(parse("stream", "--output", f"p7={path}"),
                                                   json.dumps(method))
            self.assertEqual(frames, [reply("p7", {"transfer": "p7", "fd": "read"}), ended("p7", 3)])
            self.assertEqual(status, 0)
            self.assertEqual(path.read_bytes(), b"\x00\xff\x00")

    async def test_raw_stream_orders_open_cancel_and_calls_before_waiting_for_replies(self):
        path = self.directory / "download"
        frames = [
            request("p2", "transfer.open", op="vm.download"),
            note("transfer.cancel", transfer="p2"),
            request("p3", "status.get"),
            request("p4", "status.get"),
        ]
        refusal = {"jsonrpc": "2.0", "id": "p2", "error": {"code": -32010, "message": "cancelled"}}
        replies = [reply("p4", 4), reply("p3", 3), refusal]
        async def peer(sock):
            await grant(sock, "vm.download", "status.get")
            self.assertEqual([await receive(sock) for _ in frames], frames)
            for response in replies:
                await send_frame_async(sock, response)

        start = RpcClient._start
        async def slow_admission(client, message, request):
            if message["id"] in ("p2", "p3"):
                await asyncio.sleep(0.02)  # Yield before the frame takes the wire lock.
            await start(client, message, request)

        async with self.peer(peer):
            with patch.object(RpcClient, "_start", slow_admission):
                status, observed, _ = await self.run_raw(parse("stream", "--output", f"p2={path}"),
                                                         "\n".join(map(json.dumps, frames)))
            self.assertEqual(status, 1)
            self.assertEqual(observed, replies)
            self.assertFalse(path.exists())

    async def test_raw_stream_late_callback_during_eof_drain(self):
        callback = request("c1", "provider.describe")
        async def peer(sock):
            await grant(sock, "status.get", role="provider")
            self.assertEqual(await receive(sock), request("p8", "status.get"))
            await asyncio.sleep(.01)
            await send_frame_async(sock, callback)
            rejection = await receive(sock)
            self.assertEqual(rejection["id"], "c1")
            self.assertEqual(rejection["error"]["message"], "provider stdin closed")
            await send_frame_async(sock, reply("p8", 0))

        async with self.peer(peer):
            status, frames, _ = await self.run_raw(parse("stream", "--role", "provider"),
                                                   json.dumps(request("p8", "status.get")))
            self.assertEqual(status, 0)
            self.assertEqual(frames, [callback, reply("p8", 0)])

    async def test_callback_rejection_disconnect_drains_confirmed_download(self):
        path = self.directory / "target"
        callback = request("c1", "provider.describe")
        async def peer(sock):
            await grant(sock, "vm.download", role="provider")
            rid = (await receive(sock))["id"]
            rfd, wfd = os.pipe()
            with os.fdopen(wfd, "wb"):
                await handoff(sock, rid, "read", rfd)
                await send_frame_async(sock, ended(rid, 0))
                # Fail the stdin-EOF rejection with EPIPE while leaving the
                # confirmed download blocked on pipe EOF until disconnect.
                sock.shutdown(socket.SHUT_RD)
                await send_frame_async(sock, callback)
                poll = select.poll()
                poll.register(sock, select.POLLHUP)
                self.assertTrue(await asyncio.to_thread(poll.poll, 2000))

        async with self.peer(peer):
            status, frames, error = await self.run_raw(
                parse("stream", "--role", "provider", "--output", f"p2={path}"),
                json.dumps(request("p2", "transfer.open", op="vm.download")))
            self.assertEqual(status, 1)
            self.assertIn("c1", error)
            self.assertEqual(frames, [reply("p2", {"transfer": "p2", "fd": "read"}),
                                      callback, ended("p2", 0)])
            self.assertEqual(path.read_bytes(), b"")

    async def test_raw_stream_rejects_hello_id(self):
        async def peer(sock):
            await grant(sock, "status.get")
            with self.assertRaises(EOFError):
                await receive(sock)

        async with self.peer(peer):
            status, frames, error = await self.run_raw(parse("stream"),
                                                      json.dumps(request("p1", "status.get")))
            self.assertEqual(status, 1)
            self.assertEqual(frames, [])
            self.assertIn("p1 is reserved", error)
