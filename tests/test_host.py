import asyncio
import contextlib
import errno
import io
import json
import multiprocessing
import os
import socket
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from pathlib import Path
from unittest.mock import patch

from musegadget import config, identity, muse_api, tls
from musegadget.executor import COMMAND_SPECS
from musegadget.link_client import LinkSession, Outcome
from musegadget.pair import PairOutcome, PairResult

from amused import cli, host
from amused.broker import read_status, serve_local
from amused.wire import recv_frame, send_frame


TEST_TOKEN = "mgst_" + "A" * 43


def save_pairing():
    ident = identity.load_or_create()
    config.save_json(config.PAIRING_FILE, {
        "access_token": "fake-access",
        "refresh_token": "fake-refresh",
        "access_token_saved_at": int(time.time()),
        "node_id": ident.node_id,
    })
    return ident


def serve_fixture_with_shell_invoke():
    """Run the real CLI and SDK executor with a local stand-in for the Muse VM."""
    async def run_link(session, stop):
        session.registered.set()
        call = asyncio.create_task(session._invoke({"id": "fixture", "command": "system.run",
                                                    "params": {"command": ":"}, "timeout_ms": 15000}))
        try:
            await stop.wait()
        finally:
            call.cancel()
            await asyncio.gather(call, return_exceptions=True)
        return Outcome.STOPPED

    vm = {"vm_id": "test", "vm_auth_token": "fixture", "vm_name": "test", "is_default": True}
    with patch.object(tls, "client_context"), patch.object(LinkSession, "run", run_link):
        with patch.object(muse_api, "fetch_vms_with_status", return_value=([vm], 200)):
            raise SystemExit(cli.main(["serve"]))


class WithState:
    def setUp(self):
        super().setUp()
        self.tmp = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.state = self.tmp / "state"
        self.state.mkdir(mode=0o700)
        self.socket = self.tmp / "control.sock"
        self.enterContext(patch.dict(os.environ, {
            "AMUSED_SOCKET": str(self.socket),
            "AMUSED_STATE_DIR": str(self.state),
            "AMUSED_SDK_TOKEN": TEST_TOKEN,
            config.STATE_DIR_ENV: str(self.state),
            config.SDK_TOKEN_ENV: "",
        }))


class PairTests(WithState, unittest.TestCase):
    def test_rejected_token_can_be_replaced_without_overwriting_pairing(self):
        rejected = PairResult(PairOutcome.INVALID_SDK_TOKEN)
        with patch.object(host.sdk_pair, "pair", return_value=rejected):
            with self.assertRaisesRegex(host.StateError, "SDK token rejected"):
                host.pair(self.state)
        self.assertFalse((self.state / config.SDK_TOKEN_FILE).exists())
        replacement = "mgst_" + "B" * 42 + "A"

        def accept(**_):
            self.assertEqual(config.sdk_token(), replacement)
            save_pairing()
            return PairResult(PairOutcome.PAIRED)

        with patch.dict(os.environ, AMUSED_SDK_TOKEN=replacement), patch.object(host.sdk_pair, "pair", accept):
            host.pair(self.state)
        saved = (self.state / config.PAIRING_FILE).read_bytes()
        with self.assertRaisesRegex(host.StateError, "already exists"):
            host.pair(self.state)
        self.assertEqual(config.sdk_token(), replacement)
        self.assertEqual((self.state / config.PAIRING_FILE).read_bytes(), saved)

    def test_private_token_and_one_writer_through_commit(self):
        def fake_ble(*, on_open, force):
            self.assertFalse(force)
            with self.assertRaisesRegex(host.StateError, "another process"):
                host.pair(self.state)
            self.assertEqual(config.sdk_token(), TEST_TOKEN)
            save_pairing()
            # The SDK can close its window after committing but before its last BLE ACK.
            return PairResult(PairOutcome.WINDOW_CLOSED)

        with patch.object(host.sdk_pair, "pair", fake_ble), contextlib.redirect_stdout(io.StringIO()):
            host.pair(self.state)
        pairing_path = self.state / config.PAIRING_FILE
        saved = pairing_path.read_bytes()
        for name in (config.SDK_TOKEN_FILE, config.PAIRING_FILE, config.IDENTITY_FILE):
            info = (self.state / name).stat()
            self.assertEqual(info.st_mode & 0o777, 0o600)
            self.assertEqual(info.st_uid, os.geteuid())
        with patch.object(host.sdk_pair, "pair") as backend:
            with self.assertRaisesRegex(host.StateError, "already exists"):
                host.pair(self.state)
            self.assertEqual(pairing_path.read_bytes(), saved)
            pairing_path.write_text("{malformed")
            with self.assertRaisesRegex(host.StateError, "already exists"):
                host.pair(self.state)
            self.assertEqual(pairing_path.read_text(), "{malformed")
            backend.assert_not_called()

    def test_setup_timeout_fences_late_sdk_writer(self):
        read_fd, write_fd = os.pipe()
        self.addCleanup(os.close, write_fd)

        def fake_ble(**kwargs):
            def delayed_commit():
                os.read(read_fd, 1)
                save_pairing()

            threading.Thread(target=delayed_commit, daemon=True).start()
            return PairResult(PairOutcome.WINDOW_CLOSED)

        try:
            with patch.object(host.sdk_pair, "pair", fake_ble):
                with self.assertRaisesRegex(host.StateError, "without a committed pairing"):
                    host.pair(self.state)
        finally:
            os.close(read_fd)
        with self.assertRaises(BrokenPipeError):
            os.write(write_fd, b"x")
        self.assertFalse((self.state / config.PAIRING_FILE).exists())

    def test_invalid_token_never_reaches_ble_or_live_state(self):
        invalid = "synthetic-invalid-token"
        with patch.dict(os.environ, AMUSED_SDK_TOKEN=invalid), patch.object(host.sdk_pair, "pair") as backend:
            with self.assertRaisesRegex(host.StateError, "SDK token") as error:
                host.pair(self.state)
            self.assertNotIn(invalid, str(error.exception))
            self.assertEqual(list(self.state.iterdir()), [])
            backend.assert_not_called()

    @unittest.skipIf(os.geteuid() == 0, "requires a non-root service UID")
    def test_dedicated_directory_rejects_shared_or_linked_state(self):
        unrelated = self.tmp / "stock"
        with patch.dict(os.environ, {config.STATE_DIR_ENV: str(unrelated), config.SDK_TOKEN_ENV: "stock"}):
            self.assertEqual(host.prepare_state(), self.state)
            self.assertEqual(config.state_dir(), self.state)
            self.assertIsNone(config.sdk_token())
            self.assertFalse(unrelated.exists())
        self.state.chmod(0o750)
        with self.assertRaisesRegex(host.StateError, "private"):
            host.prepare_state()
        self.state.chmod(0o700)
        alias = self.tmp / "alias"
        alias.symlink_to(self.state)
        with patch.dict(os.environ, AMUSED_STATE_DIR=str(alias)):
            with self.assertRaisesRegex(host.StateError, "private"):
                host.prepare_state()

    def test_root_cannot_create_credentials(self):
        with patch.object(os, "geteuid", return_value=0):
            with self.assertRaisesRegex(host.StateError, "service account"):
                host.prepare_state()


class ServiceTests(WithState, unittest.IsolatedAsyncioTestCase):
    async def test_rotation_retries_same_credentials_under_lock_even_during_stop(self):
        save_pairing()
        saved = config.load_json(config.PAIRING_FILE)
        config.save_json(config.PAIRING_FILE, {**saved, "access_token_saved_at": 0})
        new_tokens = {"access_token": "new-access", "refresh_token": "new-refresh"}
        refresh = self.enterContext(patch.object(muse_api, "refresh_device_token", return_value=(new_tokens, 200)))
        fetch = self.enterContext(patch.object(muse_api, "fetch_vms_with_status"))
        self.enterContext(patch.object(tls, "client_context"))
        self.enterContext(patch.object(host, "STATE_RETRY_SECONDS", 0.02))
        disk_full = True
        failed = asyncio.Event()
        save_json = config.save_json

        def save(name, data):
            if disk_full:
                failed.set()
                raise OSError(errno.ENOSPC, "No space left on device")
            save_json(name, data)

        h = host.Host(self.state)
        with patch.object(config, "save_json", save):
            async with serve_local(self.socket, h.status):
                task = asyncio.create_task(h.run())
                try:
                    await asyncio.wait_for(failed.wait(), 2)
                    snapshot = await asyncio.to_thread(read_status, self.socket)
                    self.assertEqual(snapshot["state"], "error")
                    self.assertIn("No space", snapshot["detail"])
                    self.assertNotIn("new-refresh", str(snapshot))
                    self.assertEqual(config.load_json(config.PAIRING_FILE)["refresh_token"], "fake-refresh")
                    with host.exclusive(self.state, os.O_DIRECTORY) as acquired:
                        self.assertFalse(acquired)
                    h.stop()
                    await asyncio.sleep(0.05)
                    self.assertFalse(task.done())
                finally:
                    disk_full = False
                    h.stop()
                    await asyncio.wait_for(task, 2)
        refresh.assert_called_once()
        fetch.assert_not_called()
        self.assertEqual(config.load_json(config.PAIRING_FILE)["refresh_token"], "new-refresh")

    async def test_state_read_error_keeps_status_available_and_recovers(self):
        ident = identity.load_or_create()
        h = host.Host(self.state)
        self.enterContext(patch.object(host, "STATE_RETRY_SECONDS", 0.01))
        original = config.load_json
        unreadable = True

        def read(name, directory=None):
            if unreadable and name == config.IDENTITY_FILE:
                raise PermissionError(errno.EACCES, "Permission denied")
            return original(name, directory)

        with patch.object(config, "load_json", read):
            async with serve_local(self.socket, h.status):
                task = asyncio.create_task(h.run())
                try:
                    snapshot = await asyncio.to_thread(read_status, self.socket)
                    self.assertEqual(snapshot["state"], "error")
                    self.assertIn("Permission denied", snapshot["detail"])
                    unreadable = False
                    async with asyncio.timeout(2):
                        while h.status()["state"] != "unpaired":
                            await asyncio.sleep(0.01)
                    self.assertEqual(h.status()["node_id"], ident.node_id)
                finally:
                    h.stop()
                    await task

    async def test_explicit_refresh_revocation_removes_pairing(self):
        svc = host.ShellService(save_pairing(), None)
        with patch.object(muse_api, "refresh_device_token", return_value=(None, 401)):
            result = await svc._maybe_refresh(config.load_json(config.PAIRING_FILE), force=True)
        self.assertIsNone(result)
        self.assertFalse((self.state / config.PAIRING_FILE).exists())

    async def test_real_sdk_loop_and_broker_observe_commissioning_and_revocation(self):
        register = asyncio.Event()
        revoke = asyncio.Event()
        active = asyncio.Event()
        h = host.Host(self.state)
        seen_ids = []

        async def fake_link(session, stop):
            seen_ids.append(h.service.identity.node_id)
            active.set()
            await register.wait()
            session.registered.set()
            try:
                await revoke.wait()
                return Outcome.UNPAIRED
            finally:
                session.registered.clear()

        async def status_is(expected):
            async with asyncio.timeout(3):
                while True:
                    snapshot = await asyncio.to_thread(read_status, self.socket)
                    if snapshot["state"] == expected:
                        return snapshot
                    await asyncio.sleep(0.01)

        vm = {"vm_id": "test", "vm_name": "test", "vm_auth_token": "fake", "is_default": True}
        self.enterContext(patch.object(host, "POLL_SECONDS", 0.01))
        self.enterContext(patch.object(LinkSession, "run", fake_link))
        self.enterContext(patch.object(tls, "client_context"))
        self.enterContext(patch.object(muse_api, "fetch_vms_with_status", return_value=([vm], 200)))
        runner = self.enterContext(patch.object(host.RunnerClient, "invoke", return_value={"ok": True}))
        async with serve_local(self.socket, h.status):
            task = asyncio.create_task(h.run())
            try:
                self.assertFalse((await status_is("unpaired"))["registered"])
                with host.exclusive(self.state, os.O_DIRECTORY) as acquired:
                    self.assertTrue(acquired)
                    ident = save_pairing()
                    await status_is("pairing")
                    self.assertFalse(active.is_set())
                await asyncio.wait_for(active.wait(), 3)
                self.assertFalse((await status_is("connecting"))["registered"])
                service = h.service
                self.assertEqual(service.describe().register_params()["commands_v2"],
                                 {"system.run": COMMAND_SPECS["system.run"]})
                self.assertFalse(service.run_command("system.run", {})["ok"])
                register.set()
                snapshot = await status_is("registered")
                self.assertTrue(snapshot["registered"])
                self.assertEqual(snapshot["node_id"], ident.node_id)
                self.assertNotIn("fake", json.dumps(snapshot))
                for name in ("file.read", "file.write", "device.health", "device.guide", "custom"):
                    self.assertFalse(service.run_command(name, {})["ok"])
                runner.assert_not_called()
                params = {"command": "id -u"}
                self.assertTrue(service.run_command("system.run", params, 2300)["ok"])
                runner.assert_called_once_with(params, 2300)
                with host.exclusive(self.state, os.O_DIRECTORY) as acquired:
                    self.assertFalse(acquired)
                revoke.set()
                self.assertFalse((await status_is("unpaired"))["registered"])
                self.assertFalse(service.run_command("system.run", {})["ok"])
                self.assertFalse((self.state / config.PAIRING_FILE).exists())
                self.assertEqual(seen_ids, [ident.node_id])
            finally:
                register.set()
                revoke.set()
                h.stop()
                await asyncio.wait_for(task, 3)

    async def test_restart_reuses_pairing_and_reports_sdk_backoff(self):
        ident = save_pairing()
        original = (self.state / config.PAIRING_FILE).read_bytes()
        self.enterContext(patch.object(tls, "client_context"))
        self.enterContext(patch.object(muse_api, "fetch_vms_with_status", return_value=([], 503)))
        for _ in range(2):
            h = host.Host(self.state)
            task = asyncio.create_task(h.run())
            try:
                async with asyncio.timeout(3):
                    while h.status()["state"] != "disconnected":
                        await asyncio.sleep(0.01)
                self.assertEqual(h.status(), {"state": "disconnected", "registered": False,
                                              "node_id": ident.node_id})
            finally:
                h.stop()
                await asyncio.wait_for(task, 3)
            self.assertEqual((self.state / config.PAIRING_FILE).read_bytes(), original)

    async def test_wrong_identity_and_invalid_pairing_remain_recoverable(self):
        save_pairing()
        id_file = self.state / config.IDENTITY_FILE
        id_file.write_text("{}")
        h = host.Host(self.state)
        with self.assertRaisesRegex(host.StateError, "identity"):
            await h._run_saved()
        self.assertEqual(id_file.read_text(), "{}")
        config.save_json(config.PAIRING_FILE, {})
        with self.assertRaisesRegex(host.StateError, "tokens"):
            await h._run_saved()


@unittest.skipIf(os.geteuid() == 0, "requires a non-root service UID")
class CliTests(WithState, unittest.TestCase):
    def test_sigterm_with_an_active_sdk_shell_call_exits_before_the_reply(self):
        save_pairing()
        runner_path = self.tmp / "runner.sock"
        with patch.dict(os.environ, AMUSED_RUNNER_SOCKET=str(runner_path)), socket.socket(socket.AF_UNIX) as runner:
            runner.bind(str(runner_path))
            runner.listen()
            runner.settimeout(4)
            daemon = multiprocessing.get_context("spawn").Process(target=serve_fixture_with_shell_invoke)
            daemon.start()
            try:
                with runner.accept()[0] as conn:
                    conn.settimeout(2)
                    self.assertEqual(recv_frame(conn)[0], {"method": "shell.reserve"})
                    send_frame(conn, {"ready": True})
                    self.assertEqual(recv_frame(conn)[0]["method"], "system.run")
                    self.assertTrue(read_status(self.socket)["registered"])
                    daemon.terminate()
                    daemon.join(2)
                    self.assertEqual(daemon.exitcode, 0)
                    self.assertEqual(conn.recv(1), b"")
                self.assertFalse(self.socket.exists())
                with host.exclusive(self.state / "service.lock", os.O_RDWR) as acquired:
                    self.assertTrue(acquired)
            finally:
                if daemon.is_alive():
                    daemon.kill()
                    daemon.join()
                daemon.close()

    def test_unpaired_status_and_sigterm_release_service_lock_and_socket(self):
        self.enterContext(contextlib.redirect_stdout(io.StringIO()))
        identities = []
        for _ in range(2):
            daemon = subprocess.Popen([sys.executable, "-m", "amused.cli", "serve"],
                                      stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
            try:
                deadline = time.monotonic() + 5
                while not self.socket.exists() and daemon.poll() is None and time.monotonic() < deadline:
                    time.sleep(0.01)
                self.assertIsNone(daemon.poll())
                self.assertEqual(cli.main(["status"]), 0)
                snapshot = read_status(self.socket)
                self.assertEqual(snapshot["state"], "unpaired")
                self.assertIsInstance(snapshot["node_id"], str)
                identities.append(snapshot["node_id"])
                with contextlib.redirect_stderr(io.StringIO()) as err:
                    self.assertEqual(cli.main(["serve"]), 1)
                    self.assertIn("another daemon", err.getvalue())
            finally:
                daemon.terminate()
                try:
                    _, error = daemon.communicate(timeout=5)
                except subprocess.TimeoutExpired:
                    daemon.kill()
                    daemon.communicate()
                    raise
            self.assertEqual(daemon.returncode, 0, error)
            self.assertFalse(self.socket.exists())
        self.assertEqual(identities[0], identities[1])
