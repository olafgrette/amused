import asyncio
import contextlib
import errno
import io
import json
import multiprocessing
import os
import signal
import socket
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

from musegadget import config, identity, link_client, muse_api, service as sdk_service, tls
from musegadget.executor import COMMAND_SPECS
from musegadget.link_client import HttpStream, LinkSession, MessageDecoder, Outcome, encode_message
from musegadget.pair import PairOutcome, PairResult

from amused import cli, host
from amused.broker import read_status, serve_local
from amused.rpc_client import RpcClient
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
            "AMUSED_PROVIDER_CONFIG": str(self.tmp / "providers.json"),
            "AMUSED_SDK_TOKEN": TEST_TOKEN,
            config.STATE_DIR_ENV: str(self.state),
            config.SDK_TOKEN_ENV: "",
        }))


class PairTests(WithState, unittest.TestCase):
    @unittest.skipIf(os.geteuid() == 0, "requires a non-root service UID")
    def test_local_pair_cli_explains_idless_record_and_preserves_existing_state(self):
        save_pairing()
        pairing_path = self.state / config.PAIRING_FILE
        legacy = config.load_json(config.PAIRING_FILE)
        del legacy["node_id"]
        with patch.object(host, "_token_for_pairing") as provision:
            for record, detail in ((legacy, host.NO_NODE_ID_RECOVERY),
                                   ({**legacy, "node_id": ""}, "a pairing record already exists"),
                                   ({**legacy, "refresh_token": ""}, "a pairing record already exists")):
                config.save_json(config.PAIRING_FILE, record)
                original = pairing_path.read_bytes()
                for busy in (False, True):
                    with self.subTest(detail=detail, busy=busy):
                        lock = host.exclusive(self.state, os.O_DIRECTORY) if busy else contextlib.nullcontext()
                        with lock, contextlib.redirect_stderr(io.StringIO()) as error:
                            self.assertEqual(cli.main(["pair"]), 1)
                        self.assertEqual(error.getvalue().strip(), f"amused: {detail}")
                        self.assertEqual(pairing_path.read_bytes(), original)
            pairing_path.chmod(0o640)
            with patch.object(config, "load_json") as read, contextlib.redirect_stderr(io.StringIO()) as error:
                self.assertEqual(cli.main(["pair"]), 1)
            self.assertIn("private file", error.getvalue())
            read.assert_not_called()
            provision.assert_not_called()

    def test_interrupted_sdk_record_survives_local_pair(self):
        interrupted = self.state / ".pairing.next"
        interrupted.touch(mode=0o600)
        interrupted.write_bytes(b"interrupted setup")
        with self.assertRaisesRegex(host.StateError, "interrupted SDK state"):
            host.pair(self.state)
        self.assertEqual(list(self.state.iterdir()), [interrupted])
        self.assertEqual(interrupted.read_bytes(), b"interrupted setup")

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

    @unittest.skipIf(os.geteuid() == 0, "requires a non-root service UID")
    def test_sdk_owned_directory_is_refused_before_pair_or_service_can_sweep_it(self):
        stock = self.tmp / "stock"
        with patch.object(config, "DEFAULT_STATE_DIR", stock), patch.dict(os.environ, AMUSED_STATE_DIR=str(stock)):
            with self.assertRaisesRegex(host.StateError, "dedicated AMuseD directory"):
                host.prepare_state()
        self.assertFalse(stock.exists())

        marker = self.state / config.OWNED_MARK_FILE
        marker.touch(mode=0o600)
        receipt = self.state / "commissioning.json"
        receipt.write_text("previous receipt")
        for path in (self.state, self.state / "amused"):
            with patch.dict(os.environ, AMUSED_STATE_DIR=str(path)):
                with self.assertRaisesRegex(host.StateError, "dedicated AMuseD directory"):
                    host.prepare_state()
        self.assertFalse((self.state / "amused").exists())
        self.assertEqual(receipt.read_text(), "previous receipt")
        self.assertTrue(marker.exists())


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
        loop = asyncio.get_running_loop()
        save_json = config.save_json

        def save(name, data, directory):
            with host.exclusive(self.state / config.OWNER_LOCK_FILE, os.O_RDWR) as acquired:
                self.assertFalse(acquired)
            if disk_full:
                loop.call_soon_threadsafe(failed.set)
                raise OSError(errno.ENOSPC, "No space left on device")
            save_json(name, data, directory)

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
        rotated = config.load_json(config.PAIRING_FILE)
        self.assertEqual(rotated["refresh_token"], "new-refresh")
        self.assertEqual(rotated["pairing_id"], config.pairing_owner(saved))

    async def test_rotation_retries_directory_sync_after_rename_unless_record_changes(self):
        for replace_while_waiting in (False, True):
            with self.subTest(replace_while_waiting=replace_while_waiting):
                svc = host.ShellService(save_pairing(), None)
                saved = config.load_json(config.PAIRING_FILE)
                tokens = {"access_token": "new-access", "refresh_token": "new-refresh"}
                replacement = {**saved, "pairing_id": config.pairing_owner(saved), "refresh_token": "later-refresh"}
                sync = os.fsync
                save = config.save_json
                dir_stat = self.state.stat()
                sync_attempts = []

                def fail_first_directory_sync(fd):
                    if os.path.samestat(os.fstat(fd), dir_stat):
                        with host.exclusive(self.state / config.OWNER_LOCK_FILE, os.O_RDWR) as acquired:
                            self.assertFalse(acquired)
                        sync_attempts.append(config.load_json(config.PAIRING_FILE))
                        if len(sync_attempts) == 1:
                            raise OSError(errno.EIO, "directory sync failed")
                    sync(fd)

                async def on_retry(service, seconds):
                    self.assertIn("directory sync failed", service.persistence_error)
                    if replace_while_waiting:
                        with config.owner_lock():
                            save(config.PAIRING_FILE, replacement)

                with patch.object(muse_api, "refresh_device_token", return_value=(tokens, 200)) as refresh, \
                        patch.object(config, "save_json", wraps=save) as write, \
                        patch.object(os, "fsync", side_effect=fail_first_directory_sync), \
                        patch.object(host.Service, "_sleep", on_retry):
                    result = await svc._maybe_refresh(saved, force=True)
                refresh.assert_called_once()
                write.assert_called_once()
                self.assertIsNone(svc.persistence_error)
                self.assertEqual(sync_attempts[0]["refresh_token"], tokens["refresh_token"])
                if replace_while_waiting:
                    self.assertIsNone(result)
                    self.assertEqual(len(sync_attempts), 1)
                    self.assertEqual(config.load_json(config.PAIRING_FILE), replacement)
                else:
                    self.assertEqual(sync_attempts, [result, result])
                    self.assertEqual(config.load_json(config.PAIRING_FILE), result)

    async def test_changed_record_ends_rotation_retry_without_overwriting_current_tokens(self):
        svc = host.ShellService(save_pairing(), None)
        saved = config.load_json(config.PAIRING_FILE)
        # Another writer can rotate tokens for the very same owner.
        saved["pairing_id"] = "a" * 32
        with config.owner_lock():
            config.save_json(config.PAIRING_FILE, saved)
        current = {**saved, "refresh_token": "updated-by-another-writer"}
        tokens = {"access_token": "stale-access", "refresh_token": "stale-refresh"}
        save_json = config.save_json

        async def replace_while_waiting(service, seconds):
            with config.owner_lock():
                save_json(config.PAIRING_FILE, current)

        with patch.object(muse_api, "refresh_device_token", return_value=(tokens, 200)) as refresh, \
                patch.object(config, "save_json", side_effect=OSError(errno.ENOSPC, "disk full")) as writes, \
                patch.object(host.Service, "_sleep", replace_while_waiting):
            result = await svc._maybe_refresh(saved, force=True)
        self.assertIsNone(result)
        self.assertIsNone(svc.persistence_error)
        self.assertEqual(config.load_json(config.PAIRING_FILE), current)
        refresh.assert_called_once()
        writes.assert_called_once()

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
        config.save_json(config.ERROR_REPORT_FILE, {"pending": {"kind": "crash"}})
        config.save_json("commissioning.json", {"previous": "receipt"})
        with patch.object(muse_api, "refresh_device_token", return_value=(None, 401)):
            result = await svc._maybe_refresh(config.load_json(config.PAIRING_FILE), force=True)
        self.assertIsNone(result)
        self.assertFalse((self.state / config.PAIRING_FILE).exists())
        self.assertFalse((self.state / config.ERROR_REPORT_FILE).exists())
        self.assertEqual(config.load_json("commissioning.json"), {"previous": "receipt"})

    async def test_refresh_that_finishes_after_replacement_cannot_save_or_revoke(self):
        svc = host.ShellService(save_pairing(), None)
        saved = config.load_json(config.PAIRING_FILE)
        for response in ((None, 401), ({"access_token": "obsolete", "refresh_token": "obsolete"}, 200)):
            with self.subTest(status=response[1]):
                with config.owner_lock():
                    config.save_json(config.PAIRING_FILE, saved)

                def replace_during_refresh(*args):
                    config.save_pairing({**saved, "access_token": "replacement"})
                    config.save_json(config.ERROR_REPORT_FILE, {"pending": {"kind": "new owner's report"}})
                    return response

                with patch.object(muse_api, "refresh_device_token", side_effect=replace_during_refresh):
                    self.assertIsNone(await svc._maybe_refresh(saved, force=True))
                current = config.load_json(config.PAIRING_FILE)
                self.assertEqual(current["access_token"], "replacement")
                self.assertNotEqual(config.pairing_owner(current), config.pairing_owner(saved))
                self.assertEqual(config.load_json(config.ERROR_REPORT_FILE)["pending"]["kind"], "new owner's report")

    async def test_rejection_of_earlier_tokens_keeps_same_owners_rotated_record(self):
        svc = host.ShellService(save_pairing(), None)
        saved = config.load_json(config.PAIRING_FILE)
        rotated = {**saved, "pairing_id": config.pairing_owner(saved), "refresh_token": "current-refresh"}

        def rotate_during_refresh(*args):
            with config.owner_lock():
                config.save_json(config.PAIRING_FILE, rotated)
            return None, 401

        with patch.object(muse_api, "refresh_device_token", side_effect=rotate_during_refresh):
            self.assertIsNone(await svc._maybe_refresh(saved, force=True))
        self.assertEqual(config.load_json(config.PAIRING_FILE), rotated)

    async def test_stored_homelink_id_used_for_rotation_and_registration(self):
        ident = save_pairing()
        saved = config.load_json(config.PAIRING_FILE)
        node_id = "homelink-" + ident.suffix
        saved.update(node_id=node_id, access_token_saved_at=0, pairing_id="a" * 32)
        with config.owner_lock():
            config.save_json(config.PAIRING_FILE, saved)
        h = host.Host(self.state)
        observed = []

        async def run_link(session, stop):
            observed.append((session._device.node_id, h.status()["node_id"]))
            h.stop()
            return Outcome.STOPPED

        vm = {"vm_id": "fixture", "vm_name": "fixture", "vm_auth_token": "fixture"}
        tokens = {"access_token": "new-access", "refresh_token": "new-refresh"}
        with patch.object(tls, "client_context"), patch.object(LinkSession, "run", run_link), \
                patch.object(muse_api, "fetch_vms_with_status", return_value=([vm], 200)), \
                patch.object(muse_api, "refresh_device_token", return_value=(tokens, 200)) as refresh:
            async with asyncio.timeout(3):
                await h.run()
        self.assertEqual(refresh.call_args.args[1], node_id)
        self.assertEqual(observed, [(node_id, node_id)])
        rotated = config.load_json(config.PAIRING_FILE)
        self.assertEqual(rotated["pairing_id"], saved["pairing_id"])
        self.assertEqual(rotated["node_id"], node_id)

    async def test_missing_node_id_preserves_pairing_and_explains_recovery(self):
        save_pairing()
        saved = config.load_json(config.PAIRING_FILE)
        del saved["node_id"]
        with config.owner_lock():
            config.save_json(config.PAIRING_FILE, saved)
        h = host.Host(self.state)
        with patch.object(host, "ShellService") as service:
            with self.assertRaisesRegex(host.StateError, "no node id.*Move pairing.json to private storage.*amused pair"):
                await h._run_saved()
            service.assert_not_called()
        self.assertEqual(config.load_json(config.PAIRING_FILE), saved)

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
                                              "node_id": ident.node_id, "catalog": {
                                                  "local": ["system.run"], "acknowledged": [],
                                                  "synchronized": False}})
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


class PublicationTests(WithState, unittest.IsolatedAsyncioTestCase):
    class Link:
        """In-memory control frames. LinkSession owns its real reader and teardown."""

        def __init__(self):
            self.inbound = asyncio.Queue()
            self.outbound = asyncio.Queue()
            self.decoder = MessageDecoder()

        async def recv(self):
            value = await self.inbound.get()
            if value is None:
                raise EOFError
            return encode_message(value)

        async def send(self, data):
            for message in self.decoder.feed(data):
                self.outbound.put_nowait(message)

        async def close(self):
            self.inbound.put_nowait(None)

    class Provider:
        closed = False
        namespaces = {"test"}

        def __init__(self):
            self.received = []
            self.waiting = asyncio.Event()
            self.writer = asyncio.Event()
            self.writer.set()

        async def call(self, method, params, *, timeout, before_send):
            self.waiting.set()
            await self.writer.wait()
            before_send()
            self.received.append((method, params.copy()))
            return {"answer": 42}

    def use_links(self, *links):
        transport = SimpleNamespace(
            start_stream_request=lambda *a, **kw: SimpleNamespace(stream_id=1, frames=[]),
            encrypt_body_chunk=lambda stream, data, **kw: [data],
            decrypt_frame=lambda data: SimpleNamespace(
                stream_id=1, kind="data", value=SimpleNamespace(data=data, end_body=False)),
        )
        self.enterContext(patch.object(LinkSession, "_open", AsyncMock(side_effect=links)))
        self.enterContext(patch.object(LinkSession, "_handshake", AsyncMock(return_value=transport)))
        self.enterContext(patch.object(LinkSession, "_read_muse_name", AsyncMock()))

    async def test_new_owner_ends_local_routing_and_must_pass_host_identity_checks(self):
        ident = save_pairing()
        h = host.Host(self.state)
        api = host.OperatorAPI(h)
        provider = self.Provider()
        provider.writer.clear()
        h.providers.replace(provider, {"commands": {"test.answer": {"description": "Return an integer"}}})
        old, new = self.Link(), self.Link()
        self.use_links(old, new)
        self.enterContext(patch.object(sdk_service, "OWNER_POLL_S", 0.02))
        self.enterContext(patch.object(host, "POLL_SECONDS", 0.01))
        self.enterContext(patch.object(host, "STATE_RETRY_SECONDS", 0.01))
        self.enterContext(patch.object(tls, "client_context"))
        vm = {"vm_id": "fixture", "vm_name": "fixture", "vm_auth_token": "fixture"}
        fetch = self.enterContext(patch.object(muse_api, "fetch_vms_with_status", return_value=([vm], 200)))
        saved = config.load_json(config.PAIRING_FILE)
        async with asyncio.timeout(3):
            task = asyncio.create_task(h.run())
            try:
                register = await old.outbound.get()
                old.inbound.put_nowait({"id": register["id"], "ok": True})
                await h.service.shell.session.registered.wait()
                self.assertIs(api.session(), h.service.shell.session)
                call = asyncio.create_task(asyncio.to_thread(h.service.run_command, "test.answer", {}, 1000))
                await provider.waiting.wait()

                # Change owner before the waiting provider acquires its writer.
                wrong_id = f"gadget-{int(ident.suffix, 16) ^ 1:06x}"
                config.save_pairing({**saved, "node_id": wrong_id})
                self.assertFalse(h.status()["registered"])
                with self.assertRaisesRegex(host.RpcError, "not registered"):
                    api.session()
                provider.writer.set()
                self.assertIn("unavailable", (await call)["error"])
                self.assertEqual(provider.received, [])
                while h.status()["state"] != "error":
                    await asyncio.sleep(0.005)
                self.assertIn("does not match its identity", h.status()["detail"])
                fetch.assert_called_once()

                config.save_pairing({**saved, "node_id": "homelink-" + ident.suffix})
                register = await new.outbound.get()
                new.inbound.put_nowait({"id": register["id"], "ok": True})
                await h.service.shell.session.registered.wait()
                self.assertEqual(h.status()["node_id"], "homelink-" + ident.suffix)
                self.assertTrue(h.status()["registered"])
            finally:
                h.stop()
                provider.writer.set()
                await task

    async def test_sdk_session_admission_reconnect_and_fast_restart(self):
        h = host.Host(self.state)
        h.identity = save_pairing()
        h.service = host.ShellService(h.identity, None, h.providers)
        first, second = self.Link(), self.Link()
        self.use_links(first, second)
        self.enterContext(patch.object(host, "HEALTHY_SESSION_S", 0.06))
        self.enterContext(patch.object(host, "CATALOG_COALESCE_S", 0.02))
        vm = {"vm_id": "fixture", "vm_name": "fixture", "vm_auth_token": "fixture"}
        description = {"commands": {"test.answer": {"description": "Return an integer"}}}
        original, replacement = self.Provider(), self.Provider()
        h.providers.replace(original, description)
        both = ["system.run", "test.answer"]
        invoke = {"id": "i", "method": "link.invoke", "command": "test.answer",
                  "params": {"x": 1}, "timeout_ms": 1000}

        async with asyncio.timeout(3), asyncio.TaskGroup() as tasks:
            pairing = config.load_json(config.PAIRING_FILE)
            link = tasks.create_task(h.service._session(vm, pairing))
            register = await first.outbound.get()
            self.assertEqual(sorted(register["params"]["commands_v2"]), both)
            self.assertEqual(h.status()["catalog"], {"local": both, "acknowledged": [],
                                                     "synchronized": False})
            # Replace the description after registration was sent, before its ACK.
            h.providers.replace(original, {"commands": {"test.answer": {"description": "Changed"}}})
            first.inbound.put_nowait({"id": register["id"], "ok": True})
            first.inbound.put_nowait(invoke)
            self.assertIn("unavailable", (await first.outbound.get())["error"])
            self.assertEqual(original.received, [])
            self.assertEqual(h.status()["catalog"], {"local": both, "acknowledged": both,
                                                     "synchronized": False})

            h.providers.withdraw(original)
            self.assertEqual(h.status()["catalog"]["local"], ["system.run"])
            first.inbound.put_nowait(invoke)
            self.assertIn("unavailable", (await first.outbound.get())["error"])
            h.providers.replace(replacement, description)
            first.inbound.put_nowait(invoke)
            self.assertEqual(await first.outbound.get(), {"method": "link.result", "id": "i",
                                                         "ok": True, "payload": {"answer": 42}})
            self.assertEqual(len(replacement.received), 1)
            method, params = replacement.received[0]
            self.assertEqual((method, params["command"], params["args"]),
                             ("provider.invoke", "test.answer", {"x": 1}))
            self.assertTrue(0 < params["timeout_ms"] <= 1000)
            await asyncio.sleep(0.09)
            self.assertFalse(link.done())
            self.assertTrue(h.status()["catalog"]["synchronized"])

            # Time in the SDK worker-to-loop handoff consumes the local budget.
            submit = asyncio.run_coroutine_threadsafe

            def delayed_submit(coro, loop):
                time.sleep(0.02)
                return submit(coro, loop)

            with patch.object(asyncio, "run_coroutine_threadsafe", delayed_submit):
                expired = await asyncio.to_thread(h.service.run_command, "test.answer", {}, 5)
            self.assertIn("unavailable", expired["error"])
            self.assertEqual(len(replacement.received), 1)

            # A callback left waiting on a provider writer retains this session's ACK.
            replacement.writer.clear()
            replacement.waiting.clear()
            delayed = tasks.create_task(asyncio.to_thread(h.service.run_command, "test.answer", {}, 1000))
            await replacement.waiting.wait()
            stream = HttpStream()
            stream.ready.set_result(None)
            h.service.shell.session._streams[3] = stream
            h.providers.replace(self.Provider(), {"commands": {"test.new": {"description": "Another command"}}})
            outcome, lasted = await link
            self.assertIs(outcome, Outcome.CLOSED)
            self.assertGreaterEqual(lasted, host.HEALTHY_SESSION_S)
            with self.assertRaisesRegex(ConnectionError, "session ended"):
                await anext(stream)
            self.assertEqual(h.status()["catalog"]["acknowledged"], [])

            new_link = tasks.create_task(h.service._session(vm, pairing))
            new_register = await second.outbound.get()
            self.assertEqual(sorted(new_register["params"]["commands_v2"]), both + ["test.new"])
            second.inbound.put_nowait({"id": new_register["id"], "ok": True})
            await h.service.shell.session.registered.wait()
            self.assertTrue(h.status()["catalog"]["synchronized"])
            replacement.writer.set()
            self.assertIn("unavailable", (await delayed)["error"])
            self.assertEqual(len(replacement.received), 1)

            # Continuous changes cannot reset the timer. A revocation arriving
            # during the planned WebSocket close must reach the SDK service loop.
            async def revoke_on_close():
                second.inbound.put_nowait({"event": "link.unpaired"})
                second.inbound.put_nowait(None)

            second.close = revoke_on_close
            revision = 0
            while not new_link.done():
                revision += 1
                h.providers.replace(replacement, {"commands": {"test.answer": {"description": str(revision)}}})
                await asyncio.sleep(0.005)
            outcome, lasted = await new_link
            self.assertIs(outcome, Outcome.UNPAIRED)
            self.assertGreaterEqual(lasted, host.HEALTHY_SESSION_S)
            self.assertEqual(h.status()["catalog"]["acknowledged"], [])

    async def test_sdk_envelope_validation_includes_exact_metadata_and_framing(self):
        h = host.Host(self.state)
        h.identity = save_pairing()
        h.service = host.ShellService(h.identity, None, h.providers)
        h.service.display_name = 'lab "α"'
        peer = self.Provider()
        spec = {"description": "α", "required": {}, "optional": {}}
        commands = {"test.answer": spec}
        device = h.service.describe()
        device.commands.update(commands)
        size = len(encode_message(device.register_message("0" * 36)))
        spec["description"] += "x" * (host.MAX_CONTROL_MESSAGE_BYTES - size)
        self.assertEqual(len(encode_message(device.register_message("0" * 36))), host.MAX_CONTROL_MESSAGE_BYTES)
        h.providers.replace(peer, {"commands": commands})
        spec["description"] += "x"
        with self.assertRaisesRegex(ValueError, "control message budget"):
            h.providers.validate_registration(commands)

    async def test_sdk_registration_rejection_recovers_previous_subset_then_revised_provider(self):
        h = host.Host(self.state)
        h.identity = save_pairing()
        h.service = host.ShellService(h.identity, None, h.providers)
        original, refused, fallback, revised = [self.Link() for _ in range(4)]
        self.use_links(original, refused, fallback, revised)
        self.enterContext(patch.object(host, "HEALTHY_SESSION_S", 0))
        self.enterContext(patch.object(host, "CATALOG_COALESCE_S", 0.01))
        self.enterContext(patch.object(tls, "client_context"))
        vm = {"vm_id": "fixture", "vm_name": "fixture", "vm_auth_token": "fixture", "is_default": True}
        self.enterContext(patch.object(muse_api, "fetch_vms_with_status", return_value=([vm], 200)))
        delays = []

        async def sleep(seconds):
            delays.append(seconds)

        self.enterContext(patch.object(h.service, "_sleep", sleep))
        keep, remove, change = self.Provider(), self.Provider(), self.Provider()
        h.providers.replace(keep, {"commands": {"test.keep": {"description": "Keep", "timeout_ms": 200}}})
        h.providers.replace(remove, {"commands": {"test.remove": {"description": "Remove"}}})
        async with asyncio.timeout(3), asyncio.TaskGroup() as tasks:
            service = tasks.create_task(h.service.run())
            register = await original.outbound.get()
            original.inbound.put_nowait({"id": register["id"], "ok": True})
            await h.service.shell.session.registered.wait()
            h.providers.replace(change, {"commands": {"test.new": {"description": "First"}}})
            register = await refused.outbound.get()
            self.assertEqual(set(register["params"]["commands_v2"]), {"system.run", "test.keep", "test.remove", "test.new"})
            h.providers.withdraw(remove)
            refused.inbound.put_nowait({"id": register["id"], "error": "fixture rejection"})

            register = await fallback.outbound.get()
            advertised = register["params"]["commands_v2"]
            self.assertEqual(set(advertised), {"system.run", "test.keep"})
            self.assertEqual(advertised["test.keep"]["timeout_ms"], 200 + host.TIMEOUT_GRACE_MS)
            self.assertLess(delays[-1], 15)  # A catalog NACK is not an HTTP authentication failure.
            fallback.inbound.put_nowait({"id": register["id"], "ok": True})
            await h.service.shell.session.registered.wait()
            self.assertEqual(h.status()["catalog"], {
                "local": ["system.run", "test.keep", "test.new"],
                "acknowledged": ["system.run", "test.keep"], "synchronized": False,
                "rejected": {"commands": ["test.new"], "reason": "Muse rejected link.register"}})
            fallback.inbound.put_nowait({"id": "i", "method": "link.invoke", "command": "test.keep",
                                         "params": {}, "timeout_ms": advertised["test.keep"]["timeout_ms"]})
            self.assertTrue((await fallback.outbound.get())["ok"])
            self.assertTrue(0 < keep.received[0][1]["timeout_ms"] <= 200)
            await asyncio.sleep(0.03)
            self.assertIs(h.service.shell.session._ws, fallback)

            h.providers.replace(change, {"commands": {"test.new": {"description": "Revised"}}})
            register = await revised.outbound.get()
            advertised = register["params"]["commands_v2"]
            self.assertEqual(set(advertised), {"system.run", "test.keep", "test.new"})
            self.assertEqual(advertised["test.new"]["description"], "Revised")
            revised.inbound.put_nowait({"id": register["id"], "ok": True})
            await h.service.shell.session.registered.wait()
            self.assertTrue(h.status()["catalog"]["synchronized"])
            self.assertNotIn("rejected", h.status()["catalog"])
            h.stop()
            await service

    async def test_sdk_http_and_transport_errors_keep_provider_candidate(self):
        svc = host.ShellService(save_pairing(), None)
        svc.shell.providers.replace(self.Provider(), {"commands": {"test.keep": {"description": "Keep"}}})
        self.use_links(link_client._UpgradeRejected(401), link_client._UpgradeRejected(403), ConnectionError())
        vm = {"vm_id": "fixture", "vm_name": "fixture", "vm_auth_token": "fixture"}
        pairing = config.load_json(config.PAIRING_FILE)
        for expected in (Outcome.AUTH_REJECTED, Outcome.FORBIDDEN, Outcome.CLOSED):
            self.assertIs((await svc._session(vm, pairing))[0], expected)
            self.assertEqual(set(svc.shell.specs()), {"test.keep", "system.run"})
            self.assertEqual(svc.shell.rejected, {})

    async def test_commissioning_retries_capacity_decision_when_identity_becomes_available(self):
        h = host.Host(self.state)
        api = host.OperatorAPI(h)
        h.on_identity_available = api.retry_descriptions
        self.enterContext(patch.object(host, "POLL_SECONDS", 0.005))
        description = {"commands": {"test.big": {"description": "a" * (host.MAX_CONTROL_MESSAGE_BYTES - 2000)}}}

        async def answer(client):
            request = await client.next_notification()
            self.assertEqual(request["method"], "provider.describe")
            await client.send({"jsonrpc": "2.0", "id": request["id"], "result": description})

        async with asyncio.timeout(4), serve_local(self.socket, h.status, api=api,
                                                  provider_grants={os.getuid(): {"test"}}):
            task = asyncio.create_task(h.run())
            try:
                async with RpcClient(self.socket, role="provider", timeout=2) as client:
                    for attempt in range(2):
                        with host.exclusive(self.state, os.O_DIRECTORY) as locked:
                            self.assertTrue(locked)
                            while h.state != "pairing":
                                await asyncio.sleep(0.001)
                            if attempt:
                                await client.send({"jsonrpc": "2.0", "method": "provider.commands_changed"})
                            await answer(client)
                            rejected = await client.next_notification()
                            self.assertEqual(rejected["method"], "provider.description_rejected")
                        # No provider notification or reconnect after commissioning releases the lock.
                        h.providers.changed.clear()
                        await answer(client)
                        await h.providers.changed.wait()
                        self.assertIn("test.big", h.status()["catalog"]["local"])
            finally:
                h.stop()
                await task

    async def test_reload_fails_closed_and_keeps_operator_authorization_separate(self):
        path = Path(os.environ["AMUSED_PROVIDER_CONFIG"])
        path.write_text("{bad json")
        signals = {}
        changes = asyncio.Queue()
        loop = asyncio.get_running_loop()
        read_finished = asyncio.Event()
        release_result = asyncio.Event()
        resolve = host._resolve_grants
        account = host.pwd.getpwuid(os.getuid()) if os.getuid() else host.pwd.getpwnam("nobody")

        async def delayed_result(kind, directory, stopped):
            value = await resolve(kind, directory, stopped)
            if kind == "provider" and value.get(account.pw_uid) == {"test"}:
                read_finished.set()
                await release_result.wait()
            return value

        @contextlib.asynccontextmanager
        async def broker(socket_path, status, *, api, operator_uid, provider_grants, on_provider):
            self.assertIsNone(operator_uid)
            self.assertIs(on_provider.__self__, api)
            self.assertIs(api.providers, api.host.providers)
            self.assertEqual(api.retry_descriptions, api.host.on_identity_available)
            self.assertEqual(provider_grants, {})
            # HUP can arrive before the socket's initial ACL work finishes.
            path.write_text(json.dumps({"providers": {account.pw_name: ["test"]}}))
            signals[signal.SIGHUP]()
            yield changes.put_nowait

        async def run(_host):
            await read_finished.wait()
            path.write_text(json.dumps({"providers": {account.pw_name: ["revised"]}}))
            for _ in range(10):
                signals[signal.SIGHUP]()
            release_result.set()
            self.assertEqual(await changes.get(), {account.pw_uid: frozenset({"revised"})})
            path.write_text("[]")
            signals[signal.SIGHUP]()
            self.assertEqual(await changes.get(), {})
            path.unlink()
            signals[signal.SIGHUP]()
            self.assertEqual(await changes.get(), {})

        self.enterContext(patch.object(loop, "add_signal_handler", side_effect=signals.__setitem__))
        self.enterContext(patch.object(loop, "remove_signal_handler", side_effect=signals.pop))
        os.environ.pop("AMUSED_OPERATOR_USER", None)
        self.enterContext(patch.object(host, "_resolve_grants", delayed_result))
        self.enterContext(patch.object(host, "serve_local", broker))
        self.enterContext(patch.object(host.Host, "run", run))
        with self.assertLogs(host.LOG, "ERROR") as logs:
            async with asyncio.timeout(4):
                await host.serve(self.state, self.socket)
        self.assertEqual(len(logs.output), 2)
        self.assertEqual(signals, {})

    async def test_continuous_hup_applies_removals_and_defers_additions(self):
        h = host.Host(self.state)
        pending = asyncio.Queue()
        applied = []
        hup = asyncio.Event()
        initial = {1: {"alpha", "beta"}, 2: {"old"}, 3: set()}

        async def resolve(kind, directory, stopped):
            result = asyncio.get_running_loop().create_future()
            pending.put_nowait(result)
            return await asyncio.wait_for(result, 1)

        async def exercise():
            hup.set()
            result = await pending.get()
            # Every completed read is superseded. A UID, a namespace and an
            # empty provider-role grant can each be removed during the burst.
            for read, expected in (
                ({1: {"alpha", "new"}, 3: set(), 4: {"extra"}}, {1: {"alpha"}, 3: set()}),
                ({1: {"alpha", "beta"}, 2: {"old"}}, {1: {"alpha"}}),
                ({}, {}),
            ):
                hup.set()
                result.set_result(read)
                result = await pending.get()
                self.assertEqual(applied[-1], expected)
            self.assertEqual(len(applied), 3)
            result.set_result({4: {"extra"}})
            while len(applied) < 4:
                await asyncio.sleep(0)
            self.assertEqual(applied[-1], {4: {"extra"}})

        with patch.object(host, "_resolve_grants", resolve), patch.object(h, "run", exercise):
            async with asyncio.timeout(2):
                await host._run_with_reloads(h, self.state, hup, applied.append, initial)

    async def test_development_provider_config_requires_an_explicit_absolute_path(self):
        del os.environ["AMUSED_PROVIDER_CONFIG"]
        loader = self.enterContext(patch.object(host, "read_provider_grants", return_value={7: {"prod"}}))
        self.assertEqual(host._provider_grants(self.state), {})
        loader.assert_not_called()
        self.assertEqual(host._provider_grants(host.DEFAULT_STATE), {7: {"prod"}})
        loader.assert_called_once_with(host.DEFAULT_PROVIDER_CONFIG)
        loader.reset_mock()
        for relative in ("", "providers.json"):
            with patch.dict(os.environ, AMUSED_PROVIDER_CONFIG=relative), self.assertLogs(host.LOG, "ERROR"):
                self.assertEqual(await host._resolve_grants("provider", self.state, asyncio.Event()), {})
        loader.assert_not_called()
        private_path = self.tmp / "private.json"
        with patch.dict(os.environ, AMUSED_PROVIDER_CONFIG=str(private_path)):
            self.assertEqual(host._provider_grants(self.state), {7: {"prod"}})
        loader.assert_called_once_with(private_path)


@unittest.skipIf(os.geteuid() == 0, "requires a non-root service UID")
class CliTests(WithState, unittest.TestCase):
    def test_daemon_reaps_stalled_startup_and_reload_resolvers(self):
        # A fresh interpreter runs NSS. Install the artificial delay only in
        # this fixture's Python path and only for its synthetic account name.
        (self.tmp / "sitecustomize.py").write_text(
            "import os, pwd, time\n"
            "from pathlib import Path\n"
            "original = pwd.getpwnam\n"
            "def lookup(name):\n"
            "    if name == 'stalled-amused-test-account':\n"
            "        root = Path(os.environ['RESOLVER_FIXTURE_DIR'])\n"
            "        (root / 'starting').write_text(str(os.getpid()))\n"
            "        (root / 'starting').replace(root / 'entered')\n"
            "        while not (root / 'release').exists():\n"
            "            time.sleep(0.01)\n"
            "    return original(name)\n"
            "pwd.getpwnam = lookup\n")
        config_path = Path(os.environ["AMUSED_PROVIDER_CONFIG"])
        config_text = '{"providers":{"stalled-amused-test-account":["test"]}}'
        for phase in ("operator", "provider", "reload", "timeout"):
            with self.subTest(phase=phase):
                root = self.tmp / phase
                root.mkdir()
                config_path.write_text(config_text if phase in ("provider", "timeout") else '{"providers":{}}')
                env = {**os.environ, "RESOLVER_FIXTURE_DIR": str(root),
                       "PYTHONPATH": os.pathsep.join([str(self.tmp), os.environ.get("PYTHONPATH", "")])}
                env.pop("AMUSED_OPERATOR_USER", None)
                if phase == "operator":
                    env["AMUSED_OPERATOR_USER"] = "stalled-amused-test-account"
                argv = [sys.executable, "-m", "amused.cli", "serve"]
                if phase == "timeout":
                    argv = [sys.executable, "-c", "from amused import cli, host; "
                            "host.GRANT_LOOKUP_TIMEOUT_S = 1; raise SystemExit(cli.main(['serve']))"]
                daemon = subprocess.Popen(argv, env=env, stderr=subprocess.PIPE, text=True)

                def wait_until(check):
                    until = time.monotonic() + 5
                    while not check():
                        if daemon.poll() is not None:
                            self.fail(daemon.communicate()[1])
                        if time.monotonic() >= until:
                            self.fail(f"{phase} fixture did not become ready")
                        time.sleep(0.01)

                try:
                    if phase == "reload":
                        wait_until(self.socket.exists)
                        self.assertEqual(read_status(self.socket)["state"], "unpaired")
                        config_path.write_text(config_text)
                        daemon.send_signal(signal.SIGHUP)
                    wait_until((root / "entered").exists)
                    resolver = Path("/proc") / (root / "entered").read_text()
                    self.assertNotEqual(resolver.name, str(daemon.pid))
                    for fd in (resolver / "fd").iterdir():
                        with contextlib.suppress(FileNotFoundError):
                            self.assertNotEqual(fd.readlink(), self.state / "service.lock")
                    with host.exclusive(self.state / "service.lock", os.O_RDWR) as acquired:
                        self.assertFalse(acquired)
                    if phase == "timeout":
                        wait_until(self.socket.exists)
                        self.assertFalse(resolver.exists())
                        self.assertEqual(read_status(self.socket)["state"], "unpaired")
                    daemon.terminate()
                    _, error = daemon.communicate(timeout=2)
                    self.assertEqual(daemon.returncode, 0, error)
                    if phase == "timeout":
                        self.assertIn("provider access disabled: account lookup timed out", error)
                    self.assertFalse(resolver.exists())
                    self.assertFalse(self.socket.exists())
                    with host.exclusive(self.state / "service.lock", os.O_RDWR) as acquired:
                        self.assertTrue(acquired)
                finally:
                    (root / "release").touch()
                    if daemon.poll() is None:
                        daemon.kill()
                    daemon.communicate(timeout=2)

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
