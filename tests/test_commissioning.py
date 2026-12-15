import asyncio
import concurrent.futures
import contextlib
import errno
import io
import json
import multiprocessing
import os
import signal
import tempfile
import threading
import unittest
from pathlib import Path
from unittest.mock import patch

from musegadget import config, error_report, muse_api, pair as sdk_pair, tls
from musegadget.ble_setup import Credentials
from musegadget.link_client import LinkSession, Outcome

from amused import commissioning as target, host


class TargetTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.state = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.token = "mgst_" + "A" * 43
        self.enterContext(patch.dict(os.environ, {
            "AMUSED_STATE_DIR": str(self.state), "AMUSED_SDK_TOKEN": self.token,
            config.STATE_DIR_ENV: str(self.state), config.SDK_TOKEN_ENV: "",
            config.CUSTOM_SERVER_HOSTS_ENV: "0",
        }))
        self.attempt = target.new_attempt_id()

    def request(self, op, attempt=None, **fields):
        return target.handle_request(self.state, {
            "op": op, "attempt_id": self.attempt if attempt is None else attempt, **fields,
        })

    def import_request(self, reservation, *, preferred_vm_id=""):
        # Let the pinned SDK construct the record exactly as it does after BLE.
        credentials = Credentials("fixture-access-only", "fixture-refresh-only", "", "", "", "", preferred_vm_id)
        with tempfile.TemporaryDirectory() as stage, patch.dict(os.environ, {config.STATE_DIR_ENV: stage}), \
                patch.object(muse_api, "fetch_vms_with_status", return_value=([{}], 200)):
            sdk_pair._verify_and_save(credentials, lambda write: write(), node_id=reservation["node_id"],
                                      sdk_token=self.token)
            record = config.load_json(config.PAIRING_FILE)
        self.assertRegex(record["pairing_id"], r"^[a-f0-9]{32}$")
        record["access_token_saved_at"] = 0
        return {"op": "import", "attempt_id": reservation["attempt_id"],
                "node_id": reservation["node_id"], "pairing": record}

    def test_empty_state_retries_release_and_fresh_attempt(self):
        self.assertEqual(self.request("attempt-status"), {"attempt_id": self.attempt, "state": "unknown"})
        with patch.dict(os.environ, AMUSED_SDK_TOKEN="private-invalid-token"):
            refusal = self.request("reserve")
            self.assertIn("error", refusal)
            self.assertNotIn("private-invalid-token", str(refusal))
            self.assertEqual(list(self.state.iterdir()), [])
        offer = self.request("reserve")
        self.assertEqual(set(offer), {"attempt_id", "state", "identity", "node_id", "sdk_token",
                                      "gadget_node_ids", "custom_server_hosts"})
        self.assertEqual(offer["node_id"], "gadget-" + offer["identity"]["mac"].replace(":", "")[-6:])
        self.assertTrue(offer["gadget_node_ids"])
        self.assertFalse(offer["custom_server_hosts"])
        self.assertEqual(offer["sdk_token"], self.token)
        self.assertEqual(offer, self.request("reserve"))
        status = {"attempt_id": self.attempt, "state": "pending", "node_id": offer["node_id"]}
        self.assertEqual(self.request("attempt-status"), status)
        for f in self.state.iterdir():
            self.assertEqual(f.stat().st_mode & 0o777, 0o600)
            self.assertEqual(f.stat().st_uid, os.geteuid())
        other = target.new_attempt_id()
        self.assertNotEqual(self.attempt, other)
        self.assertIn("error", self.request("reserve", other))
        self.assertIn("error", self.request("release", other))
        with patch.dict(os.environ, {config.CUSTOM_SERVER_HOSTS_ENV: "1"}):
            self.assertIn("error", self.request("reserve"))
            self.assertEqual(self.request("release"), {**status, "state": "released"})
        for op in ("release", "attempt-status", "reserve"):
            self.assertEqual(self.request(op), {**status, "state": "released"})
        self.assertIn("error", target.handle_request(self.state, self.import_request(offer)))
        next_offer = self.request("reserve", other)
        self.assertEqual(next_offer["identity"], offer["identity"])
        self.assertEqual(next_offer["attempt_id"], other)

    def test_damaged_files_and_existing_pairing_are_preserved(self):
        for name in (config.PAIRING_FILE, config.IDENTITY_FILE, config.SDK_TOKEN_FILE,
                     config.PAIRING_FILE + ".tmp", ".pairing.next", ".pairing.next.tmp", target.JOURNAL):
            with self.subTest(name=name):
                path = self.state / name
                path.touch(mode=0o600)
                path.write_bytes(b"{partial")
                self.assertIn("error", self.request("reserve"))
                self.assertEqual(list(self.state.iterdir()), [path])
                self.assertEqual(path.read_bytes(), b"{partial")
                path.unlink()
        offer = self.request("reserve")
        imported = self.import_request(offer)
        self.assertEqual(target.handle_request(self.state, imported)["state"], "committed")
        before = {p: p.read_bytes() for p in self.state.iterdir()}
        self.assertIn("error", self.request("reserve", target.new_attempt_id()))
        self.assertEqual(before, {p: p.read_bytes() for p in self.state.iterdir()})
        (self.state / config.IDENTITY_FILE).write_text('{"mac":"02:11:22:33:44:55"}')
        self.assertIn("error", self.request("attempt-status"))
        self.assertIn("error", target.handle_request(self.state, imported))

    def test_reserve_retries_brief_unpaired_poll_lock(self):
        with contextlib.ExitStack() as poll:
            self.assertTrue(poll.enter_context(host.exclusive(self.state, os.O_DIRECTORY)))
            with patch.object(host.time, "sleep", side_effect=lambda seconds: poll.close()) as delay:
                self.assertEqual(self.request("reserve")["state"], "pending")
            delay.assert_called_once()

    def test_busy_reserve_validates_legacy_pairing_before_refusing(self):
        ident = host.identity.load_or_create(self.state)
        record = {"access_token": "fixture-access", "refresh_token": "fixture-refresh"}
        with host.exclusive(self.state, os.O_DIRECTORY) as acquired, patch.object(host.time, "sleep"):
            self.assertTrue(acquired)
            config.save_json(config.PAIRING_FILE, {**record, "node_id": "gadget-bad"}, self.state)
            self.assertEqual(self.request("reserve"), {"error": "saved pairing does not match its identity"})
            config.save_json(config.PAIRING_FILE, record, self.state)
            busy = self.request("reserve")
            self.assertIn(config.NO_NODE_ID, busy["error"])
            self.assertIn("back up its private state", busy["error"])
        self.assertEqual(self.request("reserve"), busy)
        self.assertEqual(config.load_json(config.PAIRING_FILE), record)
        self.assertEqual(host._saved_identity(self.state, None), ident)
        self.assertFalse((self.state / target.JOURNAL).exists())

    def test_reserve_preserves_stored_node_for_both_prefixes(self):
        ident = host.identity.load_or_create(self.state)
        for prefix in ("homelink-", "gadget-"):
            record = {"access_token": "fixture-access", "refresh_token": "fixture-refresh",
                      "node_id": prefix + ident.suffix}
            config.save_json(config.PAIRING_FILE, record, self.state)
            self.assertEqual(self.request("reserve"), {"error": "a pairing record already exists"})
            self.assertEqual(config.load_json(config.PAIRING_FILE, self.state), record)

    def test_import_requires_attempt_node_sdk_token_and_valid_sdk_record(self):
        offer = self.request("reserve")
        good = self.import_request(offer, preferred_vm_id="vm/fixture-1")
        record = good["pairing"]
        wrong = "homelink-" + good["node_id"].split("-")[1]
        invalid = [
            {**good, "attempt_id": target.new_attempt_id()}, {**good, "node_id": wrong},
            {**good, "attempt_id": "../fixture"}, {**good, "attempt_id": ["fixture"]},
            {**good, "pairing": {**record, "node_id": wrong}},
            {**good, "pairing": {**record, "token_type": "user"}},
            {**good, "pairing": {**record, "sdk_token_hint": "incorrect"}},
            {**good, "pairing": {**record, "refresh_token": ""}},
            {**good, "pairing": {**record, "access_token_saved_at": float("nan")}},
            {**good, "pairing": {**record, "noise_host": "not-muse.invalid"}},
            {**good, "pairing": {**record, "api_url_v2": "https://not-muse.invalid"}},
            {**good, "pairing": {**record, target.ATTEMPT_KEY: self.attempt}},
            {**good, "pairing": {**record, "extra": True}},
            {"op": "reserve", "attempt_id": self.attempt, "sdk_token": self.token},
        ]
        for request in invalid:
            refusal = target.handle_request(self.state, request)
            self.assertEqual(set(refusal), {"error"})
            for value in (self.token, record["access_token"], record["refresh_token"]):
                self.assertNotIn(value, str(refusal))
        token_path = self.state / config.SDK_TOKEN_FILE
        token_path.write_text("mgst_" + "C" * 42 + "A")
        self.assertIn("error", target.handle_request(self.state, good))
        self.assertIn("error", self.request("reserve"))
        self.assertEqual(self.request("attempt-status")["state"], "pending")
        self.assertFalse((self.state / config.PAIRING_FILE).exists())
        self.assertNotIn(record["refresh_token"], (self.state / target.JOURNAL).read_text())

    def test_optional_fields_checked_on_import_and_crash_recovery(self):
        request = self.import_request(self.request("reserve"), preferred_vm_id="~" * 64)
        path = self.state / config.PAIRING_FILE
        for field, invalid in (
            ("pairing_id", [None, 7, "", "a" * 31, "A" * 32, "token-" + "a" * 32]),
            ("preferred_vm_id", [None, 7, "", "a" * 65, "a b", "a\n", "a\x7f", "é"]),
            ("unknown", [True]),
        ):
            for value in invalid:
                with self.subTest(field=field, value=value):
                    record = {**request["pairing"], field: value}
                    self.assertEqual(target.handle_request(self.state, {**request, "pairing": record}),
                                     {"error": "invalid target pairing record"})
                    self.assertFalse(path.exists())
                    config.save_json(config.PAIRING_FILE, {**record, target.ATTEMPT_KEY: self.attempt}, self.state)
                    self.assertEqual(self.request("attempt-status"),
                                     {"error": "pairing conflicts with the pending commissioning attempt"})
                    self.assertFalse(config.load_json(target.JOURNAL)["closed"])
                    path.unlink()
        self.assertEqual(target.handle_request(self.state, request)["state"], "committed")
        self.assertEqual(config.load_json(config.PAIRING_FILE), {**request["pairing"], target.ATTEMPT_KEY: self.attempt})

    def test_legacy_commissioning_import_recovered_with_original_node(self):
        offer = self.request("reserve")
        journal = config.load_json(target.JOURNAL)
        node = "homelink-" + offer["node_id"].split("-")[1]
        journal["pending"]["node_id"] = node
        config.save_json(target.JOURNAL, journal)
        request = self.import_request({**offer, "node_id": node})
        del request["pairing"]["pairing_id"]  # The earlier SDK's issued record.
        self.interrupt_import(request, before_rename=False)
        receipt = {"state": "committed", "attempt_id": self.attempt, "node_id": node}
        self.assertEqual(self.request("attempt-status"), receipt)
        self.assertEqual(self.request("reserve"), receipt)
        saved = config.load_json(config.PAIRING_FILE)
        self.assertEqual(saved, {**request["pairing"], target.ATTEMPT_KEY: self.attempt})
        rotated = {**saved, "pairing_id": config.pairing_owner(saved), "refresh_token": "rotated-refresh"}
        config.save_json(config.PAIRING_FILE, rotated)
        self.assertIsNone(target.recover_for_host(self.state, rotated))
        for bad in ({"pairing_id": ["bad"]}, {"preferred_vm_id": "bad id"}):
            damaged = {**rotated, **bad}
            config.save_json(config.PAIRING_FILE, damaged)
            with self.assertRaisesRegex(host.StateError, "invalid target pairing record"):
                target.recover_for_host(self.state, damaged)
            self.assertEqual(self.request("attempt-status"), receipt)

    def test_crash_report_cleared_under_owner_lock_before_import_receipt(self):
        previous = self.attempt
        self.request("reserve")
        released = self.request("release")
        self.attempt = target.new_attempt_id()
        request = self.import_request(self.request("reserve"))
        self.enterContext(patch.dict(os.environ, {error_report.ENABLE_ENV: "1"}))
        with error_report.watch_run("fixture", self.state):
            run = config.load_json(config.ERROR_REPORT_FILE)["run"]
            config.save_json(config.ERROR_REPORT_FILE, {"pending": {"reason": "prior-owner"},
                                                        "run": {**run, "count": 2}})
            with patch.object(config, "_drop_pending_report", side_effect=OSError("interrupted")):
                self.assertIn("error", target.handle_request(self.state, request))
            self.assertEqual(config.load_json(target.JOURNAL)["pending"]["attempt_id"], self.attempt)
            clear_pending = config._drop_pending_report

            def check_lock(directory):
                with host.exclusive(directory / config.OWNER_LOCK_FILE, os.O_RDWR) as acquired:
                    self.assertFalse(acquired)
                clear_pending(directory)

            with patch.object(config, "_drop_pending_report", side_effect=check_lock):
                self.assertEqual(self.request("attempt-status")["state"], "committed")
            self.assertEqual(config.load_json(config.ERROR_REPORT_FILE), {"run": {**run, "count": 0}})
            self.assertIsNone(error_report.pending_message(self.state))
        self.assertEqual(self.request("attempt-status", previous), released)
        self.assertEqual(config.load_json(config.PAIRING_FILE), {**request["pairing"], target.ATTEMPT_KEY: self.attempt})

    def test_import_checks_for_stock_sdk_writer_under_owner_lock(self):
        request = self.import_request(self.request("reserve"))
        owner_lock = config.owner_lock
        for name in (".pairing.next", ".pairing.next.tmp"):
            with self.subTest(name=name):
                path = self.state / name

                @contextlib.contextmanager
                def after_writer(directory):
                    with owner_lock(directory):
                        # A stock writer won the SDK lock after AMuseD reserved.
                        path.touch(mode=0o600)
                        path.write_bytes(b"another-writers-only-copy")
                        yield

                with patch.object(config, "owner_lock", after_writer):
                    self.assertEqual(target.handle_request(self.state, request), {"error": target.SDK_CONFLICT})
                for op in ("release", "reserve"):
                    self.assertEqual(self.request(op), {"error": target.SDK_CONFLICT})
                self.assertEqual(self.request("attempt-status")["state"], "pending")
                self.assertFalse((self.state / config.PAIRING_FILE).exists())
                self.assertEqual(path.read_bytes(), b"another-writers-only-copy")
                path.unlink()
        self.assertEqual(target.handle_request(self.state, request)["state"], "committed")

    def test_receipt_recovery_preserves_conflicting_sdk_records(self):
        request = self.import_request(self.request("reserve"))
        self.interrupt_import(request, before_rename=False)
        saved = config.load_json(config.PAIRING_FILE)
        for name in (".pairing.next", ".pairing.next.tmp", "pairing.json.tmp"):
            with self.subTest(name=name):
                path = self.state / name
                path.touch(mode=0o600)
                path.write_bytes(b"another-writers-only-copy")
                for op in ("attempt-status", "release"):
                    self.assertEqual(self.request(op), {"error": target.SDK_CONFLICT})
                with self.assertRaises(host.StateError):
                    target.recover_for_host(self.state, saved)
                self.assertEqual(path.read_bytes(), b"another-writers-only-copy")
                self.assertEqual(config.load_json(config.PAIRING_FILE), saved)
                self.assertFalse(config.load_json(target.JOURNAL)["closed"])
                path.unlink()
        self.assertEqual(self.request("attempt-status")["state"], "committed")

    def test_local_and_remote_pairing_exclude_each_other(self):
        self.request("reserve")
        with patch.object(host.sdk_pair, "pair") as backend, self.assertRaisesRegex(host.StateError, "remote"):
            host.pair(self.state)
        backend.assert_not_called()
        self.assertEqual(self.request("release")["state"], "released")

        def ble(**_):
            self.assertIn("error", self.request("reserve", target.new_attempt_id()))
            ident = host._saved_identity(self.state, None)
            config.save_json(config.PAIRING_FILE, {
                "access_token": "local-access", "refresh_token": "local-refresh", "node_id": ident.node_id,
            })
            return sdk_pair.PairResult(sdk_pair.PairOutcome.PAIRED)

        with patch.object(host.sdk_pair, "pair", ble), contextlib.redirect_stdout(io.StringIO()) as output:
            host.pair(self.state, staging=True)
        self.assertEqual(output.getvalue(), "")
        self.assertIn("error", self.request("reserve", target.new_attempt_id()))

    def test_signal_after_ble_save_preserves_stage_and_stops_before_import(self):
        offer = self.request("reserve")
        request = self.import_request(offer)
        before = {p: p.read_bytes() for p in self.state.iterdir()}
        for sig, staging in ((signal.SIGTERM, True), (signal.SIGINT, True), (signal.SIGINT, False)):
            with self.subTest(signal=sig, staging=staging), tempfile.TemporaryDirectory() as tmp:
                local = Path(tmp)
                config.save_json(config.IDENTITY_FILE, offer["identity"], local)
                read_fd, write_fd = os.pipe()
                install = signal.signal
                signalled = False

                def on_signal(number, handler):
                    nonlocal signalled
                    previous = install(number, handler)
                    if number == signal.SIGINT and not signalled:
                        signalled = True
                        os.write(write_fd, b"x")
                    return previous

                def ble(**_):
                    # Signal only after the parent has installed both handlers.
                    os.read(read_fd, 1)
                    config.save_json(config.PAIRING_FILE, request["pairing"])
                    os.kill(os.getppid(), sig)
                    signal.pause()

                try:
                    with patch.dict(os.environ, {config.STATE_DIR_ENV: tmp}), \
                            patch.object(signal, "signal", on_signal), patch.object(host.sdk_pair, "pair", ble), \
                            contextlib.redirect_stdout(io.StringIO()) as output:
                        if staging:
                            with self.assertRaises(KeyboardInterrupt):
                                host.pair(local, staging=True)
                                target.handle_request(self.state, request)
                            self.assertEqual(output.getvalue(), "")
                        else:
                            host.pair(local)
                            self.assertIn("Pairing committed", output.getvalue())
                finally:
                    os.close(read_fd)
                    os.close(write_fd)
                self.assertEqual(config.load_json(config.PAIRING_FILE, local), request["pairing"])
                self.assertEqual(before, {p: p.read_bytes() for p in self.state.iterdir()})

    def test_rejected_staging_token_requires_target_replacement_and_release(self):
        offer = self.request("reserve")
        rejected = sdk_pair.PairResult(sdk_pair.PairOutcome.INVALID_SDK_TOKEN)
        with tempfile.TemporaryDirectory() as tmp, patch.object(host.sdk_pair, "pair", return_value=rejected), \
                patch.dict(os.environ, {config.STATE_DIR_ENV: tmp}):
            with self.assertRaisesRegex(host.StateError, r"Replace the token on the target.*--release"):
                host.pair(Path(tmp), staging=True)
        self.assertEqual(self.request("reserve"), offer)

    def test_overlapping_imports_publish_only_one_record(self):
        request = self.import_request(self.request("reserve"))
        changed = {**request, "pairing": {**request["pairing"], "refresh_token": "other-fixture-refresh"}}
        entered, resume = threading.Event(), threading.Event()
        original = config.save_json
        writes = []

        def delayed(name, data, directory=None):
            if name == config.PAIRING_FILE:
                writes.append(name)
                entered.set()
                self.assertTrue(resume.wait(3))
            original(name, data, directory)

        with patch.object(config, "save_json", delayed), concurrent.futures.ThreadPoolExecutor() as pool:
            first = pool.submit(target.handle_request, self.state, request)
            try:
                self.assertTrue(entered.wait(3))
                self.assertIn("error", target.handle_request(self.state, changed))
                self.assertIn("error", self.request("release"))
            finally:
                resume.set()
            self.assertEqual(first.result(timeout=3)["state"], "committed")
            self.assertEqual(target.handle_request(self.state, changed)["state"], "committed")
        self.assertEqual(writes, [config.PAIRING_FILE])
        self.assertEqual(config.load_json(config.PAIRING_FILE)["refresh_token"], request["pairing"]["refresh_token"])

    def interrupt_import(self, request, before_rename):
        replace = os.replace

        def interrupted(src, dst):
            if Path(dst).name == (config.PAIRING_FILE if before_rename else target.JOURNAL):
                os._exit(22)
            replace(src, dst)

        def child():
            with patch.object(os, "replace", interrupted):
                target.handle_request(self.state, request)

        process = multiprocessing.get_context("fork").Process(target=child)
        process.start()
        try:
            process.join(3)
            self.assertEqual(process.exitcode, 22)
        finally:
            if process.is_alive():
                process.kill()
                process.join()
            process.close()

    async def test_interruption_before_pairing_rename_can_resume_or_release(self):
        for finish in ("release", "import"):
            offer = self.request("reserve")
            request = self.import_request(offer)
            self.interrupt_import(request, before_rename=True)
            daemon = host.Host(self.state)
            await daemon._run_saved()
            self.assertEqual(daemon.status()["state"], "pairing")
            self.assertEqual(self.request("attempt-status")["state"], "pending")
            self.assertFalse((self.state / config.PAIRING_FILE).exists())
            if finish == "release":
                self.assertEqual(self.request("release")["state"], "released")
                self.attempt = target.new_attempt_id()
            else:
                self.assertEqual(target.handle_request(self.state, request)["state"], "committed")
            self.assertFalse((self.state / (config.PAIRING_FILE + ".tmp")).exists())

    def test_busy_matching_import_is_unconfirmed_until_receipt_is_durable(self):
        request = self.import_request(self.request("reserve"))
        self.interrupt_import(request, before_rename=False)
        with host.exclusive(self.state, os.O_DIRECTORY) as acquired:
            self.assertTrue(acquired)
            with patch.object(host.time, "sleep") as delay:
                for op in ("reserve", "attempt-status", "release", "import"):
                    reply = target.handle_request(self.state, request) if op == "import" else self.request(op)
                    self.assertEqual(reply, {"error": "another process owns the pairing state"})
            self.assertLessEqual(sum(call.args[0] for call in delay.call_args_list), 4 * 0.15)
            self.assertIsNotNone(config.load_json(target.JOURNAL)["pending"])
            # Finish the interrupted import under the writer lock during reserve's retry.
            def finish(_delay):
                target.recover_for_host(self.state, config.load_json(config.PAIRING_FILE))

            with patch.object(host.time, "sleep", side_effect=finish):
                self.assertEqual(self.request("reserve"), {
                    "state": "committed", "attempt_id": self.attempt, "node_id": request["node_id"],
                })

    async def test_interrupted_receipt_repaired_before_rotation_and_replay_after_revocation(self):
        request = self.import_request(self.request("reserve"))
        self.interrupt_import(request, before_rename=False)
        self.assertIsNotNone(config.load_json(target.JOURNAL)["pending"])
        self.assertTrue((self.state / config.PAIRING_FILE).exists())
        daemon = host.Host(self.state)
        registered, revoke = asyncio.Event(), asyncio.Event()

        async def link(session, stop):
            session.registered.set()
            registered.set()
            await revoke.wait()
            return Outcome.UNPAIRED

        receipt = {"state": "committed", "node_id": request["node_id"], "attempt_id": self.attempt}
        new = {"access_token": "rotated-fixture-access", "refresh_token": "rotated-fixture-refresh"}

        def refresh(*args):
            self.assertEqual(self.request("attempt-status"), receipt)
            return new, 200

        vm = {"vm_id": "fixture", "vm_name": "test", "vm_auth_token": "fixture", "is_default": True}
        self.enterContext(patch.object(LinkSession, "run", link))
        self.enterContext(patch.object(tls, "client_context"))
        self.enterContext(patch.object(muse_api, "refresh_device_token", side_effect=refresh))
        self.enterContext(patch.object(muse_api, "fetch_vms_with_status", return_value=([vm], 200)))
        task = asyncio.create_task(daemon.run())
        try:
            async with asyncio.timeout(3):
                await registered.wait()
                self.assertTrue(daemon.status()["registered"])
                with host.exclusive(self.state, os.O_DIRECTORY) as acquired:
                    self.assertFalse(acquired)
                path = self.state / config.PAIRING_FILE
                rotated = path.read_bytes()
                self.assertEqual(json.loads(rotated)["refresh_token"], new["refresh_token"])
                self.assertEqual(await asyncio.to_thread(self.request, "reserve", target.new_attempt_id()),
                                 {"error": "a pairing record already exists"})
                with patch.object(host, "exclusive", side_effect=AssertionError("receipt took the writer lock")):
                    self.assertEqual(self.request("attempt-status"), receipt)
                    self.assertEqual(target.handle_request(self.state, request), receipt)
                    self.assertIn("error", target.handle_request(self.state, {**request, "node_id": "wrong"}))
                self.assertEqual(rotated, path.read_bytes())
                for p in self.state.iterdir():
                    self.assertNotIn(request["pairing"]["refresh_token"].encode(), p.read_bytes())
                revoke.set()
                while path.exists():
                    await asyncio.sleep(0.001)
                self.assertEqual(self.request("attempt-status"), receipt)
                self.assertEqual(target.handle_request(self.state, request), receipt)
                self.assertFalse(path.exists())
        finally:
            revoke.set()
            daemon.stop()
            await asyncio.wait_for(task, 3)
        other = self.request("reserve", target.new_attempt_id())
        self.assertEqual(other["state"], "pending")
        self.assertEqual(self.request("reserve"), receipt)
        self.assertFalse((self.state / config.PAIRING_FILE).exists())

    async def test_failed_directory_sync_fences_service_and_preserves_damaged_commit(self):
        request = self.import_request(self.request("reserve"))
        failure = OSError(errno.ENOSPC, "fixture storage failure contains private input")
        with patch.object(target, "_sync_directory", side_effect=failure):
            self.assertEqual(target.handle_request(self.state, request),
                             {"error": "cannot read or persist commissioning state"})
            daemon = host.Host(self.state)
            with patch.object(host, "ShellService") as service, self.assertRaises(OSError):
                await daemon._run_saved()
            service.assert_not_called()
        # A damaged canonical record must never be repaired using the laptop copy.
        path = self.state / config.PAIRING_FILE
        path.write_bytes(b"{damaged")
        for op in ("release", "attempt-status", "reserve"):
            self.assertIn("error", self.request(op))
        self.assertIn("error", target.handle_request(self.state, request))
        self.assertEqual(path.read_bytes(), b"{damaged")
        self.assertIsNotNone(config.load_json(target.JOURNAL)["pending"])

    async def test_committed_receipt_requires_directory_sync_before_ack_or_service(self):
        request = self.import_request(self.request("reserve"))
        sync = target._sync_directory

        def fail_last_sync(directory):
            if config.load_json(target.JOURNAL, directory)["closed"]:
                raise OSError(errno.EIO, "fixture storage failure")
            sync(directory)

        with patch.object(target, "_sync_directory", fail_last_sync):
            self.assertIn("error", target.handle_request(self.state, request))
            self.assertIn("error", self.request("attempt-status"))
            self.assertIn("error", target.handle_request(self.state, request))
            with patch.object(host, "ShellService") as service, self.assertRaises(OSError):
                await host.Host(self.state)._run_saved()
            service.assert_not_called()
        record = (self.state / config.PAIRING_FILE).read_bytes()
        self.assertEqual(self.request("attempt-status")["state"], "committed")
        self.assertEqual(target.handle_request(self.state, request), self.request("attempt-status"))
        self.assertEqual((self.state / config.PAIRING_FILE).read_bytes(), record)
