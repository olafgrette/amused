import contextlib
import io
import json
import multiprocessing
import os
from pathlib import Path
import shutil
import sys
import tempfile
import unittest
from unittest.mock import patch

from musegadget import config, identity

from amused import cli, commissioning, host, remote_pair as client


ATTEMPT = "a" * 32
HOST = "operator@target"
MAC = "02:aa:ee:44:55:66"
NODE = "gadget-445566"
TOKEN = "mgst_" + "A" * 43
LOCAL_TOKEN = "mgst_" + "B" * 42 + "A"


class ClientTests(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.target = self.root / "target"
        self.target.mkdir(mode=0o700)
        self.laptop = self.root / "laptop"
        config.save_json(config.IDENTITY_FILE, {"mac": MAC}, self.target)
        (self.target / config.SDK_TOKEN_FILE).write_text(TOKEN)
        (self.target / config.SDK_TOKEN_FILE).chmod(0o600)
        config.save_json(config.IDENTITY_FILE, {"mac": "02:00:00:00:00:ff"}, self.laptop)
        config.save_json(config.PAIRING_FILE, {"refresh_token": "local-secret"}, self.laptop)
        self.enterContext(patch.dict(os.environ, {
            "XDG_STATE_HOME": str(self.root / "xdg"), "AMUSED_STATE_DIR": str(self.laptop),
            config.STATE_DIR_ENV: str(self.laptop), "MUSEGADGET_GADGET_NODE_ID": "0",
            config.CUSTOM_SERVER_HOSTS_ENV: "1", config.SDK_TOKEN_ENV: LOCAL_TOKEN,
            "AMUSED_SDK_TOKEN": LOCAL_TOKEN, "AMUSED_SOCKET": str(self.laptop / "service.sock"),
        }))
        self.stage = self.root / "xdg/amused/commissioning" / ATTEMPT
        self.enterContext(patch.object(commissioning, "new_attempt_id", return_value=ATTEMPT))
        self.requests = []
        self.handler = self.target_request
        self.enterContext(patch.object(client, "_exchange", side_effect=self.exchange))
        self.ble = self.enterContext(patch.object(host, "pair", side_effect=self.fake_ble))
        self.registered = None

    def exchange(self, hostname, request):
        self.assertEqual(hostname, HOST)
        self.requests.append(request["op"])
        return self.handler(request)

    def target_request(self, request):
        with patch.dict(os.environ, {config.SDK_TOKEN_ENV: "", config.CUSTOM_SERVER_HOSTS_ENV: "0"}):
            os.environ.pop("AMUSED_SDK_TOKEN", None)
            reply = commissioning.handle_request(self.target, request)
            if reply.get("state") == "committed":
                reply["registered"] = self.registered
            return reply

    def fake_ble(self, stage, *, staging):
        self.assertTrue(staging)
        self.assertEqual(stage, self.stage)
        self.assertEqual(config.state_dir(), self.stage)
        self.assertEqual(os.environ["AMUSED_STATE_DIR"], str(self.stage))
        self.assertFalse(config.custom_server_hosts())
        self.assertNotIn("AMUSED_SOCKET", os.environ)
        for key in (config.SDK_TOKEN_ENV, "AMUSED_SDK_TOKEN", "MUSEGADGET_GADGET_NODE_ID"):
            self.assertNotIn(key, os.environ)
        self.assertEqual(config.sdk_token(), TOKEN)
        self.assertEqual(identity.load_or_create().setup_node_id, NODE)
        self.assertEqual(identity.load_or_create().mac, MAC)
        for path in (stage, *stage.iterdir()):
            self.assertEqual(path.stat().st_mode & 0o077, 0)
        self.assertEqual(config.load_json("attempt.json", stage),
                         dict(ble_started=True, attempt_id=ATTEMPT, hostname=HOST, node_id=NODE))
        config.save_pairing(dict(
            access_token="issued-access", refresh_token="issued-refresh", access_token_saved_at=100,
            node_id=NODE, sdk_token_hint=config.sdk_token_hint(TOKEN), token_type="device",
            username="", api_url="", api_url_v2="", noise_host="", preferred_vm_id="vm/fixture"))

    def invoke(self, *args, hostname=HOST):
        before = client._sdk_env()
        laptop = {p: p.read_bytes() for p in self.laptop.iterdir()}
        output = io.StringIO()
        with contextlib.redirect_stderr(output), contextlib.redirect_stdout(output):
            code = cli.main(["pair", "--remote", hostname, *args])
        self.assertEqual(before, client._sdk_env())
        self.assertEqual(laptop, {p: p.read_bytes() for p in self.laptop.iterdir()})
        for secret in ("issued-access", "issued-refresh", TOKEN[:12], LOCAL_TOKEN[:12], "local-secret"):
            self.assertNotIn(secret, output.getvalue())
        return code, output.getvalue()

    def interrupt(self, *, save=True):
        def ble(stage, *, staging):
            if save:
                self.fake_ble(stage, staging=staging)
            raise KeyboardInterrupt

        self.ble.side_effect = ble
        code, output = self.invoke()
        self.assertEqual(code, 130, output)
        self.assertIn(f"--resume {ATTEMPT}", output)
        self.assertEqual(self.requests, ["reserve"])
        self.assertTrue(self.stage.exists())

    def test_lost_import_ack_then_rotation_does_not_replay(self):
        self.registered = False
        def lose_import(request):
            reply = self.target_request(request)
            if request["op"] == "import":
                saved = config.load_json(config.PAIRING_FILE, self.target)
                saved["refresh_token"] = "rotated"
                config.save_json(config.PAIRING_FILE, saved, self.target)
                raise client.Unconfirmed("lost acknowledgement")
            return reply

        self.handler = lose_import
        code, output = self.invoke()
        self.assertEqual(code, 0, output)
        self.assertIn("Pairing committed", output)
        self.assertIn("Not registered with Muse", output)
        self.assertFalse(self.stage.exists())
        self.assertEqual(self.requests, ["reserve", "import", "attempt-status"])
        self.registered = True
        code, output = self.invoke("--resume", ATTEMPT)
        self.assertEqual(code, 0, output)
        self.assertIn("Registered with Muse", output)
        self.assertEqual(self.requests[-1], "attempt-status")
        self.assertEqual(config.load_json(config.PAIRING_FILE, self.target)["refresh_token"], "rotated")
        self.ble.assert_called_once()

    def test_missing_target_token_prompts_once_and_resumes_after_lost_reserve_reply(self):
        token_path = self.target / config.SDK_TOKEN_FILE
        token_path.unlink()

        def lose_reply(request):
            reply = self.target_request(request)
            if "sdk_token" in request:
                self.assertEqual(reply["state"], "pending")
                raise client.Unconfirmed("lost reservation reply")
            return reply

        self.handler = lose_reply
        with patch("sys.stdin.isatty", return_value=True), patch.object(client.getpass, "getpass", return_value=TOKEN) as ask:
            code, output = self.invoke()
            self.assertEqual(code, 1, output)
            self.assertIn(f"--resume {ATTEMPT}", output)
            self.assertEqual(token_path.read_text().strip(), TOKEN)
            self.assertEqual(token_path.stat().st_mode & 0o777, 0o600)
            self.assertNotIn(TOKEN, (self.target / commissioning.JOURNAL).read_text())
            self.ble.assert_not_called()
            self.handler = self.target_request
            code, output = self.invoke("--resume", ATTEMPT)
        self.assertEqual(code, 0, output)
        ask.assert_called_once()
        self.assertIn(HOST, ask.call_args.args[0])
        self.assertFalse(self.stage.exists())
        self.ble.assert_called_once()

    def test_noninteractive_then_invalid_token_then_success(self):
        token_path = self.target / config.SDK_TOKEN_FILE
        token_path.unlink()
        invalid = "private-invalid-input"
        with patch("sys.stdin.isatty", return_value=False), patch.object(client.getpass, "getpass") as ask:
            code, output = self.invoke()
            self.assertEqual(code, 1, output)
            self.assertIn("terminal", output)
            ask.assert_not_called()
        with patch("sys.stdin.isatty", return_value=True), patch.object(client.getpass, "getpass", side_effect=[invalid, TOKEN]):
            code, output = self.invoke("--resume", ATTEMPT)
            self.assertEqual(code, 1, output)
            self.assertNotIn(invalid, output)
            self.assertFalse(token_path.exists())
            self.assertFalse((self.target / commissioning.JOURNAL).exists())
            self.ble.assert_not_called()
            code, output = self.invoke("--resume", ATTEMPT)
            self.assertEqual(code, 0, output)

    def test_token_configured_during_prompt_is_preserved(self):
        token_path = self.target / config.SDK_TOKEN_FILE
        token_path.unlink()

        def provision(_):
            token_path.touch(mode=0o600)
            token_path.write_text(TOKEN)
            return LOCAL_TOKEN

        with patch("sys.stdin.isatty", return_value=True), patch.object(client.getpass, "getpass", side_effect=provision):
            code, output = self.invoke()
        self.assertEqual(code, 1, output)
        self.assertIn(commissioning.TOKEN_CONFIGURED, output)
        self.assertEqual(token_path.read_text(), TOKEN)
        self.ble.assert_not_called()

    def test_lost_import_and_status_preserves_record_until_confirmed(self):
        def offline(request):
            if request["op"] != "reserve":
                raise client.Unconfirmed("SSH target helper failed")
            return self.target_request(request)

        self.handler = offline
        code, output = self.invoke()
        self.assertEqual(code, 1, output)
        self.assertIn(f"amused pair --remote {HOST} --resume {ATTEMPT}", output)
        self.assertEqual(self.requests, ["reserve", "import", "attempt-status"])
        self.assertTrue((self.stage / config.PAIRING_FILE).is_file())
        self.handler = self.target_request
        code, output = self.invoke("--resume", ATTEMPT)
        self.assertEqual(code, 0, output)
        self.assertIn("Registration status unavailable", output)
        self.assertEqual(self.requests[-2:], ["attempt-status", "import"])
        self.assertFalse(self.stage.exists())
        self.ble.assert_called_once()

    def test_import_retries_once_only_after_matching_pending_status(self):
        def lose_import(request):
            if request["op"] == "import":
                raise client.Unconfirmed("lost request")
            return self.target_request(request)

        self.handler = lose_import
        self.assertEqual(self.invoke()[0], 1)
        self.assertEqual(self.requests, ["reserve", "import", "attempt-status", "import", "attempt-status"])
        self.assertTrue((self.stage / config.PAIRING_FILE).is_file())
        self.ble.assert_called_once()

    def test_rejected_import_is_authoritative_and_secrets_are_redacted(self):
        def reject(request):
            if request["op"] == "import":
                return {"error": "issued-refresh"}
            return self.target_request(request)

        self.handler = reject
        self.assertEqual(self.invoke()[0], 1)
        self.assertEqual(self.requests, ["reserve", "import"])
        self.assertTrue((self.stage / config.PAIRING_FILE).is_file())

    def test_target_repair_errors_are_actionable_and_unrecognized_text_is_private(self):
        for reason in ("interrupted SDK state needs repair", "damaged commissioning history",
                       "damaged commissioning reservation", "commissioning state does not match the target identity",
                       "cannot read or persist commissioning state", "saved pairing does not match its identity",
                       "saved pairing is missing its identity", "saved identity has an invalid MAC",
                       "Saved pairing lacks device tokens.", "Saved pairing has an invalid token timestamp."):
            with self.subTest(reason=reason):
                self.handler = lambda req: {"error": reason}
                code, output = self.invoke("--resume", ATTEMPT)
                self.assertEqual(code, 1)
                self.assertIn(reason, output)
        self.handler = lambda req: {"error": "damaged commissioning history: local-secret"}
        code, output = self.invoke("--resume", ATTEMPT)
        self.assertEqual(code, 1)
        self.assertIn("target rejected the commissioning request", output)

    def test_missing_stored_node_explains_target_recovery(self):
        record = {"access_token": "issued-access", "refresh_token": "issued-refresh"}
        config.save_json(config.PAIRING_FILE, record, self.target)
        code, output = self.invoke()
        self.assertEqual(code, 1)
        self.assertIn(config.NO_NODE_ID, output)
        self.assertIn("back up its private state", output)
        self.assertEqual(config.load_json(config.PAIRING_FILE, self.target), record)
        self.ble.assert_not_called()

    def test_wrong_host_or_attempt_cannot_use_stage_or_contact_target(self):
        self.interrupt()
        self.assertEqual(self.invoke("--resume", ATTEMPT, hostname="other")[0], 1)
        self.assertEqual(self.invoke("--release", ATTEMPT, hostname="other")[0], 1)
        meta = config.load_json("attempt.json", self.stage)
        meta["attempt_id"] = "b" * 32
        config.save_json("attempt.json", meta, self.stage)
        self.assertEqual(self.invoke("--resume", ATTEMPT)[0], 1)
        for invalid_id in ("../etc", ATTEMPT.upper(), ATTEMPT + "a"):
            self.assertEqual(self.invoke("--resume", invalid_id)[0], 1)
        for invalid_host in ("-oForwardAgent=yes", "target;whoami", "alice@-target", "target\nnext"):
            with self.assertRaisesRegex(ValueError, "invalid SSH host"):
                client.run(invalid_host, resume=ATTEMPT)
        self.assertEqual(self.requests, ["reserve"])

    def test_invalid_reply_cannot_authorize_import_release_or_cleanup(self):
        self.interrupt()
        for op in ("--release", "--resume"):
            for fields in ({"attempt_id": "b" * 32}, {"node_id": "gadget-001122"},
                           {"state": "committed", "registered": 1}, {"state": "unknown", "node_id": NODE}):
                with self.subTest(op=op, fields=fields):
                    self.handler = lambda req: {**self.target_request(req), **fields}
                    before = len(self.requests)
                    self.assertEqual(self.invoke(op, ATTEMPT)[0], 1)
                    self.assertEqual(self.requests[before:], ["attempt-status"])
                    self.assertTrue((self.stage / config.PAIRING_FILE).is_file())
        self.ble.assert_called_once()

    def test_status_unknown_after_possible_ble_preserves_stage(self):
        self.interrupt()
        self.handler = lambda request: {"state": "unknown", "attempt_id": ATTEMPT}
        for op in ("--release", "--resume"):
            code, output = self.invoke(op, ATTEMPT)
            self.assertEqual(code, 1)
            self.assertIn("does not know", output)
            self.assertNotIn("remove", output.lower())
        self.assertTrue((self.stage / config.PAIRING_FILE).is_file())
        self.assertEqual(self.requests, ["reserve", "attempt-status", "attempt-status"])

    def test_pending_orphan_with_missing_record_or_missing_stage(self):
        self.interrupt(save=False)
        for missing_stage in (False, True):
            with self.subTest(missing_stage=missing_stage):
                if missing_stage:
                    shutil.rmtree(self.stage)
                code, output = self.invoke("--resume", ATTEMPT)
                self.assertEqual(code, 1)
                self.assertIn("orphan", output)
                self.assertIn("Muse", output)
                self.assertIn(f"--release {ATTEMPT}", output)
        self.assertEqual(self.requests, ["reserve", "attempt-status", "attempt-status"])
        self.ble.assert_called_once()

    def test_explicit_release_after_interrupt_discards_only_after_confirmation(self):
        self.interrupt()
        def drop_release(request):
            reply = self.target_request(request)
            if request["op"] == "release":
                raise client.Unconfirmed("SSH target helper failed")
            return reply

        self.handler = drop_release
        code, output = self.invoke("--release", ATTEMPT)
        self.assertEqual(code, 1)
        self.assertIn("orphan", output)
        self.assertTrue((self.stage / config.PAIRING_FILE).is_file())
        self.assertEqual(self.invoke("--release", ATTEMPT)[0], 0)
        self.assertFalse(self.stage.exists())
        self.assertEqual(self.requests, ["reserve", "attempt-status", "release", "attempt-status"])
        self.assertFalse((self.target / config.PAIRING_FILE).exists())

    def test_release_of_committed_attempt_never_calls_target_release(self):
        self.assertEqual(self.invoke()[0], 0)
        code, output = self.invoke("--release", ATTEMPT)
        self.assertEqual(code, 1)
        self.assertIn("Pairing committed", output)
        self.assertNotIn("orphan", output)
        self.assertEqual(self.requests, ["reserve", "import", "attempt-status"])
        self.assertTrue((self.target / config.PAIRING_FILE).is_file())

    def test_fresh_reserve_cannot_replace_foreign_pending_or_committed_pairing(self):
        other = "b" * 32
        self.target_request({"op": "reserve", "attempt_id": other})
        self.assertEqual(self.target_request({"op": "reserve", "attempt_id": ATTEMPT, "sdk_token": LOCAL_TOKEN}),
                         {"error": "no matching commissioning reservation"})
        self.assertEqual(self.invoke()[0], 1)
        self.assertFalse(self.stage.exists())
        self.assertEqual(self.target_request({"op": "attempt-status", "attempt_id": other})["state"], "pending")
        self.target_request({"op": "release", "attempt_id": other})
        self.assertEqual(self.invoke()[0], 0)
        record = (self.target / config.PAIRING_FILE).read_bytes()
        with patch.object(commissioning, "new_attempt_id", return_value="c" * 32):
            code, output = self.invoke()
        self.assertEqual(code, 1)
        self.assertIn("pairing record already exists", output)
        self.assertEqual((self.target / config.PAIRING_FILE).read_bytes(), record)
        self.ble.assert_called_once()

    def test_local_competing_process_cannot_import_or_release_during_ble(self):
        def use_stage():
            for option in ("--resume", "--release"):
                code, output = self.invoke(option, ATTEMPT)
                if code != 1 or "another laptop process owns" not in output:
                    raise SystemExit(1)

        def hold_stage(stage, *, staging):
            self.fake_ble(stage, staging=staging)
            with contextlib.closing(multiprocessing.get_context("fork").Process(target=use_stage)) as child:
                child.start()
                child.join(5)
                self.assertEqual(child.exitcode, 0)

        self.ble.side_effect = hold_stage
        self.assertEqual(self.invoke()[0], 0)
        self.assertEqual(self.requests, ["reserve", "import"])
        self.ble.assert_called_once()

    def test_interrupt_after_ble_resumes_only_import(self):
        self.interrupt()
        self.assertEqual(self.invoke("--resume", ATTEMPT)[0], 0)
        self.assertEqual(self.requests, ["reserve", "attempt-status", "import"])
        self.ble.assert_called_once()

    def test_resume_imports_complete_sdk_next_record_once(self):
        next_record = self.stage / ".pairing.next"
        replace = os.replace

        def cut_before_publish(src, dst):
            if src == next_record and dst == self.stage / config.PAIRING_FILE:
                raise KeyboardInterrupt
            replace(src, dst)

        with patch.object(os, "replace", cut_before_publish):
            self.assertEqual(self.invoke()[0], 130)
        self.assertFalse((self.stage / config.PAIRING_FILE).exists())
        original = next_record.read_bytes()
        self.handler = lambda req: (self.target_request(req) if req["op"] == "attempt-status"
                                    else {"error": "another process owns the pairing state"})
        self.assertEqual(self.invoke("--resume", ATTEMPT)[0], 1)
        self.assertEqual(next_record.read_bytes(), original)
        self.handler = self.target_request
        code, output = self.invoke("--resume", ATTEMPT)
        self.assertEqual(code, 0, output)
        self.assertEqual(config.load_json(config.PAIRING_FILE, self.target),
                         {**json.loads(original), commissioning.ATTEMPT_KEY: ATTEMPT})
        self.assertFalse(self.stage.exists())
        self.ble.assert_called_once()

    def test_incomplete_or_ambiguous_ble_stage_requires_inspection(self):
        self.interrupt()
        canonical = self.stage / config.PAIRING_FILE
        record = json.loads(canonical.read_bytes())
        canonical.unlink()
        next_record = self.stage / ".pairing.next"
        cases = [
            {".pairing.next": b"incomplete"},
            {".pairing.next": json.dumps({**record, "node_id": "gadget-000000"}).encode()},
            {".pairing.next": json.dumps({k: v for k, v in record.items() if k != "pairing_id"}).encode()},
            {".pairing.next.tmp": json.dumps(record).encode()},
            {".pairing.next": json.dumps(record).encode(), "pairing.json": json.dumps(record).encode()},
            {".pairing.next": json.dumps(record).encode(), ".pairing.next.tmp": b"partial"},
        ]
        for files in cases:
            with self.subTest(names=list(files)):
                for name, data in files.items():
                    path = self.stage / name
                    path.touch(mode=0o600)
                    path.write_bytes(data)
                code, output = self.invoke("--resume", ATTEMPT)
                self.assertEqual(code, 1)
                self.assertIn("Inspect and back up", output)
                self.assertIn(f"--release {ATTEMPT}", output)
                for name, data in files.items():
                    self.assertEqual((self.stage / name).read_bytes(), data)
                    (self.stage / name).unlink()
        next_record.symlink_to(self.laptop / config.PAIRING_FILE)
        self.assertEqual(self.invoke("--resume", ATTEMPT)[0], 1)
        self.assertTrue(next_record.is_symlink())
        next_record.unlink()
        os.link(self.laptop / config.PAIRING_FILE, next_record)
        self.assertEqual(self.invoke("--resume", ATTEMPT)[0], 1)
        self.assertEqual(next_record.stat().st_nlink, 2)
        next_record.unlink()
        next_record.write_text(json.dumps(record))
        next_record.chmod(0o644)
        self.assertEqual(self.invoke("--resume", ATTEMPT)[0], 1)
        next_record.chmod(0o600)
        (self.stage / "client.lock").unlink()
        self.assertEqual(self.invoke("--resume", ATTEMPT)[0], 1)
        self.assertEqual(json.loads(next_record.read_bytes()), record)
        self.assertNotIn("import", self.requests)
        self.ble.assert_called_once()

    def legacy_stage(self, *, ble_started):
        self.target_request({"op": "reserve", "attempt_id": ATTEMPT})
        journal = config.load_json(commissioning.JOURNAL, self.target)
        node = "homelink-445566"
        journal["pending"]["node_id"] = node
        config.save_json(commissioning.JOURNAL, journal, self.target)
        with client._stage(HOST, ATTEMPT, fresh=True) as (stage, meta, locked):
            self.assertTrue(locked)
            client._save_meta(stage, {**meta, "node_id": node, "ble_started": ble_started})
        return node

    def test_legacy_reservation_before_ble_requires_release_and_new_reservation(self):
        node = self.legacy_stage(ble_started=False)
        code, output = self.invoke("--resume", ATTEMPT)
        self.assertEqual(code, 1, output)
        self.assertIn(f"--release {ATTEMPT}", output)
        self.assertIn(f"then run amused pair --remote {HOST} again", output)
        self.assertEqual(self.requests, ["attempt-status", "reserve"])
        self.assertEqual(config.load_json("attempt.json", self.stage)["ble_started"], False)
        self.assertEqual(self.target_request({"op": "attempt-status", "attempt_id": ATTEMPT})["node_id"], node)
        self.ble.assert_not_called()
        self.assertEqual(self.invoke("--release", ATTEMPT)[0], 0)
        self.assertFalse(self.stage.exists())
        self.assertEqual(self.target_request({"op": "reserve", "attempt_id": "b" * 32})["node_id"], NODE)
        self.assertEqual(self.target_request({"op": "attempt-status", "attempt_id": ATTEMPT}),
                         {"state": "released", "attempt_id": ATTEMPT, "node_id": node})

    def test_legacy_stage_after_ble_imports_without_opening_new_setup(self):
        node = self.legacy_stage(ble_started=True)
        record = dict(access_token="issued-access", refresh_token="issued-refresh", access_token_saved_at=100,
                      node_id=node, sdk_token_hint=config.sdk_token_hint(TOKEN), token_type="device",
                      username="", api_url="", api_url_v2="", noise_host="")
        config.save_json(config.PAIRING_FILE, record, self.stage)
        code, output = self.invoke("--resume", ATTEMPT)
        self.assertEqual(code, 0, output)
        self.assertEqual(self.requests, ["attempt-status", "import"])
        self.ble.assert_not_called()
        self.assertFalse(self.stage.exists())
        self.assertEqual(config.load_json(config.PAIRING_FILE, self.target),
                         {**record, commissioning.ATTEMPT_KEY: ATTEMPT})

    def test_resume_after_ambiguous_reserve_can_run_first_ble_once(self):
        def lose_ack(request):
            self.target_request(request)
            raise KeyboardInterrupt

        self.handler = lose_ack
        self.assertEqual(self.invoke()[0], 130)
        self.ble.assert_not_called()
        # The previous setup may also have crashed midway through writing the
        # SDK token. The manifest durably precedes the first BLE operation.
        (self.stage / config.SDK_TOKEN_FILE).touch(mode=0o600)
        (self.stage / (config.IDENTITY_FILE + ".tmp")).touch(mode=0o600)
        self.handler = self.target_request
        self.assertEqual(self.invoke("--resume", ATTEMPT)[0], 0)
        self.assertEqual(self.requests, ["reserve", "attempt-status", "reserve", "import"])
        self.ble.assert_called_once()

    def test_unknown_before_reserve_with_intact_manifest_can_reserve_same_id(self):
        def offline(request):
            raise client.Unconfirmed("disconnected")

        self.handler = offline
        self.assertEqual(self.invoke()[0], 1)
        self.handler = self.target_request
        self.assertEqual(self.invoke("--resume", ATTEMPT)[0], 0)
        self.assertEqual(self.requests, ["reserve", "attempt-status", "reserve", "import"])
        self.ble.assert_called_once()

    def test_pre_ble_stage_cannot_sweep_manifest_or_write_through_sdk_lock(self):
        with patch.object(client, "_pair_env", side_effect=KeyboardInterrupt):
            self.assertEqual(self.invoke()[0], 130)
        (self.stage / config.OWNED_MARK_FILE).touch(mode=0o600)
        self.assertEqual(self.invoke("--resume", ATTEMPT)[0], 1)
        (self.stage / config.OWNED_MARK_FILE).unlink()
        (self.stage / config.OWNER_LOCK_FILE).symlink_to(self.laptop / config.PAIRING_FILE)
        self.assertEqual(self.invoke("--resume", ATTEMPT)[0], 1)
        self.assertFalse(config.load_json("attempt.json", self.stage)["ble_started"])
        self.ble.assert_not_called()

    def test_release_cannot_confirm_unknown_while_first_reserve_is_in_flight(self):
        ctx = multiprocessing.get_context("fork")
        start, writing, finish = (ctx.Event() for _ in range(3))
        save_journal = commissioning._save_journal

        def pause_before_write(directory, journal):
            writing.set()
            if not finish.wait(10):
                raise TimeoutError("test did not resume target writer")
            save_journal(directory, journal)

        def target():
            with patch.object(commissioning, "_save_journal", pause_before_write):
                if not start.wait(10):
                    raise TimeoutError("test did not send reserve")
                reply = self.target_request({"op": "reserve", "attempt_id": ATTEMPT})
                self.assertEqual(reply.get("state"), "pending")

        def lose_reserve(request):
            self.assertEqual(request["op"], "reserve")
            start.set()
            self.assertTrue(writing.wait(10))
            raise client.Unconfirmed("SSH exchange timed out")

        # The target process must not inherit the laptop client lock.
        with contextlib.closing(ctx.Process(target=target)) as child:
            child.start()
            try:
                self.handler = lose_reserve
                self.assertEqual(self.invoke()[0], 1)
                self.handler = self.target_request
                before = {p: p.read_bytes() for p in self.stage.iterdir()}
                code, output = self.invoke("--release", ATTEMPT)
                self.assertEqual(code, 1, output)
                self.assertIn(f"--release {ATTEMPT}", output)
                self.assertEqual(before, {p: p.read_bytes() for p in self.stage.iterdir()})
                self.assertEqual(self.requests, ["reserve", "attempt-status"])
            finally:
                finish.set()
                child.join(10)
            self.assertEqual(child.exitcode, 0)
        self.assertEqual(self.target_request({"op": "attempt-status", "attempt_id": ATTEMPT})["state"], "pending")
        self.assertEqual(self.invoke("--release", ATTEMPT)[0], 0)
        self.assertFalse(self.stage.exists())
        self.assertEqual(self.target_request({"op": "reserve", "attempt_id": "b" * 32})["state"], "pending")
        self.ble.assert_not_called()

    def test_unknown_release_preserves_pre_ble_stage_even_with_unexpected_record(self):
        self.handler = lambda req: {"error": "configure the target SDK token before reserving"}
        with patch("sys.stdin.isatty", return_value=False):
            self.assertEqual(self.invoke()[0], 1)
        self.handler = self.target_request
        config.save_json(config.PAIRING_FILE, {"refresh_token": "issued-refresh"}, self.stage)
        self.assertEqual(self.invoke("--release", ATTEMPT)[0], 1)
        self.assertTrue((self.stage / config.PAIRING_FILE).is_file())
        self.assertEqual(self.requests, ["reserve", "attempt-status"])
        self.ble.assert_not_called()

    def test_unknown_with_observed_node_cannot_reserve_replacement_target(self):
        with patch.object(client, "_pair_env", side_effect=KeyboardInterrupt):
            self.assertEqual(self.invoke()[0], 130)
        meta = config.load_json("attempt.json", self.stage)
        self.assertEqual((meta["node_id"], meta["ble_started"]), (NODE, False))
        token = (self.target / config.SDK_TOKEN_FILE).read_bytes()
        self.target = self.root / "replacement"
        config.save_json(config.IDENTITY_FILE, {"mac": "02:01:02:03:04:05"}, self.target)
        (self.target / config.SDK_TOKEN_FILE).touch(mode=0o600)
        (self.target / config.SDK_TOKEN_FILE).write_bytes(token)
        before = {p: p.read_bytes() for p in self.target.iterdir()}
        code, output = self.invoke("--resume", ATTEMPT)
        self.assertEqual(code, 1, output)
        self.assertEqual(self.requests, ["reserve", "attempt-status"])
        self.assertEqual(before, {p: p.read_bytes() for p in self.target.iterdir()})
        self.assertEqual(meta, config.load_json("attempt.json", self.stage))
        self.ble.assert_not_called()

    def test_target_switch_after_pending_status_preserves_both_targets(self):
        with patch.object(client, "_pair_env", side_effect=KeyboardInterrupt):
            self.assertEqual(self.invoke()[0], 130)
        original = self.target
        replacement = self.root / "replacement"
        config.save_json(config.IDENTITY_FILE, {"mac": "02:01:02:03:04:05"}, replacement)
        token = replacement / config.SDK_TOKEN_FILE
        token.touch(mode=0o600)
        token.write_text(TOKEN)

        def switch_after_status(request):
            reply = self.target_request(request)
            if request["op"] == "attempt-status":
                self.assertEqual(reply["state"], "pending")
                self.target = replacement
            return reply

        def contents(path):
            return {p.name: p.read_bytes() for p in path.iterdir()}

        self.handler = switch_after_status
        for action in ("--resume", "--release"):
            with self.subTest(action=action):
                if action == "--release":
                    # The replacement independently holds this attempt ID.
                    self.target = replacement
                    self.assertEqual(self.target_request({"op": "reserve", "attempt_id": ATTEMPT})["state"], "pending")
                before = [contents(p) for p in (original, replacement, self.stage)]
                self.target = original
                code, output = self.invoke(action, ATTEMPT)
                self.assertEqual(code, 1, output)
                self.assertEqual([contents(p) for p in (original, replacement, self.stage)], before)
                self.ble.assert_not_called()
        self.target = original
        self.handler = self.target_request
        self.assertEqual(self.invoke("--resume", ATTEMPT)[0], 0)
        self.ble.assert_called_once()

    def test_incomplete_stage_queries_pending_without_using_or_discarding_files(self):
        self.interrupt()
        original = {p: p.read_bytes() for p in self.stage.iterdir()}
        for name in ("client.lock", "attempt.json"):
            for has_pairing in (True, False):
                with self.subTest(missing=name, has_pairing=has_pairing):
                    for path, data in original.items():
                        path.touch(mode=0o600)
                        path.write_bytes(data)
                    (self.stage / name).unlink()
                    if not has_pairing:
                        (self.stage / config.PAIRING_FILE).unlink()
                    before = {p: p.read_bytes() for p in self.stage.iterdir()}
                    self.requests.clear()
                    code, output = self.invoke("--resume", ATTEMPT)
                    self.assertEqual(code, 1, output)
                    self.assertEqual(self.requests, ["attempt-status"])
                    self.assertIn("orphan", output)
                    self.assertEqual(before, {p: p.read_bytes() for p in self.stage.iterdir()})
        self.ble.assert_called_once()

    def test_incomplete_stage_still_enforces_existing_manifest_binding(self):
        self.interrupt()
        (self.stage / "client.lock").unlink()
        self.assertEqual(self.invoke("--release", ATTEMPT, hostname="other")[0], 1)
        self.assertEqual(self.requests, ["reserve"])
        self.handler = lambda req: {**self.target_request(req), "node_id": "gadget-000000"}
        self.assertEqual(self.invoke("--release", ATTEMPT)[0], 1)
        self.assertEqual(self.requests, ["reserve", "attempt-status"])
        self.assertTrue((self.stage / config.PAIRING_FILE).is_file())

    def test_release_after_manifest_loss_keeps_unverified_local_files(self):
        self.interrupt()
        (self.stage / "attempt.json").unlink()
        before = {p: p.read_bytes() for p in self.stage.iterdir()}
        code, output = self.invoke("--release", ATTEMPT)
        self.assertEqual(code, 0, output)
        self.assertIn("orphan", output)
        self.assertEqual(before, {p: p.read_bytes() for p in self.stage.iterdir()})
        self.assertEqual(self.requests, ["reserve", "attempt-status", "release"])

    def test_commit_after_lock_loss_keeps_unverified_local_credentials(self):
        self.interrupt()
        pairing = config.load_json(config.PAIRING_FILE, self.stage)
        receipt = self.target_request({"op": "import", "attempt_id": ATTEMPT, "node_id": NODE, "pairing": pairing})
        self.assertEqual(receipt["state"], "committed")
        (self.stage / "client.lock").unlink()
        before = {p: p.read_bytes() for p in self.stage.iterdir()}
        code, output = self.invoke("--resume", ATTEMPT)
        self.assertEqual(code, 0, output)
        self.assertIn("Preserved files", output)
        self.assertEqual(self.requests, ["reserve", "attempt-status"])
        self.assertEqual(before, {p: p.read_bytes() for p in self.stage.iterdir()})

    def test_confirmed_commit_clears_known_secrets_and_preserves_unrelated_files(self):
        self.interrupt()
        receipt = self.target_request({"op": "import", "attempt_id": ATTEMPT, "node_id": NODE,
                                       "pairing": config.load_json(config.PAIRING_FILE, self.stage)})
        self.assertEqual(receipt["state"], "committed")
        self.assertTrue((self.stage / config.OWNER_LOCK_FILE).exists())
        for scratch in (".pairing.next", ".pairing.next.tmp", ".attempt.json.0123456789abcdef.tmp",
                        ".identity.json.0123456789abcdef.tmp", "pairing.json.tmp"):
            (self.stage / scratch).touch(mode=0o600)
        other = self.stage / ".user-notes.0123456789abcdef.tmp"
        other.write_text("keep this")
        code, output = self.invoke("--resume", ATTEMPT)
        self.assertEqual(code, 0, output)
        self.assertIn("committed", output)
        self.assertIn("unrelated", output.lower())
        self.assertEqual(set(self.stage.iterdir()), {other})
        self.assertEqual(other.read_text(), "keep this")
        self.assertEqual(self.invoke("--resume", ATTEMPT)[0], 0)
        self.ble.assert_called_once()

    def test_interrupted_cleanup_can_still_resolve_committed_receipt(self):
        self.assertEqual(self.invoke()[0], 0)
        for has_lock in (False, True):
            with self.subTest(has_lock=has_lock):
                self.stage.mkdir(mode=0o700, exist_ok=True)
                if has_lock:
                    (self.stage / "client.lock").touch(mode=0o600)
                code, output = self.invoke("--resume", ATTEMPT)
                self.assertEqual(code, 0, output)
                self.assertIn("committed", output)
                self.assertFalse(self.stage.exists())
        self.ble.assert_called_once()

    def test_unsafe_staging_paths_are_never_followed(self):
        elsewhere = self.root / "elsewhere"
        elsewhere.mkdir()
        xdg = self.root / "xdg"
        xdg.symlink_to(elsewhere, target_is_directory=True)
        self.assertEqual(self.invoke()[0], 1)
        self.assertEqual(list(elsewhere.iterdir()), [])
        xdg.unlink()
        xdg.mkdir()
        xdg.chmod(0o755)
        self.interrupt()
        self.assertEqual(xdg.stat().st_mode & 0o777, 0o755)
        record = self.stage / config.PAIRING_FILE
        record.unlink()
        record.symlink_to(self.laptop / config.PAIRING_FILE)
        self.assertEqual(self.invoke("--resume", ATTEMPT)[0], 1)
        record.unlink()
        os.link(self.laptop / config.PAIRING_FILE, record)
        self.assertEqual(self.invoke("--resume", ATTEMPT)[0], 1)
        self.assertNotIn("import", self.requests)

    def test_inconsistent_reserved_identity_cannot_open_ble(self):
        self.handler = lambda req: {**self.target_request(req), "identity": {"mac": "02:aa:ee:ff:ff:ff"}}
        self.assertEqual(self.invoke()[0], 1)
        self.ble.assert_not_called()
        self.assertFalse((self.stage / config.SDK_TOKEN_FILE).exists())


class SSHTests(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.ssh = self.root / "ssh"
        self.enterContext(patch.dict(os.environ, {"PATH": str(self.root), "AMUSED_SDK_TOKEN": "private-marker"}))

    def helper(self, code):
        self.ssh.write_text(f"#!{sys.executable}\nimport sys, os, json, time\n" + code)
        self.ssh.chmod(0o700)

    def test_duplex_pipes_bound_request_and_wait_for_reply_eof(self):
        # Write more than a pipe before consuming stdin. The real helper also
        # requires EOF before it will process the request.
        self.helper("""
assert sys.argv[-3:] == ["--", "user@target", "sudo -n -u amused -- /opt/amused/bin/amused pair-target"]
assert "StrictHostKeyChecking=yes" in sys.argv and "-a" in sys.argv
assert "private-marker" not in repr(sys.argv) and "AMUSED_SDK_TOKEN" not in os.environ
sys.stdout.write(" " * 200000)
sys.stdout.flush()
data = json.load(sys.stdin)
print(json.dumps({"len":len(data["body"])}))
""")
        request = {"body": "private-marker" * 10000}
        self.assertEqual(client._exchange("user@target", request), {"len": len(request["body"])})
        with self.assertRaisesRegex(ValueError, "request exceeds"):
            client._exchange("user@target", {"body": "x" * client.MAX_FRAME})

    def test_bad_or_incomplete_ssh_result_never_prints_response(self):
        cases = (('print("x" * 1048577)', "size limit"),
                 ('print(\'{"ok":true,"ok":false}\')', "valid reply"),
                 ('print(\'{} {}\')', "valid reply"),
                 ('print("private-marker", file=sys.stderr); sys.exit(1)', "helper failed"),
                 ('print(\'{}\', flush=True); time.sleep(5)', "timed out"))
        for code, problem in cases:
            with self.subTest(problem=problem), patch.object(client, "_SSH_TIMEOUT", 0.5):
                self.helper("sys.stdin.read()\n" + code)
                with self.assertRaisesRegex(client.Unconfirmed, problem):
                    client._exchange("target", {"op": "attempt-status"})

    def test_only_unattended_ssh_forces_batch_mode(self):
        self.helper('sys.stdin.read()\nprint(json.dumps({"batch": "BatchMode=yes" in sys.argv}))')
        for interactive in (True, False):
            with self.subTest(interactive=interactive), patch("sys.stdin.isatty", return_value=interactive):
                self.assertEqual(client._exchange("target", {}), {"batch": not interactive})

    def test_failed_connection_reports_ssh_exit_status_even_with_unsent_input(self):
        self.helper('print("private-marker", file=sys.stderr)\nsys.exit(255)')
        with self.assertRaisesRegex(client.Unconfirmed, "SSH exited with status 255") as error:
            client._exchange("target", {"body": "x" * 900000})
        self.assertNotIn("private-marker", str(error.exception))
