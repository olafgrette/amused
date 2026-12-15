#!/usr/bin/env python3
"""Run from the core repo with .venv/bin/python tests/acceptance/p7_remote.py -v.

Requires an unprivileged Linux account, the project virtualenv, OpenSSH client,
ssh-keygen and sshd, and a home directory accepted by sshd StrictModes. Each
test owns its keys, known_hosts, loopback listener and disposable gadget state.
"""

from __future__ import annotations

import asyncio
import fcntl
import hashlib
import json
import os
import pwd
import shlex
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import time
import unittest
from contextlib import ExitStack, contextmanager, suppress
from pathlib import Path
from unittest.mock import patch

from musegadget import config, identity, muse_api, pair as sdk_pair
from musegadget.ble_setup import Credentials

from amused.wire import MAX_FRAME


ROOT = Path(__file__).resolve().parents[2]
SCRIPT = Path(__file__).resolve()
SSH_HOST = "p7-fixture"
TARGET_COMMAND = "sudo -n -u amused -- /opt/amused/bin/amused pair-target"
TIMEOUT = 15
AMUSED = Path(sys.executable).with_name("amused")
TARGET_MAC = "02:01:02:aa:bb:cc"
TARGET_NODE = "gadget-aabbcc"
TARGET_VM = "p7-vm"
TARGET_TOKEN = "mgst_" + "T" * 42 + "A"
LAPTOP_TOKEN = "mgst_" + "L" * 42 + "A"
ISSUED = {"access_token": "p7-issued-access", "refresh_token": "p7-issued-refresh"}
ROTATED = {"access_token": "p7-rotated-access", "refresh_token": "p7-rotated-refresh"}
LOCAL = {"access_token": "p7-laptop-access", "refresh_token": "p7-laptop-refresh"}


def require(condition, message):
    # A failed check must never format a pairing record or a credential.
    if not condition:
        raise AssertionError(message)


def fixture_env(home):
    return {
        "HOME": str(home),
        "PATH": os.defpath,
        "LC_ALL": "C",
        "PYTHONPATH": str(ROOT / "src"),
        "PYTHONNOUSERSITE": "1",
        "PYTHONDONTWRITEBYTECODE": "1",
        "XDG_CONFIG_HOME": str(home / "config"),
        "XDG_STATE_HOME": str(home / "state"),
        "XDG_CACHE_HOME": str(home / "cache"),
        "XDG_DATA_HOME": str(home / "data"),
        "TMPDIR": str(home),
    }


@contextmanager
def process(argv, **kwargs):
    with subprocess.Popen(argv, start_new_session=True, **kwargs) as child:
        try:
            yield child
        finally:
            # A pairing CLI forks the SDK process. Kill its whole group even
            # when the parent exited before its descendants closed their FDs.
            if child.returncode is None:
                with suppress(ProcessLookupError):
                    os.killpg(child.pid, signal.SIGKILL)
                child.wait(timeout=TIMEOUT)


@contextmanager
def active_sessions(root):
    # sshd creates a new session for its forced command. Stopping the listener
    # and client alone can leave that command writing into a deleted fixture.
    path = root / "accepting"
    with path.open("xb") as lock:
        try:
            yield
        finally:
            path.unlink()
            deadline = time.monotonic() + TIMEOUT + 2
            while True:
                try:
                    fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
                    break
                except BlockingIOError:
                    if time.monotonic() >= deadline:
                        raise TimeoutError("target SSH command cleanup")
                    time.sleep(0.02)


@contextmanager
def loopback_ssh(root, forced):
    ssh, sshd, keygen = (shutil.which(tool, path=os.defpath + ":/usr/sbin")
                        for tool in ("ssh", "sshd", "ssh-keygen"))
    if not all((ssh, sshd, keygen)):
        raise RuntimeError("install the OpenSSH client, ssh-keygen and sshd")
    account = pwd.getpwuid(os.geteuid()).pw_name
    client, target = root / "laptop", root / "target"
    client.mkdir(mode=0o700)
    target.mkdir(mode=0o700)
    env = fixture_env(client)
    for name in ("host_ed25519", "client_ed25519"):
        subprocess.run([keygen, "-q", "-t", "ed25519", "-N", "", "-C", "p7",
                        "-f", root / name], env=env, stdin=subprocess.DEVNULL,
                       check=True, timeout=TIMEOUT)
    # Use a high loopback port. The client pins the generated key, so a port
    # collision fails closed even if another process wins the bind race.
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    server_config = root / "sshd_config"
    server_config.write_text(f"""\
ListenAddress 127.0.0.1:{port}
HostKey "{root}/host_ed25519"
PidFile "{root}/sshd.pid"
AuthorizedKeysFile "{root}/client_ed25519.pub"
AllowUsers {account}
StrictModes yes
UsePAM no
AuthenticationMethods publickey
PasswordAuthentication no
KbdInteractiveAuthentication no
PermitUserRC no
PermitTTY no
DisableForwarding yes
LoginGraceTime 5
SetEnv "HOME={target}" "XDG_CONFIG_HOME={target}/config" PYTHONNOUSERSITE=1 "PYTHONPATH={ROOT}/src"
ForceCommand {shlex.join(forced)}
""")
    public = (root / "host_ed25519.pub").read_text().strip()
    (root / "known_hosts").write_text(f"[127.0.0.1]:{port} {public}\n")
    client_config = root / "ssh_config"
    client_config.write_text(f"""\
Host *
    HostName 127.0.0.1
    Port {port}
    User {account}
    IdentityFile "{root}/client_ed25519"
    IdentitiesOnly yes
    IdentityAgent none
    UserKnownHostsFile "{root}/known_hosts"
    GlobalKnownHostsFile /dev/null
    StrictHostKeyChecking yes
    UpdateHostKeys no
    ForwardAgent no
    ClearAllForwardings yes
    RequestTTY no
    BatchMode yes
    ConnectTimeout 3
Host !{SSH_HOST} *
    ProxyCommand /bin/false
""")
    # OpenSSH consults the login account's home even when HOME is overridden.
    # -F replaces both the system config and the real user's SSH configuration.
    bindir = root / "bin"
    bindir.mkdir(mode=0o700)
    wrapper = bindir / "ssh"
    wrapper.write_text("#!/bin/sh\nexec " + shlex.join([ssh, "-F", str(client_config)]) + ' "$@"\n')
    wrapper.chmod(0o700)
    env["PATH"] = str(bindir) + os.pathsep + env["PATH"]
    with active_sessions(root), (root / "sshd.log").open("wb") as log:
        with process([sshd, "-D", "-e", "-f", server_config], env=fixture_env(target),
                     stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=log) as daemon:
            deadline = time.monotonic() + TIMEOUT
            while not (root / "sshd.pid").exists():
                if daemon.poll() is not None:
                    raise RuntimeError("sshd startup failed: " + (root / "sshd.log").read_text().strip())
                if time.monotonic() >= deadline:
                    raise TimeoutError("sshd startup")
                time.sleep(0.02)
            yield env


def event(root, kind, **fields):
    with (root / "events").open("a") as log:
        record = json.dumps({"kind": kind, **fields})
        safe_output(record.encode())
        print(record, file=log)


def install_ble_fixture():
    """Installed by laptop-only sitecustomize before its console script runs."""
    root = Path(os.environ["P7_ROOT"])

    def fake_ble(*, on_open, force):
        stage = config.state_dir().resolve()
        require(stage.parent == root / "laptop/state/amused/commissioning",
                "BLE used state outside the laptop's private attempt directory")
        require(stage.stat().st_mode & 0o077 == 0, "BLE stage is shared")
        require(not force and not (stage / config.PAIRING_FILE).exists(), "unexpected BLE retry")
        require(config.sdk_token() == TARGET_TOKEN, "BLE used the wrong SDK token")
        require(not config.custom_server_hosts(), "BLE used the laptop's server settings")
        ident = identity.load_or_create()
        require(ident.mac == TARGET_MAC and ident.setup_node_id == TARGET_NODE,
                "BLE offered the wrong target identity")
        on_open(sdk_pair.SetupWindow(ident.ble_name, 10, True))

        def stop_laptop():
            # The harness owns this fresh group. Stop both the CLI and SDK worker.
            require(os.getpgrp() == os.getppid(), "unexpected SDK process group")
            os.killpg(os.getpgrp(), signal.SIGKILL)

        with patch.object(muse_api, "fetch_vms_with_status", return_value=([{}], 200)), ExitStack() as cuts:
            if (root / "cut-before-publish").exists():
                replace = os.replace

                def interrupt(src, dst):
                    replace(src, dst)
                    if dst == stage / ".pairing.next":
                        event(root, "ble", stage=str(stage))
                        stop_laptop()

                cuts.enter_context(patch.object(os, "replace", interrupt))
            sdk_pair._verify_and_save(
                Credentials(**ISSUED, username="p7", api_url="", api_url_v2="", noise_host="", preferred_vm_id=TARGET_VM),
                lambda save: save(), sdk_token=config.sdk_token(), node_id=ident.setup_node_id)
        for name in (config.PAIRING_FILE, config.IDENTITY_FILE, config.SDK_TOKEN_FILE):
            require((stage / name).stat().st_mode & 0o077 == 0, "shared BLE staging file")
        event(root, "ble", stage=str(stage))
        if (root / "lose-stage").exists():
            stop_laptop()
        return sdk_pair.PairResult(sdk_pair.PairOutcome.PAIRED)

    sdk_pair.pair = fake_ble


def safe_output(data):
    secrets = [TARGET_TOKEN[:12], LAPTOP_TOKEN[:12], *ISSUED.values(), *ROTATED.values(), *LOCAL.values()]
    require(not any(secret.encode() in data for secret in secrets), "credential in user-visible output")
    return data.decode(errors="replace")


def rotate(state, pairing):
    """Reload the committed target identity and run AMuseD's actual token writer."""
    from amused import host

    with host.exclusive(state, os.O_DIRECTORY) as acquired:
        require(acquired, "target did not release its import lock")
        ident = host._saved_identity(state, pairing)
        require(ident.node_id == TARGET_NODE, "target loaded another identity")
        service = host.ShellService(ident, config.sdk_token())
        with patch.object(muse_api, "refresh_device_token", return_value=(ROTATED, 200)) as refresh:
            asyncio.run(asyncio.wait_for(service._maybe_refresh(pairing, force=True), timeout=5))
            require(refresh.call_count == 1, "target did not refresh the imported token")
            args = refresh.call_args.args
            require((args[0], args[1], args[3]) == (ISSUED["refresh_token"], TARGET_NODE, TARGET_TOKEN),
                    "target refreshed with different credentials")


def target_command(root):
    """The sshd forced command dispatches only the production request command."""
    require(os.environ.get("SSH_ORIGINAL_COMMAND") == TARGET_COMMAND, "unexpected SSH command")

    def expired(*_):
        raise TimeoutError("target fixture deadline")

    signal.signal(signal.SIGALRM, expired)
    signal.alarm(TIMEOUT)
    target = root / "target"
    state = target / "gadget"
    env = fixture_env(target)
    env.update(AMUSED_STATE_DIR=str(state), AMUSED_SOCKET=str(target / "control.sock"), MUSEGADGET_STATE_DIR=str(state))
    data = sys.stdin.buffer.read(MAX_FRAME + 1)
    require(len(data) <= MAX_FRAME, "oversized fixture request")
    request = json.loads(data)
    op, attempt = request["op"], request["attempt_id"]
    event(root, "request", op=op, attempt=attempt)
    child = subprocess.run([AMUSED, "pair-target"], input=data, capture_output=True, env=env,
                           cwd=target, timeout=TIMEOUT - 2)
    sys.stderr.write(safe_output(child.stderr))
    if child.returncode:
        return child.returncode
    reply = json.loads(child.stdout)
    if reply.get("state") == "committed":
        require("registered" in reply, "target omitted registration status")
    event(root, "reply", op=op, attempt=reply.get("attempt_id"), state=reply.get("state"),
          node=reply.get("node_id"), registered=reply.get("registered"))
    if op == "import" and reply.get("state") == "committed" and not (root / "lost-ack").exists():
        pairing = config.load_json(config.PAIRING_FILE, state)
        require(pairing and all(pairing.get(k) == v for k, v in request["pairing"].items()),
                "import acknowledged before publishing the record")
        with patch.dict(os.environ, env, clear=True):
            rotate(state, pairing)
        (root / "lost-ack").touch()
        digest = hashlib.sha256((state / config.PAIRING_FILE).read_bytes()).hexdigest()
        event(root, "rotated-before-ack-loss", digest=digest)
        return 255  # No response body crosses SSH. A reconnect gets a fresh target CLI.
    sys.stdout.buffer.write(child.stdout)
    return 0


def seed(home, mac, token):
    state = home / "gadget"
    state.mkdir(mode=0o700)  # AMuseD owns this directory, as in host.prepare_state().
    config.save_json(config.IDENTITY_FILE, {"mac": mac}, state)
    path = state / config.SDK_TOKEN_FILE
    with os.fdopen(os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), "w") as f:
        f.write(token + "\n")
    return state


def snapshot(directory):
    return {p.name: p.read_bytes() for p in directory.iterdir()}


class RemotePairTests(unittest.TestCase):
    def run(self, result=None):
        # unittest skips registered cleanups on KeyboardInterrupt. Unwind owned
        # processes and state even when SIGINT or SIGTERM interrupts a test.
        with ExitStack() as self.resources:
            return super().run(result)

    def setUp(self):
        if os.geteuid() == 0:
            self.fail("run as an unprivileged user")
        if not AMUSED.is_file():
            self.fail("use the project virtualenv containing the amused console script")
        # /tmp's writable ancestor is refused by sshd StrictModes on some systems.
        self.root = Path(self.resources.enter_context(tempfile.TemporaryDirectory(
            prefix=".amused-p7-", dir=pwd.getpwuid(os.geteuid()).pw_dir)))
        self.env = self.resources.enter_context(loopback_ssh(
            self.root, [sys.executable, "-B", str(SCRIPT), "_target", str(self.root)]))
        self.laptop = self.root / "laptop"
        self.local = seed(self.laptop, "02:01:02:11:22:33", LAPTOP_TOKEN)
        config.save_json(config.PAIRING_FILE, {**LOCAL, "node_id": "homelink-112233"}, self.local)
        self.target = seed(self.root / "target", TARGET_MAC, TARGET_TOKEN)
        self.before = snapshot(self.local)
        hooks = self.root / "hooks"
        hooks.mkdir()
        # A failing sitecustomize normally lets Python continue to real BLE.
        # Fail closed if the SDK fixture cannot load.
        (hooks / "sitecustomize.py").write_text(
            "import os, traceback\ntry:\n"
            "    from p7_remote import install_ble_fixture\n    install_ble_fixture()\n"
            "except BaseException:\n    traceback.print_exc()\n    os._exit(70)\n")
        self.env.update(P7_ROOT=str(self.root),
                        PYTHONPATH=os.pathsep.join(map(str, (hooks, SCRIPT.parent, ROOT / "src"))),
                        AMUSED_STATE_DIR=str(self.local), MUSEGADGET_STATE_DIR=str(self.local),
                        AMUSED_SOCKET=str(self.laptop / "control.sock"), AMUSED_SDK_TOKEN=LAPTOP_TOKEN,
                        MUSEGADGET_SDK_TOKEN=LAPTOP_TOKEN, MUSEGADGET_CUSTOM_SERVER_HOSTS="1")

    def pair(self, *options):
        with process([AMUSED, "pair", "--remote", SSH_HOST, *options], env=self.env, cwd=self.laptop,
                     stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.PIPE) as child:
            stdout, stderr = child.communicate(timeout=TIMEOUT)
            output = safe_output(stdout) + safe_output(stderr)
            require(self.before == snapshot(self.local), "remote pair changed the laptop's own state")
            return child.returncode, output

    def events(self, kind):
        events = [json.loads(line) for line in (self.root / "events").read_text().splitlines()]
        return [item for item in events if item["kind"] == kind]

    def attempt(self):
        ids = {r["attempt"] for r in self.events("request")}
        self.assertEqual(len(ids), 1, "laptop used multiple attempt IDs")
        attempt, = ids
        self.assertRegex(attempt, r"^[0-9a-f]{32}$")
        return attempt

    def test_lost_ack_after_target_rotation(self):
        code, output = self.pair()
        self.assertEqual(code, 0, output)
        attempt = self.attempt()
        self.assertIn("committed", output.lower())
        self.assertIn(TARGET_NODE, output)
        self.assertIn("registration status unavailable", output.lower())
        stage, = self.events("ble")
        path = Path(stage["stage"])
        self.assertEqual(path.name, attempt)
        self.assertFalse(path.exists(), "laptop kept its BLE stage")
        rotation, = self.events("rotated-before-ack-loss")
        ops = [r["op"] for r in self.events("request")]
        self.assertIn("attempt-status", ops[ops.index("import") + 1:])
        # A fresh client process can also resolve the original attempt ID.
        code, output = self.pair("--resume", attempt)
        self.assertEqual(code, 0, output)
        self.assertIn("committed", output.lower())
        status = self.events("reply")[-1]
        self.assertEqual((status["op"], status["state"], status["attempt"], status["node"]),
                         ("attempt-status", "committed", attempt, TARGET_NODE))
        self.assertIsNone(status["registered"], "fixture has no registered daemon")
        self.assertEqual(self.attempt(), attempt)
        self.assertEqual(len(self.events("ble")), 1)
        self.assertEqual([r["op"] for r in self.events("request")].count("import"), 1)
        pairing = config.load_json(config.PAIRING_FILE, self.target)
        require(all(pairing.get(k) == v for k, v in ROTATED.items()), "rotated tokens were overwritten")
        self.assertEqual(hashlib.sha256((self.target / config.PAIRING_FILE).read_bytes()).hexdigest(),
                         rotation["digest"], "recovery changed the rotated record")
        self.assertEqual(pairing["node_id"], TARGET_NODE)
        self.assertRegex(pairing["pairing_id"], r"^[0-9a-f]{32}$")
        self.assertEqual(pairing["preferred_vm_id"], TARGET_VM)
        self.assertEqual(config.load_json(config.IDENTITY_FILE, self.target), {"mac": TARGET_MAC})

    def test_lost_staged_record_before_import(self):
        (self.root / "lose-stage").touch()
        code, output = self.pair()
        self.assertEqual(code, -signal.SIGKILL, output)
        self.assertNotIn("committed", output.lower())
        attempt = self.attempt()
        stage, = self.events("ble")
        path = Path(stage["stage"]) / config.PAIRING_FILE
        pairing = config.load_json(config.PAIRING_FILE, path.parent)
        require(pairing is not None and pairing.get("refresh_token") == ISSUED["refresh_token"],
                "laptop did not save the issued record")
        path.unlink()
        code, output = self.pair("--resume", attempt)
        self.assertNotEqual(code, 0, output)
        self.assertIn("orphan", output.lower())
        self.assertIn("remove", output.lower())
        self.assertIn("muse", output.lower())
        status = self.events("reply")[-1]
        self.assertEqual((status["op"], status["state"], status["attempt"], status["node"]),
                         ("attempt-status", "pending", attempt, TARGET_NODE))
        # Only explicit operator release may discard the pending reservation.
        code, output = self.pair("--release", attempt)
        self.assertEqual(code, 0, output)
        self.assertEqual(self.events("reply")[-1]["state"], "released")
        self.assertFalse(path.parent.exists(), "laptop kept its released attempt stage")
        self.assertEqual(self.attempt(), attempt)
        ops = [r["op"] for r in self.events("request")]
        self.assertIn("attempt-status", ops)
        self.assertNotIn("import", ops)
        self.assertEqual(len(self.events("ble")), 1)
        self.assertFalse((self.target / config.PAIRING_FILE).exists())

    def test_resume_after_sdk_wrote_next_pairing(self):
        (self.root / "cut-before-publish").touch()
        code, output = self.pair()
        self.assertEqual(code, -signal.SIGKILL, output)
        attempt = self.attempt()
        stage, = self.events("ble")
        path = Path(stage["stage"])
        self.assertFalse((path / config.PAIRING_FILE).exists())
        issued = config.load_json(".pairing.next", path)
        require(issued and issued.get("refresh_token") == ISSUED["refresh_token"], "SDK recovery copy missing")
        code, output = self.pair("--resume", attempt)
        self.assertEqual(code, 0, output)
        self.assertIn("committed", output.lower())
        self.assertFalse(path.exists())
        saved = config.load_json(config.PAIRING_FILE, self.target)
        self.assertEqual(saved["pairing_id"], issued["pairing_id"])
        self.assertEqual(saved["node_id"], TARGET_NODE)
        self.assertEqual(len(self.events("ble")), 1)
        self.assertEqual([r["op"] for r in self.events("request")].count("import"), 1)


if __name__ == "__main__":
    if sys.argv[1:2] == ["_target"]:
        root = Path(sys.argv[2])
        accepting = root / "accepting"
        with accepting.open("rb") as lock:
            fcntl.flock(lock, fcntl.LOCK_SH)
            if accepting.exists():
                raise SystemExit(target_command(root))
        raise SystemExit(1)
    for sig in (signal.SIGTERM, signal.SIGHUP):
        signal.signal(sig, signal.default_int_handler)
    unittest.main()
