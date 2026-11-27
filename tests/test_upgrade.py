"""Offline stub tests for systemd/upgrade-paired-host. No root or units."""
import os
import pwd
import signal
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

SCRIPT = Path(__file__).parent.parent / "systemd" / "upgrade-paired-host"
OPERATOR = pwd.getpwuid(os.getuid()).pw_name

FAKE_CLI = '''
import json
import sys
from pathlib import Path

ENV = Path(__file__).resolve().parents[2]


def status():
    try:
        marker = (ENV / "installed.txt").read_text()
    except OSError:
        marker = ""
    node = "node-wrong" if "badhealth" in marker else "node-test-1"
    return {"state": "registered", "node_id": node, "registered": True}


def main():
    args = sys.argv[1:]
    if args[:2] == ["sdk", "list"]:
        print("[]")
    elif args == ["sdk", "identity"]:
        if "nogrant" in (ENV / "installed.txt").read_text():
            return 1
        print(json.dumps({"node_id": status()["node_id"]}))
    elif args == ["status"]:
        print(json.dumps(status()))
    elif args[:3] == ["rpc", "call", "status.get"]:
        print(json.dumps({"jsonrpc": "2.0", "id": "p2", "result": status()}))
    else:
        return 2
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
'''

PYTHON_WRAPPER = '''#!/bin/sh
bin_dir=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
env_root=$(dirname -- "$bin_dir")
PYTHONPATH="$env_root/lib" exec /usr/bin/python3 "$@"
'''

SYSTEMCTL = '''#!/usr/bin/env bash
state="$AMUSED_UPGRADE_ROOT/state"
mkdir -p "$state"
action=$1; shift
[[ ${1:-} == --quiet ]] && shift
unit=${1:-}
case "$action" in
  is-active) [[ -f "$state/active-$unit" ]] ;;
  stop) rm -f "$state/active-$unit" ;;
  start|restart) touch "$state/active-$unit" ;;
  *) exit 2 ;;
esac
'''

RUNUSER = '''#!/usr/bin/env bash
shift 2
[[ $1 == -- ]] && shift
exec "$@"
'''

# Exercise GNU install's partial destination when it hits RLIMIT_FSIZE.
SIZE_LIMITED_INSTALL = '''#!/bin/sh
ulimit -c 0
ulimit -f 0
exec /usr/bin/install "$@"
'''

UV = '''#!/usr/bin/env bash
python_path="" wheel=""
while [[ $# -gt 0 ]]; do
  case "$1" in
    --python) python_path=$2; shift 2 ;;
    *) wheel=$1; shift ;;
  esac
done
base=$(basename -- "$wheel")
case "$base" in
  *badstage*) exit 1 ;;
  *slow*) sleep 30 ;;
esac
env_root=$(dirname -- "$python_path")/..
mkdir -p "$env_root/lib/amused/new_package"
touch "$env_root/lib/amused/new_package/__init__.py"
printf '%s' "$base" > "$env_root/installed.txt"
'''


def write(path, text, mode=0o755):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text)
    path.chmod(mode)


class UpgradeTests(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.root = self.tmp / "root"
        env = self.root / "opt" / "amused"
        write(env / "bin" / "python", PYTHON_WRAPPER)
        write(env / "bin" / "amused",
              PYTHON_WRAPPER.replace('"$@"', '"-m" "amused.cli" "$@"'))
        write(env / "lib" / "amused" / "__init__.py", "", 0o644)
        write(env / "lib" / "amused" / "cli.py", FAKE_CLI, 0o644)
        (env / "installed.txt").write_text("amused-0.whl")
        state = self.root / "state"
        write(state / "active-amused.service", "", 0o644)
        write(state / f"active-amused-shell@{OPERATOR}.socket", "", 0o644)
        self.stubs = self.tmp / "stubs"
        for name, body in (("systemctl", SYSTEMCTL), ("runuser", RUNUSER),
                           ("uv", UV), ("setfacl", "#!/bin/sh\nexit 0\n")):
            write(self.stubs / name, body)
        self.wheel = self.tmp / "amused-1.whl"
        self.wheel.write_text("fake wheel")

    def run_upgrade(self, wheel=None, operator=OPERATOR, deadline="3", **kw):
        env = {**os.environ,
               "PATH": f"{self.stubs}:/usr/bin:/bin",
               "AMUSED_UPGRADE_ROOT": str(self.root),
               "AMUSED_UPGRADE_SERVICE_USER": OPERATOR,
               "AMUSED_UPGRADE_HEALTH_DEADLINE_S": deadline}
        return subprocess.run(["bash", str(SCRIPT), str(wheel or self.wheel), operator],
                              capture_output=True, text=True, timeout=30, env=env, **kw)

    def installed(self):
        return (self.root / "opt" / "amused" / "installed.txt").read_text()

    def test_success_is_repeatable_and_keeps_one_previous(self):
        first = self.run_upgrade()
        self.assertEqual(first.returncode, 0, first.stderr)
        self.assertIn("node-test-1", first.stdout)
        self.assertEqual(self.installed(), "amused-1.whl")
        self.assertEqual(
            (self.root / "opt" / "amused-previous" / "installed.txt").read_text(),
            "amused-0.whl")
        self.assertEqual((self.root / "etc" / "amused" / "operator").read_text().strip(),
                         OPERATOR)
        wheel2 = self.tmp / "amused-2.whl"
        wheel2.write_text("fake wheel 2")
        second = self.run_upgrade(wheel2)
        self.assertEqual(second.returncode, 0, second.stderr)
        self.assertEqual(self.installed(), "amused-2.whl")
        self.assertEqual(
            (self.root / "opt" / "amused-previous" / "installed.txt").read_text(),
            "amused-1.whl")
        self.assertEqual(list((self.root / "opt").glob(".amused-upgrade.*")), [])

    def test_grant_is_immutable_and_operator_is_exact(self):
        write(self.root / "etc" / "amused" / "operator", "someone-else\n", 0o644)
        refused = self.run_upgrade()
        self.assertEqual(refused.returncode, 1)
        self.assertEqual(self.installed(), "amused-0.whl")
        for bad in ("root", "amused-user-that-does-not-exist"):
            with self.subTest(operator=bad):
                self.assertEqual(self.run_upgrade(operator=bad).returncode, 2)
        self.assertEqual(self.installed(), "amused-0.whl")

    def test_existing_grant_and_directory_survive_upgrade_and_rollback(self):
        grant = self.root / "etc" / "amused" / "operator"
        write(grant, OPERATOR, 0o640)
        grant.parent.chmod(0o750)

        def metadata(path):
            st = path.stat()
            return st.st_ino, st.st_uid, st.st_gid, st.st_mode, st.st_ctime_ns

        original = metadata(grant), metadata(grant.parent)
        write(self.stubs / "install", SIZE_LIMITED_INSTALL)
        for wheel, expected in ((self.wheel, 0), (self.tmp / "amused-badhealth.whl", 1)):
            with self.subTest(wheel=wheel.name):
                wheel.touch()
                result = self.run_upgrade(wheel, deadline="3" if expected == 0 else "1")
                self.assertEqual(result.returncode, expected, result.stderr)
                self.assertEqual(grant.read_text(), OPERATOR)
                self.assertEqual((metadata(grant), metadata(grant.parent)), original)

    def test_refuses_symlink_and_nonregular_grants(self):
        grant = self.root / "etc" / "amused" / "operator"
        grant.parent.mkdir(parents=True)
        target = self.tmp / "real-grant"
        write(target, OPERATOR, 0o600)
        for kind in ("symlink", "dangling", "directory", "fifo"):
            with self.subTest(kind=kind):
                if kind == "directory":
                    grant.mkdir()
                elif kind == "fifo":
                    os.mkfifo(grant)
                else:
                    grant.symlink_to(target if kind == "symlink" else self.tmp / "missing")
                original = grant.lstat()
                result = self.run_upgrade()
                self.assertEqual(result.returncode, 1, result.stderr)
                self.assertEqual(grant.lstat().st_ino, original.st_ino)
                self.assertEqual(self.installed(), "amused-0.whl")
                self.assertFalse((self.root / "opt" / "amused-previous").exists())
                if kind == "directory":
                    grant.rmdir()
                else:
                    grant.unlink()
        self.assertEqual(target.read_text(), OPERATOR)

    def test_grant_preparation_failure_publishes_nothing(self):
        write(self.stubs / "install", SIZE_LIMITED_INSTALL)
        result = self.run_upgrade()
        self.assertEqual(result.returncode, 1, result.stderr)
        self.assertIn("restored", result.stderr)
        self.assertEqual(list((self.root / "etc" / "amused").iterdir()), [])
        self.assertEqual(self.installed(), "amused-0.whl")
        self.assertTrue((self.root / "state" / "active-amused.service").exists())

    def test_grant_appearing_during_install_survives_rollback(self):
        grant = self.root / "etc" / "amused" / "operator"
        grant.parent.mkdir(parents=True)
        write(self.stubs / "uv", UV + '''
umask 077
printf 'another login' > "$AMUSED_UPGRADE_ROOT/etc/amused/operator"
''')
        result = self.run_upgrade()
        self.assertEqual(result.returncode, 1, result.stderr)
        self.assertEqual(grant.read_text(), "another login")
        self.assertEqual(grant.stat().st_mode & 0o777, 0o600)
        self.assertEqual(list(grant.parent.iterdir()), [grant])
        self.assertEqual(self.installed(), "amused-0.whl")

    def on_grant_move(self, commands):
        write(self.stubs / "mv", '''#!/usr/bin/env bash
set -e
grant="$AMUSED_UPGRADE_ROOT/etc/amused/operator"
if [[ ${@: -2:1} == "$grant" ]]; then
''' + commands + '''
fi
exec /usr/bin/mv "$@"
''')

    def roll_back_failed_health(self):
        bad = self.tmp / "amused-badhealth.whl"
        bad.touch()
        result = self.run_upgrade(bad, deadline="1")
        self.assertEqual(result.returncode, 1, result.stderr)
        self.assertEqual(self.installed(), "amused-0.whl")
        self.assertTrue((self.root / "state" / "active-amused.service").exists(), result.stderr)
        return result

    def test_rollback_preserves_a_replacement_grant(self):
        grant = self.root / "etc" / "amused" / "operator"
        write(self.root / "state" / "replacement", "another login", 0o600)
        self.on_grant_move('/usr/bin/mv -T -- "$AMUSED_UPGRADE_ROOT/state/replacement" "$grant"')
        self.roll_back_failed_health()
        self.assertEqual(grant.read_text(), "another login")
        self.assertEqual(grant.stat().st_mode & 0o777, 0o600)
        self.assertEqual(list(grant.parent.iterdir()), [grant])

    def test_rollback_when_the_grant_was_removed_during_detach(self):
        self.on_grant_move('rm -- "$grant"')
        self.roll_back_failed_health()
        self.assertEqual(list((self.root / "etc" / "amused").iterdir()), [])

    def test_rollback_keeps_broker_stopped_if_published_grant_cannot_be_removed(self):
        grant = self.root / "etc" / "amused" / "operator"
        self.on_grant_move('chmod 0555 -- "$(dirname -- "$grant")"')
        bad = self.tmp / "amused-badhealth.whl"
        bad.touch()
        try:
            result = self.run_upgrade(bad, deadline="1")
        finally:
            grant.parent.chmod(0o755)
        self.assertEqual(result.returncode, 1, result.stderr)
        self.assertEqual(self.installed(), "amused-0.whl")
        self.assertFalse((self.root / "state" / "active-amused.service").exists(), result.stderr)
        self.assertEqual(grant.read_text(), OPERATOR + "\n")
        staged, = grant.parent.glob(".operator.*/new")
        self.assertTrue(grant.samefile(staged))
        self.assertIn(str(grant), result.stderr)
        self.assertIn(str(staged), result.stderr)
        self.assertIn("remains stopped", result.stderr)

    def test_rollback_preserves_a_grant_edited_in_place(self):
        grant = self.root / "etc" / "amused" / "operator"
        write(self.stubs / "ln", '''#!/usr/bin/env bash
/usr/bin/ln "$@" || exit 1
printf 'another login' > "${@: -1}"
''')
        self.roll_back_failed_health()
        self.assertEqual(grant.read_bytes(), b"another login")
        self.assertEqual(list(grant.parent.iterdir()), [grant])

    def test_rollback_preserves_grant_permissions_changed_during_detach(self):
        grant = self.root / "etc" / "amused" / "operator"
        self.on_grant_move('chmod 0600 "$grant"')
        self.roll_back_failed_health()
        self.assertEqual(grant.read_text(), OPERATOR + "\n")
        self.assertEqual(grant.stat().st_mode & 0o777, 0o600)
        self.assertEqual(list(grant.parent.iterdir()), [grant])

    def test_rollback_retains_both_grants_after_a_collision(self):
        grant = self.root / "etc" / "amused" / "operator"
        write(self.root / "state" / "first", "first admin grant", 0o640)
        write(self.root / "state" / "second", "second admin grant", 0o600)
        self.on_grant_move('''
/usr/bin/mv -T -- "$AMUSED_UPGRADE_ROOT/state/first" "$grant"
/usr/bin/mv "$@"
/usr/bin/mv -T -- "$AMUSED_UPGRADE_ROOT/state/second" "$grant"
exit 0
''')
        result = self.roll_back_failed_health()
        self.assertEqual(grant.read_text(), "second admin grant")
        self.assertEqual(grant.stat().st_mode & 0o777, 0o600)
        detached, = grant.parent.glob(".operator.*/detached")
        self.assertEqual(detached.read_text(), "first admin grant")
        self.assertEqual(detached.stat().st_mode & 0o777, 0o640)
        self.assertIn(str(detached), result.stderr)

    def test_restrictive_umask_exposes_only_the_installed_package(self):
        env = self.root / "opt" / "amused"
        backup = self.root / "opt" / "amused-previous"
        (env / "installed.txt").chmod(0o600)
        state = self.root / "var" / "lib" / "amused" / "private"
        write(state, "paired state", 0o600)
        state.parent.chmod(0o700)
        grant = self.root / "etc" / "amused" / "operator"
        grant.parent.mkdir(parents=True)
        grant.parent.chmod(0o750)

        result = self.run_upgrade(umask=0o077)
        self.assertEqual(result.returncode, 0, result.stderr)
        package = env / "lib" / "amused" / "new_package"
        self.assertEqual(package.stat().st_mode & 0o777, 0o755)
        self.assertEqual((package / "__init__.py").stat().st_mode & 0o777, 0o644)
        self.assertEqual(state.read_text(), "paired state")
        self.assertEqual(state.stat().st_mode & 0o777, 0o600)
        self.assertEqual(state.parent.stat().st_mode & 0o777, 0o700)
        self.assertEqual(grant.parent.stat().st_mode & 0o777, 0o750)
        self.assertEqual(grant.stat().st_mode & 0o777, 0o644)
        self.assertEqual((env / "installed.txt").stat().st_mode & 0o777, 0o600)
        self.assertEqual((backup / "installed.txt").stat().st_mode & 0o777, 0o600)
        self.assertEqual((backup / ".amused-upgrade-backup").stat().st_mode & 0o777, 0o600)

    def test_unmanaged_existing_backup_is_preserved(self):
        existing = self.root / "opt" / "amused-previous" / "local-data"
        write(existing, "keep this")
        refused = self.run_upgrade()
        self.assertEqual(refused.returncode, 1, refused.stderr)
        self.assertIn("unmanaged backup", refused.stderr)
        self.assertEqual(existing.read_text(), "keep this")
        self.assertEqual(self.installed(), "amused-0.whl")

    def test_stage_failure_changes_nothing(self):
        bad = self.tmp / "amused-badstage-9.whl"
        bad.write_text("x")
        result = self.run_upgrade(bad)
        self.assertEqual(result.returncode, 1)
        self.assertIn("restored", result.stderr)
        self.assertEqual(self.installed(), "amused-0.whl")
        self.assertTrue((self.root / "state" / "active-amused.service").exists())

    def test_failed_health_rolls_back_env_and_new_grant(self):
        bad = self.tmp / "amused-badhealth-9.whl"
        bad.write_text("x")
        result = self.run_upgrade(bad)
        self.assertEqual(result.returncode, 1, result.stderr)
        self.assertIn("node-test-1", result.stderr)
        self.assertEqual(self.installed(), "amused-0.whl")
        self.assertFalse((self.root / "etc" / "amused" / "operator").exists())
        self.assertTrue((self.root / "state" / "active-amused.service").exists())
        failed = list((self.root / "opt").glob(".amused-upgrade.*/failed-env"))
        self.assertEqual(len(failed), 1)

    def test_registered_status_without_operator_grant_rolls_back(self):
        bad = self.tmp / "amused-nogrant-9.whl"
        bad.write_text("x")
        result = self.run_upgrade(bad, deadline="1")
        self.assertEqual(result.returncode, 1, result.stderr)
        self.assertEqual(self.installed(), "amused-0.whl")
        self.assertFalse((self.root / "etc" / "amused" / "operator").exists())

    def test_term_during_stage_leaves_live_env_unchanged(self):
        slow = self.tmp / "amused-slow-9.whl"
        slow.write_text("x")
        env = {**os.environ, "PATH": f"{self.stubs}:/usr/bin:/bin",
               "AMUSED_UPGRADE_ROOT": str(self.root),
               "AMUSED_UPGRADE_SERVICE_USER": OPERATOR,
               "AMUSED_UPGRADE_HEALTH_DEADLINE_S": "3"}
        proc = subprocess.Popen(
            ["bash", str(SCRIPT), str(slow), OPERATOR],
            stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
            env=env, start_new_session=True)
        try:
            import time
            time.sleep(1)
            os.killpg(proc.pid, signal.SIGTERM)
            _, stderr = proc.communicate(timeout=10)
        finally:
            if proc.poll() is None:
                proc.kill()
        self.assertEqual(proc.returncode, 143, stderr)
        self.assertEqual(self.installed(), "amused-0.whl")


if __name__ == "__main__":
    unittest.main()
