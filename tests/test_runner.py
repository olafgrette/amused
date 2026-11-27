import asyncio
import contextlib
import json
import multiprocessing
import os
import pwd
import signal
import socket
import tempfile
import time
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from unittest.mock import AsyncMock, patch

from musegadget import config
from musegadget.executor import MAX_OUTPUT_BYTES, SAFE_PATH
from musegadget.identity import Identity
from musegadget.link_client import LinkSession, MAX_CONTROL_MESSAGE_BYTES, Outcome

from amused import runner
from amused.host import ShellService
from amused.wire import recv_frame, send_frame


@contextlib.contextmanager
def running_socket(path, broker_uid):
    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as listener:
        listener.bind(str(path))
        os.chmod(path, 0o666)  # Exercise peer credentials independently of socket mode.
        listener.listen(8)
        process = multiprocessing.get_context("spawn").Process(
            target=runner.serve, args=(listener, broker_uid),
        )
        process.start()
        try:
            yield
        finally:
            process.terminate()
            process.join(5)
            if process.is_alive():
                process.kill()
                process.join()
            process.close()


@unittest.skipIf(os.getuid() == 0, "run shell integration tests as an ordinary login account")
class RunnerTests(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.path = self.tmp / "runner.sock"
        self.enterContext(patch.dict(os.environ, {
            "AMUSED_RUNNER_SOCKET": str(self.path),
            "AMUSED_TEST_SENTINEL": "private",
            "LANG": "C.UTF-8",
        }))

    def start(self):
        self.enterContext(running_socket(self.path, os.getuid()))

    def connect(self):
        sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        self.addCleanup(sock.close)
        sock.settimeout(5)
        sock.connect(str(self.path))
        return sock

    def call(self, **params):
        result = runner.invoke_shell(params, 5000)
        self.assertTrue(result["ok"], result.get("error"))
        return result["payload"]

    def test_login_uid_groups_home_environment_status(self):
        self.start()
        result = self.call(command=(
            'id -u; id -G; pwd -P; printf "%s\\n" "$HOME" "$USER" "$LOGNAME" "$PATH" "$LANG" '
            '"${AMUSED_TEST_SENTINEL-absent}" "${AMUSED_RUNNER_SOCKET-absent}"; '
            'printf problem >&2; exit 17'
        ))
        uid, groups, *rest = result["stdout"].splitlines()
        account = pwd.getpwuid(os.getuid())
        self.assertEqual(int(uid), account.pw_uid)
        self.assertEqual(set(map(int, groups.split())), set(os.getgroups()) | {os.getgid()})
        self.assertEqual(rest, [
            os.path.realpath(account.pw_dir), account.pw_dir, account.pw_name, account.pw_name,
            SAFE_PATH, "C.UTF-8", "absent", "absent",
        ])
        self.assertEqual(result["stderr"], "problem")
        self.assertEqual(result["exit_code"], 17)
        self.assertFalse(result["timed_out"])
        self.assertFalse(result["truncated"])
        self.assertEqual(self.call(command="pwd -P", cwd=str(self.tmp))["stdout"].strip(),
                         str(self.tmp.resolve()))

    def test_sdk_invocation_reaches_the_runner_and_returns_a_link_result(self):
        self.start()
        invocation = {"id": "example-1", "method": "link.invoke", "command": "system.run",
                      "params": {"command": "id -u"}, "timeout_ms": 5000}
        result = AsyncMock()

        async def fake_transport(session, stop):
            session.registered.set()
            await session._invoke(invocation)
            return Outcome.STOPPED

        service = ShellService(Identity("02:00:00:00:00:01"), None)
        vm = {"vm_id": "fixture", "vm_name": "fixture", "vm_auth_token": "fixture"}
        self.enterContext(patch.dict(os.environ, {config.STATE_DIR_ENV: str(self.tmp)}))
        with patch.object(LinkSession, "run", fake_transport), patch.object(LinkSession, "send", result):
            asyncio.run(service._session(vm, {}))
        result.assert_awaited_once()
        reply, = result.await_args.args
        self.assertEqual((reply["method"], reply["id"], reply["ok"]),
                         ("link.result", invocation["id"], True))
        self.assertEqual(reply["payload"]["stdout"].strip(), str(os.getuid()))
        self.assertEqual(reply["payload"]["exit_code"], 0)

    def test_timeout_kills_process_group_and_cannot_exceed_caller_budget(self):
        self.start()
        self.call(command=":")  # Wait for the activated process before the short call.
        result = runner.invoke_shell({
            "command": 'sleep 10 & printf "%s" "$!"; wait',
            "cwd": str(self.tmp), "timeout_ms": 600000,
        }, 300)
        self.assertTrue(result["ok"], result.get("error"))
        payload = result["payload"]
        self.assertTrue(payload["timed_out"])
        self.assertEqual(payload["exit_code"], -signal.SIGKILL)
        child = Path(f"/proc/{int(payload['stdout'])}/stat")
        until = time.monotonic() + 1
        while time.monotonic() < until:
            try:
                state = child.read_text().split(") ")[1].split()[0]
            except FileNotFoundError:
                break
            if state == "Z":
                break
            time.sleep(0.01)
        else:
            self.fail("shell descendant survived the process group timeout")

    def test_output_bound_with_worst_case_json_escaping(self):
        self.start()
        result = self.call(command="head -c 150000 /dev/zero; head -c 150000 /dev/zero >&2")
        self.assertTrue(result["truncated"])
        self.assertEqual(result["exit_code"], 0)
        for key in ("stdout", "stderr"):
            self.assertTrue(result[key])
            self.assertLessEqual(len(json.dumps(result[key])) - 2, MAX_OUTPUT_BYTES)
        envelope = {"method": "link.result", "id": "sample", "ok": True, "payload": result}
        self.assertLess(len(json.dumps(envelope).encode()) + 4, MAX_CONTROL_MESSAGE_BYTES)

    def test_socket_mode_does_not_grant_another_uid_shell_access(self):
        self.enterContext(running_socket(self.path, os.getuid() + 1))
        result = runner.invoke_shell({"command": ": > ran", "cwd": str(self.tmp)}, 5000)
        self.assertFalse(result["ok"])
        self.assertFalse((self.tmp / "ran").exists())

    def test_only_system_run_and_valid_arguments(self):
        self.start()
        for name, params in (
            ("file.write", {"command": ": > ran", "cwd": str(self.tmp)}),
            ("device.health", {}), ("system.run", {"command": "x\0y"}),
            ("system.run", {"command": ":", "cwd": True}),
            ("system.run", {"command": ":", "timeout_ms": False}),
        ):
            with self.subTest(name=name, params=params), self.connect() as sock:
                send_frame(sock, {"method": name, "params": params,
                                  "deadline_ns": time.monotonic_ns() + 5_000_000_000})
                result, fd = recv_frame(sock)
                self.assertIsNone(fd)
                self.assertFalse(result["ok"])
        self.assertFalse((self.tmp / "ran").exists())

    def test_queued_command_expires_before_start(self):
        self.start()
        self.call(command=":")
        # Each connection occupies a worker waiting for its first frame.
        held = [self.connect() for _ in range(runner.MAX_ACTIVE)]
        with self.connect() as queued:
            send_frame(queued, {
                "method": "system.run", "params": {"command": ": > ran", "cwd": str(self.tmp)},
                "deadline_ns": time.monotonic_ns() + 100_000_000,
            })
            queued.settimeout(0.2)
            with self.assertRaises(TimeoutError):
                queued.recv(1)
            for sock in held:
                sock.close()
            queued.settimeout(5)
            result, fd = recv_frame(queued)
        self.assertIsNone(fd)
        self.assertFalse(result["ok"])
        self.assertIn("deadline", result["error"])
        self.assertFalse((self.tmp / "ran").exists())

    def test_unexpected_descriptor_is_closed(self):
        self.start()
        read_fd, write_fd = os.pipe()
        self.addCleanup(os.close, read_fd)
        with self.connect() as sock:
            send_frame(sock, {"jsonrpc": "2.0", "id": "x",
                              "result": {"fd": "write", "transfer": "x"}}, fd=write_fd)
            self.assertEqual(sock.recv(1), b"")
        os.set_blocking(read_fd, False)
        self.assertEqual(os.read(read_fd, 1), b"")
        self.assertEqual(self.call(command=":")["exit_code"], 0)

    def test_client_rejects_large_or_fd_bearing_reply(self):
        read_fd, write_fd = os.pipe()
        self.addCleanup(os.close, read_fd)
        replies = (
            ({"jsonrpc": "2.0", "id": "x", "result": {"fd": "write", "transfer": "x"}}, write_fd),
            ({"ok": True, "payload": {"stdout": "x" * MAX_CONTROL_MESSAGE_BYTES}}, None),
        )
        with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as listener, ThreadPoolExecutor(1) as pool:
            listener.bind(str(self.path))
            listener.listen()
            listener.settimeout(5)
            for reply, fd in replies:
                future = pool.submit(runner.invoke_shell, {"command": ":"}, 5000)
                with listener.accept()[0] as conn:
                    conn.settimeout(5)
                    recv_frame(conn)
                    send_frame(conn, reply, fd=fd)
                result = future.result(5)
                self.assertFalse(result["ok"])
                self.assertIn("outcome_unknown", result["error"])
        os.set_blocking(read_fd, False)
        self.assertEqual(os.read(read_fd, 1), b"")

    def test_missing_runner_is_unavailable(self):
        result = runner.invoke_shell({"command": ":"}, 100)
        self.assertFalse(result["ok"])
        self.assertIn("unavailable", result["error"])


if __name__ == "__main__":
    unittest.main()
