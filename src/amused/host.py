"""Own one SDK pairing and publish the shell runner as its only command."""

import asyncio
import fcntl
import getpass
import logging
import multiprocessing
import os
import pwd
import re
import signal
import stat
import sys
import tempfile
import time
from contextlib import contextmanager, nullcontext
from importlib.metadata import version
from pathlib import Path

from musegadget import config, error_report, identity, muse_api, pair as sdk_pair, tls
from musegadget.executor import COMMAND_SPECS
from musegadget.link_client import Outcome
from musegadget.service import Service, TOKEN_REFRESH_AGE_S, TOKEN_RETRY_S

from .broker import serve_local
from .operator_api import OperatorAPI, operator_uid
from .runner import RunnerClient


DEFAULT_STATE = Path("/var/lib/amused")
POLL_SECONDS = 1
STATE_RETRY_SECONDS = 5
REJECTED_SDK_TOKEN = 65
LOG = logging.getLogger(__name__)


class StateError(ValueError):
    """An operator action is needed before the SDK can use this state."""


def prepare_state() -> Path:
    directory = Path(os.environ.get("AMUSED_STATE_DIR") or DEFAULT_STATE)
    if not directory.is_absolute():
        raise StateError("AMUSED_STATE_DIR must be an absolute path")
    uid = os.geteuid()
    if uid == 0:
        raise StateError("run as the amused service account")
    if directory == DEFAULT_STATE:
        try:
            service_uid = pwd.getpwnam("amused").pw_uid
        except KeyError:
            raise StateError("the amused service account is missing") from None
        if uid != service_uid:
            raise StateError("run as the amused service account")
    directory.mkdir(mode=0o700, parents=True, exist_ok=True)
    info = directory.lstat()
    if not stat.S_ISDIR(info.st_mode) or info.st_uid != uid or info.st_mode & 0o077:
        raise StateError("state directory must be private and owned by the service UID")
    # SDK pairing and token rotation use process-wide settings. Both commands
    # are standalone processes. Never inherit the stock gadget's state or token.
    os.environ[config.STATE_DIR_ENV] = str(directory)
    os.environ.pop(config.SDK_TOKEN_ENV, None)
    return directory


@contextmanager
def exclusive(path, flags):
    fd = os.open(path, flags | os.O_NOFOLLOW, 0o600)
    try:
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            acquired = False
        else:
            acquired = True
        yield acquired
    finally:
        os.close(fd)


def _private_file(path):
    try:
        info = path.lstat()
    except FileNotFoundError:
        return False
    if not stat.S_ISREG(info.st_mode) or info.st_uid != os.geteuid() or info.st_mode & 0o077:
        raise StateError(f"{path.name} must be a private file owned by the service UID")
    return True


def _saved_identity(directory, pairing):
    if not _private_file(directory / config.IDENTITY_FILE):
        if pairing is not None:
            raise StateError("saved pairing is missing its identity")
        return None
    # load_or_create silently replaces damaged identities. Preserve the file
    # for recovery and keep the daemon from registering a different identity.
    record = config.load_json(config.IDENTITY_FILE, directory) or {}
    mac = record.get("mac")
    if not isinstance(mac, str) or not re.fullmatch(r"[0-9a-f]{2}(:[0-9a-f]{2}){5}", mac):
        raise StateError("saved identity has an invalid MAC")
    ident = identity.Identity(mac).for_pairing(pairing)
    if pairing and "node_id" in pairing and (
        ident.node_id != pairing["node_id"] or not ident.node_id.endswith("-" + ident.suffix)
    ):
        raise StateError("saved pairing does not match its identity")
    return ident


def _read_token(directory):
    try:
        token = config.sdk_token(directory)
    except ValueError as exc:
        raise StateError(str(exc)) from exc
    if not token:
        raise StateError("SDK token is empty or unreadable")
    return token


def _token_for_pairing(directory):
    token = os.environ.get("AMUSED_SDK_TOKEN")
    if _private_file(directory / config.SDK_TOKEN_FILE) and token is None:
        _read_token(directory)
        return
    if token is None:
        if not sys.stdin.isatty():
            raise StateError("set AMUSED_SDK_TOKEN or run pairing in a terminal")
        token = getpass.getpass("Muse Gadget SDK token (hidden): ")
    # Validate with the SDK before publishing the token in the live state.
    with tempfile.TemporaryDirectory(dir=directory) as tmp:
        staging = Path(tmp)
        token_path = staging / config.SDK_TOKEN_FILE
        fd = os.open(token_path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
        with os.fdopen(fd, "w", encoding="utf-8") as stream:
            stream.write(token.strip() + "\n")
            stream.flush()
            os.fsync(stream.fileno())
        _read_token(staging)
        token_path.replace(directory / config.SDK_TOKEN_FILE)


def _bluetooth_setup():
    def on_open(window):
        print(f"Choose {window.ble_name} in the Muse app within {window.timeout_s} seconds.",
              flush=True)

    try:
        result = sdk_pair.pair(on_open=on_open, force=False)
    except (ImportError, OSError, RuntimeError, tls.TrustStoreError) as exc:
        raise SystemExit(f"Bluetooth setup failed: {exc}") from None
    if result.outcome is sdk_pair.PairOutcome.INVALID_SDK_TOKEN:
        raise SystemExit(REJECTED_SDK_TOKEN)


def pair(directory):
    with exclusive(directory, os.O_DIRECTORY) as acquired:
        # Even a corrupt record may contain the only copy of rotated tokens.
        if _private_file(directory / config.PAIRING_FILE):
            raise StateError("a pairing record already exists")
        if not acquired:
            raise StateError("another process owns the pairing state")
        _saved_identity(directory, None)
        _token_for_pairing(directory)
        # SDK pair() can return with a provisioning thread still running. Fork
        # from the single-threaded pair CLI. The child inherits the writer lock,
        # even if the parent dies, and all SDK threads exit before we release it.
        worker = multiprocessing.get_context("fork").Process(target=_bluetooth_setup)
        worker.start()
        def stop_worker(*_):
            worker.terminate()

        previous = {sig: signal.signal(sig, stop_worker) for sig in (signal.SIGTERM, signal.SIGINT)}
        try:
            worker.join()
            exitcode = worker.exitcode
        finally:
            if worker.is_alive():
                worker.terminate()
                worker.join()
            for sig, handler in previous.items():
                signal.signal(sig, handler)
            worker.close()
        # The SDK writes the record before sending the last Bluetooth ACK.
        # An interruption between those events can still leave a valid pairing.
        if not _private_file(directory / config.PAIRING_FILE):
            if exitcode == REJECTED_SDK_TOKEN:
                (directory / config.SDK_TOKEN_FILE).unlink()
                raise StateError("SDK token rejected; run pairing with a replacement token")
            raise StateError("Bluetooth setup ended without a committed pairing")
        saved = config.load_json(config.PAIRING_FILE, directory)
        if problem := config.pairing_problem(saved):
            raise StateError(problem)
        _saved_identity(directory, saved)
        print("Pairing committed. Run amused status to check registration.")


class ShellCommands:
    """Limited executor supplied to Service. SDK callbacks run in worker threads."""

    def __init__(self):
        self.session = None
        self.runner = RunnerClient()

    def specs(self, **metadata):
        return {"system.run": COMMAND_SPECS["system.run"]}

    def run(self, name, params, timeout_ms):
        if name != "system.run":
            return {"ok": False, "error": "unsupported command"}
        session = self.session
        if session is None or not session.registered.is_set():
            return {"ok": False, "error": "gadget is not registered"}
        return self.runner.invoke(params, timeout_ms)


class ShellService(Service):
    def __init__(self, ident, token):
        self.shell = ShellCommands()
        super().__init__(identity=ident, executor=self.shell, sdk_token=token,
                         model_id="amused", model_name="AMuseD", guide=None)
        self.backing_off = False
        self.persistence_error = None

    def stop(self):
        self.shell.session = None
        self.shell.runner.stop()
        super().stop()

    async def _maybe_refresh(self, pairing, force=False):
        # The pinned SDK has no hook between receiving new tokens and saving
        # them. Keep its refresh policy, but retain that response across I/O errors.
        if not force and (pairing.get("access_token_saved_at", 0) > time.time() - TOKEN_REFRESH_AGE_S
                          or time.monotonic() - self._last_refresh_attempt < TOKEN_RETRY_S):
            return pairing
        self._last_refresh_attempt = time.monotonic()
        tokens, status = await asyncio.to_thread(
            muse_api.refresh_device_token, pairing["refresh_token"], self.identity.node_id,
            muse_api.api_root(pairing.get("api_url_v2", "")), self.sdk_token,
        )
        if not tokens:
            if status == 401:
                config.delete_json(config.PAIRING_FILE)
                return None
            return None if force else pairing

        rotated = {**pairing, "access_token": tokens["access_token"],
                   "refresh_token": tokens["refresh_token"], "access_token_saved_at": int(time.time())}
        while True:
            try:
                config.save_json(config.PAIRING_FILE, rotated)
            except OSError as exc:
                problem = f"cannot save rotated credentials: {exc.strerror or type(exc).__name__}"
                if problem != self.persistence_error:
                    LOG.error("%s; retaining credentials and retrying", problem)
                self.persistence_error = problem
            else:
                self.persistence_error = None
                return None if self._stop.is_set() else rotated
            # Keep the sole writer lock and the only copy of the new tokens,
            # including during graceful shutdown. A stop wakes the first retry.
            if self._stop.is_set():
                await asyncio.sleep(STATE_RETRY_SECONDS)
            else:
                await super()._sleep(STATE_RETRY_SECONDS)

    async def serve(self, session, vm, stop):
        if stop.is_set():
            return Outcome.STOPPED
        self.shell.session = session
        try:
            return await session.run(stop)
        finally:
            self.shell.session = None

    async def _sleep(self, seconds):
        # The pinned SDK reaches this hook after a failed connection or
        # revocation. Give the state lock back to commissioning on revocation.
        if not (config.state_dir() / config.PAIRING_FILE).exists():
            self.stop()
            return
        self.backing_off = True
        try:
            await super()._sleep(seconds)
        finally:
            self.backing_off = False

    def connection_state(self):
        if self.persistence_error:
            return "error"
        session = self.shell.session
        if session is not None:
            if session.registered.is_set():
                return "registered"
            if session.registered_at is not None:
                return "disconnected"
        return "disconnected" if self.backing_off else "connecting"


class Host:
    def __init__(self, directory):
        self.directory = directory
        self.stopped = asyncio.Event()
        self.service = None
        self.state = "starting"
        self.node_id = None
        self.identity = None
        self.problem = None

    def status(self):
        state = self.service.connection_state() if self.service else self.state
        result = {"state": state, "node_id": self.node_id, "registered": state == "registered"}
        problem = self.service.persistence_error if self.service else self.problem
        if problem:
            result["detail"] = problem
        return result

    def stop(self):
        self.stopped.set()
        if self.service:
            self.service.stop()

    async def _run_saved(self):
        directory = self.directory
        saved = None
        if _private_file(directory / config.PAIRING_FILE):
            saved = config.load_json(config.PAIRING_FILE, directory)
            if problem := config.pairing_problem(saved):
                raise StateError(problem)
        ident = _saved_identity(directory, saved) or identity.load_or_create(directory)
        self.identity = ident
        self.node_id = ident.node_id
        if saved is None:
            self.state = "unpaired"
            return
        token = _read_token(directory) if _private_file(directory / config.SDK_TOKEN_FILE) else None
        self.service = ShellService(ident, token)
        try:
            await self.service.run()
        finally:
            self.service.stop()
            self.service = None
        self.state = "disconnected" if (directory / config.PAIRING_FILE).exists() else "unpaired"

    async def run(self):
        while not self.stopped.is_set():
            self.problem = None
            self.node_id = None
            self.identity = None
            try:
                with exclusive(self.directory, os.O_DIRECTORY) as acquired:
                    if acquired:
                        await self._run_saved()
                    else:
                        self.state = "pairing"
            except (OSError, StateError, tls.TrustStoreError) as exc:
                self.state = "error"
                self.problem = str(exc)
            try:
                await asyncio.wait_for(self.stopped.wait(), STATE_RETRY_SECONDS if self.problem else POLL_SECONDS)
            except TimeoutError:
                pass


async def serve(directory, socket_path, *, report_crashes=False):
    host = Host(directory)
    # Protect this state even if another invocation specifies a different socket.
    with exclusive(directory / "service.lock", os.O_CREAT | os.O_RDWR) as acquired:
        if not acquired:
            raise StateError("another daemon owns the service state")
        loop = asyncio.get_running_loop()
        signals = (signal.SIGTERM, signal.SIGINT)
        for signum in signals:
            loop.add_signal_handler(signum, host.stop)
        try:
            try:
                operator = operator_uid() if directory == DEFAULT_STATE else operator_uid(None)
            except (ValueError, OSError) as exc:
                LOG.error("operator access disabled: %s", exc)
                operator = None
            api = OperatorAPI(host) if operator is not None else None
            async with serve_local(socket_path, host.status, api=api, operator_uid=operator,
                                   on_provider=api.inspect_provider if api else None):
                report = error_report.watch_run(version("amused"), directory) if report_crashes else nullcontext()
                with report:
                    await host.run()
        finally:
            for signum in signals:
                loop.remove_signal_handler(signum)
