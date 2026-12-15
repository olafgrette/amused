"""Own one SDK pairing and publish the shell runner and local provider commands."""

import asyncio
from collections.abc import Mapping
from dataclasses import replace
import fcntl
import getpass
import json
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
from contextlib import contextmanager, nullcontext, suppress
from importlib.metadata import version
from pathlib import Path

from musegadget import config, error_report, identity, muse_api, pair as sdk_pair, tls
from musegadget.commands import DEFAULT_TIMEOUT_MS, MAX_TIMEOUT_MS, TIMEOUT_GRACE_MS
from musegadget.executor import COMMAND_SPECS
from musegadget.link_client import MAX_CONTROL_MESSAGE_BYTES, REGISTER_ID_BYTES, Outcome, encode_message
from musegadget.service import HEALTHY_SESSION_S, Service, TOKEN_REFRESH_AGE_S, TOKEN_RETRY_S

from .broker import RpcError, serve_local
from .grants import read_provider_grants
from .operator_api import OperatorAPI, operator_uid
from .providers import ProviderRegistry
from .runner import RunnerClient


DEFAULT_STATE = Path("/var/lib/amused")
DEFAULT_PROVIDER_CONFIG = Path("/etc/amused/providers.json")
GRANT_LOOKUP_TIMEOUT_S = 10
CATALOG_COALESCE_S = 1.0
POLL_SECONDS = 1
STATE_RETRY_SECONDS = 5
REJECTED_SDK_TOKEN = 65
NO_NODE_ID_RECOVERY = (
    f"{config.NO_NODE_ID} Stop the daemon and back up its private state. Move pairing.json to private storage "
    "outside the state directory, run amused pair, then start the daemon."
)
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
    # The SDK sweeps directories it owns on revocation. AMuseD keeps its
    # service lock and commissioning receipts across owners.
    resolved = directory.resolve()
    if (resolved.is_relative_to(config.DEFAULT_STATE_DIR.resolve())
            or any((path / config.OWNED_MARK_FILE).exists() for path in (resolved, *resolved.parents))):
        raise StateError("the SDK manages this path. Set AMUSED_STATE_DIR to a dedicated AMuseD directory")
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
def exclusive(path, flags, *, retry_delays=()):
    fd = os.open(path, flags | os.O_NOFOLLOW, 0o600)
    try:
        for delay in (0, *retry_delays):
            if delay:
                time.sleep(delay)
            try:
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                continue
            yield True
            return
        yield False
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


def _check_saved_pairing(saved):
    problem = config.pairing_problem(saved)
    if problem == config.NO_NODE_ID:
        problem = NO_NODE_ID_RECOVERY
    if problem:
        raise StateError(problem)


def _read_token(directory):
    try:
        token = config.sdk_token(directory)
    except UnicodeError:
        raise StateError("SDK token is not valid UTF-8") from None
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
    _save_token(directory, token)


def _save_token(directory, token, *, replace=True):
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
        destination = directory / config.SDK_TOKEN_FILE
        if replace:
            token_path.replace(destination)
        else:
            # An administrator can provision the file while the laptop prompts.
            os.link(token_path, destination)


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


def pair(directory, *, staging=False):
    from .commissioning import check_pairing_scratch, recover_for_host

    with exclusive(directory, os.O_DIRECTORY) as acquired:
        # Even a corrupt record may contain the only copy of rotated tokens.
        if _private_file(directory / config.PAIRING_FILE):
            saved = config.load_json(config.PAIRING_FILE, directory)
            if saved and "node_id" not in saved and config.pairing_problem(saved) == config.NO_NODE_ID:
                raise StateError(NO_NODE_ID_RECOVERY)
            raise StateError("a pairing record already exists")
        if not acquired:
            raise StateError("another process owns the pairing state")
        if recover_for_host(directory, None):
            raise StateError("a remote commissioning attempt owns the pairing state")
        check_pairing_scratch(directory)
        _saved_identity(directory, None)
        _token_for_pairing(directory)
        # SDK pair() can return with a provisioning thread still running. Fork
        # from the single-threaded pair CLI. The child inherits the writer lock,
        # even if the parent dies, and all SDK threads exit before we release it.
        worker = multiprocessing.get_context("fork").Process(target=_bluetooth_setup)
        worker.start()
        interrupted = False

        def stop_worker(*_):
            nonlocal interrupted
            interrupted = True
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
        if staging and interrupted:
            # The laptop may have a valid record. Leave import to explicit resume.
            raise KeyboardInterrupt
        # The SDK writes the record before sending the last Bluetooth ACK.
        # An interruption between those events can still leave a valid pairing.
        if not _private_file(directory / config.PAIRING_FILE):
            if exitcode == REJECTED_SDK_TOKEN:
                (directory / config.SDK_TOKEN_FILE).unlink()
                if staging:
                    raise StateError("Target SDK token rejected. Replace the token on the target and "
                                     "release this attempt with --release before starting a new pairing.")
                raise StateError("SDK token rejected; run pairing with a replacement token")
            raise StateError("Bluetooth setup ended without a committed pairing")
        saved = config.load_json(config.PAIRING_FILE, directory)
        _check_saved_pairing(saved)
        _saved_identity(directory, saved)
        if not staging:
            print("Pairing committed. Run amused status to check registration.")


def _advertised_provider_specs(commands):
    # An explicit provider timeout bounds local execution. As for SDK drop-ins,
    # Muse's advertised wait includes time to return the result.
    specs = {}
    for name, spec in commands.items():
        if "timeout_ms" in spec:
            spec = {**spec, "timeout_ms": spec["timeout_ms"] + TIMEOUT_GRACE_MS}
        specs[name] = spec
    return specs


def _command_specs(provider_commands):
    return {**_advertised_provider_specs(provider_commands), "system.run": COMMAND_SPECS["system.run"]}


class _SessionCatalog(Mapping):
    """Recheck this session's ACK even after a call waits for the provider's writer."""

    def __init__(self, shell, session):
        self.shell = shell
        self.session = session
        self.loop = asyncio.get_running_loop()

    def commands(self):
        if (self.shell.session is self.session and self.session.registered.is_set()
                and not self.session._closed):
            # The pinned SDK retains the DeviceDescription it encoded on the wire.
            return self.session._device.commands
        return {}

    def __getitem__(self, name):
        spec = self.commands()[name]
        if name != "system.run" and "timeout_ms" in spec:
            return {**spec, "timeout_ms": spec["timeout_ms"] - TIMEOUT_GRACE_MS}
        return spec

    def __iter__(self):
        return iter(self.commands())

    def __len__(self):
        return len(self.commands())


class ShellCommands:
    """Limited executor supplied to Service. SDK callbacks run in worker threads."""

    def __init__(self, providers=None):
        self.providers = providers if providers is not None else ProviderRegistry()
        self._session = None
        self.catalog = None
        self.runner = RunnerClient()
        self.last_accepted = {}
        self.rejected = {}
        self.recovering = False

    @property
    def session(self):
        # Local operators and calls queued on a provider writer must stop
        # routing immediately, even before the SDK's owner watcher wakes.
        session = self._session
        return session if session is not None and session.owned() else None

    @session.setter
    def session(self, session):
        self._session = session

    def specs(self, **metadata):
        local = _command_specs(self.providers.commands())
        if self.recovering:
            local = {name: spec for name, spec in local.items()
                     if name == "system.run" or self.last_accepted.get(name) == spec}
        return {name: spec for name, spec in local.items() if self.rejected.get(name) != spec}

    def reject_registration(self, advertised):
        candidates = {name: spec for name, spec in advertised.items() if name != "system.run"}
        if not candidates:
            return False
        # The NACK identifies the whole registration. Withhold its changes, and
        # restore the accepted subset first even if providers are already changing.
        changed = {name: spec for name, spec in candidates.items() if self.last_accepted.get(name) != spec}
        withheld = changed or candidates
        local = _command_specs(self.providers.commands())
        self.rejected = {name: spec for name, spec in self.rejected.items() if local.get(name) == spec}
        self.rejected.update(withheld)
        self.recovering = True
        LOG.warning("Muse rejected link.register, withholding %d provider definitions", len(withheld))
        return True

    def run(self, name, params, timeout_ms):
        started = time.monotonic()
        session = self.session
        if session is None or not session.registered.is_set():
            return {"ok": False, "error": "unavailable: gadget is not registered"}
        if name == "system.run":
            return self.runner.invoke(params, timeout_ms)
        catalog = self.catalog
        spec = catalog.get(name) if catalog is not None and catalog.session is session else None
        if spec is None:
            return {"ok": False, "error": "unavailable: command is not registered"}
        if timeout_ms is None:
            timeout_ms = spec.get("timeout_ms", DEFAULT_TIMEOUT_MS)
        if type(timeout_ms) is not int or timeout_ms <= 0:
            return {"ok": False, "error": "unavailable: invalid provider deadline"}
        deadline = started + min(timeout_ms, spec.get("timeout_ms", MAX_TIMEOUT_MS)) / 1000
        call = self.providers.invoke(name, params, deadline, catalog)
        return asyncio.run_coroutine_threadsafe(call, catalog.loop).result()


def _save_rotated_pairing(pairing, rotated):
    from .commissioning import _sync_directory

    directory = config.state_dir()
    with config.owner_lock(directory):
        # load_json treats most read errors as absence. We still have the only
        # copy of the new credentials if the old record is temporarily unreadable.
        try:
            saved = json.loads((directory / config.PAIRING_FILE).read_text(encoding="utf-8"))
        except (FileNotFoundError, ValueError):
            return False
        # A previous attempt may have renamed the file before the directory
        # sync failed. Finish that commit while the same record is still there.
        if saved != rotated:
            if saved != pairing:
                return False
            config.save_json(config.PAIRING_FILE, rotated, directory)
        _sync_directory(directory)
        return True


class ShellService(Service):
    def __init__(self, ident, token, providers=None, *, pairing=None):
        self.shell = ShellCommands(providers)
        super().__init__(identity=ident, executor=self.shell, sdk_token=token,
                         model_id="amused", model_name="AMuseD", guide=None)
        self.backing_off = False
        self.persistence_error = None
        self._validated_owner = config.pairing_owner(pairing)

    def stop(self):
        self.shell.session = None
        self.shell.runner.stop()
        super().stop()

    async def _maybe_refresh(self, pairing, force=False):
        # Host validates the identity, permissions and commissioning receipt
        # before each new owner can register or refresh.
        if self._validated_owner is not None and self._validated_owner != config.pairing_owner(pairing):
            self.stop()
            return None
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
                if await asyncio.to_thread(config.forget_owner, pairing=pairing):
                    LOG.warning("pairing revoked. Run amused pair to set up again.")
                return None
            return None if force else pairing

        rotated = {**pairing, "pairing_id": config.pairing_owner(pairing),
                   "access_token": tokens["access_token"], "refresh_token": tokens["refresh_token"],
                   "access_token_saved_at": int(time.time())}
        while True:
            try:
                saved = await asyncio.to_thread(_save_rotated_pairing, pairing, rotated)
            except OSError as exc:
                problem = f"cannot save rotated credentials: {exc.strerror or type(exc).__name__}"
                if problem != self.persistence_error:
                    LOG.error("%s; retaining credentials and retrying", problem)
                self.persistence_error = problem
            else:
                self.persistence_error = None
                if not saved:
                    LOG.warning("pairing changed during token refresh. Discarding the superseded credentials.")
                    return None
                return None if self._stop.is_set() else rotated
            # Retain the new tokens and the AMuseD directory lock through
            # graceful shutdown. A stop wakes the first retry.
            if self._stop.is_set():
                await asyncio.sleep(STATE_RETRY_SECONDS)
            else:
                await super()._sleep(STATE_RETRY_SECONDS)

    async def serve(self, session, vm, stop):
        if stop.is_set():
            return Outcome.STOPPED
        self.shell.session = session
        self.shell.catalog = _SessionCatalog(self.shell, session)
        link = asyncio.create_task(session.run(stop))
        publish = asyncio.create_task(self._republish(session))
        try:
            done, _ = await asyncio.wait((link, publish), return_when=asyncio.FIRST_COMPLETED)
            if link not in done:
                publish.result()
            outcome = await link
            # Only the SDK's response to this link.register request sets
            # _registration_error. An HTTP 401/403 keeps the SDK auth backoff.
            if (outcome is Outcome.FORBIDDEN and session._registration_error is not None
                    and self.shell.reject_registration(session._device.commands)):
                return Outcome.CLOSED
            if session.registered_at is not None:
                self.shell.last_accepted = session._device.commands
                self.shell.recovering = False
            return outcome
        finally:
            self.shell.session = None
            self.shell.catalog = None
            publish.cancel()
            link.cancel()
            await asyncio.gather(publish, link, return_exceptions=True)

    async def _republish(self, session):
        await session.registered.wait()
        self.shell.last_accepted = session._device.commands
        self.shell.recovering = False
        changed = self.shell.providers.changed
        while self.shell.catalog:
            changed.clear()
            if session._device.commands == self.shell.specs():
                await changed.wait()
                continue
            # Bound the batch from its first change. The SDK measures session
            # health from registration, so only close a healthy session.
            now = time.monotonic()
            registered_at = session.registered_at if session.registered_at is not None else now
            due = max(now + CATALOG_COALESCE_S, registered_at + HEALTHY_SESSION_S)
            await asyncio.sleep(due - now)
            # A repeated registration ACK resets the SDK's registered_at clock.
            if session.registered_at is not None and time.monotonic() - session.registered_at < HEALTHY_SESSION_S:
                continue
            if self.shell.catalog and session._device.commands != self.shell.specs():
                # Let the SDK reader return its actual outcome (including unpair)
                # and terminate streams and outstanding requests through run().
                LOG.info("reconnecting to publish changed provider commands")
                self.shell.session = None
                await session._ws.close()
                return

    async def _sleep(self, seconds):
        # An absent or invalid replacement can send the SDK straight to sleep
        # before it calls _maybe_refresh. Return control to the host in either case.
        if ((self._validated_owner is not None and not config.pairing_is(self._validated_owner))
                or not (config.state_dir() / config.PAIRING_FILE).exists()):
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
            if self.shell.catalog:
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
        self.providers = ProviderRegistry()
        self._validate_before_identity = self.providers.validate_registration
        self.providers.validate_registration = self._validate_registration
        self.on_identity_available = None
        self._pending_identity = False

    def _validate_registration(self, commands):
        if self.service is None and self.identity is None:
            # Commissioning can still own the state lock. Reserve the registry's
            # metadata allowance until we can read the actual identity.
            try:
                return self._validate_before_identity(_advertised_provider_specs(commands))
            except ValueError as exc:
                self._pending_identity = True
                raise RpcError(-32602, str(exc), {"kind": "pending_identity"}) from exc
        service = self.service or ShellService(self.identity, None)
        device = replace(service.describe(), commands=_command_specs(commands))
        message = device.register_message("0" * REGISTER_ID_BYTES)
        if len(encode_message(message)) > MAX_CONTROL_MESSAGE_BYTES:
            raise ValueError("link.register exceeds the VM's control message budget")

    def status(self):
        state = self.service.connection_state() if self.service else self.state
        result = {"state": state, "node_id": self.node_id, "registered": state == "registered"}
        catalog = self.service.shell.catalog if self.service else None
        local = _command_specs(self.providers.commands())
        acknowledged = catalog.commands() if catalog is not None else {}
        result["catalog"] = {"local": sorted(local), "acknowledged": sorted(acknowledged),
                             "synchronized": state == "registered" and acknowledged == local}
        if self.service:
            withheld = sorted(name for name, spec in self.service.shell.rejected.items()
                              if local.get(name) == spec)
            if withheld:
                result["catalog"]["rejected"] = {"reason": "Muse rejected link.register", "commands": withheld}
        problem = self.service.persistence_error if self.service else self.problem
        if problem:
            result["detail"] = problem
        return result

    def stop(self):
        self.stopped.set()
        if self.service:
            self.service.stop()

    async def _run_saved(self):
        from .commissioning import recover_for_host

        directory = self.directory
        saved = None
        if _private_file(directory / config.PAIRING_FILE):
            saved = config.load_json(config.PAIRING_FILE, directory)
            _check_saved_pairing(saved)
        pending = recover_for_host(directory, saved)
        ident = _saved_identity(directory, saved) or identity.load_or_create(directory)
        self.identity = ident
        self.node_id = ident.node_id
        if self._pending_identity and self.on_identity_available:
            self._pending_identity = False
            self.on_identity_available()
        if saved is None:
            self.state = "pairing" if pending else "unpaired"
            return
        token = _read_token(directory) if _private_file(directory / config.SDK_TOKEN_FILE) else None
        self.service = ShellService(ident, token, self.providers, pairing=saved)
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


def _provider_grants(directory):
    override = os.environ.get("AMUSED_PROVIDER_CONFIG")
    if override is None:
        if directory != DEFAULT_STATE:
            return {}
        path = DEFAULT_PROVIDER_CONFIG
    else:
        path = Path(override)
        if not path.is_absolute():
            raise ValueError("AMUSED_PROVIDER_CONFIG must be an absolute path")
    return read_provider_grants(path)


def _resolver_main(kind, directory):
    # Run NSS in a fresh interpreter. A blocked libc lookup cannot be cancelled
    # in a thread, and a fork-only child would inherit the service lock.
    # Give an orphaned lookup a deadline even if its supervisor dies.
    signal.signal(signal.SIGALRM, signal.SIG_DFL)
    signal.alarm(GRANT_LOOKUP_TIMEOUT_S + 1)
    try:
        if kind == "operator":
            value = operator_uid() if directory == DEFAULT_STATE else operator_uid(None)
        else:
            value = {uid: sorted(names) for uid, names in _provider_grants(directory).items()}
    except (OSError, ValueError) as exc:
        raise SystemExit(str(exc)[:512]) from None
    print(json.dumps(value, separators=(",", ":")))


async def _resolve_grants(kind, directory, stopped):
    empty = None if kind == "operator" else {}
    if stopped.is_set():
        return empty
    try:
        proc = await asyncio.create_subprocess_exec(
            sys.executable, "-P", "-m", "amused.host", kind, str(directory), close_fds=True,
            stdin=asyncio.subprocess.DEVNULL, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE)
        # The trusted helper emits only grants from the bounded configuration or
        # a diagnostic. Keep draining its pipes through cancellation and reaping.
        reply = asyncio.create_task(proc.communicate())
        stop = asyncio.create_task(stopped.wait())
        try:
            done, _ = await asyncio.wait((reply, stop), timeout=GRANT_LOOKUP_TIMEOUT_S,
                                         return_when=asyncio.FIRST_COMPLETED)
            if stop in done:
                return empty
            if reply not in done:
                raise TimeoutError("account lookup timed out")
            out, err = reply.result()
            if proc.returncode:
                reason = err[-512:].decode("utf-8", errors="replace").strip()
                raise ValueError(reason or f"account lookup exited with status {proc.returncode}")
            result = json.loads(out)
            if kind == "operator":
                return result
            return {int(uid): frozenset(names) for uid, names in result.items()}
        finally:
            if proc.returncode is None:
                with suppress(ProcessLookupError):
                    proc.kill()
            stop.cancel()
            await asyncio.gather(stop, reply, return_exceptions=True)
            await proc.wait()
    except (OSError, ValueError) as exc:
        LOG.error("%s access disabled: %s", kind, exc)
        return empty


async def _run_with_reloads(host, directory, requested, apply_grants, initial):
    async def reload_grants():
        current = initial
        while True:
            await requested.wait()
            if host.stopped.is_set():
                return
            requested.clear()
            grants = await _resolve_grants("provider", directory, host.stopped)
            if host.stopped.is_set():
                return
            if requested.is_set():
                # Each completed read can revoke a UID or namespace. Only a
                # current read can expand either grant during a series of HUPs.
                grants = {uid: names & grants[uid] for uid, names in current.items() if uid in grants}
                if grants == current:
                    continue
            apply_grants(grants)
            current = grants

    main = asyncio.create_task(host.run())
    reload = asyncio.create_task(reload_grants())
    try:
        done, _ = await asyncio.wait((main, reload), return_when=asyncio.FIRST_COMPLETED)
        if reload in done:
            reload.result()
        await main
    finally:
        # Let the service finish saving rotated credentials before releasing its lock.
        host.stop()
        requested.set()
        await asyncio.gather(main, reload, return_exceptions=True)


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
        reload_requested = asyncio.Event()
        loop.add_signal_handler(signal.SIGHUP, reload_requested.set)
        try:
            operator = await _resolve_grants("operator", directory, host.stopped)
            if host.stopped.is_set():
                return
            # The first provider grant can arrive on SIGHUP. The broker checks
            # the separate operator UID before granting any outbound operations.
            api = OperatorAPI(host)
            host.on_identity_available = api.retry_descriptions
            reload_requested.clear()
            initial = await _resolve_grants("provider", directory, host.stopped)
            if host.stopped.is_set():
                return
            if reload_requested.is_set():
                initial = {}
            async with serve_local(socket_path, host.status, api=api, operator_uid=operator,
                                   provider_grants=initial,
                                   on_provider=api.inspect_provider) as apply_grants:
                report = error_report.watch_run(version("amused"), directory) if report_crashes else nullcontext()
                with report:
                    await _run_with_reloads(host, directory, reload_requested, apply_grants, initial)
        finally:
            for signum in (*signals, signal.SIGHUP):
                loop.remove_signal_handler(signum)


if __name__ == "__main__":
    if len(sys.argv) != 3 or sys.argv[1] not in ("operator", "provider"):
        raise SystemExit("expected a grant kind and state directory")
    _resolver_main(sys.argv[1], Path(sys.argv[2]))
