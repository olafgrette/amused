"""Commission an SSH target using an isolated, recoverable laptop BLE stage."""

from contextlib import contextmanager, nullcontext
import errno
import getpass
import json
import os
from pathlib import Path
import re
import selectors
import shlex
import stat
import subprocess
import sys
import time
import warnings

from musegadget import config, identity

from . import commissioning, host
from .wire import MAX_FRAME, WireError, decode_json_object


_COMMAND = "sudo -n -u amused -- /opt/amused/bin/amused pair-target"
_SSH_TIMEOUT = 30
_HOST = re.compile(r"(?:[\w][\w.-]*@)?[\w.:\[][\w.:%\[\]-]*", re.ASCII)
_NODE = re.compile(r"(?:gadget|homelink)-[0-9a-f]{6}")
_MAC = re.compile(r"[0-9a-f]{2}(?::[0-9a-f]{2}){5}")
_META = "attempt.json"
_LOCK = "client.lock"
# save_json uses an exclusive random sibling for files outside the SDK owner lock.
_STAGE_TMP = re.compile(r"\.(?:attempt|identity)\.json\.[0-9a-f]{16}\.tmp")
# Only these protocol errors can be printed. A different helper may return
# credentials or terminal escapes instead of a diagnostic.
_TARGET_ERRORS = {
    "a pairing record already exists",
    "another process owns the pairing state",
    "cannot read or persist commissioning state",
    "commissioning reservation was released",
    "commissioning state does not match the target identity",
    commissioning.TOKEN_REQUIRED,
    commissioning.TOKEN_CONFIGURED,
    commissioning.SDK_CONFLICT,
    "invalid commissioning request",
    "the SDK token is not valid; copy it again from gadgets.muse.ai",
    "SDK token is empty or unreadable",
    "damaged commissioning history",
    "damaged commissioning reservation",
    "interrupted SDK state needs repair",
    "invalid target pairing record",
    "no matching commissioning reservation",
    "pairing conflicts with the pending commissioning attempt",
    "pairing does not match the reserved node",
    "pairing has no matching commissioning receipt",
    "reserved SDK token is missing",
    "reserved target settings changed",
    "saved identity has an invalid MAC",
    "saved pairing does not match its identity",
    "saved pairing is missing its identity",
    "Saved pairing has an invalid token timestamp.",
    "Saved pairing lacks device tokens.",
    config.NO_NODE_ID,
    host.NO_NODE_ID_RECOVERY,
}


class Unconfirmed(ValueError):
    """The target may have processed this request."""


class Rejected(ValueError):
    """The target returned an authoritative error."""


def _is_node(value):
    return isinstance(value, str) and _NODE.fullmatch(value) is not None


def _sdk_env():
    return {k: v for k, v in os.environ.items() if k.startswith(("AMUSED_", "MUSEGADGET_"))}


def _exchange(hostname, request):
    data = json.dumps(request, ensure_ascii=False, allow_nan=False).encode("utf-8")
    if len(data) > MAX_FRAME:
        raise ValueError("commissioning request exceeds the size limit")
    argv = ["ssh", "-T", "-a", "-x", "-S", "none", "-o", "StrictHostKeyChecking=yes",
            "-o", "ClearAllForwardings=yes"]
    if not sys.stdin.isatty():
        argv.extend(("-o", "BatchMode=yes"))
    argv.extend(("--", hostname, _COMMAND))
    # Even with SendEnv in ssh_config, never pass the laptop's SDK credentials.
    env = os.environ.copy()
    for key in _sdk_env():
        del env[key]
    end = time.monotonic() + _SSH_TIMEOUT
    reply = bytearray()
    try:
        with subprocess.Popen(argv, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
                              env=env) as child, selectors.DefaultSelector() as pipes:
            try:
                unsent = memoryview(data)
                os.set_blocking(child.stdin.fileno(), False)
                pipes.register(child.stdin, selectors.EVENT_WRITE)
                pipes.register(child.stdout, selectors.EVENT_READ)
                while pipes.get_map():
                    left = end - time.monotonic()
                    if left <= 0 or not (ready := pipes.select(left)):
                        raise Unconfirmed("SSH exchange timed out")
                    for key, _ in ready:
                        if key.fileobj is child.stdin:
                            try:
                                sent = os.write(child.stdin.fileno(), unsent[:65536])
                            except BrokenPipeError:
                                pass  # Collect SSH's exit status even if it could not connect.
                            else:
                                unsent = unsent[sent:]
                                if unsent:
                                    continue
                            pipes.unregister(child.stdin)
                            child.stdin.close()  # The target reads the whole request through EOF.
                            continue
                        chunk = os.read(child.stdout.fileno(), 65536)
                        reply.extend(chunk)
                        if len(reply) > MAX_FRAME:
                            raise Unconfirmed("SSH reply exceeds the size limit")
                        if not chunk:
                            pipes.unregister(child.stdout)
                status = child.wait(timeout=max(0, end - time.monotonic()))
                if status == 255:
                    raise Unconfirmed("SSH exited with status 255. Check the connection, host key and authentication.")
                if status:
                    raise Unconfirmed("SSH target helper failed")
                if unsent:
                    raise Unconfirmed("SSH closed before accepting the whole request")
            finally:
                if child.poll() is None:
                    child.kill()
        return decode_json_object(reply)
    except (OSError, subprocess.TimeoutExpired, WireError):
        raise Unconfirmed("SSH exchange did not return a valid reply") from None


def _request(hostname, attempt, op, *, node=None, pairing=None, sdk_token=None):
    request = {"op": op, "attempt_id": attempt}
    if node is not None and op != "attempt-status":
        request["node_id"] = node
    if pairing is not None:
        request["pairing"] = pairing
    if sdk_token is not None:
        request["sdk_token"] = sdk_token
    reply = _exchange(hostname, request)
    if set(reply) == {"error"} and isinstance(reply["error"], str):
        message = reply["error"]
        raise Rejected(message if message in _TARGET_ERRORS else "target rejected the commissioning request")

    state = reply.get("state")
    fields = {"attempt_id", "state"}
    if reply.get("attempt_id") != attempt:
        raise Unconfirmed("target reply has a different commissioning attempt ID")
    if state == "unknown" and op == "attempt-status" and set(reply) == fields:
        return reply
    fields.add("node_id")
    if not _is_node(reply.get("node_id")) or (node is not None and reply["node_id"] != node):
        raise Unconfirmed("target reply has an unexpected node ID")
    if state == "committed":
        fields.add("registered")
        if reply.get("registered") is not None and type(reply["registered"]) is not bool:
            raise Unconfirmed("invalid target registration status")
    elif state == "pending" and op == "reserve":
        fields.update(("identity", "sdk_token", "gadget_node_ids", "custom_server_hosts"))
        ident = reply.get("identity")
        if (not isinstance(ident, dict) or set(ident) != {"mac"} or not isinstance(ident["mac"], str)
                or not _MAC.fullmatch(ident["mac"]) or not isinstance(reply.get("sdk_token"), str)
                or type(reply.get("gadget_node_ids")) is not bool
                or type(reply.get("custom_server_hosts")) is not bool):
            raise Unconfirmed("invalid target reservation settings")
        prefix = identity.NODE_ID_PREFIX if reply["gadget_node_ids"] else commissioning.LEGACY_NODE_PREFIX
        if prefix + identity.Identity(ident["mac"]).suffix != reply["node_id"]:
            raise Unconfirmed("target reservation has inconsistent identity and node ID")
    elif not ((state == "pending" and op == "attempt-status")
              or (state == "released" and op != "import")):
        raise Unconfirmed("unexpected target commissioning state")
    if set(reply) != fields:
        raise Unconfirmed("invalid target commissioning reply")
    return reply


def _reserve(hostname, attempt, node):
    try:
        return _request(hostname, attempt, "reserve", node=node)
    except Rejected as exc:
        if node is not None or str(exc) != commissioning.TOKEN_REQUIRED:
            raise
    if not sys.stdin.isatty():
        raise Rejected("run pairing in a terminal or provision /var/lib/amused/sdk_token on the target")
    with warnings.catch_warnings():
        # getpass can fall back to echoed input when terminal control fails.
        warnings.simplefilter("error", getpass.GetPassWarning)
        try:
            token = getpass.getpass(f"Muse SDK token for {hostname} (hidden): ")
        except (EOFError, getpass.GetPassWarning):
            raise ValueError("could not read a hidden SDK token from the terminal") from None
    try:
        return _request(hostname, attempt, "reserve", sdk_token=token)
    except Rejected as exc:
        if str(exc) == "invalid commissioning request":
            raise Rejected("upgrade the target helper or provision /var/lib/amused/sdk_token on the target") from None
        raise


def _stage_path(attempt, *, create):
    state = Path(os.environ.get("XDG_STATE_HOME") or Path.home() / ".local/state")
    if not state.is_absolute() or ".." in state.parts:
        raise ValueError("use an absolute XDG_STATE_HOME without parent references")
    root = state / "amused" / "commissioning"
    # Refuse symlink ancestors and foreign writable parents. A root-owned
    # sticky directory (e.g. /tmp) protects its owner-checked children.
    for path in (*reversed(root.parents), root):
        try:
            info = path.lstat()
        except FileNotFoundError:
            if not create:
                return root / attempt, False
            path.mkdir(mode=0o700, exist_ok=True)
            commissioning._sync_directory(path.parent)
            info = path.lstat()
        sticky = info.st_uid == 0 and info.st_mode & stat.S_ISVTX
        if (not stat.S_ISDIR(info.st_mode) or info.st_uid not in (0, os.geteuid())
                or (info.st_mode & 0o022 and not sticky)
                or (path == root and (info.st_uid != os.geteuid() or info.st_mode & 0o077))):
            raise ValueError("unsafe commissioning directory")
    return root / attempt, True


def _private_file(path):
    if not host._private_file(path):
        return False
    if path.lstat().st_nlink != 1:
        raise ValueError("staging file has another hard link")
    return True


def _read_record(path):
    if not _private_file(path):
        return None
    with path.open("rb") as stream:
        data = stream.read(MAX_FRAME + 1)
    if len(data) > MAX_FRAME:
        raise ValueError("staged file exceeds the size limit")
    return decode_json_object(data)


def _staged_pairing(stage, node):
    # The caller holds the client lock inherited by the BLE worker and has
    # matched the BLE-started manifest to this target's pending reservation.
    names = [name for name in (config.PAIRING_FILE, *commissioning.PAIRING_SCRATCH) if _private_file(stage / name)]
    if not names:
        return None
    # The SDK authenticates the credentials and publishes .pairing.next with
    # an owner ID before renaming it to pairing.json. A .tmp can be partial.
    if len(names) != 1 or names[0] not in (config.PAIRING_FILE, commissioning.NEXT_PAIRING):
        raise ValueError("incomplete or conflicting SDK pairing files")
    name, = names
    pairing = _read_record(stage / name)
    if (pairing is None or pairing.get("node_id") != node or not commissioning._valid_record(pairing)
            or (name == commissioning.NEXT_PAIRING and "pairing_id" not in pairing)):
        raise ValueError("staged pairing record is invalid or belongs to another node")
    return pairing


def _save_meta(stage, meta):
    _private_file(stage / (_META + ".tmp"))
    config.save_json(_META, meta, stage)
    commissioning._sync_directory(stage)


@contextmanager
def _stage(hostname, attempt, *, fresh):
    stage, has_root = _stage_path(attempt, create=fresh)
    if not has_root:
        yield None, None, False
        return
    if fresh:
        stage.mkdir(mode=0o700)
        commissioning._sync_directory(stage.parent)
    try:
        info = stage.lstat()
    except FileNotFoundError:
        if fresh:
            raise
        yield None, None, False
        return
    if not stat.S_ISDIR(info.st_mode) or info.st_uid != os.geteuid() or info.st_mode & 0o077:
        raise ValueError("unsafe commissioning stage")
    lock = stage / _LOCK
    has_lock = fresh or _private_file(lock)
    flags = os.O_RDONLY | (os.O_CREAT | os.O_EXCL if fresh else 0)
    # host.pair separately locks the directory. Its forked SDK worker inherits
    # this client lock too, so a killed parent cannot permit a premature import.
    # Never create a replacement lock: a live writer may still hold its inode.
    guard = host.exclusive(lock, flags) if has_lock else nullcontext(False)
    with guard as acquired:
        if has_lock and not acquired:
            raise ValueError("another laptop process owns this commissioning attempt")
        if fresh:
            meta = dict(hostname=hostname, attempt_id=stage.name, node_id=None, ble_started=False)
            _save_meta(stage, meta)
        else:
            meta = _read_record(stage / _META)
            if meta is not None and (
                    set(meta) != {"hostname", "attempt_id", "node_id", "ble_started"}
                    or meta["hostname"] != hostname or meta["attempt_id"] != stage.name
                    or type(meta["ble_started"]) is not bool
                    or not (_is_node(meta["node_id"]) or (meta["node_id"] is None and not meta["ble_started"]))):
                raise ValueError("staged attempt does not match the SSH host and attempt ID")
        yield stage, meta, acquired


@contextmanager
def _pair_env(stage, reservation):
    previous = _sdk_env()
    settings = {"AMUSED_STATE_DIR": str(stage), config.STATE_DIR_ENV: str(stage),
                config.CUSTOM_SERVER_HOSTS_ENV: "1" if reservation["custom_server_hosts"] else "0"}
    try:
        for key in previous:
            del os.environ[key]
        os.environ.update(settings)
        yield
    finally:
        for key in _sdk_env():
            del os.environ[key]
        os.environ.update(previous)


def _check_before_ble(stage):
    if any(_private_file(stage / name) for name in (config.PAIRING_FILE, *commissioning.PAIRING_SCRATCH)):
        raise ValueError("unexpected pairing record before the first Bluetooth setup")
    # This stage predates the SDK writer. Its owned-state marker would let
    # save_pairing sweep the manifest, lock and any unrelated files.
    if any(_private_file(stage / name) for name in (config.OWNED_MARK_FILE, config.OWNER_LOCK_FILE,
                                                    config.ERROR_REPORT_FILE)):
        raise ValueError("unexpected SDK state before the first Bluetooth setup")


def _pair(stage, meta, reservation):
    _check_before_ble(stage)
    with _pair_env(stage, reservation):
        for name in (config.IDENTITY_FILE, config.IDENTITY_FILE + ".tmp", config.SDK_TOKEN_FILE):
            _private_file(stage / name)
        config.save_json(config.IDENTITY_FILE, reservation["identity"], stage)
        (stage / (config.IDENTITY_FILE + ".tmp")).unlink(missing_ok=True)
        fd = os.open(stage / config.SDK_TOKEN_FILE, os.O_TRUNC | os.O_NOFOLLOW | os.O_CREAT | os.O_WRONLY, 0o600)
        with os.fdopen(fd, "w", encoding="utf-8") as stream:
            stream.write(reservation["sdk_token"] + "\n")
            stream.flush()
            os.fsync(stream.fileno())
        if host._read_token(stage) != reservation["sdk_token"]:
            raise ValueError("invalid reserved SDK token")
        meta["ble_started"] = True
        _save_meta(stage, meta)
        host.pair(stage, staging=True)
        commissioning._sync_directory(stage)


def _clear(stage, *, trusted, locked):
    if trusted:
        # Keep the manifest until removal of the credential files is durable.
        for name in (config.PAIRING_FILE, *commissioning.PAIRING_SCRATCH, config.OWNER_LOCK_FILE,
                     config.IDENTITY_FILE, config.IDENTITY_FILE + ".tmp",
                     config.SDK_TOKEN_FILE, config.SDK_TOKEN_FILE + ".tmp", _META + ".tmp"):
            (stage / name).unlink(missing_ok=True)
        for path in stage.iterdir():
            if _STAGE_TMP.fullmatch(path.name):
                path.unlink()
        commissioning._sync_directory(stage)
        (stage / _META).unlink()
        (stage / _LOCK).unlink()
    elif locked and set(stage.iterdir()) == {stage / _LOCK}:
        # Interrupted after removing the manifest. We hold the remaining lock.
        (stage / _LOCK).unlink()
    try:
        stage.rmdir()
    except FileNotFoundError:
        return
    except OSError as exc:
        if exc.errno != errno.ENOTEMPTY:
            raise
        message = ("Unrelated files remain in the laptop stage." if trusted
                   else "Preserved files in the incomplete laptop stage.")
        print(f"{message} Attempt {stage.name}.", file=sys.stderr)
        return
    commissioning._sync_directory(stage.parent)


def _orphan(node):
    return (f"If the phone completed pairing and the issued record is lost, {node} may be an orphaned gadget in Muse. "
            "Verify the orphan in the app and remove it before commissioning again.")


def _import(hostname, attempt, node, pairing):
    for _ in range(2):
        try:
            return _request(hostname, attempt, "import", node=node, pairing=pairing)
        except Unconfirmed:
            reply = _request(hostname, attempt, "attempt-status", node=node)
            if reply["state"] != "pending":
                return reply
    raise Unconfirmed("target still reports the attempt pending after the import retry")


def _run(hostname, attempt, stage, meta, *, locked, fresh, release):
    trusted = locked and meta is not None
    node = meta["node_id"] if meta else None
    reply = None if fresh else _request(hostname, attempt, "attempt-status", node=node)
    if reply and reply["state"] == "pending" and trusted and node is None:
        node = meta["node_id"] = reply["node_id"]
        _save_meta(stage, meta)
    before_ble = trusted and not meta["ble_started"]
    if fresh or (before_ble and not release and
                 (reply["state"] == "pending" or (reply["state"] == "unknown" and node is None))):
        # We may have lost the first reserve reply or crashed while seeding the
        # stage. Only this manifest proves that the phone setup never started.
        print(f"Commissioning attempt {attempt} on {hostname}", flush=True)
        try:
            reply = _reserve(hostname, attempt, node)
        except Rejected as exc:
            if node is None and str(exc) in ("a pairing record already exists", "no matching commissioning reservation"):
                _check_before_ble(stage)
                _clear(stage, trusted=True, locked=True)
            raise
    if reply["state"] == "pending":
        node = reply["node_id"]
        if release:
            if not before_ble:
                print("Releasing this reservation can discard staged credentials and leave an orphaned gadget in Muse.",
                      file=sys.stderr)
            reply = _request(hostname, attempt, "release", node=node)
        else:
            if before_ble:
                meta["node_id"] = node
                _save_meta(stage, meta)
                if not reply["gadget_node_ids"]:
                    command = f"amused pair --remote {shlex.quote(hostname)}"
                    print(f"This reservation requires {node}. New Bluetooth setup requires a gadget- node ID. "
                          f"Run {command} --release {attempt}, configure or upgrade the target to reserve gadget- "
                          f"IDs, then run {command} again.", file=sys.stderr)
                    return 1
                _pair(stage, meta, reply)
            try:
                pairing = _staged_pairing(stage, node) if trusted else None
            except (ValueError, OSError) as exc:
                raise ValueError(f"{exc}. Inspect and back up the private laptop stage at {stage} before "
                                 f"using --release {attempt} to discard its files.") from exc
            if pairing is None:
                if stage is not None and not trusted:
                    print("The laptop stage is incomplete. Preserve its files for recovery.", file=sys.stderr)
                print(f"No usable laptop pairing record. {_orphan(node)}", file=sys.stderr)
                print(f"To abandon this pending attempt, run amused pair --remote {shlex.quote(hostname)} "
                      f"--release {attempt}", file=sys.stderr)
                return 1
            reply = _import(hostname, attempt, node, pairing)
    state = reply["state"]
    if state == "unknown":
        message = "The target does not know this attempt ID. Check the SSH host and ID."
        if node is not None:
            message += f" Verify the original target and its commissioning journal for {node}."
        if release:
            message += " Release is unconfirmed. An earlier reservation request may still finish."
        raise Unconfirmed(message)
    if state == "committed":
        registered = {True: "Registered with Muse", False: "Not registered with Muse",
                      None: "Registration status unavailable"}[reply["registered"]]
        print(f"Pairing committed on {hostname} ({reply['node_id']}). {registered}.")
    else:
        print(f"The target released attempt {attempt}.")
        if not release and (meta is None or meta["ble_started"]):
            print("An unimported phone pairing may have left an orphan in Muse.", file=sys.stderr)
    if stage is not None:
        _clear(stage, trusted=trusted, locked=locked)
    expected = "released" if release else "committed"
    return 0 if state == expected else 1


def run(hostname, *, resume=None, release=None):
    if not isinstance(hostname, str) or not _HOST.fullmatch(hostname):
        raise ValueError("invalid SSH host")
    if resume is not None and release is not None:
        raise ValueError("choose either resume or release")
    fresh = resume is None and release is None
    attempt = commissioning.new_attempt_id() if fresh else (resume if resume is not None else release)
    if not commissioning._valid_id(attempt):
        raise ValueError("invalid commissioning attempt ID")
    with _stage(hostname, attempt, fresh=fresh) as (stage, meta, locked):
        try:
            return _run(hostname, attempt, stage, meta, locked=locked, fresh=fresh, release=release is not None)
        except (ValueError, OSError, KeyboardInterrupt) as exc:
            print("Interrupted." if isinstance(exc, KeyboardInterrupt) else f"Commissioning failed: {exc}",
                  file=sys.stderr)
            if not fresh or stage.exists():
                option = "--release" if release is not None else "--resume"
                print(f"Check the attempt with amused pair --remote {shlex.quote(hostname)} {option} {attempt}",
                      file=sys.stderr)
            return 130 if isinstance(exc, KeyboardInterrupt) else 1
