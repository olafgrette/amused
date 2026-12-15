"""Target side of SSH commissioning. The caller runs host.prepare_state() first."""

import hashlib
import os
import re
import secrets
from contextlib import contextmanager

from musegadget import config, identity, server_hosts
from musegadget.ble_setup import VM_ID_MAX

from . import host


JOURNAL = "commissioning.json"
ATTEMPT_KEY = "amused_commissioning_attempt"
TOKEN_REQUIRED = "configure the target SDK token before reserving"
TOKEN_CONFIGURED = "the target already has an SDK token"
LEGACY_NODE_PREFIX = "homelink-"
# Temporary records used by the SDK's atomic pairing writer.
NEXT_PAIRING = ".pairing.next"
PAIRING_SCRATCH = (config.PAIRING_FILE + ".tmp", NEXT_PAIRING, NEXT_PAIRING + ".tmp")
SDK_CONFLICT = ("Unfinished SDK pairing files exist on the target. Back up its private state and resolve "
                "the interrupted SDK pairing before resuming commissioning.")
_ID = re.compile(r"[a-f0-9]{32}")
_DIGEST = re.compile(r"[a-f0-9]{64}")
_VM_ID = re.compile(rf"[!-~]{{1,{VM_ID_MAX}}}")
_PAIR_FIELDS = {"access_token", "refresh_token", "access_token_saved_at", "sdk_token_hint",
                "node_id", "token_type", "username", "api_url", "api_url_v2", "noise_host"}
_OPTIONAL_PAIR_FIELDS = {"pairing_id", "preferred_vm_id"}


def new_attempt_id():
    """The laptop saves this ID before sending its first reserve request."""
    return secrets.token_hex(16)


def _sync_directory(directory):
    fd = os.open(directory, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def _save_journal(directory, journal):
    host._private_file(directory / (JOURNAL + ".tmp"))
    config.save_json(JOURNAL, journal, directory)
    _sync_directory(directory)


def _valid_id(value):
    return isinstance(value, str) and _ID.fullmatch(value) is not None


def _valid_optional_fields(record, *, rotated=False):
    if "pairing_id" in record:
        owner = record["pairing_id"]
        # On first refresh, the SDK gives older pairings a token-derived owner ID.
        if rotated and isinstance(owner, str):
            owner = owner.removeprefix("token-")
        if not _valid_id(owner):
            return False
    if "preferred_vm_id" in record:
        vm = record["preferred_vm_id"]
        return isinstance(vm, str) and _VM_ID.fullmatch(vm) is not None
    return True


def _valid_record(record, *, recovered=False):
    required = _PAIR_FIELDS | {ATTEMPT_KEY} if recovered else _PAIR_FIELDS
    return (required <= record.keys() <= required | _OPTIONAL_PAIR_FIELDS
            and not config.pairing_problem(record)
            and record["token_type"] == "device"
            and all(isinstance(record[key], str) for key in _PAIR_FIELDS - {"access_token_saved_at"})
            and _valid_optional_fields(record)
            and all(not record[key] or record[key].startswith("https://") for key in ("api_url", "api_url_v2")))


def _journal(directory):
    if not host._private_file(directory / JOURNAL):
        return None
    try:
        value = config.load_json(JOURNAL, directory)
    except RecursionError:
        raise host.StateError("damaged commissioning history") from None
    ident = host._saved_identity(directory, None)
    if not ident or not isinstance(value, dict) or value.get("mac") != ident.mac:
        raise host.StateError("commissioning state does not match the target identity")
    nodes = (LEGACY_NODE_PREFIX + ident.suffix, ident.setup_node_id)
    closed = value.get("closed")
    pending = value.get("pending")
    if (set(value) != {"mac", "pending", "closed"} or not isinstance(closed, dict)
            or any(not _valid_id(key) or not isinstance(receipt, dict)
                   or set(receipt) != {"state", "node_id"}
                   or receipt["state"] not in ("released", "committed")
                   or receipt["node_id"] not in nodes for key, receipt in closed.items())):
        raise host.StateError("damaged commissioning history")
    if pending is not None and (
            not isinstance(pending, dict)
            or set(pending) != {"attempt_id", "node_id", "sdk_digest", "custom_server_hosts"}
            or not _valid_id(pending["attempt_id"]) or pending["attempt_id"] in closed
            or pending["node_id"] not in nodes or type(pending["custom_server_hosts"]) is not bool
            or not isinstance(pending["sdk_digest"], str) or not _DIGEST.fullmatch(pending["sdk_digest"])):
        raise host.StateError("damaged commissioning reservation")
    return value


def _close(directory, journal, state):
    pending = journal["pending"]
    journal["closed"][pending["attempt_id"]] = {"node_id": pending["node_id"], "state": state}
    journal["pending"] = None
    _save_journal(directory, journal)


def _has_commit_receipt(journal, saved):
    attempt = saved.get(ATTEMPT_KEY)
    return (journal is not None and _valid_id(attempt)
            and journal["closed"].get(attempt) == {"state": "committed", "node_id": saved.get("node_id")})


@contextmanager
def _import_lock(directory, *, published=False):
    host._private_file(directory / config.OWNER_LOCK_FILE)
    with config.owner_lock(directory):
        if not published and host._private_file(directory / config.PAIRING_FILE):
            raise host.StateError("pairing conflicts with the pending commissioning attempt")
        # Only the stock SDK publishes through .pairing.next. Its writer does
        # not take AMuseD's directory lock and may have run since reserve.
        # After our rename, pairing.json.tmp cannot be ours either.
        for name in PAIRING_SCRATCH if published else (NEXT_PAIRING, NEXT_PAIRING + ".tmp"):
            try:
                (directory / name).lstat()
            except FileNotFoundError:
                continue
            raise host.StateError(SDK_CONFLICT)
        yield


def _finish_import(directory, journal):
    # Under the SDK owner lock, clear the previous owner's state just as
    # save_pairing does. Its writer would issue a different pairing_id.
    host._private_file(directory / config.ERROR_REPORT_FILE)
    config._drop_pending_report(directory)
    _sync_directory(directory)
    _close(directory, journal, "committed")


def _recover(directory, journal, saved):
    """Called with the directory writer lock, before any use of pairing.json."""
    pending = journal["pending"] if journal else None
    if saved is None:
        return pending
    attempt = saved.get(ATTEMPT_KEY)
    if pending:
        if (attempt != pending["attempt_id"] or saved.get("node_id") != pending["node_id"]
                or not _valid_record(saved, recovered=True)):
            raise host.StateError("pairing conflicts with the pending commissioning attempt")
        with _import_lock(directory, published=True):
            if config.load_json(config.PAIRING_FILE, directory) != saved:
                raise host.StateError("pairing conflicts with the pending commissioning attempt")
            _finish_import(directory, journal)
    elif ATTEMPT_KEY in saved:
        if not _has_commit_receipt(journal, saved):
            raise host.StateError("pairing has no matching commissioning receipt")
        if not _valid_optional_fields(saved, rotated=True):
            raise host.StateError("invalid target pairing record")
        # A prior writer may have died between journal rename and directory fsync.
        _sync_directory(directory)
    return None


def recover_for_host(directory, saved):
    """Return a pending reservation, or finalize its receipt before service starts."""
    return _recover(directory, _journal(directory), saved)


def _target_token(directory, supplied):
    saved = host._private_file(directory / config.SDK_TOKEN_FILE)
    if supplied is not None:
        if saved or "AMUSED_SDK_TOKEN" in os.environ:
            raise host.StateError(TOKEN_CONFIGURED)
        try:
            host._save_token(directory, supplied, replace=False)
        except FileExistsError:
            raise host.StateError(TOKEN_CONFIGURED) from None
    elif not saved:
        if "AMUSED_SDK_TOKEN" not in os.environ:
            raise host.StateError(TOKEN_REQUIRED)
        host._token_for_pairing(directory)
    return host._read_token(directory)


def check_pairing_scratch(directory):
    """Preserve an earlier SDK writer's only copy before starting a new pairing."""
    for name in (*PAIRING_SCRATCH, config.IDENTITY_FILE + ".tmp"):
        if host._private_file(directory / name):
            raise host.StateError("interrupted SDK state needs repair")


def _reserve(directory, journal, attempt, supplied):
    check_pairing_scratch(directory)
    ident = host._saved_identity(directory, None)
    token = _target_token(directory, supplied)
    ident = ident or identity.load_or_create(directory)
    if journal is None:
        journal = {"mac": ident.mac, "pending": None, "closed": {}}
    journal["pending"] = {"attempt_id": attempt, "node_id": ident.setup_node_id,
                          "sdk_digest": _token_digest(token),
                          "custom_server_hosts": config.custom_server_hosts()}
    _save_journal(directory, journal)
    return journal


def _token_digest(token):
    return hashlib.sha256(token.encode("utf-8")).hexdigest()


def _reserved_token(directory, pending):
    if not host._private_file(directory / config.SDK_TOKEN_FILE):
        raise host.StateError("reserved SDK token is missing")
    token = host._read_token(directory)
    if (_token_digest(token) != pending["sdk_digest"]
            or config.custom_server_hosts() != pending["custom_server_hosts"]):
        raise host.StateError("reserved target settings changed")
    return token


def _import(directory, journal, record, token):
    pending = journal["pending"]
    if (not _valid_record(record) or record["sdk_token_hint"] != config.sdk_token_hint(token)
            or not server_hosts.api_allowed(record["api_url"]) or not server_hosts.api_allowed(record["api_url_v2"])
            or not server_hosts.noise_allowed(record["noise_host"])):
        raise host.StateError("invalid target pairing record")
    with _import_lock(directory):
        host._private_file(directory / (config.PAIRING_FILE + ".tmp"))
        saved = {**record, ATTEMPT_KEY: pending["attempt_id"]}
        config.save_json(config.PAIRING_FILE, saved, directory)
        _finish_import(directory, journal)


def _check_node(request, node):
    if (request.get("node_id", node) != node
            or (request["op"] == "import" and request["pairing"].get("node_id") != node)):
        raise host.StateError("pairing does not match the reserved node")


def _receipt(directory, journal, request):
    attempt = request["attempt_id"]
    if journal and (closed := journal["closed"].get(attempt)):
        _check_node(request, closed["node_id"])
        if request["op"] == "import" and closed["state"] == "released":
            raise host.StateError("commissioning reservation was released")
        _sync_directory(directory)
        return {**closed, "attempt_id": attempt}
    return None


def _busy(directory, request):
    saved = None
    if request["op"] == "reserve" and host._private_file(directory / config.PAIRING_FILE):
        saved = config.load_json(config.PAIRING_FILE, directory)
    # A writer can finish our import between the first lookup and flock. Read
    # history after the pairing snapshot so our receipt takes precedence.
    journal = _journal(directory)
    if reply := _receipt(directory, journal, request):
        return reply
    if (saved and not (journal and journal["pending"])
            and (ATTEMPT_KEY not in saved or _has_commit_receipt(journal, saved))):
        host._saved_identity(directory, saved)
        host._check_saved_pairing(saved)
        raise host.StateError("a pairing record already exists")
    raise host.StateError("another process owns the pairing state")


def _handle(directory, request):
    if not isinstance(request, dict) or not _valid_id(request.get("attempt_id")):
        raise host.StateError("invalid commissioning attempt ID")
    op = request.get("op")
    fields = {"op", "attempt_id"}
    if op == "import":
        fields.update(("node_id", "pairing"))
        if not isinstance(request.get("pairing"), dict):
            raise host.StateError("invalid target pairing record")
    elif op in ("reserve", "release") and "node_id" in request:
        fields.add("node_id")
    elif op == "reserve" and isinstance(request.get("sdk_token"), str):
        fields.add("sdk_token")
    if op not in ("reserve", "import", "attempt-status", "release") or set(request) != fields:
        raise host.StateError("invalid commissioning request")

    attempt = request["attempt_id"]
    journal = _journal(directory)
    if reply := _receipt(directory, journal, request):
        return reply
    unknown = {"state": "unknown", "attempt_id": attempt}
    if op == "attempt-status" and (not journal or (journal["pending"] or {}).get("attempt_id") != attempt):
        return unknown

    # An unpaired daemon briefly takes this lock to poll for a new record.
    with host.exclusive(directory, os.O_DIRECTORY, retry_delays=(0.025, 0.075)) as acquired:
        if not acquired:
            return _busy(directory, request)
        journal = _journal(directory)
        if reply := _receipt(directory, journal, request):
            return reply
        if "node_id" in request:
            # A resumed SSH connection can reach different target state. Check
            # the existing reservation under the writer lock before any writes.
            pending = journal["pending"] if journal else None
            if not pending or pending["attempt_id"] != attempt:
                raise host.StateError("no matching commissioning reservation")
            _check_node(request, pending["node_id"])
        saved = None
        if host._private_file(directory / config.PAIRING_FILE):
            saved = config.load_json(config.PAIRING_FILE, directory)
            host._check_saved_pairing(saved)
            host._saved_identity(directory, saved)
        pending = _recover(directory, journal, saved)
        if reply := _receipt(directory, journal, request):
            return reply
        if pending and pending["attempt_id"] == attempt and "sdk_token" in request:
            raise host.StateError(TOKEN_CONFIGURED)
        if op == "reserve" and not pending:
            if saved is not None:
                raise host.StateError("a pairing record already exists")
            journal = _reserve(directory, journal, attempt, request.get("sdk_token"))
            pending = journal["pending"]
        if not pending or pending["attempt_id"] != attempt:
            if op == "attempt-status":
                return unknown
            raise host.StateError("no matching commissioning reservation")
        node = pending["node_id"]
        reply = {"attempt_id": attempt, "node_id": node, "state": "pending"}
        if op == "release":
            with _import_lock(directory):
                scratch = directory / (config.PAIRING_FILE + ".tmp")
                if host._private_file(scratch):
                    scratch.unlink()
                    _sync_directory(directory)
                _close(directory, journal, "released")
            reply["state"] = "released"
        elif op == "reserve":
            with _import_lock(directory):
                token = _reserved_token(directory, pending)
            reply.update(identity={"mac": journal["mac"]}, sdk_token=token,
                         gadget_node_ids=node.startswith(identity.NODE_ID_PREFIX),
                         custom_server_hosts=pending["custom_server_hosts"])
        elif op == "import":
            _import(directory, journal, request["pairing"], _reserved_token(directory, pending))
            reply["state"] = "committed"
        if op in ("reserve", "attempt-status"):
            # Complete a previous reserve whose journal rename preceded a failure.
            _sync_directory(directory)
        return reply


def handle_request(directory, request):
    """Handle one decoded request against private, prepared target service state."""
    try:
        return _handle(directory, request)
    except host.StateError as exc:
        return {"error": str(exc)}
    except (OSError, RecursionError, UnicodeError):
        return {"error": "cannot read or persist commissioning state"}
