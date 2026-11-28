#!/usr/bin/env python3
"""Opt-in P3 challenge harness for the installed ``amused`` CLI.

Live mode (explicit ``--live``) creates a private random nonce file under
the login user's HOME, selects a fresh side chat, and asks Muse -- via
``amused sdk chat send --session ... --text ... --wait --timeout N`` --
to read that file with ``system.run`` on the target gadget and reply with
its exact contents. The nonce itself is never sent. Pass requires the
correlated ``reply`` record to contain the nonce before the deadline.

``--fake-model`` runs the CLI and broker on a private test socket with an
in-process Muse fixture. Pass ``--session`` to exercise an existing chat.

Records: ``{"type":"ack","ack":{...}}`` then
``{"type":"reply","reply":...,"message_ids":[...]}``; the harness adds
``{"type":"verdict","ok":bool,"source":...,"session":...,"message_id":...,"reason":...}``.
"""

from __future__ import annotations

import argparse
import asyncio
import errno
import json
import os
import re
import secrets
import string
import sys
import tempfile
import uuid
from pathlib import Path
from types import SimpleNamespace

PROMPT_TEMPLATE = (
    "On gadget {node_id}, use system.run to read the file at {path} and "
    "reply with its exact contents and nothing else."
)

# A CLI may include reply text in a diagnostic. Only fixed categories belong
# in a verdict, even when --cli names a different executable.
ERROR_KINDS = frozenset({
    "cli_failed", "socket_missing", "permission_denied", "connection_refused",
    "lookup_failed", "subscribe_failed", "timeout", "unavailable", "terminated",
    "outcome_unknown", "interrupted", "rpc_error", "invalid_ack",
})


def error_kind(record):
    kind = record.get("error")
    return kind if isinstance(kind, str) and kind in ERROR_KINDS else "unknown"


def build_prompt(node_id, path):
    if not node_id or not str(node_id).strip():
        raise ValueError("node_id is required")
    return PROMPT_TEMPLATE.format(node_id=node_id, path=path)


def make_nonce(length=32):
    alphabet = string.ascii_letters + string.digits
    return "".join(secrets.choice(alphabet) for _ in range(length))


def create_nonce_file(home=None):
    home = Path(home) if home else Path.home()
    nonce = make_nonce()
    handle = tempfile.NamedTemporaryFile(
        mode="w", encoding="utf-8", dir=home,
        prefix=".amused-p3-", delete=False)
    path = Path(handle.name)
    try:
        path.chmod(0o600)
        handle.write(nonce + "\n")
        handle.flush()
    finally:
        handle.close()
    return path, nonce


def verify_reply(reply_text, nonce):
    return bool(nonce) and isinstance(reply_text, str) and nonce in reply_text


def parse_ndjson(lines):
    records = []
    for line in lines:
        line = line.strip()
        if line:
            records.append(json.loads(line))
    return records


def unwrap_ack(record):
    """Exact inner acknowledgement, peeling one ``result`` nesting."""
    ack = record.get("ack") if isinstance(record, dict) else None
    if not isinstance(ack, dict):
        return {}
    inner = ack.get("result", ack)
    return inner if isinstance(inner, dict) else {}


def validate_turn(records, nonce, session):
    """Check the side-chat ACK and reply records before validating their content."""
    if any(not isinstance(record, dict) for record in records):
        return False, "invalid_record", {}
    receipts = [r for r in records if r.get("type") == "ack"]
    if not receipts:
        error = next((r for r in records if r.get("type") == "error"), None)
        if error is not None:
            return False, f"before_ack:{error_kind(error)}", {}
        return False, "ack_missing", {}
    if len(receipts) != 1 or receipts[0] is not records[0]:
        return False, "invalid_ack_sequence", {}
    ack = unwrap_ack(receipts[0])
    message_id = ack.get("message_id")
    if not isinstance(message_id, str) or not message_id or nonce in message_id:
        return False, "ack_receipt_missing", {}
    if ack.get("session_id") != session:
        return False, "ack_session_mismatch", ack
    if ack.get("is_thread") is not True:
        return False, "ack_not_side_chat", ack
    error = next((r for r in records if r.get("type") == "error"), None)
    reply = next((r for r in records if r.get("type") == "reply"), None)
    if error is not None:
        return False, f"reply_failed:{error_kind(error)}", ack
    if reply is None:
        return False, "reply_missing", ack
    if len(records) != 2 or not reply.get("message_ids"):
        return False, "invalid_reply_sequence", ack
    return True, "ok", ack


def evaluate(records, nonce, session):
    ok, reason, ack = validate_turn(records, nonce, session)
    if ok and not verify_reply(records[1].get("reply"), nonce):
        return False, "reply_without_nonce", ack
    return ok, reason, ack


def check_records(records, nonce, session=None):
    ack_record = next((r for r in records if r.get("type") == "ack"), None)
    ack = unwrap_ack(ack_record) if ack_record else {}
    expected = session if session is not None else ack.get("session_id")
    ok, _, _ = evaluate(records, nonce, expected)
    return ok


def fake_model(prompt, session):
    """Controlled fake: answer from the file path named in the prompt."""
    match = re.search(r"file at (\S+) and reply", prompt)
    if not match:
        raise ValueError("prompt does not name a file")
    contents = Path(match.group(1)).read_text(encoding="utf-8").strip()
    return [
        {"type": "ack", "ack": {"result": {
            "message_id": "fake-U1", "session_id": session, "is_thread": True}}},
        {"type": "reply", "reply": contents, "message_ids": ["fake-A1"]},
    ]


async def run_cli(prompt, session, timeout, prefix, env=None):
    command = [*prefix, "sdk", "chat", "send", "--session", session,
               "--text", prompt, "--wait", "--timeout", str(timeout)]
    proc = await asyncio.create_subprocess_exec(
        *command, env=env, stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE)
    try:
        async with asyncio.timeout(timeout + 5):
            stdout, stderr = await proc.communicate()
        records = parse_ndjson(stdout.splitlines())
        if proc.returncode and not records:
            kind = "cli_failed"
            for number, name in ((errno.ENOENT, "socket_missing"),
                                 (errno.EACCES, "permission_denied"),
                                 (errno.ECONNREFUSED, "connection_refused")):
                if stderr.startswith(f"amused: [Errno {number}]".encode()):
                    kind = name
                    break
            records.append({"type": "error", "error": kind})
        return records, proc.returncode
    finally:
        if proc.returncode is None:
            proc.kill()
            await proc.wait()


async def run_fixture(prompt, sid, timeout, prefix, existing):
    from amused.broker import serve_local
    from amused.operator_api import OperatorAPI

    sent = asyncio.Event()
    records = fake_model(prompt, sid)

    class Session:
        registered = asyncio.Event()

        async def open_side_chat(self, session_id):
            return SimpleNamespace(session_id=session_id, exists=existing)

        async def send_chat(self, text, session_id, **options):
            if text != prompt or session_id != sid or sent.is_set():
                raise ValueError("unexpected fixture send")
            sent.set()
            return {"status": 200, "ok": True, "response": records[0]["ack"]}

        async def subscribe_chat(self, session_id, *, opened):
            opened.set()
            await sent.wait()
            for event, data in (
                ("message.user", {"message_id": "fake-U1"}),
                ("message.assistant", {"message_id": "fake-A1",
                                       "display_text": records[1]["reply"]}),
                ("task.status", {"status": "completed"}),
            ):
                yield {"event": event, "session_id": sid, "type": "event",
                       "payload": {"session_id": sid, "reply_to_message_id": "fake-U1", **data}}
            await asyncio.Event().wait()

    session = Session()
    session.registered.set()
    host = SimpleNamespace(service=SimpleNamespace(shell=SimpleNamespace(session=session)))
    with tempfile.TemporaryDirectory() as tmp:
        socket = Path(tmp) / "control.sock"
        async with serve_local(socket, dict, api=OperatorAPI(host), operator_uid=os.getuid()):
            return await run_cli(prompt, sid, timeout, prefix, {**os.environ, "AMUSED_SOCKET": str(socket)})


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--live", action="store_true", help="Run the installed CLI (opt-in)")
    mode.add_argument("--fake-model", action="store_true",
                      help="Offline evidence from a controlled fake model")
    parser.add_argument("--node-id", required=True, help="Target gadget node ID")
    parser.add_argument("--timeout", type=int, default=120)
    parser.add_argument("--cli", help="Installed CLI executable")
    parser.add_argument("--session", default=None, help="Side chat (default: fresh)")
    parser.add_argument("--keep-file", action="store_true")
    args = parser.parse_args(argv)
    if args.timeout <= 0:
        parser.error("--timeout must be positive")
    session = args.session or str(uuid.uuid4())
    path, nonce = create_nonce_file()
    try:
        prompt = build_prompt(args.node_id, path)
        if nonce in prompt:
            raise ValueError("nonce must never be sent")
        source = "fake-model" if args.fake_model else "live"
        try:
            if args.fake_model:
                prefix = [args.cli] if args.cli else [sys.executable, "-m", "amused.cli"]
                run = run_fixture(prompt, session, args.timeout, prefix, args.session is not None)
            else:
                run = run_cli(prompt, session, args.timeout, [args.cli or "amused"])
            records, code = asyncio.run(run)
            ok, reason, ack = evaluate(records, nonce, session)
            if code != 0 and reason == "ok":
                ok, reason = False, "cli_failed"
        except (TimeoutError, OSError, json.JSONDecodeError, UnicodeDecodeError) as exc:
            ok, reason, ack = False, type(exc).__name__, {}
        print(json.dumps({"type": "verdict", "ok": ok, "source": source,
                          "session": session,
                          "message_id": ack.get("message_id"),
                          "reason": reason}), flush=True)
        return 0 if ok else 1
    finally:
        if not args.keep_file:
            path.unlink(missing_ok=True)


if __name__ == "__main__":
    raise SystemExit(main())
