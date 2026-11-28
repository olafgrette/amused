#!/usr/bin/env python3
"""Run one live provider turn on a paired gadget.

Build the witness in amused-sdk-rs with
`cargo build --locked --offline --example p4_provider`. As the operator UID
with the p4 namespace grant, run this script with --live --node-id NODE
--provider /path/to/target/debug/examples/p4_provider. It uses the installed
amused CLI and the socket selected by AMUSED_SOCKET. Expect catalog changes
to reconnect the gadget when the provider joins and leaves. The JSON verdict
retains the accepted message_id for its session even on a failed turn.
reason reports the turn or validation failure. cleanup_errors reports failures
stopping the witness or confirming withdrawal.
"""

import argparse
from contextlib import contextmanager
import errno
from itertools import islice
import json
import os
import re
import secrets
import subprocess
import tempfile
import time
import uuid

import p3_turn


COMMAND = "p4.probe"


class ProbeFailure(ValueError):
    """A bounded diagnostic constructed here, safe to publish in the verdict."""


def parse_json(data):
    def unique_members(pairs):
        obj = dict(pairs)
        if len(obj) != len(pairs):
            raise ProbeFailure("duplicate JSON member")
        return obj

    def reject_constant(_):
        raise ProbeFailure("invalid JSON number")

    return json.loads(data, object_pairs_hook=unique_members, parse_constant=reject_constant)


@contextmanager
def capture_failure(outcome, key):
    try:
        yield
    except ProbeFailure as exc:
        outcome.setdefault(key, str(exc))
    except KeyboardInterrupt:
        outcome.setdefault(key, "interrupted")
    except (TimeoutError, subprocess.TimeoutExpired):
        outcome.setdefault(key, "timeout")
    except (ValueError, OSError, subprocess.SubprocessError, RecursionError) as exc:
        # External diagnostics can contain the prompt, receipt or arbitrary CLI output.
        outcome.setdefault(key, type(exc).__name__)


def sdk(cli, *args, timeout):
    completed = subprocess.run([cli, "sdk", *args], stdin=subprocess.DEVNULL,
                               stdout=subprocess.PIPE, timeout=timeout, check=True)
    return parse_json(completed.stdout)


def catalog(cli, node, timeout):
    status = sdk(cli, "status", timeout=timeout)
    if not isinstance(status, dict) or status.get("node_id") != node:
        raise ProbeFailure("gadget node ID mismatch")
    catalogs = status.get("catalog")
    if not isinstance(catalogs, dict):
        raise ProbeFailure("status lacks the command catalog")
    names = []
    for key in ("local", "acknowledged"):
        commands = catalogs.get(key)
        if not isinstance(commands, list) or not all(isinstance(c, str) for c in commands):
            raise ProbeFailure(f"invalid catalog.{key}")
        names.append(set(commands))
    ready = status.get("registered") is True and catalogs.get("synchronized") is True
    return ready, *names


def wait_catalog(cli, node, timeout, provider=None):
    publishing = provider is not None
    deadline = time.monotonic() + timeout
    while (remaining := deadline - time.monotonic()) > 0:
        if publishing and provider.poll() is not None:
            raise ProbeFailure(f"provider exited during publication ({provider.returncode})")
        ready, local, ack = catalog(cli, node, remaining)
        if (ready and "system.run" in ack and
                (COMMAND in local) == publishing and (COMMAND in ack) == publishing):
            return
        time.sleep(min(0.25, max(0, deadline - time.monotonic())))
    raise ProbeFailure("catalog publication timed out" if publishing else "catalog withdrawal timed out")


def verify(events, records, challenge, session):
    if len(events) != 2 or not all(isinstance(event, dict) for event in events):
        raise ProbeFailure("expected exactly one recorded invocation and result")
    request = events[0].get("request")
    if (not isinstance(request, dict) or request.get("command") != COMMAND
            or request.get("args") != {"challenge": challenge}):
        raise ProbeFailure("wrong typed provider invocation")
    result = events[1].get("result")
    if (not isinstance(result, dict) or set(result) != {"challenge", "receipt"}
            or result["challenge"] != challenge or not isinstance(result["receipt"], str)
            or result["receipt"] == challenge or not re.fullmatch("[a-f0-9]{32}", result["receipt"])):
        raise ProbeFailure("wrong typed provider result")
    ok, reason, _ = p3_turn.validate_turn(records, result["receipt"], session)
    if not ok:
        raise ProbeFailure(reason)
    reply = records[1].get("reply")
    if not isinstance(reply, str) or parse_json(reply) != result:
        raise ProbeFailure("correlated reply differs from provider result")


def send_turn(cli, session, prompt, timeout, records):
    command = [cli, "sdk", "chat", "send", "--session", session, "--text", prompt,
               "--wait", "--timeout", str(timeout)]
    # Preserve flushed evidence even if the CLI hangs or emits a malformed final line.
    with tempfile.TemporaryFile() as output:
        try:
            completed = subprocess.run(command, stdout=output, stderr=subprocess.PIPE,
                                       stdin=subprocess.DEVNULL, timeout=timeout + 5)
        finally:
            output.seek(0)
            for line in islice(output, 3):
                record = parse_json(line)
                if not isinstance(record, dict):
                    raise ProbeFailure("invalid_record")
                records.append(record)
    if completed.returncode:
        error = next((r for r in records if r.get("type") == "error"), {})
        kind = p3_turn.error_kind(error)
        if not records:
            kind = "cli_failed"
            for number, name in ((errno.ENOENT, "socket_missing"), (errno.EACCES, "permission_denied"),
                                 (errno.ECONNREFUSED, "connection_refused")):
                if completed.stderr.startswith(f"amused: [Errno {number}]".encode()):
                    kind = name
                    break
        raise ProbeFailure(f"chat send failed ({completed.returncode}, {kind})")


def acknowledged_id(records, session, challenge, events):
    if (not records or records[0].get("type") != "ack"
            or any(r.get("type") == "ack" for r in records[1:])):
        return None
    ack = p3_turn.unwrap_ack(records[0])
    mid = ack.get("message_id")
    if (ack.get("session_id") != session or ack.get("is_thread") is not True
            or not isinstance(mid, str) or not re.fullmatch(r"[!-~]{1,256}", mid)
            or challenge in mid):
        return None
    # Receipts are generated in the provider. Exclude them from diagnostics even
    # if an invalid CLI puts one in the acknowledgement.
    if re.search("[0-9a-f]{32}", mid):
        if events is None or len(events) > 2:
            return None
        for event in events:
            result = event.get("result") if isinstance(event, dict) else None
            receipt = result.get("receipt") if isinstance(result, dict) else None
            if isinstance(receipt, str) and receipt in mid:
                return None
    return mid


def run(args, verdict):
    session = verdict["session"]
    cli, node, timeout = args.cli, args.node_id, args.timeout
    socket = os.environ.get("AMUSED_SOCKET") or "/run/amused/control.sock"
    ready, local, ack = catalog(cli, node, timeout)
    if not ready or "system.run" not in ack or local != ack:
        raise ProbeFailure("gadget requires a stable registered catalog")
    if COMMAND in local:
        raise ProbeFailure(f"{COMMAND} already in use")
    lookup = sdk(cli, "chat", "lookup", "--session", session, timeout=timeout)
    if (not isinstance(lookup, dict) or lookup.get("type") != "lookup" or lookup.get("session_id") != session
            or lookup.get("exists") is not False or lookup.get("main") is not False):
        raise ProbeFailure("test side chat is not fresh")

    challenge = secrets.token_hex(16)
    prompt = (f"On gadget {node}, call {COMMAND} exactly once with the string "
              f'argument challenge="{challenge}". Reply with a JSON object containing '
              'only its returned challenge and receipt fields, without Markdown.')
    with tempfile.TemporaryFile() as witness:
        provider = subprocess.Popen([args.provider, socket, "--until-stdin-eof"],
                                    stdout=witness, stdin=subprocess.PIPE)
        records = []
        cleanup = {}
        try:
            with capture_failure(verdict, "reason"):
                wait_catalog(cli, node, timeout, provider)
                send_turn(cli, session, prompt, timeout, records)
                if provider.poll() is not None:
                    raise ProbeFailure(f"provider exited during turn ({provider.returncode})")
        finally:
            with capture_failure(cleanup, "stop"):
                provider.stdin.close()
                try:
                    provider.wait(timeout=3)
                except subprocess.TimeoutExpired:
                    provider.kill()
                    provider.wait(timeout=3)
                if provider.returncode != 0:
                    raise ProbeFailure(f"provider exited uncleanly ({provider.returncode})")
            with capture_failure(cleanup, "withdrawal"):
                wait_catalog(cli, node, timeout)
            if cleanup:
                verdict["cleanup_errors"] = cleanup

        # The third record disproves exact-one execution. Keep an accepted send
        # visible even if witness validation or catalog withdrawal fails.
        events = None
        with capture_failure(verdict, "reason"):
            witness.seek(0)
            events = [parse_json(line) for line in islice(witness, 3)]
        message_id = acknowledged_id(records, session, challenge, events)
        if message_id is not None:
            verdict["message_id"] = message_id
        if "reason" not in verdict:
            verify(events, records, challenge, session)
            if message_id is None:
                raise ProbeFailure("invalid_ack")


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--live", action="store_true", required=True, help="Allow one live Muse send")
    parser.add_argument("--node-id", required=True)
    parser.add_argument("--provider", required=True, help="Path to built p4_provider binary")
    parser.add_argument("--cli", default="amused", help="Installed operator CLI")
    parser.add_argument("--timeout", type=int, default=120, help="Deadline in seconds per phase")
    args = parser.parse_args(argv)
    if args.timeout <= 0:
        parser.error("--timeout must be positive")
    session = str(uuid.uuid4())
    verdict = {"type": "verdict", "source": "live", "session": session}
    with capture_failure(verdict, "reason"):
        run(args, verdict)
    verdict["ok"] = "reason" not in verdict and "cleanup_errors" not in verdict
    print(json.dumps(verdict), flush=True)
    return 0 if verdict["ok"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
