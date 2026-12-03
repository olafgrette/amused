"""Manage this host and use its paired Muse session."""

import argparse
import asyncio
import json
import math
import os
import sys
from pathlib import Path

from musegadget import tls

from . import host
from .broker import RpcError, read_status


async def _inspect(args, client):
    result = await client.call(args.method, {})
    print(json.dumps(result, allow_nan=False))


def _pair_target(socket_path):
    from .commissioning import handle_request
    from .wire import MAX_FRAME, WireError, decode_json_object

    if sys.stdout.isatty():
        raise ValueError("pair-target needs a pipe for its private reply")
    data = sys.stdin.buffer.read(MAX_FRAME + 1)
    if len(data) > MAX_FRAME:
        raise ValueError("commissioning request is too large")
    request = decode_json_object(data)
    reply = handle_request(host.prepare_state(), request)
    if reply.get("state") == "committed":
        # The durable commit remains valid while the daemon or Muse is offline.
        try:
            status = read_status(socket_path)
            if not isinstance(status, dict) or type(status.get("registered")) is not bool:
                raise WireError("invalid daemon registration status")
        except (OSError, EOFError, WireError, RpcError):
            reply["registered"] = None
        else:
            reply["registered"] = (status.get("node_id") == reply["node_id"]
                                   and status.get("registered") is True)
    print(json.dumps(reply, allow_nan=False), flush=True)


def _sdk_parsers(commands):
    from . import chat, extras, transfers

    sdk = commands.add_parser("sdk", help="Use the paired Gadget SDK through the local broker")
    subs = sdk.add_subparsers(dest="sdk_command", required=True)
    listing = subs.add_parser("list", help="List the pinned SDK operations and terminal bindings")
    listing.add_argument("--json", action="store_true", help="Print the machine-readable catalog")
    for name, method in (("status", "status.get"), ("identity", "identity.get"),
                         ("describe", "device.describe")):
        group = subs.add_parser(name, help=f"Query {method}")
        group.set_defaults(method=method, sdk_run=_inspect)
    chat.add_parsers(subs)
    transfers.add_parsers(subs)
    extras.add_parsers(subs)


async def _operator_command(args, path):
    from .rpc_client import RpcClient

    if args.command == "rpc":
        return await args.raw_run(args, path)
    if args.sdk_command == "list":
        from .catalog import SDK_OPERATIONS

        if args.json:
            print(json.dumps(SDK_OPERATIONS))
        else:
            for item in SDK_OPERATIONS:
                print(f"{item['command']}\t{item['sdk']}")
        return 0
    timeout = getattr(args, "timeout", 60)
    if timeout is None:
        timeout = 60
    if not math.isfinite(timeout) or timeout <= 0:
        raise ValueError("timeout must be positive and finite")
    async with RpcClient(path, timeout=timeout) as client:
        result = await args.sdk_run(args, client)
        if isinstance(result, dict):
            print(json.dumps(result, allow_nan=False))
            return 0
        return result


def main(argv=None):
    from . import rpc_client

    parser = argparse.ArgumentParser(prog="amused", description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    serving = commands.add_parser("serve", help="Serve local RPC and connect the paired gadget")
    serving.add_argument("--report-crashes", action="store_true",
                         help="Enable the Gadget SDK crash report on the next registration")
    commands.add_parser("status", help="Print daemon status as JSON")
    pairing = commands.add_parser("pair", help="Pair a local or remote host over Bluetooth")
    pairing.add_argument("--remote", metavar="SSH_HOST",
                         help="Pair this SSH target from the laptop; prompt for a missing target SDK token")
    recovery = pairing.add_mutually_exclusive_group()
    recovery.add_argument("--resume", metavar="ATTEMPT_ID",
                          help="Recover a remote attempt using its existing pairing record")
    recovery.add_argument("--release", metavar="ATTEMPT_ID",
                          help="Release a pending reservation on the remote target")
    commands.add_parser("pair-target", help="Handle one commissioning request over SSH")
    rpc_client.add_parsers(commands)
    _sdk_parsers(commands)
    args = parser.parse_args(argv)
    command = args.command
    if command == "pair" and args.remote is None and (args.resume is not None or args.release is not None):
        pairing.error("--resume and --release require --remote")
    socket_path = Path(os.environ.get("AMUSED_SOCKET") or "/run/amused/control.sock")
    try:
        if command in ("rpc", "sdk"):
            return asyncio.run(_operator_command(args, socket_path)) or 0
        elif command == "status":
            print(json.dumps(read_status(socket_path)))
        elif command == "pair-target":
            _pair_target(socket_path)
        elif command == "pair" and args.remote is not None:
            from . import remote_pair
            return remote_pair.run(args.remote, resume=args.resume, release=args.release) or 0
        else:
            directory = host.prepare_state()
            if command == "pair":
                host.pair(directory)
            else:
                asyncio.run(host.serve(directory, socket_path, report_crashes=args.report_crashes))
    except RpcError as exc:
        error = {"code": exc.code, "message": str(exc)}
        if exc.data is not None:
            error["data"] = exc.data
        print(json.dumps({"error": error}), file=sys.stderr)
        return 1
    except (OSError, ValueError, RuntimeError, ImportError, EOFError, tls.TrustStoreError) as exc:
        print(f"amused: {exc}", file=sys.stderr)
        return 1
    except KeyboardInterrupt:
        return 130
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
