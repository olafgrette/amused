"""Run, pair, or inspect the AMuseD host."""

import argparse
import asyncio
import json
import os
import sys
from pathlib import Path

from musegadget import tls

from . import host
from .broker import RpcError, read_status


def main(argv=None):
    parser = argparse.ArgumentParser(prog="amused", description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("serve", help="Serve local status and connect the paired gadget")
    commands.add_parser("status", help="Print daemon status as JSON")
    commands.add_parser("pair", help="Pair this host once over Bluetooth as the service account")
    command = parser.parse_args(argv).command
    socket_path = Path(os.environ.get("AMUSED_SOCKET") or "/run/amused/control.sock")
    try:
        if command == "status":
            print(json.dumps(read_status(socket_path)))
        else:
            directory = host.prepare_state()
            if command == "pair":
                host.pair(directory)
            else:
                asyncio.run(host.serve(directory, socket_path))
    except (OSError, ValueError, RuntimeError, ImportError, EOFError, RpcError, tls.TrustStoreError) as exc:
        print(f"amused: {exc}", file=sys.stderr)
        return 1
    except KeyboardInterrupt:
        return 130
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
