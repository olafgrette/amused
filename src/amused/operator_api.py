"""Local operator capabilities for one paired host."""

import asyncio
import logging
import os
from pathlib import Path
import pwd
import stat

from .broker import RpcError, SUPPORTED_OPERATIONS


LOG = logging.getLogger(__name__)


def operator_uid(path=Path("/etc/amused/operator")):
    """Read the login account granted access to this gadget's SDK operations."""
    name = os.environ.get("AMUSED_OPERATOR_USER")
    if name is None:
        if path is None:
            return None
        try:
            fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
        except FileNotFoundError:
            return None
        with os.fdopen(fd, encoding="utf-8") as config:
            info = os.fstat(fd)
            if (not stat.S_ISREG(info.st_mode) or info.st_mode & 0o022
                    or info.st_uid not in (0, os.geteuid()) or info.st_size > 256):
                raise ValueError("unsafe AMuseD operator configuration")
            name = config.read(256).strip()
    if not name:
        raise ValueError("empty AMuseD operator account")
    try:
        account = pwd.getpwnam(name)
    except KeyError:
        raise ValueError("unknown AMuseD operator account") from None
    if account.pw_uid == 0 or Path(account.pw_shell).name in {"nologin", "false"}:
        raise ValueError("AMuseD operator must be a non-root login account")
    return account.pw_uid


class OperatorAPI:
    def __init__(self, host):
        from . import chat, extras, transfers

        self.host = host
        self.chat = chat
        self.extras = extras
        self.transfers = transfers
        self.methods = {"identity.get", "device.describe", "transfer.open",
                        *chat.OPERATIONS, *extras.OPERATIONS}
        self.operations = frozenset((self.methods - {"transfer.open"}) | SUPPORTED_OPERATIONS
                                    | set(transfers.OPERATIONS) | set(extras.TRANSFER_DIRECTIONS))

    def session(self):
        service = self.host.service
        session = service.shell.session if service else None
        if session is None or not session.registered.is_set():
            raise RpcError(-32004, "gadget is not registered", {"kind": "unavailable"})
        return session

    def start_transfer(self, peer, rid, params):
        op = params.get("op")
        if not isinstance(op, str):
            raise RpcError(-32010, "missing transfer operation", {"kind": "invalid_target"})
        if op not in peer.operations:
            raise RpcError(-32010, "transfer operation denied", {"kind": "denied"})
        if peer.transfers is None:
            peer.transfers = self.transfers.Transfers(peer, extras=self.extras)
        peer.transfers.start(rid, params)

    async def handle(self, peer, rid, method, params):
        if method in self.chat.OPERATIONS:
            await self.chat.handle(peer, rid, method, params)
        elif method in self.extras.OPERATIONS:
            await self.extras.handle(peer, rid, method, params)
        else:
            if params:
                raise RpcError(-32602, f"{method} expects empty params")
            if method == "identity.get":
                identity = self.host.identity
                if identity is None:
                    raise RpcError(-32004, "identity is unavailable", {"kind": "unavailable"})
                result = {"node_id": identity.node_id, "ble_name": identity.ble_name,
                          "setup_node_id": identity.setup_node_id}
            elif method == "device.describe":
                session = self.session()
                result = {"device": self.host.service.describe().register_params(),
                          "muse_name": session.muse_name}
            else:
                raise RpcError(-32601, "unknown operation")
            await peer.reply(rid, result)

    async def inspect_provider(self, peer):
        try:
            await peer.call("provider.describe", {})
        except (RpcError, TimeoutError) as exc:
            LOG.debug("provider.describe failed (%s)", type(exc).__name__)
        # Operator grants remain valid until disconnect, even without a description.
        await asyncio.Future()
