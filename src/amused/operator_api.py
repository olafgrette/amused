"""Local operator capabilities for one paired host."""

import asyncio
import logging
import os
from pathlib import Path
import pwd

from .broker import RpcError, SUPPORTED_OPERATIONS
from .grants import read_config
from .wire import WireError


LOG = logging.getLogger(__name__)


def operator_uid(path=Path("/etc/amused/operator")):
    """Read the login account granted access to this gadget's SDK operations."""
    name = os.environ.get("AMUSED_OPERATOR_USER")
    if name is None:
        account = read_config(path, 256, "operator")
        if account is None:
            return None
        name = account.strip()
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
        self.providers = getattr(host, "providers", None)
        self._pending_identity = set()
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

    def retry_descriptions(self):
        """Retry live descriptions that needed the exact device registration budget."""
        for peer in self._pending_identity:
            if not peer.closed:
                peer.request_description()
        self._pending_identity.clear()

    async def inspect_provider(self, peer):
        if self.providers is None:
            try:
                await peer.call("provider.describe", {})
            except (RpcError, TimeoutError) as exc:
                LOG.debug("provider.describe failed (%s)", type(exc).__name__)
            except (OSError, EOFError, WireError):
                return
            await asyncio.Future()

        async def inspect():
            while not peer.closed:
                await peer.description_changed.wait()
                if not peer.description_changed.is_set():
                    continue  # The other inspector took this revision.
                peer.description_changed.clear()
                revision = peer.description_revision
                self._pending_identity.discard(peer)
                try:
                    description = await peer.call("provider.describe", {})
                except TimeoutError:
                    reason = "provider.describe timed out"
                except RpcError as exc:
                    reason = str(exc) or "provider.describe failed"
                except (OSError, EOFError, WireError):
                    peer.close()
                    return
                else:
                    if peer.closed or revision != peer.description_revision:
                        continue
                    try:
                        self.providers.replace(peer, description)
                    except RpcError as exc:
                        if exc.data == {"kind": "pending_identity"}:
                            self._pending_identity.add(peer)
                        reason = str(exc) or "description rejected"
                    else:
                        continue
                if revision == peer.description_revision and not peer.closed:
                    try:
                        await peer.notify("provider.description_rejected", {"reason": reason[:512]})
                    except (OSError, EOFError, WireError):
                        peer.close()
                        return

        # One superseded call may still be in flight when a fresh revision
        # is requested. Further changes coalesce until either slot is free.
        try:
            async with asyncio.TaskGroup() as group:
                group.create_task(inspect())
                group.create_task(inspect())
        finally:
            self._pending_identity.discard(peer)
