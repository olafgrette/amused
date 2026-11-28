"""Live provider routes, owned by the broker event loop."""

import asyncio
from copy import deepcopy
from dataclasses import dataclass
import json
import re
import time

from musegadget.commands import MAX_NAME_LEN, MAX_TIMEOUT_MS, PARAM_TYPES, RESERVED_PREFIXES
from musegadget.executor import COMMAND_SPECS, error
from musegadget.link_client import (
    DeviceDescription, MAX_CONTROL_MESSAGE_BYTES, REGISTER_ID_BYTES, encode_message,
)

from .broker import Peer, RpcError
from .wire import WireError


_NAME = re.compile(r"[a-z][a-z0-9_]*(?:\.[a-z][a-z0-9_]*)+")
_SPEC_FIELDS = {"description", "required", "optional", "timeout_ms"}
_ERROR_CHARS = 512
# Service supplies exact metadata once an identity is available.
_METADATA_RESERVE = 4096
# The SDK retains the upstream invoke ID. Reserve space for it and the framing.
_RESULT_ENVELOPE_RESERVE = 1024


def _validate_registration(commands):
    device = DeviceDescription("", "", "", {"system.run": COMMAND_SPECS["system.run"], **commands},
                               model_id="amused", model_name="AMuseD")
    size = len(encode_message(device.register_message("0" * REGISTER_ID_BYTES)))
    if size + _METADATA_RESERVE > MAX_CONTROL_MESSAGE_BYTES:
        raise ValueError("catalog exceeds SDK registration budget")


def _checked_spec(name, spec):
    if not isinstance(spec, dict) or spec.keys() - _SPEC_FIELDS:
        raise ValueError(f"{name}: expected a command specification")
    description = spec.get("description")
    if not isinstance(description, str) or not description.strip():
        raise ValueError(f"{name}: expected a nonempty description")
    checked = {"description": description}
    for field in ("required", "optional"):
        params = spec.get(field, {})
        if not isinstance(params, dict):
            raise ValueError(f"{name}: {field} must be an object")
        checked[field] = {}
        for key, param in params.items():
            if (not isinstance(key, str) or not key
                    or not isinstance(param, dict) or param.keys() != {"type", "description"}
                    or not isinstance(param["type"], str) or param["type"] not in PARAM_TYPES
                    or not isinstance(param["description"], str)):
                raise ValueError(f"{name}: invalid {field} parameter specification")
            checked[field][key] = param.copy()
    if checked["required"].keys() & checked["optional"].keys():
        raise ValueError(f"{name}: a parameter is both required and optional")
    if "timeout_ms" in spec:
        timeout = spec["timeout_ms"]
        if type(timeout) is not int or not 0 < timeout <= MAX_TIMEOUT_MS:
            raise ValueError(f"{name}: timeout_ms must be an integer in 1..{MAX_TIMEOUT_MS}")
        checked["timeout_ms"] = timeout
    return checked


@dataclass(frozen=True, eq=False)
class _Route:
    peer: Peer
    spec: dict


def _rpc_error(exc, attempted):
    reason = str(exc)[:_ERROR_CHARS] or "provider rejected invocation"
    kind = exc.data.get("kind") if isinstance(exc.data, dict) else None
    # Appendix D assigns these code/kind pairs to Rust SDK callback failures.
    # Additional provider data can contain application state and stays local.
    if exc.code == -32000 and kind == "busy":
        reason = f"unavailable: busy: {reason}"
    elif attempted and exc.code == -32603 and kind in ("panic", "too_large"):
        reason = f"outcome_unknown: {kind}: {reason}"
    elif not attempted and not reason.startswith("unavailable:"):
        reason = f"unavailable: {reason}"
    return error(reason[:_ERROR_CHARS])


class ProviderRegistry:
    def __init__(self):
        self._routes = {}
        self.changed = asyncio.Event()
        self.validate_registration = _validate_registration

    def commands(self):
        """Snapshot for publication. A session may retain it across local replacements."""
        return {name: deepcopy(route.spec) for name, route in self._routes.items()}

    def replace(self, peer, description):
        """Install one complete description or withdraw every route owned by the peer."""
        routes = {name: route for name, route in self._routes.items() if route.peer is not peer}
        try:
            if peer.closed:
                raise RpcError(-32004, "provider disconnected", {"kind": "unavailable"})
            if (not isinstance(description, dict) or description.keys() != {"commands"}
                    or not isinstance(description["commands"], dict)):
                raise ValueError("description must contain a commands object")
            for name, spec in description["commands"].items():
                if not isinstance(name, str) or len(name) > MAX_NAME_LEN or not _NAME.fullmatch(name):
                    raise ValueError("invalid provider command name")
                namespace = name.partition(".")[0]
                if name.startswith(RESERVED_PREFIXES) or namespace not in peer.namespaces:
                    raise RpcError(-32003, f"namespace denied for {name}", {"kind": "denied"})
                if name in routes:
                    raise RpcError(-32009, f"{name} already has a provider", {"kind": "conflict"})
                checked = _checked_spec(name, spec)
                old = self._routes.get(name)
                routes[name] = old if old and old.spec == checked else _Route(peer, checked)
            self.validate_registration({name: route.spec for name, route in routes.items()})
        except RpcError:
            self.withdraw(peer)
            raise
        except ValueError as exc:
            self.withdraw(peer)
            raise RpcError(-32602, str(exc)[:_ERROR_CHARS], {"kind": "invalid_description"}) from exc
        self._set_routes(routes)

    def _set_routes(self, routes):
        if routes != self._routes:
            self._routes = routes
            self.changed.set()

    def withdraw(self, peer):
        self._set_routes({name: route for name, route in self._routes.items() if route.peer is not peer})

    def retain_authorized(self, peer):
        """Apply a grant change without interrupting calls queued on still-authorized routes."""
        self._set_routes({name: route for name, route in self._routes.items()
                          if route.peer is not peer or name.partition(".")[0] in peer.namespaces})

    async def invoke(self, name, args, deadline, acknowledged):
        """Bind one acknowledged command to one peer. All deadlines use time.monotonic()."""
        route = self._routes.get(name)
        if route is None:
            return error("unavailable: no live provider")
        peer = route.peer

        def compatible():
            return (self._routes.get(name) is route and not peer.closed
                    and name.partition(".")[0] in peer.namespaces
                    and acknowledged.get(name) == route.spec)

        if not compatible():
            return error("unavailable: no compatible acknowledged provider")
        if not isinstance(args, dict):
            return error("unavailable: provider arguments must be an object")
        now = time.monotonic()
        deadline = min(deadline, now + route.spec.get("timeout_ms", MAX_TIMEOUT_MS) / 1000)
        remaining = deadline - now
        if not remaining > 0:
            return error("unavailable: provider deadline expired")

        params = {"command": name, "args": args}
        attempted = False

        def before_send():
            # A call can wait on the writer while a route is withdrawn, even if
            # the same peer and spec return. Only this route instance may send.
            nonlocal attempted
            if not compatible():
                raise RpcError(-32004, "provider route changed before dispatch")
            remaining_ms = int((deadline - time.monotonic()) * 1000)
            if remaining_ms <= 0:
                raise RpcError(-32004, "provider deadline expired before dispatch")
            params["timeout_ms"] = remaining_ms
            attempted = True

        try:
            async with asyncio.timeout(remaining):
                payload = await peer.call("provider.invoke", params, timeout=remaining,
                                          before_send=before_send)
        except RpcError as exc:
            return _rpc_error(exc, attempted)
        except (OSError, EOFError, WireError, asyncio.CancelledError) as exc:
            # A disconnected broker peer cancels its reply waiters. Propagate
            # cancellation of the caller itself (shutdown or SDK interruption).
            if isinstance(exc, asyncio.CancelledError) and (
                    asyncio.current_task().cancelling() or not peer.closed):
                raise
            if attempted:
                return error("outcome_unknown: no confirmed provider reply")
            return error("unavailable: provider dispatch did not start")

        if not isinstance(payload, dict):
            return error("outcome_unknown: provider returned a non-object result")
        result = {"ok": True, "payload": payload}
        try:
            # Match SDK encode_message's compact ASCII JSON and require strict
            # JSON numbers even when a provider sent an overflowing exponent.
            size = len(json.dumps(result, separators=(",", ":"), ensure_ascii=True, allow_nan=False))
        except (TypeError, ValueError, RecursionError):
            return error("outcome_unknown: provider returned an invalid result")
        if size + _RESULT_ENVELOPE_RESERVE > MAX_CONTROL_MESSAGE_BYTES:
            return error("outcome_unknown: provider result exceeds SDK control budget")
        return result
