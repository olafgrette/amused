"""Broker chat operations and operator ``sdk chat`` CLI.

Broker: ``handle(peer, rid, method, params)`` uses ``peer.session()``,
``await peer.reply(rid, result)``, ``await peer.notify(method, params)``
and ``peer.spawn(coro)``. Private subscription state lives on
``peer._chat_state``. Every operation names its destination explicitly:
``{"session_id": "<side chat>"}`` or ``{"main": true}``. Errors before the
reply are :class:`amused.broker.RpcError`. A subscription that ends after
its reply is an explicit ``chat.terminated`` notification.

CLI NDJSON on stdout: ``{"type":"ack","ack":{...}}`` (the unwrapped raw
acknowledgement), ``{"type":"reply","reply":...,"message_ids":[...]}``,
``{"type":"error","error":...,"detail":...}``. A ``terminated`` error adds
the broker's ``reason``; a ``timeout`` on a side chat the turn created adds
``"gap": true``. ``incomplete`` and ``attribution_conflict`` follow the
rules in DESIGN.md#chat-turns. ``send --stream`` adds, between the ack and
the result, ``{"type":"update","message_id":...,"rev":N,"state":...,
"bound":...}`` with ``text`` on a message's first line and ``append`` while
its text only grows.
"""

from __future__ import annotations

import asyncio
import json
import re
import time

from musegadget.link_client import HttpStreamError, RequestRejected, acknowledgement
from musegadget.muse_turn import MuseTurn, ReplayScope, Reply, REPLY_QUIET_S, transcript_text

from .broker import RpcError
from .wire import WireError

OPERATIONS = frozenset({
    "chat.lookup",
    "chat.send_text",
    "chat.subscribe",
    "chat.unsubscribe",
})

READY = "chat.ready"
EVENT = "chat.event"
TERMINATED = "chat.terminated"

_SESSION_ID_RE = re.compile(r"[A-Za-z0-9-]{1,64}")
_DEVICE_RE = re.compile(r"[A-Za-z0-9-]{1,64}")
_MAX_TEXT_BYTES = 64 * 1024
_CLEANUP_S = 5.0


def _destination(params):
    """Explicit destination: a side-chat ID, or None for the main chat."""
    if not isinstance(params, dict):
        raise RpcError(-32602, "expected an object for params")
    has_main = "main" in params
    has_session = "session_id" in params
    if has_main == has_session:
        raise RpcError(-32602, "name exactly one destination: session_id or main")
    if has_main:
        if params["main"] is not True:
            raise RpcError(-32602, "main must be true")
        return None
    value = params["session_id"]
    if not isinstance(value, str) or not _SESSION_ID_RE.fullmatch(value):
        raise RpcError(-32602, "session_id must be letters, digits and dashes")
    return value


def _text(params):
    value = params.get("text")
    if not isinstance(value, str) or not value.strip():
        raise RpcError(-32602, "text must be a non-empty string")
    if len(value.encode("utf-8")) > _MAX_TEXT_BYTES:
        raise RpcError(-32602, "text is too large")
    return value


def _send_options(params):
    modality = params.get("output_modality", "text")
    if modality not in ("text", "voice"):
        raise RpcError(-32602, "output_modality must be text or voice")
    device = params.get("device")
    if device is not None and (not isinstance(device, str)
                               or not _DEVICE_RE.fullmatch(device)):
        raise RpcError(-32602, "device must be letters, digits and dashes")
    return modality, device


def _is_definitive_4xx(status):
    return isinstance(status, int) and not isinstance(status, bool) and 400 <= status < 500


async def _next_notification(client, timeout):
    """Wait for one notification; ``timeout=None`` means wait indefinitely."""
    return await client.next_notification(timeout=timeout)


def _session(peer):
    # OperatorAPI.session raises RpcError when no session is registered.
    return peer.session()


def _ack_payload(raw):
    """Inner acknowledgement: peel one documented ``result`` nesting."""
    if not isinstance(raw, dict):
        raise ValueError("Muse did not acknowledge the request")
    inner = raw.get("result", raw)
    if not isinstance(inner, dict):
        raise ValueError("Muse did not acknowledge the request")
    return inner


def _checked_ack(result, session_id):
    """Validate the upstream ack against the destination; return it raw."""
    try:
        outer = acknowledgement(result)
    except (RequestRejected, ValueError):
        raise
    inner = _ack_payload(outer)
    message_id = inner.get("message_id")
    if not isinstance(message_id, str) or not message_id:
        raise ValueError("Muse chat acknowledgement omitted the user message ID")
    if session_id is not None:
        if inner.get("session_id") != session_id:
            raise ValueError("Muse chat acknowledgement named another session")
        if inner.get("is_thread") is not True:
            raise ValueError("Muse did not acknowledge the dedicated side chat")
    return inner


def _state(peer):
    state = getattr(peer, "_chat_state", None)
    if not isinstance(state, dict):
        state = {"next_id": 0, "subscriptions": {}}
        peer._chat_state = state
    return state


async def _forward(peer, state, subscription_id, session_id, session):
    subs = state["subscriptions"]
    entry = subs[subscription_id]
    opened = asyncio.Event()
    ready_sent = False
    lock = asyncio.Lock()

    async def notify_ready():
        nonlocal ready_sent
        async with lock:
            if ready_sent:
                return
            ready_sent = True
            entry["ready"] = True
            await peer.notify(READY, {"subscription_id": subscription_id,
                                      "session_id": session_id,
                                      "main": session_id is None})

    async def watch_ready():
        await opened.wait()
        await notify_ready()

    watcher = asyncio.create_task(watch_ready())
    reason = "closed"
    error_kind = None
    error_status = None
    try:
        stream = session.subscribe_chat(session_id, opened=opened)
        async for event in stream:
            await notify_ready()
            await peer.notify(EVENT, {"subscription_id": subscription_id,
                                      "session_id": session_id,
                                      "main": session_id is None,
                                      "event": event})
    except asyncio.CancelledError:
        reason = "cancelled"
        raise
    except BufferError as exc:
        # Upstream HttpStream overflow: the consumer fell behind. End this
        # subscription explicitly; do not tear down the RPC connection.
        reason = "slow_consumer"
        error_kind = type(exc).__name__
    except HttpStreamError as exc:
        # Specific first: HttpStreamError subclasses ConnectionError.
        reason = "error"
        error_kind = type(exc).__name__
        error_status = exc.status
    except (ConnectionError, OSError, ValueError) as exc:
        reason = "error"
        error_kind = type(exc).__name__
    finally:
        watcher.cancel()
        await asyncio.gather(watcher, return_exceptions=True)
        subs.pop(subscription_id, None)
        if not entry.get("suppress_terminated"):
            params = {"subscription_id": subscription_id,
                      "session_id": session_id,
                      "main": session_id is None,
                      "reason": reason, "ready": ready_sent}
            if error_kind is not None:
                params["error_kind"] = error_kind
            if error_status is not None:
                params["status"] = error_status
            await peer.notify(TERMINATED, params)


async def handle(peer, rid, method, params):
    """Dispatch one chat operation; reply exactly once via ``peer.reply``."""
    if method not in OPERATIONS:
        raise RpcError(-32601, "unknown method")
    if not isinstance(params, dict):
        raise RpcError(-32602, "expected an object for params")
    if method == "chat.unsubscribe":
        await _unsubscribe(peer, rid, params)
        return
    session_id = _destination(params)
    session = _session(peer)
    if method == "chat.lookup":
        if session_id is None:
            await peer.reply(rid, {"session_id": None, "main": True, "exists": True})
            return
        try:
            chat = await session.open_side_chat(session_id)
        except HttpStreamError as exc:
            raise RpcError(-32000, "chat request failed",
                           {"kind": "upstream", "status": exc.status}) from None
        except (ConnectionError, TimeoutError) as exc:
            raise RpcError(-32000, "chat is unavailable",
                           {"kind": "unavailable"}) from None
        await peer.reply(rid, {"session_id": chat.session_id, "main": False,
                               "exists": bool(chat.exists)})
        return
    if method == "chat.send_text":
        text = _text(params)
        modality, device = _send_options(params)
        try:
            result = await session.send_chat(text, session_id,
                                             output_modality=modality,
                                             device=device)
        except HttpStreamError as exc:
            # Specific first: HttpStreamError subclasses ConnectionError.
            # A definitive 4xx means Muse refused the send; a 5xx may
            # have processed it, so the outcome is unknown. Never replay.
            if _is_definitive_4xx(exc.status):
                raise RpcError(-32000, "chat request failed",
                               {"kind": "upstream", "status": exc.status}) from None
            raise RpcError(-32000, "chat send outcome unknown",
                           {"kind": "outcome_unknown", "sent": "unknown"}) from None
        except RequestRejected as exc:
            if _is_definitive_4xx(exc.status):
                raise RpcError(-32000, "chat request rejected",
                               {"kind": "rejected", "status": exc.status}) from None
            raise RpcError(-32000, "chat send outcome unknown",
                           {"kind": "outcome_unknown", "sent": "unknown"}) from None
        except (ConnectionError, TimeoutError) as exc:
            raise RpcError(-32000, "chat send outcome unknown",
                           {"kind": "outcome_unknown", "sent": "unknown"}) from None
        try:
            ack = _checked_ack(result, session_id)
        except RequestRejected as exc:
            if _is_definitive_4xx(exc.status):
                raise RpcError(-32000, "chat request rejected",
                               {"kind": "rejected", "status": exc.status}) from None
            raise RpcError(-32000, "chat send outcome unknown",
                           {"kind": "outcome_unknown", "sent": "unknown"}) from None
        except ValueError as exc:
            raise RpcError(-32000, str(exc),
                           {"kind": "outcome_unknown", "sent": "unknown"}) from None
        await peer.reply(rid, ack)
        return
    # chat.subscribe: the server allocates the subscription ID.
    if "subscription_id" in params:
        raise RpcError(-32602, "subscription_id is allocated by the server")
    state = _state(peer)
    state["next_id"] += 1
    subscription_id = f"sub-{state['next_id']}"
    entry = {"session_id": session_id, "ready": False, "task": None,
             "suppress_terminated": False}
    state["subscriptions"][subscription_id] = entry
    try:
        entry["task"] = peer.spawn(
            _forward(peer, state, subscription_id, session_id, session))
    except BaseException:
        state["subscriptions"].pop(subscription_id, None)
        raise
    await peer.reply(rid, {"subscription_id": subscription_id,
                           "session_id": session_id,
                           "main": session_id is None})


async def _unsubscribe(peer, rid, params):
    subscription_id = params.get("subscription_id")
    if not isinstance(subscription_id, str) or not subscription_id:
        raise RpcError(-32602, "subscription_id is required")
    state = _state(peer)
    entry = state["subscriptions"].get(subscription_id)
    if entry is None:
        raise RpcError(-32602, "unknown subscription", {"kind": "not_found"})
    entry["suppress_terminated"] = True
    task = entry.get("task")
    if task is not None and not task.done():
        task.cancel()
        await asyncio.wait_for(asyncio.gather(task, return_exceptions=True),
                               _CLEANUP_S)
    state["subscriptions"].pop(subscription_id, None)
    await peer.reply(rid, {"subscription_id": subscription_id,
                           "session_id": entry.get("session_id"),
                           "main": entry.get("session_id") is None,
                           "unsubscribed": True})


# -- operator CLI -------------------------------------------------------------

def _emit(record):
    print(json.dumps(record), flush=True)


def _destination_params(args):
    if args.main:
        return {"main": True}
    return {"session_id": args.session}


def _matches(params, subscription_id, session_id):
    return (params.get("subscription_id") == subscription_id
            and params.get("session_id") == session_id)


async def _wait_ready(client, subscription_id, session_id, deadline):
    while True:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise TimeoutError("subscription did not become ready in time")
        envelope = await _next_notification(client, remaining)
        if not _matches(envelope.get("params") or {}, subscription_id, session_id):
            continue
        if envelope.get("method") == READY:
            return
        if envelope.get("method") == TERMINATED:
            raise ConnectionError("subscription terminated before it became ready")
        # Events before the send belong to an earlier turn; drop them.


_ROW_EVENTS = ("message.user", "message.assistant")


class _SharedRouter:
    """Route shared-chat events to a turn, mirroring the SDK reader.

    The acknowledged ``message.user`` event opens the answer: parentless
    and self-parent message events and parentless statuses that follow it
    count, until another user's message closes it again. Events naming the
    acknowledged message or an already routed reply as parent always
    count, so a reply under way survives another user's message. Message
    rows and live events use separate ``seq`` domains for duplicate drops.
    Routed replies are tracked here; ``Reply.bound`` stays as MuseTurn
    reports it, so shared delivery is not misclaimed as proven binding.
    """

    def __init__(self, turn, user_ids):
        self.turn = turn
        self.user_ids = set(user_ids)
        self.after_note = False
        self.last_seq = 0
        self.last_row_seq = 0
        self.routed_ids = set()

    def feed(self, event):
        if not isinstance(event, dict) or event.get("type") != "event":
            return []
        seq = event.get("seq")
        if isinstance(seq, int) and not isinstance(seq, bool):
            if event.get("event") in _ROW_EVENTS:
                if seq <= self.last_row_seq:
                    return []
                self.last_row_seq = seq
            else:
                if seq <= self.last_seq:
                    return []
                self.last_seq = seq
        payload = event.get("payload")
        if not isinstance(payload, dict):
            return []
        event_session = payload.get("session_id") or event.get("session_id")
        if event_session and self.turn.session_id and event_session != self.turn.session_id:
            return []
        message_id = payload.get("message_id") or event.get("message_id") or payload.get("id")
        if not isinstance(message_id, str):
            message_id = None
        if event.get("event") == "message.user":
            self.after_note = message_id in self.user_ids
            return []
        parent = payload.get("reply_to_message_id") or payload.get("parent_message_id")
        if not isinstance(parent, str):
            parent = None
        if (self.after_note or parent in self.user_ids
                or message_id in self.turn.replies or parent in self.turn.replies):
            result = self.turn.feed(event)
            if message_id is not None and message_id in self.turn.replies:
                self.routed_ids.add(message_id)
            return result
        return []


def _router(turn, user_ids):
    router = getattr(turn, "_amused_router", None)
    if router is None or router.user_ids != set(user_ids):
        router = _SharedRouter(turn, user_ids)
        turn._amused_router = router
    return router


def _routed_ids(turn, *, owned):
    if owned:
        return {reply.message_id for reply in turn.replies.values()}
    router = getattr(turn, "_amused_router", None)
    if router is not None:
        return set(router.routed_ids)
    return {reply.message_id for reply in turn.replies.values() if reply.bound}


def _feed(turn, event, *, owned, user_ids):
    """Feed one event; shared chats accept only events bound to our send."""
    if owned:
        return turn.feed(event)
    return _router(turn, user_ids).feed(event)


def _bound_text(turn, *, owned, routed_ids=None):
    if routed_ids is None:
        routed_ids = _routed_ids(turn, owned=owned)
    texts = []
    for reply in turn.replies.values():
        if reply.message_id in routed_ids and reply.text.strip():
            texts.append(reply.text.strip())
    return "\n\n".join(texts)


_MESSAGE_EVENTS = ("delta.message_start", "delta.text_append",
                   "delta.message_done", "message.assistant")


def _has_full_text(payload, message_id):
    """Whether this payload replaces a message's text with display-ready full text.

    A draft saved row (``display_text_ready: false``) can hold a partial
    text, so it never proves that a withheld message is whole.
    """
    if payload.get("display_text_ready") is False:
        return False
    transcript = payload.get("transcript")
    return (isinstance(payload.get("display_text"), str) or isinstance(transcript, str)
            or bool(transcript_text(transcript, message_id))
            or isinstance(payload.get("content"), str))


class _Tracker:
    """Gap and attribution state of one turn's messages, around MuseTurn.

    On a side chat the turn created, a message whose first event is not
    its start began before the subscription opened. It stays withheld
    until a full-text replacement. An attributed message whose later event
    names another parent was never this turn's: MuseTurn ignores that
    event, so the tracker reports the conflict.
    """

    def __init__(self, turn, *, owned, user_ids):
        self.turn = turn
        self.owned = owned
        self.user_ids = set(user_ids)
        self.withheld = set()
        self.final = set()
        self.shown = {}

    def feed(self, event):
        """Feed one event; return ``(updates, conflict)``.

        ``updates`` are the update records of messages this event changed.
        ``conflict`` is the ID of a contradicted message, or None.
        """
        name = event.get("event") if isinstance(event, dict) else None
        payload = event.get("payload") if isinstance(event, dict) else None
        if name not in _MESSAGE_EVENTS or not isinstance(payload, dict):
            _feed(self.turn, event, owned=self.owned, user_ids=self.user_ids)
            return [], None
        message_id = payload.get("message_id") or event.get("message_id") or payload.get("id")
        parent = payload.get("reply_to_message_id") or payload.get("parent_message_id")
        session = payload.get("session_id") or event.get("session_id")
        # Match MuseTurn's own filter: an owned chat drops events without its session.
        ours = (session == self.turn.session_id if self.owned
                else not (session and self.turn.session_id and session != self.turn.session_id))
        routed = _routed_ids(self.turn, owned=self.owned)
        if (ours and isinstance(message_id, str) and message_id in routed
                and payload.get("role") != "user" and isinstance(parent, str) and parent
                and parent != message_id and parent not in self.user_ids
                and parent not in self.turn.replies):
            return [self._record(message_id, retracted=True)], message_id
        known = set(self.turn.replies)
        changed = []
        for item in _feed(self.turn, event, owned=self.owned, user_ids=self.user_ids):
            if not isinstance(item, Reply):
                continue
            if self.owned and item.message_id not in known and name != "delta.message_start":
                self.withheld.add(item.message_id)
            if name != "delta.text_append" and _has_full_text(payload, item.message_id):
                self.withheld.discard(item.message_id)
                if name == "message.assistant" and payload.get("display_text_ready") is not False:
                    self.final.add(item.message_id)
            changed.append(item.message_id)
        records = (self._record(mid) for mid in dict.fromkeys(changed))
        return [record for record in records if record is not None], None

    def _record(self, message_id, *, retracted=False):
        """The next update record for a message, or None when nothing shown changed."""
        reply = self.turn.replies.get(message_id)
        if retracted:
            text, state = "", "retracted"
        elif message_id in self.withheld:
            text, state = "", "withheld"
        else:
            text = reply.text
            state = ("final" if message_id in self.final
                     else "done" if reply.done else "streaming")
        bound = self.owned or bool(reply is not None and reply.bound)
        last = self.shown.get(message_id)
        if last is not None and last[1:] == (text, state, bound):
            return None
        rev = 1 if last is None else last[0] + 1
        self.shown[message_id] = (rev, text, state, bound)
        record = {"type": "update", "message_id": message_id, "rev": rev,
                  "state": state, "bound": bound}
        if last is not None and text.startswith(last[1]):
            record["append"] = text[len(last[1]):]
        else:
            record["text"] = text
        return record


def _is_complete(turn, *, owned, now, routed_ids=None):
    if owned:
        return bool(_bound_text(turn, owned=True)) and (
            turn.settled(now) or turn.complete(now))
    if routed_ids is None:
        routed_ids = _routed_ids(turn, owned=False)
    routed = [reply for reply in turn.replies.values()
              if reply.message_id in routed_ids]
    return (bool(routed) and all(reply.done for reply in routed)
            and bool(_bound_text(turn, owned=False, routed_ids=routed_ids))
            and (turn.task_finished or now - turn.last_activity >= REPLY_QUIET_S)
            and not turn.busy)


async def _call_within(client, method, params, deadline):
    remaining = deadline - time.monotonic()
    if remaining <= 0:
        raise TimeoutError("operation exceeded its deadline")
    return await asyncio.wait_for(client.call(method, params), remaining)


_EARLY_EVENTS = 64


async def _send_draining(client, sending, subscription_id, session_id):
    """Read this subscription's notifications while ``sending`` runs.

    The RPC client queues at most 64 notifications, and a full queue closes
    the connection. A busy shared chat can deliver more than that before
    Muse acknowledges the send, which would lose an acknowledgement Muse
    already gave. Hold up to 64 events here instead. Beyond that the caller
    reports a slow consumer after the acknowledgement, as the Rust client does.
    The read and the send are awaited together, so the acknowledgement is
    returned as soon as it arrives.
    Returns ``(raw_ack, early_notifications, overflow)``.
    """
    early, events, overflow, reading = [], 0, False, None
    try:
        # Let the send start before reading. A failure while reading must
        # follow the dispatched request, as it did without this drain.
        await asyncio.sleep(0)
        while not sending.done():
            reading = asyncio.ensure_future(_next_notification(client, None))
            await asyncio.wait({sending, reading}, return_when=asyncio.FIRST_COMPLETED)
            if not reading.done():
                break
            done, reading = reading, None
            # Events taken after the ACK arrived are not early: only those
            # read while the send is pending count toward the limit.
            pending = not sending.done()
            batch, failed = [], False
            try:
                batch.append(done.result())
                # Take everything already queued. One read task per
                # notification needs several loop turns, so a burst would
                # fill the client's 64-slot queue before the ACK is read.
                while True:
                    try:
                        batch.append(await _next_notification(client, 0))
                    except TimeoutError:
                        break
            except (ConnectionError, OSError, EOFError, WireError):
                # With no read timeout, TimeoutError (an OSError) can only be
                # the client's stored frame timeout. The client resolves the
                # in-flight send when its connection fails; that result, ACK
                # or failure, is what the caller knows.
                failed = True
            for envelope in batch:
                if not _matches(envelope.get("params") or {}, subscription_id, session_id):
                    continue
                if envelope.get("method") == EVENT and pending:
                    events += 1
                    if events > _EARLY_EVENTS:
                        overflow = True
                        continue
                early.append(envelope)
            if failed:
                break
        return await sending, early, overflow
    finally:
        # A pending read consumed nothing; cancelling it loses no notification.
        if reading is not None and not reading.done():
            reading.cancel()
            await asyncio.gather(reading, return_exceptions=True)


async def _lookup_run(args, client):
    try:
        result = await client.call("chat.lookup", _destination_params(args))
    except RpcError as exc:
        _emit({"type": "error", "error": "lookup_failed", "detail": str(exc)})
        return 1
    _emit({"type": "lookup", **result})
    return 0


async def _subscribe_run(args, client):
    params = _destination_params(args)
    session_id = params.get("session_id")
    deadline = (time.monotonic() + args.timeout) if args.timeout else None
    try:
        result = await client.call("chat.subscribe", params)
    except RpcError as exc:
        _emit({"type": "error", "error": "subscribe_failed", "detail": str(exc)})
        return 1
    subscription_id = result["subscription_id"]
    _emit({"type": "subscribed", "subscription_id": subscription_id,
           "session_id": session_id, "main": session_id is None})
    try:
        while True:
            if deadline is None:
                envelope = await _next_notification(client, None)
            else:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    _emit({"type": "error", "error": "timeout",
                           "detail": "subscription deadline exceeded"})
                    return 1
                try:
                    envelope = await _next_notification(client, remaining)
                except TimeoutError:
                    _emit({"type": "error", "error": "timeout",
                           "detail": "subscription deadline exceeded"})
                    return 1
            note = envelope.get("params") or {}
            if not _matches(note, subscription_id, session_id):
                continue
            method = envelope.get("method")
            if method == READY:
                _emit({"type": "ready", "subscription_id": subscription_id,
                       "session_id": session_id, "main": session_id is None})
            elif method == EVENT:
                _emit({"type": "event", "subscription_id": subscription_id,
                       "event": note["event"]})
            elif method == TERMINATED:
                reason = note.get("reason")
                _emit({"type": "end", "subscription_id": subscription_id,
                       "reason": reason})
                # Only a clean upstream close is success; an upstream
                # error or a slow-consumer overflow is a failure.
                return 0 if reason == "closed" else 1
    except (asyncio.CancelledError, KeyboardInterrupt):
        return 130
    except (ConnectionError, OSError, EOFError) as exc:
        _emit({"type": "error", "error": "unavailable", "detail": str(exc)})
        return 1
    finally:
        try:
            await asyncio.wait_for(
                client.call("chat.unsubscribe",
                            {"subscription_id": subscription_id}), _CLEANUP_S)
        except (RpcError, ConnectionError, TimeoutError, OSError):
            pass


async def _send_run(args, client):
    """One-shot send; never resends. One deadline covers every phase."""
    dest = _destination_params(args)
    session_id = dest.get("session_id")
    timeout = args.timeout
    deadline = time.monotonic() + timeout
    subscription_id = None
    subscribed = False
    send_attempted = False
    ack_known = False
    sending = None

    def recover_ack():
        """Print an ACK the send task holds but the caller had not reached.

        An interrupt or failure can land after the send returned and before
        the drain handed its result back. The prompt was accepted then.
        """
        nonlocal ack_known
        if (ack_known or sending is None or not sending.done() or sending.cancelled()
                or sending.exception() is not None):
            return
        try:
            payload = _ack_payload(sending.result())
        except ValueError:
            return
        _emit({"type": "ack", "ack": payload})
        ack_known = True

    async def subscribe():
        nonlocal subscription_id, subscribed
        result = await _call_within(client, "chat.subscribe", dest, deadline)
        subscription_id = result["subscription_id"]
        subscribed = True

    async def unsubscribe():
        nonlocal subscribed
        if not subscribed:
            return
        subscribed = False
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            return
        try:
            await asyncio.wait_for(
                client.call("chat.unsubscribe",
                            {"subscription_id": subscription_id}),
                min(_CLEANUP_S, remaining))
        except (RpcError, ConnectionError, TimeoutError, OSError):
            pass

    try:
        if not (args.wait or args.stream):
            send_attempted = True
            raw = await _call_within(client, "chat.send_text", {
                **dest, "text": args.text,
                "output_modality": args.output_modality, "device": args.device}, deadline)
            ack_known = True
            _emit({"type": "ack", "ack": _ack_payload(raw)})
            return 0

        owned = False
        if session_id is not None:
            lookup = await _call_within(client, "chat.lookup", dest, deadline)
            owned = not lookup["exists"]
        turn = (MuseTurn(session_id, owns_chat=True, replay_scope=ReplayScope())
                if owned else MuseTurn(session_id))
        if not owned:
            # Reused/main thread: readiness before the send. A failure here
            # is a subscribe failure, not a lost send: no text was sent.
            try:
                await subscribe()
                await _wait_ready(client, subscription_id, session_id, deadline)
            except (RpcError, ConnectionError, TimeoutError, OSError) as exc:
                _emit({"type": "error", "error": "subscribe_failed",
                       "detail": str(exc) or type(exc).__name__})
                return 1
        send_attempted = True
        send_params = {**dest, "text": args.text,
                       "output_modality": args.output_modality, "device": args.device}
        if owned:
            raw_ack = await _call_within(client, "chat.send_text", send_params, deadline)
            early, overflow = [], False
        else:
            sending = asyncio.ensure_future(
                _call_within(client, "chat.send_text", send_params, deadline))
            raw_ack, early, overflow = await _send_draining(
                client, sending, subscription_id, session_id)
        ack_known = True
        # Print the ack before any later subscription: known acceptance
        # must survive an interrupted subscribe on a first turn.
        _emit({"type": "ack", "ack": _ack_payload(raw_ack)})
        if overflow:
            _emit({"type": "error", "error": "terminated", "reason": "slow_consumer",
                   "detail": "more chat events arrived before the acknowledgement "
                             "than the client holds"})
            return 1
        turn.acknowledge(raw_ack)
        user_ids = set()
        inner = _ack_payload(raw_ack)
        for key in ("message_id", "reply_to_message_id"):
            if isinstance(inner.get(key), str):
                user_ids.add(inner[key])
        if owned:
            try:
                await subscribe()
                await _wait_ready(client, subscription_id, session_id, deadline)
            except (RpcError, ConnectionError, TimeoutError, OSError) as exc:
                _emit({"type": "error", "error": "subscribe_failed",
                       "detail": str(exc) or type(exc).__name__})
                return 1
        tracker = _Tracker(turn, owned=owned, user_ids=user_ids)
        while True:
            now = time.monotonic()
            routed_ids = _routed_ids(turn, owned=owned)
            # Apply every event held before the ACK first: a later held row
            # can still correct text that already looks complete.
            if not early and _is_complete(turn, owned=owned, now=now, routed_ids=routed_ids):
                if tracker.withheld & routed_ids:
                    # Never present the tail of a message as the whole reply.
                    _emit({"type": "error", "error": "incomplete",
                           "detail": "assistant text began before the subscription opened"})
                    return 1
                _emit({"type": "reply",
                       "reply": _bound_text(turn, owned=owned, routed_ids=routed_ids),
                       "message_ids": [reply.message_id for reply in turn.replies.values()
                                       if reply.message_id in routed_ids]})
                return 0
            remaining = deadline - now
            if remaining <= 0:
                record = {"type": "error", "error": "timeout",
                          "detail": "no correlated reply before the deadline"}
                if owned:
                    # The reply may have finished before the subscription opened.
                    record["gap"] = True
                _emit(record)
                return 1
            if early:
                envelope = early.pop(0)
            else:
                # Wake at the quiet-period boundary even without new events.
                quiet_at = turn.last_activity + REPLY_QUIET_S
                wait_s = min(remaining, max(0.05, quiet_at - now)) if turn.replies else remaining
                try:
                    envelope = await _next_notification(client, wait_s)
                except TimeoutError:
                    continue
            note = envelope.get("params") or {}
            if not _matches(note, subscription_id, session_id):
                continue
            method = envelope.get("method")
            if method == TERMINATED:
                _emit({"type": "error", "error": "terminated", "reason": note.get("reason"),
                       "detail": str(note.get("reason") or "subscription terminated")})
                return 1
            if method == EVENT:
                updates, conflict = tracker.feed(note["event"])
                if args.stream:
                    for record in updates:
                        _emit(record)
                if conflict is not None:
                    _emit({"type": "error", "error": "attribution_conflict",
                           "message_id": conflict,
                           "detail": "a later event linked the reply to another message"})
                    return 1
    except asyncio.CancelledError:
        recover_ack()
        if send_attempted and not ack_known:
            _emit({"type": "error", "error": "outcome_unknown",
                   "detail": "send acknowledgement was lost; the send was not repeated"})
        else:
            _emit({"type": "error", "error": "interrupted",
                   "detail": "interrupted; the send was not repeated"})
        return 130
    except KeyboardInterrupt:
        recover_ack()
        if send_attempted and not ack_known:
            _emit({"type": "error", "error": "outcome_unknown",
                   "detail": "send acknowledgement was lost; the send was not repeated"})
        else:
            _emit({"type": "error", "error": "interrupted",
                   "detail": "interrupted; the send was not repeated"})
        return 130
    except TimeoutError:
        recover_ack()
        if send_attempted and not ack_known:
            _emit({"type": "error", "error": "outcome_unknown",
                   "detail": "send acknowledgement was lost; the send was not repeated"})
        else:
            _emit({"type": "error", "error": "timeout",
                   "detail": "operation exceeded its deadline"})
        return 1
    except (ConnectionError, OSError, EOFError) as exc:
        # EOFError: the broker closed the control socket cleanly.
        recover_ack()
        if send_attempted and not ack_known:
            _emit({"type": "error", "error": "outcome_unknown",
                   "detail": "send acknowledgement was lost; the send was not repeated"})
        else:
            _emit({"type": "error", "error": "unavailable", "detail": str(exc)})
        return 1
    except RpcError as exc:
        kind = (exc.data or {}).get("kind") if isinstance(exc.data, dict) else None
        # outcome_unknown only once the mutating send was attempted: a lost
        # lookup or pre-send subscribe never sent the text.
        if send_attempted and not ack_known and (
                kind == "outcome_unknown" or kind in (None, "unavailable")):
            _emit({"type": "error", "error": "outcome_unknown",
                   "detail": "send acknowledgement was lost; the send was not repeated"})
        else:
            _emit({"type": "error", "error": "rpc_error", "detail": str(exc)})
        return 1
    except WireError as exc:
        # A full local notification queue (a stalled stdout reader) or a bad
        # frame closes the broker connection. It is not an invalid ACK.
        recover_ack()
        if send_attempted and not ack_known:
            _emit({"type": "error", "error": "outcome_unknown",
                   "detail": "send acknowledgement was lost; the send was not repeated"})
        else:
            _emit({"type": "error", "error": "unavailable", "detail": str(exc)})
        return 1
    except ValueError as exc:
        _emit({"type": "error", "error": "invalid_ack", "detail": str(exc)})
        return 1
    finally:
        if sending is not None and not sending.done():
            # The outcome is already reported as unknown; never leave the
            # request running past this operation.
            sending.cancel()
        if sending is not None:
            await asyncio.gather(sending, return_exceptions=True)
        await unsubscribe()


def _add_destination(parser):
    group = parser.add_mutually_exclusive_group(required=True)
    group.add_argument("--session", help="Side-chat session ID")
    group.add_argument("--main", action="store_true", help="The main chat")


def add_parsers(sdk_subparsers):
    """Add ``sdk chat`` commands; each parser sets ``sdk_run``."""
    chat_parser = sdk_subparsers.add_parser("chat", help="Chat with Muse")
    commands = chat_parser.add_subparsers(dest="chat_command", required=True)

    lookup = commands.add_parser("lookup", help="Check whether a chat exists")
    _add_destination(lookup)
    lookup.set_defaults(sdk_run=_lookup_run)

    subscribe = commands.add_parser("subscribe", help="Follow a chat")
    _add_destination(subscribe)
    subscribe.add_argument("--timeout", type=float, default=None,
                           help="Optional deadline in seconds")
    subscribe.set_defaults(sdk_run=_subscribe_run)

    send = commands.add_parser("send", help="Send text to a chat")
    _add_destination(send)
    send.add_argument("--text", required=True, help="Text to send")
    send.add_argument("--wait", action="store_true",
                      help="Wait for the correlated reply")
    send.add_argument("--stream", action="store_true",
                      help="Print correlated reply updates while waiting (implies --wait)")
    send.add_argument("--timeout", type=float, default=60,
                      help="Whole-operation deadline in seconds (default 60)")
    send.add_argument("--output-modality", choices=("text", "voice"),
                      default="text", help="Reply modality (default text)")
    send.add_argument("--device", default=None,
                      help="Requesting device hint, e.g. mcu-wearable")
    send.set_defaults(sdk_run=_send_run)
    return chat_parser


__all__ = ["OPERATIONS", "READY", "EVENT", "TERMINATED",
           "add_parsers", "handle"]
