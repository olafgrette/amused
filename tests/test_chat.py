import argparse
import asyncio
import io
import inspect
import json
import os
import sys
import tempfile
import time
import unittest
import unittest.mock
import uuid
from contextlib import redirect_stdout
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent / "acceptance"))

from musegadget.link_client import HttpStreamError, SideChat

from amused import chat
from amused.broker import RpcError
from amused.wire import WireError
import p3_turn

_DEFAULT_TIMEOUT = object()


def ack_for(session_id):
    if session_id is None:
        return {"message_id": "U1", "session_id": "MAIN-1", "is_thread": False}
    return {"message_id": "U1", "session_id": session_id, "is_thread": True}


def reply_event(text="done", mid="A1", parent="U1", session="S1"):
    return {"type": "event", "event": "message.assistant", "session_id": session,
            "payload": {"session_id": session, "message_id": mid,
                        "reply_to_message_id": parent, "display_text": text}}


def done_event(session="S1"):
    return {"type": "event", "event": "task.status", "session_id": session,
            "payload": {"session_id": session, "status": "completed",
                        "reply_to_message_id": "U1"}}


class FakeSession:
    """Production LinkSession surface used by chat.handle."""

    def __init__(self, exists=True, events=(), ack=None, send_error=None,
                 raw_result=None, subscribe_error=None):
        self._exists = exists
        self._events = list(events)
        self._ack = ack
        self._send_error = send_error
        self._raw_result = raw_result
        self._subscribe_error = subscribe_error
        self.sent = []
        self.subscribed = []

    async def open_side_chat(self, session_id):
        return SideChat(session_id, self._exists)

    async def send_chat(self, text, session_id=None, *, output_modality="text", device=None):
        self.sent.append({"text": text, "session_id": session_id,
                          "output_modality": output_modality, "device": device})
        if self._send_error is not None:
            raise self._send_error
        if self._raw_result is not None:
            return self._raw_result
        ack = self._ack if self._ack is not None else ack_for(session_id)
        return {"ok": True, "status": 200, "response": {"result": ack}}

    async def subscribe_chat(self, session_id=None, opened=None):
        self.subscribed.append(session_id)
        if opened is not None:
            opened.set()
        if self._subscribe_error is not None:
            raise self._subscribe_error
        for event in self._events:
            yield event


class BlockingSession(FakeSession):
    async def subscribe_chat(self, session_id=None, opened=None):
        self.subscribed.append(session_id)
        if opened is not None:
            opened.set()
        await asyncio.Event().wait()
        yield  # pragma: no cover


class FakePeer:
    """Production Peer surface: session/reply/notify/spawn."""

    def __init__(self, session):
        self._session = session
        self.replies = {}
        self.notifications = []
        self.tasks = []

    def session(self):
        if self._session is None:
            raise RpcError(-32004, "gadget is not registered", {"kind": "unavailable"})
        return self._session

    async def reply(self, rid, result, fd=None):
        self.replies[rid] = result

    async def notify(self, method, params):
        self.notifications.append((method, params))

    def spawn(self, coro):
        task = asyncio.create_task(coro)
        self.tasks.append(task)
        return task


class BrokerTests(unittest.IsolatedAsyncioTestCase):
    async def test_lookup_named_and_main(self):
        peer = FakePeer(FakeSession(exists=True))
        await chat.handle(peer, "p1", "chat.lookup", {"session_id": "S1"})
        self.assertEqual(peer.replies["p1"],
                         {"session_id": "S1", "main": False, "exists": True})
        await chat.handle(peer, "p2", "chat.lookup", {"main": True})
        self.assertEqual(peer.replies["p2"],
                         {"session_id": None, "main": True, "exists": True})

    async def test_send_nested_ack_and_options(self):
        session = FakeSession()
        peer = FakePeer(session)
        await chat.handle(peer, "p1", "chat.send_text",
                          {"session_id": "S1", "text": "hi",
                           "output_modality": "voice", "device": "mcu-wearable"})
        self.assertEqual(peer.replies["p1"], ack_for("S1"))
        self.assertEqual(session.sent[0]["output_modality"], "voice")
        self.assertEqual(session.sent[0]["device"], "mcu-wearable")
        await chat.handle(peer, "p2", "chat.send_text", {"main": True, "text": "hi"})
        self.assertEqual(peer.replies["p2"], ack_for(None))

    async def test_send_ack_checked_against_destination(self):
        for ack in ({"message_id": "U1", "session_id": "OTHER", "is_thread": True},
                    {"message_id": "U1", "session_id": "S1", "is_thread": False},
                    {"session_id": "S1", "is_thread": True}):
            peer = FakePeer(FakeSession(ack=ack))
            with self.subTest(ack=ack), self.assertRaises(RpcError):
                await chat.handle(peer, "p1", "chat.send_text",
                                  {"session_id": "S1", "text": "hi"})
            self.assertNotIn("p1", peer.replies)

    async def test_send_lost_ack_is_outcome_unknown(self):
        peer = FakePeer(FakeSession(send_error=ConnectionError("lost")))
        with self.assertRaises(RpcError) as caught:
            await chat.handle(peer, "p1", "chat.send_text",
                              {"session_id": "S1", "text": "hi"})
        self.assertEqual(caught.exception.data["kind"], "outcome_unknown")

    async def test_send_http_4xx_is_definitive_not_outcome_unknown(self):
        # HttpStreamError subclasses ConnectionError: specific catch first.
        for status in (400, 403, 404):
            peer = FakePeer(FakeSession(
                send_error=HttpStreamError(status, "/chat/stream")))
            with self.subTest(status=status), self.assertRaises(RpcError) as caught:
                await chat.handle(peer, "p1", "chat.send_text",
                                  {"session_id": "S1", "text": "hi"})
            self.assertEqual(caught.exception.data,
                             {"kind": "upstream", "status": status})

    async def test_send_http_5xx_is_outcome_unknown(self):
        for status in (500, 503):
            peer = FakePeer(FakeSession(
                send_error=HttpStreamError(status, "/chat/stream")))
            with self.subTest(status=status), self.assertRaises(RpcError) as caught:
                await chat.handle(peer, "p1", "chat.send_text",
                                  {"session_id": "S1", "text": "hi"})
            self.assertEqual(caught.exception.data["kind"], "outcome_unknown")

    async def test_send_rejected_ack_4xx_vs_5xx(self):
        for status, kind in ((403, "rejected"), (503, "outcome_unknown"),
                             (None, "outcome_unknown")):
            raw = {"ok": False, "status": status, "response": None}
            peer = FakePeer(FakeSession(raw_result=raw))
            with self.subTest(status=status), self.assertRaises(RpcError) as caught:
                await chat.handle(peer, "p1", "chat.send_text",
                                  {"session_id": "S1", "text": "hi"})
            self.assertEqual(caught.exception.data["kind"], kind)
            if kind == "rejected":
                self.assertEqual(caught.exception.data["status"], 403)

    async def test_destination_and_id_checks_are_strict(self):
        peer = FakePeer(FakeSession())
        bad = [
            ("chat.lookup", {}),
            ("chat.lookup", {"session_id": None}),
            ("chat.lookup", {"session_id": "S1", "main": True}),
            ("chat.lookup", {"main": False}),
            ("chat.send_text", {"session_id": "S1"}),
            ("chat.send_text", {"session_id": "S1", "text": "x", "output_modality": "smell"}),
            ("chat.subscribe", {"session_id": "S1", "subscription_id": "mine"}),
            ("chat.unsubscribe", {}),
            ("chat.unsubscribe", {"subscription_id": "nope"}),
            ("chat.unsubscribe", {"session_id": "S1"}),
        ]
        for method, params in bad:
            with self.subTest(method=method, params=params):
                with self.assertRaises(RpcError):
                    await chat.handle(peer, "p9", method, params)
        self.assertEqual(peer.replies, {})

    async def test_subscribe_ready_event_end_and_unsubscribe(self):
        session = FakeSession(events=[reply_event()])
        peer = FakePeer(session)
        await chat.handle(peer, "p1", "chat.subscribe", {"session_id": "S1"})
        self.assertEqual(peer.replies["p1"]["subscription_id"], "sub-1")
        await asyncio.gather(*peer.tasks, return_exceptions=True)
        methods = [m for m, _ in peer.notifications]
        self.assertEqual(methods, [chat.READY, chat.EVENT, chat.TERMINATED])
        self.assertEqual(peer.notifications[-1][1]["reason"], "closed")

        peer2 = FakePeer(BlockingSession())
        await chat.handle(peer2, "p1", "chat.subscribe", {"main": True})
        sub2 = peer2.replies["p1"]["subscription_id"]
        self.assertIsNone(peer2.replies["p1"]["session_id"])
        await asyncio.sleep(0.05)
        self.assertEqual([m for m, _ in peer2.notifications], [chat.READY])
        await chat.handle(peer2, "p2", "chat.unsubscribe", {"subscription_id": sub2})
        self.assertTrue(peer2.replies["p2"]["unsubscribed"])
        self.assertEqual([m for m, _ in peer2.notifications], [chat.READY])

    async def test_subscribe_buffer_error_is_slow_consumer_not_closed(self):
        peer = FakePeer(FakeSession(
            subscribe_error=BufferError("Muse response consumer fell behind")))
        await chat.handle(peer, "p1", "chat.subscribe", {"session_id": "S1"})
        # The forwarding task ends normally: it must not tear down the RPC.
        await asyncio.gather(*peer.tasks)
        methods = [m for m, _ in peer.notifications]
        self.assertEqual(methods, [chat.TERMINATED])
        params = peer.notifications[-1][1]
        self.assertEqual(params["reason"], "slow_consumer")
        self.assertEqual(params["error_kind"], "BufferError")

    async def test_subscribe_http_error_is_error_with_status(self):
        peer = FakePeer(FakeSession(
            subscribe_error=HttpStreamError(503, "/chat/subscribe")))
        await chat.handle(peer, "p1", "chat.subscribe", {"session_id": "S1"})
        await asyncio.gather(*peer.tasks)
        params = peer.notifications[-1][1]
        self.assertEqual(params["reason"], "error")
        self.assertEqual(params["error_kind"], "HttpStreamError")
        self.assertEqual(params["status"], 503)


class FakeClient:
    """Production RpcClient surface: awaited call/next_notification."""

    def __init__(self, exists=True, notifications=(), *, send_error=None,
                 subscribe_error=None):
        self.exists = exists
        self.notifications = list(notifications)
        self.send_error = send_error
        self.subscribe_error = subscribe_error
        self.calls = []

    async def call(self, method, params):
        self.calls.append((method, dict(params)))
        if method == "chat.lookup":
            return {"session_id": params.get("session_id"),
                    "main": "main" in params, "exists": self.exists}
        if method == "chat.send_text":
            if self.send_error is not None:
                raise self.send_error
            session_id = params.get("session_id")
            return {"result": ack_for(session_id)}
        if method == "chat.subscribe":
            if self.subscribe_error is not None:
                raise self.subscribe_error
            return {"subscription_id": "sub-1",
                    "session_id": params.get("session_id"),
                    "main": "main" in params}
        if method == "chat.unsubscribe":
            return {"subscription_id": params["subscription_id"], "unsubscribed": True}
        raise AssertionError(method)

    async def next_notification(self, timeout=_DEFAULT_TIMEOUT):
        if self.notifications:
            return self.notifications.pop(0)
        effective = 60 if timeout is _DEFAULT_TIMEOUT else timeout
        async with asyncio.timeout(effective):
            await asyncio.sleep(3600)

    def count(self, method):
        return sum(1 for name, _ in self.calls if name == method)

    def params(self, method):
        return [p for name, p in self.calls if name == method]


class SlowAckClient(FakeClient):
    """Muse acknowledges only after every queued notification was read."""

    async def call(self, method, params):
        if method == "chat.send_text":
            while self.notifications:
                await asyncio.sleep(0)
        return await super().call(method, params)


class ClosingClient(FakeClient):
    """The broker closes the socket while the send is in flight."""

    def __init__(self, *args, ack_first, **kwargs):
        super().__init__(*args, **kwargs)
        self.ack_first = ack_first
        self.closed = asyncio.Event()

    async def call(self, method, params):
        if method == "chat.send_text":
            await self.closed.wait()
            if not self.ack_first:
                self.calls.append((method, dict(params)))
                raise EOFError("control socket closed")
        return await super().call(method, params)

    async def next_notification(self, timeout=_DEFAULT_TIMEOUT):
        if self.notifications:
            return self.notifications.pop(0)
        self.closed.set()
        raise EOFError("control socket closed")


class StalledFrameClient(FakeClient):
    """A stalled frame leaves a stored timeout that re-raises without yielding."""

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.raised = 0

    async def call(self, method, params):
        if method == "chat.send_text":
            self.calls.append((method, dict(params)))
            await asyncio.sleep(0.2)
            raise RpcError(-32000, "control frame timed out",
                           {"kind": "outcome_unknown", "sent": "unknown"})
        return await super().call(method, params)

    async def next_notification(self, timeout=_DEFAULT_TIMEOUT):
        if self.notifications:
            return self.notifications.pop(0)
        self.raised += 1
        if self.raised > 1000:
            raise AssertionError("the drain spun without yielding to the send")
        raise TimeoutError("partial frame timed out")


class SlowSendClient(FakeClient):
    """Muse acknowledges 20 ms after the send; no events follow."""

    async def call(self, method, params):
        if method == "chat.send_text":
            await asyncio.sleep(0.02)
        return await super().call(method, params)


class BusyMainClient(FakeClient):
    """After the queued notifications, another session's status every 3 ms."""

    async def next_notification(self, timeout=_DEFAULT_TIMEOUT):
        if self.notifications:
            return self.notifications.pop(0)
        await asyncio.sleep(0.003)
        return event(sdk_event("agent.status", session="SIDE", activity_code="working"),
                     session=None)


class EofClient(FakeClient):
    """The broker closes the control socket after the queued notifications."""

    async def next_notification(self, timeout=_DEFAULT_TIMEOUT):
        if self.notifications:
            return self.notifications.pop(0)
        raise EOFError("control socket closed")


class BurstClient(FakeClient):
    """Models RpcClient: its reader queues one notification per loop turn in
    64 slots and closes the connection, failing the in-flight send, when
    they are full. Frames after the ACK are decoded once the send resolved."""

    def __init__(self, burst, after=(), **kwargs):
        super().__init__(**kwargs)
        self.burst = list(burst)
        self.after = list(after)
        self.queue = []
        self.failure = None
        self.changed = asyncio.Event()

    def _put(self, notes):
        self.queue.extend(notes)
        self.changed.set()

    async def call(self, method, params):
        if method != "chat.send_text":
            return await super().call(method, params)
        self.calls.append((method, dict(params)))
        for note in self.burst:
            if len(self.queue) >= 64:
                self.failure = WireError("notification queue full")
                self.changed.set()
                raise RpcError(-32000, "lost", {"kind": "outcome_unknown"})
            self._put([note])
            await asyncio.sleep(0)
        # The ACK arrives while the CLI waits. The reader resolves it, then
        # decodes the frames behind it.
        await asyncio.sleep(0.01)
        asyncio.get_running_loop().call_soon(self._put, self.after)
        return {"result": ack_for(params.get("session_id"))}

    async def next_notification(self, timeout=_DEFAULT_TIMEOUT):
        if self.notifications:
            return self.notifications.pop(0)
        effective = 60 if timeout is _DEFAULT_TIMEOUT else timeout
        async with asyncio.timeout(effective):
            while not self.queue:
                if self.failure is not None:
                    raise self.failure
                self.changed.clear()
                await self.changed.wait()
            return self.queue.pop(0)


def env(method, session="S1", sub="sub-1", **extra):
    params = {"subscription_id": sub, "session_id": session,
              "main": session is None}
    params.update(extra)
    return {"jsonrpc": "2.0", "method": method, "params": params}


def ready(session="S1"):
    return env(chat.READY, session)


def event(value, session="S1", sub="sub-1"):
    return env(chat.EVENT, session, sub, event=value)


def sdk_event(name, mid=None, *, parent=None, session="MAIN-1", seq=None, **payload):
    data = {"session_id": session, **payload}
    if mid is not None:
        data["message_id"] = mid
    if parent is not None:
        data["parent_message_id"] = parent
    result = {"type": "event", "event": name, "session_id": session, "payload": data}
    if seq is not None:
        result["seq"] = seq
    return result


def user_note(mid="U1", session="MAIN-1", seq=None):
    return sdk_event("message.user", mid, session=session, seq=seq,
                     role="user", text="hi")


def parse_args(argv):
    parser = argparse.ArgumentParser(prog="amused")
    top = parser.add_subparsers(dest="command", required=True)
    sdk = top.add_parser("sdk")
    chat.add_parsers(sdk.add_subparsers(dest="sdk_command", required=True))
    return parser.parse_args(argv)


def send_args(*extra):
    return parse_args(["sdk", "chat", "send", *extra])


class CliTests(unittest.IsolatedAsyncioTestCase):
    async def run_cli(self, client, args):
        out = io.StringIO()
        with redirect_stdout(out):
            code = await args.sdk_run(args, client)
        return code, [json.loads(x) for x in out.getvalue().splitlines() if x.strip()]

    async def test_named_lookup_and_main_lookup(self):
        client = FakeClient(exists=False)
        code, lines = await self.run_cli(client, parse_args(
            ["sdk", "chat", "lookup", "--session", "S1"]))
        self.assertEqual((code, lines[0]["exists"]), (0, False))
        code, lines = await self.run_cli(client, parse_args(
            ["sdk", "chat", "lookup", "--main"]))
        self.assertEqual((code, lines[0]["main"]), (0, True))

    async def test_subscribe_command_ready_event_end(self):
        client = FakeClient(notifications=[
            ready(), event(reply_event()), env(chat.TERMINATED, reason="closed")])
        code, lines = await self.run_cli(client, parse_args(
            ["sdk", "chat", "subscribe", "--session", "S1"]))
        self.assertEqual(code, 0)
        self.assertEqual([line["type"] for line in lines],
                         ["subscribed", "ready", "event", "end"])

    async def test_subscribe_terminated_error_and_slow_consumer_exit_nonzero(self):
        for reason in ("error", "slow_consumer"):
            client = FakeClient(notifications=[
                ready(), env(chat.TERMINATED, reason=reason)])
            code, lines = await self.run_cli(client, parse_args(
                ["sdk", "chat", "subscribe", "--session", "S1"]))
            with self.subTest(reason=reason):
                self.assertEqual(code, 1)
                self.assertEqual(lines[-1], {"type": "end", "subscription_id": "sub-1",
                                             "reason": reason})

    async def test_subscribe_without_timeout_waits_indefinitely(self):
        client = FakeClient(notifications=[
            ready(), env(chat.TERMINATED, reason="closed")])
        seen = []
        original = client.next_notification

        async def recording(timeout=_DEFAULT_TIMEOUT):
            seen.append(timeout)
            return await original(timeout=timeout)
        client.next_notification = recording
        code, _ = await self.run_cli(client, parse_args(
            ["sdk", "chat", "subscribe", "--session", "S1"]))
        self.assertEqual(code, 0)
        self.assertTrue(seen)
        self.assertTrue(all(value is None for value in seen))

    async def test_subscribe_with_timeout_uses_finite_wait(self):
        client = FakeClient(notifications=[env(chat.TERMINATED, reason="closed")])
        seen = []
        original = client.next_notification

        async def recording(timeout=_DEFAULT_TIMEOUT):
            seen.append(timeout)
            return await original(timeout=timeout)
        client.next_notification = recording
        code, _ = await self.run_cli(client, parse_args(
            ["sdk", "chat", "subscribe", "--session", "S1", "--timeout", "5"]))
        self.assertEqual(code, 0)
        self.assertTrue(seen and all(isinstance(v, float) and v > 0 for v in seen))

    async def test_existing_send_subscribes_first_and_forwards_options(self):
        client = FakeClient(True, [ready(), event(reply_event()),
                                   event(done_event())])
        args = send_args("--session", "S1", "--text", "hi", "--wait",
                         "--timeout", "5", "--output-modality", "voice",
                         "--device", "mcu-wearable")
        code, lines = await self.run_cli(client, args)
        self.assertEqual(code, 0)
        self.assertEqual([name for name, _ in client.calls[:3]],
                         ["chat.lookup", "chat.subscribe", "chat.send_text"])
        self.assertEqual(lines[0], {"type": "ack", "ack": ack_for("S1")})
        self.assertEqual(lines[1]["reply"], "done")
        sent = client.params("chat.send_text")[0]
        self.assertEqual((sent["output_modality"], sent["device"]),
                         ("voice", "mcu-wearable"))

    async def test_fresh_ack_printed_before_subscribe_failure(self):
        client = FakeClient(False, [], subscribe_error=RpcError(-32000, "no stream"))
        code, lines = await self.run_cli(client, send_args(
            "--session", "S1", "--text", "hi", "--wait", "--timeout", "5"))
        self.assertEqual(code, 1)
        self.assertEqual(lines[0], {"type": "ack", "ack": ack_for("S1")})
        self.assertEqual(lines[1]["error"], "subscribe_failed")
        self.assertEqual(client.count("chat.send_text"), 1)
        order = [name for name, _ in client.calls]
        self.assertLess(order.index("chat.send_text"), order.index("chat.subscribe"))

    async def test_main_wait_is_strictly_correlated(self):
        stale = event(reply_event(text="stale", mid="OLD", parent="OTHER",
                                  session="MAIN-1"), session=None)
        wrong_sub = event(reply_event(text="wrong", session="MAIN-1"),
                          session=None, sub="sub-9")
        fresh = event(reply_event(text="fresh", session="MAIN-1"), session=None)
        client = FakeClient(notifications=[
            ready(session=None), stale, wrong_sub, fresh,
            event(done_event(session="MAIN-1"), session=None)])
        code, lines = await self.run_cli(client, send_args(
            "--main", "--text", "hi", "--wait", "--timeout", "5"))
        self.assertEqual(code, 0)
        self.assertEqual(lines[0]["ack"], ack_for(None))
        self.assertEqual(lines[1]["reply"], "fresh")
        self.assertNotIn("chat.lookup", [name for name, _ in client.calls])

    async def test_shared_parentless_answer_after_user_anchor(self):
        # SDK ANSWER shape: parentless start/done, self-parent deltas and
        # parentless statuses after the acknowledged message.user anchor.
        answer = [
            user_note(),
            sdk_event("agent.status", activity_code="thinking"),
            sdk_event("delta.message_start", "A1"),
            sdk_event("delta.text_append", "A1", parent="A1", text="Four"),
            sdk_event("delta.text_append", "A1", parent="A1", text="."),
            sdk_event("delta.message_done", "A1", display_text="Four."),
            sdk_event("task.status", status="completed"),
            sdk_event("agent.status", activity_code="idle"),
        ]
        client = FakeClient(notifications=[
            ready(session=None), *[event(item, session=None) for item in answer]])
        code, lines = await self.run_cli(client, send_args(
            "--main", "--text", "hi", "--wait", "--timeout", "5"))
        self.assertEqual(code, 0)
        self.assertEqual(lines[1]["reply"], "Four.")
        self.assertEqual(lines[1]["message_ids"], ["A1"])

    async def test_shared_seq_domains_and_duplicate_delta(self):
        rows = [
            sdk_event("task.status", seq=100, status="running"),
            user_note(seq=90),
            sdk_event("delta.message_start", "A1", seq=101),
            sdk_event("delta.text_append", "A1", parent="A1", seq=102, text="Four."),
            sdk_event("delta.text_append", "A1", parent="A1", seq=102, text="Four."),
            sdk_event("delta.message_done", "A1", seq=103),
            sdk_event("task.status", seq=104, status="completed"),
        ]
        client = FakeClient(notifications=[
            ready(session=None), *[event(item, session=None) for item in rows]])
        code, lines = await self.run_cli(client, send_args(
            "--main", "--text", "hi", "--wait", "--timeout", "5"))
        self.assertEqual(code, 0)
        self.assertEqual(lines[1]["reply"], "Four.")

    def test_shared_status_busy_blocks_quiet_completion_and_anchor_closes(self):
        from musegadget.muse_turn import MuseTurn
        turn = MuseTurn(None)
        turn.acknowledge({"message_id": "U1", "session_id": "MAIN-1"})
        user_ids = {"U1"}
        chat._feed(turn, user_note(), owned=False, user_ids=user_ids)
        chat._feed(turn, sdk_event("agent.status", activity_code="working"),
                   owned=False, user_ids=user_ids)
        chat._feed(turn, sdk_event("delta.message_start", "A1"),
                   owned=False, user_ids=user_ids)
        chat._feed(turn, sdk_event("delta.message_done", "A1", display_text="Interim."),
                   owned=False, user_ids=user_ids)
        # Quiet alone must not return the interim text while Muse is busy.
        self.assertFalse(chat._is_complete(
            turn, owned=False, now=time.monotonic() + 100))
        # Another user closes the anchor; a reply already under way survives,
        # a parentless answer for the other user does not.
        chat._feed(turn, user_note("app-1"), owned=False, user_ids=user_ids)
        chat._feed(turn, sdk_event("delta.message_done", "app-answer",
                                   display_text="For the app"),
                   owned=False, user_ids=user_ids)
        self.assertNotIn("app-answer", turn.replies)
        chat._feed(turn, sdk_event("task.status", parent="U1", status="completed"),
                   owned=False, user_ids=user_ids)
        self.assertTrue(chat._is_complete(
            turn, owned=False, now=time.monotonic() + 100))

    def test_shared_replayed_user_note_does_not_reopen_anchor(self):
        from musegadget.muse_turn import MuseTurn
        turn = MuseTurn(None)
        turn.acknowledge({"message_id": "U1", "session_id": "MAIN-1"})
        user_ids = {"U1"}
        own = user_note(seq=90)
        chat._feed(turn, own, owned=False, user_ids=user_ids)
        chat._feed(turn, sdk_event("agent.status", seq=100, activity_code="thinking"),
                   owned=False, user_ids=user_ids)
        chat._feed(turn, user_note("app-1", seq=91), owned=False, user_ids=user_ids)
        chat._feed(turn, own, owned=False, user_ids=user_ids)  # replay: row seq
        chat._feed(turn, sdk_event("message.assistant", "app-answer", seq=101,
                                   display_text="For the app"),
                   owned=False, user_ids=user_ids)
        self.assertEqual(dict(turn.replies), {})

    async def test_pre_send_subscribe_failure_is_not_outcome_unknown(self):
        client = FakeClient(True, [], subscribe_error=RpcError(
            -32000, "lost subscribe", {"kind": "outcome_unknown"}))
        code, lines = await self.run_cli(client, send_args(
            "--session", "S1", "--text", "hi", "--wait", "--timeout", "5"))
        self.assertEqual(code, 1)
        self.assertEqual(lines[-1]["error"], "subscribe_failed")
        self.assertEqual(client.count("chat.send_text"), 0)

    async def test_cli_upstream_4xx_send_is_not_outcome_unknown(self):
        client = FakeClient(True, [ready()], send_error=RpcError(
            -32000, "chat request failed", {"kind": "upstream", "status": 400}))
        code, lines = await self.run_cli(client, send_args(
            "--session", "S1", "--text", "hi", "--wait", "--timeout", "5"))
        self.assertEqual(code, 1)
        self.assertEqual(lines[-1]["error"], "rpc_error")
        self.assertEqual(client.count("chat.send_text"), 1)

    async def test_quiet_turn_settles_without_terminal_event(self):
        client = FakeClient(True, [ready(), event(reply_event(text="quiet"))])
        started = time.monotonic()
        code, lines = await self.run_cli(client, send_args(
            "--session", "S1", "--text", "hi", "--wait", "--timeout", "10"))
        self.assertEqual(code, 0)
        self.assertEqual(lines[1]["reply"], "quiet")
        self.assertLess(time.monotonic() - started, 8)

    async def test_lost_send_ack_is_outcome_unknown_and_not_retried(self):
        client = FakeClient(True, [ready()], send_error=TimeoutError("lost"))
        code, lines = await self.run_cli(client, send_args(
            "--session", "S1", "--text", "hi", "--wait", "--timeout", "5"))
        self.assertEqual(code, 1)
        self.assertEqual(lines[-1]["error"], "outcome_unknown")
        self.assertEqual(client.count("chat.send_text"), 1)

    async def test_timeout_and_interruption_never_resend(self):
        client = FakeClient(True, [ready()])
        code, lines = await self.run_cli(client, send_args(
            "--session", "S1", "--text", "hi", "--wait", "--timeout", "0.3"))
        self.assertEqual((code, client.count("chat.send_text")), (1, 1))
        self.assertEqual(lines[-1]["error"], "timeout")

        client = FakeClient(True, [ready()])
        original = client.next_notification
        calls = {"n": 0}

        async def flaky(timeout=None):
            calls["n"] += 1
            if calls["n"] == 1:
                return ready()
            raise KeyboardInterrupt
        client.next_notification = flaky
        code, lines = await self.run_cli(client, send_args(
            "--session", "S1", "--text", "hi", "--wait", "--timeout", "5"))
        self.assertEqual((code, client.count("chat.send_text")), (130, 1))

    async def test_fresh_gap_tail_is_incomplete_not_a_reply(self):
        # The start and first fragment arrived before the subscription opened.
        tail = [sdk_event("delta.text_append", "A1", parent="A1", session="S1", text=" sky."),
                sdk_event("delta.message_done", "A1", session="S1"),
                done_event()]
        client = FakeClient(False, [ready(), *[event(item) for item in tail]])
        code, lines = await self.run_cli(client, send_args(
            "--session", "S1", "--text", "hi", "--wait", "--timeout", "5"))
        self.assertEqual(code, 1)
        self.assertEqual(lines[0], {"type": "ack", "ack": ack_for("S1")})
        self.assertEqual(lines[-1]["error"], "incomplete")
        self.assertNotIn("reply", [line["type"] for line in lines])
        self.assertEqual(client.count("chat.send_text"), 1)

    async def test_fresh_gap_tail_replaced_by_full_text_is_the_reply(self):
        tail = [sdk_event("delta.text_append", "A1", parent="A1", session="S1", text=" sky."),
                sdk_event("delta.message_done", "A1", session="S1", display_text="Blue sky."),
                done_event()]
        client = FakeClient(False, [ready(), *[event(item) for item in tail]])
        code, lines = await self.run_cli(client, send_args(
            "--session", "S1", "--text", "hi", "--wait", "--timeout", "5"))
        self.assertEqual(code, 0)
        self.assertEqual(lines[-1]["reply"], "Blue sky.")

    async def test_a_draft_row_does_not_complete_withheld_gap_text(self):
        tail = [sdk_event("delta.text_append", "A1", parent="A1", session="S1", text=" sky."),
                sdk_event("message.assistant", "A1", session="S1", content="Blu",
                          display_text_ready=False),
                sdk_event("delta.message_done", "A1", session="S1"),
                done_event()]
        client = FakeClient(False, [ready(), *[event(item) for item in tail]])
        code, lines = await self.run_cli(client, send_args(
            "--session", "S1", "--text", "hi", "--wait", "--timeout", "5"))
        self.assertEqual((code, lines[-1]["error"]), (1, "incomplete"))

    async def test_an_event_without_the_owned_session_is_not_a_conflict(self):
        stray = sdk_event("message.assistant", "A1", parent="U-x", session=None,
                          display_text="stray")
        del stray["session_id"], stray["payload"]["session_id"]
        rows = [sdk_event("delta.message_start", "A1", session="S1"),
                sdk_event("delta.text_append", "A1", parent="A1", session="S1", text="mine"),
                stray,
                sdk_event("delta.message_done", "A1", session="S1", display_text="mine."),
                done_event()]
        client = FakeClient(False, [ready(), *[event(item) for item in rows]])
        code, lines = await self.run_cli(client, send_args(
            "--session", "S1", "--text", "hi", "--wait", "--timeout", "5"))
        self.assertEqual((code, lines[-1].get("reply")), (0, "mine."))

    async def test_contradicted_parent_is_an_attribution_conflict(self):
        rows = [
            user_note(),
            sdk_event("delta.message_start", "A1"),
            sdk_event("delta.text_append", "A1", parent="A1", text="theirs"),
            sdk_event("message.assistant", "A1", parent="U-other", display_text="theirs"),
            sdk_event("task.status", parent="U1", status="completed"),
        ]
        client = FakeClient(notifications=[
            ready(session=None), *[event(item, session=None) for item in rows]])
        code, lines = await self.run_cli(client, send_args(
            "--main", "--text", "hi", "--wait", "--timeout", "5"))
        # Previously the order-attributed text was returned as the reply.
        self.assertEqual(code, 1)
        self.assertEqual((lines[-1]["error"], lines[-1]["message_id"]),
                         ("attribution_conflict", "A1"))
        self.assertNotIn("reply", [line["type"] for line in lines])

    async def test_timeout_flags_the_first_send_gap_only_on_fresh_chats(self):
        for exists in (False, True):
            client = FakeClient(exists, [ready()])
            code, lines = await self.run_cli(client, send_args(
                "--session", "S1", "--text", "hi", "--wait", "--timeout", "0.3"))
            self.assertEqual((code, lines[-1]["error"]), (1, "timeout"))
            self.assertEqual(lines[-1].get("gap", False), not exists)

    async def test_terminated_send_reports_the_broker_reason(self):
        client = FakeClient(True, [ready(), env(chat.TERMINATED, reason="slow_consumer",
                                                 ready=True)])
        code, lines = await self.run_cli(client, send_args(
            "--session", "S1", "--text", "hi", "--wait", "--timeout", "5"))
        self.assertEqual(code, 1)
        self.assertEqual((lines[-1]["error"], lines[-1]["reason"]),
                         ("terminated", "slow_consumer"))
        self.assertEqual(client.count("chat.send_text"), 1)

    async def test_stream_prints_updates_between_ack_and_reply(self):
        rows = [
            user_note(),
            sdk_event("delta.message_start", "A1"),
            sdk_event("delta.text_append", "A1", parent="A1", text="Fo"),
            sdk_event("delta.text_append", "A1", parent="A1", text="ur"),
            sdk_event("delta.message_done", "A1", display_text="Four."),
            sdk_event("task.status", status="completed"),
        ]
        client = FakeClient(notifications=[
            ready(session=None), *[event(item, session=None) for item in rows]])
        # --stream implies --wait.
        code, lines = await self.run_cli(client, send_args(
            "--main", "--text", "hi", "--stream", "--timeout", "5"))
        self.assertEqual(code, 0)
        self.assertEqual(lines[0], {"type": "ack", "ack": ack_for(None)})
        update = {"type": "update", "message_id": "A1", "bound": False}
        self.assertEqual(lines[1:-1], [
            {**update, "rev": 1, "state": "streaming", "text": ""},
            {**update, "rev": 2, "state": "streaming", "append": "Fo"},
            {**update, "rev": 3, "state": "streaming", "append": "ur"},
            {**update, "rev": 4, "state": "done", "append": "."},
        ])
        self.assertEqual(lines[-1], {"type": "reply", "reply": "Four.", "message_ids": ["A1"]})
        self.assertEqual(client.count("chat.send_text"), 1)

    async def test_stream_withholds_gap_text_until_a_full_replacement(self):
        tail = [sdk_event("delta.text_append", "A1", parent="A1", session="S1", text=" sky."),
                sdk_event("message.assistant", "A1", session="S1", display_text="Blue sky."),
                done_event()]
        client = FakeClient(False, [ready(), *[event(item) for item in tail]])
        code, lines = await self.run_cli(client, send_args(
            "--session", "S1", "--text", "hi", "--stream", "--timeout", "5"))
        self.assertEqual(code, 0)
        update = {"type": "update", "message_id": "A1", "bound": True}
        self.assertEqual(lines[1:-1], [
            {**update, "rev": 1, "state": "withheld", "text": ""},
            {**update, "rev": 2, "state": "final", "append": "Blue sky."},
        ])
        self.assertEqual(lines[-1]["reply"], "Blue sky.")

    async def test_stream_retracts_a_contradicted_message_before_the_error(self):
        rows = [
            user_note(),
            sdk_event("delta.message_start", "A1"),
            sdk_event("delta.text_append", "A1", parent="A1", text="theirs"),
            sdk_event("message.assistant", "A1", parent="U-other", display_text="theirs"),
        ]
        client = FakeClient(notifications=[
            ready(session=None), *[event(item, session=None) for item in rows]])
        code, lines = await self.run_cli(client, send_args(
            "--main", "--text", "hi", "--stream", "--timeout", "5"))
        self.assertEqual(code, 1)
        self.assertEqual(lines[-2], {"type": "update", "message_id": "A1", "rev": 3,
                                     "state": "retracted", "bound": False, "text": ""})
        self.assertEqual(lines[-1]["error"], "attribution_conflict")

    async def test_closed_connection_after_ack_is_unavailable_not_invalid_ack(self):
        client = FakeClient(True, [ready()])
        calls = {"n": 0}

        async def overflowing(timeout=None):
            calls["n"] += 1
            if calls["n"] == 1:
                return ready()
            # rpc_client raises this when its local notification queue fills.
            raise WireError("notification queue full")
        client.next_notification = overflowing
        code, lines = await self.run_cli(client, send_args(
            "--session", "S1", "--text", "hi", "--stream", "--timeout", "5"))
        self.assertEqual(code, 1)
        self.assertEqual(lines[0]["type"], "ack")
        self.assertEqual(lines[-1]["error"], "unavailable")
        self.assertEqual(client.count("chat.send_text"), 1)

    async def test_events_before_a_slow_ack_are_held_and_applied_in_order(self):
        rows = [
            user_note(),
            sdk_event("delta.message_start", "A1"),
            sdk_event("delta.text_append", "A1", parent="A1", text="Four."),
            sdk_event("delta.message_done", "A1"),
            sdk_event("task.status", status="completed"),
        ]
        client = SlowAckClient(notifications=[
            ready(session=None), *[event(item, session=None) for item in rows]])
        code, lines = await self.run_cli(client, send_args(
            "--main", "--text", "hi", "--wait", "--timeout", "5"))
        self.assertEqual(code, 0)
        self.assertEqual(lines[-1]["reply"], "Four.")

    async def test_early_event_overflow_keeps_the_ack_and_never_resends(self):
        busy = [event(sdk_event("agent.status", seq=seq, activity_code="working"), session=None)
                for seq in range(1, 71)]
        client = SlowAckClient(notifications=[ready(session=None), *busy])
        code, lines = await self.run_cli(client, send_args(
            "--main", "--text", "hi", "--stream", "--timeout", "5"))
        self.assertEqual(code, 1)
        self.assertEqual(lines[0], {"type": "ack", "ack": ack_for(None)})
        self.assertEqual((lines[-1]["error"], lines[-1]["reason"]),
                         ("terminated", "slow_consumer"))
        self.assertEqual(client.count("chat.send_text"), 1)

    async def test_close_during_the_send_reports_outcome_unknown(self):
        client = ClosingClient(notifications=[ready(session=None)], ack_first=False)
        code, lines = await self.run_cli(client, send_args(
            "--main", "--text", "hi", "--stream", "--timeout", "5"))
        self.assertEqual(code, 1)
        self.assertEqual([line["type"] for line in lines], ["error"])
        self.assertEqual(lines[0]["error"], "outcome_unknown")
        self.assertEqual(client.count("chat.send_text"), 1)

    async def test_close_right_after_the_ack_keeps_the_ack(self):
        client = ClosingClient(notifications=[ready(session=None)], ack_first=True)
        code, lines = await self.run_cli(client, send_args(
            "--main", "--text", "hi", "--stream", "--timeout", "5"))
        self.assertEqual(code, 1)
        self.assertEqual(lines[0], {"type": "ack", "ack": ack_for(None)})
        self.assertEqual(lines[-1]["error"], "unavailable")
        self.assertEqual(client.count("chat.send_text"), 1)

    async def test_a_stored_frame_timeout_does_not_spin_the_drain(self):
        client = StalledFrameClient(notifications=[ready(session=None)])
        code, lines = await self.run_cli(client, send_args(
            "--main", "--text", "hi", "--wait", "--timeout", "5"))
        self.assertEqual(code, 1)
        self.assertEqual(lines[-1]["error"], "outcome_unknown")
        self.assertLess(client.raised, 20)
        self.assertEqual(client.count("chat.send_text"), 1)

    async def test_interrupt_right_after_the_ack_keeps_the_ack(self):
        client = SlowSendClient(notifications=[ready(session=None)])
        args = send_args("--main", "--text", "hi", "--stream", "--timeout", "5")
        out = io.StringIO()
        with redirect_stdout(out):
            task = asyncio.create_task(args.sdk_run(args, client))
            while not client.count("chat.send_text"):
                await asyncio.sleep(0.001)
            # The ACK returned 10 ms ago; the interrupt must not hide it.
            await asyncio.sleep(0.01)
            task.cancel()
            code = await task
        lines = [json.loads(x) for x in out.getvalue().splitlines() if x.strip()]
        self.assertEqual(code, 130)
        self.assertEqual(lines[0], {"type": "ack", "ack": ack_for(None)})
        self.assertEqual(lines[-1]["error"], "interrupted")
        self.assertEqual(client.count("chat.send_text"), 1)

    async def test_held_events_all_apply_before_completion(self):
        rows = [
            user_note(),
            sdk_event("delta.message_start", "A1"),
            sdk_event("delta.text_append", "A1", parent="A1", text="Hello"),
            sdk_event("delta.message_done", "A1"),
            sdk_event("task.status", status="completed"),
            sdk_event("message.assistant", "A1", parent="U1", display_text="Hello there."),
        ]
        client = SlowAckClient(notifications=[
            ready(session=None), *[event(item, session=None) for item in rows]])
        code, lines = await self.run_cli(client, send_args(
            "--main", "--text", "hi", "--wait", "--timeout", "5"))
        self.assertEqual(code, 0)
        self.assertEqual(lines[-1]["reply"], "Hello there.")

    async def test_completion_waits_for_events_pending_after_a_stalled_write(self):
        rows = [
            user_note(),
            sdk_event("delta.message_start", "A1"),
            sdk_event("delta.text_append", "A1", parent="A1", text="Four."),
            sdk_event("delta.message_done", "A1"),
            sdk_event("message.assistant", "A1", parent="U1", display_text="Five."),
            sdk_event("task.status", status="completed"),
        ]
        client = FakeClient(notifications=[
            ready(session=None), *[event(item, session=None) for item in rows]])
        emit = chat._emit

        def stalled(record):
            emit(record)
            if record.get("state") == "done":
                time.sleep(0.3)  # stdout blocked past the quiet period
        with unittest.mock.patch.object(chat, "REPLY_QUIET_S", 0.2), \
                unittest.mock.patch.object(chat, "_emit", stalled):
            code, lines = await self.run_cli(client, send_args(
                "--main", "--text", "hi", "--stream", "--timeout", "5"))
        # Previously the quiet period completed the stale "Four.".
        self.assertEqual((code, lines[-1]["reply"]), (0, "Five."))

    async def test_a_reply_first_seen_before_our_message_stays_out(self):
        rows = [
            user_note("U-other"),
            sdk_event("delta.message_start", "A-old"),
            user_note(),
            sdk_event("delta.message_done", "A-old", display_text="other person's answer"),
            sdk_event("message.assistant", "A", parent="U1", display_text="mine"),
            sdk_event("task.status", parent="U1", status="completed"),
        ]
        client = FakeClient(notifications=[
            ready(session=None), *[event(item, session=None) for item in rows]])
        code, lines = await self.run_cli(client, send_args(
            "--main", "--text", "hi", "--stream", "--timeout", "5"))
        self.assertEqual(code, 0)
        self.assertEqual((lines[-1]["reply"], lines[-1]["message_ids"]), ("mine", ["A"]))
        self.assertNotIn("A-old", [line.get("message_id") for line in lines])

    async def test_a_reply_that_named_another_message_stays_out(self):
        # Mirrors the Rust an_explicit_foreign_parent_prevents_later_reassignment.
        rows = [
            sdk_event("delta.message_start", "disputed"),
            sdk_event("message.assistant", "disputed", parent="U-other", content="theirs"),
            user_note(),
            sdk_event("message.assistant", "disputed", parent="U1", content="contradiction"),
            sdk_event("message.assistant", "A", parent="U1", content="mine"),
            sdk_event("delta.message_done", "disputed", parent="U1",
                      display_text="contradiction"),
            sdk_event("task.status", parent="U1", status="completed"),
        ]
        client = FakeClient(notifications=[
            ready(session=None), *[event(item, session=None) for item in rows]])
        code, lines = await self.run_cli(client, send_args(
            "--main", "--text", "hi", "--wait", "--timeout", "5"))
        self.assertEqual(code, 0)
        self.assertEqual((lines[-1]["reply"], lines[-1]["message_ids"]), ("mine", ["A"]))

    async def test_unrelated_traffic_does_not_delay_a_finished_reply(self):
        rows = [user_note(), sdk_event("message.assistant", "A", parent="U1", display_text="mine"),
                sdk_event("task.status", parent="U1", status="completed")]
        client = BusyMainClient(notifications=[
            ready(session=None), *[event(item, session=None) for item in rows]])
        code, lines = await self.run_cli(client, send_args(
            "--main", "--text", "hi", "--stream", "--timeout", "2"))
        self.assertEqual((code, lines[-1].get("reply")), (0, "mine"))

    async def test_a_clean_close_after_a_finished_reply_keeps_the_reply(self):
        rows = [user_note(), sdk_event("message.assistant", "A", parent="U1", display_text="mine"),
                sdk_event("task.status", parent="U1", status="completed")]
        client = EofClient(notifications=[
            ready(session=None), *[event(item, session=None) for item in rows]])
        code, lines = await self.run_cli(client, send_args(
            "--main", "--text", "hi", "--stream", "--timeout", "5"))
        self.assertEqual((code, lines[-1].get("reply")), (0, "mine"))

    async def test_a_reply_proven_on_its_own_survives_its_first_parent(self):
        rows = [
            user_note(),
            sdk_event("delta.message_start", "A"),
            user_note("U-other"),
            sdk_event("message.assistant", "B", parent="A", display_text="draft"),
            sdk_event("message.assistant", "B", parent="U1", display_text="mine"),
            sdk_event("message.assistant", "A", parent="U-other", display_text="theirs"),
        ]
        client = FakeClient(notifications=[
            ready(session=None), *[event(item, session=None) for item in rows]])
        code, lines = await self.run_cli(client, send_args(
            "--main", "--text", "hi", "--stream", "--timeout", "5"))
        self.assertEqual((code, lines[-1]["error"]), (1, "attribution_conflict"))
        retracted = {line["message_id"] for line in lines
                     if line.get("state") == "retracted"}
        self.assertEqual(retracted, {"A"})

    async def test_a_burst_before_the_ack_keeps_the_ack(self):
        busy = [event(sdk_event("agent.status", seq=seq, activity_code="working"), session=None)
                for seq in range(1, 129)]
        client = BurstClient(busy, notifications=[ready(session=None)])
        code, lines = await self.run_cli(client, send_args(
            "--main", "--text", "hi", "--stream", "--timeout", "5"))
        self.assertEqual(code, 1)
        self.assertEqual(lines[0], {"type": "ack", "ack": ack_for(None)})
        self.assertEqual((lines[-1]["error"], lines[-1]["reason"]),
                         ("terminated", "slow_consumer"))
        self.assertEqual(client.count("chat.send_text"), 1)

    async def test_events_after_the_ack_do_not_count_as_early(self):
        busy = [event(sdk_event("agent.status", seq=seq, activity_code="working"), session=None)
                for seq in range(1, 65)]
        after = [event(item, session=None) for item in (
            user_note(),
            sdk_event("message.assistant", "A", parent="U1", display_text="mine"),
            sdk_event("task.status", parent="U1", status="completed"))]
        client = BurstClient(busy, after, notifications=[ready(session=None)])
        code, lines = await self.run_cli(client, send_args(
            "--main", "--text", "hi", "--stream", "--timeout", "5"))
        self.assertEqual((code, lines[-1].get("reply")), (0, "mine"))

    async def test_an_empty_parent_field_names_no_parent(self):
        rows = [
            user_note(),
            sdk_event("delta.message_start", "A", parent="", reply_to_message_id=""),
            sdk_event("delta.text_append", "A", parent="A", text="mi"),
            sdk_event("message.assistant", "A", parent="U1", display_text="mine"),
            sdk_event("task.status", parent="U1", status="completed"),
        ]
        client = FakeClient(notifications=[
            ready(session=None), *[event(item, session=None) for item in rows]])
        code, lines = await self.run_cli(client, send_args(
            "--main", "--text", "hi", "--stream", "--timeout", "5"))
        self.assertEqual((code, lines[-1].get("reply")), (0, "mine"))

    async def test_a_status_linking_a_reply_to_our_message_proves_it_on_its_own(self):
        rows = [
            user_note(),
            sdk_event("delta.message_start", "A"),
            user_note("U-other"),
            sdk_event("message.assistant", "B", parent="A", display_text="mine"),
            sdk_event("task.status", "B", reply_to_message_id="U1", status="running"),
            sdk_event("message.assistant", "A", parent="U-other", display_text="theirs"),
        ]
        client = FakeClient(notifications=[
            ready(session=None), *[event(item, session=None) for item in rows]])
        code, lines = await self.run_cli(client, send_args(
            "--main", "--text", "hi", "--stream", "--timeout", "5"))
        self.assertEqual((code, lines[-1]["error"]), (1, "attribution_conflict"))
        retracted = {line["message_id"] for line in lines
                     if line.get("state") == "retracted"}
        self.assertEqual(retracted, {"A"})
        # The status proved B, published as a new revision.
        last_b = [line for line in lines if line.get("message_id") == "B"][-1]
        self.assertEqual((last_b["bound"], last_b["rev"], last_b["state"]), (True, 2, "final"))

    async def test_a_stale_row_is_not_an_attribution_conflict(self):
        rows = [
            user_note(seq=5),
            sdk_event("message.assistant", "A", parent="U1", seq=7, display_text="mine"),
            sdk_event("message.assistant", "A", parent="U-other", seq=6, display_text="stale"),
            sdk_event("task.status", parent="U1", status="completed"),
        ]
        client = FakeClient(notifications=[
            ready(session=None), *[event(item, session=None) for item in rows]])
        code, lines = await self.run_cli(client, send_args(
            "--main", "--text", "hi", "--wait", "--timeout", "5"))
        self.assertEqual((code, lines[-1].get("reply")), (0, "mine"))

    async def test_another_session_does_not_advance_the_seq_domain(self):
        rows = [
            user_note("U-side", session="SIDE", seq=500),
            user_note(seq=12),
            sdk_event("delta.message_start", "A1", seq=1),
            sdk_event("delta.message_done", "A1", seq=2, display_text="ok"),
            sdk_event("task.status", seq=3, status="completed"),
        ]
        client = FakeClient(notifications=[
            ready(session=None), *[event(item, session=None) for item in rows]])
        code, lines = await self.run_cli(client, send_args(
            "--main", "--text", "hi", "--wait", "--timeout", "5"))
        self.assertEqual((code, lines[-1].get("reply")), (0, "ok"))

    async def test_a_retraction_also_retracts_replies_attributed_through_it(self):
        rows = [
            user_note(),
            sdk_event("delta.message_start", "A"),
            user_note("U-other"),
            sdk_event("message.assistant", "B", parent="A", display_text="their child"),
            sdk_event("message.assistant", "A", parent="U-other", display_text="theirs"),
        ]
        client = FakeClient(notifications=[
            ready(session=None), *[event(item, session=None) for item in rows]])
        code, lines = await self.run_cli(client, send_args(
            "--main", "--text", "hi", "--stream", "--timeout", "5"))
        self.assertEqual((code, lines[-1]["error"]), (1, "attribution_conflict"))
        retracted = {line["message_id"] for line in lines
                     if line.get("state") == "retracted"}
        self.assertEqual(retracted, {"A", "B"})

    async def test_a_status_naming_another_message_disproves_attribution(self):
        rows = [
            user_note(),
            sdk_event("delta.message_start", "A"),
            sdk_event("delta.text_append", "A", parent="A", text="theirs"),
            sdk_event("task.status", "A", reply_to_message_id="U2", status="running"),
            sdk_event("delta.message_done", "A"),
            sdk_event("task.status", parent="U1", status="completed"),
        ]
        client = FakeClient(notifications=[
            ready(session=None), *[event(item, session=None) for item in rows]])
        code, lines = await self.run_cli(client, send_args(
            "--main", "--text", "hi", "--stream", "--timeout", "5"))
        self.assertEqual((code, lines[-1]["error"]), (1, "attribution_conflict"))

    async def test_a_finished_turn_with_only_textless_gap_messages_is_incomplete(self):
        rows = [sdk_event("delta.message_done", "A1", session="S1"), done_event()]
        client = FakeClient(False, [ready(), *[event(item) for item in rows]])
        start = time.monotonic()
        code, lines = await self.run_cli(client, send_args(
            "--session", "S1", "--text", "hi", "--wait", "--timeout", "5"))
        # Previously this waited for the deadline and timed out.
        self.assertEqual((code, lines[-1]["error"]), (1, "incomplete"))
        self.assertLess(time.monotonic() - start, 4)

    async def test_an_ordered_close_before_the_ack_keeps_a_finished_reply(self):
        rows = [
            user_note(),
            sdk_event("message.assistant", "A", parent="U1", display_text="answer"),
            sdk_event("task.status", parent="U1", status="completed"),
        ]
        client = SlowAckClient(notifications=[
            ready(session=None), *[event(item, session=None) for item in rows],
            env(chat.TERMINATED, session=None, reason="closed", ready=True)])
        code, lines = await self.run_cli(client, send_args(
            "--main", "--text", "hi", "--stream", "--timeout", "5"))
        self.assertEqual((code, lines[-1].get("reply")), (0, "answer"))

    async def test_only_a_done_event_or_ready_row_releases_withheld_text(self):
        # A late start with a content field does not show the whole text.
        late_start = [sdk_event("delta.text_append", "A1", parent="A1", session="S1", text=" sky."),
                      sdk_event("delta.message_start", "A1", session="S1", content=""),
                      sdk_event("delta.message_done", "A1", session="S1"),
                      done_event()]
        client = FakeClient(False, [ready(), *[event(item) for item in late_start]])
        code, lines = await self.run_cli(client, send_args(
            "--session", "S1", "--text", "hi", "--wait", "--timeout", "5"))
        self.assertEqual((code, lines[-1]["error"]), (1, "incomplete"))
        # A done event with full text releases it, as in the Rust follower.
        done = [sdk_event("delta.text_append", "A1", parent="A1", session="S1", text=" sky."),
                sdk_event("delta.message_done", "A1", session="S1", display_text="Blue sky.",
                          display_text_ready=False),
                done_event()]
        client = FakeClient(False, [ready(), *[event(item) for item in done]])
        code, lines = await self.run_cli(client, send_args(
            "--session", "S1", "--text", "hi", "--wait", "--timeout", "5"))
        self.assertEqual((code, lines[-1].get("reply")), (0, "Blue sky."))

    async def test_no_wait_main_ack_only(self):
        client = FakeClient()
        code, lines = await self.run_cli(client, send_args(
            "--main", "--text", "hi", "--timeout", "5"))
        self.assertEqual(code, 0)
        self.assertEqual(lines, [{"type": "ack", "ack": ack_for(None)}])

    def test_destination_is_required_and_explicit(self):
        with self.assertRaises(SystemExit):
            parse_args(["sdk", "chat", "send", "--text", "hi"])
        with self.assertRaises(SystemExit):
            parse_args(["sdk", "chat", "subscribe", "--session", "S1", "--main"])
        args = send_args("--session", "S1", "--text", "hi")
        self.assertEqual((args.output_modality, args.device, args.timeout),
                         ("text", None, 60.0))
        self.assertTrue(inspect.iscoroutinefunction(args.sdk_run))


class AcceptanceTests(unittest.TestCase):
    def test_verdict_rejects_duplicate_or_unbound_records(self):
        ack = {"type": "ack", "ack": ack_for("S1")}
        reply = {"type": "reply", "reply": "challenge", "message_ids": ["A1"]}
        for records in ([ack, ack, reply], [ack, reply, reply], [reply, ack],
                        [ack, {**reply, "message_ids": []}]):
            with self.subTest(records=records):
                self.assertFalse(p3_turn.evaluate(records, "challenge", "S1")[0])

    def test_offline_harness_uses_the_selected_cli(self):
        out = io.StringIO()
        with redirect_stdout(out):
            rc = p3_turn.main(["--fake-model", "--node-id", "fixture", "--cli", "/usr/bin/false"])
        self.assertEqual(rc, 1)
        verdict = json.loads(out.getvalue())
        self.assertEqual(verdict["reason"], "before_ack:cli_failed")
        self.assertEqual(str(uuid.UUID(verdict["session"])), verdict["session"])

    def test_verdict_preserves_a_pre_ack_failure(self):
        ok, reason, receipt = p3_turn.evaluate(
            [{"type": "error", "error": "rpc_error"}], "challenge", "S1")
        self.assertEqual((ok, reason, receipt), (False, "before_ack:rpc_error", {}))

    def test_missing_socket_gets_a_safe_startup_diagnostic(self):
        with tempfile.TemporaryDirectory() as tmp:
            records, code = asyncio.run(p3_turn.run_cli(
                "offline", "S1", 2, [sys.executable, "-m", "amused.cli"],
                {**os.environ, "AMUSED_SOCKET": str(Path(tmp) / "absent.sock")}))
        self.assertEqual(code, 1)
        self.assertEqual(records, [{"type": "error", "error": "socket_missing"}])

    def test_errors_and_receipt_ids_cannot_echo_the_nonce(self):
        nonce = "thePrivateChallenge"
        ack = {"type": "ack", "ack": ack_for("S1")}
        error = {"type": "error", "error": nonce, "detail": nonce}
        for records in ([error], [ack, error], [{**ack, "ack": {**ack["ack"], "message_id": nonce}}]):
            passed, reason, receipt = p3_turn.evaluate(records, nonce, "S1")
            self.assertFalse(passed)
            self.assertNotIn(nonce, json.dumps([reason, receipt.get("message_id")]))

    def test_prompt_never_contains_nonce_and_fake_ack_is_nested(self):
        with tempfile.TemporaryDirectory() as tmp:
            path, nonce = p3_turn.create_nonce_file(home=tmp)
            self.assertEqual(oct(path.stat().st_mode & 0o777), "0o600")
            prompt = p3_turn.build_prompt("node-1", path)
            self.assertNotIn(nonce, prompt)
            records = p3_turn.fake_model(prompt, "p3-abc")
            self.assertIn("result", records[0]["ack"])
            ok, reason, ack = p3_turn.evaluate(records, nonce, "p3-abc")
            self.assertTrue(ok, reason)
            self.assertEqual(ack["session_id"], "p3-abc")
            bad, reason, _ = p3_turn.evaluate(records, nonce, "other")
            self.assertFalse(bad)
            self.assertEqual(reason, "ack_session_mismatch")
            self.assertNotIn(nonce, reason)


if __name__ == "__main__":
    unittest.main()
