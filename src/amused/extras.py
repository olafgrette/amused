"""Operator VM request, duplex streaming, and noninteractive realtime VoiceCall interfaces."""

from __future__ import annotations

import argparse
import asyncio
from collections import deque
import contextlib
import ctypes.util
from dataclasses import dataclass
import importlib.util
import io
import json
import os
from pathlib import Path
import re
import shutil
import stat
import sys
import tempfile
import urllib.parse
import wave
import weakref

from musegadget.link_client import (
    MAX_INLINE_REQUEST_BYTES,
    MAX_STREAM_BUFFER_BYTES,
    MAX_TTS_BUFFER_BYTES,
    REQUEST_TIMEOUT_S,
    HttpStreamError,
    printable,
)
from musegadget.noise import Header
from musegadget.streaming import (
    HTTPStatusError,
    MAX_BUFFER_BYTES,
    MAX_BUFFER_CHUNKS,
    MAX_LINE_BYTES,
    MAX_SEND_BYTES,
    read_ndjson,
)
from musegadget.voice_call import (
    FRAME_BYTES,
    FRAME_SAMPLES,
    READY_TIMEOUT_S,
    SAMPLE_RATE,
    AudioChunk,
    PlaybackFlushed,
    ResponseDone,
    ResponseStarted,
    TranscriptDelta,
    TranscriptDone,
    VoiceCall,
    Working,
    positive_seconds,
)

from .broker import RpcError
from .transfers import _close_stream, _uninterrupted


MAX_PEER_STREAMS = 4
MAX_PEER_CALLS = 1
MAX_FINISHED_CALLS = 4
MAX_CALL_EVENTS = 512
# Each extras upload transfer is staged whole by transfers.py under its 1 MiB limit.
MAX_UPLOAD_BYTES = 1024 * 1024
MAX_PCM_TRANSFER_BYTES = (MAX_UPLOAD_BYTES // FRAME_BYTES) * FRAME_BYTES
MAX_CALL_INPUT_BYTES = 8 * 1024 * 1024
MAX_CALL_OUTPUT_BYTES = 4 * 1024 * 1024
MAX_DOWNLOAD_BYTES = 64 * 1024 * 1024
MAX_PATH_LENGTH = 2048
MAX_HEADERS = 16
MAX_REQUEST_TIMEOUT_S = 300.0
MAX_CALL_TIMEOUT_S = 3600.0
MAX_CLEANUP_TIMEOUT_S = 60.0
MAX_TRAILING_SILENCE_MS = 10_000
STREAM_CLOSE_TIMEOUT_S = 2.0

_URI_COMPONENT_SAFE = "-_.!~*'()"
_SAFE_ID_RE = re.compile(r"^[A-Za-z0-9._:@-]{1,128}$")
_RANGE_RE = re.compile(r"^bytes=(\d+)-(\d*)$")
_ACCEPT_RE = re.compile(r"^[A-Za-z0-9!*+/.,;=_ -]{1,128}$")
_MULTIPART_RE = re.compile(
    r"^multipart/form-data;\s*boundary=([A-Za-z0-9'()+_,./:=?-]{1,70})$",
    re.IGNORECASE,
)
_PERCENT_ESCAPE_RE = re.compile(r"%[0-9A-Fa-f]{2}")
_BAD_PERCENT_RE = re.compile(r"%(?![0-9A-Fa-f]{2})")
_FORBIDDEN_PATH_ESCAPES = frozenset({"%00", "%0a", "%0d", "%23", "%2f", "%3f", "%5c"})
_DENIED_HEADERS = frozenset({
    "authorization",
    "proxy-authorization",
    "cookie",
    "set-cookie",
    "x-api-key",
    "x-auth-token",
    "x-device-token",
    "x-sdk-token",
    "x-request-id",
    "x-app-id",
    "host",
    "content-length",
    "transfer-encoding",
    "connection",
    "upgrade",
    "forwarded",
    "x-forwarded-for",
    "x-forwarded-host",
    "x-forwarded-proto",
})
_CANONICAL_HEADER_NAMES = {
    "accept": "Accept",
    "content-type": "Content-Type",
    "range": "Range",
}
_OPUS_PATHS = (
    "/usr/lib64/libopus.so.0",
    "/usr/lib/x86_64-linux-gnu/libopus.so.0",
    "/usr/lib/aarch64-linux-gnu/libopus.so.0",
    "/usr/lib/arm-linux-gnueabihf/libopus.so.0",
)
_PORTAUDIO_PATHS = (
    "/usr/lib64/libportaudio.so.2",
    "/usr/lib/x86_64-linux-gnu/libportaudio.so.2",
    "/usr/lib/aarch64-linux-gnu/libportaudio.so.2",
    "/usr/lib/arm-linux-gnueabihf/libportaudio.so.2",
)


@dataclass(frozen=True)
class _TargetRule:
    service: str
    method: str
    path: str
    modes: frozenset[str]
    prefix: bool = False
    query_keys: frozenset[str] = frozenset()
    required_query_keys: frozenset[str] = frozenset()
    allowed_headers: frozenset[str] = frozenset({"accept"})
    content_types: frozenset[str] = frozenset()
    multipart: bool = False
    allow_body: bool = False


ALLOWED_REQUEST_TARGETS: tuple[_TargetRule, ...] = (
    _TargetRule(
        service="gadget",
        method="GET",
        path="/api/gadget/me",
        modes=frozenset({"request"}),
        allowed_headers=frozenset({"accept"}),
    ),
    _TargetRule(
        service="daemon",
        method="GET",
        path="/chat/history",
        modes=frozenset({"request", "stream_http", "stream_request"}),
        query_keys=frozenset({"limit", "session_id", "before", "after", "cursor"}),
        allowed_headers=frozenset({"accept"}),
    ),
    # /fs/raw/ returns arbitrary file bytes; disallow buffered vm.request so
    # binary files never cross JSON control frames with lossy UTF-8 decoding.
    _TargetRule(
        service="daemon",
        method="GET",
        path="/fs/raw/",
        prefix=True,
        modes=frozenset({"stream_http", "stream_request"}),
        allowed_headers=frozenset({"accept", "range"}),
    ),
    _TargetRule(
        service="daemon",
        method="POST",
        path="/fs/upload",
        modes=frozenset({"request_upload", "stream_request"}),
        allowed_headers=frozenset({"accept", "content-type"}),
        multipart=True,
        allow_body=True,
    ),
    _TargetRule(
        service="daemon",
        method="POST",
        path="/chat/subscribe",
        modes=frozenset({"stream_http", "stream_request"}),
        allowed_headers=frozenset({"accept", "content-type"}),
        content_types=frozenset({"application/json", "application/json; charset=utf-8"}),
        allow_body=True,
    ),
    _TargetRule(
        service="daemon",
        method="GET",
        path="/api/voice/tts-stream",
        modes=frozenset({"stream_http", "stream_request"}),
        query_keys=frozenset({"message_id"}),
        required_query_keys=frozenset({"message_id"}),
        allowed_headers=frozenset({"accept"}),
    ),
    _TargetRule(
        service="daemon",
        method="GET",
        path="/voice/tts-stream",
        modes=frozenset({"stream_http", "stream_request"}),
        query_keys=frozenset({"message_id"}),
        required_query_keys=frozenset({"message_id"}),
        allowed_headers=frozenset({"accept"}),
    ),
    _TargetRule(
        service="daemon",
        method="POST",
        path="/voice/end-call",
        modes=frozenset({"request"}),
        allowed_headers=frozenset({"accept", "content-type"}),
        content_types=frozenset({"application/json", "application/json; charset=utf-8"}),
        allow_body=True,
    ),
    _TargetRule(
        service="daemon",
        method="POST",
        path="/voice/realtime",
        modes=frozenset({"stream_request"}),
        query_keys=frozenset({"call_id"}),
        required_query_keys=frozenset({"call_id"}),
        allowed_headers=frozenset({"accept", "content-type"}),
        content_types=frozenset({"application/x-ndjson", "application/x-ndjson; charset=utf-8"}),
        allow_body=True,
    ),
)

OPERATIONS: frozenset[str] = frozenset({
    "vm.request",
    "vm.stream.open",
    "vm.stream.send",
    "vm.stream.half_close",
    "vm.stream.wait_response",
    "vm.stream.ndjson",
    "vm.stream.close",
    "call.start",
    "call.barge_in",
    "call.end",
    "call.capabilities",
})

TRANSFER_DIRECTIONS: dict[str, str] = {
    "vm.http.download": "read",
    "vm.request.upload": "write",
    "vm.stream.write": "write",
    "vm.stream.read": "read",
    "call.input": "write",
    "call.output": "read",
}

HELPER_MAP: dict[str, dict[str, str]] = {
    "LinkSession.request": {
        "operations": "vm.request, vm.request.upload",
        "cli": "amused sdk request send",
        "notes": "Allowlisted buffered JSON daemon/gadget requests; binary POST bodies use vm.request.upload pipe (<= 1 MiB). Raw VM file reads require pipe transfers.",
    },
    "LinkSession.stream_http": {
        "operations": "vm.http.download",
        "cli": "amused sdk request download",
        "notes": "Allowlisted daemon HTTP response streaming over download pipe preserving status and headers.",
    },
    "LinkSession.stream_request": {
        "operations": "vm.stream.open, vm.stream.send, vm.stream.write, vm.stream.half_close, vm.stream.wait_response, vm.stream.read, vm.stream.ndjson, vm.stream.close",
        "cli": "amused sdk request stream",
        "notes": "Duplex StreamingRequest with independent upload/download pipes and bounded peer cleanup.",
    },
    "streaming.read_ndjson": {
        "operations": "vm.stream.ndjson",
        "cli": "amused sdk request stream --ndjson",
        "notes": "Bounded fragmented UTF-8 NDJSON record parsing emitted as vm.stream.event notifications.",
    },
    "noise.Header": {
        "operations": "vm.request, vm.http.download, vm.request.upload, vm.stream.open",
        "cli": "--header KEY:VALUE",
        "notes": "Constructed strictly from per-target allowlisted non-credential headers.",
    },
    "link_client.printable": {
        "operations": "call.capabilities, diagnostics",
        "cli": "amused sdk call run",
        "notes": "Sanitizes untrusted strings so control characters cannot forge terminal/log lines.",
    },
    "link_client.validate_app_id": {
        "operations": "connection-scoped (daemon-owned)",
        "cli": "reported by amused sdk call capabilities",
        "notes": "Noise upgrade query app_id is fixed when the daemon opens LinkSession; never injectable per request.",
    },
    "voice_call.VoiceCall": {
        "operations": "call.start, call.input, call.output, call.barge_in, call.end",
        "cli": "amused sdk call run",
        "notes": "Noninteractive PCM16LE mono 24 kHz voice call over <= 1 MiB chunked pipes with explicit barge-in and bounded end-call.",
    },
    "voice_call.VoiceEvent": {
        "operations": "call.event notifications",
        "cli": "amused sdk call run",
        "notes": "ResponseStarted, TranscriptDelta, TranscriptDone, ResponseDone, AudioChunk (metadata only), Working, PlaybackFlushed.",
    },
    "voice_call.positive_seconds": {
        "operations": "vm.request, vm.stream.wait_response, call.start",
        "cli": "--timeout, --idle-timeout, --overall-timeout, --ready-timeout, --cleanup-timeout, --speech-timeout",
        "notes": "Validates finite positive seconds on all request and call timeouts.",
    },
    "voice_audio.WavAudio": {
        "operations": "call.input (format=wav)",
        "cli": "amused sdk call run --in-wav/--out-wav",
        "notes": "Enforces uncompressed PCM16LE mono 24 kHz WAV and atomic non-overwriting output without hardware audio.",
    },
    "voice_audio.LiveAudio": {
        "operations": "unsupported in daemon (reported by call.capabilities)",
        "cli": "amused sdk call capabilities",
        "notes": "Optional sounddevice/PortAudio live mic/speaker adapter is never opened silently.",
    },
    "video_call.VideoCall": {
        "operations": "unsupported in daemon (reported by call.capabilities)",
        "cli": "amused sdk call capabilities",
        "notes": "Optional SRTP video call requires libopus and direct UDP/TCP media outside the control broker.",
    },
    "wakeword.WakeWordDetector": {
        "operations": "unsupported in daemon (reported by call.capabilities)",
        "cli": "amused sdk call capabilities",
        "notes": "Optional native libmuse_wakeword.so detector stays opt-in and off in the daemon.",
    },
}


def _has_library(name: str, fallback_paths: tuple[str, ...]) -> bool:
    if ctypes.util.find_library(name):
        return True
    return any(Path(path).is_file() for path in fallback_paths)


def _wakeword_library_present() -> bool:
    override = os.environ.get("MUSE_WAKEWORD_LIBRARY")
    if override:
        return Path(override).expanduser().is_file()
    candidates = [Path(sys.prefix) / "lib" / "musegadget" / "libmuse_wakeword.so"]
    spec = importlib.util.find_spec("musegadget")
    if spec and spec.origin:
        pkg_root = Path(spec.origin).resolve().parents[2]
        candidates.append(pkg_root / "wakeword" / "build" / "libmuse_wakeword.so")
    return any(path.is_file() for path in candidates)


def optional_dependencies() -> dict[str, dict]:
    """Report optional SDK backend dependencies without opening devices or loading libraries."""
    has_sounddevice = importlib.util.find_spec("sounddevice") is not None
    has_portaudio = _has_library("portaudio", _PORTAUDIO_PATHS)
    live_missing = []
    if not has_sounddevice:
        live_missing.append("sounddevice (musegadget[voice])")
    if not has_portaudio:
        live_missing.append("libportaudio (PortAudio)")

    has_opus = _has_library("opus", _OPUS_PATHS)
    players = [player for player in ("mpv", "ffplay") if shutil.which(player)]
    video_missing = [] if has_opus else ["libopus (libopus0)"]

    has_wakeword = _wakeword_library_present()
    wakeword_missing = [] if has_wakeword else ["libmuse_wakeword.so (MUSE_WAKEWORD_LIBRARY)"]

    has_dbus = importlib.util.find_spec("dbus") is not None
    has_gi = importlib.util.find_spec("gi") is not None
    ble_missing = []
    if not has_dbus:
        ble_missing.append("dbus (python3-dbus)")
    if not has_gi:
        ble_missing.append("gi (python3-gi)")

    return {
        "live_audio": {
            "available": has_sounddevice and has_portaudio,
            "enabled_in_broker": False,
            "missing": live_missing,
            "reason": "Broker realtime calls are noninteractive PCM over pipes; mic/speaker are never opened silently.",
        },
        "video_call": {
            "available": has_opus,
            "enabled_in_broker": False,
            "players_found": players,
            "missing": video_missing,
            "reason": "SRTP video calls use direct UDP/TCP media outside the local broker control socket.",
        },
        "wake_word": {
            "available": has_wakeword,
            "enabled_in_broker": False,
            "missing": wakeword_missing,
            "reason": "Wake-word detection is opt-in and never runs silently in the daemon.",
        },
        "ble_pairing": {
            "available": has_dbus and has_gi,
            "enabled_in_broker": False,
            "missing": ble_missing,
            "reason": "Used only by explicit amused pair commissioning.",
        },
    }


def _has_control_or_non_ascii(value: str, *, allow_unicode: bool = False) -> bool:
    for ch in value:
        code = ord(ch)
        if code < 0x20 or code == 0x7F:
            return True
        if not allow_unicode and code >= 0x80:
            return True
    return False


def _validate_timeout(value, default: float, *, maximum: float) -> float:
    if value is None:
        return default
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise RpcError(-32602, "timeout must be a positive number")
    try:
        seconds = positive_seconds(value)
    except (TypeError, ValueError) as exc:
        raise RpcError(-32602, str(exc)) from None
    if seconds > maximum:
        raise RpcError(-32602, f"timeout exceeds maximum of {maximum:g} seconds")
    return seconds


def _validate_positive_int(value, name: str, *, default: int, maximum: int) -> int:
    if value is None:
        return default
    if type(value) is not int or not 1 <= value <= maximum:
        raise RpcError(-32602, f"{name} must be an integer between 1 and {maximum}")
    return value


def _validate_nonneg_int(value, name: str, *, default: int, maximum: int) -> int:
    if value is None:
        return default
    if type(value) is not int or not 0 <= value <= maximum:
        raise RpcError(-32602, f"{name} must be an integer between 0 and {maximum}")
    return value


def _validate_bool(value, name: str, *, default: bool) -> bool:
    if value is None:
        return default
    if type(value) is not bool:
        raise RpcError(-32602, f"{name} must be a boolean")
    return value


def _validate_path_and_query(raw_path: object) -> tuple[str, list[str], str | None]:
    if not isinstance(raw_path, str) or not raw_path or len(raw_path) > MAX_PATH_LENGTH:
        raise RpcError(-32602, "path must be a non-empty string")
    if not raw_path.startswith("/"):
        raise RpcError(-32602, "path must start with '/'")
    if _has_control_or_non_ascii(raw_path):
        raise RpcError(-32602, "path must contain printable ASCII only")
    if any(ch in raw_path for ch in (" ", "\t", "\\", "#")):
        raise RpcError(-32602, "path contains forbidden characters")
    if raw_path.count("?") > 1:
        raise RpcError(-32602, "path contains multiple query delimiters")

    if "?" in raw_path:
        path_part, query_part = raw_path.split("?", 1)
        if not query_part:
            raise RpcError(-32602, "empty query string is not allowed")
    else:
        path_part, query_part = raw_path, None

    if _BAD_PERCENT_RE.search(path_part) or (query_part is not None and _BAD_PERCENT_RE.search(query_part)):
        raise RpcError(-32602, "malformed percent-encoding in path or query")

    lower_path = path_part.lower()
    for escape in _FORBIDDEN_PATH_ESCAPES:
        if escape in lower_path:
            raise RpcError(-32003, "encoded path separator or control escape denied", {"kind": "denied"})

    raw_segments = path_part.split("/")[1:]
    if not raw_segments or any(not seg for seg in raw_segments):
        raise RpcError(-32602, "path must not contain empty segments or trailing slash")

    decoded_segments: list[str] = []
    for seg in raw_segments:
        decoded = urllib.parse.unquote(seg)
        if decoded in (".", "..") or _has_control_or_non_ascii(decoded, allow_unicode=True):
            raise RpcError(-32003, "dot-segment or control character in path denied", {"kind": "denied"})
        if any(ch in decoded for ch in ("/", "\\", "?", "#")):
            raise RpcError(-32003, "encoded separator in path segment denied", {"kind": "denied"})
        if _PERCENT_ESCAPE_RE.search(decoded):
            raise RpcError(-32003, "double-encoded path segment denied", {"kind": "denied"})
        decoded_segments.append(decoded)
    return path_part, decoded_segments, query_part


def _validate_query(query_part: str | None, rule: _TargetRule) -> str:
    if query_part is None:
        if rule.required_query_keys:
            missing = ", ".join(sorted(rule.required_query_keys))
            raise RpcError(-32602, f"missing required query parameter(s): {missing}")
        return ""
    if not rule.query_keys:
        raise RpcError(-32003, "query parameters are not permitted for this target", {"kind": "denied"})
    try:
        pairs = urllib.parse.parse_qsl(query_part, keep_blank_values=True, strict_parsing=True)
    except ValueError:
        raise RpcError(-32602, "malformed query string") from None
    seen: set[str] = set()
    validated: list[tuple[str, str]] = []
    for key, value in pairs:
        if key in seen:
            raise RpcError(-32602, f"duplicate query parameter: {key}")
        if key not in rule.query_keys:
            raise RpcError(-32003, f"query parameter not allowed: {key}", {"kind": "denied"})
        if _has_control_or_non_ascii(value):
            raise RpcError(-32602, f"invalid characters in query parameter: {key}")
        if key == "limit":
            if not value.isascii() or not value.isdecimal():
                raise RpcError(-32602, "limit must be a positive integer")
            limit = int(value)
            if not 1 <= limit <= 500:
                raise RpcError(-32602, "limit must be between 1 and 500")
            value = str(limit)
        else:
            if not _SAFE_ID_RE.fullmatch(value):
                raise RpcError(-32602, f"invalid query parameter value for {key}")
        seen.add(key)
        validated.append((key, value))
    missing = rule.required_query_keys - seen
    if missing:
        raise RpcError(-32602, f"missing required query parameter(s): {', '.join(sorted(missing))}")
    return urllib.parse.urlencode(validated, quote_via=urllib.parse.quote, safe=_URI_COMPONENT_SAFE)


def _parse_header_pairs(raw_headers: object) -> list[tuple[str, str]]:
    if raw_headers is None:
        return []
    pairs: list[tuple[str, str]] = []
    if isinstance(raw_headers, dict):
        for key, value in raw_headers.items():
            if not isinstance(key, str) or not isinstance(value, str):
                raise RpcError(-32602, "headers must map strings to strings")
            pairs.append((key, value))
    elif isinstance(raw_headers, list):
        for item in raw_headers:
            if isinstance(item, dict) and set(item.keys()) == {"key", "value"}:
                key, value = item["key"], item["value"]
            elif isinstance(item, (list, tuple)) and len(item) == 2:
                key, value = item
            else:
                raise RpcError(-32602, "each header entry must be {key, value} or [key, value]")
            if not isinstance(key, str) or not isinstance(value, str):
                raise RpcError(-32602, "header keys and values must be strings")
            pairs.append((key, value))
    else:
        raise RpcError(-32602, "headers must be an object or array")
    if len(pairs) > MAX_HEADERS:
        raise RpcError(-32602, f"at most {MAX_HEADERS} headers are allowed")
    return pairs


def _validate_headers(raw_headers: object, rule: _TargetRule) -> list[Header]:
    pairs = _parse_header_pairs(raw_headers)
    seen: set[str] = set()
    headers: list[Header] = []
    for raw_key, raw_value in pairs:
        if not raw_key or _has_control_or_non_ascii(raw_key) or any(ch in raw_key for ch in (" ", "\t", ":")):
            raise RpcError(-32602, "invalid header name")
        if _has_control_or_non_ascii(raw_value):
            raise RpcError(-32602, "invalid header value")
        lower = raw_key.lower()
        if lower in seen:
            raise RpcError(-32602, f"duplicate header: {lower}")
        if lower in _DENIED_HEADERS or lower not in rule.allowed_headers:
            raise RpcError(-32003, f"header not permitted: {lower}", {"kind": "denied"})
        value = raw_value.strip()
        if lower == "range":
            match = _RANGE_RE.fullmatch(value)
            if not match:
                raise RpcError(-32602, "Range header must use 'bytes=<start>-<end>' format")
            start = int(match.group(1))
            end_text = match.group(2)
            if end_text and int(end_text) < start:
                raise RpcError(-32602, "Range end must be >= start")
        elif lower == "accept":
            if not _ACCEPT_RE.fullmatch(value):
                raise RpcError(-32602, "invalid Accept header value")
        elif lower == "content-type":
            if rule.multipart:
                if not _MULTIPART_RE.fullmatch(value):
                    raise RpcError(-32602, "Content-Type must be multipart/form-data with a safe boundary")
            elif value.lower() not in rule.content_types:
                raise RpcError(-32003, "Content-Type not permitted for this target", {"kind": "denied"})
        seen.add(lower)
        headers.append(Header(_CANONICAL_HEADER_NAMES.get(lower, raw_key), value))
    return headers


def validate_vm_request(
    service: object,
    method: object,
    raw_path: object,
    raw_headers: object,
    *,
    mode: str,
) -> tuple[str, str, str, list[Header], _TargetRule]:
    """Validate service, HTTP method, path/query, and headers against the explicit allowlist."""
    if service is None:
        service = "daemon"
    if not isinstance(service, str):
        raise RpcError(-32602, "service must be a string")
    if service not in ("daemon", "gadget"):
        raise RpcError(-32003, f"service not permitted: {service}", {"kind": "denied"})
    if mode in ("stream_http", "stream_request") and service != "daemon":
        raise RpcError(-32003, f"{mode} supports service 'daemon' only", {"kind": "denied"})

    if not isinstance(method, str) or not method:
        raise RpcError(-32602, "method must be a non-empty string")
    verb = method.upper()
    if verb != method or verb not in ("GET", "POST"):
        raise RpcError(-32003, f"HTTP method not permitted: {method}", {"kind": "denied"})

    path_part, decoded_segments, query_part = _validate_path_and_query(raw_path)

    matched_rule: _TargetRule | None = None
    canonical_path = ""
    for rule in ALLOWED_REQUEST_TARGETS:
        if rule.service != service or rule.method != verb:
            continue
        if rule.prefix:
            if path_part.startswith(rule.path) and len(decoded_segments) > 2:
                rel_encoded = "/".join(
                    urllib.parse.quote(seg, safe=_URI_COMPONENT_SAFE) for seg in decoded_segments[2:]
                )
                canonical_path = rule.path + rel_encoded
                matched_rule = rule
                break
        elif path_part == rule.path:
            canonical_path = rule.path
            matched_rule = rule
            break

    if matched_rule is None or mode not in matched_rule.modes:
        raise RpcError(-32003, f"target not permitted: {service} {verb} {path_part}", {"kind": "denied"})

    canonical_query = _validate_query(query_part, matched_rule)
    if canonical_query:
        canonical_path = f"{canonical_path}?{canonical_query}"

    headers = _validate_headers(raw_headers, matched_rule)
    return service, verb, canonical_path, headers, matched_rule


_PRIVATE_RESPONSE_HEADERS = frozenset({
    "authorization", "proxy-authorization", "authentication-info", "proxy-authentication-info",
    "cookie", "set-cookie", "x-api-key", "x-auth-token", "x-device-token", "x-sdk-token",
})


def _serialize_headers(headers) -> list[dict[str, str]]:
    return [{"key": str(h.key), "value": str(h.value)} for h in headers or ()
            if str(h.key).lower() not in _PRIVATE_RESPONSE_HEADERS]


def _encode_control_body(params: dict, rule: _TargetRule, headers: list[Header]) -> tuple[bytes, list[Header]]:
    # Never accept raw binary/base64 blobs in JSON-RPC control frames.
    for forbidden in ("body", "body_b64", "body_bytes", "data", "data_b64"):
        if forbidden in params and params[forbidden] is not None:
            raise RpcError(-32602, f"{forbidden} is not permitted in control frames; use pipe transfers for binary data")

    has_json = "json" in params and params["json"] is not None
    has_text = "text" in params and params["text"] is not None
    if has_json and has_text:
        raise RpcError(-32602, "pass at most one of json or text")
    if not has_json and not has_text:
        return b"", headers
    if not rule.allow_body:
        raise RpcError(-32602, f"{rule.method} {rule.path} does not accept a request body")

    out_headers = list(headers)
    has_ct = any(h.key.lower() == "content-type" for h in out_headers)
    if has_json:
        try:
            encoded = json.dumps(params["json"], allow_nan=False, separators=(",", ":")).encode("utf-8")
        except (TypeError, ValueError, RecursionError):
            raise RpcError(-32602, "json body is not valid JSON") from None
        if not has_ct and "application/json" in rule.content_types:
            out_headers.append(Header("Content-Type", "application/json"))
    else:
        text = params["text"]
        if not isinstance(text, str):
            raise RpcError(-32602, "text body must be a string")
        encoded = text.encode("utf-8")
    if len(encoded) > MAX_INLINE_REQUEST_BYTES:
        raise RpcError(-32602, f"inline request body exceeds {MAX_INLINE_REQUEST_BYTES} bytes; use a pipe transfer")
    return encoded, out_headers


def _require_session(peer):
    session = peer.session()
    if session is None or not session.registered.is_set():
        raise RpcError(-32004, "gadget session is not registered", {"kind": "unavailable"})
    return session


def _session_device_id(session) -> str:
    node_id = getattr(getattr(session, "_device", None), "node_id", None)
    if not isinstance(node_id, str) or not node_id.strip():
        raise RpcError(-32004, "registered session has no device identity", {"kind": "unavailable"})
    return node_id


def _safe_error_summary(exc: BaseException) -> str:
    if isinstance(exc, (HTTPStatusError, HttpStreamError)):
        return f"HTTP {exc.status}"
    if isinstance(exc, TimeoutError):
        return "timed out"
    if isinstance(exc, BufferError):
        return "buffer limit exceeded"
    if isinstance(exc, ConnectionError):
        return "upstream connection closed"
    return type(exc).__name__


class _PeerState:
    def __init__(self) -> None:
        self.next_stream_num = 0
        self.opening_streams = 0
        self.streams: dict[str, _ManagedStream] = {}
        self.next_call_num = 0
        self.active_calls: dict[str, _ManagedCall] = {}
        self.finished_calls: dict[str, _ManagedCall] = {}


_PEER_STATES: weakref.WeakKeyDictionary = weakref.WeakKeyDictionary()


def _peer_state(peer) -> _PeerState:
    state = _PEER_STATES.get(peer)
    if state is None:
        state = _PeerState()
        _PEER_STATES[peer] = state
    return state


class _ManagedStream:
    def __init__(self, handle: str, stream, service: str, method: str, path: str, state: _PeerState) -> None:
        self.handle = handle
        self.stream = stream
        self.service = service
        self.method = method
        self.path = path
        self._state = state
        self.reader_active = False
        self.closed = False
        self.done_event = asyncio.Event()
        self.close_lock = asyncio.Lock()

    async def close(self) -> None:
        async with self.close_lock:
            if self.closed:
                return
            self.closed = True
            self._state.streams.pop(self.handle, None)
            self.done_event.set()
            try:
                await asyncio.wait_for(_close_stream(self.stream), STREAM_CLOSE_TIMEOUT_S)
            except Exception:
                pass


class _CallInputSource:
    """Bounded async PCM16LE mono 24 kHz frame source fed by call.input pipe transfers."""

    def __init__(self, max_bytes: int = MAX_CALL_INPUT_BYTES) -> None:
        self._max_bytes = max_bytes
        self._frames: deque[bytes] = deque()
        self._buffered_bytes = 0
        self._eof = False
        self._closed = False
        self._available = asyncio.Event()

    def push_pcm(self, pcm: bytes, *, eof: bool = False, trailing_silence_ms: int = 0) -> dict:
        if self._closed:
            raise ValueError("call has ended")
        if self._eof:
            raise ValueError("call input already closed at EOF")
        if len(pcm) % 2:
            raise ValueError("PCM input must contain whole 16-bit samples")
        silence_bytes = (trailing_silence_ms * SAMPLE_RATE // 1000) * 2 if trailing_silence_ms else 0
        total_new = len(pcm) + silence_bytes
        if self._buffered_bytes + total_new > self._max_bytes:
            raise BufferError("call input buffer limit exceeded")

        frames = 0
        for offset in range(0, len(pcm), FRAME_BYTES):
            chunk = pcm[offset:offset + FRAME_BYTES]
            self._frames.append(chunk)
            self._buffered_bytes += len(chunk)
            frames += 1
        remaining = silence_bytes
        while remaining > 0:
            take = min(remaining, FRAME_BYTES)
            self._frames.append(b"\0" * take)
            self._buffered_bytes += take
            remaining -= take
            frames += 1
        if eof:
            self._eof = True
        self._available.set()
        return {
            "bytes": len(pcm),
            "samples": len(pcm) // 2,
            "trailing_silence_bytes": silence_bytes,
            "frames": frames,
            "eof": eof,
        }

    def close(self) -> None:
        self._closed = True
        self._frames.clear()
        self._buffered_bytes = 0
        self._available.set()

    def __aiter__(self):
        return self

    async def __anext__(self) -> bytes:
        while True:
            if self._frames:
                frame = self._frames.popleft()
                self._buffered_bytes -= len(frame)
                return frame
            if self._closed or self._eof:
                raise StopAsyncIteration
            self._available.clear()
            await self._available.wait()


class _CallOutputSink:
    """Nonblocking VoiceCall output sink draining PCM16LE mono 24 kHz to a download pipe."""

    def __init__(self, *, capture: bool, max_bytes: int = MAX_CALL_OUTPUT_BYTES) -> None:
        self.capture = capture
        self._max_bytes = max_bytes
        self._chunks: deque[bytes] = deque()
        self._buffered_bytes = 0
        self._eof = False
        self._closed = False
        self._available = asyncio.Event()
        self.total_written = 0

    def write(self, pcm: bytes) -> None:
        self.total_written += len(pcm)
        if not self.capture or self._closed or not pcm:
            return
        if self._buffered_bytes + len(pcm) > self._max_bytes:
            raise BufferError("call output buffer full")
        self._chunks.append(bytes(pcm))
        self._buffered_bytes += len(pcm)
        self._available.set()

    def flush(self) -> None:
        # Matches WavAudio: already delivered samples cannot be un-written;
        # VoiceCall discards its own playback queue before calling flush().
        pass

    def finish(self) -> None:
        self._eof = True
        self._available.set()

    def close(self) -> None:
        self._closed = True
        self._eof = True
        self._chunks.clear()
        self._buffered_bytes = 0
        self._available.set()

    async def drain(self, write) -> int:
        sent = 0
        while True:
            if self._chunks:
                chunk = self._chunks.popleft()
                self._buffered_bytes -= len(chunk)
                await write(chunk)
                sent += len(chunk)
                continue
            if self._eof:
                return sent
            self._available.clear()
            await self._available.wait()


def _serialize_voice_event(event) -> dict:
    if isinstance(event, ResponseStarted):
        return {"type": "response_started", "response_id": event.response_id}
    if isinstance(event, TranscriptDelta):
        return {"type": "transcript_delta", "response_id": event.response_id, "text": event.text}
    if isinstance(event, TranscriptDone):
        return {"type": "transcript_done", "response_id": event.response_id, "text": event.text}
    if isinstance(event, ResponseDone):
        return {"type": "response_done", "response_id": event.response_id, "status": event.status}
    if isinstance(event, AudioChunk):
        # Never carry binary PCM in JSON-RPC control frames; audio goes via call.output pipe.
        return {
            "type": "audio_chunk",
            "response_id": event.response_id,
            "offset": event.offset,
            "bytes": len(event.pcm),
            "samples": len(event.pcm) // 2,
            "sample_rate": SAMPLE_RATE,
        }
    if isinstance(event, Working):
        return {"type": "working", "working": event.working}
    if isinstance(event, PlaybackFlushed):
        return {"type": "playback_flushed", "response_ids": list(event.response_ids)}
    return {"type": type(event).__name__}


class _ManagedCall:
    def __init__(
        self,
        handle: str,
        call: VoiceCall,
        source: _CallInputSource,
        output: _CallOutputSink,
        event_queue: asyncio.Queue,
        state: _PeerState,
    ) -> None:
        self.handle = handle
        self.call = call
        self.source = source
        self.output = output
        self.event_queue = event_queue
        self._state = state
        self.done = asyncio.Event()
        self.end_requested = False
        self.reason = ""
        self.error: Exception | None = None
        self.error_summary: str | None = None
        self.output_reader_active = False
        self.run_task: asyncio.Task | None = None
        self.notify_task: asyncio.Task | None = None

    def summary(self) -> dict:
        result = {
            "call": self.handle,
            "call_id": self.call.call_id,
            "session_id": self.call.session_id,
            "thread_id": self.call.thread_id,
            "reason": self.reason or self.call.reason or "ended",
            "ok": self.error is None,
            "end_call_acknowledged": self.call.end_call_acknowledged,
            "media_drain_incomplete": self.call.media_drain_incomplete,
            "advisory_error_count": self.call.advisory_error_count,
            "cleanup_cancelled": self.call.cleanup_cancelled,
            "cleanup_error": (
                type(self.call.cleanup_error).__name__ if self.call.cleanup_error is not None else None
            ),
        }
        if self.end_requested and not self.call.end_call_acknowledged:
            result.update(ok=False, kind="outcome_unknown", error="end-call acknowledgement missing")
        if self.error_summary is not None:
            result["error"] = self.error_summary
        return result


def _decode_wav_pcm(wav_bytes: bytes) -> bytes:
    try:
        with wave.open(io.BytesIO(wav_bytes), "rb") as reader:
            fmt = (
                reader.getnchannels(),
                reader.getsampwidth(),
                reader.getframerate(),
                reader.getcomptype(),
            )
            if fmt != (1, 2, SAMPLE_RATE, "NONE"):
                raise ValueError("input WAV must be uncompressed PCM16LE mono 24 kHz")
            pcm = reader.readframes(reader.getnframes())
    except (wave.Error, EOFError, OSError):
        raise ValueError("invalid WAV audio data") from None
    if len(pcm) % 2:
        raise ValueError("input WAV contains incomplete PCM16LE sample")
    return pcm


def _get_stream(peer, params: dict) -> _ManagedStream:
    handle = params.get("stream")
    if not isinstance(handle, str) or not handle:
        raise RpcError(-32602, "stream handle must be a non-empty string")
    managed = _peer_state(peer).streams.get(handle)
    if managed is None or managed.closed:
        raise RpcError(-32004, f"unknown or closed stream: {handle}", {"kind": "invalid_target"})
    return managed


def _get_call(peer, params: dict, *, allow_finished: bool = False) -> _ManagedCall:
    handle = params.get("call")
    if not isinstance(handle, str) or not handle:
        raise RpcError(-32602, "call handle must be a non-empty string")
    state = _peer_state(peer)
    managed = state.active_calls.get(handle)
    if managed is None and allow_finished:
        managed = state.finished_calls.get(handle)
    if managed is None:
        raise RpcError(-32004, f"unknown call: {handle}", {"kind": "invalid_target"})
    return managed


async def _handle_vm_request(peer, rid, params: dict) -> None:
    service, verb, path, headers, rule = validate_vm_request(
        params.get("service"),
        params.get("method", "GET"),
        params.get("path"),
        params.get("headers"),
        mode="request",
    )
    timeout = _validate_timeout(params.get("timeout"), REQUEST_TIMEOUT_S, maximum=MAX_REQUEST_TIMEOUT_S)
    body, headers = _encode_control_body(params, rule, headers)
    session = _require_session(peer)
    mutating = verb != "GET"
    try:
        reply = await _uninterrupted(session.request(
            verb,
            path,
            body,
            headers=headers or None,
            timeout=timeout,
            service=service,
        ))
    except TimeoutError:
        kind = "outcome_unknown" if mutating else "timeout"
        raise RpcError(-32000, "VM request timed out", {"kind": kind}) from None
    except Exception as exc:
        kind = "outcome_unknown" if mutating else "upstream_error"
        raise RpcError(-32000, f"VM request failed: {_safe_error_summary(exc)}", {"kind": kind}) from None
    await peer.reply(
        rid,
        {
            "ok": bool(reply.get("ok")),
            "status": int(reply.get("status", 0)),
            "response": reply.get("response"),
            "service": service,
            "method": verb,
            "path": path,
        },
    )


async def _handle_vm_stream_open(peer, rid, params: dict) -> None:
    state = _peer_state(peer)
    if len(state.streams) + state.opening_streams >= MAX_PEER_STREAMS:
        raise RpcError(-32010, "too many open VM streams on this connection", {"kind": "limit"})
    service, verb, path, headers, rule = validate_vm_request(
        params.get("service"),
        params.get("method", "GET"),
        params.get("path"),
        params.get("headers"),
        mode="stream_request",
    )
    if rule.multipart and not any(h.key.lower() == "content-type" for h in headers):
        raise RpcError(-32602, "multipart Content-Type header is required for /fs/upload")
    max_buffer_bytes = _validate_positive_int(
        params.get("max_buffer_bytes"),
        "max_buffer_bytes",
        default=MAX_BUFFER_BYTES,
        maximum=MAX_TTS_BUFFER_BYTES,
    )
    max_buffer_chunks = _validate_positive_int(
        params.get("max_buffer_chunks"),
        "max_buffer_chunks",
        default=MAX_BUFFER_CHUNKS,
        maximum=4096,
    )
    session = _require_session(peer)
    state.opening_streams += 1
    try:
        stream = await _uninterrupted(session.stream_request(
            verb,
            path,
            headers=headers or None,
            max_buffer_bytes=max_buffer_bytes,
            max_buffer_chunks=max_buffer_chunks,
        ), discard=_close_stream)
    except Exception as exc:
        kind = "outcome_unknown" if verb != "GET" else "upstream_error"
        raise RpcError(-32000, f"failed to open VM stream: {_safe_error_summary(exc)}", {"kind": kind}) from None
    finally:
        state.opening_streams -= 1

    state.next_stream_num += 1
    handle = f"s{state.next_stream_num}"
    managed = _ManagedStream(handle, stream, service, verb, path, state)
    state.streams[handle] = managed

    started = asyncio.Event()

    async def _guard_stream():
        try:
            started.set()
            await managed.done_event.wait()
        finally:
            await managed.close()

    try:
        peer.spawn(_guard_stream())
        await started.wait()
    except BaseException:
        await managed.close()
        raise
    await peer.reply(
        rid,
        {
            "stream": handle,
            "service": service,
            "method": verb,
            "path": path,
        },
    )


async def _handle_vm_stream_send(peer, rid, params: dict) -> None:
    managed = _get_stream(peer, params)
    for forbidden in ("body", "body_b64", "body_bytes", "data", "data_b64"):
        if forbidden in params and params[forbidden] is not None:
            raise RpcError(-32602, f"{forbidden} is not permitted in control frames; use vm.stream.write pipe")
    end_body = _validate_bool(params.get("end_body"), "end_body", default=False)
    has_text = "text" in params and params["text"] is not None
    has_json = "json" in params and params["json"] is not None
    has_ndjson = "ndjson" in params and params["ndjson"] is not None
    if int(has_text) + int(has_json) + int(has_ndjson) != 1:
        raise RpcError(-32602, "provide exactly one of text, json, or ndjson")

    if has_text:
        if not isinstance(params["text"], str):
            raise RpcError(-32602, "text must be a string")
        payload = params["text"].encode("utf-8")
    elif has_json:
        try:
            payload = json.dumps(params["json"], allow_nan=False, separators=(",", ":")).encode("utf-8")
        except (TypeError, ValueError, RecursionError):
            raise RpcError(-32602, "invalid json payload") from None
    else:
        if not isinstance(params["ndjson"], dict):
            raise RpcError(-32602, "ndjson record must be a JSON object")
        try:
            payload = json.dumps(params["ndjson"], allow_nan=False, separators=(",", ":")).encode("utf-8") + b"\n"
        except (TypeError, ValueError, RecursionError):
            raise RpcError(-32602, "invalid ndjson payload") from None

    if len(payload) > MAX_SEND_BYTES:
        raise RpcError(-32602, f"stream chunk exceeds {MAX_SEND_BYTES} bytes")
    mutating = managed.method != "GET"
    try:
        await _uninterrupted(managed.stream.send_body(payload, end_body=end_body))
    except ValueError as exc:
        raise RpcError(-32010, str(exc), {"kind": "invalid_state"}) from None
    except Exception as exc:
        kind = "outcome_unknown" if mutating else "upstream_error"
        raise RpcError(-32000, f"stream send failed: {_safe_error_summary(exc)}", {"kind": kind}) from None
    await peer.reply(rid, {"stream": managed.handle, "bytes": len(payload), "end_body": end_body})


async def _handle_vm_stream_half_close(peer, rid, params: dict) -> None:
    managed = _get_stream(peer, params)
    mutating = managed.method != "GET"
    try:
        await _uninterrupted(managed.stream.half_close())
    except Exception as exc:
        kind = "outcome_unknown" if mutating else "upstream_error"
        raise RpcError(-32000, f"stream half_close failed: {_safe_error_summary(exc)}", {"kind": kind}) from None
    await peer.reply(rid, {"stream": managed.handle, "half_closed": True})


async def _handle_vm_stream_wait_response(peer, rid, params: dict) -> None:
    managed = _get_stream(peer, params)
    timeout = _validate_timeout(params.get("timeout"), REQUEST_TIMEOUT_S, maximum=MAX_REQUEST_TIMEOUT_S)
    mutating = managed.method != "GET"
    try:
        status = await asyncio.wait_for(managed.stream.wait_response(), timeout)
    except HTTPStatusError as exc:
        await peer.reply(
            rid,
            {
                "stream": managed.handle,
                "ok": False,
                "status": exc.status,
                "headers": _serialize_headers(managed.stream.headers),
            },
        )
        return
    except TimeoutError:
        kind = "outcome_unknown" if mutating else "timeout"
        raise RpcError(-32000, "waiting for response head timed out", {"kind": kind}) from None
    except Exception as exc:
        kind = "outcome_unknown" if mutating else "upstream_error"
        raise RpcError(-32000, f"stream response failed: {_safe_error_summary(exc)}", {"kind": kind}) from None
    await peer.reply(
        rid,
        {
            "stream": managed.handle,
            "ok": True,
            "status": status,
            "headers": _serialize_headers(managed.stream.headers),
        },
    )


async def _handle_vm_stream_ndjson(peer, rid, params: dict) -> None:
    managed = _get_stream(peer, params)
    if managed.reader_active:
        raise RpcError(-32010, "stream already has an active reader", {"kind": "busy"})
    max_line_bytes = _validate_positive_int(
        params.get("max_line_bytes"),
        "max_line_bytes",
        default=MAX_LINE_BYTES,
        maximum=MAX_LINE_BYTES,
    )
    timeout = _validate_timeout(params.get("timeout"), REQUEST_TIMEOUT_S, maximum=MAX_REQUEST_TIMEOUT_S)
    mutating = managed.method != "GET"
    managed.reader_active = True
    try:
        status = managed.stream.status
        if status is None:
            status = await asyncio.wait_for(managed.stream.wait_response(), timeout)
        elif not 200 <= status < 300:
            raise HTTPStatusError(status, b"")
    except asyncio.CancelledError:
        managed.reader_active = False
        raise
    except HTTPStatusError as exc:
        managed.reader_active = False
        raise RpcError(
            -32000,
            f"stream refused: HTTP {exc.status}",
            {"kind": "outcome_unknown" if mutating and exc.status >= 500 else "upstream_error",
             "status": exc.status, "headers": _serialize_headers(managed.stream.headers)},
        ) from None
    except TimeoutError:
        managed.reader_active = False
        kind = "outcome_unknown" if mutating else "timeout"
        raise RpcError(-32000, "waiting for stream response timed out", {"kind": kind}) from None
    except Exception as exc:
        managed.reader_active = False
        kind = "outcome_unknown" if mutating else "upstream_error"
        raise RpcError(-32000, f"stream response failed: {_safe_error_summary(exc)}", {"kind": kind}) from None

    async def _pump_ndjson():
        count = 0
        error_text = None
        try:
            async for record in read_ndjson(managed.stream, max_line_bytes=max_line_bytes):
                count += 1
                await peer.notify("vm.stream.event", {"stream": managed.handle, "record": record})
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            error_text = _safe_error_summary(exc)
        finally:
            managed.reader_active = False
        with contextlib.suppress(Exception):
            payload = {"stream": managed.handle, "ok": error_text is None, "records": count}
            if error_text is not None:
                payload["error"] = error_text
            await peer.notify("vm.stream.ended", payload)

    await peer.reply(
        rid,
        {
            "stream": managed.handle,
            "ok": True,
            "status": status,
            "headers": _serialize_headers(managed.stream.headers),
            "streaming": True,
        },
    )
    peer.spawn(_pump_ndjson())


async def _handle_vm_stream_close(peer, rid, params: dict) -> None:
    handle = params.get("stream")
    if not isinstance(handle, str) or not handle:
        raise RpcError(-32602, "stream handle must be a non-empty string")
    managed = _peer_state(peer).streams.get(handle)
    if managed is None:
        raise RpcError(-32004, f"unknown stream: {handle}", {"kind": "invalid_target"})
    await managed.close()
    await peer.reply(rid, {"stream": handle, "closed": True})


async def _handle_call_capabilities(peer, rid, params: dict) -> None:
    if params:
        raise RpcError(-32602, "call.capabilities expects empty params")
    await peer.reply(
        rid,
        {
            "realtime_voice": {
                "supported": True,
                "interactive_audio": False,
                "pcm": {
                    "encoding": "pcm_s16le",
                    "sample_rate": SAMPLE_RATE,
                    "channels": 1,
                    "sample_width": 2,
                    "frame_samples": FRAME_SAMPLES,
                    "frame_bytes": FRAME_BYTES,
                    "max_input_transfer_bytes": MAX_UPLOAD_BYTES,
                    "max_pcm_chunk_bytes": MAX_PCM_TRANSFER_BYTES,
                },
                "features": {
                    "barge_in": True,
                    "explicit_end": True,
                    "structured_events": True,
                    "half_duplex_default": True,
                    "wav_input": True,
                    "pipe_binary_io": True,
                },
            },
            "operations": sorted(OPERATIONS),
            "transfers": dict(TRANSFER_DIRECTIONS),
            "helpers": HELPER_MAP,
            "optional_dependencies": optional_dependencies(),
        },
    )


async def _handle_call_start(peer, rid, params: dict) -> None:
    state = _peer_state(peer)
    if len(state.active_calls) >= MAX_PEER_CALLS:
        raise RpcError(-32010, "a realtime voice call is already active on this connection", {"kind": "busy"})

    thread_id = params.get("thread_id")
    if thread_id is not None and (not isinstance(thread_id, str) or not thread_id.strip() or len(thread_id) > 128):
        raise RpcError(-32602, "thread_id must be a non-empty string up to 128 chars")
    half_duplex = _validate_bool(params.get("half_duplex"), "half_duplex", default=True)
    mic_threshold = _validate_nonneg_int(params.get("mic_threshold"), "mic_threshold", default=0, maximum=32767)
    idle_timeout = _validate_timeout(params.get("idle_timeout"), 45.0, maximum=MAX_CALL_TIMEOUT_S)
    overall_timeout = _validate_timeout(params.get("overall_timeout"), 300.0, maximum=MAX_CALL_TIMEOUT_S)
    ready_timeout = _validate_timeout(params.get("ready_timeout"), float(READY_TIMEOUT_S), maximum=MAX_REQUEST_TIMEOUT_S)
    cleanup_timeout = _validate_timeout(params.get("cleanup_timeout"), 10.0, maximum=MAX_CLEANUP_TIMEOUT_S)
    speech_timeout = (
        None
        if params.get("speech_timeout") is None
        else _validate_timeout(params.get("speech_timeout"), 5.0, maximum=MAX_CALL_TIMEOUT_S)
    )
    speech_after_bytes = _validate_nonneg_int(
        params.get("speech_after_bytes"),
        "speech_after_bytes",
        default=0,
        maximum=MAX_CALL_INPUT_BYTES,
    )
    realtime_input = _validate_bool(params.get("realtime_input"), "realtime_input", default=False)
    emit_events = _validate_bool(params.get("emit_events"), "emit_events", default=True)
    capture_output = _validate_bool(params.get("capture_output"), "capture_output", default=True)
    wait_ready = _validate_bool(params.get("wait_ready"), "wait_ready", default=True)

    session = _require_session(peer)
    device_id = _session_device_id(session)

    state.next_call_num += 1
    handle = f"call{state.next_call_num}"
    event_queue: asyncio.Queue = asyncio.Queue(maxsize=MAX_CALL_EVENTS)
    source = _CallInputSource()
    output = _CallOutputSink(capture=capture_output)
    managed_ref: list[_ManagedCall] = []

    def on_event(event) -> None:
        if not managed_ref:
            return
        managed_call = managed_ref[0]
        payload = {"call": handle, "call_id": managed_call.call.call_id, **_serialize_voice_event(event)}
        try:
            event_queue.put_nowait(("call.event", payload))
        except asyncio.QueueFull:
            raise BufferError("call event queue full") from None

    call = VoiceCall(
        session,
        device_id=device_id,
        thread_id=thread_id,
        half_duplex=half_duplex,
        mic_threshold=mic_threshold,
        idle_timeout=idle_timeout,
        overall_timeout=overall_timeout,
        ready_timeout=ready_timeout,
        cleanup_timeout=cleanup_timeout,
        speech_timeout=speech_timeout,
        speech_after_bytes=speech_after_bytes,
        on_event=on_event if emit_events else None,
    )
    managed = _ManagedCall(handle, call, source, output, event_queue, state)
    managed_ref.append(managed)
    state.active_calls[handle] = managed

    reply_sent = asyncio.Event()

    async def _pump_notifications() -> None:
        await reply_sent.wait()
        while True:
            item = await event_queue.get()
            if item is None:
                return
            notify_method, notify_params = item
            await peer.notify(notify_method, notify_params)

    run_started = asyncio.Event()

    async def _run_call() -> None:
        disconnected = False
        try:
            run_started.set()
            managed.reason = await call.run(source, output, realtime_input=realtime_input)
        except asyncio.CancelledError:
            if managed.end_requested:
                managed.reason = "client_end"
            else:
                disconnected = True
                managed.reason = "disconnected"
                raise
        except Exception as exc:
            managed.reason = "error"
            managed.error = exc
            managed.error_summary = _safe_error_summary(exc)
        finally:
            source.close()
            output.finish()
            state.active_calls.pop(handle, None)
            if reply_sent.is_set():
                state.finished_calls[handle] = managed
                while len(state.finished_calls) > MAX_FINISHED_CALLS:
                    oldest = next(iter(state.finished_calls))
                    state.finished_calls.pop(oldest, None)
            managed.done.set()
            if not disconnected and reply_sent.is_set():
                try:
                    await asyncio.wait_for(event_queue.put(("call.ended", managed.summary())), 2.0)
                    await asyncio.wait_for(event_queue.put(None), 1.0)
                except Exception:
                    pass

    managed.notify_task = peer.spawn(_pump_notifications())
    managed.run_task = peer.spawn(_run_call())
    await run_started.wait()

    if wait_ready:
        ready_wait = asyncio.create_task(call.ready.wait())
        done_wait = asyncio.create_task(managed.done.wait())
        try:
            _, pending = await asyncio.wait(
                (ready_wait, done_wait),
                timeout=min(ready_timeout, overall_timeout) + 1.0,
                return_when=asyncio.FIRST_COMPLETED,
            )
            for task in pending:
                task.cancel()
            await asyncio.gather(*pending, return_exceptions=True)
        except BaseException:
            ready_wait.cancel()
            done_wait.cancel()
            await asyncio.gather(ready_wait, done_wait, return_exceptions=True)
            raise

        if not call.ready.is_set():
            if not managed.done.is_set():
                managed.end_requested = True
                managed.run_task.cancel()
                with contextlib.suppress(BaseException):
                    await asyncio.wait_for(managed.done.wait(), cleanup_timeout + 2.0)
            if managed.notify_task is not None and not managed.notify_task.done():
                managed.notify_task.cancel()
            summary = managed.summary()
            explicit_refusal = isinstance(managed.error, HTTPStatusError) and 400 <= managed.error.status < 500
            if explicit_refusal:
                kind = "denied" if managed.error.status in (401, 403) else "upstream_error"
            elif call._admission_sent and not call.end_call_acknowledged:
                kind = "outcome_unknown"
            else:
                kind = "upstream_error"
            raise RpcError(
                -32000,
                f"voice call failed before readiness: {summary.get('error') or summary['reason']}",
                {"kind": kind, "call_id": call.call_id, "end_call_acknowledged": call.end_call_acknowledged},
            )

    await peer.reply(
        rid,
        {
            "call": handle,
            "call_id": call.call_id,
            "session_id": call.session_id,
            "thread_id": call.thread_id,
            "ready": call.ready.is_set(),
            "sample_rate": SAMPLE_RATE,
            "channels": 1,
            "sample_width": 2,
            "frame_samples": FRAME_SAMPLES,
            "half_duplex": call.half_duplex,
            "capture_output": capture_output,
        },
    )
    reply_sent.set()
    if managed.done.is_set():
        state.finished_calls[handle] = managed
        with contextlib.suppress(Exception):
            await asyncio.wait_for(event_queue.put(("call.ended", managed.summary())), 1.0)
            await asyncio.wait_for(event_queue.put(None), 1.0)


async def _handle_call_barge_in(peer, rid, params: dict) -> None:
    managed = _get_call(peer, params, allow_finished=False)
    if not managed.call.ready.is_set():
        raise RpcError(-32010, "call is not ready for barge-in", {"kind": "invalid_state"})
    try:
        await _uninterrupted(managed.call.barge_in())
    except (TimeoutError, ConnectionError, OSError) as exc:
        raise RpcError(-32000, f"barge-in interrupted: {_safe_error_summary(exc)}", {"kind": "outcome_unknown"}) from None
    except Exception as exc:
        raise RpcError(-32000, f"barge-in failed: {_safe_error_summary(exc)}", {"kind": "upstream_error"}) from None
    await peer.reply(rid, {"call": managed.handle, "call_id": managed.call.call_id, "ok": True})


async def _handle_call_end(peer, rid, params: dict) -> None:
    managed = _get_call(peer, params, allow_finished=True)
    if not managed.done.is_set():
        managed.end_requested = True
        if managed.run_task is not None and not managed.run_task.done():
            managed.run_task.cancel()
        try:
            await asyncio.wait_for(managed.done.wait(), managed.call.cleanup_timeout + 5.0)
        except TimeoutError:
            kind = "timeout" if managed.call.end_call_acknowledged else "outcome_unknown"
            raise RpcError(-32000, "call cleanup timed out", {"kind": kind}) from None
    await peer.reply(rid, managed.summary())


_HANDLERS = {
    "vm.request": _handle_vm_request,
    "vm.stream.open": _handle_vm_stream_open,
    "vm.stream.send": _handle_vm_stream_send,
    "vm.stream.half_close": _handle_vm_stream_half_close,
    "vm.stream.wait_response": _handle_vm_stream_wait_response,
    "vm.stream.ndjson": _handle_vm_stream_ndjson,
    "vm.stream.close": _handle_vm_stream_close,
    "call.start": _handle_call_start,
    "call.barge_in": _handle_call_barge_in,
    "call.end": _handle_call_end,
    "call.capabilities": _handle_call_capabilities,
}


async def handle(peer, rid, method: str, params) -> None:
    """Dispatch one ordinary extras RPC operation and send the peer reply."""
    if not isinstance(params, dict):
        raise RpcError(-32602, "expected an object for params")
    handler = _HANDLERS.get(method)
    if handler is None:
        raise RpcError(-32601, f"unknown method: {method}")
    await handler(peer, rid, params)


async def download(peer, params: dict, write) -> dict:
    """Execute one pipe-backed download transfer (read direction)."""
    try:
        return await _download_impl(peer, params, write)
    except RpcError as exc:
        raise ValueError(str(exc)) from None


async def _download_impl(peer, params: dict, write) -> dict:
    if not isinstance(params, dict):
        raise RpcError(-32602, "expected an object for transfer params")
    op = params.get("op")
    if op == "vm.http.download":
        service, verb, path, headers, rule = validate_vm_request(
            params.get("service"),
            params.get("method", "GET"),
            params.get("path"),
            params.get("headers"),
            mode="stream_http",
        )
        body, headers = _encode_control_body(params, rule, headers)
        max_buffer_bytes = _validate_positive_int(
            params.get("max_buffer_bytes"),
            "max_buffer_bytes",
            default=MAX_STREAM_BUFFER_BYTES,
            maximum=MAX_TTS_BUFFER_BYTES,
        )
        max_bytes = _validate_positive_int(
            params.get("max_bytes"),
            "max_bytes",
            default=MAX_DOWNLOAD_BYTES,
            maximum=MAX_DOWNLOAD_BYTES,
        )
        session = _require_session(peer)
        total = 0
        async with session.stream_http(
            verb,
            path,
            body,
            headers=headers,
            max_buffer_bytes=max_buffer_bytes,
        ) as stream:
            status = stream.status
            resp_headers = _serialize_headers(stream.headers)
            async for chunk in stream:
                total += len(chunk)
                if total > max_bytes:
                    raise BufferError("download exceeded byte limit")
                await write(chunk)
        return {
            "ok": 200 <= status < 300,
            "status": status,
            "headers": resp_headers,
            "service": service,
            "method": verb,
            "path": path,
            "bytes": total,
        }

    if op == "vm.stream.read":
        managed = _get_stream(peer, params)
        if managed.reader_active:
            raise RpcError(-32010, "stream already has an active reader", {"kind": "busy"})
        max_bytes = _validate_positive_int(
            params.get("max_bytes"),
            "max_bytes",
            default=MAX_DOWNLOAD_BYTES,
            maximum=MAX_DOWNLOAD_BYTES,
        )
        timeout = _validate_timeout(params.get("timeout"), REQUEST_TIMEOUT_S, maximum=MAX_REQUEST_TIMEOUT_S)
        managed.reader_active = True
        total = 0
        try:
            if managed.stream.status is None:
                try:
                    status = await asyncio.wait_for(managed.stream.wait_response(), timeout)
                    ok = True
                except HTTPStatusError as exc:
                    status = exc.status
                    ok = False
                    if exc.body:
                        if len(exc.body) > max_bytes:
                            raise BufferError("download exceeded byte limit") from None
                        await write(exc.body)
                        total += len(exc.body)
                    return {
                        "stream": managed.handle,
                        "ok": ok,
                        "status": status,
                        "headers": _serialize_headers(managed.stream.headers),
                        "bytes": total,
                    }
            else:
                status = managed.stream.status
                ok = 200 <= status < 300

            async for chunk in managed.stream:
                total += len(chunk)
                if total > max_bytes:
                    raise BufferError("download exceeded byte limit")
                await write(chunk)
            return {
                "stream": managed.handle,
                "ok": ok,
                "status": status,
                "headers": _serialize_headers(managed.stream.headers),
                "bytes": total,
            }
        finally:
            managed.reader_active = False

    if op == "call.output":
        managed = _get_call(peer, params, allow_finished=True)
        fmt = params.get("format", "pcm16le")
        if fmt != "pcm16le":
            raise RpcError(-32602, "call.output supports format 'pcm16le' only")
        if not managed.output.capture:
            raise RpcError(-32010, "call was started with capture_output=false", {"kind": "invalid_state"})
        if managed.output_reader_active:
            raise RpcError(-32010, "call.output already has an active reader", {"kind": "busy"})
        managed.output_reader_active = True
        try:
            sent = await managed.output.drain(write)
        finally:
            managed.output_reader_active = False
        return {
            "ok": managed.error is None,
            "call": managed.handle,
            "call_id": managed.call.call_id,
            "format": "pcm16le",
            "sample_rate": SAMPLE_RATE,
            "channels": 1,
            "sample_width": 2,
            "bytes": sent,
            "reason": managed.reason or managed.call.reason,
            "end_call_acknowledged": managed.call.end_call_acknowledged,
        }

    raise RpcError(-32601, f"unknown download transfer op: {op}")


async def upload(peer, params: dict, data: bytes) -> dict:
    """Map local validation and confirmed refusals to definite transfer failures."""
    try:
        return await _upload_impl(peer, params, data)
    except RpcError as exc:
        if exc.data and exc.data.get("kind") in {"rejected", "denied", "outcome_unknown"}:
            raise
        raise RpcError(exc.code, str(exc), {"kind": "invalid_target"}) from exc


async def _upload_impl(peer, params: dict, data: bytes) -> dict:
    if not isinstance(params, dict):
        raise RpcError(-32602, "expected an object for transfer params")
    if not isinstance(data, (bytes, bytearray)):
        raise RpcError(-32602, "upload data must be bytes")
    raw = bytes(data)
    op = params.get("op")

    if op == "vm.request.upload":
        if len(raw) > MAX_UPLOAD_BYTES:
            raise RpcError(-32602, f"upload exceeds {MAX_UPLOAD_BYTES}-byte limit")
        service, verb, path, headers, rule = validate_vm_request(
            params.get("service"),
            params.get("method", "POST"),
            params.get("path"),
            params.get("headers"),
            mode="request_upload",
        )
        if rule.multipart and not any(h.key.lower() == "content-type" for h in headers):
            raise RpcError(-32602, "multipart Content-Type header is required for /fs/upload")
        timeout = _validate_timeout(params.get("timeout"), REQUEST_TIMEOUT_S, maximum=MAX_REQUEST_TIMEOUT_S)
        session = _require_session(peer)
        # Let TimeoutError / ConnectionError / OSError propagate so transfers.py
        # reports outcome_unknown when upload bytes may have reached the VM.
        reply = await _uninterrupted(session.request(
            verb,
            path,
            raw,
            headers=headers or None,
            timeout=timeout,
            service=service,
        ))
        status = reply.get("status")
        if type(status) is not int or not (200 <= status < 300 and reply.get("ok") is True):
            kind = "rejected" if type(status) is int and 400 <= status < 500 else "outcome_unknown"
            raise RpcError(-32000, f"unconfirmed VM upload (HTTP {status})", {"kind": kind})
        return {
            "ok": True,
            "status": status,
            "response": reply.get("response"),
            "service": service,
            "method": verb,
            "path": path,
            "bytes": len(raw),
        }

    if op == "vm.stream.write":
        if len(raw) > MAX_UPLOAD_BYTES:
            raise RpcError(-32602, f"stream upload exceeds {MAX_UPLOAD_BYTES}-byte limit")
        managed = _get_stream(peer, params)
        end_body = _validate_bool(params.get("end_body"), "end_body", default=False)
        if not raw:
            if end_body:
                await _uninterrupted(managed.stream.half_close())
        else:
            for offset in range(0, len(raw), MAX_SEND_BYTES):
                chunk = raw[offset:offset + MAX_SEND_BYTES]
                is_last = end_body and (offset + len(chunk) == len(raw))
                await _uninterrupted(managed.stream.send_body(chunk, end_body=is_last))
        return {"stream": managed.handle, "bytes": len(raw), "end_body": end_body}

    if op == "call.input":
        if len(raw) > MAX_UPLOAD_BYTES:
            raise RpcError(-32602, f"call input chunk exceeds {MAX_UPLOAD_BYTES}-byte limit")
        managed = _get_call(peer, params, allow_finished=False)
        fmt = params.get("format", "pcm16le")
        if fmt not in ("pcm16le", "wav"):
            raise RpcError(-32602, "call.input format must be 'pcm16le' or 'wav'")
        eof = _validate_bool(params.get("eof"), "eof", default=False)
        trailing_silence_ms = _validate_nonneg_int(
            params.get("trailing_silence_ms"),
            "trailing_silence_ms",
            default=0,
            maximum=MAX_TRAILING_SILENCE_MS,
        )
        try:
            pcm = _decode_wav_pcm(raw) if fmt == "wav" else raw
            pushed = managed.source.push_pcm(pcm, eof=eof, trailing_silence_ms=trailing_silence_ms)
        except (ValueError, BufferError) as exc:
            raise RpcError(-32602, str(exc), {"kind": "invalid_target"}) from exc
        return {"call": managed.handle, "call_id": managed.call.call_id, **pushed}

    raise RpcError(-32601, f"unknown upload transfer op: {op}")


# -- CLI parsers and runners --------------------------------------------------


def _parse_cli_headers(entries: list[str] | None) -> list[dict[str, str]]:
    headers: list[dict[str, str]] = []
    for entry in entries or ():
        if ":" not in entry:
            raise ValueError(f"header must use KEY:VALUE syntax: {entry!r}")
        key, value = entry.split(":", 1)
        headers.append({"key": key.strip(), "value": value.strip()})
    return headers


def _parse_cli_json(raw: str | None):
    if raw is None:
        return None
    try:
        return json.loads(raw)
    except ValueError as exc:
        raise ValueError(f"invalid JSON argument: {exc}") from None


def _print_json(obj) -> None:
    print(json.dumps(obj, separators=(",", ":")))


def _check_regular_input(path: Path) -> int:
    try:
        info = path.stat()
    except OSError as exc:
        raise ValueError(f"cannot read {path}: {exc.strerror or exc}") from None
    if not stat.S_ISREG(info.st_mode):
        raise ValueError(f"{path} is not a regular file")
    return info.st_size


def _check_new_output(path: Path) -> None:
    if os.path.lexists(path):
        raise ValueError(f"{path} already exists")
    parent = path.parent
    if not parent.is_dir():
        raise ValueError(f"{parent} is not a directory")
    if not os.access(parent, os.W_OK | os.X_OK):
        raise ValueError(f"{parent} is not writable")


async def _run_request_send(args, client) -> int:
    headers = _parse_cli_headers(args.header)
    if args.input is not None:
        size = _check_regular_input(Path(args.input))
        if size > MAX_UPLOAD_BYTES:
            raise ValueError(
                f"buffered upload exceeds {MAX_UPLOAD_BYTES}-byte transfer limit; use 'amused sdk request stream --input'"
            )
        params: dict = {
            "op": "vm.request.upload",
            "service": args.service,
            "method": args.method,
            "path": args.path,
            "expected_bytes": size,
        }
        if headers:
            params["headers"] = headers
        if args.timeout is not None:
            params["timeout"] = args.timeout
        terminal = await client.transfer(params, input_path=args.input)
        _print_json(terminal)
        result = terminal.get("result") if isinstance(terminal, dict) else None
        return 0 if terminal.get("status") == "completed" and isinstance(result, dict) and result.get("ok") else 1

    params = {
        "service": args.service,
        "method": args.method,
        "path": args.path,
    }
    if headers:
        params["headers"] = headers
    if args.json is not None:
        params["json"] = _parse_cli_json(args.json)
    if args.text is not None:
        params["text"] = args.text
    if args.timeout is not None:
        params["timeout"] = args.timeout
    result = await client.call("vm.request", params)
    _print_json(result)
    return 0 if isinstance(result, dict) and result.get("ok") else 1


async def _run_request_download(args, client) -> int:
    _check_new_output(Path(args.output))
    headers = _parse_cli_headers(args.header)
    params: dict = {
        "op": "vm.http.download",
        "service": "daemon",
        "method": args.method,
        "path": args.path,
    }
    if headers:
        params["headers"] = headers
    if args.json is not None:
        params["json"] = _parse_cli_json(args.json)
    if args.text is not None:
        params["text"] = args.text
    if args.max_buffer_bytes is not None:
        params["max_buffer_bytes"] = args.max_buffer_bytes
    terminal = await client.transfer(params, output_path=args.output)
    _print_json(terminal)
    result = terminal.get("result") if isinstance(terminal, dict) else None
    return 0 if terminal.get("status") == "completed" and isinstance(result, dict) and result.get("ok") else 1


async def _upload_stream_file(client, stream_id: str, input_path: Path, *, end_body: bool) -> dict:
    size = _check_regular_input(input_path)
    if size <= MAX_UPLOAD_BYTES:
        return await client.transfer(
            {"op": "vm.stream.write", "stream": stream_id, "end_body": end_body, "expected_bytes": size},
            input_path=str(input_path),
        )
    # Files larger than transfers.EXTRA_UPLOAD_LIMIT (1 MiB) stream across
    # sequential <= 1 MiB vm.stream.write transfers.
    last_terminal: dict = {}
    with tempfile.TemporaryDirectory(prefix=".amused-stream-in-") as tmp_dir:
        chunk_file = Path(tmp_dir) / "chunk.bin"
        with open(input_path, "rb") as src:
            remaining = size
            while remaining > 0:
                chunk = src.read(min(MAX_UPLOAD_BYTES, remaining))
                if not chunk:
                    raise OSError("unexpected EOF while reading stream input file")
                remaining -= len(chunk)
                chunk_file.write_bytes(chunk)
                try:
                    last_terminal = await client.transfer(
                        {
                            "op": "vm.stream.write",
                            "stream": stream_id,
                            "end_body": end_body and remaining == 0,
                            "expected_bytes": len(chunk),
                        },
                        input_path=str(chunk_file),
                    )
                finally:
                    chunk_file.unlink(missing_ok=True)
                if last_terminal.get("status") != "completed":
                    return last_terminal
    return last_terminal


async def _run_request_stream(args, client) -> int:
    if args.output is not None:
        _check_new_output(Path(args.output))
    if args.input is not None:
        _check_regular_input(Path(args.input))
    headers = _parse_cli_headers(args.header)
    open_params: dict = {
        "service": "daemon",
        "method": args.method,
        "path": args.path,
    }
    if headers:
        open_params["headers"] = headers
    if args.max_buffer_bytes is not None:
        open_params["max_buffer_bytes"] = args.max_buffer_bytes
    if args.max_buffer_chunks is not None:
        open_params["max_buffer_chunks"] = args.max_buffer_chunks

    opened = await client.call("vm.stream.open", open_params)
    stream_id = opened["stream"]
    end_body = not args.no_half_close
    try:
        if args.input is not None:
            upload_terminal = await _upload_stream_file(client, stream_id, Path(args.input), end_body=end_body)
            if upload_terminal.get("status") != "completed":
                _print_json(upload_terminal)
                return 1
        elif args.json is not None:
            await client.call(
                "vm.stream.send",
                {"stream": stream_id, "json": _parse_cli_json(args.json), "end_body": end_body},
            )
        elif args.text is not None:
            await client.call(
                "vm.stream.send",
                {"stream": stream_id, "text": args.text, "end_body": end_body},
            )
        elif end_body:
            await client.call("vm.stream.half_close", {"stream": stream_id})

        if args.ndjson:
            ndjson_params: dict = {"stream": stream_id}
            if args.max_line_bytes is not None:
                ndjson_params["max_line_bytes"] = args.max_line_bytes
            if args.timeout is not None:
                ndjson_params["timeout"] = args.timeout
            started = await client.call("vm.stream.ndjson", ndjson_params)
            # Preserve the JSON summary format while emitting records immediately.
            # A long subscription must not accumulate its history in the CLI.
            header = json.dumps(started, separators=(",", ":"))[:-1]
            sys.stdout.write(header + ("," if started else "") + '"records":[')
            first = True
            ended = {"stream": stream_id, "ok": False, "error": "interrupted"}
            try:
                while True:
                    envelope = await client.next_notification()
                    method = envelope.get("method")
                    nparams = envelope.get("params", {})
                    if nparams.get("stream") != stream_id:
                        continue
                    if method == "vm.stream.event":
                        if not first:
                            sys.stdout.write(",")
                        json.dump(nparams["record"], sys.stdout, separators=(",", ":"))
                        sys.stdout.flush()
                        first = False
                    elif method == "vm.stream.ended":
                        ended = nparams
                        break
            finally:
                sys.stdout.write('],"ended":' + json.dumps(ended, separators=(",", ":")) + "}\n")
            return 0 if ended.get("ok") else 1

        if args.output is not None:
            read_params: dict = {"op": "vm.stream.read", "stream": stream_id}
            if args.timeout is not None:
                read_params["timeout"] = args.timeout
            terminal = await client.transfer(read_params, output_path=args.output)
            _print_json(terminal)
            result = terminal.get("result") if isinstance(terminal, dict) else None
            return 0 if terminal.get("status") == "completed" and isinstance(result, dict) and result.get("ok") else 1

        wait_params: dict = {"stream": stream_id}
        if args.timeout is not None:
            wait_params["timeout"] = args.timeout
        response = await client.call("vm.stream.wait_response", wait_params)
        _print_json(response)
        return 0 if isinstance(response, dict) and response.get("ok") else 1
    finally:
        with contextlib.suppress(Exception):
            await client.call("vm.stream.close", {"stream": stream_id})


async def _run_call_capabilities(args, client) -> int:
    result = await client.call("call.capabilities", {})
    _print_json(result)
    return 0


def _validate_local_call_paths(in_path: Path, out_path: Path | None, *, is_wav_in: bool) -> int:
    size = _check_regular_input(in_path)
    if is_wav_in:
        try:
            with wave.open(str(in_path), "rb") as reader:
                if (
                    reader.getnchannels(),
                    reader.getsampwidth(),
                    reader.getframerate(),
                    reader.getcomptype(),
                ) != (1, 2, SAMPLE_RATE, "NONE"):
                    raise ValueError("input WAV must be uncompressed PCM16LE mono 24 kHz")
        except (wave.Error, EOFError, OSError) as exc:
            raise ValueError(f"invalid input WAV: {exc}") from None
    elif size % 2:
        raise ValueError("input PCM file must contain whole 16-bit samples")
    if out_path is not None:
        _check_new_output(out_path)
        if in_path.resolve() == out_path.resolve():
            raise ValueError("input and output audio paths must differ")
    return size


def _wrap_pcm_to_wav(pcm_path: Path, wav_path: Path, staging_dir: Path) -> None:
    staging = staging_dir / "reply.wav"
    try:
        with open(pcm_path, "rb") as src, open(staging, "wb") as raw_dst:
            with wave.open(raw_dst, "wb") as dst:
                dst.setparams((1, 2, SAMPLE_RATE, 0, "NONE", "not compressed"))
                while True:
                    chunk = src.read(65536)
                    if not chunk:
                        break
                    dst.writeframesraw(chunk)
            raw_dst.flush()
            os.fsync(raw_dst.fileno())
        os.chmod(staging, 0o600)
        # link(2) publishes atomically and refuses to overwrite an existing file.
        os.link(staging, wav_path)
    finally:
        with contextlib.suppress(OSError):
            staging.unlink()


async def _send_call_input(client, handle: str, in_path: Path, *, size: int, is_wav: bool) -> list[dict]:
    """Upload input audio via <= 1 MiB call.input pipe transfers (frame-aligned when chunked)."""
    if size <= MAX_UPLOAD_BYTES:
        terminal = await client.transfer(
            {
                "op": "call.input",
                "call": handle,
                "format": "wav" if is_wav else "pcm16le",
                "eof": True,
                "expected_bytes": size,
            },
            input_path=str(in_path),
        )
        return [terminal]

    terminals: list[dict] = []
    chunk_samples = MAX_PCM_TRANSFER_BYTES // 2
    with tempfile.TemporaryDirectory(prefix=".amused-call-in-") as tmp_dir:
        chunk_file = Path(tmp_dir) / "chunk.pcm"
        if is_wav:
            with wave.open(str(in_path), "rb") as reader:
                remaining_frames = reader.getnframes()
                while remaining_frames > 0 or not terminals:
                    take = min(chunk_samples, remaining_frames)
                    pcm = reader.readframes(take) if take else b""
                    remaining_frames -= take
                    is_last = remaining_frames == 0
                    chunk_file.write_bytes(pcm)
                    try:
                        terminal = await client.transfer(
                            {
                                "op": "call.input",
                                "call": handle,
                                "format": "pcm16le",
                                "eof": is_last,
                                "expected_bytes": len(pcm),
                            },
                            input_path=str(chunk_file),
                        )
                    finally:
                        chunk_file.unlink(missing_ok=True)
                    terminals.append(terminal)
                    if terminal.get("status") != "completed":
                        return terminals
        else:
            with open(in_path, "rb") as src:
                remaining = size
                while remaining > 0:
                    pcm = src.read(min(MAX_PCM_TRANSFER_BYTES, remaining))
                    if not pcm:
                        raise OSError("unexpected EOF while reading PCM input")
                    remaining -= len(pcm)
                    is_last = remaining == 0
                    chunk_file.write_bytes(pcm)
                    try:
                        terminal = await client.transfer(
                            {
                                "op": "call.input",
                                "call": handle,
                                "format": "pcm16le",
                                "eof": is_last,
                                "expected_bytes": len(pcm),
                            },
                            input_path=str(chunk_file),
                        )
                    finally:
                        chunk_file.unlink(missing_ok=True)
                    terminals.append(terminal)
                    if terminal.get("status") != "completed":
                        return terminals
    return terminals


async def _run_call_run(args, client) -> int:
    in_path = Path(args.in_wav or args.in_pcm)
    is_wav = bool(args.in_wav)
    out_wav = Path(args.out_wav) if args.out_wav else None
    out_pcm = Path(args.out_pcm) if args.out_pcm else None
    out_target = out_wav or out_pcm
    in_size = _validate_local_call_paths(in_path, out_target, is_wav_in=is_wav)

    start_params: dict = {
        "half_duplex": not args.full_duplex,
        "mic_threshold": args.mic_threshold,
        "idle_timeout": args.idle_timeout,
        "overall_timeout": args.overall_timeout,
        "ready_timeout": args.ready_timeout,
        "cleanup_timeout": args.cleanup_timeout,
        "emit_events": not args.no_events,
        "capture_output": out_target is not None,
    }
    if args.thread_id:
        start_params["thread_id"] = args.thread_id
    if args.speech_timeout is not None:
        start_params["speech_timeout"] = args.speech_timeout
    if args.speech_after_bytes:
        start_params["speech_after_bytes"] = args.speech_after_bytes

    started = await client.call("call.start", start_params)
    handle = started["call"]

    temp_dir: tempfile.TemporaryDirectory | None = None
    temp_pcm: Path | None = None
    pcm_transfer_path: Path | None = None
    if out_wav is not None:
        # RpcClient refuses an existing output_path; give it a nonexistent name
        # inside a private same-filesystem staging dir, then publish atomically.
        temp_dir = tempfile.TemporaryDirectory(prefix=".amused-call-out-", dir=str(out_wav.parent))
        temp_pcm = Path(temp_dir.name) / "reply.pcm"
        pcm_transfer_path = temp_pcm
    elif out_pcm is not None:
        pcm_transfer_path = out_pcm

    events: list[dict] = []
    ended: dict | None = None
    output_task: asyncio.Task | None = None
    notify_task: asyncio.Task | None = None
    barge_task: asyncio.Task | None = None
    end_task: asyncio.Task | None = None
    barge_result = None

    async def _collect_events() -> dict:
        while True:
            envelope = await client.next_notification()
            method = envelope.get("method")
            nparams = envelope.get("params") if isinstance(envelope.get("params"), dict) else {}
            if nparams.get("call") != handle:
                continue
            if method == "call.event":
                if args.stream_events:
                    _print_json({"event": nparams})
                else:
                    events.append(nparams)
            elif method == "call.ended":
                return nparams

    async def _delayed_barge_in() -> dict:
        await asyncio.sleep(args.barge_in_after)
        return await client.call("call.barge_in", {"call": handle})

    async def _delayed_end() -> dict:
        await asyncio.sleep(args.end_after)
        return await client.call("call.end", {"call": handle})

    try:
        notify_task = asyncio.create_task(_collect_events())
        if pcm_transfer_path is not None:
            output_task = asyncio.create_task(
                client.transfer(
                    {"op": "call.output", "call": handle, "format": "pcm16le"},
                    output_path=str(pcm_transfer_path),
                )
            )
        if args.barge_in_after is not None:
            barge_task = asyncio.create_task(_delayed_barge_in())
        if args.end_after is not None:
            end_task = asyncio.create_task(_delayed_end())

        input_terminals = await _send_call_input(client, handle, in_path, size=in_size, is_wav=is_wav)
        if not input_terminals or input_terminals[-1].get("status") != "completed":
            bad = input_terminals[-1] if input_terminals else {"status": "failed"}
            with contextlib.suppress(Exception):
                await client.call("call.end", {"call": handle})
            raise RuntimeError(
                f"call.input transfer failed: {printable(str(bad.get('reason') or bad.get('status')))}"
            )

        ended = await notify_task
        output_terminal = await output_task if output_task is not None else None
        if barge_task is not None and barge_task.done() and not barge_task.cancelled():
            with contextlib.suppress(Exception):
                barge_result = barge_task.result()

        if out_wav is not None and temp_pcm is not None and temp_dir is not None:
            if output_terminal is None or output_terminal.get("status") != "completed":
                raise RuntimeError("call.output transfer did not complete")
            _wrap_pcm_to_wav(temp_pcm, out_wav, Path(temp_dir.name))

        summary: dict = {
            "started": started,
            "input": input_terminals[0] if len(input_terminals) == 1 else input_terminals,
            "ended": ended,
        }
        if not args.stream_events:
            summary["events"] = events
        if output_terminal is not None:
            summary["output"] = output_terminal
        if barge_result is not None:
            summary["barge_in"] = barge_result
        _print_json(summary)
        return 0 if isinstance(ended, dict) and ended.get("ok") else 1
    except BaseException:
        if ended is None:
            with contextlib.suppress(Exception):
                await client.call("call.end", {"call": handle})
        raise
    finally:
        for task in (barge_task, end_task, notify_task, output_task):
            if task is not None and not task.done():
                task.cancel()
        pending = [task for task in (barge_task, end_task, notify_task, output_task) if task is not None]
        if pending:
            await asyncio.gather(*pending, return_exceptions=True)
        if temp_dir is not None:
            with contextlib.suppress(OSError):
                temp_dir.cleanup()


def _cli_positive_seconds(value: str) -> float:
    try:
        return positive_seconds(value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError(str(exc)) from None


def add_parsers(sdk_subparsers) -> None:
    """Attach the 'request' and 'call' command groups to `amused sdk`."""
    req_parser = sdk_subparsers.add_parser("request", help="Authorized buffered and streaming VM requests")
    req_sub = req_parser.add_subparsers(dest="request_command", required=True)

    send = req_sub.add_parser("send", help="Send an allowlisted buffered VM request (or binary upload via pipe)")
    send.add_argument("--service", choices=("daemon", "gadget"), default="daemon", help="Target VM service")
    send.add_argument("--method", choices=("GET", "POST"), default="GET", help="HTTP method")
    send.add_argument("--path", required=True, help="Allowlisted VM request path")
    send.add_argument("--header", action="append", metavar="KEY:VALUE", help="Safe allowlisted header")
    send_body = send.add_mutually_exclusive_group()
    send_body.add_argument("--json", help="Inline JSON request body")
    send_body.add_argument("--text", help="Inline UTF-8 text request body")
    send_body.add_argument("--input", metavar="FILE", help="Binary request body uploaded via pipe (<= 1 MiB)")
    send.add_argument("--timeout", type=_cli_positive_seconds, help="Request timeout in seconds")
    send.set_defaults(sdk_run=_run_request_send)

    dl = req_sub.add_parser("download", help="Stream an allowlisted daemon HTTP response to a file via pipe")
    dl.add_argument("--method", choices=("GET", "POST"), default="GET", help="HTTP method")
    dl.add_argument("--path", required=True, help="Allowlisted VM daemon path")
    dl.add_argument("--output", required=True, metavar="FILE", help="Destination file written from pipe")
    dl.add_argument("--header", action="append", metavar="KEY:VALUE", help="Safe allowlisted header")
    dl_body = dl.add_mutually_exclusive_group()
    dl_body.add_argument("--json", help="Inline JSON request body")
    dl_body.add_argument("--text", help="Inline UTF-8 text request body")
    dl.add_argument("--max-buffer-bytes", type=int, help="SDK stream buffer byte limit")
    dl.set_defaults(sdk_run=_run_request_download)

    stream = req_sub.add_parser("stream", help="Run an allowlisted duplex StreamingRequest")
    stream.add_argument("--method", choices=("GET", "POST"), default="GET", help="HTTP method")
    stream.add_argument("--path", required=True, help="Allowlisted VM daemon path")
    stream.add_argument("--header", action="append", metavar="KEY:VALUE", help="Safe allowlisted header")
    stream_in = stream.add_mutually_exclusive_group()
    stream_in.add_argument("--json", help="Inline JSON request body")
    stream_in.add_argument("--text", help="Inline UTF-8 text request body")
    stream_in.add_argument("--input", metavar="FILE", help="Binary request body uploaded via pipe")
    stream_out = stream.add_mutually_exclusive_group()
    stream_out.add_argument("--output", metavar="FILE", help="Binary response output written via pipe")
    stream_out.add_argument("--ndjson", action="store_true", help="Parse fragmented UTF-8 NDJSON response records")
    stream.add_argument("--no-half-close", action="store_true", help="Keep upload open while waiting for response")
    stream.add_argument("--max-buffer-bytes", type=int, help="SDK response buffer byte limit")
    stream.add_argument("--max-buffer-chunks", type=int, help="SDK response buffer chunk limit")
    stream.add_argument("--max-line-bytes", type=int, help="NDJSON max line size in bytes")
    stream.add_argument("--timeout", type=_cli_positive_seconds, help="Response wait timeout in seconds")
    stream.set_defaults(sdk_run=_run_request_stream)

    call_parser = sdk_subparsers.add_parser("call", help="Noninteractive realtime VoiceCall operations")
    call_sub = call_parser.add_subparsers(dest="call_command", required=True)

    caps = call_sub.add_parser("capabilities", help="Report supported realtime operations, helpers, and optional dependencies")
    caps.set_defaults(sdk_run=_run_call_capabilities)

    run = call_sub.add_parser("run", help="Run a noninteractive PCM/WAV VoiceCall over pipes")
    in_group = run.add_mutually_exclusive_group(required=True)
    in_group.add_argument("--in-wav", metavar="FILE", help="Uncompressed PCM16LE mono 24 kHz input WAV")
    in_group.add_argument("--in-pcm", metavar="FILE", help="Raw PCM16LE mono 24 kHz input file")
    out_group = run.add_mutually_exclusive_group()
    out_group.add_argument("--out-wav", metavar="FILE", help="Write played reply audio as PCM16LE mono 24 kHz WAV")
    out_group.add_argument("--out-pcm", metavar="FILE", help="Write played reply audio as raw PCM16LE mono 24 kHz")
    run.add_argument("--thread-id", help="Optional target thread ID")
    run.add_argument("--full-duplex", action="store_true", help="Disable half-duplex mic gating")
    run.add_argument("--mic-threshold", type=int, default=0, help="RMS mic gate threshold (0-32767)")
    run.add_argument("--idle-timeout", type=_cli_positive_seconds, default=45.0, help="Idle timeout in seconds")
    run.add_argument("--overall-timeout", type=_cli_positive_seconds, default=300.0, help="Overall timeout in seconds")
    run.add_argument("--ready-timeout", type=_cli_positive_seconds, default=float(READY_TIMEOUT_S), help="Readiness timeout in seconds")
    run.add_argument("--cleanup-timeout", type=_cli_positive_seconds, default=10.0, help="End-call cleanup timeout in seconds")
    run.add_argument("--speech-timeout", type=_cli_positive_seconds, help="Optional false-wake no-speech timeout in seconds")
    run.add_argument("--speech-after-bytes", type=int, default=0, help="Bytes into capture before speech-timeout counts")
    run.add_argument("--no-events", action="store_true", help="Disable structured VoiceEvent notifications")
    run.add_argument("--stream-events", action="store_true", help="Print each call.event as JSONL as it arrives")
    run.add_argument("--barge-in-after", type=_cli_positive_seconds, help="Trigger explicit call.barge_in after N seconds")
    run.add_argument("--end-after", type=_cli_positive_seconds, help="Trigger explicit call.end after N seconds")
    run.add_argument("--timeout", type=_cli_positive_seconds, help="Local RPC client deadline in seconds")
    run.set_defaults(sdk_run=_run_call_run)
