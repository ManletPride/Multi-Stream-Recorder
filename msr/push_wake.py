"""Opt-in external go-live push wake via outbound Server-Sent Events (ntfy).

Zero port forwarding, zero central MSR server, and zero extra scraping of
YouTube, TikTok, or any other site. MSR keeps one idle outbound HTTPS SSE
connection open to a user-owned private ``ntfy`` topic (``https://ntfy.sh/msr-...``
or self-hosted). When the user's phone notification forwarder (MacroDroid,
Tasker, iOS Shortcuts), YouTube WebSub worker, Discord bridge, or ``curl``
publishes an alert to that topic, MSR matches it against *currently watched*
channels and calls ``recorder.check_now(key, from_push=True)``.

Security boundaries:
- Outbound HTTPS only (``http://`` permitted solely for loopback localhost tests).
- Never follows redirects with an ``Authorization`` header attached.
- Incoming messages can ONLY wake channels already enabled and active in the
  running session; they can never add channels, enable disabled ones, start a
  stopped session, or execute commands.
- Per-channel wake cooldown (30 s), max matches per message (3), bounded SSE
  line size (16 KiB), message ID deduplication, and stale-message rejection.
- Topic URL and optional Bearer token are never logged (only the server host).
- Additive to normal polling: normal poll intervals are NOT relaxed, because
  a user may only bridge alerts for some of their channels.

Pure standard library; no tkinter or Qt imports.
"""

from __future__ import annotations

import collections
import http.client
import json
import logging
import re
import secrets
import socket
import ssl
import threading
import time
from typing import Callable, Iterable
from urllib.parse import urlsplit

from msr.config import read_secret
from msr.util import parse_channel_key

DEFAULT_NTFY_SERVER = "https://ntfy.sh"
MIN_PUBLIC_NTFY_TOPIC_LEN = 12
RECONNECT_BASE = 5.0
RECONNECT_MAX = 300.0
AUTH_BACKOFF_MIN = 60.0
READ_TIMEOUT = 90.0          # ntfy sends keepalive every ~45 s
READ_SLICE_SECONDS = 0.5     # short socket read slice so stop() wakes promptly on Windows
CONNECT_TIMEOUT = 15.0
WAKE_COOLDOWN_SECONDS = 30.0
STALE_MESSAGE_SECONDS = 180.0
MAX_LINE_BYTES = 16384
MAX_MATCHES_PER_MESSAGE = 3
SEEN_IDS_LIMIT = 200
FAILURE_LOG_EVERY = 3600.0
USER_AGENT = "Multi-Stream-Recorder/PushWake"

_LOOPBACK_HOSTS = frozenset({"localhost", "127.0.0.1", "::1"})
_PUBLIC_NTFY_HOSTS = frozenset({"ntfy.sh", "www.ntfy.sh"})
_STREAM_SUFFIXES = frozenset({"sse", "json", "raw", "ws"})
_PUBLIC_TOPIC_RE = re.compile(r"^[A-Za-z0-9_-]{12,128}$")
_PATH_SEG_RE = re.compile(r"^[A-Za-z0-9_.-]{1,128}$")
_CONTROL_OR_SPACE_RE = re.compile(r"[\x00-\x20\x7f]")

_URL_IN_TEXT_RE = re.compile(r"https?://[^\s<>\"'\]\)]+", re.IGNORECASE)
_EXPLICIT_KEY_RE = re.compile(
    r"(?<![A-Za-z0-9_:/.-])"
    r"(youtube|tiktok|twitch|kick|rumble|fishtank)"
    r":([@A-Za-z0-9_.-]{1,100})",
    re.IGNORECASE,
)
_AT_MENTION_RE = re.compile(r"(?<![A-Za-z0-9_])@([A-Za-z0-9_.-]{2,64})")
_WORD_RE = re.compile(r"[A-Za-z0-9_]+")

_PLATFORM_HINTS = (
    ("tiktok", re.compile(r"\btiktok\b", re.IGNORECASE)),
    ("youtube", re.compile(r"\b(?:youtube|youtu\.be)\b", re.IGNORECASE)),
    ("twitch", re.compile(r"\btwitch\b", re.IGNORECASE)),
    ("kick", re.compile(r"\bkick(?:\.com)?\b", re.IGNORECASE)),
    ("rumble", re.compile(r"\brumble\b", re.IGNORECASE)),
    ("fishtank", re.compile(r"\bfishtank\b", re.IGNORECASE)),
)


class SettingError(Exception):
    """A PushWake setting value MSR will not store."""


def generate_private_topic_url(server: str = DEFAULT_NTFY_SERVER) -> str:
    """Return a fresh private topic URL with 192 bits of cryptographic entropy."""
    base = (server or DEFAULT_NTFY_SERVER).strip().rstrip("/")
    if not base:
        base = DEFAULT_NTFY_SERVER
    return f"{base}/msr-{secrets.token_urlsafe(24)}"


def normalize_topic_url(raw: str) -> str:
    """Validate and canonicalize an ntfy/SSE topic URL.

    Empty string returns ``""`` (meaning unset). Raises ``SettingError`` on
    invalid schemes, credentials in the URL, missing topic path, or trivially
    short topic names on the public ``ntfy.sh`` server.
    """
    value = "" if raw is None else str(raw).strip()
    if not value:
        return ""
    if _CONTROL_OR_SPACE_RE.search(value):
        raise SettingError("Topic URL cannot contain spaces or control characters.")
    if len(value) > 512:
        raise SettingError("Topic URL is too long.")

    parts = urlsplit(value)
    scheme = (parts.scheme or "").lower()
    host = (parts.hostname or "").lower()
    if not host:
        raise SettingError("Topic URL must be a full URL like https://ntfy.sh/msr-…")
    if parts.username is not None or parts.password is not None:
        raise SettingError("Do not put credentials in the Topic URL; use the Access token field.")
    if parts.fragment:
        raise SettingError("Topic URL cannot contain a #fragment.")

    if scheme == "https":
        pass
    elif scheme == "http" and host in _LOOPBACK_HOSTS:
        pass
    else:
        raise SettingError(
            "Topic URL must use https:// (http:// is only allowed for localhost)."
        )

    try:
        port = parts.port
    except ValueError:
        raise SettingError("Topic URL has an invalid port number.") from None

    segs = [s for s in (parts.path or "").split("/") if s]
    if any(s in (".", "..") for s in segs):
        raise SettingError("Topic URL path cannot contain '.' or '..' segments.")
    if len(segs) >= 2 and segs[-1].lower() in _STREAM_SUFFIXES:
        segs = segs[:-1]
    if not segs:
        raise SettingError("Topic URL must include a topic name (e.g. https://ntfy.sh/msr-…).")

    if host in _PUBLIC_NTFY_HOSTS:
        if len(segs) != 1:
            raise SettingError("Public ntfy.sh URLs must have one topic name (https://ntfy.sh/<topic>).")
        topic = segs[0]
        if len(topic) < MIN_PUBLIC_NTFY_TOPIC_LEN:
            raise SettingError(
                f"Public ntfy.sh topic names must be at least {MIN_PUBLIC_NTFY_TOPIC_LEN} characters "
                "— click Generate for a private random topic."
            )
        if not _PUBLIC_TOPIC_RE.fullmatch(topic):
            raise SettingError(
                "Public ntfy.sh topic names may only contain letters, digits, '-' and '_'."
            )
    else:
        if len(segs) > 4 or any(not _PATH_SEG_RE.fullmatch(s) for s in segs):
            raise SettingError("Topic URL path contains unsupported characters.")

    host_fmt = f"[{host}]" if ":" in host else host
    default_port = 443 if scheme == "https" else 80
    netloc = f"{host_fmt}:{port}" if (port and port != default_port) else host_fmt
    return f"{scheme}://{netloc}/{'/'.join(segs)}"


def validate_topic_url(raw: str) -> tuple[bool, str]:
    """Return ``(True, canonical_url)`` or ``(False, error_message)``."""
    try:
        return True, normalize_topic_url(raw)
    except SettingError as exc:
        return False, str(exc)


def normalize_setting(key: str, value: str) -> str:
    """Checked text for one ``[PushWake]`` setting (used by ``control.validate_setting``)."""
    value = "" if value is None else str(value).strip()
    if "\n" in value or "\r" in value:
        raise SettingError("A setting cannot contain a line break.")
    if key == "topic_url":
        return normalize_topic_url(value)
    if key == "yt_worker_url":
        from msr.yt_websub import normalize_worker_url
        return normalize_worker_url(value)
    if key in ("token", "yt_hub_secret"):
        if any(ord(ch) < 0x20 or ord(ch) == 0x7F for ch in value):
            label = "Access token" if key == "token" else "Hub secret"
            raise SettingError(f"{label} cannot contain control characters.")
        return value
    return value


def sse_url_for(topic_url: str) -> str:
    """Canonical ``/sse`` subscription URL for a validated topic URL."""
    canonical = normalize_topic_url(topic_url)
    if not canonical:
        return ""
    return f"{canonical}/sse"


def topic_host(topic_url: str) -> str:
    """Return only the hostname of *topic_url* (safe for logs and status text)."""
    raw = str(topic_url or "").strip()
    if not raw:
        return ""
    try:
        return (urlsplit(raw).hostname or "").lower()
    except Exception:
        return ""


def mask_topic_url(topic_url: str) -> str:
    """Return a masked preview like ``https://ntfy.sh/msr-••••abcd``."""
    raw = str(topic_url or "").strip()
    if not raw:
        return ""
    try:
        parts = urlsplit(raw)
    except Exception:
        return "\u2022\u2022\u2022\u2022"
    scheme = (parts.scheme or "https").lower()
    host = (parts.hostname or "").lower()
    if not host:
        return "\u2022\u2022\u2022\u2022"
    try:
        port = parts.port
    except ValueError:
        port = None
    host_fmt = f"[{host}]" if ":" in host else host
    default_port = 443 if scheme == "https" else 80
    netloc = f"{host_fmt}:{port}" if (port and port != default_port) else host_fmt
    segs = [s for s in (parts.path or "").split("/") if s]
    if not segs:
        return f"{scheme}://{netloc}/\u2022\u2022\u2022\u2022"
    topic = segs[-1]
    prefix = "/".join(segs[:-1])
    if topic.startswith("msr-") and len(topic) >= 12:
        masked_topic = f"msr-\u2022\u2022\u2022\u2022{topic[-4:]}"
    elif len(topic) >= 8:
        masked_topic = f"\u2022\u2022\u2022\u2022{topic[-4:]}"
    else:
        masked_topic = "\u2022\u2022\u2022\u2022"
    path = f"{prefix}/{masked_topic}" if prefix else masked_topic
    return f"{scheme}://{netloc}/{path}"


def push_wake_enabled(config) -> bool:
    try:
        return bool(config.getboolean("PushWake", "enabled", fallback=False))
    except Exception:
        return False


def read_topic_url(config) -> str:
    return read_secret(config, "PushWake", "topic_url").strip()


def read_token(config) -> str:
    return read_secret(config, "PushWake", "token").strip()


def config_status_snapshot(config) -> dict:
    """Read-only status dict when no recording session is running."""
    enabled = push_wake_enabled(config)
    url = read_topic_url(config)
    ok, canonical = validate_topic_url(url) if url else (False, "")
    host = topic_host(canonical) if ok else ""
    if not enabled:
        return {
            "enabled": False,
            "configured": bool(ok),
            "state": "off",
            "host": host,
            "wakes_received": 0,
            "line": "Off",
            "error": "",
        }
    if not ok:
        return {
            "enabled": True,
            "configured": False,
            "state": "unconfigured",
            "host": "",
            "wakes_received": 0,
            "line": "Set or generate a Topic URL to activate.",
            "error": canonical if url else "",
        }
    return {
        "enabled": True,
        "configured": True,
        "state": "idle",
        "host": host,
        "wakes_received": 0,
        "line": f"Ready ({host}) \u00b7 listens while recording",
        "error": "",
    }


# ------------------------------------------------------------------ parsing & matching


def parse_sse_data(raw_data: str) -> dict | None:
    """Parse one SSE ``data:`` payload (ntfy JSON, custom JSON, or plain text).

    Returns a normalized dict with ``kind`` in ``{"open", "keepalive", "test", "message"}``
    or ``None`` for events that should be ignored.
    """
    text = (raw_data or "").strip()
    if not text:
        return None

    try:
        obj = json.loads(text)
    except ValueError:
        if text.startswith("msr-test:"):
            return {"kind": "test", "nonce": text.split(":", 1)[1].strip(), "id": ""}
        return {
            "kind": "message",
            "id": "",
            "time": None,
            "title": "",
            "message": text,
            "channel": "",
            "tags": [],
            "click": "",
        }

    if not isinstance(obj, dict):
        return None

    ev = str(obj.get("event") or "").strip().lower()
    if ev == "open":
        return {"kind": "open"}
    if ev == "keepalive":
        return {"kind": "keepalive"}
    if ev and ev != "message":
        return None

    msg_id = str(obj.get("id") or "").strip()
    raw_time = obj.get("time")
    msg_time = float(raw_time) if isinstance(raw_time, (int, float)) else None
    title = str(obj.get("title") or "").strip()
    message = str(obj.get("message") if "message" in obj else (obj.get("text") or "")).strip()
    explicit_channel = str(obj.get("channel") or "").strip()
    raw_tags = obj.get("tags")
    tags = [str(t).strip() for t in raw_tags] if isinstance(raw_tags, list) else []
    click = str(obj.get("click") or obj.get("url") or "").strip()

    # Check if top-level JSON itself is a test probe (custom SSE server)
    if "msr_test" in obj:
        return {"kind": "test", "nonce": str(obj.get("msr_test") or "").strip(), "id": msg_id}

    # ntfy wraps user POST bodies as a string inside ``message``; unwrap nested JSON if present.
    if message.startswith("{") and message.endswith("}"):
        try:
            nested = json.loads(message)
        except ValueError:
            nested = None
        if isinstance(nested, dict):
            if "msr_test" in nested:
                return {"kind": "test", "nonce": str(nested.get("msr_test") or "").strip(), "id": msg_id}
            if not explicit_channel and nested.get("channel"):
                explicit_channel = str(nested.get("channel") or "").strip()
            if nested.get("url") and not click:
                click = str(nested.get("url") or "").strip()
            if nested.get("message") or nested.get("text"):
                message = str(nested.get("message") or nested.get("text") or "").strip()
            elif nested.get("name"):
                message = str(nested.get("name") or "").strip()
            if nested.get("title") and not title:
                title = str(nested.get("title") or "").strip()

    if title.lower() == "msr-test" or message.startswith("msr-test:"):
        nonce = message.split(":", 1)[1].strip() if ":" in message else message
        return {"kind": "test", "nonce": nonce, "id": msg_id}

    return {
        "kind": "message",
        "id": msg_id,
        "time": msg_time,
        "title": title,
        "message": message,
        "channel": explicit_channel,
        "tags": tags,
        "click": click,
    }


def _extract_url_target(url: str) -> tuple[str | None, str | None, tuple[str, str]]:
    """Map a channel URL to ``(platform, handle_lower, (host, path_no_slash))``."""
    cleaned = url.rstrip(".,;:!?)'\"")
    try:
        parts = urlsplit(cleaned)
    except Exception:
        return None, None, ("", "")
    host = (parts.hostname or "").lower()
    if host.startswith("www."):
        host = host[4:]
    elif host.startswith("m."):
        host = host[2:]
    raw_path = (parts.path or "").strip("/")
    segs = [s for s in raw_path.split("/") if s]
    norm_pair = (host, "/" + raw_path.lower() if raw_path else "")

    if host in ("youtube.com", "studio.youtube.com") and segs:
        first = segs[0]
        if first.startswith("@") and len(first) > 1:
            return "youtube", first[1:].lower(), norm_pair
        if first.lower() in ("channel", "c", "user") and len(segs) >= 2:
            return "youtube", segs[1].lower(), norm_pair
    elif host == "tiktok.com" and segs:
        first = segs[0]
        if first.startswith("@") and len(first) > 1:
            return "tiktok", first[1:].lower(), norm_pair
    elif host == "twitch.tv" and segs:
        first = segs[0].lower()
        if first not in ("videos", "directory", "downloads", "settings", "subscriptions", "p"):
            return "twitch", first, norm_pair
    elif host == "kick.com" and segs:
        first = segs[0].lower()
        if first not in ("categories", "browse", "following", "video"):
            return "kick", first, norm_pair
    elif host == "rumble.com" and segs:
        first = segs[0].lower()
        if first in ("c", "user") and len(segs) >= 2:
            return "rumble", segs[1].lower(), norm_pair
    elif host == "fishtank.live" and segs:
        return "fishtank", segs[0].lower(), norm_pair

    return None, None, norm_pair


def _detect_platform_hints(text: str, tags: list[str], click: str) -> set[str]:
    """Return platform names explicitly hinted by notification text, tags, or click URL."""
    hints: set[str] = set()
    combined = " ".join([text, " ".join(tags), click])
    for plat, pat in _PLATFORM_HINTS:
        if pat.search(combined):
            hints.add(plat)
    return hints


def match_wake_channels(
    msg: dict,
    watched_keys: Iterable[str],
    *,
    max_matches: int = MAX_MATCHES_PER_MESSAGE,
    channel_aliases: dict[str, list[str]] | None = None,
) -> list[str]:
    """Return watched channel keys that match an incoming alert message.

    Strictly allowlisted: can ONLY return keys present in *watched_keys*.
    *channel_aliases* optionally maps external IDs (such as YouTube ``UC...``
    channel IDs resolved from ``youtube:@handle`` keys) to watched channel keys.
    Matching runs in priority tiers and stops after the highest-confidence tier
    that matches:
      1. Explicit JSON ``channel`` field or ``platform:user`` token in text.
      2. Known channel URLs (or watched custom URLs) in ``click``, ``message``, ``title``.
      3. Notification text matching ``@handle`` or whole-word watched channel
         names (scoped to hinted platform when unambiguous).
    """
    if not msg or msg.get("kind") != "message":
        return []

    watched = list(watched_keys or ())
    if not watched or max_matches <= 0:
        return []
    watched_set = set(watched)

    by_exact: dict[str, list[str]] = {}
    by_plat_handle: dict[tuple[str, str], list[str]] = {}
    by_handle: dict[str, list[str]] = {}
    by_custom: list[tuple[str, str, str]] = []  # (host, path_prefix, key)

    def _add(mapping, k, val):
        lst = mapping.setdefault(k, [])
        if val not in lst:
            lst.append(val)

    for key in watched:
        parsed = parse_channel_key(key)
        if not parsed:
            continue
        plat, ident = parsed
        plat_l = plat.lower()
        ident_s = ident.strip()
        if plat_l == "custom":
            try:
                parts = urlsplit(ident_s)
                ch_host = (parts.hostname or "").lower()
                if ch_host.startswith("www."):
                    ch_host = ch_host[4:]
                elif ch_host.startswith("m."):
                    ch_host = ch_host[2:]
                ch_path = "/" + (parts.path or "").strip("/").lower() if (parts.path or "").strip("/") else ""
                if ch_host:
                    by_custom.append((ch_host, ch_path, key))
            except Exception:
                pass
            _add(by_exact, key.lower(), key)
            continue

        handle = ident_s.lstrip("@").lower()
        if not handle:
            continue
        _add(by_exact, key.lower(), key)
        _add(by_exact, f"{plat_l}:{ident_s.lower()}", key)
        _add(by_exact, f"{plat_l}:{handle}", key)
        if plat_l in ("youtube", "tiktok"):
            _add(by_exact, f"{plat_l}:@{handle}", key)
        _add(by_plat_handle, (plat_l, handle), key)
        _add(by_handle, handle, key)

    if channel_aliases:
        for alias_id, target_keys in channel_aliases.items():
            al = str(alias_id or "").strip().lower()
            if not al:
                continue
            for key in target_keys or ():
                if key not in watched_set:
                    continue
                parsed = parse_channel_key(key)
                if not parsed:
                    continue
                plat_l = parsed[0].lower()
                _add(by_exact, f"{plat_l}:{al}", key)
                _add(by_plat_handle, (plat_l, al), key)
                _add(by_handle, al, key)

    title = str(msg.get("title") or "")
    body = str(msg.get("message") or "")
    click = str(msg.get("click") or "")
    tags = [str(t) for t in (msg.get("tags") or [])]
    explicit_channel = str(msg.get("channel") or "").strip()

    def _collect(candidates: Iterable[str]) -> list[str]:
        out: list[str] = []
        for c in candidates:
            if c not in out:
                out.append(c)
                if len(out) >= max_matches:
                    break
        return out

    # --- Tier 1: Explicit channel key (JSON "channel" or "platform:user" in text) ---
    tier1: list[str] = []
    if explicit_channel:
        ec_l = explicit_channel.lower()
        if ec_l in by_exact:
            tier1.extend(by_exact[ec_l])
        elif ec_l.startswith(("http://", "https://")):
            p, h, pair = _extract_url_target(explicit_channel)
            if p and h:
                tier1.extend(by_plat_handle.get((p, h), ()))
            else:
                for ch_host, ch_path, key in by_custom:
                    if pair[0] == ch_host and (not ch_path or pair[1].startswith(ch_path)):
                        tier1.append(key)
        else:
            bare = ec_l.lstrip("@")
            tier1.extend(by_handle.get(bare, ()))

    combined_text = f"{title}\n{body}"
    for m in _EXPLICIT_KEY_RE.finditer(combined_text):
        tok = f"{m.group(1).lower()}:{m.group(2).lower()}"
        tier1.extend(by_exact.get(tok, ()))
    if tier1:
        return _collect(tier1)

    # --- Tier 2: Channel URLs in click / body / title ---
    tier2: list[str] = []
    urls: list[str] = []
    if click:
        urls.append(click)
    urls.extend(_URL_IN_TEXT_RE.findall(combined_text))
    for u in urls:
        p, h, pair = _extract_url_target(u)
        if p and h:
            tier2.extend(by_plat_handle.get((p, h), ()))
        if pair[0]:
            for ch_host, ch_path, key in by_custom:
                if pair[0] == ch_host and (not ch_path or pair[1] == ch_path or pair[1].startswith(ch_path + "/")):
                    tier2.append(key)
    if tier2:
        return _collect(tier2)

    # --- Tier 3: Natural-language notification text (phone alerts / Discord / etc.) ---
    hints = _detect_platform_hints(combined_text, tags, click)
    scoped_plat = next(iter(hints)) if len(hints) == 1 else None

    # 3a: @handle mentions
    tier3a: list[str] = []
    for m in _AT_MENTION_RE.finditer(combined_text):
        h = m.group(1).rstrip(".,;:!?").lower()
        if scoped_plat:
            tier3a.extend(by_plat_handle.get((scoped_plat, h), ()))
        else:
            tier3a.extend(by_handle.get(h, ()))
    if tier3a:
        return _collect(tier3a)

    # 3b: Whole-word match (len >= 3) and adjacent 2-3 word join (len >= 5, e.g. "Lofi Girl" -> "lofigirl")
    tier3b: list[str] = []
    words = [w.lower() for w in _WORD_RE.findall(combined_text)]
    word_set = set(words)
    joined_windows: set[str] = set()
    for i in range(len(words)):
        if i + 1 < len(words):
            joined_windows.add(words[i] + words[i + 1])
        if i + 2 < len(words):
            joined_windows.add(words[i] + words[i + 1] + words[i + 2])

    # Search scoped platform handles first if unambiguous, otherwise all handles.
    if scoped_plat:
        items = [(h, keys) for (p, h), keys in by_plat_handle.items() if p == scoped_plat]
    else:
        items = list(by_handle.items())

    for handle, keys in items:
        if len(handle) < 3:
            continue
        if handle in word_set:
            tier3b.extend(keys)
            continue
        if len(handle) >= 5 and handle in joined_windows:
            tier3b.extend(keys)
            continue
        # Handles containing hyphens/dots (e.g. "john-doe" or "alice.tv") aren't single _WORD_RE tokens.
        if any(sep in handle for sep in ("-", ".")):
            pat = re.compile(r"(?<![A-Za-z0-9_])" + re.escape(handle) + r"(?![A-Za-z0-9_])", re.IGNORECASE)
            if pat.search(combined_text):
                tier3b.extend(keys)

    return _collect(tier3b)


# ------------------------------------------------------------------ HTTP helpers


def _open_http_connection(url: str, timeout: float) -> tuple[http.client.HTTPConnection, str]:
    """Create an HTTP(S) connection (no redirect following) and return ``(conn, path)``."""
    parts = urlsplit(url)
    scheme = parts.scheme.lower()
    host = parts.hostname or ""
    port = parts.port
    path = parts.path or "/"
    if parts.query:
        path = f"{path}?{parts.query}"
    if scheme == "https":
        ctx = ssl.create_default_context()
        conn: http.client.HTTPConnection = http.client.HTTPSConnection(
            host, port or 443, timeout=timeout, context=ctx,
        )
    else:
        conn = http.client.HTTPConnection(host, port or 80, timeout=timeout)
    return conn, path


class _HttpSseStream:
    """Thin wrapper over an ``http.client`` SSE response that supports chunked
    HTTP/1.1 streaming and immediate cross-thread socket shutdown."""

    def __init__(self, url: str, headers: dict, timeout: float):
        self._conn, path = _open_http_connection(url, timeout=CONNECT_TIMEOUT)
        self._resp = None
        self._raw_sock = None
        self._buf = bytearray()
        self._eof = False
        self._closed = False
        self._read_timeout = max(0.1, float(timeout))
        self._lock = threading.Lock()
        try:
            self._conn.request("GET", path, headers=headers)
            # Capture the live socket BEFORE getresponse(), which detaches
            # conn.sock (setting it to None) on HTTP/1.0 / Connection: close.
            self._raw_sock = self._conn.sock
            self._resp = self._conn.getresponse()
            if self._raw_sock is None:
                self._raw_sock = getattr(getattr(getattr(self._resp, "fp", None), "raw", None), "_sock", None)
            if self._raw_sock is not None:
                self._raw_sock.settimeout(min(READ_SLICE_SECONDS, self._read_timeout))
        except Exception:
            self.close()
            raise
        self.status = self._resp.status
        self.headers = self._resp.headers

    def readline(self, limit: int) -> bytes:
        resp = self._resp
        if resp is None or self._closed:
            return b""
        deadline = time.monotonic() + self._read_timeout
        while True:
            nl = self._buf.find(b"\n")
            if nl >= 0:
                end = nl + 1
                if limit > 0 and end > limit:
                    out = bytes(self._buf[:limit])
                    del self._buf[:limit]
                    return out
                out = bytes(self._buf[:end])
                del self._buf[:end]
                return out
            if limit > 0 and len(self._buf) >= limit:
                out = bytes(self._buf[:limit])
                del self._buf[:limit]
                return out
            if self._eof or self._closed:
                if self._buf:
                    out = bytes(self._buf)
                    self._buf.clear()
                    return out
                return b""
            try:
                chunk = resp.read1(4096)
            except (TimeoutError, socket.timeout):
                if self._closed:
                    return b""
                if time.monotonic() >= deadline:
                    raise TimeoutError("SSE read timed out")
                continue
            if not chunk:
                self._eof = True
                if self._buf:
                    out = bytes(self._buf)
                    self._buf.clear()
                    return out
                return b""
            deadline = time.monotonic() + self._read_timeout
            self._buf.extend(chunk)

    def abort(self) -> None:
        """Unblock a waiting reader thread immediately without locking BufferedReader."""
        with self._lock:
            self._closed = True
            sock = self._raw_sock or getattr(self._conn, "sock", None)
        if sock is not None:
            try:
                sock.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass

    def close(self) -> None:
        self.abort()
        with self._lock:
            resp, self._resp = self._resp, None
            conn, self._conn = self._conn, None
            sock, self._raw_sock = self._raw_sock, None
        if resp is not None:
            try:
                resp.close()
            except Exception:
                pass
        if conn is not None:
            try:
                conn.close()
            except Exception:
                pass
        if sock is not None:
            try:
                sock.close()
            except OSError:
                pass


# ------------------------------------------------------------------ listener


class ExternalPushListener:
    """Outbound SSE go-live wake listener (same lifecycle shape as Kick/Twitch push)."""

    def __init__(
        self,
        recorder,
        config,
        *,
        clock: Callable[[], float] = time.monotonic,
        wall_clock: Callable[[], float] = time.time,
        stream_factory=None,
    ):
        self.recorder = recorder
        self.config = config
        self.clock = clock
        self.wall_clock = wall_clock
        self._stream_factory = stream_factory
        self.logger = logging.getLogger()

        self._lock = threading.RLock()
        self._lifecycle_lock = threading.Lock()
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None
        self._stream = None
        self._active_creds: tuple[str, str] | None = None
        self._wanted: set[str] = set()
        self._aliases: dict[str, list[str]] = {}
        self._seen_order: collections.deque[str] = collections.deque(maxlen=SEEN_IDS_LIMIT)
        self._seen_set: set[str] = set()
        self._last_wake: dict[str, float] = {}

        self._state = "off"
        self._host = ""
        self._last_error = ""
        self._wakes_received = 0
        self._last_fail_log = -FAILURE_LOG_EVERY
        self._ever_connected = False

        # Test probe handshake (send_test_wake round-trip check)
        self._test_lock = threading.Lock()
        self._test_nonce: str | None = None
        self._test_event: threading.Event | None = None

    # -- public API --

    def enabled(self) -> bool:
        return push_wake_enabled(self.config)

    def set_channels(self, keys: Iterable[str]) -> None:
        with self._lock:
            self._wanted = set(keys or ())

    def set_channel_aliases(self, aliases: dict[str, list[str]] | None) -> None:
        with self._lock:
            self._aliases = {
                str(k).lower(): list(v)
                for k, v in (aliases or {}).items()
                if k and v
            }

    def start(self) -> None:
        with self._lifecycle_lock:
            self._start_locked()

    def _start_locked(self) -> None:
        with self._lock:
            if not self.enabled():
                self._state = "off"
                self._last_error = ""
                self._active_creds = None
                return
            raw_url = read_topic_url(self.config)
            ok, canonical_or_err = validate_topic_url(raw_url) if raw_url else (False, "")
            if not ok:
                self._state = "unconfigured"
                self._host = ""
                self._last_error = canonical_or_err if raw_url else ""
                self._active_creds = None
                if raw_url:
                    self.logger.warning(f"External push wake: invalid topic URL ({canonical_or_err})")
                else:
                    self.logger.info("External push wake: enabled, but no Topic URL is set — waiting")
                return
            self._host = topic_host(canonical_or_err)
            if self._thread and self._thread.is_alive():
                return
            self._stop.clear()
            self._active_creds = (canonical_or_err, read_token(self.config))
            self._state = "connecting"
            self._last_error = ""
            self._thread = threading.Thread(target=self._run, daemon=True, name="external-push-wake")
            self._thread.start()

    def stop(self) -> None:
        with self._lifecycle_lock:
            self._stop_locked()

    def _stop_locked(self) -> None:
        self._stop.set()
        with self._lock:
            stream = self._stream
            self._stream = None
            thread = self._thread
        if stream is not None:
            try:
                if hasattr(stream, "abort"):
                    stream.abort()
                else:
                    stream.close()
            except Exception:
                pass
        if thread is not None and thread.is_alive() and thread is not threading.current_thread():
            thread.join(timeout=2.5)
        if stream is not None and (thread is None or not thread.is_alive()):
            try:
                stream.close()
            except Exception:
                pass
        with self._lock:
            self._thread = None
            self._active_creds = None
            self._state = "off"

    def restart(self) -> None:
        with self._lifecycle_lock:
            self._stop_locked()
            self._start_locked()

    def sync(self) -> None:
        """Align running SSE stream with current config without redundant reconnects."""
        with self._lifecycle_lock:
            if not self.enabled():
                self._stop_locked()
                return
            raw_url = read_topic_url(self.config)
            ok, canonical = validate_topic_url(raw_url) if raw_url else (False, "")
            if not ok:
                self._stop_locked()
                self._start_locked()
                return
            desired = (canonical, read_token(self.config))
            with self._lock:
                alive = bool(self._thread and self._thread.is_alive())
                same = alive and self._active_creds == desired
            if same:
                return
            self._stop_locked()
            self._start_locked()

    def is_connected(self) -> bool:
        with self._lock:
            return self._state == "connected"

    def arm_test(self, nonce: str) -> threading.Event:
        """Register an expected ``msr-test`` nonce before publishing a test alert."""
        ev = threading.Event()
        with self._test_lock:
            self._test_nonce = str(nonce)
            self._test_event = ev
        return ev

    def clear_test(self, nonce: str) -> None:
        with self._test_lock:
            if self._test_nonce == nonce:
                self._test_nonce = None
                self._test_event = None

    def status(self) -> dict:
        """Secret-free status dict for Options UI and diagnostics."""
        with self._lock:
            state = self._state
            host = self._host
            err = self._last_error
            wakes = self._wakes_received
        enabled = self.enabled()
        raw_url = read_topic_url(self.config)
        ok, canonical = validate_topic_url(raw_url) if raw_url else (False, "")
        host = host or (topic_host(canonical) if ok else "")

        if not enabled:
            line = "Off"
            state = "off"
        elif not ok:
            line = "Set or generate a Topic URL to activate."
            state = "unconfigured"
        elif state == "connected":
            suffix = f" \u00b7 {wakes} wake{'s' if wakes != 1 else ''}" if wakes else ""
            line = f"Connected to {host} \u00b7 listening{suffix}"
        elif state == "connecting":
            line = f"Connecting to {host}\u2026"
        elif state == "reconnecting":
            line = f"Reconnecting to {host}\u2026" + (f" ({err})" if err else "")
        elif state == "error":
            line = f"Error ({host}): {err}" if host else f"Error: {err}"
        else:
            line = f"Ready ({host}) \u00b7 listens while recording"
            state = "idle"

        return {
            "enabled": enabled,
            "configured": bool(ok),
            "state": state,
            "host": host,
            "wakes_received": wakes,
            "line": line,
            "error": err,
        }

    # -- internal loop --

    def _log_failure(self, msg: str) -> None:
        now = self.clock()
        if now - self._last_fail_log >= FAILURE_LOG_EVERY:
            self._last_fail_log = now
            self.logger.warning(f"External push wake: {msg}")
        else:
            self.logger.debug(f"External push wake: {msg}")

    def _run(self) -> None:
        backoff = RECONNECT_BASE
        while not self._stop.is_set():
            if not self.enabled():
                with self._lock:
                    self._state = "off"
                return
            raw_url = read_topic_url(self.config)
            ok, canonical = validate_topic_url(raw_url) if raw_url else (False, "")
            if not ok:
                with self._lock:
                    self._state = "unconfigured"
                    self._last_error = canonical if raw_url else ""
                return

            host = topic_host(canonical)
            stream_url = sse_url_for(canonical)
            token = read_token(self.config)
            headers = {
                "Accept": "text/event-stream",
                "Cache-Control": "no-cache",
                "User-Agent": USER_AGENT,
            }
            if token:
                headers["Authorization"] = f"Bearer {token}"

            with self._lock:
                self._host = host
                if self._state != "reconnecting":
                    self._state = "connecting"

            stream = None
            got_healthy_traffic = False
            delay_override = None
            try:
                factory = self._stream_factory or _HttpSseStream
                stream = factory(stream_url, headers, READ_TIMEOUT)
                with self._lock:
                    if self._stop.is_set():
                        stream.close()
                        return
                    self._stream = stream

                status_code = getattr(stream, "status", 200)
                if status_code in (401, 403):
                    err = f"Access denied (HTTP {status_code}) — check Access token"
                    with self._lock:
                        self._state = "error"
                        self._last_error = err
                    self._log_failure(f"{host}: {err}")
                    delay_override = max(backoff, AUTH_BACKOFF_MIN)
                elif status_code == 429:
                    retry_after = None
                    hdrs = getattr(stream, "headers", None)
                    if hdrs is not None and hasattr(hdrs, "get"):
                        raw_ra = hdrs.get("Retry-After")
                        if raw_ra and str(raw_ra).isdigit():
                            retry_after = max(10.0, min(600.0, float(int(raw_ra))))
                    err = "Rate limited (HTTP 429) — backing off"
                    with self._lock:
                        self._state = "reconnecting"
                        self._last_error = err
                    self._log_failure(f"{host}: {err}")
                    delay_override = retry_after or max(backoff, 30.0)
                elif status_code != 200:
                    err = f"Server returned HTTP {status_code}"
                    with self._lock:
                        self._state = "reconnecting"
                        self._last_error = err
                    self._log_failure(f"{host}: {err}")
                else:
                    with self._lock:
                        self._state = "connected"
                        self._last_error = ""
                    if not self._ever_connected:
                        self._ever_connected = True
                        self.logger.info(f"External push wake: connected to {host}")
                    else:
                        self.logger.debug(f"External push wake: reconnected to {host}")
                    backoff = RECONNECT_BASE
                    got_healthy_traffic = self._consume_stream(stream)
            except Exception as exc:
                if self._stop.is_set():
                    return
                err = type(exc).__name__
                with self._lock:
                    self._state = "reconnecting"
                    self._last_error = err
                self._log_failure(f"connection to {host} dropped ({err})")
            finally:
                if stream is not None:
                    try:
                        stream.close()
                    except Exception:
                        pass
                with self._lock:
                    if self._stream is stream:
                        self._stream = None

            if self._stop.is_set():
                return

            if got_healthy_traffic:
                backoff = RECONNECT_BASE
            wait_s = delay_override if delay_override is not None else backoff
            with self._lock:
                if self._state == "connected":
                    self._state = "reconnecting"
            self._stop.wait(wait_s)
            backoff = min(RECONNECT_MAX, backoff * 2.0)

    def _consume_stream(self, stream) -> bool:
        """Read SSE frames until EOF/error/stop. Returns True if healthy traffic arrived."""
        healthy = False
        data_lines: list[str] = []
        oversized = False

        while not self._stop.is_set():
            raw = stream.readline(MAX_LINE_BYTES + 1)
            if not raw:
                break
            if len(raw) > MAX_LINE_BYTES and not raw.endswith(b"\n"):
                oversized = True
                continue
            if oversized:
                if raw.endswith(b"\n"):
                    oversized = False
                    data_lines.clear()
                continue

            line = raw.decode("utf-8", errors="replace").rstrip("\r\n")
            if line == "":
                if data_lines:
                    payload = "\n".join(data_lines)
                    data_lines.clear()
                    if self._handle_payload(payload):
                        healthy = True
                continue
            if line.startswith(":"):
                healthy = True
                continue
            if line.startswith("data:"):
                part = line[5:]
                if part.startswith(" "):
                    part = part[1:]
                data_lines.append(part)

        # Flush final frame if stream ended cleanly right after a data line
        if data_lines and not self._stop.is_set():
            if self._handle_payload("\n".join(data_lines)):
                healthy = True
        return healthy

    def _is_duplicate_id(self, msg_id: str) -> bool:
        if not msg_id:
            return False
        with self._lock:
            if msg_id in self._seen_set:
                return True
            if len(self._seen_order) >= SEEN_IDS_LIMIT:
                evicted = self._seen_order.popleft()
                self._seen_set.discard(evicted)
            self._seen_order.append(msg_id)
            self._seen_set.add(msg_id)
            return False

    def _handle_payload(self, raw_data: str) -> bool:
        parsed = parse_sse_data(raw_data)
        if parsed is None:
            return False
        kind = parsed.get("kind")
        if kind in ("open", "keepalive"):
            return True
        if kind == "test":
            nonce = str(parsed.get("nonce") or "")
            with self._test_lock:
                if self._test_nonce and nonce == self._test_nonce and self._test_event is not None:
                    self._test_event.set()
            return True
        if kind != "message":
            return False

        msg_id = str(parsed.get("id") or "")
        if self._is_duplicate_id(msg_id):
            return True

        msg_time = parsed.get("time")
        if isinstance(msg_time, (int, float)):
            age = self.wall_clock() - float(msg_time)
            if age > STALE_MESSAGE_SECONDS:
                self.logger.debug(f"External push wake: ignoring stale message (age {int(age)}s)")
                return True

        with self._lock:
            watched = sorted(self._wanted)
            aliases = dict(self._aliases)
        matches = match_wake_channels(
            parsed, watched, max_matches=MAX_MATCHES_PER_MESSAGE, channel_aliases=aliases,
        )
        if not matches:
            return True

        now = self.clock()
        woke_any = False
        for key in matches:
            with self._lock:
                last = self._last_wake.get(key, -WAKE_COOLDOWN_SECONDS)
                if now - last < WAKE_COOLDOWN_SECONDS:
                    continue
                self._last_wake[key] = now
                self._wakes_received += 1
            woke_any = True
            self.logger.info(f"External push wake: alert matched {key} — triggering immediate live check")
            try:
                self.recorder.check_now(key, from_push=True)
            except Exception as exc:
                self.logger.debug(f"External push wake: check_now({key}) failed: {exc}")
        return woke_any or True


# ------------------------------------------------------------------ test publish & guide


def send_test_wake(
    config,
    listener: ExternalPushListener | None = None,
    *,
    timeout: float = 8.0,
    publish_fn=None,
) -> dict:
    """Send a harmless ``msr-test`` alert to the configured topic and report the result.

    When *listener* is connected, verifies full SSE round-trip receipt. When the
    session is idle, verifies the topic accepts an authenticated HTTPS POST.
    Never exposes the topic path or Bearer token in the returned message.
    """
    raw_url = read_topic_url(config)
    if not raw_url:
        return {"ok": False, "error": "Set or generate a Topic URL first."}
    ok, canonical = validate_topic_url(raw_url)
    if not ok:
        return {"ok": False, "error": canonical}

    host = topic_host(canonical)
    token = read_token(config)
    nonce = secrets.token_hex(8)
    payload = json.dumps({"msr_test": nonce}).encode("utf-8")
    headers = {
        "Content-Type": "application/json; charset=utf-8",
        "Title": "Multi-Stream Recorder Test",
        "Tags": "white_check_mark",
        "Cache": "no",
        "User-Agent": USER_AGENT,
    }
    if token:
        headers["Authorization"] = f"Bearer {token}"

    ev = None
    if listener is not None and listener.is_connected():
        ev = listener.arm_test(nonce)

    started = time.monotonic()
    try:
        if publish_fn is not None:
            status_code = int(publish_fn(canonical, payload, headers, timeout))
        else:
            conn, path = _open_http_connection(canonical, timeout=min(timeout, CONNECT_TIMEOUT))
            try:
                conn.request("POST", path, body=payload, headers=headers)
                resp = conn.getresponse()
                resp.read(4096)
                status_code = resp.status
            finally:
                try:
                    conn.close()
                except Exception:
                    pass
    except Exception as exc:
        if listener is not None and ev is not None:
            listener.clear_test(nonce)
        return {"ok": False, "error": f"Could not reach {host}: {type(exc).__name__}"}

    if status_code in (401, 403):
        if listener is not None and ev is not None:
            listener.clear_test(nonce)
        return {"ok": False, "error": f"{host} rejected the request (HTTP {status_code}) — check Access token."}
    if not (200 <= status_code < 300):
        if listener is not None and ev is not None:
            listener.clear_test(nonce)
        return {"ok": False, "error": f"{host} returned HTTP {status_code}."}

    if ev is not None:
        try:
            got = ev.wait(timeout=max(1.0, float(timeout)))
        finally:
            listener.clear_test(nonce)
        elapsed_ms = max(1, int((time.monotonic() - started) * 1000))
        if got:
            return {
                "ok": True,
                "round_trip": True,
                "elapsed_ms": elapsed_ms,
                "message": f"Connected — test alert round-tripped via {host} in {elapsed_ms} ms.",
            }
        return {
            "ok": False,
            "round_trip": False,
            "error": (
                f"Published to {host} (HTTP {status_code}), but the live listener did not receive it "
                f"within {int(timeout)} s."
            ),
        }

    return {
        "ok": True,
        "round_trip": False,
        "message": f"Topic reachable on {host} (HTTP {status_code}). Start recording to listen live.",
    }


def setup_guide_text(topic_url: str, *, has_token: bool = False) -> str:
    """Short, practical setup instructions shown in the Options Setup Guide dialog."""
    shown_url = topic_url.strip() if topic_url and topic_url.strip() else "https://ntfy.sh/YOUR-PRIVATE-TOPIC"
    auth_flag = ' -H "Authorization: Bearer YOUR_TOKEN"' if has_token else ""
    auth_note = (
        "\nNote: include header  Authorization: Bearer <your access token>  in your sender.\n"
        if has_token
        else ""
    )
    return (
        "EXTERNAL PUSH ALERTS — QUICK SETUP\n"
        "===================================\n\n"
        "MSR keeps one idle HTTPS connection open to your private ntfy topic.\n"
        "Whenever anything POSTs a message mentioning one of your enabled channels,\n"
        "MSR checks that channel immediately (usually within 1–2 seconds) instead\n"
        "of waiting for the next poll interval.\n\n"
        f"Your Topic URL:\n  {shown_url}\n"
        f"{auth_note}\n"
        "1. QUICK TEST FROM ANY TERMINAL\n"
        "-------------------------------\n"
        f'  curl{auth_flag} -d "youtube:@YourChannel" "{shown_url}"\n'
        f'  curl{auth_flag} -d "tiktok:@YourCreator" "{shown_url}"\n\n'
        "2. ANDROID — INSTANT TIKTOK & YOUTUBE ALERTS (EASIEST)\n"
        "------------------------------------------------------\n"
        "Forward your phone's real TikTok / YouTube live notifications directly to MSR:\n"
        "  • Enable Live notifications for your channels in the TikTok / YouTube app.\n"
        "  • In MacroDroid (free) or Tasker, create one simple rule:\n"
        "      Trigger : Notification Received -> App: TikTok (or YouTube)\n"
        "      Action  : HTTP Request (POST) to your Topic URL\n"
        "      Body    : [not_app_name]: [not_title] [not_text]   (Tasker: %evtprm1: %evtprm2 %evtprm3)\n"
        "  • MSR automatically matches @handles, URLs, or channel names against\n"
        "    your currently enabled channels.\n\n"
        "3. YOUTUBE WEBSUB (BUILT-IN AUTOMATIC SETUP — NO PHONE NEEDED)\n"
        "--------------------------------------------------------------\n"
        "Click 'Set up YouTube push…' in Options -> External push alerts.\n"
        "MSR can deploy a free stateless Cloudflare Worker for you (Option A) or\n"
        "connect to one you deploy yourself (Option B), then automatically resolves\n"
        "@handles -> channel IDs and renews YouTube subscriptions every 4 days.\n\n"
        "4. IPHONE (SHORTCUTS), DISCORD, IFTTT, OR CUSTOM SCRIPTS\n"
        "--------------------------------------------------------\n"
        "Any tool that can send an HTTP POST works. Send any of:\n"
        "  • Explicit key : youtube:@Channel, tiktok:@User, kick:slug, twitch:user\n"
        "  • Channel URL  : https://www.youtube.com/@Channel  or  https://www.tiktok.com/@User\n"
        "  • JSON body    : {\"channel\": \"youtube:@Channel\"}\n\n"
        "SECURITY & SAFETY\n"
        "-----------------\n"
        "• Treat your Topic URL like a password (click Generate for a 192-bit random topic).\n"
        "• MSR NEVER opens an inbound port and NEVER adds or enables channels from alerts.\n"
        "• Alerts can only trigger a single live check on channels you already enabled,\n"
        "  rate-limited to once every 30 seconds per channel.\n"
        "• Normal polling always stays active as a fallback.\n"
    )
