"""Automatic YouTube WebSub (PubSubHubbub) push management & Cloudflare Worker deployer.

Eliminates manual channel-ID lookups, manual PubSubHubbub form submissions, and
5-day lease expirations:
- Resolves ``youtube:@handle`` keys to canonical ``UC...`` channel IDs (cached in
  git-ignored ``yt_websub_state.json`` inside the data folder).
- Subscribes every enabled YouTube channel with Google's PubSubHubbub hub pointing
  at the user's stateless Cloudflare Worker, and auto-renews leases every 4 days.
- Maps ``UC...`` channel IDs back to the user's watched ``youtube:@handle`` keys
  so incoming WebSub pushes wake the right channel even if its display name differs.
- Supports BOTH:
  * Option A (Automatic): deploys the stateless Worker + encrypted secrets
    (``NTFY_URL``, freshly generated ``HUB_SECRET``, optional ``NTFY_TOKEN``) via
    Cloudflare's REST API using a one-time API token that is NEVER saved to disk.
  * Option B (Manual): user copies/deploys ``workers/yt-websub/worker.js`` themselves
    and pastes their ``https://...workers.dev`` URL; MSR verifies ``/health`` and
    automates all channel subscriptions and renewals from there.

Pure standard library; no tkinter or Qt imports.
"""

from __future__ import annotations

import gzip
import hashlib
import http.client
import json
import logging
import os
import re
import secrets
import ssl
import threading
import time
import zlib
from typing import Callable, Iterable
from urllib.parse import urlencode, urlsplit

from msr import history as _history
from msr import push_wake as _pw
from msr.config import read_secret
from msr.util import parse_channel_key

CLOUDFLARE_SIGNUP_URL = "https://dash.cloudflare.com/sign-up"
CLOUDFLARE_TOKENS_URL = "https://dash.cloudflare.com/profile/api-tokens"
CLOUDFLARE_WORKERS_URL = "https://dash.cloudflare.com/?to=/:account/workers-and-pages"
CLOUDFLARE_API_HOST = "api.cloudflare.com"
PUBSUB_HUB_URL = "https://pubsubhubbub.appspot.com/subscribe"
YT_FEED_TEMPLATE = "https://www.youtube.com/xml/feeds/videos.xml?channel_id={channel_id}"

DEFAULT_SCRIPT_NAME = "msr-youtube-wake"
STATE_FILENAME = "yt_websub_state.json"
LEASE_SECONDS = 432000            # 5 days (YouTube's standard max WebSub lease)
RENEW_AFTER_SECONDS = 345600      # 4 days (renew a full day before expiry)
CHECK_INTERVAL_SECONDS = 6 * 3600
HTTP_TIMEOUT = 15.0
CHANNEL_SPACING_SECONDS = 0.35
USER_AGENT = "Multi-Stream-Recorder/YouTubeWebSub"
_YT_BROWSER_UA = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
)

_LOOPBACK_HOSTS = frozenset({"localhost", "127.0.0.1", "::1"})
_CONTROL_OR_SPACE_RE = re.compile(r"[\x00-\x20\x7f]")
_UC_ID_RE = re.compile(r"^UC[A-Za-z0-9_-]{18,32}$")
_SCRIPT_NAME_RE = re.compile(r"^[a-z0-9][a-z0-9-]{0,62}$")
_ACCOUNT_ID_RE = re.compile(r"^[0-9a-fA-F]{16,64}$")

_HTML_UC_PATTERNS = (
    re.compile(r'<link\s+rel="canonical"\s+href="https?://www\.youtube\.com/channel/(UC[A-Za-z0-9_-]{18,32})"'),
    re.compile(r'<meta\s+itemprop="identifier"\s+content="(UC[A-Za-z0-9_-]{18,32})"'),
    re.compile(r'"externalId"\s*:\s*"(UC[A-Za-z0-9_-]{18,32})"'),
    re.compile(r'"channelMetadataRenderer"\s*:\s*\{[^}]{0,600}"externalId"\s*:\s*"(UC[A-Za-z0-9_-]{18,32})"'),
    re.compile(r'https://www\.youtube\.com/channel/(UC[A-Za-z0-9_-]{18,32})'),
)

# Kept byte-for-byte identical to workers/yt-websub/worker.js (verified by tests/test_yt_websub.py).
WORKER_JS = """/**
 * Multi-Stream Recorder — Stateless YouTube WebSub -> ntfy bridge
 *
 * Receives Google PubSubHubbub (WebSub) verifications and Atom XML pushes for
 * YouTube channels, verifies the optional HMAC-SHA1 signature, and forwards a
 * compact channel wake message to your private ntfy topic URL.
 *
 * Required Worker secret:
 *   NTFY_URL    - Your private ntfy topic URL (e.g. https://ntfy.sh/msr-...)
 * Optional Worker secrets:
 *   HUB_SECRET  - Shared HMAC secret (auto-configured when deployed from MSR)
 *   NTFY_TOKEN  - Bearer token for self-hosted / protected ntfy topics
 */

const YT_FEED_PREFIX = "https://www.youtube.com/xml/feeds/videos.xml?channel_id=UC";
const MAX_BODY_BYTES = 65536;

function hexToBytes(hex) {
  if (!/^[0-9a-f]{40}$/i.test(hex)) return null;
  const out = new Uint8Array(20);
  for (let i = 0; i < 20; i++) {
    out[i] = parseInt(hex.slice(i * 2, i * 2 + 2), 16);
  }
  return out;
}

async function verifyHmacSha1(secret, sigHeader, bodyBytes) {
  if (!sigHeader || !sigHeader.toLowerCase().startsWith("sha1=")) return false;
  const sigBytes = hexToBytes(sigHeader.slice(5).trim());
  if (!sigBytes) return false;
  const key = await crypto.subtle.importKey(
    "raw",
    new TextEncoder().encode(secret),
    { name: "HMAC", hash: "SHA-1" },
    false,
    ["verify"],
  );
  return crypto.subtle.verify("HMAC", key, sigBytes, bodyBytes);
}

function unescapeXml(s) {
  return (s || "")
    .replace(/&amp;/g, "&")
    .replace(/&lt;/g, "<")
    .replace(/&gt;/g, ">")
    .replace(/&quot;/g, '"')
    .replace(/&#39;/g, "'")
    .trim();
}

export default {
  async fetch(request, env) {
    const url = new URL(request.url);

    if (request.method === "GET") {
      if (url.pathname === "/health") {
        return new Response(
          JSON.stringify({
            ok: true,
            service: "msr-yt-websub",
            configured: Boolean(env.NTFY_URL),
            hmac: Boolean(env.HUB_SECRET),
          }),
          { status: 200, headers: { "content-type": "application/json; charset=utf-8" } },
        );
      }

      const mode = url.searchParams.get("hub.mode") || "";
      const topic = url.searchParams.get("hub.topic") || "";
      const challenge = url.searchParams.get("hub.challenge") || "";
      if (
        (mode === "subscribe" || mode === "unsubscribe") &&
        topic.startsWith(YT_FEED_PREFIX) &&
        challenge
      ) {
        return new Response(challenge, {
          status: 200,
          headers: { "content-type": "text/plain; charset=utf-8" },
        });
      }
      return new Response("MSR YouTube WebSub bridge is running.", {
        status: 200,
        headers: { "content-type": "text/plain; charset=utf-8" },
      });
    }

    if (request.method !== "POST") {
      return new Response("Method Not Allowed", { status: 405 });
    }

    const rawBytes = await request.arrayBuffer();
    if (rawBytes.byteLength > MAX_BODY_BYTES) {
      return new Response("Payload Too Large", { status: 413 });
    }

    if (env.HUB_SECRET) {
      const ok = await verifyHmacSha1(
        env.HUB_SECRET,
        request.headers.get("x-hub-signature") || "",
        rawBytes,
      );
      if (!ok) {
        return new Response("Invalid signature", { status: 403 });
      }
    }

    const xml = new TextDecoder().decode(rawBytes);
    const chMatch = xml.match(/<yt:channelId>(UC[A-Za-z0-9_-]{10,40})<\\/yt:channelId>/);
    if (!chMatch) {
      return new Response(null, { status: 204 });
    }
    const channelId = chMatch[1];
    const vidMatch = xml.match(/<yt:videoId>([A-Za-z0-9_-]{6,20})<\\/yt:videoId>/);
    const nameMatch = xml.match(/<author>[\\s\\S]*?<name>([^<]{1,120})<\\/name>/);

    if (!env.NTFY_URL) {
      return new Response("NTFY_URL secret not configured", { status: 503 });
    }

    const headers = {
      "content-type": "application/json; charset=utf-8",
      Title: "YouTube",
      Click: `https://www.youtube.com/channel/${channelId}`,
      Cache: "no",
    };
    if (env.NTFY_TOKEN) {
      headers.Authorization = `Bearer ${env.NTFY_TOKEN}`;
    }

    const payload = {
      channel: `youtube:${channelId}`,
      video_id: vidMatch ? vidMatch[1] : "",
      name: nameMatch ? unescapeXml(nameMatch[1]) : "",
    };

    const resp = await fetch(env.NTFY_URL, {
      method: "POST",
      headers,
      body: JSON.stringify(payload),
    });
    return new Response(resp.ok ? "ok" : "upstream error", { status: resp.ok ? 200 : 502 });
  },
};
"""


# ------------------------------------------------------------------ validation & config readers


def normalize_worker_url(raw: str) -> str:
    """Validate and canonicalize a YouTube WebSub Worker callback URL.

    Empty string returns ``""``. Raises ``push_wake.SettingError`` on invalid URLs.
    """
    value = "" if raw is None else str(raw).strip()
    if not value:
        return ""
    if _CONTROL_OR_SPACE_RE.search(value):
        raise _pw.SettingError("Worker URL cannot contain spaces or control characters.")
    if len(value) > 512:
        raise _pw.SettingError("Worker URL is too long.")

    parts = urlsplit(value)
    scheme = (parts.scheme or "").lower()
    host = (parts.hostname or "").lower()
    if not host:
        raise _pw.SettingError("Worker URL must be a full URL like https://msr-youtube-wake.you.workers.dev")
    if parts.username is not None or parts.password is not None:
        raise _pw.SettingError("Worker URL cannot contain credentials.")
    if parts.query or parts.fragment:
        raise _pw.SettingError("Worker URL cannot contain a query string or #fragment.")

    if scheme == "https":
        pass
    elif scheme == "http" and host in _LOOPBACK_HOSTS:
        pass
    else:
        raise _pw.SettingError("Worker URL must use https:// (http:// is only allowed for localhost).")

    try:
        port = parts.port
    except ValueError:
        raise _pw.SettingError("Worker URL has an invalid port number.") from None

    segs = [s for s in (parts.path or "").split("/") if s]
    if any(s in (".", "..") for s in segs):
        raise _pw.SettingError("Worker URL path cannot contain '.' or '..' segments.")
    if segs and segs[-1].lower() == "health":
        segs = segs[:-1]

    host_fmt = f"[{host}]" if ":" in host else host
    default_port = 443 if scheme == "https" else 80
    netloc = f"{host_fmt}:{port}" if (port and port != default_port) else host_fmt
    suffix = ("/" + "/".join(segs)) if segs else ""
    return f"{scheme}://{netloc}{suffix}"


def validate_worker_url(raw: str) -> tuple[bool, str]:
    try:
        return True, normalize_worker_url(raw)
    except _pw.SettingError as exc:
        return False, str(exc)


def read_worker_url(config) -> str:
    return str(config.get("PushWake", "yt_worker_url", fallback="") or "").strip()


def read_hub_secret(config) -> str:
    return read_secret(config, "PushWake", "yt_hub_secret").strip()


def worker_host(worker_url: str) -> str:
    return _pw.topic_host(worker_url)


def _callback_fingerprint(worker_url: str, hub_secret: str) -> str:
    raw = f"{worker_url}\n{hub_secret}".encode("utf-8")
    return hashlib.sha256(raw).hexdigest()[:16]


# ------------------------------------------------------------------ HTTP helpers


def _http_request(
    method: str,
    url: str,
    *,
    headers: dict | None = None,
    body: bytes | None = None,
    timeout: float = HTTP_TIMEOUT,
    max_read: int = 262144,
) -> tuple[int, dict[str, str], bytes]:
    """Perform a single stdlib HTTP(S) request without blindly forwarding auth on redirects."""
    conn, path = _pw._open_http_connection(url, timeout=timeout)
    try:
        conn.request(method, path, body=body, headers=headers or {})
        resp = conn.getresponse()
        raw = resp.read(max_read)
        resp_headers = {k.lower(): v for k, v in resp.getheaders()}
        return resp.status, resp_headers, raw
    finally:
        try:
            conn.close()
        except Exception:
            pass


def _decode_body(raw: bytes, headers: dict[str, str]) -> bytes:
    enc = (headers.get("content-encoding") or "").lower()
    if "gzip" in enc:
        try:
            return gzip.decompress(raw)
        except OSError:
            return raw
    if "deflate" in enc:
        try:
            return zlib.decompress(raw)
        except zlib.error:
            return raw
    return raw


# ------------------------------------------------------------------ Worker health & Cloudflare deploy


def verify_worker(
    worker_url: str,
    *,
    timeout: float = 10.0,
    request_fn=None,
) -> dict:
    """Confirm the user's Cloudflare Worker responds on ``GET /health`` with ``NTFY_URL`` set."""
    ok, canonical = validate_worker_url(worker_url)
    if not ok or not canonical:
        return {"ok": False, "error": canonical or "Enter your Worker URL first."}
    host = worker_host(canonical)
    health_url = f"{canonical}/health"
    req = request_fn or _http_request
    try:
        status, _hdrs, raw = req("GET", health_url, headers={"User-Agent": USER_AGENT}, timeout=timeout)
    except Exception as exc:
        return {"ok": False, "error": f"Could not reach {host}: {type(exc).__name__}"}
    if status != 200:
        return {"ok": False, "error": f"{host}/health returned HTTP {status}. Check the Worker URL."}
    try:
        data = json.loads(raw.decode("utf-8", errors="replace"))
    except ValueError:
        return {"ok": False, "error": f"{host}/health did not return MSR Worker JSON."}
    if not isinstance(data, dict) or data.get("service") != "msr-yt-websub" or not data.get("ok"):
        return {"ok": False, "error": f"{host} is not running the MSR YouTube WebSub Worker."}
    if not data.get("configured"):
        return {
            "ok": False,
            "error": (
                f"Worker is live on {host}, but its NTFY_URL secret is not set yet. "
                "Add NTFY_URL under Worker Settings \u2192 Variables and Secrets in Cloudflare, then click Save & verify again."
            ),
        }
    hmac_on = bool(data.get("hmac"))
    return {
        "ok": True,
        "worker_url": canonical,
        "host": host,
        "hmac": hmac_on,
        "message": f"Worker verified on {host}" + (" (HMAC signed)." if hmac_on else "."),
    }


def _cf_api_error(data, status: int) -> str:
    if isinstance(data, dict):
        errs = data.get("errors")
        if isinstance(errs, list) and errs:
            first = errs[0]
            if isinstance(first, dict) and first.get("message"):
                return str(first["message"])
    return f"HTTP {status}"


def _build_worker_multipart(metadata: dict, script_js: str) -> tuple[str, bytes]:
    boundary = f"----MSRWorkerBoundary{secrets.token_hex(12)}"
    meta_bytes = json.dumps(metadata).encode("utf-8")
    js_bytes = script_js.encode("utf-8")
    parts = [
        (
            f"--{boundary}\r\n"
            f'Content-Disposition: form-data; name="metadata"\r\n'
            f"Content-Type: application/json\r\n\r\n"
        ).encode("utf-8") + meta_bytes + b"\r\n",
        (
            f"--{boundary}\r\n"
            f'Content-Disposition: form-data; name="worker.js"; filename="worker.js"\r\n'
            f"Content-Type: application/javascript+module\r\n\r\n"
        ).encode("utf-8") + js_bytes + b"\r\n",
        f"--{boundary}--\r\n".encode("utf-8"),
    ]
    return f"multipart/form-data; boundary={boundary}", b"".join(parts)


def deploy_cloudflare_worker(
    api_token: str,
    ntfy_url: str,
    *,
    ntfy_token: str = "",
    account_id: str = "",
    script_name: str = DEFAULT_SCRIPT_NAME,
    hub_secret: str = "",
    api_fn=None,
    verify_fn=None,
    sleep_fn: Callable[[float], None] = time.sleep,
) -> dict:
    """Deploy the stateless YouTube WebSub Worker to the user's free Cloudflare account.

    The Cloudflare ``api_token`` is used in memory only for this call and is
    NEVER stored on disk or logged. Binds ``NTFY_URL``, freshly generated
    ``HUB_SECRET`` (HMAC-SHA1), and optional ``NTFY_TOKEN`` as Cloudflare secrets.
    """
    tok = str(api_token or "").strip()
    if not tok:
        return {"ok": False, "error": "Paste your Cloudflare API token first."}
    if _CONTROL_OR_SPACE_RE.search(tok):
        return {"ok": False, "error": "Cloudflare API token cannot contain spaces or line breaks."}

    ok_url, canonical_ntfy = _pw.validate_topic_url(ntfy_url)
    if not ok_url or not canonical_ntfy:
        return {"ok": False, "error": canonical_ntfy or "Generate or set a Topic URL first."}

    sname = str(script_name or DEFAULT_SCRIPT_NAME).strip().lower()
    if not _SCRIPT_NAME_RE.fullmatch(sname):
        return {"ok": False, "error": "Worker script name must use lowercase letters, digits, and '-'."}

    acc = str(account_id or "").strip()
    if acc and not _ACCOUNT_ID_RE.fullmatch(acc):
        return {"ok": False, "error": "Cloudflare Account ID must be a 32-character hex ID (or leave blank to auto-detect)."}

    secret = str(hub_secret or "").strip() or secrets.token_urlsafe(32)
    req = api_fn or _http_request
    auth_headers = {
        "Authorization": f"Bearer {tok}",
        "User-Agent": USER_AGENT,
    }

    def _cf_call(method: str, path: str, *, headers: dict | None = None, body: bytes | None = None):
        hdrs = dict(auth_headers)
        if headers:
            hdrs.update(headers)
        status, _rh, raw = req(
            method,
            f"https://{CLOUDFLARE_API_HOST}{path}",
            headers=hdrs,
            body=body,
            timeout=20.0,
        )
        try:
            data = json.loads(raw.decode("utf-8", errors="replace")) if raw else {}
        except ValueError:
            data = {}
        return status, data

    # 1. Auto-detect Account ID if not supplied
    if not acc:
        try:
            st, data = _cf_call("GET", "/client/v4/accounts?per_page=20")
        except Exception as exc:
            return {"ok": False, "error": f"Could not reach Cloudflare API: {type(exc).__name__}"}
        if st in (401, 403):
            return {
                "ok": False,
                "error": (
                    "Cloudflare rejected the API token. Create a token using the "
                    "'Edit Cloudflare Workers' template and paste the full token."
                ),
            }
        if st != 200 or not data.get("success"):
            return {"ok": False, "error": f"Cloudflare account lookup failed: {_cf_api_error(data, st)}"}
        accounts = data.get("result") or []
        if not accounts:
            return {
                "ok": False,
                "error": (
                    "No Cloudflare accounts returned for this token. Paste your Account ID "
                    "or make sure the token has 'Account Settings: Read'."
                ),
            }
        if len(accounts) > 1:
            choices = ", ".join(f"{a.get('name', '?')} ({a.get('id', '?')})" for a in accounts[:5])
            return {
                "ok": False,
                "error": f"Multiple Cloudflare accounts found ({choices}). Paste the Account ID you want to use.",
            }
        acc = str(accounts[0].get("id") or "").strip()
        if not acc:
            return {"ok": False, "error": "Cloudflare did not return an Account ID."}

    # 2. Look up the account's *.workers.dev subdomain
    try:
        st, data = _cf_call("GET", f"/client/v4/accounts/{acc}/workers/subdomain")
    except Exception as exc:
        return {"ok": False, "error": f"Could not reach Cloudflare API: {type(exc).__name__}"}
    if st in (401, 403):
        return {
            "ok": False,
            "error": (
                "Cloudflare denied Workers access for this token. Make sure it uses the "
                "'Edit Cloudflare Workers' template."
            ),
        }
    if st == 404 or not (data.get("result") or {}).get("subdomain"):
        return {
            "ok": False,
            "error": (
                "Your Cloudflare account does not have a free *.workers.dev subdomain yet. "
                f"Open https://dash.cloudflare.com/{acc}/workers-and-pages once to pick your subdomain, "
                "then click Deploy again."
            ),
        }
    subdomain = str(data["result"]["subdomain"]).strip().lower()

    # 3. Upload Worker script + encrypted secret_text bindings atomically
    bindings = [
        {"type": "secret_text", "name": "NTFY_URL", "text": canonical_ntfy},
        {"type": "secret_text", "name": "HUB_SECRET", "text": secret},
    ]
    if (ntfy_token or "").strip():
        bindings.append({"type": "secret_text", "name": "NTFY_TOKEN", "text": ntfy_token.strip()})

    metadata = {
        "main_module": "worker.js",
        "compatibility_date": "2024-11-01",
        "bindings": bindings,
    }
    content_type, body = _build_worker_multipart(metadata, WORKER_JS)
    try:
        st, data = _cf_call(
            "PUT",
            f"/client/v4/accounts/{acc}/workers/scripts/{sname}",
            headers={"Content-Type": content_type},
            body=body,
        )
    except Exception as exc:
        return {"ok": False, "error": f"Worker upload failed: {type(exc).__name__}"}
    if st not in (200, 201) or not data.get("success"):
        return {"ok": False, "error": f"Cloudflare Worker upload failed: {_cf_api_error(data, st)}"}

    # 4. Enable the *.workers.dev route for this Worker
    try:
        st, data = _cf_call(
            "POST",
            f"/client/v4/accounts/{acc}/workers/scripts/{sname}/subdomain",
            headers={"Content-Type": "application/json"},
            body=b'{"enabled":true}',
        )
    except Exception as exc:
        return {"ok": False, "error": f"Could not enable workers.dev route: {type(exc).__name__}"}
    if st not in (200, 201) or not data.get("success"):
        return {"ok": False, "error": f"Could not enable workers.dev route: {_cf_api_error(data, st)}"}

    worker_url = f"https://{sname}.{subdomain}.workers.dev"

    # 5. Brief health verification (allow a couple seconds for Cloudflare edge propagation)
    verifier = verify_fn or verify_worker
    verified = False
    for attempt in range(3):
        if attempt > 0:
            sleep_fn(1.5)
        check = verifier(worker_url)
        if isinstance(check, dict) and check.get("ok"):
            verified = True
            break

    msg = (
        f"Deployed and verified {worker_url} (HMAC signed)."
        if verified
        else f"Deployed {worker_url} (HMAC signed; edge propagation may take a few seconds)."
    )
    return {
        "ok": True,
        "worker_url": worker_url,
        "hub_secret": secret,
        "account_id": acc,
        "subdomain": subdomain,
        "verified": verified,
        "message": msg,
    }


# ------------------------------------------------------------------ YouTube channel ID resolution & PubSubHubbub


def extract_youtube_channel_id(html: str) -> str | None:
    """Extract canonical ``UC...`` channel ID from a YouTube channel page's HTML."""
    if not html:
        return None
    for pat in _HTML_UC_PATTERNS:
        m = pat.search(html)
        if m:
            return m.group(1)
    return None


def resolve_youtube_channel_id(
    channel_key: str,
    *,
    timeout: float = HTTP_TIMEOUT,
    request_fn=None,
) -> str | None:
    """Resolve ``youtube:@handle`` (or ``youtube:UC...``) to a canonical ``UC...`` ID."""
    parsed = parse_channel_key(channel_key)
    if not parsed or parsed[0].lower() != "youtube":
        return None
    ident = parsed[1].strip().strip("/")
    if not ident:
        return None
    if _UC_ID_RE.fullmatch(ident):
        return ident

    if ident.startswith("@") or ident.startswith(("c/", "user/", "channel/")):
        path = ident
    else:
        path = f"@{ident}"
    url = f"https://www.youtube.com/{path}"
    headers = {
        "User-Agent": _YT_BROWSER_UA,
        "Accept-Language": "en-US,en;q=0.9",
        "Accept-Encoding": "gzip",
        # Bypass EU consent interstitial so the channel page HTML is served directly.
        "Cookie": "SOCS=CAESEwgDEgk0ODE3Nzk3MjQaAmVuIAEaBgiA_LyaBg",
    }
    req = request_fn or _http_request
    try:
        status, resp_hdrs, raw = req("GET", url, headers=headers, timeout=timeout, max_read=393216)
    except Exception:
        return None
    if status in (301, 302, 303, 307, 308):
        loc = resp_hdrs.get("location") or ""
        m = re.search(r"/channel/(UC[A-Za-z0-9_-]{18,32})", loc)
        if m:
            return m.group(1)
        return None
    if status != 200:
        return None
    html = _decode_body(raw, resp_hdrs).decode("utf-8", errors="replace")
    return extract_youtube_channel_id(html)


def subscribe_channel(
    channel_id: str,
    callback_url: str,
    *,
    hub_secret: str = "",
    mode: str = "subscribe",
    lease_seconds: int = LEASE_SECONDS,
    timeout: float = HTTP_TIMEOUT,
    request_fn=None,
) -> tuple[bool, str]:
    """Send one Google PubSubHubbub subscribe/unsubscribe request for *channel_id*."""
    if not _UC_ID_RE.fullmatch(str(channel_id or "").strip()):
        return False, "invalid channel id"
    ok_cb, canonical_cb = validate_worker_url(callback_url)
    if not ok_cb or not canonical_cb:
        return False, canonical_cb or "missing callback URL"

    form = {
        "hub.mode": mode,
        "hub.topic": YT_FEED_TEMPLATE.format(channel_id=channel_id),
        "hub.callback": canonical_cb,
        "hub.verify": "async",
    }
    if mode == "subscribe":
        form["hub.lease_seconds"] = str(int(lease_seconds))
        if (hub_secret or "").strip():
            form["hub.secret"] = hub_secret.strip()

    body = urlencode(form).encode("utf-8")
    headers = {
        "Content-Type": "application/x-www-form-urlencoded",
        "User-Agent": USER_AGENT,
    }
    req = request_fn or _http_request
    try:
        status, _hdrs, _raw = req("POST", PUBSUB_HUB_URL, headers=headers, body=body, timeout=timeout)
    except Exception as exc:
        return False, type(exc).__name__
    if status in (200, 202, 204):
        return True, ""
    return False, f"HTTP {status}"


# ------------------------------------------------------------------ state persistence & manager


def state_path_for(data_dir: str) -> str:
    return os.path.join(os.path.abspath(data_dir or "."), STATE_FILENAME)


def load_state(path: str) -> dict:
    try:
        with open(path, "r", encoding="utf-8") as fh:
            data = json.load(fh)
        if isinstance(data, dict):
            return {
                "channel_ids": dict(data.get("channel_ids") or {}),
                "leases": dict(data.get("leases") or {}),
            }
    except (FileNotFoundError, ValueError, OSError):
        pass
    return {"channel_ids": {}, "leases": {}}


def save_state(path: str, state: dict) -> None:
    try:
        payload = json.dumps(state, indent=2, sort_keys=True).encode("utf-8")
        _history.atomic_write(path, payload)
    except Exception:
        logging.debug("yt_websub: could not save state", exc_info=True)


def config_status_snapshot(config, data_dir: str = ".") -> dict:
    """Secret-free status snapshot when no recording session is running."""
    worker_url = read_worker_url(config)
    ok_w, canonical_w = validate_worker_url(worker_url) if worker_url else (False, "")
    enabled = _pw.push_wake_enabled(config)
    if not ok_w:
        return {
            "configured": False,
            "active": False,
            "worker_host": "",
            "subscribed": 0,
            "total_youtube": 0,
            "failed": 0,
            "line": "Not configured",
            "error": canonical_w if worker_url else "",
        }
    host = worker_host(canonical_w)
    if not enabled:
        return {
            "configured": True,
            "active": False,
            "worker_host": host,
            "subscribed": 0,
            "total_youtube": 0,
            "failed": 0,
            "line": f"Configured ({host}) \u00b7 enable external alerts above",
            "error": "",
        }
    state = load_state(state_path_for(data_dir))
    fp = _callback_fingerprint(canonical_w, read_hub_secret(config))
    now = time.time()
    active_leases = sum(
        1 for entry in (state.get("leases") or {}).values()
        if isinstance(entry, dict)
        and entry.get("callback_fp") == fp
        and float(entry.get("renew_after") or 0) > now
    )
    extra = f" \u00b7 {active_leases} channel{'s' if active_leases != 1 else ''} subscribed" if active_leases else ""
    return {
        "configured": True,
        "active": False,
        "worker_host": host,
        "subscribed": active_leases,
        "total_youtube": active_leases,
        "failed": 0,
        "line": f"Ready ({host}){extra}",
        "error": "",
    }


class YouTubeWebSubManager:
    """Background auto-subscriber and 4-day lease renewer for YouTube channels."""

    def __init__(
        self,
        config,
        *,
        data_dir: str = ".",
        on_aliases_updated: Callable[[dict[str, list[str]]], None] | None = None,
        resolve_fn=None,
        subscribe_fn=None,
        wall_clock: Callable[[], float] = time.time,
        sleep_fn: Callable[[float], None] = time.sleep,
        spacing_seconds: float = CHANNEL_SPACING_SECONDS,
    ):
        self.config = config
        self.data_dir = data_dir
        self._state_path = state_path_for(data_dir)
        self._on_aliases_updated = on_aliases_updated
        self._resolve_fn = resolve_fn or resolve_youtube_channel_id
        self._subscribe_fn = subscribe_fn or subscribe_channel
        self._wall_clock = wall_clock
        self._sleep_fn = sleep_fn
        self._spacing = float(spacing_seconds)
        self.logger = logging.getLogger()

        self._lock = threading.RLock()
        self._stop = threading.Event()
        self._wake = threading.Event()
        self._thread: threading.Thread | None = None
        self._yt_channels: list[str] = []
        self._state = load_state(self._state_path)
        self._subscribed_count = 0
        self._failed_count = 0
        self._last_error = ""

    def configured(self) -> bool:
        if not _pw.push_wake_enabled(self.config):
            return False
        raw = read_worker_url(self.config)
        ok, canonical = validate_worker_url(raw) if raw else (False, "")
        return bool(ok and canonical)

    def _build_aliases_locked(self) -> dict[str, list[str]]:
        aliases: dict[str, list[str]] = {}
        cids = self._state.get("channel_ids") or {}
        for key in self._yt_channels:
            parsed = parse_channel_key(key)
            if not parsed or parsed[0].lower() != "youtube":
                continue
            ident = parsed[1].strip()
            uc = ident if _UC_ID_RE.fullmatch(ident) else cids.get(key.lower())
            if uc:
                bucket = aliases.setdefault(uc.lower(), [])
                if key not in bucket:
                    bucket.append(key)
        return aliases

    def _emit_aliases(self) -> None:
        if self._on_aliases_updated is None:
            return
        with self._lock:
            aliases = self._build_aliases_locked()
        try:
            self._on_aliases_updated(aliases)
        except Exception:
            logging.debug("yt_websub: alias callback failed", exc_info=True)

    def set_channels(self, keys: Iterable[str]) -> None:
        yt = []
        for k in keys or ():
            parsed = parse_channel_key(k)
            if parsed and parsed[0].lower() == "youtube" and k not in yt:
                yt.append(k)
        with self._lock:
            self._yt_channels = yt
        self._emit_aliases()
        self._wake.set()

    def start(self) -> None:
        with self._lock:
            if self._thread and self._thread.is_alive():
                self._wake.set()
                return
            self._stop.clear()
            self._wake.set()
            self._thread = threading.Thread(target=self._run, daemon=True, name="yt-websub-sync")
            self._thread.start()

    def stop(self) -> None:
        self._stop.set()
        self._wake.set()
        with self._lock:
            t = self._thread
        if t is not None and t.is_alive() and t is not threading.current_thread():
            t.join(timeout=2.5)
        with self._lock:
            self._thread = None

    def sync(self) -> None:
        """Trigger an immediate background subscription check."""
        self._emit_aliases()
        self._wake.set()

    def status(self) -> dict:
        raw_url = read_worker_url(self.config)
        ok_w, canonical_w = validate_worker_url(raw_url) if raw_url else (False, "")
        host = worker_host(canonical_w) if ok_w else ""
        enabled = _pw.push_wake_enabled(self.config)
        with self._lock:
            total = len(self._yt_channels)
            sub = self._subscribed_count
            failed = self._failed_count
            err = self._last_error
        if not ok_w:
            line = "Not configured"
        elif not enabled:
            line = f"Configured ({host}) \u00b7 enable external alerts above"
        elif total == 0:
            line = f"Ready ({host}) \u00b7 no enabled YouTube channels"
        elif failed and sub == 0:
            line = f"Error ({host}): {err}" if err else f"Subscription failed ({host})"
        elif failed:
            line = f"Active ({host}) \u00b7 {sub}/{total} subscribed ({failed} failed)"
        else:
            line = f"Active ({host}) \u00b7 {sub}/{total} YouTube channel{'s' if total != 1 else ''} subscribed"
        return {
            "configured": bool(ok_w),
            "active": bool(ok_w and enabled),
            "worker_host": host,
            "subscribed": sub,
            "total_youtube": total,
            "failed": failed,
            "line": line,
            "error": err,
        }

    def sync_now(self, channels: Iterable[str] | None = None, *, force: bool = False) -> dict:
        """Run one synchronous resolve + subscribe/renew pass for enabled YouTube channels."""
        if channels is not None:
            self.set_channels(channels)

        raw_url = read_worker_url(self.config)
        ok_w, worker_url = validate_worker_url(raw_url) if raw_url else (False, "")
        if not ok_w or not worker_url:
            with self._lock:
                self._subscribed_count = 0
                self._failed_count = 0
                self._last_error = ""
            return {"ok": False, "error": "Set up a Cloudflare Worker URL first."}

        if not _pw.push_wake_enabled(self.config):
            return {"ok": False, "error": "Enable External push alerts first."}

        hub_secret = read_hub_secret(self.config)
        fp = _callback_fingerprint(worker_url, hub_secret)
        with self._lock:
            yt_list = list(self._yt_channels)
            cids = dict(self._state.get("channel_ids") or {})
            leases = dict(self._state.get("leases") or {})

        now = self._wall_clock()
        subscribed = 0
        newly_subscribed = 0
        failed = 0
        last_err = ""
        dirty = False

        for idx, key in enumerate(yt_list):
            if self._stop.is_set():
                break
            parsed = parse_channel_key(key)
            if not parsed or parsed[0].lower() != "youtube":
                continue
            ident = parsed[1].strip()
            if _UC_ID_RE.fullmatch(ident):
                uc_id = ident
            else:
                uc_id = cids.get(key.lower())
                if not uc_id:
                    uc_id = self._resolve_fn(key)
                    if uc_id:
                        cids[key.lower()] = uc_id
                        dirty = True
                        with self._lock:
                            self._state["channel_ids"] = dict(cids)
                        self._emit_aliases()
                    else:
                        failed += 1
                        last_err = f"could not resolve channel ID for {key}"
                        self.logger.warning(f"YouTube WebSub: {last_err}")
                        continue

            lease = leases.get(uc_id) if isinstance(leases.get(uc_id), dict) else None
            needs_sub = (
                force
                or lease is None
                or lease.get("callback_fp") != fp
                or float(lease.get("renew_after") or 0) <= now
            )
            if not needs_sub:
                subscribed += 1
                continue

            if idx > 0 and self._spacing > 0 and not self._stop.is_set():
                self._sleep_fn(self._spacing)

            ok_sub, err = self._subscribe_fn(
                uc_id, worker_url, hub_secret=hub_secret, mode="subscribe", lease_seconds=LEASE_SECONDS,
            )
            if ok_sub:
                leases[uc_id] = {
                    "callback_fp": fp,
                    "subscribed_at": round(now, 1),
                    "renew_after": round(now + RENEW_AFTER_SECONDS, 1),
                }
                dirty = True
                subscribed += 1
                newly_subscribed += 1
            else:
                failed += 1
                last_err = err or "subscribe failed"
                self.logger.warning(f"YouTube WebSub: subscribe failed for {key} ({last_err})")

        with self._lock:
            self._state["channel_ids"] = cids
            self._state["leases"] = leases
            self._subscribed_count = subscribed
            self._failed_count = failed
            self._last_error = last_err
        if dirty:
            save_state(self._state_path, self._state)
        self._emit_aliases()

        if newly_subscribed:
            self.logger.info(
                f"YouTube WebSub: subscribed {newly_subscribed} channel(s) "
                f"({subscribed}/{len(yt_list)} active via {worker_host(worker_url)})"
            )

        total = len(yt_list)
        if total == 0:
            msg = f"Worker ready ({worker_host(worker_url)}). Add/enable YouTube channels to subscribe automatically."
        elif failed == 0:
            msg = f"Subscribed {subscribed}/{total} YouTube channel{'s' if total != 1 else ''}."
        elif subscribed > 0:
            msg = f"Subscribed {subscribed}/{total} YouTube channels ({failed} failed: {last_err})."
        else:
            return {"ok": False, "error": f"Could not subscribe YouTube channels: {last_err}"}
        return {
            "ok": True,
            "subscribed": subscribed,
            "newly_subscribed": newly_subscribed,
            "total": total,
            "failed": failed,
            "message": msg,
        }

    def _run(self) -> None:
        while not self._stop.is_set():
            self._wake.clear()
            try:
                if self.configured():
                    self.sync_now()
            except Exception as exc:
                self.logger.debug(f"YouTube WebSub sync loop error: {exc}")
            self._wake.wait(timeout=CHECK_INTERVAL_SECONDS)
