"""Tests for external go-live push wake (msr/push_wake.py, config secrets, and Tk/Qt Options)."""
from __future__ import annotations

from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import logging
import os
import queue
import sys
import tempfile
import threading
import time
import unittest
from unittest import mock

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

from msr import control, dpapi, history, push_wake as pw, status as status_mod  # noqa: E402
from msr.config import Config, read_secret, secret_is_saved  # noqa: E402
from msr.telegram_queue import config_for_worker  # noqa: E402
from msr.util import redact_for_log  # noqa: E402


class FakeSseStream:
    """Thread-safe queue-backed fake SSE stream for deterministic offline tests."""

    def __init__(self, status=200, headers=None):
        self.status = status
        self.headers = headers or {}
        self._q: queue.Queue[bytes | None] = queue.Queue()
        self.closed = False

    def push_line(self, line: str | bytes) -> None:
        raw = line.encode("utf-8") if isinstance(line, str) else line
        self._q.put(raw)

    def push_event(self, obj: dict | str) -> None:
        data = json.dumps(obj) if isinstance(obj, dict) else str(obj)
        self.push_line(f"data: {data}\n")
        self.push_line("\n")

    def eof(self) -> None:
        self._q.put(None)

    def readline(self, limit: int = -1) -> bytes:
        if self.closed:
            return b""
        item = self._q.get()
        if item is None:
            return b""
        if limit > 0 and len(item) > limit:
            # Emulate buffered readline(limit) returning chunks
            self._q.put(item[limit:])
            return item[:limit]
        return item

    def close(self) -> None:
        self.closed = True
        self._q.put(None)


class FakeRecorder:
    def __init__(self):
        self.is_running = True
        self.wakes: list[tuple[str, bool]] = []
        self.woke_event = threading.Event()

    def check_now(self, key: str, *, from_push: bool = False) -> None:
        self.wakes.append((key, bool(from_push)))
        self.woke_event.set()


class TopicUrlValidationTests(unittest.TestCase):
    def test_generate_private_topic_url_is_valid_and_unique(self):
        u1 = pw.generate_private_topic_url()
        u2 = pw.generate_private_topic_url()
        self.assertNotEqual(u1, u2)
        self.assertTrue(u1.startswith("https://ntfy.sh/msr-"))
        ok, canonical = pw.validate_topic_url(u1)
        self.assertTrue(ok, canonical)
        self.assertEqual(canonical, u1)
        self.assertEqual(pw.sse_url_for(u1), u1 + "/sse")
        self.assertEqual(pw.topic_host(u1), "ntfy.sh")

    def test_normalize_strips_streaming_suffixes_and_allows_localhost_http(self):
        self.assertEqual(
            pw.normalize_topic_url("https://ntfy.sh/msr-abcdefghijkl/sse"),
            "https://ntfy.sh/msr-abcdefghijkl",
        )
        self.assertEqual(
            pw.normalize_topic_url("https://ntfy.sh/msr-abcdefghijkl/json/"),
            "https://ntfy.sh/msr-abcdefghijkl",
        )
        self.assertEqual(
            pw.normalize_topic_url("http://127.0.0.1:8080/localtopic"),
            "http://127.0.0.1:8080/localtopic",
        )
        self.assertEqual(
            pw.normalize_topic_url("https://ntfy.example.com/alerts/live"),
            "https://ntfy.example.com/alerts/live",
        )
        self.assertEqual(pw.normalize_topic_url(""), "")

    def test_rejects_unsafe_or_weak_urls(self):
        bad_urls = [
            "http://ntfy.sh/msr-abcdefghijkl",            # remote plaintext HTTP
            "http://example.com/alerts",                   # remote plaintext HTTP
            "file:///etc/passwd",                          # wrong scheme
            "javascript:alert(1)",                         # wrong scheme
            "https://ntfy.sh/test",                        # short public topic
            "https://ntfy.sh/",                            # missing topic
            "https://user:pass@ntfy.sh/msr-abcdefghijkl",  # embedded credentials
            "https://ntfy.sh/msr-abcdefghijkl#frag",       # fragment
            "https://ntfy.example.com/a/../b",             # traversal
            "https://ntfy.sh/msr-abc\ndefghijkl",          # newline
            "https://ntfy.sh/msr-abc defghijkl",           # space
            "not-a-url",
        ]
        for url in bad_urls:
            ok, msg = pw.validate_topic_url(url)
            self.assertFalse(ok, f"Expected rejection for {url!r}, got {msg!r}")

    def test_mask_topic_url_hides_secret_middle(self):
        url = "https://ntfy.sh/msr-SuperSecretToken1234567890wxyz"
        masked = pw.mask_topic_url(url)
        self.assertEqual(masked, "https://ntfy.sh/msr-\u2022\u2022\u2022\u2022wxyz")
        self.assertNotIn("SuperSecret", masked)

    def test_redact_for_log_scrubs_ntfy_topic(self):
        secret_url = "https://ntfy.sh/msr-VeryPrivateTopicName99999"
        redacted = redact_for_log(f"GET {secret_url}/sse failed")
        self.assertNotIn("VeryPrivateTopicName99999", redacted)
        self.assertIn("https://ntfy.sh/***", redacted)


class MatchingTests(unittest.TestCase):
    WATCHED = [
        "youtube:@OhDough",
        "youtube:@LofiGirl",
        "youtube:UC1234567890abcdef",
        "tiktok:@alice_streams",
        "twitch:alice_streams",
        "vimp",
        "ed",
        "rumble:newsroom",
        "custom:https://chaturbate.com/carol/",
    ]

    def test_parse_sse_events(self):
        self.assertEqual(pw.parse_sse_data('{"event":"open"}'), {"kind": "open"})
        self.assertEqual(pw.parse_sse_data('{"event":"keepalive"}'), {"kind": "keepalive"})
        self.assertIsNone(pw.parse_sse_data('{"event":"poll_request"}'))
        test_ev = pw.parse_sse_data(json.dumps({
            "id": "t1", "event": "message", "message": json.dumps({"msr_test": "abc123"}),
        }))
        self.assertEqual(test_ev, {"kind": "test", "nonce": "abc123", "id": "t1"})
        self.assertEqual(pw.match_wake_channels(test_ev, self.WATCHED), [])

    def test_tier1_explicit_keys_and_json_channel(self):
        msg = pw.parse_sse_data(json.dumps({
            "id": "1", "event": "message",
            "message": json.dumps({"channel": "youtube:@OhDough"}),
        }))
        self.assertEqual(pw.match_wake_channels(msg, self.WATCHED), ["youtube:@OhDough"])

        msg2 = pw.parse_sse_data(json.dumps({
            "id": "2", "event": "message", "message": "tiktok:alice_streams is live!",
        }))
        self.assertEqual(pw.match_wake_channels(msg2, self.WATCHED), ["tiktok:@alice_streams"])

        msg3 = pw.parse_sse_data(json.dumps({
            "id": "3", "event": "message", "message": "kick:vimp",
        }))
        self.assertEqual(pw.match_wake_channels(msg3, self.WATCHED), ["vimp"])

    def test_tier2_urls_in_message_or_click(self):
        cases = [
            ("https://www.youtube.com/@OhDough/live", ["youtube:@OhDough"]),
            ("https://youtube.com/channel/UC1234567890abcdef", ["youtube:UC1234567890abcdef"]),
            ("https://www.tiktok.com/@alice_streams/live", ["tiktok:@alice_streams"]),
            ("https://twitch.tv/alice_streams", ["twitch:alice_streams"]),
            ("https://kick.com/vimp", ["vimp"]),
            ("https://rumble.com/c/newsroom", ["rumble:newsroom"]),
            ("https://chaturbate.com/carol/", ["custom:https://chaturbate.com/carol/"]),
        ]
        for url, expected in cases:
            msg = pw.parse_sse_data(json.dumps({"event": "message", "click": url, "message": "live now"}))
            self.assertEqual(pw.match_wake_channels(msg, self.WATCHED), expected, url)

    def test_tier3_phone_notifications_and_platform_disambiguation(self):
        # Android TikTok notification: disambiguates tiktok:@alice_streams from twitch:alice_streams
        tt_msg = pw.parse_sse_data(json.dumps({
            "event": "message",
            "title": "TikTok",
            "message": "@alice_streams went LIVE!",
        }))
        self.assertEqual(pw.match_wake_channels(tt_msg, self.WATCHED), ["tiktok:@alice_streams"])

        # Android Twitch notification: wakes ONLY twitch:alice_streams
        tw_msg = pw.parse_sse_data(json.dumps({
            "event": "message",
            "title": "Twitch",
            "message": "alice_streams is live now!",
        }))
        self.assertEqual(pw.match_wake_channels(tw_msg, self.WATCHED), ["twitch:alice_streams"])

        # Android YouTube notification with spaced display name ("Lofi Girl" -> youtube:@LofiGirl)
        yt_msg = pw.parse_sse_data(json.dumps({
            "event": "message",
            "title": "YouTube",
            "message": "Lofi Girl is live: beats to relax/study to",
        }))
        self.assertEqual(pw.match_wake_channels(yt_msg, self.WATCHED), ["youtube:@LofiGirl"])

    def test_allowlist_short_name_and_max_matches_safety(self):
        # Unwatched channel is never returned
        unwatched = pw.parse_sse_data(json.dumps({
            "event": "message", "message": "youtube:@NotInRoster https://tiktok.com/@stranger",
        }))
        self.assertEqual(pw.match_wake_channels(unwatched, self.WATCHED), [])

        # 2-letter handle "ed" does not false-positive in prose, but matches explicit kick:ed or @ed
        prose = pw.parse_sse_data(json.dumps({"event": "message", "message": "ed is here and edited"}))
        self.assertEqual(pw.match_wake_channels(prose, self.WATCHED), [])
        explicit = pw.parse_sse_data(json.dumps({"event": "message", "message": "kick:ed"}))
        self.assertEqual(pw.match_wake_channels(explicit, self.WATCHED), ["ed"])

        # Cap matches per message to 3
        many = [f"kickchan{i}" for i in range(10)]
        flood = pw.parse_sse_data(json.dumps({
            "event": "message",
            "message": " ".join(f"kick:{c}" for c in many),
        }))
        matched = pw.match_wake_channels(flood, many)
        self.assertEqual(len(matched), 3)


class ListenerAndTestWakeTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        env = mock.patch.dict(os.environ, {"MSR_SECRET_DIR": os.path.join(self.tmp.name, "keys")})
        env.start()
        self.addCleanup(env.stop)
        self.cfg = Config(os.path.join(self.tmp.name, "config.ini"))
        self.topic = pw.generate_private_topic_url()
        control.apply_setting(self.cfg, "PushWake", "enabled", "true")
        control.apply_setting(self.cfg, "PushWake", "topic_url", self.topic)
        control.apply_setting(self.cfg, "PushWake", "token", "tk_secret_987654")

    def test_sse_listener_wakes_dedupes_rate_limits_and_handles_oversized_lines(self):
        now = [1000.0]
        wall = [1700000000.0]
        streams: list[FakeSseStream] = []
        seen_headers: list[dict] = []

        def factory(url, headers, timeout):
            seen_headers.append(dict(headers))
            st = FakeSseStream(status=200)
            streams.append(st)
            return st

        rec = FakeRecorder()
        listener = pw.ExternalPushListener(
            rec, self.cfg, clock=lambda: now[0], wall_clock=lambda: wall[0], stream_factory=factory,
        )
        listener.set_channels(["youtube:@OhDough", "tiktok:@alice_streams"])
        self.addCleanup(listener.stop)
        listener.start()

        # Wait for connection
        deadline = time.monotonic() + 3.0
        while not listener.is_connected() and time.monotonic() < deadline:
            time.sleep(0.01)
        self.assertTrue(listener.is_connected())
        self.assertEqual(seen_headers[0].get("Authorization"), "Bearer tk_secret_987654")

        st = streams[0]
        st.push_event({"event": "open"})

        # 1. Valid wake
        st.push_event({
            "id": "m1", "event": "message", "time": wall[0],
            "title": "YouTube", "message": "OhDough is live!",
        })
        self.assertTrue(rec.woke_event.wait(2.0))
        self.assertEqual(rec.wakes, [("youtube:@OhDough", True)])

        # 2. Duplicate message id suppressed
        st.push_event({
            "id": "m1", "event": "message", "time": wall[0],
            "title": "YouTube", "message": "OhDough is live!",
        })
        # 3. Different id within 30s cooldown suppressed
        now[0] += 10.0
        st.push_event({
            "id": "m2", "event": "message", "time": wall[0],
            "title": "YouTube", "message": "OhDough is live!",
        })
        # 4. Stale message (>180s old) suppressed
        st.push_event({
            "id": "m3", "event": "message", "time": wall[0] - 500.0,
            "title": "TikTok", "message": "@alice_streams went LIVE!",
        })
        # 5. Oversized >16 KiB line safely skipped, followed by a valid TikTok wake
        st.push_line("data: " + ("x" * (pw.MAX_LINE_BYTES + 200)) + "\n")
        st.push_line("\n")
        rec.woke_event.clear()
        st.push_event({
            "id": "m4", "event": "message", "time": wall[0],
            "title": "TikTok", "message": "@alice_streams went LIVE!",
        })
        self.assertTrue(rec.woke_event.wait(2.0))
        self.assertEqual(rec.wakes, [("youtube:@OhDough", True), ("tiktok:@alice_streams", True)])

        # 6. Round-trip test wake succeeds and does not leak topic or token
        def fake_publish(url, payload, headers, timeout):
            self.assertEqual(url, self.topic)
            self.assertEqual(headers.get("Authorization"), "Bearer tk_secret_987654")
            st.push_event({"id": "t1", "event": "message", "message": payload.decode("utf-8")})
            return 200

        res = pw.send_test_wake(self.cfg, listener=listener, timeout=3.0, publish_fn=fake_publish)
        self.assertTrue(res["ok"], res)
        self.assertTrue(res["round_trip"])
        self.assertIn("ntfy.sh", res["message"])
        self.assertNotIn(self.topic.split("/")[-1], res["message"])
        self.assertNotIn("tk_secret_987654", res["message"])

        # Status snapshot is secret-free
        st_info = listener.status()
        self.assertEqual(st_info["state"], "connected")
        self.assertEqual(st_info["host"], "ntfy.sh")
        self.assertEqual(st_info["wakes_received"], 2)
        self.assertNotIn(self.topic.split("/")[-1], json.dumps(st_info))
        self.assertNotIn("tk_secret_987654", json.dumps(st_info))

        # sync() with unchanged config does NOT open a second stream
        listener.sync()
        self.assertEqual(len(streams), 1)

        # Changing token causes sync() to reconnect cleanly
        control.apply_setting(self.cfg, "PushWake", "token", "tk_rotated_555")
        listener.sync()
        deadline = time.monotonic() + 3.0
        while len(streams) < 2 and time.monotonic() < deadline:
            time.sleep(0.01)
        self.assertEqual(len(streams), 2)
        self.assertEqual(seen_headers[1].get("Authorization"), "Bearer tk_rotated_555")

        # stop() terminates promptly even while readline() is blocking
        t0 = time.monotonic()
        listener.stop()
        self.assertLess(time.monotonic() - t0, 2.0)

    def test_send_test_wake_idle_and_auth_error(self):
        res_ok = pw.send_test_wake(self.cfg, listener=None, publish_fn=lambda *a: 200)
        self.assertTrue(res_ok["ok"])
        self.assertFalse(res_ok["round_trip"])
        self.assertIn("Start recording", res_ok["message"])

        res_401 = pw.send_test_wake(self.cfg, listener=None, publish_fn=lambda *a: 401)
        self.assertFalse(res_401["ok"])
        self.assertIn("401", res_401["error"])
        self.assertNotIn(self.topic.split("/")[-1], res_401["error"])

    def test_real_loopback_http_sse_round_trip_and_wake(self):
        """End-to-end over real TCP sockets: _HttpSseStream, send_test_wake POST, wake, and stop()."""
        subscribers: list[queue.Queue[bytes | None]] = []
        sub_lock = threading.Lock()
        expected_token = "tk_loopback_1234"
        expected_topic = "/msr-loopback-topic"

        class _Handler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, format, *args):
                pass

            def _send_chunk(self, data: bytes) -> None:
                header = f"{len(data):x}\r\n".encode("ascii")
                self.wfile.write(header + data + b"\r\n")
                self.wfile.flush()

            def do_GET(self):
                if self.headers.get("Authorization") != f"Bearer {expected_token}":
                    self.send_response(401)
                    self.send_header("Content-Length", "0")
                    self.end_headers()
                    return
                if self.path != expected_topic + "/sse":
                    self.send_response(404)
                    self.send_header("Content-Length", "0")
                    self.end_headers()
                    return
                self.send_response(200)
                self.send_header("Content-Type", "text/event-stream")
                self.send_header("Cache-Control", "no-cache")
                self.send_header("Transfer-Encoding", "chunked")
                self.end_headers()
                q: queue.Queue[bytes | None] = queue.Queue()
                with sub_lock:
                    subscribers.append(q)
                try:
                    self._send_chunk(b'data: {"event":"open"}\n\n')
                    while True:
                        chunk = q.get()
                        if chunk is None:
                            break
                        self._send_chunk(chunk)
                except OSError:
                    pass
                finally:
                    with sub_lock:
                        if q in subscribers:
                            subscribers.remove(q)

            def do_POST(self):
                if self.headers.get("Authorization") != f"Bearer {expected_token}":
                    self.send_response(401)
                    self.send_header("Content-Length", "0")
                    self.end_headers()
                    return
                if self.path != expected_topic:
                    self.send_response(404)
                    self.send_header("Content-Length", "0")
                    self.end_headers()
                    return
                n = int(self.headers.get("Content-Length") or "0")
                body = self.rfile.read(n).decode("utf-8", errors="replace")
                title = self.headers.get("Title", "")
                frame = json.dumps({
                    "id": f"id-{time.monotonic_ns()}",
                    "event": "message",
                    "time": int(time.time()),
                    "title": title,
                    "message": body,
                }).encode("utf-8")
                with sub_lock:
                    targets = list(subscribers)
                for q in targets:
                    q.put(b"data: " + frame + b"\n\n")
                reply = b'{"ok":true}'
                self.send_response(200)
                self.send_header("Content-Length", str(len(reply)))
                self.end_headers()
                self.wfile.write(reply)

        try:
            server = ThreadingHTTPServer(("127.0.0.1", 0), _Handler)
        except PermissionError as exc:
            self.skipTest(f"loopback socket bind blocked by sandbox: {exc}")
        server.daemon_threads = True
        srv_thread = threading.Thread(target=server.serve_forever, daemon=True)
        srv_thread.start()

        def _cleanup_server():
            with sub_lock:
                for q in list(subscribers):
                    q.put(None)
            server.shutdown()
            server.server_close()

        self.addCleanup(_cleanup_server)

        port = server.server_address[1]
        local_url = f"http://127.0.0.1:{port}{expected_topic}"
        control.apply_setting(self.cfg, "PushWake", "topic_url", local_url)
        control.apply_setting(self.cfg, "PushWake", "token", expected_token)

        rec = FakeRecorder()
        listener = pw.ExternalPushListener(rec, self.cfg)
        listener.set_channels(["youtube:@OhDough", "tiktok:@alice_streams"])
        self.addCleanup(listener.stop)
        listener.start()

        deadline = time.monotonic() + 3.0
        while not listener.is_connected() and time.monotonic() < deadline:
            time.sleep(0.02)
        self.assertTrue(listener.is_connected(), listener.status())

        # Real HTTP POST round-trip test via send_test_wake()
        test_res = pw.send_test_wake(self.cfg, listener=listener, timeout=3.0)
        self.assertTrue(test_res["ok"], test_res)
        self.assertTrue(test_res["round_trip"])

        # Real HTTP POST go-live alert wakes tiktok:@alice_streams
        conn, path = pw._open_http_connection(local_url, timeout=3.0)
        try:
            conn.request(
                "POST", path,
                body=b"@alice_streams went LIVE!",
                headers={"Authorization": f"Bearer {expected_token}", "Title": "TikTok"},
            )
            resp = conn.getresponse()
            resp.read()
            self.assertEqual(resp.status, 200)
        finally:
            conn.close()

        self.assertTrue(rec.woke_event.wait(3.0))
        self.assertEqual(rec.wakes, [("tiktok:@alice_streams", True)])

        # Clean stop interrupts blocking readline promptly
        t0 = time.monotonic()
        listener.stop()
        self.assertLess(time.monotonic() - t0, 2.0)

    def test_http_sse_stream_readline_retries_timeout_slices_aborts_and_times_out(self):
        class SliceResp:
            def __init__(self, events):
                self._events = list(events)

            def read1(self, _n):
                ev = self._events.pop(0)
                if isinstance(ev, BaseException):
                    raise ev
                return ev

        def make_stream(events, timeout=5.0):
            s = object.__new__(pw._HttpSseStream)
            s._conn = None
            s._resp = SliceResp(events)
            s._raw_sock = None
            s._buf = bytearray()
            s._eof = False
            s._closed = False
            s._read_timeout = timeout
            s._lock = threading.Lock()
            return s

        # Retries across short timeout slices and returns complete line.
        s = make_stream([TimeoutError("slice"), b"data: ok\n"], timeout=5.0)
        self.assertEqual(s.readline(1024), b"data: ok\n")

        # Returns b"" promptly once abort() closes the stream.
        s_abort = make_stream([TimeoutError("slice")], timeout=5.0)

        def abort_on_read(_n):
            s_abort._closed = True
            raise TimeoutError("slice")

        s_abort._resp.read1 = abort_on_read
        self.assertEqual(s_abort.readline(1024), b"")

        # Raises TimeoutError once the overall read timeout expires.
        s_timeout = make_stream([TimeoutError("slice")], timeout=1.0)
        clock = iter([10.0, 11.5])
        with mock.patch.object(pw.time, "monotonic", side_effect=lambda: next(clock)):
            with self.assertRaises(TimeoutError):
                s_timeout.readline(1024)


class SecretsAndSecurityIntegrationTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        env = mock.patch.dict(os.environ, {"MSR_SECRET_DIR": os.path.join(self.tmp.name, "keys")})
        env.start()
        self.addCleanup(env.stop)
        self.cfg_path = os.path.join(self.tmp.name, "config.ini")
        self.cfg = Config(self.cfg_path)
        self.topic = "https://ntfy.sh/msr-PrivateSecretTopic987654321"
        self.token = "tk_SuperSecretBearerToken999"

    def test_push_wake_secrets_encrypted_masked_stripped_from_history_workers_and_status(self):
        app = control.OfflineApp(self.cfg)
        self.addCleanup(app.close)
        ctl = control.Controller(app)

        r1 = ctl.handle("config_set", {"section": "PushWake", "key": "topic_url", "value": self.topic})
        r2 = ctl.handle("config_set", {"section": "PushWake", "key": "token", "value": self.token})
        self.assertTrue(r1["ok"], r1)
        self.assertTrue(r2["ok"], r2)
        self.assertEqual(r1["result"]["value"], "<set>")
        self.assertEqual(r2["result"]["value"], "<set>")
        self.assertEqual(r1["result"]["applies"], "now")

        # Plaintext never written to config.ini
        with open(self.cfg_path, encoding="utf-8") as fh:
            raw_ini = fh.read()
        self.assertNotIn("PrivateSecretTopic987654321", raw_ini)
        self.assertNotIn(self.token, raw_ini)
        suffix = "_dpapi" if dpapi.available() else "_box"
        self.assertIn("topic_url" + suffix, raw_ini)
        self.assertIn("token" + suffix, raw_ini)

        # Round-trip decrypt via fresh Config
        fresh = Config(self.cfg_path)
        self.assertEqual(read_secret(fresh, "PushWake", "topic_url"), self.topic)
        self.assertEqual(read_secret(fresh, "PushWake", "token"), self.token)
        self.assertEqual(secret_is_saved(fresh, "PushWake", "topic_url"), "saved")

        # config_get masks both secrets and hides *_box / *_dpapi
        got = ctl.handle("config_get", {"section": "PushWake"})["result"]["settings"]["PushWake"]
        self.assertEqual(got["topic_url"], "<set>")
        self.assertEqual(got["token"], "<set>")
        self.assertNotIn("PrivateSecretTopic987654321", json.dumps(got))
        self.assertNotIn(self.token, json.dumps(got))

        # history.strip_secrets replaces both plaintext and encrypted keys with KEPT_OUT
        stripped = history.strip_secrets(
            f"[PushWake]\ntopic_url = {self.topic}\ntopic_url_box = abc\ntoken = {self.token}\n".encode("utf-8")
        ).decode("utf-8")
        self.assertNotIn("PrivateSecretTopic987654321", stripped)
        self.assertNotIn(self.token, stripped)
        self.assertIn(history.KEPT_OUT, stripped)

        # config_for_worker strips [PushWake] completely
        worker_cfg = config_for_worker(fresh, platform="youtube")
        self.assertNotIn("PushWake", worker_cfg)
        worker_cfg_ft = config_for_worker(fresh, platform="fishtank")
        self.assertNotIn("PushWake", worker_cfg_ft)

        # --json status snapshot never contains PushWake secrets
        snap = status_mod.build_status(self.tmp.name, check_running=False)
        snap_text = json.dumps(snap)
        self.assertNotIn("PrivateSecretTopic987654321", snap_text)
        self.assertNotIn(self.token, snap_text)

        # Clearing topic_url drops the encrypted copy
        r_clr = ctl.handle("config_set", {"section": "PushWake", "key": "topic_url", "value": ""})
        self.assertTrue(r_clr["ok"], r_clr)
        fresh2 = Config(self.cfg_path)
        self.assertEqual(read_secret(fresh2, "PushWake", "topic_url"), "")
        self.assertEqual(secret_is_saved(fresh2, "PushWake", "topic_url"), "")


class OptionsUiPushWakeTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        env = mock.patch.dict(os.environ, {"MSR_SECRET_DIR": os.path.join(self.tmp.name, "keys")})
        env.start()
        self.addCleanup(env.stop)
        self.cfg = Config(os.path.join(self.tmp.name, "config.ini"))

    def test_tk_options_panel_push_wake_generate_and_clear(self):
        import tkinter as tk
        from msr import options_panel as op
        from tests.test_options_panel import FakeApi

        try:
            root = tk.Tk()
        except tk.TclError as exc:
            self.skipTest(f"no display: {exc}")
        root.withdraw()
        self.addCleanup(root.destroy)

        changed = []

        def apply(s, k, v):
            return control.apply_setting(self.cfg, s, k, v)

        panel = op.OptionsPanel(
            root, self.cfg, self.tmp.name, apply, api=FakeApi(), environ={},
            on_push_wake_changed=lambda: changed.append(1),
        )
        # Starts collapsed when disabled
        self.assertEqual(panel._pw_details.winfo_manager(), "")
        # Generate creates, encrypts, enables, expands, and never exposes full URL in hint/message
        panel._generate_push_wake_topic()
        self.assertTrue(self.cfg.getboolean("PushWake", "enabled", False))
        saved_url = read_secret(self.cfg, "PushWake", "topic_url")
        self.assertTrue(saved_url.startswith("https://ntfy.sh/msr-"))
        self.assertEqual(panel._pw_details.winfo_manager(), "pack")
        hint_text = panel.hints[("PushWake", "topic_url")].cget("text")
        self.assertIn("msr-\u2022\u2022\u2022\u2022", hint_text)
        self.assertNotIn(saved_url, hint_text)
        self.assertNotIn(saved_url, panel.message.cget("text"))
        self.assertTrue(changed)

        # Clear removes topic_url
        panel._clear_push_wake_secret("topic_url", panel.vars[("PushWake", "topic_url")])
        self.assertEqual(read_secret(self.cfg, "PushWake", "topic_url"), "")

    def test_qt_options_panel_push_wake_generate_and_clear(self):
        try:
            from PySide6.QtWidgets import QApplication
            from msr.qt.options_panel import OptionsPanel as QtOptionsPanel
            from msr.qt.pump import UiInvoker
            from tests.test_options_panel import FakeApi
        except ImportError as exc:
            self.skipTest(f"PySide6 unavailable: {exc}")

        app = QApplication.instance() or QApplication(["test"])
        invoker = UiInvoker()
        changed = []

        def apply(s, k, v):
            return control.apply_setting(self.cfg, s, k, v)

        panel = QtOptionsPanel(
            config=self.cfg, data_dir=self.tmp.name, apply_setting=apply,
            invoker=invoker, api=FakeApi(), environ={},
            on_push_wake_changed=lambda: changed.append(1),
        )
        self.addCleanup(panel.stop)
        self.addCleanup(panel.deleteLater)

        self.assertFalse(panel.pw_details.isVisible())
        panel._generate_pw_topic()
        app.processEvents()
        self.assertTrue(self.cfg.getboolean("PushWake", "enabled", False))
        saved_url = read_secret(self.cfg, "PushWake", "topic_url")
        self.assertTrue(saved_url.startswith("https://ntfy.sh/msr-"))
        self.assertFalse(panel.pw_details.isHidden())
        hint_text = panel._hints[("PushWake", "topic_url")].text()
        self.assertIn("msr-\u2022\u2022\u2022\u2022", hint_text)
        self.assertNotIn(saved_url, hint_text)
        self.assertTrue(changed)

        panel._clear_pw_secret("topic_url", panel.pw_url_edit)
        self.assertEqual(read_secret(self.cfg, "PushWake", "topic_url"), "")

    def test_qt_push_wake_inline_test_feedback_not_clobbered_by_status_poll(self):
        try:
            from PySide6.QtWidgets import QApplication
            from msr.qt.options_panel import OptionsPanel as QtOptionsPanel
            from msr.qt.pump import UiInvoker
            from tests.test_options_panel import FakeApi
        except ImportError as exc:
            self.skipTest(f"PySide6 unavailable: {exc}")

        app = QApplication.instance() or QApplication(["test"])
        invoker = UiInvoker()

        def apply(s, k, v):
            return control.apply_setting(self.cfg, s, k, v)

        panel = QtOptionsPanel(
            config=self.cfg, data_dir=self.tmp.name, apply_setting=apply,
            invoker=invoker, api=FakeApi(), environ={},
            push_wake_test=lambda: {"ok": True, "round_trip": True, "message": "Connected \u2014 round-tripped in 42 ms."},
        )
        self.addCleanup(panel.stop)
        self.addCleanup(panel.deleteLater)

        panel._run_pw_test()
        deadline = time.monotonic() + 3.0
        while "42 ms" not in panel.pw_status_lbl.text() and time.monotonic() < deadline:
            app.processEvents()
            time.sleep(0.01)
        self.assertIn("42 ms", panel.pw_status_lbl.text())
        # Polling status must not wipe the inline test result
        panel._refresh_pw_status()
        self.assertIn("42 ms", panel.pw_status_lbl.text())

    def test_options_panel_theme_tokens_all_exist(self):
        import re
        from msr import themes
        with open(os.path.join(ROOT, "msr", "options_panel.py"), encoding="utf-8") as fh:
            src = fh.read()
        used = set(re.findall(r'\bt\["([^"]+)"\]', src))
        unknown = used - set(themes.COLOR_TOKENS)
        self.assertEqual(unknown, set(), f"Unknown theme token(s) in options_panel.py: {unknown}")


if __name__ == "__main__":
    unittest.main()
