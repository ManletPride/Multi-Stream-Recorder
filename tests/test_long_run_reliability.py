"""Regression tests for multi-day long-run reliability fixes:
1. Push wake-up short retries on premature offline API/CDN lag (msr/poller.py)
2. StatusWriter idle deduplication (updated_at / health.checked_at / presence last_live)
3. Presence polling efficiency (reusable curl_cffi session + batch Twitch Helix + executor reuse)
4. Twitch EventSub session_reconnect handoff (keep old socket open until new welcome)
5. Periodic PendingDeletion purge during multi-day runs (msr/recorder.py)
6. GUI stop_recording shuts down the old multiprocessing Manager after cleanup (msr/gui.py)
"""
import ast
import json
import os
import queue
import sys
import tempfile
import threading
import time
import unittest
from pathlib import Path
from unittest import mock

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from msr import agent_status  # noqa: E402
from msr import control  # noqa: E402
from msr import poller as poller_mod  # noqa: E402
from msr import presence as presence_mod  # noqa: E402
from msr import twitch_eventsub as te  # noqa: E402
from msr.config import Config  # noqa: E402
from msr.recorder import StreamRecorder  # noqa: E402
from msr.twitch_push import TwitchPushListener  # noqa: E402


def _make_config(tmp: str) -> Config:
    cfg = Config(os.path.join(tmp, "config.ini"))
    streams = os.path.join(tmp, "streams")
    os.makedirs(streams, exist_ok=True)
    cfg.config.set("Paths", "streams_dir", streams)
    cfg.config.set("Recording", "min_disk_space_gb", "0.0")
    cfg.config.set("Timeouts", "poll_interval_minutes", "3")
    cfg.config.set("Timeouts", "poll_jitter_percent", "0")
    cfg.save()
    return cfg


class PushWakeRetryTests(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.tmp = self._tmp.name
        self.addCleanup(self._tmp.cleanup)
        self.cfg = _make_config(self.tmp)

    def test_kick_push_wake_retries_shortly_on_stale_offline_before_falling_back(self):
        clock_now = [1000.0]
        q = queue.Queue()
        launched = []
        responses = [
            {"id": 1, "livestream": None},  # premature offline right after push
            {"id": 1, "livestream": {"is_live": True, "viewer_count": 50, "session_title": "Live"}},
        ]

        def fake_kick(slug, timeout=15):
            return responses.pop(0)

        coord = poller_mod.PollCoordinator(
            self.cfg,
            {"poll_interval_minutes": 3.0, "kick_push:lettyvision": True},
            q,
            on_live=lambda ch: (launched.append(ch), True)[1],
            data_dir=self.tmp,
            clock=lambda: clock_now[0],
            kick_http=fake_kick,
        )
        coord.add_channel("lettyvision", immediate=False)
        # Push fires while channel is idle
        self.assertTrue(coord.wake_channel("lettyvision", manual=True, from_push=True))

        # 1st check hits Kick CDN cache lag (still offline) -> must retry in 15s, NOT 600s!
        coord.step_once()
        self.assertEqual(launched, [])
        slot = coord._slots["lettyvision"]
        self.assertEqual(slot.next_due - clock_now[0], poller_mod.PUSH_RETRY_DELAYS[0])

        # Advance 15s -> 2nd check sees stream live and spawns worker
        clock_now[0] += poller_mod.PUSH_RETRY_DELAYS[0]
        coord.step_once()
        self.assertEqual(launched, ["lettyvision"])
        self.assertEqual(slot.push_retries, [])

    def test_push_retries_exhaust_back_to_push_floor(self):
        clock_now = [500.0]
        q = queue.Queue()
        coord = poller_mod.PollCoordinator(
            self.cfg,
            {"poll_interval_minutes": 3.0, "kick_push:offchan": True},
            q,
            on_live=lambda ch: True,
            data_dir=self.tmp,
            clock=lambda: clock_now[0],
            kick_http=lambda slug, timeout=15: {"id": 2, "livestream": None},
        )
        coord.add_channel("offchan", immediate=False)
        coord.wake_channel("offchan", manual=True, from_push=True)
        slot = coord._slots["offchan"]

        for expected_delay in poller_mod.PUSH_RETRY_DELAYS:
            coord.step_once()
            self.assertEqual(slot.next_due - clock_now[0], expected_delay)
            clock_now[0] += expected_delay

        # Final retry still offline -> relaxes back to the 10-minute push floor
        coord.step_once()
        self.assertGreaterEqual(slot.next_due - clock_now[0], poller_mod.PUSH_POLL_FLOOR_S)


class StatusWriterDedupeTests(unittest.TestCase):
    def test_payload_signature_ignores_updated_at_and_health_checked_at(self):
        base = {
            "protocol": 1,
            "api_version": 1,
            "app": {"name": "MSR", "version": "3.3.0", "pid": 1, "mode": "gui", "started_at": 100.0},
            "updated_at": 1000.1,
            "session": {"running": True, "recording": 0},
            "channels": [{"name": "a", "status": "Offline", "last_live": "2026-12-05T01:00:00"}],
            "health": {"ok": True, "problems": [], "checked_at": "2026-12-05T01:00:00"},
        }
        tick2 = json.loads(json.dumps(base))
        tick2["updated_at"] = 1003.1
        tick2["health"]["checked_at"] = "2026-12-05T01:00:30"

        sig1 = control.StatusWriter._payload_signature(base)
        sig2 = control.StatusWriter._payload_signature(tick2)
        self.assertEqual(sig1, sig2)

        # Real state change still alters the signature
        tick3 = json.loads(json.dumps(base))
        tick3["channels"][0]["status"] = "Recording"
        self.assertNotEqual(sig1, control.StatusWriter._payload_signature(tick3))

    def test_write_once_skips_idle_rewrites_until_heartbeat(self):
        with tempfile.TemporaryDirectory() as tmp:
            cfg = _make_config(tmp)
            app = mock.Mock()
            app.data_dir = tmp
            app.mode = "gui"
            app.started = 100.0
            app.recorder = None
            app.presence = None
            app.tracker = None
            app.config = cfg
            app.records.return_value = []
            app.update_info.return_value = {"available": False, "latest": None}
            app.uploads = None

            writer = control.StatusWriter(app, interval=3.0)
            clock_now = [1000.0]
            with mock.patch.object(control.time, "monotonic", side_effect=lambda: clock_now[0]), \
                    mock.patch.object(control, "_write_private") as write_mock:
                # First forced write lands
                self.assertTrue(writer.write_once(running=True, force=True))
                self.assertEqual(write_mock.call_count, 1)

                # Unchanged idle ticks within HEARTBEAT_SECONDS skip disk write
                clock_now[0] = 1003.0
                self.assertFalse(writer.write_once(running=True, force=False))
                clock_now[0] = 1030.0
                self.assertFalse(writer.write_once(running=True, force=False))
                self.assertEqual(write_mock.call_count, 1)

                # After HEARTBEAT_SECONDS elapses, heartbeat write lands
                clock_now[0] = 1061.0
                self.assertTrue(writer.write_once(running=True, force=False))
                self.assertEqual(write_mock.call_count, 2)

    def test_seen_presence_keeps_snapshot_updated_timestamp_stable(self):
        clock_now = [2000.0]
        with tempfile.TemporaryDirectory() as tmp:
            cfg = _make_config(tmp)
            tracker = agent_status.Tracker(cfg, clock=lambda: clock_now[0])
            snap = {"vampireliquor": {"live": True, "updated": 1500.0}}
            tracker.seen_presence(snap)
            self.assertEqual(tracker.channels["vampireliquor"]["last_live"], 1500.0)
            # Subsequent 3s tick with unchanged snapshot must NOT bump last_live
            clock_now[0] = 2003.0
            tracker.seen_presence(snap)
            self.assertEqual(tracker.channels["vampireliquor"]["last_live"], 1500.0)
            # Newer presence poll updates last_live
            tracker.seen_presence({"vampireliquor": {"live": True, "updated": 2100.0}})
            self.assertEqual(tracker.channels["vampireliquor"]["last_live"], 2100.0)


class PresenceEfficiencyTests(unittest.TestCase):
    def tearDown(self):
        presence_mod.close_kick_session()

    def test_fetch_kick_channel_reuses_thread_local_session_and_resets_on_error(self):
        created = []

        class FakeResp:
            status_code = 200

            def json(self):
                return {"id": 42, "livestream": None}

        class FakeSession:
            def __init__(self, impersonate=None):
                self.impersonate = impersonate
                self.calls = 0
                self.closed = False
                self.fail_next = False
                created.append(self)

            def get(self, url, timeout=15):
                self.calls += 1
                if self.fail_next:
                    raise RuntimeError("boom")
                return FakeResp()

            def close(self):
                self.closed = True

        fake_curl_req = mock.Mock(Session=FakeSession)
        fake_curl_mod = mock.Mock(requests=fake_curl_req)
        with mock.patch("msr.deps.HAS_CURL_CFFI", True), \
                mock.patch.dict(sys.modules, {"curl_cffi": fake_curl_mod, "curl_cffi.requests": fake_curl_req}):
            presence_mod.close_kick_session()
            self.assertEqual(presence_mod.fetch_kick_channel("alpha"), {"id": 42, "livestream": None})
            self.assertEqual(presence_mod.fetch_kick_channel("beta"), {"id": 42, "livestream": None})
            self.assertEqual(len(created), 1, "must reuse a single Session across Kick polls")
            self.assertEqual(created[0].calls, 2)

            # Error closes and resets session so the next poll gets a clean one
            created[0].fail_next = True
            self.assertIsNone(presence_mod.fetch_kick_channel("gamma"))
            self.assertTrue(created[0].closed)
            self.assertEqual(presence_mod.fetch_kick_channel("delta"), {"id": 42, "livestream": None})
            self.assertEqual(len(created), 2)

    def test_presence_poller_batches_disabled_twitch_channels_via_helix(self):
        channels = [
            {"name": "twitch:alice", "enabled": False},
            {"name": "twitch:bob", "enabled": False},
            {"name": "twitch:enabled_one", "enabled": True},
        ]
        helix_calls = []

        def fake_helix(tok, logins):
            helix_calls.append(sorted(logins))
            return {"alice": {"user_login": "alice", "viewer_count": 77, "started_at": "2026-12-05T00:00:00Z"}}

        store = presence_mod.PresenceStore()
        poller = presence_mod.PresencePoller(
            store, lambda: channels, data_dir=".", helix_streams=fake_helix,
        )
        fake_tstore = mock.Mock()
        fake_tstore.get_fresh.return_value = {"access_token": "at", "client_id": "cid", "refresh_token": "rt"}
        poller._token_store = fake_tstore

        with mock.patch.object(presence_mod, "poll_twitch") as sl_mock:
            done = poller.poll_round()

        sl_mock.assert_not_called()
        self.assertEqual(helix_calls, [["alice", "bob"]])
        self.assertCountEqual(done, ["twitch:alice", "twitch:bob"])
        self.assertTrue(store.get("twitch:alice")["live"])
        self.assertEqual(store.get("twitch:alice")["viewers"], 77)
        self.assertFalse(store.get("twitch:bob")["live"])
        self.assertIsNone(store.get("twitch:enabled_one"))


class TwitchEventSubHandoffTests(unittest.TestCase):
    def _frame(self, mtype, payload, mid):
        return json.dumps({
            "metadata": {"message_id": mid, "message_type": mtype},
            "payload": payload,
        })

    def test_session_reconnect_opens_new_socket_before_closing_old_one(self):
        events = []
        created = []

        class ControlledWs:
            def __init__(self, url, on_message, on_error):
                self.url = url
                self.on_message = on_message
                self.on_error = on_error
                self.closed = threading.Event()
                self.started = threading.Event()
                created.append(self)

            def run_forever(self):
                events.append(("open", self.url))
                self.started.set()
                self.closed.wait(timeout=5)

            def close(self):
                if not self.closed.is_set():
                    events.append(("close", self.url))
                    self.closed.set()

        from tests.test_twitch_push import FakeApi, FakeConfig, FakeRecorder, TOK

        api = FakeApi(token=dict(TOK))
        lst = TwitchPushListener(
            FakeRecorder(), FakeConfig(), api=api,
            ws_factory=lambda url, on_message, on_error: ControlledWs(url, on_message, on_error),
        )
        lst.set_channels(["twitch:bob"])
        lst.start()
        try:
            # Wait for ws1 to open
            deadline = time.monotonic() + 3.0
            while len(created) < 1 and time.monotonic() < deadline:
                time.sleep(0.01)
            self.assertEqual(len(created), 1)
            ws1 = created[0]
            self.assertTrue(ws1.started.wait(2))

            ws1.on_message(ws1, self._frame("session_welcome", {"session": {
                "id": "sess-1", "status": "connected", "keepalive_timeout_seconds": 30,
            }}, "w1"))
            # Wait for initial subscribe
            deadline = time.monotonic() + 3.0
            while "bob" not in lst.covered() and time.monotonic() < deadline:
                time.sleep(0.01)
            sub_count = len(api.created)
            self.assertEqual(sub_count, 1)

            # Server sends session_reconnect -> ws2 must open while ws1 stays OPEN
            reconnect_url = "wss://eventsub.wss.twitch.tv/ws?reconnect=1"
            ws1.on_message(ws1, self._frame("session_reconnect", {"session": {
                "id": "sess-1", "status": "reconnecting", "reconnect_url": reconnect_url,
            }}, "r1"))

            deadline = time.monotonic() + 3.0
            while len(created) < 2 and time.monotonic() < deadline:
                time.sleep(0.01)
            self.assertEqual(len(created), 2)
            ws2 = created[1]
            self.assertTrue(ws2.started.wait(2))
            self.assertEqual(ws2.url, reconnect_url)
            self.assertFalse(ws1.closed.is_set(), "old socket MUST stay open until new socket gets welcome")

            # ws2 gets session_welcome -> NOW ws1 is closed, subscriptions kept
            ws2.on_message(ws2, self._frame("session_welcome", {"session": {
                "id": "sess-2", "status": "connected", "keepalive_timeout_seconds": 30,
            }}, "w2"))
            self.assertTrue(ws1.closed.wait(2), "old socket should close after new socket receives welcome")
            self.assertFalse(ws2.closed.is_set())
            self.assertEqual(len(api.created), sub_count, "subscriptions must carry over without re-subscribing")
            self.assertEqual(lst.covered(), {"bob"})
            self.assertIs(lst._ws, ws2)

            # Verify event order: ws2 opened BEFORE ws1 closed
            open2_idx = events.index(("open", reconnect_url))
            close1_idx = events.index(("close", ws1.url))
            self.assertLess(open2_idx, close1_idx)
        finally:
            lst.stop()
            if lst._thread:
                lst._thread.join(timeout=3)

    def test_failed_handoff_closes_old_socket_for_fresh_reconnect(self):
        created = []

        class FailingHandoffWs:
            def __init__(self, url, on_message, on_error):
                self.url = url
                self.on_message = on_message
                self.on_error = on_error
                self.closed = threading.Event()
                self.started = threading.Event()
                created.append(self)

            def run_forever(self):
                self.started.set()
                if "reconnect=1" in self.url:
                    # Simulate immediate disconnect before session_welcome
                    return
                self.closed.wait(timeout=5)

            def close(self):
                self.closed.set()

        from tests.test_twitch_push import FakeApi, FakeConfig, FakeRecorder, TOK

        api = FakeApi(token=dict(TOK))
        lst = TwitchPushListener(
            FakeRecorder(), FakeConfig(), api=api,
            ws_factory=lambda url, on_message, on_error: FailingHandoffWs(url, on_message, on_error),
        )
        lst.start()
        try:
            deadline = time.monotonic() + 3.0
            while len(created) < 1 and time.monotonic() < deadline:
                time.sleep(0.01)
            ws1 = created[0]
            self.assertTrue(ws1.started.wait(2))
            ws1.on_message(ws1, self._frame("session_welcome", {"session": {
                "id": "sess-1", "status": "connected", "keepalive_timeout_seconds": 30,
            }}, "w1"))

            ws1.on_message(ws1, self._frame("session_reconnect", {"session": {
                "id": "sess-1", "status": "reconnecting",
                "reconnect_url": "wss://eventsub.wss.twitch.tv/ws?reconnect=1",
            }}, "r1"))

            # Handoff fails -> ws1 must be closed so _run() can reconnect cleanly
            self.assertTrue(ws1.closed.wait(2))
        finally:
            lst.stop()
            if lst._thread:
                lst._thread.join(timeout=3)


class PeriodicPendingPurgeTests(unittest.TestCase):
    def test_purge_tick_deletes_old_files_after_interval_and_respects_zero_setting(self):
        with tempfile.TemporaryDirectory() as tmp:
            cfg = _make_config(tmp)
            cfg.config.set("Cleanup", "auto_purge_days", "7")
            streams = cfg.get("Paths", "streams_dir")
            pending_dir = os.path.join(streams, "PendingDeletion", "kick", "alice")
            os.makedirs(pending_dir, exist_ok=True)
            old_file = os.path.join(pending_dir, "old.ts")
            fresh_file = os.path.join(pending_dir, "fresh.ts")
            with open(old_file, "wb") as f:
                f.write(b"old")
            with open(fresh_file, "wb") as f:
                f.write(b"fresh")

            rec = object.__new__(StreamRecorder)
            rec.config = cfg
            rec.root_path = streams
            rec._pending_purge_next = 100.0
            rec._purge_thread = None

            # Before interval -> does not run
            self.assertFalse(rec._purge_tick(now=50.0))

            # At interval -> runs purge on background thread
            with mock.patch("msr.recorder.purge_old_pending_files") as purge_mock:
                self.assertTrue(rec._purge_tick(now=100.0))
                rec._purge_thread.join(timeout=3)
                purge_mock.assert_called_once_with(streams, 7, mock.ANY)
            self.assertEqual(rec._pending_purge_next, 100.0 + StreamRecorder.PENDING_PURGE_SECONDS)

            # With auto_purge_days = 0 -> skipped
            cfg.config.set("Cleanup", "auto_purge_days", "0")
            rec._pending_purge_next = 200.0
            with mock.patch("msr.recorder.purge_old_pending_files") as purge_mock:
                self.assertFalse(rec._purge_tick(now=200.0))
                purge_mock.assert_not_called()


class GuiManagerShutdownTests(unittest.TestCase):
    def test_stop_recording_shuts_down_old_manager_after_cleanup(self):
        """Ensure GUI stop_recording() tears down rec.manager instead of leaking SyncManager processes."""
        src = (ROOT / "msr" / "gui.py").read_text(encoding="utf-8")
        tree = ast.parse(src)
        stop_fn = None
        for node in ast.walk(tree):
            if isinstance(node, ast.FunctionDef) and node.name == "stop_recording":
                stop_fn = node
                break
        self.assertIsNotNone(stop_fn)
        calls = []
        for node in ast.walk(stop_fn):
            if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute):
                calls.append(node.func.attr)
        self.assertIn("wait_for_cleanup", calls)
        self.assertIn("shutdown", calls)


if __name__ == "__main__":
    unittest.main()
