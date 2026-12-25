"""Regression tests for multi-day live audit fixes (#2 bugs, #3 idle efficiency, #4 Qt polish)."""
from __future__ import annotations

import datetime
import json
import logging
import os
import queue
import subprocess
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
from msr import control_exec  # noqa: E402
from msr import logbridge  # noqa: E402
from msr import recorder as recorder_mod  # noqa: E402
from msr import status as status_mod  # noqa: E402
from msr import twitch_eventsub as te  # noqa: E402
from msr import util as util_mod  # noqa: E402
from msr import worker as worker_mod  # noqa: E402
from msr.config import Config  # noqa: E402
from msr.twitch_push import TwitchPushListener  # noqa: E402
from tests.fake_ffmpeg import FakeFfmpeg, read_duration, write_media  # noqa: E402
from tests.test_twitch_push import TOK, FakeApi, FakeConfig, FakePresence, FakeWs, WELCOME  # noqa: E402

LOG = logging.getLogger("test.audit")


class StitchSafetyAuditTests(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.tmp = self._tmp.name
        self.addCleanup(self._tmp.cleanup)
        self.proc_dir = os.path.join(self.tmp, "Processed")
        self.pend_dir = os.path.join(self.tmp, "Pending")
        os.makedirs(self.proc_dir, exist_ok=True)
        os.makedirs(self.pend_dir, exist_ok=True)
        self.fake = FakeFfmpeg(os.path.join(self.tmp, "fake"), "ok")

    def _make_part(self, name: str, size: int, dur: float):
        mp4 = write_media(os.path.join(self.proc_dir, name + ".mp4"), size, dur)
        return {
            "mp4": mp4,
            "meta": mp4.rsplit(".", 1)[0] + ".meta.json",
            "start_wall": datetime.datetime(2026, 12, 10, 12, 0, 0),
            "elapsed": dur + 45.0,  # inflated wall time (startup + stall timeout)
            "title": "stream",
        }

    def test_incompatible_resolution_skips_stitch_and_keeps_both_parts(self):
        p1 = self._make_part("vimp_1", 100_000, 120)
        p2 = self._make_part("vimp_1.part2", 100_000, 180)
        sigs = {
            p1["mp4"]: {"v_codec": "h264", "width": 1920, "height": 1080, "profile": "high", "fps": 60.0},
            p2["mp4"]: {"v_codec": "h264", "width": 1280, "height": 720, "profile": "high", "fps": 30.0},
        }
        with self.fake.installed(), \
                mock.patch.object(worker_mod, "_probe_stream_signature", side_effect=lambda _ff, p: sigs[p]):
            with self.assertLogs(LOG, level="WARNING") as cm:
                ready = worker_mod.finalize_recording_group(
                    [p1, p2], "vimp_1", self.proc_dir, self.pend_dir,
                    self.fake.ffmpeg, 30, "vimp", "kick", LOG,
                )
        self.assertEqual(ready, [p1["mp4"], p2["mp4"]])
        self.assertEqual(self.fake.remuxes(), [], "concat ffmpeg must not run on mismatched resolutions")
        self.assertEqual(os.listdir(self.pend_dir), [])
        self.assertTrue(any("1920x1080 -> 1280x720" in line for line in cm.output))

    def test_max_file_size_gb_keeps_oversized_parts_separate_and_stitches_compatible_run(self):
        p1 = self._make_part("chan_a", 600_000, 100)
        p2 = self._make_part("chan_a.part2", 600_000, 100)
        p3 = self._make_part("chan_a.part3", 600_000, 100)
        same_sig = {"v_codec": "h264", "width": 1920, "height": 1080, "a_codec": "aac", "a_channels": 2}
        # Cap at 1.5 MB -> p1 + p2 (1.2 MB) stitches, p3 stays separate
        cap_gb = 1_500_000 / (1024 ** 3)
        with self.fake.installed(), \
                mock.patch.object(worker_mod, "_probe_stream_signature", return_value=same_sig):
            ready = worker_mod.finalize_recording_group(
                [p1, p2, p3], "chan_a", self.proc_dir, self.pend_dir,
                self.fake.ffmpeg, 30, "chan", "kick", LOG,
                max_file_size_gb=cap_gb,
            )
        final_12 = os.path.join(self.proc_dir, "chan_a.mp4")
        self.assertEqual(ready, [final_12, p3["mp4"]])
        self.assertEqual(read_duration(final_12), 200.0)
        self.assertTrue(os.path.exists(p3["mp4"]))
        self.assertEqual(sorted(os.listdir(self.pend_dir)), ["chan_a.mp4", "chan_a.part2.mp4"])
        # Metadata uses probed duration (200s), not inflated elapsed (290s)
        with open(final_12.rsplit(".", 1)[0] + ".meta.json", encoding="utf-8") as fh:
            meta = json.load(fh)
        self.assertAlmostEqual(meta["duration_seconds"], 200.0, delta=0.5)

    def test_signatures_compatible_handles_partial_and_mismatched_fields(self):
        self.assertEqual(worker_mod._signatures_compatible(None, {"width": 1920}), (True, None))
        self.assertEqual(worker_mod._signatures_compatible({"v_codec": "h264"}, {"v_codec": "h264"}), (True, None))
        ok, why = worker_mod._signatures_compatible(
            {"v_codec": "h264", "profile": "high"}, {"v_codec": "h264", "profile": "baseline"}
        )
        self.assertFalse(ok)
        self.assertIn("profile", why)
        ok, why = worker_mod._signatures_compatible({"fps": 30.0}, {"fps": 29.97})
        self.assertTrue(ok, "30 vs 29.97 fps must stay compatible")
        ok, why = worker_mod._signatures_compatible({"fps": 60.0}, {"fps": 30.0})
        self.assertFalse(ok)
        self.assertIn("frame rate", why)

    def test_stitch_scales_timeout_by_combined_size(self):
        p1 = self._make_part("big_1", 100_000, 100)
        p2 = self._make_part("big_1.part2", 100_000, 100)
        seen_timeouts = []
        real_run = subprocess.run

        def spy_run(cmd, **kw):
            if "concat" in cmd:
                seen_timeouts.append(kw.get("timeout"))
            return real_run(cmd, **kw)

        # Simulate two 6 GB parts (12 GB total -> scaled timeout = 12 * 60 + 120 = 840s > 600s)
        real_getsize = os.path.getsize

        def fake_getsize(path):
            if path in (p1["mp4"], p2["mp4"]):
                return 6 * 1024 ** 3
            return real_getsize(path)

        with self.fake.installed(), \
                mock.patch.object(worker_mod, "_probe_stream_signature", return_value={"v_codec": "h264"}), \
                mock.patch.object(worker_mod.subprocess, "run", side_effect=spy_run), \
                mock.patch.object(worker_mod.os.path, "getsize", side_effect=fake_getsize):
            worker_mod.finalize_recording_group(
                [p1, p2], "big_1", self.proc_dir, self.pend_dir,
                self.fake.ffmpeg, 600, "big", "kick", LOG,
            )
        self.assertEqual(seen_timeouts, [840])

    def test_process_finished_raw_writes_probed_duration_not_inflated_wall_time(self):
        raw = write_media(os.path.join(self.tmp, "raw.ts"), 200_000, 315.5)
        mp4 = os.path.join(self.proc_dir, "raw.mp4")
        with self.fake.installed(), mock.patch.object(worker_mod, "MIN_MP4_BYTES", 1024):
            ok, _sz, err = worker_mod.process_finished_raw(
                raw, mp4, self.pend_dir, self.fake.ffmpeg, LOG, 30,
                "chan", "kick", datetime.datetime(2026, 12, 10, 12, 0, 0),
                375.0, "My Stream",
            )
        self.assertTrue(ok, err)
        with open(mp4.rsplit(".", 1)[0] + ".meta.json", encoding="utf-8") as fh:
            meta = json.load(fh)
        self.assertAlmostEqual(meta["duration_seconds"], 315.5, delta=0.5)

    def test_background_cleaner_writes_metadata_sidecar_after_remux(self):
        cfg = Config(os.path.join(self.tmp, "config.ini"))
        streams = os.path.join(self.tmp, "streams")
        cfg.config.set("Paths", "streams_dir", streams)
        cfg.config.set("Advanced", "ffmpeg_path", self.fake.ffmpeg)
        cfg.config.set("Recording", "min_file_size_mb", "0.0")
        raw = write_media(os.path.join(streams, "Recorded", "kick", "alice", "alice_1.ts"), 200_000, 420.0)
        old = time.time() - 3600
        os.utime(raw, (old, old))
        cleaner = recorder_mod.BackgroundCleaner(cfg)
        with self.fake.installed(), \
                mock.patch.object(worker_mod, "MIN_MP4_BYTES", 1024), \
                mock.patch.object(recorder_mod.time, "sleep"):
            cleaner._process_leftover_files_locked()
        mp4 = os.path.join(streams, "Processed", "kick", "alice", "alice_1.mp4")
        meta_path = mp4.rsplit(".", 1)[0] + ".meta.json"
        self.assertTrue(os.path.isfile(mp4))
        self.assertTrue(os.path.isfile(meta_path))
        with open(meta_path, encoding="utf-8") as fh:
            meta = json.load(fh)
        self.assertAlmostEqual(meta["duration_seconds"], 420.0, delta=0.5)
        self.assertEqual((meta["channel"], meta["platform"]), ("alice", "kick"))

    def test_tracker_replaces_superseded_parts_on_stitched_event(self):
        cfg = Config(os.path.join(self.tmp, "config.ini"))
        cfg.config.set("Paths", "streams_dir", self.tmp)
        tracker = agent_status.Tracker(cfg)
        p1 = write_media(os.path.join(self.proc_dir, "vimp_1.mp4"), 100_000, 100.0)
        p2 = write_media(os.path.join(self.proc_dir, "vimp_1.part2.mp4"), 80_000, 80.0)
        tracker._finished("vimp", True, "", path=p1)
        tracker._finished("vimp", True, "", path=p2)
        self.assertEqual([e["path"] for e in tracker.finished], [p1, p2])

        # Simulate stitch completing: p1 is replaced with merged 180 KB file and p2 is moved away
        os.remove(p2)
        write_media(p1, 180_000, 180.0)
        worker_mod.save_metadata(p1, "vimp", "kick", "2026-12-10T12:00:00", 180.0, "hi")
        tracker.seen("vimp", {"event": "stitched", "final_paths": [p1], "replaced_paths": [p2]})
        self.assertEqual(len(tracker.finished), 1)
        self.assertEqual(tracker.finished[0]["path"], p1)
        self.assertEqual(tracker.finished[0]["size"], 180_000)
        self.assertAlmostEqual(tracker.finished[0]["duration_seconds"], 180.0, delta=0.5)


class PushAndKickCheckAuditTests(unittest.TestCase):
    def test_twitch_reconnect_with_over_10_channels_still_runs_summary_and_catchup(self):
        class Rec:
            def __init__(self):
                self.runtime = {}
                self.catchups = []

            def catch_up_check(self, channels, source="push"):
                self.catchups.append((list(channels), source))

        rec = Rec()
        api = FakeApi(token=dict(TOK))
        lst = TwitchPushListener(rec, FakeConfig(), presence=FakePresence(), api=api)
        lst._tok = dict(TOK)
        # 12 channels exceeds MAX_TOTAL_COST (10)
        chans = [f"twitch:ch{i:02d}" for i in range(12)]
        lst.set_channels(chans)
        lst._session_id = "S2"
        lst._ever_connected = True
        with self.assertLogs(level="INFO") as cm:
            lst._subscribe_all(reconnect=True, gap=8.0)
        self.assertEqual(len(lst.covered()), te.MAX_TOTAL_COST)
        self.assertEqual(len(rec.catchups), 1)
        self.assertTrue(any("re-subscribed 10 channel(s)" in line for line in cm.output))

    def test_twitch_zero_subs_on_429_marks_unhealthy_and_closes_socket(self):
        api = FakeApi(token=dict(TOK), limit_after=0)  # immediate 429 on 1st sub
        lst = TwitchPushListener(mock.Mock(runtime={}), FakeConfig(), presence=FakePresence(), api=api)
        lst._tok = dict(TOK)
        ws = FakeWs()
        lst._ws = ws
        lst._session_id = "S-429"
        lst._healthy = True
        lst.set_channels(["twitch:alice"])
        with self.assertLogs(level="WARNING") as cm:
            lst._subscribe_all(reconnect=True, gap=5.0)
        self.assertFalse(lst._healthy, "0 subs on 429 must clear _healthy so backoff escalates")
        self.assertTrue(ws.closed, "dead 429 session must close immediately instead of waiting for 4003")
        self.assertFalse(lst._limit_logged, "transient 429 with 0 subs must not trigger >10-channels limit flag")
        self.assertTrue(any("429" in line for line in cm.output))

    def test_kick_push_dedupes_duplicate_live_events_and_resets_on_stop(self):
        with tempfile.TemporaryDirectory() as tmp:
            cfg = mock.Mock(config_file=os.path.join(tmp, "config.ini"))
            rec = mock.Mock(runtime={})
            woken = []
            rec.check_now = lambda slug, from_push=False: woken.append((slug, from_push))
            lst = recorder_mod.KickPushListener(rec, cfg)
            now = [1000.0]
            lst._clock = lambda: now[0]
            lst._wanted = {"vimp"}

            ev = {"kind": "live", "channel_id": 1, "title": "Live", "livestream_id": 999}
            lst._handle_live_event("vimp", "live", ev)
            now[0] += 0.5
            lst._handle_live_event("vimp", "live", ev)
            self.assertEqual(len(woken), 1, "duplicate StreamerIsLive within 0.5s must be suppressed")

            # Stop resets dedupe immediately
            lst._handle_live_event("vimp", "stop", {"kind": "stop", "channel_id": 1})
            now[0] += 1.0
            lst._handle_live_event("vimp", "live", {"kind": "live", "channel_id": 1, "title": "Back", "livestream_id": 1000})
            self.assertEqual(len(woken), 2)

    def test_quiet_goodbye_suppresses_websocket_connected_info(self):
        filt = recorder_mod._QuietGoodbye()
        rec_conn = logging.LogRecord("websocket", logging.INFO, __file__, 1, "Websocket connected", (), None)
        rec_err = logging.LogRecord("websocket", logging.ERROR, __file__, 1, "Real error", (), None)
        self.assertFalse(filt.filter(rec_conn))
        self.assertTrue(filt.filter(rec_err))

    def test_worker_kick_check_prefers_lightweight_http_before_streamlink(self):
        with mock.patch("msr.deps.HAS_CURL_CFFI", True), \
                mock.patch("msr.presence.fetch_kick_channel", return_value={"id": 1, "livestream": None}) as http_mock, \
                mock.patch.object(worker_mod, "check_stream_kick_api") as sl_mock:
            live, title, err = worker_mod._check_kick_live("vimp", LOG, 30, None)
        self.assertEqual((live, title, err), (False, None, None))
        http_mock.assert_called_once()
        sl_mock.assert_not_called()

        # Returns None (Cloudflare block) -> falls back to streamlink
        with mock.patch("msr.deps.HAS_CURL_CFFI", True), \
                mock.patch("msr.presence.fetch_kick_channel", return_value=None), \
                mock.patch.object(worker_mod, "check_stream_kick_api", return_value=(True, "Hi", None)) as sl_mock:
            live, title, err = worker_mod._check_kick_live("vimp", LOG, 30, None)
        self.assertEqual((live, title, err), (True, "Hi", None))
        sl_mock.assert_called_once()

    def test_start_channel_adds_new_channel_to_recorder_channels_list(self):
        rec = object.__new__(recorder_mod.StreamRecorder)
        rec.is_running = True
        rec._spawn_lock = threading.Lock()
        rec._spawning = set()
        rec.processes = {}
        rec.stopped_channels = set()
        rec.channels = ["alpha"]
        rec.status_dict = {}
        rec.poller = mock.Mock(is_running=True)
        rec._worker_config = lambda ch: {}
        rec._sync_kick_push = lambda: None
        rec.start_channel("beta")
        self.assertIn("beta", rec.channels)
        rec.poller.add_channel.assert_called_once_with("beta", immediate=True)


class IdleEfficiencyAuditTests(unittest.TestCase):
    def test_mapping_copy_uses_single_copy_rpc_instead_of_iterating_keys(self):
        class CountingProxy:
            def __init__(self, data):
                self._data = data
                self.copy_calls = 0
                self.getitem_calls = 0

            def copy(self):
                self.copy_calls += 1
                return dict(self._data)

            def __iter__(self):
                return iter(self._data)

            def __getitem__(self, k):
                self.getitem_calls += 1
                return self._data[k]

        proxy = CountingProxy({f"k{i}": i for i in range(40)})
        out = control._mapping_copy(proxy)
        self.assertEqual(len(out), 40)
        self.assertEqual(proxy.copy_calls, 1)
        self.assertEqual(proxy.getitem_calls, 0)

    def test_channel_rows_calls_app_records_only_once(self):
        app = mock.Mock()
        app.recorder = None
        app.presence = None
        app.tracker = None
        app.records.return_value = [{"name": "knut", "enabled": True}]
        rows = control.channel_rows(app)
        self.assertEqual(len(rows), 1)
        self.assertEqual(app.records.call_count, 1)

    def test_agent_health_skips_instance_flock_and_duplicate_disk_usage(self):
        with tempfile.TemporaryDirectory() as tmp:
            cfg = Config(os.path.join(tmp, "config.ini"))
            streams = os.path.join(tmp, "streams")
            os.makedirs(streams, exist_ok=True)
            cfg.config.set("Paths", "streams_dir", streams)
            cfg.config.set("Paths", "fallback_dir", "off")
            cfg.save()
            with mock.patch.object(status_mod, "is_running") as flock_mock, \
                    mock.patch.object(status_mod, "_free_gb", return_value=123.4) as free_mock:
                res = agent_status.health(cfg)
            flock_mock.assert_not_called()
            self.assertEqual(free_mock.call_count, 1)
            self.assertEqual(res["disk"]["main"]["free_gb"], 123.4)

    def test_logbridge_stop_wakes_immediately_with_long_idle_wait(self):
        q = queue.Queue()
        sink = logging.NullHandler()
        bridge = logbridge.LogBridge(q, sink)
        bridge.start()
        time.sleep(0.05)  # let drain thread enter queue.get(timeout=5.0)
        t0 = time.monotonic()
        self.assertTrue(bridge.stop(timeout=2.0))
        self.assertLess(time.monotonic() - t0, 0.5, "stop sentinel must wake idle LogBridge immediately")

    def test_serial_executor_close_wakes_immediately(self):
        ex = control_exec.SerialExecutor("idle-test")
        time.sleep(0.05)
        t0 = time.monotonic()
        ex.close()
        ex.owner.join(timeout=2.0)
        self.assertFalse(ex.owner.is_alive())
        self.assertLess(time.monotonic() - t0, 0.5)

    def test_tk_pump_backs_off_when_idle_and_resets_when_busy(self):
        delays = []

        class FakeRoot:
            def after(self, ms, fn):
                delays.append(ms)
                return len(delays)

            def after_cancel(self, _id):
                pass

        q = control_exec.SerialQueue("test")
        pump = control_exec.TkPump(FakeRoot(), q, interval=50, idle_interval=250)
        pump.start()
        for _ in range(control_exec.TkPump.IDLE_TICKS_BEFORE_BACKOFF):
            pump._tick()
        self.assertEqual(delays[-1], 250)
        q._q.put(control_exec._Job(lambda: None))
        pump._tick()
        self.assertEqual(delays[-1], 50)
        pump.stop()

    def test_open_local_path_detaches_xdg_open_on_posix(self):
        if os.name == "nt" or sys.platform == "darwin":
            self.skipTest("Linux xdg-open test")
        with mock.patch.object(util_mod.subprocess, "Popen") as popen:
            util_mod.open_local_path("/tmp")
            util_mod.reveal_in_file_browser("/tmp/a.mp4")
        self.assertEqual(popen.call_count, 2)
        for call in popen.call_args_list:
            self.assertTrue(call.kwargs.get("start_new_session"))
            self.assertEqual(call.kwargs.get("stdin"), subprocess.DEVNULL)
            self.assertEqual(call.kwargs.get("stdout"), subprocess.DEVNULL)
            self.assertEqual(call.kwargs.get("stderr"), subprocess.DEVNULL)


if __name__ == "__main__":
    unittest.main()
