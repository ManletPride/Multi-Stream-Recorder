"""Regression tests for v3.4.0 fixes:
- Linux multi-monitor work_area & Wayland dialog placement
- Chaturbate ffmpeg -http_persistent 0, benign EOF filtering, and accurate tool names
- Chaturbate/custom yt-dlp quiet offline logs, private/away classification, and poller handoff
- Kick streamlink retry caps & offline_confirmed skip
- Twitch EventSub dirty-drop reconnect delay
"""
from __future__ import annotations

import io
import logging
import os
import queue
import subprocess
import sys
import tempfile
import threading
import tkinter as tk
import unittest
from unittest import mock

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

from msr import dialogs, platforms, poller as poller_mod, recorder as recorder_mod, worker  # noqa: E402
from msr.config import Config  # noqa: E402
from msr.twitch_push import DIRTY_DROP_RECONNECT_DELAY, RECONNECT_BASE, TwitchPushListener  # noqa: E402
from tests.test_twitch_push import TOK, FakeApi, FakeConfig, FakePresence, FakeWs  # noqa: E402


XRANDR_SAMPLE = """Monitors: 3
 0: +DP-3 1080/530x1920/300+0+0  DP-3
 1: +DP-1 2560/600x1440/340+1080+0  DP-1
 2: +HDMI-A-1 1920/480x1080/270+3640+0  HDMI-A-1
"""


class LinuxMultiMonitorDialogTests(unittest.TestCase):
    def test_parse_xrandr_monitors_and_pick_area(self):
        rects = dialogs._parse_xrandr_monitors(XRANDR_SAMPLE)
        self.assertEqual(rects, [
            (0, 0, 1080, 1880),
            (1080, 0, 3640, 1400),
            (3640, 0, 5560, 1040),
        ])
        self.assertEqual(dialogs._pick_monitor_area(rects, 500, 300), (0, 0, 1080, 1880))
        self.assertEqual(dialogs._pick_monitor_area(rects, 2000, 500), (1080, 0, 3640, 1400))
        self.assertEqual(dialogs._pick_monitor_area(rects, 4000, 500), (3640, 0, 5560, 1040))
        # Outside points pick the nearest monitor.
        self.assertEqual(dialogs._pick_monitor_area(rects, -50, 100), (0, 0, 1080, 1880))
        self.assertEqual(dialogs._pick_monitor_area(rects, 6000, 100), (3640, 0, 5560, 1040))
        self.assertIsNone(dialogs._pick_monitor_area([], 10, 10))

    def test_work_area_uses_linux_xrandr_on_linux(self):
        win = mock.Mock()
        win.winfo_screenwidth.return_value = 5560
        win.winfo_screenheight.return_value = 1920
        with mock.patch.object(dialogs.sys, "platform", "linux"), \
                mock.patch.object(dialogs, "_linux_work_area", return_value=(0, 0, 1080, 1880)) as mock_linux:
            area = dialogs.work_area(win, 500, 300)
        self.assertEqual(area, (0, 0, 1080, 1880))
        mock_linux.assert_called_once_with(500, 300)

    def test_center_over_wayland_clamps_size_and_ignores_stale_position(self):
        try:
            root = tk.Tk()
        except tk.TclError as exc:
            self.skipTest(f"no display: {exc}")
        root.withdraw()
        self.addCleanup(root.destroy)
        win = tk.Toplevel(root)
        win.withdraw()
        self.addCleanup(win.destroy)
        win._msr_geometry = "1370x837+1171+335"
        win._msr_title_bar = True

        fake_owner = mock.Mock()
        fake_owner.winfo_rootx.return_value = 18
        fake_owner.winfo_rooty.return_value = 360
        fake_owner.winfo_width.return_value = 1060
        fake_owner.winfo_height.return_value = 741

        with mock.patch.object(dialogs, "visible_owner", return_value=fake_owner), \
                mock.patch.object(dialogs, "work_area", return_value=(0, 0, 1080, 1880)), \
                mock.patch.object(dialogs, "_is_wayland", return_value=True):
            dialogs.center_over(win, root)

        w_h, rest = win._msr_place.split("+", 1)
        w, h = (int(p) for p in w_h.split("x"))
        x, y = (int(p) for p in rest.split("+"))
        self.assertLessEqual(w, 1080)
        self.assertEqual(h, 837)
        self.assertGreaterEqual(x, 0)
        self.assertLessEqual(x + w, 1080)
        self.assertGreaterEqual(y, 0)
        self.assertLessEqual(y + h, 1880)

    def test_center_over_non_wayland_preserves_saved_geometry(self):
        try:
            root = tk.Tk()
        except tk.TclError as exc:
            self.skipTest(f"no display: {exc}")
        root.withdraw()
        self.addCleanup(root.destroy)
        win = tk.Toplevel(root)
        win.withdraw()
        self.addCleanup(win.destroy)
        win._msr_geometry = "1370x837+1171+335"
        win._msr_title_bar = True

        fake_owner = mock.Mock()
        fake_owner.winfo_rootx.return_value = 18
        fake_owner.winfo_rooty.return_value = 360
        fake_owner.winfo_width.return_value = 1060
        fake_owner.winfo_height.return_value = 741

        with mock.patch.object(dialogs, "visible_owner", return_value=fake_owner), \
                mock.patch.object(dialogs, "work_area", return_value=(0, 0, 2560, 1400)), \
                mock.patch.object(dialogs, "_is_wayland", return_value=False):
            dialogs.center_over(win, root)

        self.assertEqual(win._msr_place, "1370x837+1171+335")


class FfmpegMergeAndStderrTests(unittest.TestCase):
    def _cfg(self):
        cfg = Config(os.path.join(tempfile.gettempdir(), "msr_unused_v340_cfg.ini"))
        return cfg

    def test_ffmpeg_merge_disables_http_persistent_for_all_inputs(self):
        cfg = self._cfg()
        cmd = platforms.build_recording_command_ffmpeg_merge(
            "https://edge.example/v.m3u8",
            "https://edge.example/a.m3u8",
            "/tmp/out.ts",
            cfg,
            verbose=False,
        )
        # Both inputs carry -protocol_whitelist and -http_persistent 0 before -i.
        i_positions = [idx for idx, tok in enumerate(cmd) if tok == "-i"]
        self.assertEqual(len(i_positions), 2)
        for pos in i_positions:
            window = cmd[max(0, pos - 6):pos]
            self.assertIn("-protocol_whitelist", window)
            hp_idx = window.index("-http_persistent")
            self.assertEqual(window[hp_idx + 1], "0")

        cmd_m = platforms.build_recording_command_ffmpeg_merge(
            None,
            None,
            "/tmp/out.ts",
            cfg,
            verbose=False,
            manifest_url="https://edge.example/master.m3u8",
        )
        pos = cmd_m.index("-i")
        window = cmd_m[max(0, pos - 6):pos]
        self.assertIn("-protocol_whitelist", window)
        self.assertEqual(window[window.index("-http_persistent") + 1], "0")

    def test_stderr_reader_treats_http_eof_as_benign_and_flags_offline_confirmed(self):
        line = "[https @ 0x55a1] Error reading HTTP response: End of file\n"
        sl_line = "error: No playable streams found on this URL: https://kick.com/vimp\n"

        proc = mock.Mock(stderr=io.StringIO(line + sl_line))
        logger = mock.Mock()
        diag = {}
        worker._stderr_reader_thread(proc, logger, "ffmpeg", verbose=False, diag=diag)
        self.assertTrue(diag.get("offline_confirmed"))
        # EOF line must NOT log as warning or info when verbose=False.
        for call in logger.warning.call_args_list:
            self.assertNotIn("Error reading HTTP response: End of file", str(call))
        for call in logger.info.call_args_list:
            self.assertNotIn("Error reading HTTP response: End of file", str(call))

        # With verbose=True, EOF line logs as INFO (never WARNING).
        proc_v = mock.Mock(stderr=io.StringIO(line))
        logger_v = mock.Mock()
        worker._stderr_reader_thread(proc_v, logger_v, "ffmpeg", verbose=True)
        logger_v.warning.assert_not_called()
        logger_v.info.assert_called_once()
        self.assertIn("Error reading HTTP response: End of file", logger_v.info.call_args[0][0])

    def test_capture_tool_name_and_monitor_default(self):
        self.assertEqual(worker._capture_tool_name("custom", format_urls={"video": "u", "audio": "a"}), "ffmpeg")
        self.assertEqual(worker._capture_tool_name("fishtank"), "ffmpeg")
        self.assertEqual(worker._capture_tool_name("rumble", rumble_hls_url="https://x/y.m3u8"), "ffmpeg")
        self.assertEqual(worker._capture_tool_name("kick"), "streamlink")
        self.assertEqual(worker._capture_tool_name("twitch"), "streamlink")
        self.assertEqual(worker._capture_tool_name("tiktok"), "streamlink")
        self.assertEqual(worker._capture_tool_name("youtube"), "yt-dlp")
        self.assertEqual(worker._capture_tool_name("custom"), "yt-dlp")

        proc = mock.Mock()
        proc.poll.return_value = 0
        proc.stderr = io.StringIO("error: No playable streams found on this URL: https://kick.com/x\n")
        q = queue.Queue()
        stop = threading.Event()
        diag = {}
        with mock.patch.object(worker, "_probe_stream_info_thread"):
            worker.monitor_recording_process(
                proc, "/tmp/nonexistent_v340.ts", 0.0, 1.0,
                "kick", logging.getLogger("test.v340"), q, "vimp", stop, {},
                diag=diag,
            )
        self.assertTrue(diag.get("offline_confirmed"))


class PollingAndKickRetryTests(unittest.TestCase):
    def test_check_stream_ytdlp_quiets_routine_offline_and_sets_reason(self):
        cases = [
            ("ERROR: [Chaturbate] alice: Room is currently in a private show", "private"),
            ("ERROR: [Chaturbate] alice: Performer is currently away", "away"),
            ("ERROR: [Chaturbate] alice: Room is currently offline", "offline"),
        ]
        for stderr_text, expected_reason in cases:
            info = {}
            logger = mock.Mock()
            fake_res = subprocess.CompletedProcess([], 1, stdout="", stderr=stderr_text)
            with mock.patch.object(platforms, "HAS_YTDLP", True), \
                    mock.patch.object(platforms.subprocess, "run", return_value=fake_res):
                res = platforms.check_stream_ytdlp("https://chaturbate.com/alice/", logger, info=info)
            self.assertEqual(res[0], False)
            self.assertEqual(info.get("offline_reason"), expected_reason)
            logger.info.assert_not_called()
            self.assertTrue(logger.debug.called)

    def test_poller_caches_and_expires_custom_live_handoff(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        cfg = Config(os.path.join(tmp.name, "config.ini"))
        now = [100.0]
        coord = poller_mod.PollCoordinator(
            cfg, {}, queue.Queue(), lambda _k: True,
            clock=lambda: now[0],
        )
        slot = poller_mod._ChannelSlot(
            "custom:https://chaturbate.com/alice/", "custom", "alice",
            "https://chaturbate.com/alice/", 0.0, 180.0,
        )
        fake_fmt = {"video": "https://edge/v.m3u8", "audio": "https://edge/a.m3u8"}
        with mock.patch.object(
            poller_mod, "check_stream_ytdlp",
            return_value=(True, "Title", None, False, None, fake_fmt),
        ):
            is_live, title, err, extra = coord._check_one(slot)
        self.assertEqual((is_live, title, err, extra), (True, "Title", None, None))
        probe = coord.pop_live_handoff(slot.key)
        self.assertIsNotNone(probe)
        self.assertEqual(probe["format_urls"], fake_fmt)
        self.assertIsNone(coord.pop_live_handoff(slot.key))

        # Expired entry returns None.
        with mock.patch.object(
            poller_mod, "check_stream_ytdlp",
            return_value=(True, "Title2", None, False, None, fake_fmt),
        ):
            coord._check_one(slot)
        now[0] += 30.0
        self.assertIsNone(coord.pop_live_handoff(slot.key, max_age=25.0))

    def test_launch_live_worker_passes_initial_probe_to_spawn_worker(self):
        rec = object.__new__(recorder_mod.StreamRecorder)
        rec._spawn_lock = threading.Lock()
        rec.is_running = True
        rec.should_stop = threading.Event()
        rec.stopped_channels = set()
        rec.processes = {}
        rec._supervision_state = {"handed_back": set(), "restart_at": {}, "killed": set(), "fast": {}, "started": {}}
        fake_probe = {"title": "Hi", "format_urls": {"video": "v", "audio": "a"}}
        rec.poller = mock.Mock()
        rec.poller.pop_live_handoff.return_value = fake_probe
        rec._worker_config = mock.Mock(return_value={})
        fake_proc = mock.Mock(pid=1234)
        rec._spawn_worker = mock.Mock(return_value=fake_proc)

        ok = rec._launch_live_worker("custom:https://chaturbate.com/alice/")
        self.assertTrue(ok)
        rec._spawn_worker.assert_called_once_with(
            "custom:https://chaturbate.com/alice/", {}, initial_probe=fake_probe,
        )

    def test_streamlink_retry_caps_are_tightened(self):
        cfg = Config(os.path.join(tempfile.gettempdir(), "msr_unused_v340_sl.ini"))
        for cmd in (
            platforms.build_recording_command_streamlink("https://kick.com/vimp", "/tmp/out.ts", "best", "kick", cfg, False, False),
            platforms.build_recording_command_streamlink_kick("https://kick.com/vimp", "/tmp/out.ts", "best", False, False),
        ):
            self.assertEqual(cmd[cmd.index("--retry-streams") + 1], "5")
            self.assertEqual(cmd[cmd.index("--retry-max") + 1], "2")
            self.assertEqual(cmd[cmd.index("--retry-open") + 1], "3")


class TwitchDirtyDropDelayTests(unittest.TestCase):
    def _run_one_cycle(self, *, with_sub: bool) -> list[float]:
        waits: list[float] = []
        api = FakeApi(token=dict(TOK))
        lst = TwitchPushListener(mock.Mock(runtime={}), FakeConfig(), presence=FakePresence(), api=api)

        class DropWs(FakeWs):
            def run_forever(self_ws):
                lst._healthy = True
                if with_sub:
                    with lst._lock:
                        lst._subs["alice"] = "sub-1"

        lst._create_ws = lambda _url: DropWs()
        lst._start_watchdog = lambda _ws: None

        def fake_wait(seconds):
            waits.append(seconds)
            lst._stop.set()
            return True

        lst._stop.wait = fake_wait
        lst._run()
        return waits

    def test_dirty_drop_with_subs_waits_15s_without_subs_waits_5s(self):
        self.assertEqual(self._run_one_cycle(with_sub=True), [DIRTY_DROP_RECONNECT_DELAY])
        self.assertEqual(self._run_one_cycle(with_sub=False), [RECONNECT_BASE])


if __name__ == "__main__":
    unittest.main()
