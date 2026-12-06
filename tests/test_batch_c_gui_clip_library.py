"""Regression tests for Batch C: GUI timer resilience, Clip Editor PTS wrap &
dead-sink termination, Library Manifest/Restore/Recycle Bin/Guard, and
recordings_index cycle/cancellation guards."""

import ctypes
import io
import os
import tempfile
import threading
import time
import tkinter as tk
import unittest
from pathlib import Path
from unittest import mock

from msr import clip_audio, clip_core, clip_editor
from msr import library as lib
from msr import library_actions as act
from msr import library_manage as lmanage
from msr import recordings_index as ridx
from msr.roster_panel import RosterPanel
from msr.status_panel import StatusPanel


def _ts_packet(pts_ticks: int | None = None) -> bytes:
    """Minimal 188-byte MPEG-TS packet with an optional 33-bit PTS."""
    if pts_ticks is None:
        return bytes([0x47, 0x01, 0x00, 0x10]) + b"\xff" * 184
    t = pts_ticks % clip_core.PTS_WRAP
    b0 = 0x21 | (((t >> 30) & 7) << 1)
    b1 = (t >> 22) & 0xFF
    b2 = 0x01 | (((t >> 15) & 0x7F) << 1)
    b3 = (t >> 7) & 0xFF
    b4 = 0x01 | ((t & 0x7F) << 1)
    pes = bytes([0x00, 0x00, 0x01, 0xE0, 0x00, 0x00, 0x80, 0x80, 0x05, b0, b1, b2, b3, b4])
    pkt = bytes([0x47, 0x41, 0x00, 0x10]) + pes
    return pkt + b"\xff" * (188 - len(pkt))


def _put(path: Path, size: int = 128, age: float | None = None) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(b"x" * size)
    ts = age if age is not None else (time.time() - 40 * 86400)
    os.utime(path, (ts, ts))
    return path


class ClipPtsWrapTests(unittest.TestCase):
    def test_assess_pts_handles_15h_and_30h_multi_window_streams(self):
        # 15 hours exceeds half of 2^33 / 90000 (~13.25h).
        fifteen_h = 15 * 3600 * 90000
        step = fifteen_h // 8
        windows_15h = [[(i * step) % clip_core.PTS_WRAP] for i in range(9)]
        clock = clip_core._assess_pts(windows_15h)
        self.assertIsNotNone(clock)
        self.assertTrue(clock["continuous"])
        self.assertAlmostEqual(clock["elapsed"], 15 * 3600, delta=1.0)

        # 30 hours exceeds a full 33-bit wrap (~26.5h).
        thirty_h = 30 * 3600 * 90000
        step30 = thirty_h // 8
        windows_30h = [[(i * step30) % clip_core.PTS_WRAP] for i in range(9)]
        clock30 = clip_core._assess_pts(windows_30h)
        self.assertIsNotNone(clock30)
        self.assertTrue(clock30["continuous"])
        self.assertAlmostEqual(clock30["elapsed"], 30 * 3600, delta=1.0)

    def test_ts_length_over_13_25_hours_returns_full_elapsed(self):
        # Build a multi-window .ts file spanning 16 hours of PTS (exceeds 13.25h half-wrap).
        with tempfile.TemporaryDirectory() as td:
            path = os.path.join(td, "marathon.ts")
            blank = _ts_packet()
            scan = 32 * 1024
            pad_pkts = (scan + 188 * 10) // 188
            hours_ticks = [h * 2 * 3600 * 90000 for h in range(9)]  # 0h..16h
            with open(path, "wb") as fh:
                for idx, tick in enumerate(hours_ticks):
                    fh.write(_ts_packet(tick))
                    fh.write(_ts_packet(tick + 90000))
                    fh.write(blank)
                    if idx < len(hours_ticks) - 1:
                        fh.write(blank * pad_pkts)
            with mock.patch.object(clip_core, "_SCAN", scan):
                dur = clip_core.ts_length(path)
            self.assertIsNotNone(dur)
            self.assertAlmostEqual(dur, 16 * 3600 + 1.0, delta=2.0)

    def test_media_length_falls_back_to_ffprobe_when_ts_length_zero_or_none(self):
        with tempfile.TemporaryDirectory() as td:
            path = os.path.join(td, "single.ts")
            with open(path, "wb") as fh:
                fh.write(_ts_packet(1000 * 90000))
                fh.write(_ts_packet())
                fh.write(_ts_packet())
            self.assertEqual(clip_core.ts_length(path), 0.0)
            with mock.patch.object(clip_core, "probe_length", return_value=42.5) as probe:
                got = clip_core.media_length(path)
            self.assertEqual(got, 42.5)
            probe.assert_called_once()


class ClipAudioDeadSinkTests(unittest.TestCase):
    def test_audio_player_exits_and_reaps_ffmpeg_when_sink_fails(self):
        reaped = []

        class DeadSink:
            available = True
            failed = False

            def open(self):
                return True

            def free_buffers(self):
                self.failed = True
                self.available = False
                return 0

            def write(self, data):
                raise AssertionError("should not write to failed sink")

            def played_frames(self):
                return 0

            def pause(self):
                pass

            def resume(self):
                pass

            def reset(self):
                pass

            def drained(self):
                return True

            def release(self):
                pass

            def finish(self):
                pass

            def close(self):
                pass

        class FakeProc:
            def __init__(self):
                chunk = b"\x01\x00" * (clip_audio.CHUNK_FRAMES * clip_audio.CHANNELS * 4)
                self.stdout = io.BytesIO(chunk)
                self.killed = False

            def poll(self):
                return 0 if self.killed else None

            def kill(self):
                self.killed = True

            def wait(self, timeout=None):
                return 0

        proc = FakeProc()
        sink = DeadSink()
        player = clip_audio.AudioPlayer("a.ts", ffmpeg="ffmpeg", sink_factory=lambda: sink, spawn=lambda *a: proc)
        with mock.patch("msr.clip_core.reap", side_effect=lambda p: reaped.append(p)):
            player.start(0.0)
            player._thread.join(timeout=2.0)
        self.assertFalse(player._thread.is_alive(), "feed thread spun forever on failed sink")
        self.assertTrue(player.ended())
        self.assertEqual(reaped, [proc])
        player.close()

    def test_winmm_sink_marks_failed_on_waveout_error(self):
        class FakeMM:
            def __init__(self):
                self.unprepared = 0
                self.prep_rc = 0
                self.write_rc = 11  # MMSYSERR_INVALPARAM

            def waveOutPrepareHeader(self, h, hdr, sz):
                if self.prep_rc == 0:
                    hdr._obj.dwFlags |= 2  # WHDR_PREPARED
                return self.prep_rc

            def waveOutUnprepareHeader(self, h, hdr, sz):
                self.unprepared += 1
                hdr._obj.dwFlags &= ~2
                return 0

            def waveOutWrite(self, h, hdr, sz):
                return self.write_rc

        sink = object.__new__(clip_audio.WinMMSink)
        sink._mm = FakeMM()
        sink._h = ctypes.c_void_p(1)
        sink._open = True
        sink.available = True
        sink.failed = False
        sink._lock = threading.Lock()
        sink._submitted = 0
        buf = ctypes.create_string_buffer(64)
        hdr = clip_audio._WaveHdr(ctypes.cast(buf, ctypes.c_void_p), 64, 0, 0, clip_audio.WHDR_DONE, 0, None, 0)
        sink._headers = [(hdr, buf)]

        sink.write(b"\x00" * 16)
        self.assertTrue(sink.failed)
        self.assertFalse(sink.available)
        self.assertEqual(sink.free_buffers(), 0)
        self.assertEqual(sink._mm.unprepared, 1)

    def test_null_sink_never_reports_failed(self):
        sink = clip_audio.NullSink()
        self.assertFalse(sink.available)
        self.assertFalse(sink.failed)


class ClipEditorLifecycleTests(unittest.TestCase):
    def test_on_destroy_ignores_child_widgets_and_closes_once_for_window(self):
        ed = object.__new__(clip_editor.ClipEditor)
        ed.win = object()
        ed._closed = False
        ed.close = mock.Mock()

        # Child widget destroy must not close the editor.
        ed._on_destroy(mock.Mock(widget=object()))
        ed.close.assert_not_called()

        # Toplevel destroy closes with _destroying=True.
        ed._on_destroy(mock.Mock(widget=ed.win))
        ed.close.assert_called_once_with(_destroying=True)

    def test_tick_playback_stops_at_eof_when_audio_is_none(self):
        ed = object.__new__(clip_editor.ClipEditor)
        ed.audio = None
        ed.video = None
        ed.marks = clip_core.Marks(10.0)
        ed.view = mock.Mock()
        ed.view.span.return_value = 10.0
        ed._stop_at = None
        ed.playing = True
        ed.show_wave = mock.Mock(get=lambda: False)
        ed.wave = None
        ed._wave_seen = -1
        ed._last_playhead_tick = 0.0
        ed._clock = lambda: 10.2
        ed._stop_playback = mock.Mock(side_effect=lambda **kw: setattr(ed, "playing", False))
        ed._request_frame = mock.Mock()
        ed._draw = mock.Mock()
        ed._update_playhead_only = mock.Mock()

        ed._tick_playback()
        ed._stop_playback.assert_called_once_with(wait=False)
        ed._request_frame.assert_called_once()


class LibraryActionsBatchCTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.base = Path(self.tmp.name)
        self.streams = self.base / "streams"
        self.data = self.base / "data"
        self.data.mkdir()
        self.streams.mkdir()
        self.roots = lib.Roots(str(self.streams))
        self.manifest = act.Manifest(str(self.data / "moves.json"))

    def test_manifest_deduplicates_on_add_prefers_newest_and_prunes_on_delete(self):
        p1 = _put(self.streams / "PendingDeletion/kick/alice/a.mp4", 100)
        p2 = _put(self.streams / "PendingDeletion/kick/alice/b.mp4", 100)
        self.manifest.add([
            {"batch": "b1", "pending": str(p1), "original": str(self.streams / "Processed/kick/alice/old.mp4")},
            {"batch": "b1", "pending": str(p2), "original": str(self.streams / "Processed/kick/alice/b.mp4")},
        ])
        self.manifest.add([
            {"batch": "b2", "pending": str(p1), "original": str(self.streams / "Processed/kick/alice/new.mp4")},
        ])
        moves = self.manifest.load()
        self.assertEqual(len(moves), 2)
        self.assertEqual(self.manifest.lookup(str(p1))["batch"], "b2")

        # Deleting a PendingDeletion file removes its manifest entry.
        guard = act.Guard(self.roots, data_dir=str(self.data))
        recs = lib.scan_library(self.roots, collect_files=True).files
        target = [r for r in recs if os.path.normcase(r.path) == os.path.normcase(str(p1))]
        plan = act.build_plan(guard, target, act.ACTION_PERMANENT)
        res = act.execute(plan, guard, act.permanent_deleter(), manifest=self.manifest)
        self.assertEqual(res.done, 1)
        self.assertIsNone(self.manifest.lookup(str(p1)))
        self.assertIsNotNone(self.manifest.lookup(str(p2)))

        # prune_missing drops entries whose pending file disappeared externally.
        os.remove(p2)
        self.assertEqual(self.manifest.prune_missing(), 1)
        self.assertEqual(self.manifest.load(), [])

    def test_restore_succeeds_when_processed_and_clips_top_dirs_do_not_exist(self):
        # Only PendingDeletion exists; neither Processed nor Clips exists yet.
        vid = _put(self.streams / "PendingDeletion/kick/alice/vid.mp4", 200)
        shot = _put(self.streams / "PendingDeletion/kick/alice/shot.jpg", 50)
        guard = act.Guard(self.roots, data_dir=str(self.data))
        self.assertNotIn("processed", guard.tops)
        self.assertNotIn("clips", guard.tops)

        recs = lib.scan_library(self.roots, collect_files=True).files
        plan = act.build_plan(guard, recs, act.ACTION_RESTORE)
        self.assertEqual(len(plan.items), 2)
        res = act.execute(plan, guard, act.restore_mover(guard, self.manifest), manifest=self.manifest)
        self.assertEqual(res.failed, [])
        self.assertEqual(res.done, 2)
        self.assertTrue((self.streams / "Processed/kick/alice/vid.mp4").is_file())
        self.assertTrue((self.streams / "Clips/kick/alice/shot.jpg").is_file())
        self.assertFalse(vid.exists())
        self.assertFalse(shot.exists())

    def test_guard_busy_prefix_and_unknown_busy_on_platform_dir(self):
        nested_file = _put(self.streams / "Processed/custom/site/alice/sub/clip.mp4", 100)
        empty_parent = self.streams / "Processed/custom/site"
        empty_plat = self.streams / "Processed/twitch"
        empty_plat.mkdir(parents=True, exist_ok=True)
        empty_custom_site = self.streams / "Recorded/custom/site"
        empty_custom_site.mkdir(parents=True, exist_ok=True)

        g_busy = act.Guard(self.roots, data_dir=str(self.data),
                           busy=lambda: ({("custom", "site/alice")}, set()))
        self.assertIn("recording right now", g_busy.check(str(nested_file)))

        # Parent directory of a busy nested custom channel is blocked even when empty.
        self.assertIn("recording right now", g_busy.check_dir(str(empty_custom_site)))

        # Unreadable recorder status blocks empty platform dirs too.
        def broken():
            raise RuntimeError("boom")
        g_unknown = act.Guard(self.roots, data_dir=str(self.data), busy=broken)
        self.assertIn("recording right now", g_unknown.check_dir(str(empty_plat)))
        self.assertTrue(empty_parent.is_dir())

    def test_execute_refreshes_busy_channels_mid_batch(self):
        f1 = _put(self.streams / "Processed/kick/alice/a.mp4", 100)
        f2 = _put(self.streams / "Processed/twitch/bob/b.mp4", 100)
        state = {"busy": set(), "now": 100.0}

        def busy_fn():
            return set(state["busy"]), set()

        def clock_mono():
            return state["now"]

        guard = act.Guard(self.roots, data_dir=str(self.data), busy=busy_fn)
        recs = sorted(
            lib.scan_library(self.roots, collect_files=True).files,
            key=lambda r: (r.platform, r.channel),
        )
        plan = act.build_plan(guard, recs, act.ACTION_PERMANENT)
        self.assertEqual([i.platform for i in plan.items], ["kick", "twitch"])

        def fake_delete(item):
            # After deleting the first item, bob goes live and clock advances >1s.
            state["busy"].add(("twitch", "bob"))
            state["now"] += 2.0
            os.remove(item.path)
            return {}

        with mock.patch("msr.library_actions.time.monotonic", side_effect=clock_mono):
            res = act.execute(plan, guard, fake_delete)
        self.assertEqual(res.done, 1)
        self.assertEqual(len(res.failed), 1)
        self.assertIn("recording right now", res.failed[0][1])
        self.assertFalse(f1.exists())
        self.assertTrue(f2.exists())

    def test_recycle_problem_checks_every_drive(self):
        calls = []

        def fake_check(sample, total):
            calls.append((sample, total))
            if sample.startswith("/drive_d"):
                return "D: bin too small"
            return None

        mgr = object.__new__(lmanage.Manager)
        mgr.ctx = mock.Mock(recycle_problem=fake_check)
        mgr.panel = mock.Mock(get_roots=lambda: self.roots)

        plan = act.Plan(act.ACTION_TRASH, items=[
            act.PlanItem("/drive_c/streams/a.mp4", 100, 0.0, "processed", "kick", "a", "recording", 0.0),
            act.PlanItem("/drive_c/streams/b.mp4", 200, 0.0, "processed", "kick", "a", "recording", 0.0),
            act.PlanItem("/drive_d/clips/c.mp4", 500, 0.0, "clips", "kick", "a", "clip", 0.0),
        ])

        def fake_splitdrive(p):
            if p.startswith("/drive_d"):
                return ("D:", p[len("/drive_d"):])
            return ("C:", p[len("/drive_c"):])

        with mock.patch("msr.library_manage.os.path.splitdrive", side_effect=fake_splitdrive), \
                mock.patch("msr.library_manage.os.path.abspath", side_effect=lambda p: p):
            problem = mgr.recycle_problem(plan)
        self.assertEqual(problem, "D: bin too small")
        self.assertEqual(calls, [("/drive_c/streams/a.mp4", 300), ("/drive_d/clips/c.mp4", 500)])

    def test_shfileop_unicode_buffer_handles_relative_paths(self):
        raw_buf = act._shfileop_buffer("a.mp4")
        buf = ctypes.create_unicode_buffer(raw_buf, len(raw_buf) + 1)
        self.assertEqual(buf.value, os.path.abspath("a.mp4"))


class RecordingsIndexHardeningTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.base = Path(self.tmp.name)

    def test_depth_cap_stops_descending_beyond_max_depth(self):
        cur = self.base
        for i in range(lib.MAX_DEPTH + 3):
            cur = cur / f"d{i}"
            cur.mkdir()
        shallow = _put(self.base / "d0" / "ok.mp4", 50)
        too_deep = _put(cur / "deep.mp4", 50)

        out = []
        ridx._list_one(out, set(), str(self.base), False, None)
        found = {os.path.abspath(r.path) for r in out}
        self.assertIn(os.path.abspath(str(shallow)), found)
        self.assertNotIn(os.path.abspath(str(too_deep)), found)

    def test_reparse_point_dir_is_skipped(self):
        good = _put(self.base / "good/a.mp4", 50)
        junc = self.base / "junc"
        _put(junc / "b.mp4", 50)

        real_is_link = lib._is_link

        def fake_is_link(entry, st=None):
            if entry.name == "junc":
                return True
            return real_is_link(entry, st)

        out = []
        with mock.patch.object(lib, "_is_link", side_effect=fake_is_link):
            ridx._list_one(out, set(), str(self.base), False, None)
        found = {os.path.abspath(r.path) for r in out}
        self.assertEqual(found, {os.path.abspath(str(good))})

    def test_list_clips_deduplicates_duplicate_folders_and_honors_inner_cancel(self):
        clips_dir = self.base / "clips"
        for i in range(5):
            clip = _put(clips_dir / f"clip_{i}.mp4", 60)
            (clips_dir / f"clip_{i}.meta.json").write_text(
                f'{{"kind": "{clip_core.CLIP_META_KIND}", "source_name": "src.mp4", "in": 0, "out": 5}}',
                encoding="utf-8",
            )
            self.assertTrue(clip.exists())

        # Duplicate folder list yields each clip only once.
        clips = ridx.list_clips([str(clips_dir), str(clips_dir)])
        self.assertEqual(len(clips), 5)

        # Cancel set after first read_clip_link stops immediately inside the loop.
        cancel = threading.Event()
        real_read = clip_core.read_clip_link
        calls = []

        def canceling_read(path):
            calls.append(path)
            cancel.set()
            return real_read(path)

        with mock.patch.object(clip_core, "read_clip_link", side_effect=canceling_read):
            partial = ridx.list_clips(str(clips_dir), cancel=cancel)
        self.assertEqual(len(calls), 1)
        self.assertEqual(len(partial), 1)


class GuiTimerResilienceTests(unittest.TestCase):
    def test_roster_periodic_cookie_check_reschedules_after_error_but_stops_on_tcl_error(self):
        rp = object.__new__(RosterPanel)
        scheduled = []
        rp.root = mock.Mock(after=lambda ms, fn: scheduled.append((ms, fn)))

        rp.update_cookie_status = mock.Mock(side_effect=RuntimeError("transient"))
        rp._periodic_cookie_check()
        self.assertEqual(len(scheduled), 1)
        self.assertEqual(scheduled[0][0], 300_000)

        scheduled.clear()
        rp.update_cookie_status = mock.Mock(side_effect=tk.TclError("destroyed"))
        rp._periodic_cookie_check()
        self.assertEqual(scheduled, [])

    def test_status_panel_io_meter_reschedules_after_error_but_stops_on_tcl_error(self):
        sp = object.__new__(StatusPanel)
        scheduled = []
        sp.root = mock.Mock(
            winfo_viewable=lambda: True,
            after=lambda ms, fn: scheduled.append((ms, fn)),
        )
        sp._get_recorder = lambda: None
        sp._io_sampler = mock.Mock(sample=mock.Mock(side_effect=RuntimeError("psutil hiccup")))
        sp._paint_io_meter = mock.Mock()

        sp._refresh_io_meter()
        self.assertEqual(len(scheduled), 1)
        self.assertEqual(scheduled[0][0], 1000)

        scheduled.clear()
        sp.root.winfo_viewable = mock.Mock(side_effect=tk.TclError("destroyed"))
        sp._refresh_io_meter()
        self.assertEqual(scheduled, [])


if __name__ == "__main__":
    unittest.main()
