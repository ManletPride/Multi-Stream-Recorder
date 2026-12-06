"""Regression tests for Batch A (Safety & Recording Reliability):
1. Mid-session fallback reconciliation uses targeted cleanup (never deletes active .mp4.part
   or rescans live Recorded/ files) and forwards remux_sem in startup/fallback remuxes.
2. POSIX kill_process_tree fallback never SIGKILLs MSR's own process group.
3. BackgroundCleaner busy_dirs check and _own_leftovers handle case-variant folders on Linux.
4. All text=True subprocess calls in worker.py and platforms.py specify encoding='utf-8' + errors='replace'.
5. Process supervision handles late worker_done handoffs and coordinates stop/spawn via _spawn_lock.
"""
import ast
import os
import queue
import signal
import sys
import tempfile
import threading
import unittest
from pathlib import Path
from unittest import mock

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from msr import recorder as recorder_mod  # noqa: E402
from msr import util as util_mod  # noqa: E402
from msr.config import Config  # noqa: E402
from msr.recorder import BackgroundCleaner, StreamRecorder  # noqa: E402


def _make_config(tmp: str) -> Config:
    cfg = Config(os.path.join(tmp, "config.ini"))
    streams = os.path.join(tmp, "streams")
    os.makedirs(streams, exist_ok=True)
    cfg.config.set("Paths", "streams_dir", streams)
    cfg.config.set("Recording", "min_file_size_mb", "0.0")
    cfg.save()
    return cfg


class FallbackCleanupSafetyTests(unittest.TestCase):
    def test_plan_fallback_ts_cleanup_targets_only_recorded_ts_and_preserves_active_files(self):
        with tempfile.TemporaryDirectory() as tmp:
            cfg = _make_config(tmp)
            streams = cfg.get("Paths", "streams_dir")
            rec = object.__new__(StreamRecorder)
            rec.config = cfg
            rec.root_path = streams
            rec.recorded_base = os.path.join(streams, "Recorded")
            rec.processed_base = os.path.join(streams, "Processed")
            rec.pending_base = os.path.join(streams, "PendingDeletion")

            # Active worker's in-progress remux .part and live .ts in Recorded/
            active_part = os.path.join(streams, "Processed", "twitch", "livech", "live.mp4.part")
            live_ts = os.path.join(streams, "Recorded", "twitch", "livech", "live.ts")
            returned_ts = os.path.join(streams, "Recorded", "kick", "alice", "alice_1.ts")
            pending_ts = os.path.join(streams, "PendingDeletion", "kick", "alice", "old.ts")
            for p in (active_part, live_ts, returned_ts, pending_ts):
                os.makedirs(os.path.dirname(p), exist_ok=True)
                with open(p, "wb") as fh:
                    fh.write(b"x" * 64)

            plan = rec._plan_fallback_ts_cleanup([returned_ts, pending_ts])
            self.assertEqual([e["raw_file"] for e in plan["files"]], [returned_ts])
            self.assertTrue(os.path.isfile(active_part), "active .mp4.part must stay untouched")
            self.assertTrue(os.path.isfile(live_ts), "unrelated live .ts must not be queued")

    def test_startup_file_remux_passes_remux_sem_when_present(self):
        with tempfile.TemporaryDirectory() as tmp:
            cfg = _make_config(tmp)
            streams = cfg.get("Paths", "streams_dir")
            raw = os.path.join(streams, "Recorded", "kick", "alice", "a.ts")
            proc_dir = os.path.join(streams, "Processed", "kick", "alice")
            pend_dir = os.path.join(streams, "PendingDeletion", "kick", "alice")
            for d in (os.path.dirname(raw), proc_dir, pend_dir):
                os.makedirs(d, exist_ok=True)
            with open(raw, "wb") as fh:
                fh.write(b"0" * 1024)

            sem = threading.BoundedSemaphore(2)
            rec = object.__new__(StreamRecorder)
            rec.config = cfg
            rec.root_path = streams
            rec._startup_cleanup_cancel = threading.Event()
            rec._startup_settle_seconds = 0.0
            rec.remux_sem = sem

            seen_kwargs = {}

            def fake_remux(raw_file, mp4_file, ffmpeg_path, logger, timeout=600, **kw):
                seen_kwargs.update(kw)
                with open(mp4_file, "wb") as fh:
                    fh.write(b"mp4")
                return True, 3, None

            entry = {"raw_file": raw, "processed_path": proc_dir, "pending_dir": pend_dir}
            with mock.patch.object(recorder_mod, "remux_to_mp4", fake_remux):
                res = rec._process_one_startup_file(entry, snapshot_time=os.path.getmtime(raw) + 10, background=True)
            self.assertEqual(res, "done")
            self.assertIs(seen_kwargs.get("remux_sem"), sem)


class PosixKillProcessTreeTests(unittest.TestCase):
    def test_same_pgrp_kills_only_pid_not_process_group(self):
        if os.name == "nt":
            self.skipTest("POSIX process group fallback test")
        with mock.patch.object(util_mod.os, "getpgrp", return_value=4242), \
                mock.patch.object(util_mod.os, "getpgid", return_value=4242), \
                mock.patch.object(util_mod.os, "killpg") as killpg_mock, \
                mock.patch.object(util_mod.os, "kill") as kill_mock:
            util_mod._kill_process_tree_fallback(9999)
        killpg_mock.assert_not_called()
        kill_mock.assert_called_once_with(9999, signal.SIGKILL)

    def test_distinct_pgrp_kills_child_process_group(self):
        if os.name == "nt":
            self.skipTest("POSIX process group fallback test")
        with mock.patch.object(util_mod.os, "getpgrp", return_value=4242), \
                mock.patch.object(util_mod.os, "getpgid", return_value=9999), \
                mock.patch.object(util_mod.os, "killpg") as killpg_mock, \
                mock.patch.object(util_mod.os, "kill") as kill_mock:
            util_mod._kill_process_tree_fallback(9999)
        killpg_mock.assert_called_once_with(9999, signal.SIGKILL)
        kill_mock.assert_not_called()


class BusyDirsCaseInsensitiveTests(unittest.TestCase):
    def test_cleaner_skips_active_channel_with_case_variant_folder(self):
        with tempfile.TemporaryDirectory() as tmp:
            cfg = _make_config(tmp)
            streams = cfg.get("Paths", "streams_dir")
            # Disk has lowercase zackrawrr, while status_dict has Twitch mixed-case ZackRawrr
            raw = os.path.join(streams, "Recorded", "twitch", "zackrawrr", "live.ts")
            os.makedirs(os.path.dirname(raw), exist_ok=True)
            with open(raw, "wb") as fh:
                fh.write(b"x" * 1024)

            status_dict = {"twitch:ZackRawrr": {"status": "Recording", "detail": ""}}
            cleaner = BackgroundCleaner(cfg, status_dict=status_dict)
            with mock.patch.object(recorder_mod, "remux_to_mp4") as remux_mock:
                cleaner._process_leftover_files()
            remux_mock.assert_not_called()
            self.assertTrue(os.path.isfile(raw), "live recording must not be moved or remuxed")

    def test_own_leftovers_finds_case_variant_recorded_dir(self):
        with tempfile.TemporaryDirectory() as tmp:
            cfg = _make_config(tmp)
            streams = cfg.get("Paths", "streams_dir")
            raw = os.path.join(streams, "recorded", "twitch", "zackrawrr", "leftover.ts")
            os.makedirs(os.path.dirname(raw), exist_ok=True)
            with open(raw, "wb") as fh:
                fh.write(b"x")

            rec = object.__new__(StreamRecorder)
            rec.root_path = streams
            rec.recorded_base = os.path.join(streams, "Recorded")
            rec.processes = {}
            rec.status_dict = {"twitch:ZackRawrr": {"status": "Stopped"}}
            self.assertEqual(rec._own_leftovers("twitch:ZackRawrr"), ["leftover.ts"])


class SubprocessEncodingTests(unittest.TestCase):
    def test_all_text_subprocess_calls_in_worker_and_platforms_use_utf8_replace(self):
        missing = []
        for rel in ("msr/worker.py", "msr/platforms.py"):
            tree = ast.parse((ROOT / rel).read_text(encoding="utf-8"))
            for node in ast.walk(tree):
                if not isinstance(node, ast.Call):
                    continue
                func = node.func
                if not (isinstance(func, ast.Attribute) and func.attr in ("Popen", "run")):
                    continue
                kws = {kw.arg: kw.value for kw in node.keywords if kw.arg}
                text_kw = kws.get("text")
                if not (isinstance(text_kw, ast.Constant) and text_kw.value is True):
                    continue
                enc = kws.get("encoding")
                err = kws.get("errors")
                enc_ok = isinstance(enc, ast.Constant) and enc.value == "utf-8"
                err_ok = isinstance(err, ast.Constant) and err.value == "replace"
                if not (enc_ok and err_ok):
                    missing.append(f"{rel}:{node.lineno}")
        self.assertEqual(missing, [], f"text=True subprocess calls missing utf-8/replace: {missing}")


class SupervisionRaceTests(unittest.TestCase):
    def test_late_worker_done_message_is_drained_before_classifying_exit_0(self):
        class DeadProc:
            pid = 12345
            exitcode = 0

            def is_alive(self):
                return False

        rec = object.__new__(StreamRecorder)
        rec.channels = ["twitch:alice"]
        rec.processes = {"twitch:alice": [DeadProc()]}
        rec.stopped_channels = set()
        rec.status_dict = {"twitch:alice": {"status": "Offline", "detail": ""}}
        rec.status_queue = queue.Queue()
        rec._spawn_lock = threading.Lock()
        rec._spawning = set()
        rec.should_stop = threading.Event()
        rec.poller = mock.Mock(is_running=True)

        # Simulate worker_done arriving AFTER top-of-tick drain and before _supervise_channel runs
        rec.status_queue.put(("twitch:alice", {
            "status": "Offline", "detail": "stream offline", "event": "worker_done",
        }))

        with mock.patch.object(rec, "_spawn_worker") as spawn_mock:
            rec._supervise_channel("twitch:alice", {}, now=100.0)

        spawn_mock.assert_not_called()
        rec.poller.resume_channel.assert_called_once_with("twitch:alice")

    def test_supervise_channel_does_not_spawn_if_stopped_under_spawn_lock(self):
        rec = object.__new__(StreamRecorder)
        rec.channels = ["kick1"]
        rec.processes = {"kick1": []}
        rec.stopped_channels = set()
        rec.status_dict = {"kick1": {"status": "Error", "detail": ""}}
        rec.status_queue = queue.Queue()
        rec._spawn_lock = threading.Lock()
        rec._spawning = set()
        rec.should_stop = threading.Event()
        rec.poller = None
        rec._supervision()["restart_at"]["kick1"] = 100.0

        # Simulate should_stop flipping right before the spawn lock is acquired
        rec.should_stop.set()
        with mock.patch.object(rec, "_spawn_worker") as spawn_mock:
            rec._supervise_channel("kick1", {}, now=100.0)
        spawn_mock.assert_not_called()
        self.assertEqual(rec.processes["kick1"], [])


if __name__ == "__main__":
    unittest.main()
