"""Clips, remux, process monitor, and the per-channel recording worker.

``record_worker`` is the multiprocessing target — it must stay a top-level
function in this module so Windows ``spawn`` can pickle it.
"""
import datetime
import json
import logging
import os
import random
import shutil
import subprocess
import threading
import time

from msr import __version__
from msr import yt_live_start
from msr.config import (
    FISHTANK_PASSWORD_ENV,
    default_streams_dir,
    fishtank_password,
    new_parser,
    parser_getboolean,
    parser_getfloat,
    parser_getint,
)
from msr import storage
from msr.clip_core import ts_timeline
from msr import deps as _deps
from msr.deps import HAS_PSUTIL
from msr.preview_state import build_ladder
from msr.platforms import (
    FishtankAuth,
    build_recording_command_ffmpeg_merge,
    build_recording_command_fishtank,
    build_recording_command_rumble_hls,
    build_recording_command_streamlink,
    build_recording_command_streamlink_kick,
    build_recording_command_ytdlp,
    build_recording_command_ytdlp_from_start,
    check_stream_fishtank,
    check_stream_kick_api,
    check_stream_rumble_html,
    check_stream_streamlink,
    check_stream_ytdlp,
    check_tiktok_api_live,
    check_tiktok_live_webcast,
    resolve_best_fishtank_variant,
    youtube_scheduled_poll_delay,
)
from msr import nowindow as _nowindow
from msr.nowindow import no_window_kwargs
from msr.util import (
    PENDING_DELETION_FOLDER,
    build_filename,
    channel_key_to_dirs,
    custom_url_folder_names,
    ffprobe_from_ffmpeg,
    parse_channel_key,
    format_elapsed,
    human_size,
    interruptible_sleep,
    jittered_sleep,
    channel_record_dirs,
    find_cookies_file,
    kill_process_tree,
    read_layout_paths,
    redact_cmd_for_log,
    redact_for_log,
    sanitize_path_component,
    setup_child_logging,
    text_progress_bar,
)

# ────────────────────────────────────────────────
#          Instant Clips & Screenshots
# ────────────────────────────────────────────────
#
# Lets the GUI cut a short clip (or grab a screenshot) out of a channel's
# .ts file *while it's still being recorded*, without touching the
# recording worker at all. This works because:
#
#   1. The raw file lives at a deterministic path (see channel_key_to_dirs)
#      and only one .ts is actively growing per channel at a time.
#   2. Reading a file that another process is still appending to is already
#      how this app gets stream info (_probe_stream_info_thread) and watches
#      for resolution changes (_watch_resolution_change_thread) — ffmpeg/
#      ffprobe just read whatever has been flushed to disk and stop there,
#      the same way `tail` would. No lock contention with the writer.
#   3. Everything below runs as a plain stream copy (-c copy), so it's a
#      repackage, not a re-encode — a 30-second clip out of a multi-hour
#      file takes a fraction of a second regardless of the recording's
#      total length.

RECONNECT_POLL_INTERVAL = 15           # seconds between checks in the fast phase
RECONNECT_EXTENDED_POLL_INTERVAL = 30  # seconds between checks in the extended phase


class ReconnectWindow:
    """Post-drop polling schedule: fast phase, extended phase, then normal.

    The window is armed lazily on the first ``next_poll()`` call, i.e. at the
    first live check after the recording's final remux, not when the capture
    process exits. A large remux can take minutes and used to consume the
    whole grace period before a single fast poll ran.
    """

    def __init__(self, fast_seconds, extended_seconds,
                 fast_interval=RECONNECT_POLL_INTERVAL,
                 extended_interval=RECONNECT_EXTENDED_POLL_INTERVAL,
                 clock=time.monotonic):
        self.fast_seconds = max(0, fast_seconds)
        self.extended_seconds = max(0, extended_seconds)
        self.fast_interval = fast_interval
        self.extended_interval = extended_interval
        self._clock = clock
        self._fast_end = None
        self._extended_end = None

    def reset(self):
        """Disarm; the next next_poll() starts a fresh window."""
        self._fast_end = None
        self._extended_end = None

    def next_poll(self):
        """Return (phase, remaining_seconds, sleep_seconds).

        phase is "fast", "extended" or "expired"; sleep_seconds is None when
        expired (caller falls back to normal offline polling).
        """
        now = self._clock()
        if self._fast_end is None:
            self._fast_end = now + self.fast_seconds
            self._extended_end = self._fast_end + self.extended_seconds
        if now < self._fast_end:
            return "fast", int(self._fast_end - now), self.fast_interval
        if now < self._extended_end:
            return "extended", int(self._extended_end - now), self.extended_interval
        return "expired", 0, None


def find_active_recording_file(recorder, channel_key):
    """Locate the .ts file currently being written for a channel.

    Resolves the on-disk directory the same way BackgroundCleaner does
    (channel_key_to_dirs), then returns the most recently modified .ts
    file in it. A channel directory normally holds at most one live .ts —
    older ones are moved to PendingDeletion by the worker as soon as
    they're remuxed — so "newest by mtime" reliably means "the one still
    growing," without needing the worker to publish its file path over IPC.

    Returns None if the channel has no recognizable directory or no .ts
    file is present (e.g. the stream is still being detected/starting up).
    """
    try:
        platform, username_dir = channel_key_to_dirs(channel_key)
    except Exception:
        return None
    ts_files = []
    seen_dirs = set()
    for base in (getattr(recorder, "recorded_base", None), getattr(recorder, "fallback_recorded_base", None)):
        # the fallback folder holds the live file while the main drive is unavailable.
        # On Linux every case variant of the channel folder is checked.
        if not base:
            continue
        for channel_dir in read_layout_paths(base, platform, username_dir):
            if not channel_dir or not os.path.isdir(channel_dir):
                continue
            key = os.path.normcase(os.path.abspath(channel_dir))
            if key in seen_dirs:
                continue
            seen_dirs.add(key)
            try:
                ts_files += [
                    os.path.join(channel_dir, f) for f in os.listdir(channel_dir)
                    if f.lower().endswith('.ts')
                ]
            except Exception:
                continue
    if not ts_files:
        return None
    return max(ts_files, key=os.path.getmtime)


CATCHUP_UNAVAILABLE = "Available once caught up to live"
CATCHUP_EXPLAIN = ("This YouTube recording is still catching up from the start of the broadcast, "
                   "so there is no live file to cut from yet. MSR switches to a normal live recording "
                   "when it reaches live, and Clip Now works again.")


def clip_unavailable_reason(entry):
    """Why Clip Now / Screenshot / the live Clip Editor can't use this status row now, or None.

    A from-start capture writes separate DASH video/audio parts, not the live .ts
    these read (find_active_recording_file would find nothing, or an older .ts)."""
    if isinstance(entry, dict) and entry.get("from_start"):
        return CATCHUP_UNAVAILABLE
    return None


def channel_status_allows_clip(status):
    """True when Clip Now / Screenshot can run against this channel's status.

    Recording is the normal case. Remuxing is allowed so a size-split remux
    (or a stream-end remux of a still-present .ts) does not disable clips —
    ``find_active_recording_file`` still has a .ts to cut from.
    """
    s = (status or "").lower()
    return s.startswith("recording") or "remuxing" in s


def _remux_detail_suffix(state):
    """Short status-detail fragment while a background remux is running."""
    if not state or not state.get("active"):
        return ""
    pct = state.get("pct")
    if pct is not None:
        try:
            return f"remuxing {int(pct)}%"
        except (TypeError, ValueError):
            return "remuxing…"
    return "remuxing…"


def _strip_remux_suffix(detail):
    if not detail:
        return ""
    idx = detail.find(" · remuxing")
    if idx >= 0:
        return detail[:idx]
    return detail


def _with_remux_suffix(detail, state):
    """Compose stream-info detail with a remuxing progress suffix."""
    base = _strip_remux_suffix(detail or "")
    suffix = _remux_detail_suffix(state)
    if not suffix:
        return base
    if base:
        return f"{base} · {suffix}"
    return suffix


def _snapshot_remux_state(state, lock):
    if not state:
        return None
    if lock is None:
        return dict(state)
    with lock:
        return dict(state)


def wait_until_file_has_data(path, stop_event=None, min_bytes=65536, timeout=30,
                             poll=0.2):
    """Return True once *path* exists and is at least *min_bytes*.

    Used for make-before-break size splits: the next capture is started while
    the current file is still growing, and we only close the old file after
    this returns True so the two files overlap instead of leaving a hole.
    """
    deadline = time.monotonic() + max(0.0, timeout)
    while time.monotonic() < deadline:
        if stop_event is not None and stop_event.is_set():
            return False
        try:
            if os.path.exists(path) and os.path.getsize(path) >= min_bytes:
                return True
        except OSError:
            pass
        time.sleep(poll)
    return False


def _parse_ffprobe_packet_csv(stdout):
    """Parse ffprobe ``csv=p=0`` packet lines into (pts_times, keyframe_pts).

    ``-show_entries packet=pts_time,dts_time,flags -of csv=p=0`` often
    emits a trailing comma (``pts,dts,K__,``). Empty fields must be
    dropped or *flags* is ``''`` and every keyframe is missed.
    """
    times, keys = [], []
    for line in (stdout or "").splitlines():
        parts = [p.strip() for p in line.split(",") if p.strip()]
        if len(parts) < 2:
            continue
        flags = parts[-1]
        ts = None
        for raw in parts[:-1]:
            if raw.upper() != "N/A":
                try:
                    ts = float(raw)
                    break
                except ValueError:
                    continue
        if ts is None:
            continue
        times.append(ts)
        if "K" in flags.upper():
            keys.append(ts)
    return times, keys


def _ts_packet_elapsed(path):
    """Elapsed seconds of an MPEG-TS from its packet clock.

    Returns ``(seconds or None, how)``:

    * ``pts`` — timestamps only move forward. ``seconds`` is the last PTS
      minus the first, which is the real length whether ffprobe's
      ``format.duration`` is that length or the raw last PTS.
    * ``reset`` — a later packet sits well behind an earlier one (a Kick
      ad splice). The span is not the file's length; seek from EOF.
    * ``unknown`` — not a ``.ts``, or no timestamps. The caller may use ffprobe.

    Do not guess this from ``start_time``. A Kick file whose PCR already sat
    at 2658 s when the recording began, and which then ran for 10186 s, has
    an elapsed duration *greater* than ``start_time``. Subtracting
    ``start_time`` there (and doing it again in the keyframe probe) sought
    a 120 s clip at about 4800 s.
    """
    if not str(path).lower().endswith(".ts"):
        return None, "unknown"
    try:
        clock = ts_timeline(path)
    except OSError:
        return None, "unknown"
    if clock is None:
        return None, "unknown"
    if not clock["continuous"]:
        return None, "reset"
    elapsed = clock.get("elapsed")
    if not elapsed or elapsed <= 0:
        return None, "unknown"
    return elapsed, "pts"


def _file_wall_age_seconds(path):
    """Seconds since *path* was created, or None if the FS has no birth time.

    Backstop for a PCR reset the packet scan missed: the reported length can
    be 33 min on a file that has existed for 99 min. Windows ``st_ctime`` is
    creation. POSIX uses ``st_birthtime`` when the filesystem provides it.
    Many Linux volumes do not, so this returns None there — a missing birth
    time is not evidence that the clock is continuous.
    """
    try:
        st = os.stat(path)
    except OSError:
        return None
    created = getattr(st, "st_birthtime", None)
    if created is None and os.name == "nt":
        created = st.st_ctime
    if not created or float(created) <= 0:
        return None
    age = time.time() - float(created)
    if age < 0:
        return None
    return age


def _elapsed_matches_file_age(elapsed, path, slack=30.0):
    """False when container elapsed is far behind how long the file has existed.

    Kick mid-roll ads splice a new PCR into the same ``.ts``. The reported
    length can then be ~2024 s while the capture has existed for ~5990 s.
    ``-ss`` from the start hits the *first* occurrence of that clock —
    minutes behind live. ``-sseof`` still reads the last bytes. A filesystem
    with no birth time returns True here; the packet scan is what still
    rejects a clock that jumped backwards.
    """
    if elapsed is None or elapsed <= 0:
        return False
    age = _file_wall_age_seconds(path)
    if age is None:
        return True
    return not (age >= elapsed + slack and age > 45.0)


def _clip_seek_from_packets(times, keys, clip_seconds, duration, start_time,
                            window_to_eof, past_cut=2.0):
    """Pick the clip start keyframe and ffmpeg seek args from a packet window.

    ``times`` / ``keys`` are PTS values from ffprobe. Input ``-ss`` is
    elapsed file time (``kf_pts - start_time``), never the raw PCR PTS —
    Kick MPEG-TS clocks often sit at ~10000s while the capture is only
    minutes long.

    Returns ``(kf_pts, output_duration, input_seek_args, target_pts)``
    or None if the window has no packets/keyframes.
    """
    if not times or not keys:
        return None

    have_duration = duration is not None and duration > 0
    min_pts, end_pts = min(times), max(times)

    target_pts = None
    if have_duration:
        cut = max(0.0, duration - clip_seconds)
        guessed = start_time + cut
        if min_pts - 1.0 <= guessed <= end_pts + 1.0:
            target_pts = guessed
    if target_pts is None:
        target_pts = (end_pts - clip_seconds) if window_to_eof else (end_pts - past_cut)

    preceding = [k for k in keys if k <= target_pts + 0.05]
    kf_pts = preceding[-1] if preceding else keys[0]

    after_window = 0.0 if window_to_eof else max(0.0, clip_seconds - past_cut)
    from_kf_to_end = (end_pts - kf_pts) + after_window
    if have_duration:
        from_kf_to_end = max(from_kf_to_end, (start_time + duration) - kf_pts)
    output_duration = max(clip_seconds, from_kf_to_end) + 0.5

    # Seek *to* the keyframe (tiny undershoot, never past it): seeking
    # mid-GOP makes video wait for the next IDR and recreates the freeze.
    if have_duration:
        kf_elapsed = max(0.0, kf_pts - start_time)
        input_seek_args = ["-ss", f"{max(0.0, kf_elapsed - 0.05):.3f}"]
    else:
        input_seek_args = ["-sseof", f"-{from_kf_to_end:.3f}"]

    return kf_pts, output_duration, input_seek_args, target_pts


def _find_clip_keyframe(ffmpeg_path, raw_file, clip_seconds, duration, logger, timeout=15):
    """Locate the video keyframe Clip Now should cut from.

    A plain ``-ss`` + ``-c copy`` seek on MPEG-TS lands mid-GOP: audio
    (every packet is independently decodable) starts immediately, but video
    has to wait for the next IDR. ``-avoid_negative_ts make_zero`` then puts
    audio at t=0 and video at t=+GOP — the clip opens frozen until that
    first keyframe (the cobbruvs 15s clip: audio at 0s, video at 1.2s).
    Cutting *at* the preceding keyframe and dropping earlier audio makes
    both streams start together.

    Returns (kf_pts, output_duration, input_seek_args) or None if probing
    fails — the caller then falls back to an unaligned seek. input_seek_args
    use elapsed time (kf_pts - start_time), which is what ffmpeg's input
    ``-ss`` actually seeks on MPEG-TS.
    """
    # Look back far enough to catch a full live GOP (HLS is typically 2s;
    # some YouTube/Kick variants go to ~10s).
    lookback = 12.0

    ffprobe_path = ffprobe_from_ffmpeg(ffmpeg_path)

    def _run_probe(extra_args):
        cmd = [
            ffprobe_path, "-v", "error",
            "-probesize", "50M", "-analyzeduration", "20M",
            "-select_streams", "v:0",
            "-show_entries", "packet=pts_time,dts_time,flags",
            "-of", "csv=p=0",
            *extra_args,
            raw_file,
        ]
        try:
            return subprocess.run(cmd, capture_output=True, text=True, encoding="utf-8", errors="replace", timeout=timeout, **no_window_kwargs())
        except Exception:
            return None

    start_time = 0.0
    try:
        st = subprocess.run(
            [ffprobe_path, "-v", "error",
             "-show_entries", "format=start_time",
             "-of", "default=noprint_wrappers=1:nokey=1", raw_file],
            capture_output=True, text=True, encoding="utf-8", errors="replace", timeout=timeout,
            **no_window_kwargs(),
        )
        val = (st.stdout or "").strip()
        if val and val != "N/A":
            start_time = float(val)
    except Exception:
        pass

    # ``duration`` is already elapsed file time (packet span, or a container
    # duration the probe could not correct). Subtracting start_time again
    # seeks a long Kick recording about an hour behind the live edge: elapsed
    # 10186 s with start_time 2658 s became 10186 − 2×2658 ≈ 4870 s.

    # Probe a small window around the cut point — not the whole clip, so a
    # 30-minute Clip Now doesn't dump half an hour of packets. The +2s past
    # the cut lets us identify the last keyframe *at or before* the cut
    # without needing the rest of the clip.
    past_cut = 2.0
    have_duration = duration is not None and duration > 0
    if have_duration:
        cut = max(0.0, duration - clip_seconds)
        probe_from = max(0.0, cut - lookback)
        # -read_intervals is in pts_time, not elapsed-from-zero.
        extra = ["-read_intervals",
                 f"{start_time + probe_from:.3f}%+{lookback + past_cut:.3f}"]
        window_to_eof = probe_from + lookback + past_cut >= duration - 0.5
    elif clip_seconds > lookback + 5:
        extra = ["-sseof", f"-{clip_seconds + lookback:.3f}",
                 "-read_intervals", f"%+{lookback + past_cut:.3f}"]
        window_to_eof = False
    else:
        extra = ["-sseof", f"-{clip_seconds + lookback:.3f}"]
        window_to_eof = True

    result = _run_probe(extra)
    if result is None or not (result.stdout or "").strip():
        return None

    times, keys = _parse_ffprobe_packet_csv(result.stdout)
    aligned = _clip_seek_from_packets(
        times, keys, clip_seconds, duration, start_time, window_to_eof, past_cut,
    )
    if aligned is None:
        return None

    kf_pts, output_duration, input_seek_args, target_pts = aligned
    snap = target_pts - kf_pts
    if snap >= 0:
        snap_note = f"{snap:.2f}s before requested start"
    else:
        snap_note = f"{-snap:.2f}s after requested start — no earlier keyframe in window"
    logger.info(f"Clip: keyframe-aligned at pts {kf_pts:.3f}s ({snap_note})")
    return kf_pts, output_duration, input_seek_args


def create_clip(raw_file, output_file, clip_seconds, ffmpeg_path, logger, timeout=60):
    """Cut the last *clip_seconds* out of raw_file into output_file (.mp4).

    Measures elapsed time from the first and last packet PTS (not from
    ``format.duration`` minus ``start_time``), finds the last video keyframe
    at or before (elapsed - clip_seconds), and stream-copies from that
    keyframe's *elapsed* position (PTS minus format.start_time). MPEG-TS PCR
    often runs hours ahead of the file; using the raw PTS as ``-ss`` misses
    the cut and leaves audio starting at 0 while video waits for the next IDR.
    ``-t`` is extended so the clip still reaches the live edge. If the
    recording is younger than the requested clip length, the whole file
    is used instead. A backward PTS jump, or an elapsed time far behind the
    file's birth time, seeks from the end instead.

    Returns (success: bool, message: str) — message is an error reason on
    failure, or the actual clip length used on success.
    """
    if not os.path.exists(raw_file):
        return False, "recording file not found"

    elapsed, how = _ts_packet_elapsed(raw_file)
    if how == "unknown":
        elapsed = _probe_container_duration(ffmpeg_path, raw_file)
    if how == "reset":
        logger.info(
            "Clip: packet timestamps jump backwards "
            "(PCR reset / Kick ad splice) — seeking from EOF"
        )
        duration = None
    elif elapsed is not None and not _elapsed_matches_file_age(elapsed, raw_file):
        age = _file_wall_age_seconds(raw_file)
        age_s = f"{age:.0f}s" if age is not None else "unknown"
        logger.info(
            f"Clip: elapsed {elapsed:.1f}s disagrees with file age {age_s} "
            "(likely a PCR reset / Kick ad splice) — seeking from EOF"
        )
        duration = None
    else:
        duration = elapsed

    # Duration is a nice-to-have, not a requirement.  Some live MPEG-TS
    # captures never report one (see _probe_duration for why), and refusing
    # to clip in that case is wrong: ffmpeg can seek relative to the END of
    # the file with -sseof without knowing the total length at all.  After a
    # PCR reset, duration is *wrong* rather than missing — same EOF path.
    aligned = _find_clip_keyframe(ffmpeg_path, raw_file, clip_seconds, duration, logger)
    output_time_args = None
    if aligned is not None:
        kf_pts, actual_length, seek_args = aligned
        # No output -ss / -copyts: those mixed PCR PTS with elapsed seeks
        # on Kick MPEG-TS and left audio at t=0, video at t=+GOP.
        output_time_args = ["-t", f"{actual_length:.3f}"]
        seek_note = " (keyframe-aligned)"
    elif duration is not None and duration > 0:
        start_offset = max(0.0, duration - clip_seconds)
        actual_length = duration - start_offset
        seek_args = ["-ss", f"{start_offset:.2f}"]
        seek_note = ""
        logger.info("Clip: keyframe probe failed — using unaligned input seek")
    else:
        seek_args = ["-sseof", f"-{clip_seconds:.2f}"]
        actual_length = clip_seconds  # best estimate; may be shorter if the
                                      # recording is younger than clip_seconds
        seek_note = " (end-relative seek — duration unavailable)"
        logger.info("Clip: recording duration unreadable, seeking from end of file instead")

    if output_time_args is None:
        output_time_args = ["-t", f"{clip_seconds:.2f}"]

    os.makedirs(os.path.dirname(output_file), exist_ok=True)

    def _base_cmd(map_args):
        return [
            ffmpeg_path, "-hide_banner", "-y",
            *seek_args,
            "-i", raw_file,
            *output_time_args,
            "-c", "copy", *map_args,
            "-avoid_negative_ts", "make_zero",
            "-movflags", "+faststart",
            "-loglevel", "error",
            output_file,
        ]

    def _run(cmd):
        try:
            return subprocess.run(cmd, capture_output=True, text=True, encoding="utf-8", errors="replace", timeout=timeout, **no_window_kwargs())
        except subprocess.TimeoutExpired:
            return "timeout"
        except FileNotFoundError:
            return "not_found"
        except Exception as e:
            return str(e)

    # Map only video/audio, not every stream. Some platforms (Twitch, notably)
    # mux a timed_id3 metadata track into the .ts that MP4 can't hold — the
    # main remux_to_mp4() path already strips this; clips need the same
    # treatment or ffmpeg fails with "Could not write header (incorrect
    # codec parameters?)" trying to box a stream type MP4 doesn't support.
    result = _run(_base_cmd(["-map", "0:v?", "-map", "0:a?"]))

    if isinstance(result, str):
        return False, {"timeout": "ffmpeg timed out", "not_found": "ffmpeg not found"}.get(result, result)

    if (result.returncode != 0 or not os.path.exists(output_file)) and "Could not write header" in (result.stderr or ""):
        # Last resort: drop audio too, in case a second/odd audio track is
        # itself the incompatible stream. A silent clip beats no clip.
        logger.warning("Clip: header write failed with audio mapped — retrying video-only")
        result = _run(_base_cmd(["-map", "0:v:0"]))
        if isinstance(result, str):
            return False, {"timeout": "ffmpeg timed out", "not_found": "ffmpeg not found"}.get(result, result)

    if result.returncode != 0 or not os.path.exists(output_file):
        err = (result.stderr or "").strip().splitlines()
        return False, err[-1] if err else f"ffmpeg exited {result.returncode}"

    out_size = os.path.getsize(output_file)
    if out_size < 1024:
        try:
            os.remove(output_file)
        except Exception:
            pass
        return False, "output clip is empty — try again in a few seconds"

    logger.info(f"Clip saved: {output_file} ({human_size(out_size)}, "
                f"~{actual_length:.0f}s){seek_note}")
    return True, f"{actual_length:.0f}s"


#: Encoder arguments per screenshot format.  The quality knob means a
#: different thing in each codec, which is why they're mapped separately
#: rather than passing a bare -q:v to everything:
#:
#:   jpg   -q:v  2–31, LOWER is better.  ~2 is visually lossless and lands
#:               around 200–400 KB for 1080p — roughly a fifth of PNG.
#:   webp  -quality 0–100, HIGHER is better.  Smaller than JPEG at
#:               equivalent quality, but less universally accepted by
#:               older image viewers and some chat clients.
#:   png   lossless; -q:v is silently ignored by the encoder (which is why
#:               the old code's "-q:v 2" did nothing and every grab came
#:               out at full ~2 MB).  compression_level trades CPU for size
#:               but stays lossless, so it only ever saves a little.
SCREENSHOT_FORMATS = {
    "jpg":  {"ext": ".jpg",  "args": lambda q: ["-q:v", str(q)]},
    "jpeg": {"ext": ".jpg",  "args": lambda q: ["-q:v", str(q)]},
    "webp": {"ext": ".webp", "args": lambda q: ["-quality", str(q), "-lossless", "0"]},
    "png":  {"ext": ".png",  "args": lambda q: ["-compression_level", "9"]},
}


def screenshot_extension(fmt):
    """Return the file extension for a configured screenshot format."""
    return SCREENSHOT_FORMATS.get(str(fmt).strip().lower(), SCREENSHOT_FORMATS["jpg"])["ext"]


def create_screenshot(raw_file, output_file, ffmpeg_path, logger, offset_seconds=3.0,
                      timeout=30, fmt="jpg", quality=2):
    """Grab a single frame from near the current end of raw_file.

    Unlike create_clip, this has to actually *decode* video to produce a
    still image — and that's what makes the very end of a live .ts file
    hostile: the final fraction of a second on disk is a partially-flushed
    TS packet and an incomplete GOP, with the frame's remaining slices
    still buffered in the recording process. Decoding into that region
    fails ("error while decoding MB …, bytestream -7"), and because
    ffmpeg treats a failed decode of a single frame as a non-fatal
    condition, it can also exit 0 having written no file at all — which
    is exactly the two errors this replaced.

    So instead of grabbing the literal last frame, seek to a few seconds
    *before* the end, where the data is complete, and retry with a
    progressively larger backoff if the first attempt still lands in a
    damaged region. Prefer ``-sseof`` (same as live previews) so a Kick
    PCR reset / ad splice cannot send ``-ss duration-N`` into the middle
    of the file. Elapsed ``-ss`` is only the fallback.

    fmt selects the output codec (see SCREENSHOT_FORMATS); the extension of
    output_file should already match it — use screenshot_extension().
    """
    if not os.path.exists(raw_file):
        return False, "recording file not found"

    fmt_key = str(fmt).strip().lower()
    spec = SCREENSHOT_FORMATS.get(fmt_key)
    if spec is None:
        logger.warning(f"Unknown screenshot_format '{fmt}' — falling back to jpg")
        fmt_key, spec = "jpg", SCREENSHOT_FORMATS["jpg"]

    # The jpg and webp quality scales run in opposite directions, so a value
    # left over from switching formats can silently produce a garbage image
    # (webp at "2" is near-unreadable, not near-lossless).  Clamp anything
    # outside a format's sane range back to a good default rather than
    # handing it to ffmpeg as-is.
    if fmt_key in ("jpg", "jpeg") and not 2 <= quality <= 31:
        logger.warning(f"screenshot_quality {quality} out of range for jpg (2–31) — using 2")
        quality = 2
    elif fmt_key == "webp" and not 50 <= quality <= 100:
        logger.warning(f"screenshot_quality {quality} out of range for webp (50–100) — using 85")
        quality = 85

    os.makedirs(os.path.dirname(output_file), exist_ok=True)

    duration = None
    # Same order as create_preview_frame: end-relative first, elapsed -ss last.
    attempts = [
        ("sseof", offset_seconds),
        ("sseof", offset_seconds * 2),
        ("sseof", offset_seconds * 4),
        ("ss", offset_seconds),
    ]
    last_error = "no frame could be decoded"

    for attempt_num, (mode, offset) in enumerate(attempts, start=1):
        if mode == "ss":
            if duration is None:
                duration = _probe_duration(ffmpeg_path, raw_file)
            if duration is None or duration <= 0:
                continue
            if not _elapsed_matches_file_age(duration, raw_file):
                continue
            seek_args = ["-ss", f"{max(0.0, duration - offset):.2f}"]
        else:
            seek_args = ["-sseof", f"-{offset:.2f}"]

        cmd = [
            ffmpeg_path, "-hide_banner", "-y",
            *seek_args,
            "-i", raw_file,
            "-map", "0:v:0", "-an",     # video only — ignore audio/timed_id3
            "-frames:v", "1", *spec["args"](quality),
            "-loglevel", "error",
            output_file,
        ]

        try:
            result = subprocess.run(cmd, capture_output=True, text=True, encoding="utf-8", errors="replace", timeout=timeout, **no_window_kwargs())
        except subprocess.TimeoutExpired:
            return False, "ffmpeg timed out"
        except FileNotFoundError:
            return False, "ffmpeg not found"
        except Exception as e:
            return False, str(e)

        # A written file is the only real success signal here: ffmpeg can
        # report returncode 0 while producing nothing when the frame it
        # tried to decode was incomplete, so returncode alone is not enough.
        wrote_file = os.path.exists(output_file) and os.path.getsize(output_file) > 1024
        if result.returncode == 0 and wrote_file:
            out_size = os.path.getsize(output_file)
            logger.info(f"Screenshot saved: {output_file} ({human_size(out_size)}, "
                        f"~{offset:.0f}s behind live)")
            return True, "ok"

        err_lines = (result.stderr or "").strip().splitlines()
        last_error = err_lines[-1] if err_lines else f"ffmpeg exited {result.returncode} without writing a frame"

        # Clear any truncated/empty leftover before the next attempt so a
        # stale partial file can't be mistaken for a success.
        if os.path.exists(output_file) and not wrote_file:
            try:
                os.remove(output_file)
            except Exception:
                pass

        if attempt_num < len(attempts):
            logger.warning(f"Screenshot: frame at ~{offset:.0f}s behind live was incomplete "
                           f"— retrying further back")

    return False, last_error


def _hidden_run(cmd, timeout):
    """subprocess.run with no console window on Windows."""
    kwargs = {"capture_output": True, "text": True, "timeout": timeout, **no_window_kwargs()}
    if _nowindow.is_windows():
        startupinfo = subprocess.STARTUPINFO()
        startupinfo.dwFlags |= subprocess.STARTF_USESHOWWINDOW
        kwargs["startupinfo"] = startupinfo
    return subprocess.run(cmd, **kwargs)


def preview_scale_filter(width=160, height=90):
    """ffmpeg -vf to fit a frame in *width* x *height* with letterbox."""
    w, h = int(width), int(height)
    return (
        f"scale={w}:{h}:force_original_aspect_ratio=decrease,"
        f"pad={w}:{h}:(ow-iw)/2:(oh-ih)/2:black"
    )


def create_preview_frame(raw_file, output_file, ffmpeg_path, logger,
                         width=160, height=90, offset_seconds=3.0, timeout=12,
                         attempts=None, report=None):
    """Grab a small still from near the live edge of *raw_file* for the GUI.

    Same seek-before-EOF idea as ``create_screenshot`` (incomplete last GOP),
    but scales to a thumbnail, writes PNG (tk.PhotoImage), and hides the
    ffmpeg console. Failures are quiet — previews are best-effort.

    *attempts* is the seeks to try, in order, as ``(mode, seconds, fast)`` rungs of
    ``msr.preview_state.LADDER`` (the GUI passes the channel's remembered one first). When it is
    None the first three rungs for *offset_seconds* are used. *fast* adds ``-skip_frame nokey``:
    only key frames are decoded, which costs a fraction of the CPU but means the picture can be up
    to one key-frame interval older than the live edge. Every attempt runs on one decoder thread
    (``-threads 1``). If *report* is a dict, ``report["attempt"]`` is set to the rung that worked.
    """
    if not raw_file or not os.path.exists(raw_file):
        return False, "recording file not found"
    try:
        if os.path.getsize(raw_file) < 64 * 1024:
            return False, "file too small"
    except OSError as e:
        return False, str(e)

    os.makedirs(os.path.dirname(output_file) or ".", exist_ok=True)
    vf = preview_scale_filter(width, height)
    # Prefer -sseof so a 4s GUI tick does not ffprobe every channel first.
    # Fall back to elapsed -ss (same as screenshots) if the live tail is junk.
    duration = None
    if attempts is None:
        attempts = build_ladder(offset_seconds)[:3]
    last_error = "no frame"

    for rung in attempts:
        mode, offset, fast = rung
        if mode == "ss":
            if duration is None:
                duration = _probe_duration(ffmpeg_path, raw_file)
            if duration is None or duration <= 0:
                continue
            seek_args = ["-ss", f"{max(0.0, duration - offset):.2f}"]
        else:
            seek_args = ["-sseof", f"-{offset:.2f}"]
        # Input options (before -i) apply to the decoder: one thread, and for the fast rungs key
        # frames only. A default multi-threaded decode of every frame since the seek cost 2-10x more CPU.
        decode_args = ["-threads", "1"] + (["-skip_frame", "nokey"] if fast else [])
        cmd = [
            ffmpeg_path, "-hide_banner", "-y",
            *decode_args,
            *seek_args,
            "-i", raw_file,
            "-map", "0:v:0", "-an",
            "-frames:v", "1",
            "-vf", vf,
            "-f", "image2",
            "-loglevel", "error",
            output_file,
        ]
        # Never trust a file that is already there. When the seek lands where no frame decodes
        # (no key frame in the last 3 s), ffmpeg exits 0 without writing anything, and an old PNG
        # at this path (the cache is per channel and outlives the stream) would count as "wrote".
        try:
            os.remove(output_file)
        except FileNotFoundError:
            pass
        except OSError as e:
            return False, str(e)
        try:
            result = _hidden_run(cmd, timeout)
        except subprocess.TimeoutExpired:
            return False, "ffmpeg timed out"
        except FileNotFoundError:
            return False, "ffmpeg not found"
        except Exception as e:
            return False, str(e)

        wrote = os.path.exists(output_file) and os.path.getsize(output_file) > 200
        if result.returncode == 0 and wrote:
            if report is not None:
                report["attempt"] = rung
            return True, "ok"
        if os.path.exists(output_file) and not wrote:
            try:
                os.remove(output_file)
            except Exception:
                pass
        err_lines = (result.stderr or "").strip().splitlines()
        last_error = err_lines[-1] if err_lines else f"ffmpeg exited {result.returncode}"

    return False, last_error


def _stderr_reader_thread(proc, logger, tool_name, verbose=False, diag=None):
    """Background thread that reads and logs stderr from the recording process.

    When verbose=False, aggressively filters ffmpeg's stream info, HLS metadata,
    and segment-level logging.  Only errors/warnings pass through.  Known benign
    patterns (like ffmpeg keepalive retries) are suppressed entirely.
    """
    NOISY_PATTERNS = (
        # HLS fragment-level noise
        '[hls @', 'skip (', "opening 'http", 'prefetch:',
        '[tcp @', 'starting connection', 'successfully connected',
        '[https @', '[tls @', '[aviocontext @', 'statistics:',
        'ext-x-', 'cuepoint', 'daterange', 'program-date-time',
        # ffmpeg stream info (printed on every connect/reconnect)
        'input #', 'output #', 'stream #', 'stream mapping',
        'duration:', 'variant_bitrate', 'metadata:', 'program 0',
        'encoder', 'press [q]', 'last message repeated',
        'handler_name', '[mpegts @', '[h264 @', '[aac @',
        'reinit context', 'increasing reorder',
        'parser not found', 'pix_fmt',
        '[vist#', '[aist#',             # ffmpeg internal stream context verbose lines
        # ffmpeg progress lines
        'size=', 'bitrate=', 'speed=',
        # yt-dlp debug noise
        '[debug]', 'format sorted', 'invoking ffmpeg',
        'command-line config', 'encodings:', 'loaded ',
        'optional libraries', 'proxy map', 'request handlers',
        'plugin directories', 'js runtimes',
    )

    # Patterns that contain "error"/"fail" keywords but are actually benign
    BENIGN_ERROR_PATTERNS = (
        'keepalive request failed',     # ffmpeg HLS keepalive retry (IPv6, harmless)
        'retrying with new connection', # ffmpeg successfully retries, no data loss
        'error reading http response: end of file',  # CDN closed idle HLS keep-alive; ffmpeg reconnects transparently
    )

    # Patterns suppressed even in verbose mode — lines that are genuinely harmless
    # but can flood the log at hundreds or thousands of lines per recording session.
    ALWAYS_SUPPRESS = (
        'timestamp discontinuity',      # MistServer HLS segments have inconsistent timestamps
                                        # at segment boundaries; ffmpeg corrects the offset
                                        # automatically with no data loss.  Fires ~2x per segment
                                        # (~every 2s), producing thousands of lines per session.
        'non-monotonic dts',            # Same root cause as timestamp discontinuity — MistServer
                                        # sends segments with out-of-order decode timestamps when
                                        # reconnecting to the master URL fallback.  ffmpeg fixes
                                        # them in place (incrementing each by 1) with no data loss.
                                        # Can produce hundreds of lines in a single burst.
        'consider increasing the value for the',  # ffmpeg advisory suggesting higher analyzeduration
                                        # / probesize when falling back to master URL.  Harmless;
                                        # our values are already set generously.
        "skip ('#ext-x-",               # ffmpeg's HLS demuxer announcing every playlist tag it
                                        # doesn't handle — overwhelmingly #EXT-X-DATERANGE and
                                        # #EXT-X-CUEPOINT ad markers.  YouTube re-advertises the
                                        # full set of ad cuepoints in EVERY playlist refresh, so
                                        # this scales with (ad breaks × refreshes) and utterly
                                        # dominates the log: 1,309 of 1,530 lines (84% of all
                                        # bytes) in one 24/7 YouTube session.  It carries no
                                        # diagnostic value — "skipped a tag I don't parse" is
                                        # ffmpeg working correctly — so it's suppressed even in
                                        # verbose mode, where it would otherwise bury the output
                                        # that verbose was turned on to see.
    )

    # Per-pattern occurrence counters for throttling repetitive warnings.
    # Patterns listed here will be logged freely up to their limit, then
    # a single "muted" notice is emitted and further hits are suppressed.
    THROTTLE_PATTERNS = {
        'found duplicated moov atom': (3, "MOOV atom duplicate warnings muted after 3 hits "
                                          "(benign: each CMAF segment carries its own header box)"),
    }
    _throttle_counts = {pat: 0 for pat in THROTTLE_PATTERNS}

    try:
        for line in proc.stderr:
            line = line.rstrip()
            if not line:
                continue
            lower = line.lower()

            if diag is not None and 'no playable streams found' in lower:
                diag['offline_confirmed'] = True

            # Always suppress these regardless of verbose setting
            if any(pat in lower for pat in ALWAYS_SUPPRESS):
                continue

            # Throttle repetitive-but-benign warnings after N occurrences
            _throttled = False
            for pat, (limit, mute_msg) in THROTTLE_PATTERNS.items():
                if pat in lower:
                    _throttle_counts[pat] += 1
                    if _throttle_counts[pat] == limit:
                        logger.info(f"[{tool_name}] (Muting: {mute_msg})")
                    if _throttle_counts[pat] >= limit:
                        _throttled = True
                    break
            if _throttled:
                continue

            # Check if line looks like an error but is actually benign noise
            is_benign = any(pat in lower for pat in BENIGN_ERROR_PATTERNS)

            if not is_benign and any(kw in lower for kw in ['error', 'warning', 'fail', 'unable', 'denied', 'forbidden']):
                logger.warning(f"[{tool_name}] {redact_for_log(line)}")
            elif verbose:
                logger.info(f"[{tool_name}] {redact_for_log(line)}")
            else:
                if any(pat in lower for pat in NOISY_PATTERNS) or is_benign:
                    continue
                logger.info(f"[{tool_name}] {redact_for_log(line)}")
    except Exception:
        pass


def _probe_stream_info_thread(raw_file, stream_info_ref, ffmpeg_path, logger, min_size_bytes=1_500_000):
    """Background thread: once raw_file reaches min_size_bytes, run ffprobe and
    write a "WxH · Xfps · Y.YMbps" string into stream_info_ref[0].

    Works for all recorder backends (yt-dlp, streamlink, direct ffmpeg) since it
    reads the actual output file rather than parsing tool-specific stderr output.
    ffprobe is typically bundled alongside ffmpeg in the same directory.

    Only fires when stream_info_ref[0] is still None (i.e. not pre-populated by
    the Chaturbate/Fishtank format-data path).  min_size_bytes gives ffprobe
    enough data for a reliable bitrate measurement (~1.5 MB ≈ a few seconds of
    video at typical live-stream bitrates).
    """
    import json as _json
    import subprocess as _sp

    ffprobe = ffprobe_from_ffmpeg(ffmpeg_path)

    # Wait for the file to grow enough for a reliable probe (up to 60s).
    deadline = time.monotonic() + 60
    while time.monotonic() < deadline:
        try:
            if os.path.exists(raw_file) and os.path.getsize(raw_file) >= min_size_bytes:
                break
        except OSError:
            pass
        time.sleep(1)
    else:
        return  # file never appeared or grew — give up

    try:
        result = _sp.run(
            [ffprobe, "-v", "quiet", "-print_format", "json",
             "-show_streams", "-show_format", "-select_streams", "v:0", raw_file],
            capture_output=True, text=True, encoding="utf-8", errors="replace", timeout=10,
            **no_window_kwargs(),
        )
        data = _json.loads(result.stdout)
        streams = data.get("streams", [])
        if not streams:
            return
        vs = streams[0]
        parts = []
        w, h = vs.get("width"), vs.get("height")
        if w and h:
            parts.append(f"{w}x{h}")
        rfr = vs.get("r_frame_rate", "")
        if rfr and "/" in rfr:
            try:
                num, den = rfr.split("/")
                fps = round(int(num) / int(den))
                if fps > 0:
                    parts.append(f"{fps}fps")
            except (ValueError, ZeroDivisionError):
                pass
        br = vs.get("bit_rate") or data.get("format", {}).get("bit_rate")
        if br:
            try:
                parts.append(f"{int(br) / 1_000_000:.1f}Mbps")
            except ValueError:
                pass
        if parts:
            stream_info_ref[0] = " · ".join(parts)
    except Exception as e:
        logger.debug(f"ffprobe stream info probe failed: {e}")


def _watch_resolution_change_thread(raw_file, resolution_change_ref, ffmpeg_path, logger,
                                    stop_event, min_size_bytes=1_500_000,
                                    check_interval=20):
    """Background thread: detect a mid-recording resolution change and flag a split.

    Recording is done via stream copy (no re-encode), writing the live HLS
    feed straight to a raw .ts file. If the source resolution changes partway
    through — the case reported for TikTok multi-guest "battles", where the
    layout switches from a single portrait feed to a multi-guest grid with a
    different frame size — the raw file ends up with two different frame
    sizes muxed together. ffmpeg can't renegotiate resolution mid-copy, so
    the segment plays back glitched from that point on.

    Rather than trying to transcode on the fly, this establishes a baseline
    resolution once the file has enough data, then periodically re-probes
    the *tail* of the growing file (ffprobe -sseof) to see the current live
    frame size. If it differs from the baseline, resolution_change_ref[0] is
    set to True so the caller can gracefully end this segment and start a
    fresh one — the same mechanism already used for max_file_size_gb splits.
    """
    import json as _json

    ffprobe = ffprobe_from_ffmpeg(ffmpeg_path)

    def _probe(extra_args=None):
        try:
            cmd = [ffprobe, "-v", "quiet", "-print_format", "json",
                   "-show_streams", "-select_streams", "v:0"]
            if extra_args:
                cmd.extend(extra_args)
            cmd.append(raw_file)
            result = subprocess.run(cmd, capture_output=True, text=True, encoding="utf-8", errors="replace", timeout=10, **no_window_kwargs())
            data = _json.loads(result.stdout)
            streams = data.get("streams", [])
            if not streams:
                return None
            w, h = streams[0].get("width"), streams[0].get("height")
            return (w, h) if (w and h) else None
        except Exception as e:
            logger.debug(f"Resolution-change probe failed: {e}")
            return None

    # Wait for the file to grow enough for a reliable baseline probe.
    deadline = time.monotonic() + 60
    while time.monotonic() < deadline:
        if stop_event.is_set():
            return
        try:
            if os.path.exists(raw_file) and os.path.getsize(raw_file) >= min_size_bytes:
                break
        except OSError:
            pass
        if stop_event.wait(1):
            return
    else:
        return  # file never appeared or grew — give up

    baseline = _probe()
    if not baseline:
        return  # couldn't establish a baseline — nothing to compare against

    while not stop_event.is_set():
        if stop_event.wait(check_interval):
            return

        # Sample near the live edge (-sseof) rather than the start of the file,
        # so we catch the *current* resolution, not the one from minutes ago.
        current = _probe(["-sseof", "-5"])
        if not current:
            continue
        if current != baseline:
            logger.info(
                f"Resolution changed mid-stream: {baseline[0]}x{baseline[1]} -> "
                f"{current[0]}x{current[1]} — ending segment to avoid a corrupted file"
            )
            resolution_change_ref[0] = True
            return


def _capture_tool_name(platform, format_urls=None, rumble_hls_url=None):
    """Return the actual capture binary name used for a platform/probe combination."""
    if platform == "fishtank" or format_urls or rumble_hls_url:
        return "ffmpeg"
    if platform in ("kick", "twitch", "tiktok"):
        return "streamlink"
    return "yt-dlp"


def monitor_recording_process(proc, raw_file, start_time, max_record_hours,
                              platform, logger, status_queue, channel_key,
                              stop_event, last_status, file_creation_timeout=60,
                              tool_name_override=None, verbose=False,
                              max_file_size_gb=0.0, stream_info="",
                              ffmpeg_path="ffmpeg", watch_resolution_changes=False,
                              resolution_check_interval=20,
                              bg_remux_state=None, remux_lock=None,
                              on_size_limit=None, from_start=None, diag=None):
    """Monitor a recording subprocess and update status via queue.

    Spawns a background thread to read stderr for real-time logging.
    Detects zero-byte stalls, file growth stalls, max duration limits,
    file creation timeouts, optional max-file-size splits, and (when
    watch_resolution_changes=True) a mid-stream resolution change — the
    segment is ended and split_requested is set so recording resumes at
    the new resolution in a fresh file instead of corrupting one file.

    When stream_info is empty the monitor will attempt to auto-detect it by
    parsing ffmpeg's Video stream descriptor from stderr.  The detected string
    (e.g. "1920x1080 · 30fps · 4.9Mbps") replaces "starting" in the status
    detail once the stream descriptor appears in the log.

    ``on_size_limit`` (optional) is called *before* the current process is
    killed when the file hits ``max_file_size_gb``. The callback should start
    the next capture and return True once that new file has data, so the two
    files overlap instead of dropping live seconds. If it returns False or
    raises, the current process is still stopped (gap fallback).

    ``from_start`` (a yt_live_start.LiveFromStart) watches a YouTube
    --live-from-start capture: its part files instead of ``raw_file``, a
    "catching up from start" detail, and no size/time split until it has
    reached the live edge (a split then would drop the rest of the backlog).

    Returns (last_status, split_requested) where split_requested=True means
    the caller should immediately start a new segment rather than entering
    the reconnect grace period.
    """
    tool_name = tool_name_override or _capture_tool_name(platform)
    zero_byte_strikes = 0
    file_appeared = False
    file_gone_since = None   # when the file we were writing stopped existing (a drive that went away)
    split_requested = False

    # Stall detection: kill the process if the file stops growing for this long.
    # streamlink's --retry-streams keeps it alive even after the stream ends, so
    # without this the worker would never notice the stream dropped.
    STALL_TIMEOUT = 90  # seconds without file growth before terminating
    last_size = 0
    last_growth_time = time.monotonic()

    # Max-file-size limit (0 = disabled)
    max_file_size_bytes = int(max_file_size_gb * 1024 ** 3) if max_file_size_gb > 0 else 0

    # stream_info_ref: one-element mutable list shared between the probe thread
    # and the monitor loop.  Pre-populate with whatever was passed in (Fishtank/
    # Chaturbate set it from format data); leave None for probe-thread platforms.
    stream_info_ref = [stream_info if stream_info else None]

    # Start stderr reader thread.
    stderr_thread = threading.Thread(
        target=_stderr_reader_thread, args=(proc, logger, tool_name, verbose, diag),
        daemon=True, name=f"stderr-{channel_key}",
    )
    stderr_thread.start()

    # Stream-info probe thread: runs ffprobe on the output file once it has
    # enough data (~1.5 MB).  Populates stream_info_ref[0] with a
    # "WxH · Xfps · Y.YMbps" string for all platforms.  Skipped when
    # stream_info was pre-populated (Chaturbate/Fishtank format-data path).
    if from_start is not None:
        _start_catchup_thread(from_start, ffmpeg_path, channel_key)
    elif stream_info_ref[0] is None:
        probe_thread = threading.Thread(
            target=_probe_stream_info_thread,
            args=(raw_file, stream_info_ref, ffmpeg_path, logger),
            daemon=True, name=f"probe-{channel_key}",
        )
        probe_thread.start()

    # Resolution-change watch thread: scoped to this call only (its own stop
    # event, set when this monitor loop exits for any reason) so it doesn't
    # keep polling a finished segment's file after a split/reconnect starts
    # the next one.
    resolution_change_ref = [False]
    res_watch_stop_event = threading.Event()
    if from_start is not None:
        from_start.stop_event = res_watch_stop_event
    if watch_resolution_changes and from_start is None:
        res_watch_thread = threading.Thread(
            target=_watch_resolution_change_thread,
            args=(raw_file, resolution_change_ref, ffmpeg_path, logger, res_watch_stop_event),
            kwargs={"check_interval": resolution_check_interval},
            daemon=True, name=f"reswatch-{channel_key}",
        )
        res_watch_thread.start()

    split_deferred_logged = False
    while proc.poll() is None and not stop_event.is_set():
        elapsed = time.monotonic() - start_time

        try:
            if from_start is not None:
                exists = from_start.present()
                status_file = from_start.active_file() or raw_file
            else:
                exists = os.path.exists(raw_file)
                status_file = raw_file
            if exists:
                file_appeared = True
                file_gone_since = None
                # from-start: all part files (and yt-dlp's merge output) count as growth
                size = from_start.total_size() if from_start is not None else os.path.getsize(raw_file)

                # Track file growth for stall detection
                if size > last_size:
                    last_size = size
                    last_growth_time = time.monotonic()

                stall_duration = time.monotonic() - last_growth_time

                # After 30 seconds with file existing but 0 bytes, something is wrong
                if elapsed > 30 and size == 0:
                    zero_byte_strikes += 1
                    if zero_byte_strikes > 6:  # 30 seconds of checking
                        logger.error("File exists but remains 0 bytes after 60+ seconds — terminating")
                        kill_process_tree(proc.pid, logger)
                        break
                # File grew at some point but has now stalled — stream likely ended
                elif last_size > 0 and elapsed > 60 and stall_duration > STALL_TIMEOUT:
                    logger.warning(
                        f"File hasn't grown in {stall_duration:.0f}s (last size: {human_size(last_size)}) "
                        f"— stream likely ended, terminating {tool_name}"
                    )
                    kill_process_tree(proc.pid, logger)
                    break
                else:
                    zero_byte_strikes = 0

                # Resolution-change split: the live feed's frame size changed
                # (e.g. a TikTok multi-guest battle starting/ending) — end this
                # segment now so the resolution change doesn't corrupt one file.
                if resolution_change_ref[0]:
                    split_requested = True
                    kill_process_tree(proc.pid, logger)
                    break

                # Max-file-size split: keep this capture running until
                # on_size_limit starts the next file and sees data (overlap,
                # no hole). Then stop this process. If the callback is missing
                # or fails, stop anyway so the file does not grow without bound.
                # Max-duration split (max_record_hours, 0 = off): same overlap
                # hand-off as the size limit below, so a 24/7 stream is cut into
                # parts of at most this length instead of running until 8 GB.
                over_size = max_file_size_bytes > 0 and size >= max_file_size_bytes
                over_time = max_record_hours > 0 and elapsed >= max_record_hours * 3600
                # Caught up with live: split now so the next part records a normal live .ts
                # (Clip Now, Screenshot and the Clip Editor need it).
                caught_up_split = from_start is not None and from_start.caught_up
                if (over_size or over_time) and from_start is not None and not from_start.caught_up:
                    if not split_deferred_logged:
                        logger.info("Split limit reached while catching up from the start - "
                                    "splitting once the capture reaches the live edge")
                        split_deferred_logged = True
                    over_size = over_time = False
                if over_size or over_time or caught_up_split:
                    if caught_up_split and not (over_size or over_time):
                        logger.info("From-start capture reached live - switching to a normal live "
                                    "recording (Clip Now works again)")
                    elif over_size:
                        logger.info(
                            f"File reached {human_size(size)} — splitting "
                            f"(limit: {max_file_size_gb:.1f} GB)"
                        )
                    else:
                        logger.info(
                            f"Segment reached {format_elapsed(elapsed)} — splitting "
                            f"(limit: {max_record_hours:g} h)"
                        )
                    split_requested = True
                    if on_size_limit is not None and not stop_event.is_set():
                        try:
                            if on_size_limit():
                                logger.info(
                                    "Overlap split: next segment is writing — "
                                    "closing this file"
                                )
                            else:
                                logger.warning(
                                    "Overlap split: next segment did not start "
                                    "in time — closing this file (short gap)"
                                )
                        except Exception as e:
                            logger.error(f"Overlap split failed: {e}", exc_info=True)
                    kill_process_tree(proc.pid, logger)
                    break

                progress_pct = min(100, (elapsed / (max_record_hours * 3600)) * 100) if max_record_hours > 0 else 50

                # Build detail string: use pre-populated stream_info, auto-detected
                # info from the stderr parser, or empty while waiting for detection.
                # A background remux of a previous size-split segment is appended
                # so the status row shows recording AND remux progress.
                detail = stream_info_ref[0] if stream_info_ref[0] else "starting"
                if from_start is not None:
                    detail = from_start.detail()
                if bg_remux_state:
                    detail = _with_remux_suffix(
                        detail, _snapshot_remux_state(bg_remux_state, remux_lock)
                    )

                new_status = {
                    "status": "Recording",
                    "detail": detail,
                    "size": human_size(size),
                    "size_bytes": int(size),
                    "time": format_elapsed(elapsed),
                    "progress": progress_pct,
                    "raw_file": status_file,
                }
                if from_start is not None:
                    new_status["from_start"] = True   # clip guard: see clip_unavailable_reason
                if new_status != last_status:
                    status_queue.put((channel_key, new_status))
                    last_status = new_status.copy()

            elif not file_appeared and elapsed > file_creation_timeout:
                # File was never created — yt-dlp is probably stuck
                logger.error(
                    f"Output file was never created after {file_creation_timeout}s — "
                    f"killing {tool_name} (PID {proc.pid})"
                )
                kill_process_tree(proc.pid, logger)
                break

            elif file_appeared:
                # The file we were writing is gone: the drive was unplugged or the share dropped.
                # The capture tool can hang on a dead volume, so end it; the worker then records
                # on into the fallback folder (or waits) instead of sitting here.
                if file_gone_since is None:
                    file_gone_since = time.monotonic()
                elif time.monotonic() - file_gone_since > 30:
                    logger.error(
                        f"The recording file vanished 30s ago ({os.path.basename(status_file)}) - the "
                        f"drive may have been unplugged. Stopping {tool_name} (PID {proc.pid})"
                    )
                    kill_process_tree(proc.pid, logger)
                    break

        except Exception as e:
            logger.warning(f"Error checking file size: {e}")

        time.sleep(5)

    # Stop the resolution-watch thread (scoped to this call) so it doesn't
    # keep polling this now-finished segment's file in the background.
    res_watch_stop_event.set()

    # Wait for stderr thread to finish reading
    stderr_thread.join(timeout=5)

    return last_status, split_requested


def _start_catchup_thread(from_start, ffmpeg_path, channel_key, interval=30.0):
    """Probe a from-start capture's media length every ``interval`` s until it is live."""
    def _run():
        stop = getattr(from_start, "stop_event", None)
        while not from_start.caught_up and not (stop is not None and stop.is_set()):
            from_start.sample(lambda path: _probe_duration(ffmpeg_path, path))
            if stop is not None:
                if stop.wait(interval):
                    break
            else:
                time.sleep(interval)
    t = threading.Thread(target=_run, daemon=True, name=f"catchup-{channel_key}")
    t.start()
    return t


def _probe_duration(ffmpeg_path, raw_file):
    """Return the elapsed length of *raw_file* in seconds, or None.

    An MPEG-TS is measured from its packet timestamps (first PTS to last PTS).
    That is the real length both when ffprobe's ``format.duration`` is already
    elapsed and when ffprobe reports the last PTS instead (Twitch, powdur:
    duration 12686, start 12621, file ~65 s). A backward jump in those
    timestamps returns None — the span is not the file's length, and a seek
    by it lands on the first time that clock appears.

    Anything else, or a ``.ts`` with no readable timestamps, falls through to
    ffprobe / ``ffmpeg -i``. That reported number is returned as-is. Comparing
    it to ``start_time`` and subtracting is wrong once a recording runs longer
    than its PCR start (Kick, start 2658 s, elapsed 10186 s, duration already
    elapsed): the cut landed ~85 min behind live.
    """
    elapsed, how = _ts_packet_elapsed(raw_file)
    if how == "pts":
        return elapsed
    if how == "reset":
        return None
    return _probe_container_duration(ffmpeg_path, raw_file)


def _probe_container_duration(ffmpeg_path, raw_file):
    """ffprobe / ffmpeg duration, unchanged. None if every strategy fails.

    Tries several strategies, because a live-growing file is a harder case
    than a finished one:

      1. format=duration — works for finished files and most growing ones.
      2. the video stream's own duration — MPEG-TS has no container-level
         duration field, so ffprobe derives one by seeking to the end.
         That reports N/A on some live captures, while the per-stream value
         still resolves.
      3. parsing "Duration:" out of `ffmpeg -i` stderr.

    Strategies 1 and 2 get an enlarged probesize/analyzeduration, since the
    defaults can bail out before finding timestamps on a portrait/low-bitrate
    stream.
    """
    ffprobe_path = ffprobe_from_ffmpeg(ffmpeg_path)

    _big = ["-probesize", "50M", "-analyzeduration", "20M"]
    try:
        fmt = _hidden_run(
            [ffprobe_path, "-v", "error", *_big,
             "-show_entries", "format=duration,start_time",
             "-of", "default=noprint_wrappers=1", raw_file],
            timeout=20,
        )
        for line in (fmt.stdout or "").splitlines():
            if "=" not in line:
                continue
            key, val = line.split("=", 1)
            if key.strip() != "duration":
                continue
            val = val.strip()
            if not val or val.upper() == "N/A":
                continue
            try:
                raw = float(val)
            except ValueError:
                continue
            if raw > 0:
                return raw
    except Exception:
        pass

    try:
        result = _hidden_run(
            [ffprobe_path, "-v", "error", *_big,
             "-select_streams", "v:0",
             "-show_entries", "stream=duration",
             "-of", "default=noprint_wrappers=1:nokey=1", raw_file],
            timeout=20,
        )
        for val in (result.stdout or "").split():
            val = val.strip()
            if val and val != "N/A":
                try:
                    d = float(val)
                except ValueError:
                    continue
                if d > 0:
                    return d
    except Exception:
        pass

    # Fallback: parse "Duration: HH:MM:SS.ss" from ffmpeg -i stderr
    try:
        result = _hidden_run(
            [ffmpeg_path, "-i", raw_file, "-hide_banner"],
            timeout=20,
        )
        import re as _re
        m = _re.search(r"Duration:\s*(\d+):(\d{2}):(\d{2})\.(\d+)", result.stderr)
        if m:
            h, mn, s, cs = int(m.group(1)), int(m.group(2)), int(m.group(3)), int(m.group(4))
            total = h * 3600 + mn * 60 + s + cs / 100
            if total > 0:
                return total
    except Exception:
        pass
    return None


# Sentinel returncode from _run_remux_cmd when the caller's cancel_event fired
# and the ffmpeg process was killed.  Real ffmpeg exit codes are never negative
# on Windows (they are unsigned) and -1 is already the timeout sentinel.
REMUX_CANCELLED = -2

MIN_MP4_BYTES = 5 * 1024**2       # a smaller remux output is junk ("output too small")
DURATION_SLACK_SECONDS = 5.0      # an output may be this much (or DURATION_SLACK_FRACTION) shorter
DURATION_SLACK_FRACTION = 0.02    # than its source and still count as complete
SIZE_PLAUSIBLE_RATIO = 0.9        # a copy-remux is about the size of its source


def _lower_priority_popen_kwargs():
    """Popen kwargs that start a child at below-normal CPU priority.

    Used for background remuxes (startup leftovers) so a multi-GB remux does
    not starve live recordings.  Windows: BELOW_NORMAL_PRIORITY_CLASS plus
    CREATE_NO_WINDOW (a priority class on its own gives ffmpeg a console
    window); POSIX: ``nice(10)``.
    """
    if _nowindow.is_windows():
        return no_window_kwargs(getattr(subprocess, "BELOW_NORMAL_PRIORITY_CLASS", 0x00004000))

    def _nice():
        try:
            os.nice(10)
        except OSError:
            pass
    return {"preexec_fn": _nice}


def _run_remux_cmd(ffmpeg_cmd, ffmpeg_path, raw_file, mp4_file, logger, timeout,
                   file_size, label="Remux", progress_cb=None,
                   low_priority=False, cancel_event=None, source_duration=None):
    """Run a single ffmpeg remux command, streaming progress to the logger.

    ffmpeg is invoked with ``-progress pipe:1 -stats_period 5`` so it writes
    structured key=value progress lines to stdout every 5 seconds.  Errors
    still go to stderr.  A reader thread collects both streams; the main thread
    waits for the process to finish (or timeout).

    Progress log lines are emitted:
      • Every 10 percentage-points of completion (10 %, 20 %, … 90 %)
      • OR at least every 60 seconds if the file is very large and slow

    ``low_priority`` starts ffmpeg at below-normal CPU priority.  If
    ``cancel_event`` (a ``threading.Event``) becomes set, ffmpeg is killed at
    the next progress line (<= ~5 s) and ``REMUX_CANCELLED`` is returned.

    Returns ``(returncode, stderr_text)``.
    """
    # Probe source duration so we can compute % complete from out_time_ms.
    total_secs = _probe_duration(ffmpeg_path, raw_file) if source_duration is None else source_duration

    # Inject progress reporting into the command.  Insert before the output
    # path (last positional argument, just before "-y").
    progress_flags = ["-progress", "pipe:1", "-stats_period", "5"]
    # Replace "-loglevel error" with just error-level logging (keep stderr clean)
    cmd = list(ffmpeg_cmd)
    # Insert progress flags right before the output file ("-y" is last; output
    # file is second-to-last)
    insert_pos = len(cmd) - 2  # before <output> -y
    cmd = cmd[:insert_pos] + progress_flags + cmd[insert_pos:]

    stdout_lines = []
    stderr_lines = []

    popen_kwargs = _lower_priority_popen_kwargs() if low_priority else no_window_kwargs()
    proc = subprocess.Popen(
        cmd,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        encoding="utf-8",
        errors="replace",
        **popen_kwargs,
    )

    def _read_stream(stream, buf):
        for line in stream:
            buf.append(line.rstrip())
        stream.close()

    t_err = threading.Thread(target=_read_stream, args=(proc.stderr, stderr_lines), daemon=True)
    t_err.start()

    # ── Progress state ────────────────────────────────────────────────────
    remux_start   = time.monotonic()
    last_log_time = remux_start
    last_log_pct  = -10        # force a log at 0 % on first update
    current_block = {}         # accumulates key=value pairs for one progress block
    LOG_PCT_STEP  = 10         # log every N percentage points
    LOG_TIME_GAP  = 60         # log at least every N seconds (large/slow files)

    def _maybe_log_progress():
        nonlocal last_log_time, last_log_pct

        out_time_us = current_block.get("out_time_us") or current_block.get("out_time_ms")
        if out_time_us is None:
            return
        try:
            elapsed_media_us = int(out_time_us)
        except ValueError:
            return

        now = time.monotonic()
        wall_elapsed = now - remux_start

        # Percentage complete (requires known duration)
        pct = None
        if total_secs and total_secs > 0:
            pct = min(100.0, (elapsed_media_us / 1_000_000) / total_secs * 100)

        if progress_cb is not None and pct is not None:
            try:
                progress_cb(pct)
            except Exception:
                pass

        # Decide whether to emit a log line
        pct_trigger  = (pct is not None) and (pct - last_log_pct >= LOG_PCT_STEP)
        time_trigger = (now - last_log_time) >= LOG_TIME_GAP

        if not (pct_trigger or time_trigger):
            return

        # Build the progress message
        speed_str = current_block.get("speed", "").strip()

        if pct is not None:
            bar = text_progress_bar(pct, width=10)
            # ETA from wall time + pct
            if pct > 1:
                total_est = wall_elapsed / (pct / 100)
                eta_secs  = max(0, total_est - wall_elapsed)
                eta_str   = f"ETA {format_elapsed(eta_secs)}"
            else:
                eta_str = "ETA calculating…"
            msg = f"{label}: {bar}  speed={speed_str}  {eta_str}"
        else:
            # No duration info — show elapsed wall time and speed only
            media_secs = elapsed_media_us / 1_000_000
            msg = (f"{label}: processed {format_elapsed(media_secs)} of stream  "
                   f"speed={speed_str}  wall={format_elapsed(wall_elapsed)}")

        logger.info(msg)
        last_log_time = now
        if pct is not None:
            last_log_pct = pct

    # ── Watchdog ─────────────────────────────────────────────────────────
    # The stdout loop below blocks until ffmpeg closes its output, so a hung ffmpeg (a stalled
    # network share, a locked file) would never reach the ``wait(timeout)`` after it, and a
    # cancel would never be seen.  The watchdog kills ffmpeg when it prints no progress for
    # ``timeout`` seconds (progress arrives every 5 s while it works, however long the file is)
    # or when ``cancel_event`` is set.
    watch = {"last": time.monotonic(), "stalled": False, "cancelled": False}
    watch_done = threading.Event()

    def _watchdog():
        while not watch_done.wait(0.5):
            if cancel_event is not None and cancel_event.is_set():
                watch["cancelled"] = True
            elif time.monotonic() - watch["last"] > timeout:
                watch["stalled"] = True
            else:
                continue
            try:
                if HAS_PSUTIL and getattr(proc, "pid", None):
                    kill_process_tree(proc.pid)   # also the children of a wrapper script
                proc.kill()
            except Exception:
                pass
            return

    threading.Thread(target=_watchdog, daemon=True, name="remux-watchdog").start()

    # ── Read stdout (ffmpeg progress blocks) ─────────────────────────────
    for line in proc.stdout:
        watch["last"] = time.monotonic()
        if cancel_event is not None and cancel_event.is_set():
            watch_done.set()
            try:
                proc.kill()
            except Exception:
                pass
            try:
                proc.stdout.close()
            except Exception:
                pass
            proc.wait()
            t_err.join(timeout=5)
            return REMUX_CANCELLED, "\n".join(stderr_lines)
        line = line.rstrip()
        stdout_lines.append(line)
        if "=" in line:
            key, _, val = line.partition("=")
            current_block[key.strip()] = val.strip()
            if key.strip() == "progress":
                # "progress=continue" or "progress=end" marks end of a block
                _maybe_log_progress()
                if val.strip() == "end":
                    current_block = {}
                else:
                    current_block = {}
    proc.stdout.close()
    watch_done.set()
    if watch["cancelled"] or watch["stalled"]:
        proc.wait()
        t_err.join(timeout=5)
        if watch["cancelled"]:
            return REMUX_CANCELLED, "\n".join(stderr_lines)
        logger.error(f"{label}: ffmpeg gave no progress for {timeout}s - killed")
        return -1, "\n".join(stderr_lines)

    # Wait for process with timeout
    try:
        proc.wait(timeout=timeout)
    except subprocess.TimeoutExpired:
        proc.kill()
        proc.wait()
        t_err.join(timeout=5)
        return -1, "\n".join(stderr_lines)

    t_err.join(timeout=5)
    return proc.returncode, "\n".join(stderr_lines)


def _remove_quietly(path):
    try:
        os.remove(path)
    except OSError:
        pass


def verify_media_output(sources, out_file, ffmpeg_path, logger, min_bytes=None, source_duration=None):
    """Is ``out_file`` a complete copy of ``sources`` (a list of files, played one after another)?

    Returns ``(ok, reason)``.  Nothing may be deleted or replaced because of an output that
    did not pass this:

    * it exists and has at least ``min_bytes``;
    * ffprobe/ffmpeg can read a duration from it (an interrupted +faststart MP4 has no moov atom);
    * that duration is within max(5 s, 2 %) of the sources' total (shorter means truncated).
      A source duration is unreliable on live captures (PTS jumps, ad splices), so a short
      duration with an output at least ``SIZE_PLAUSIBLE_RATIO`` of the source size is accepted
      with a warning; if the source duration cannot be read the same size rule decides.
    """
    min_bytes = MIN_MP4_BYTES if min_bytes is None else min_bytes
    try:
        size = os.path.getsize(out_file)
    except OSError:
        return False, "output missing"
    if size < min_bytes:
        return False, "output too small"
    out_secs = _probe_duration(ffmpeg_path, out_file)
    if not out_secs:
        return False, "output unreadable (no duration)"
    if source_duration is not None:
        src_secs = source_duration or None
    else:
        src_secs = 0.0
        for src in sources:
            d = _probe_duration(ffmpeg_path, src)
            if not d:
                src_secs = None
                break
            src_secs += d
    if src_secs:
        slack = max(DURATION_SLACK_SECONDS, DURATION_SLACK_FRACTION * src_secs)
        if out_secs >= src_secs - slack:
            return True, None
        what = f"{format_elapsed(out_secs)} of {format_elapsed(src_secs)}"
    else:
        what = "source length unknown"
    src_size = sum(os.path.getsize(s) for s in sources if os.path.exists(s))
    if src_size and size < SIZE_PLAUSIBLE_RATIO * src_size:
        return False, f"output truncated ({what}; {human_size(size)} of {human_size(src_size)})"
    logger.warning(f"Output length differs from the source ({what}) but its size matches "
                   f"({human_size(size)} of {human_size(src_size)}); accepted")
    return True, None


def verify_remux_output(raw_file, out_file, ffmpeg_path, logger, min_bytes=None, source_duration=None):
    """``verify_media_output`` for one raw recording."""
    return verify_media_output([raw_file], out_file, ffmpeg_path, logger, min_bytes, source_duration=source_duration)


def _publish_remux(part_file, mp4_file, logger):
    """Atomically move a verified ``.mp4.part`` onto its final name (retries a brief AV/lock hold)."""
    for attempt, wait in enumerate((0.5, 1, 2, 4, None)):
        try:
            os.replace(part_file, mp4_file)
            return
        except PermissionError as e:
            if wait is None:
                raise
            logger.warning(f"Could not publish {os.path.basename(mp4_file)} ({e}); retrying in {wait}s")
            time.sleep(wait)


# Global cap on concurrent background remuxes so multiple 8 GB +faststart
# remuxes cannot saturate disk I/O while live streams are being captured.
MAX_CONCURRENT_REMUXES = 2
_LOCAL_REMUX_SEM = threading.BoundedSemaphore(MAX_CONCURRENT_REMUXES)


class _RemuxSlot:
    """Acquire a remux concurrency slot while honouring ``cancel_event``."""

    def __init__(self, sem, cancel_event=None):
        self._sem = sem
        self._cancel = cancel_event
        self.acquired = False

    def __enter__(self):
        if self._sem is None:
            return True
        while True:
            if self._cancel is not None and self._cancel.is_set():
                return False
            try:
                if self._sem.acquire(timeout=0.5):
                    self.acquired = True
                    return True
            except TypeError:
                # Some custom/mock semaphores only accept blocking bool.
                self._sem.acquire()
                self.acquired = True
                return True
            except Exception:
                # Manager shut down or proxy broken — don't fail the remux.
                return True

    def __exit__(self, *exc):
        if self.acquired and self._sem is not None:
            try:
                self._sem.release()
            except Exception:
                pass
            self.acquired = False


def remux_to_mp4(raw_file, mp4_file, ffmpeg_path, logger, timeout=600,
                 progress_cb=None, low_priority=False, cancel_event=None,
                 remux_sem=None):
    """Remux recorded .ts file to MP4 format.

    The output is written to ``<mp4>.part``, checked (``verify_remux_output``: size, a readable
    duration, no shorter than the source) and only then renamed onto ``mp4_file``, so ``mp4_file``
    is either absent/untouched or a complete recording, never half of one, and an existing MP4 is
    not overwritten by a failed attempt.  ``raw_file`` is never modified.  Every failure removes the
    ``.part``.

    ``low_priority`` / ``cancel_event`` are for background remuxes: ffmpeg runs
    at below-normal priority, and setting ``cancel_event`` aborts the remux
    (returns ``(False, 0, "cancelled")``, raw file untouched).
    """
    part_file = storage.remux_part_path(mp4_file)
    _remove_quietly(part_file)   # left by a crash of an earlier attempt

    # Probe for timed_id3 codec (common in Twitch streams)
    has_timed_id3 = False
    try:
        probe = subprocess.run(
            [ffmpeg_path, "-i", raw_file, "-hide_banner"],
            capture_output=True, text=True, encoding="utf-8", errors="replace", timeout=10,
            **no_window_kwargs()
        )
        if "timed_id3" in probe.stderr.lower():
            has_timed_id3 = True
            logger.info("Detected timed_id3 codec — will exclude from output")
    except Exception:
        pass

    if has_timed_id3:
        ffmpeg_cmd = [
            ffmpeg_path, "-i", raw_file,
            "-map", "0:v?", "-map", "0:a?",
            "-c", "copy", "-movflags", "+faststart",
            "-loglevel", "error", "-f", "mp4", part_file, "-y",
        ]
    else:
        ffmpeg_cmd = [
            ffmpeg_path, "-i", raw_file,
            "-c", "copy", "-map", "0",
            "-movflags", "+faststart",
            "-loglevel", "error", "-f", "mp4", part_file, "-y",
        ]

    file_size = os.path.getsize(raw_file) if os.path.exists(raw_file) else 0
    src_secs = _probe_duration(ffmpeg_path, raw_file)
    logger.info("Starting remux...")

    def _accept(label):
        """Verify and publish the ``.part``. Returns ``(result_tuple_or_None)``."""
        ok, reason = verify_remux_output(raw_file, part_file, ffmpeg_path, logger, source_duration=src_secs)
        if not ok:
            size = os.path.getsize(part_file) if os.path.exists(part_file) else 0
            logger.error(f"{label} output rejected ({reason}); the raw file {os.path.basename(raw_file)} is kept")
            _remove_quietly(part_file)
            return False, size, reason
        _publish_remux(part_file, mp4_file, logger)
        mp4_size = os.path.getsize(mp4_file)
        logger.info(f"{label} successful: {human_size(mp4_size)}")
        return True, mp4_size, None

    slot_sem = remux_sem if remux_sem is not None else (_LOCAL_REMUX_SEM if low_priority else None)
    with _RemuxSlot(slot_sem, cancel_event) as got_slot:
        if not got_slot:
            logger.warning("Remux cancelled while waiting for remux slot")
            _remove_quietly(part_file)
            return False, 0, "cancelled"
        return _remux_to_mp4_body(
            raw_file, mp4_file, part_file, ffmpeg_cmd, ffmpeg_path, logger,
            timeout, file_size, src_secs, has_timed_id3, progress_cb, low_priority,
            cancel_event, _accept,
        )


def _remux_to_mp4_body(raw_file, mp4_file, part_file, ffmpeg_cmd, ffmpeg_path, logger,
                       timeout, file_size, src_secs, has_timed_id3, progress_cb,
                       low_priority, cancel_event, _accept):
    try:
        returncode, stderr_text = _run_remux_cmd(
            ffmpeg_cmd, ffmpeg_path, raw_file, part_file,
            logger, timeout, file_size, label="Remux",
            progress_cb=progress_cb,
            low_priority=low_priority, cancel_event=cancel_event,
            source_duration=src_secs,
        )

        if returncode == REMUX_CANCELLED:
            logger.warning("Remux cancelled")
            _remove_quietly(part_file)
            return False, 0, "cancelled"

        if returncode == -1:
            logger.error("Remux timed out")
            _remove_quietly(part_file)
            return False, 0, "timeout"

        if returncode == 0 and os.path.exists(part_file):
            result = _accept("Remux")
            if result[0] or result[2] == "output too small":
                return result
            failure, signed_code = result[2], 0      # exit 0 but a bad output: the fallback may do better
        else:
            import ctypes
            signed_code = ctypes.c_int32(returncode).value
            failure = f"code {signed_code}"
            logger.error(f"Remux failed — returncode: {returncode} (signed: {signed_code})")
            if stderr_text:
                logger.error(f"FFmpeg stderr: {stderr_text}")
            _remove_quietly(part_file)

        # Fallback: strip metadata streams
        if signed_code == -22 or has_timed_id3 is False:
            logger.warning("Attempting fallback remux without metadata streams")
            fallback_cmd = [
                ffmpeg_path, "-i", raw_file,
                "-map", "0:v?", "-map", "0:a?",
                "-c", "copy", "-movflags", "+faststart",
                "-loglevel", "error", "-f", "mp4", part_file, "-y",
            ]
            try:
                fb_code, fb_stderr = _run_remux_cmd(
                    fallback_cmd, ffmpeg_path, raw_file, part_file,
                    logger, timeout, file_size, label="Fallback remux",
                    progress_cb=progress_cb,
                    low_priority=low_priority, cancel_event=cancel_event,
                    source_duration=src_secs,
                )
                if fb_code == REMUX_CANCELLED:
                    logger.warning("Remux cancelled")
                    _remove_quietly(part_file)
                    return False, 0, "cancelled"
                if fb_code == 0 and os.path.exists(part_file):
                    result = _accept("Fallback remux")
                    if result[0]:
                        return result
                    failure = result[2]
                else:
                    logger.error(f"Fallback remux also failed: {fb_code}")
                    if fb_stderr:
                        logger.error(f"Fallback stderr: {fb_stderr}")
            except Exception as e:
                logger.error(f"Fallback remux error: {e}")
        _remove_quietly(part_file)
        return False, 0, failure

    except FileNotFoundError:
        logger.error("ffmpeg not found in PATH")
        _remove_quietly(part_file)
        return False, 0, "ffmpeg not found"
    except Exception as e:
        logger.error(f"Remux error: {e}")
        _remove_quietly(part_file)
        return False, 0, str(e)



def save_metadata(mp4_file, username, platform, start_time_str, duration_seconds, title=None):
    """Save a JSON metadata sidecar alongside the MP4 file."""
    meta_file = mp4_file.rsplit('.', 1)[0] + '.meta.json'
    metadata = {
        'version': __version__,
        'channel': username,
        'platform': platform,
        'recording_started': start_time_str,
        'duration_seconds': round(duration_seconds, 1),
        'duration_human': format_elapsed(duration_seconds),
        'stream_title': title,
        'file': os.path.basename(mp4_file),
        'recorded_at': datetime.datetime.now().isoformat(),
    }
    try:
        with open(meta_file, 'w', encoding='utf-8') as f:
            json.dump(metadata, f, indent=2, ensure_ascii=False)
    except Exception as e:
        logging.warning(f"Failed to save metadata: {e}")


def process_finished_raw(raw_file, mp4_file, pending_dir, ffmpeg_path, logger,
                         timeout, username, platform, start_wall, elapsed,
                         stream_title, progress_cb=None, low_priority=False,
                         remux_sem=None):
    """Remux (or move) a finished raw recording into processed/.

    Shared by the worker's synchronous stream-end path and the background
    thread used after a size/resolution split. Does not update status_queue
    — the caller decides whether the channel is still recording.

    Returns ``(success, mp4_size, error)``.
    """
    already_mp4 = raw_file.endswith(".mp4")
    if already_mp4:
        logger.info("Raw file is already MP4 — skipping remux, moving directly to processed")
        try:
            shutil.move(raw_file, mp4_file)
            mp4_size = os.path.getsize(mp4_file)
            logger.info(f"Moved to processed: {os.path.basename(mp4_file)} ({human_size(mp4_size)})")
        except Exception as _mv_err:
            logger.error(f"Failed to move MP4 to processed: {_mv_err}")
            return False, 0, str(_mv_err)
        actual_dur = _probe_duration(ffmpeg_path, mp4_file)
        meta_dur = actual_dur if (actual_dur is not None and actual_dur > 0) else elapsed
        save_metadata(
            mp4_file, username, platform,
            start_wall.isoformat(), meta_dur, stream_title,
        )
        _log_audio_track(mp4_file, ffmpeg_path, platform, logger)
        return True, mp4_size, None

    success, mp4_size, error = remux_to_mp4(
        raw_file, mp4_file, ffmpeg_path, logger, timeout,
        progress_cb=progress_cb, low_priority=low_priority,
        remux_sem=remux_sem,
    )
    if not success:
        return False, mp4_size, error

    actual_dur = _probe_duration(ffmpeg_path, mp4_file)
    meta_dur = actual_dur if (actual_dur is not None and actual_dur > 0) else elapsed
    save_metadata(
        mp4_file, username, platform,
        start_wall.isoformat(), meta_dur, stream_title,
    )
    _log_audio_track(mp4_file, ffmpeg_path, platform, logger)

    pending_path = os.path.join(pending_dir, os.path.basename(raw_file))
    max_retries = 6
    _move_wait = [5, 10, 10, 15, 15, 15]
    for attempt in range(max_retries):
        try:
            shutil.move(raw_file, pending_path)
            logger.info(f"Moved raw to: {pending_path}")
            break
        except PermissionError as e:
            if attempt < max_retries - 1:
                wait = _move_wait[attempt]
                logger.warning(
                    f"File locked, retrying in {wait}s… (attempt {attempt + 1}/{max_retries})"
                )
                time.sleep(wait)
            else:
                logger.error(f"Move failed after {max_retries} attempts: {e}")
                logger.info(f"File will be cleaned up on next run: {raw_file}")
        except Exception as e:
            logger.error(f"Move failed: {e}")
            break

    return True, mp4_size, None


def _log_audio_track(mp4_file, ffmpeg_path, platform, logger):
    """Warn if the remuxed MP4 has no audio (Fishtank video-only HLS)."""
    try:
        probe_cmd = [
            ffprobe_from_ffmpeg(ffmpeg_path),
            "-v", "quiet",
            "-print_format", "json",
            "-show_streams",
            "-select_streams", "a",
            mp4_file,
        ]
        probe_result = subprocess.run(
            probe_cmd, capture_output=True, text=True, encoding="utf-8", errors="replace", timeout=30,
            **no_window_kwargs()
        )
        if probe_result.returncode == 0:
            probe_data = json.loads(probe_result.stdout or "{}")
            audio_streams = probe_data.get("streams", [])
            if not audio_streams:
                logger.warning(
                    f"⚠ NO AUDIO TRACK in {os.path.basename(mp4_file)} — "
                    f"stream delivered video-only segments (silent recording)"
                )
            else:
                codec = audio_streams[0].get("codec_name", "?")
                channels = audio_streams[0].get("channels", "?")
                if platform == "fishtank":
                    logger.info(f"Audio OK: {codec}, {channels}ch")
    except Exception as _probe_err:
        logger.debug(f"Audio check skipped: {_probe_err}")


def _finished_recordings(parts, final=None):
    """Files that are actually finished: the stitch when it exists, else each part still on disk."""
    if final and os.path.isfile(final):
        return [final]
    out = []
    for part in parts or []:
        path = part.get("mp4") if isinstance(part, dict) else None
        if path and os.path.isfile(path):
            out.append(path)
    return out


def _parse_fps_ratio(raw):
    """Parse an ffprobe frame-rate string like '60/1' or '30000/1001' into a float, or None."""
    if not raw or not isinstance(raw, str) or raw in ("0/0", "0", "N/A"):
        return None
    try:
        if "/" in raw:
            num, den = raw.split("/", 1)
            n, d = float(num), float(den)
            if d <= 0:
                return None
            val = n / d
        else:
            val = float(raw)
        return val if 1.0 <= val <= 240.0 else None
    except (ValueError, ZeroDivisionError):
        return None


def _probe_stream_signature(ffmpeg_path, media_path):
    """Return video/audio stream parameters for lossless concat compatibility, or None."""
    try:
        probe_cmd = [
            ffprobe_from_ffmpeg(ffmpeg_path),
            "-v", "quiet",
            "-print_format", "json",
            "-show_streams",
            media_path,
        ]
        res = subprocess.run(
            probe_cmd, capture_output=True, text=True, encoding="utf-8", errors="replace",
            timeout=15, **no_window_kwargs(),
        )
        if res.returncode != 0 or not res.stdout:
            return None
        data = json.loads(res.stdout)
        streams = data.get("streams") or []
        if not streams:
            return None
        v = next((s for s in streams if s.get("codec_type") == "video"), None)
        a = next((s for s in streams if s.get("codec_type") == "audio"), None)
        if v is None and a is None and streams:
            # Minimal probe stubs (e.g. FakeFfmpeg) omit codec_type.
            v = streams[0]
        sig = {}
        if v is not None:
            codec = (v.get("codec_name") or "").strip().lower()
            if codec:
                sig["v_codec"] = codec
            for key in ("width", "height"):
                val = v.get(key)
                if isinstance(val, int) and val > 0:
                    sig[key] = val
            profile = (v.get("profile") or "").strip().lower()
            if profile and profile != "unknown":
                sig["profile"] = profile
            pix = (v.get("pix_fmt") or "").strip().lower()
            if pix:
                sig["pix_fmt"] = pix
            fps = _parse_fps_ratio(v.get("avg_frame_rate")) or _parse_fps_ratio(v.get("r_frame_rate"))
            if fps is not None:
                sig["fps"] = fps
        if a is not None:
            acodec = (a.get("codec_name") or "").strip().lower()
            if acodec:
                sig["a_codec"] = acodec
            srate = str(a.get("sample_rate") or "").strip()
            if srate and srate != "0":
                sig["a_rate"] = srate
            ach = a.get("channels")
            if isinstance(ach, int) and ach > 0:
                sig["a_channels"] = ach
        return sig or None
    except Exception:
        return None


def _signatures_compatible(sig_a, sig_b):
    """Return ``(compatible, reason)`` for stream-copy MP4 concatenation.

    Missing fields degrade gracefully (compatible) so partial probes or test
    stubs never block stitching; mismatches between two known values refuse
    lossless concat before ffmpeg produces a corrupted single-stsd MP4.
    """
    if not sig_a or not sig_b:
        return True, None
    if ("width" in sig_a and "width" in sig_b and "height" in sig_a and "height" in sig_b
            and (sig_a["width"] != sig_b["width"] or sig_a["height"] != sig_b["height"])):
        return False, (
            f"resolution changed ({sig_a['width']}x{sig_a['height']} -> "
            f"{sig_b['width']}x{sig_b['height']})"
        )
    for key, label in (
        ("v_codec", "video codec"),
        ("width", "video width"),
        ("height", "video height"),
        ("profile", "video profile"),
        ("pix_fmt", "pixel format"),
        ("a_codec", "audio codec"),
        ("a_rate", "audio sample rate"),
        ("a_channels", "audio channels"),
    ):
        if key in sig_a and key in sig_b and sig_a[key] != sig_b[key]:
            return False, f"{label} changed ({sig_a[key]} -> {sig_b[key]})"
    if "fps" in sig_a and "fps" in sig_b:
        lo, hi = min(sig_a["fps"], sig_b["fps"]), max(sig_a["fps"], sig_b["fps"])
        if lo > 0 and (hi / lo) > 1.2:
            return False, f"frame rate changed ({sig_a['fps']:.1f}fps -> {sig_b['fps']:.1f}fps)"
    return True, None


def _partition_stitch_groups(parts, sigs, max_bytes, logger):
    """Split ``parts`` into contiguous sub-runs safe to stream-copy concat."""
    runs = []
    cur_run = []
    cur_sig = None
    cur_bytes = 0
    for part, sig in zip(parts, sigs):
        try:
            sz = os.path.getsize(part["mp4"]) if os.path.exists(part["mp4"]) else 0
        except OSError:
            sz = 0
        if not cur_run:
            cur_run = [part]
            cur_sig = sig
            cur_bytes = sz
            continue
        compat, why = _signatures_compatible(cur_sig, sig)
        if not compat:
            logger.warning(
                f"Skipping stitch between {os.path.basename(cur_run[-1]['mp4'])} and "
                f"{os.path.basename(part['mp4'])} ({why}) — keeping separate playable files"
            )
            runs.append(cur_run)
            cur_run = [part]
            cur_sig = sig
            cur_bytes = sz
            continue
        if max_bytes > 0 and (cur_bytes + sz) > max_bytes:
            logger.info(
                f"Keeping {os.path.basename(part['mp4'])} separate from "
                f"{os.path.basename(cur_run[0]['mp4'])} — combined size "
                f"({human_size(cur_bytes + sz)}) would exceed max_file_size_gb "
                f"({human_size(max_bytes)})"
            )
            runs.append(cur_run)
            cur_run = [part]
            cur_sig = sig
            cur_bytes = sz
            continue
        cur_run.append(part)
        cur_bytes += sz
    if cur_run:
        runs.append(cur_run)
    return runs


def _stitch_one_run(run, run_base_name, processed_path, pending_dir,
                    ffmpeg_path, ffmpeg_timeout, username, platform, logger,
                    remux_sem=None):
    """Concatenate a single verified-compatible run of 2+ segments."""
    logger.info(f"Stitching {len(run)} reconnect segments into {run_base_name}.mp4...")

    final_file = os.path.join(processed_path, f"{run_base_name}.mp4")
    merge_tmp = os.path.join(processed_path, f"{run_base_name}.merging.mp4")
    list_file = os.path.join(processed_path, f"{run_base_name}.concat_list.txt")

    total_bytes = sum(
        os.path.getsize(p['mp4']) for p in run if os.path.exists(p['mp4'])
    )
    scaled_timeout = max(ffmpeg_timeout, int(total_bytes / (1024 ** 3) * 60) + 120)
    if scaled_timeout > ffmpeg_timeout:
        logger.info(
            f"Large stitch ({human_size(total_bytes)}) — concat timeout scaled to {scaled_timeout}s"
        )

    try:
        with open(list_file, 'w', encoding='utf-8') as f:
            for part in run:
                # ffmpeg's concat demuxer needs embedded single quotes escaped
                safe_path = part['mp4'].replace("'", r"'\''")
                f.write(f"file '{safe_path}'\n")

        concat_cmd = [
            ffmpeg_path, "-y", "-f", "concat", "-safe", "0",
            "-i", list_file, "-c", "copy", merge_tmp,
        ]
        with _RemuxSlot(remux_sem):
            result = subprocess.run(
                concat_cmd, capture_output=True, text=True, encoding="utf-8", errors="replace",
                timeout=scaled_timeout, **no_window_kwargs(),
            )

        verified, why = (False, "no output")
        if result.returncode == 0 and os.path.exists(merge_tmp) and os.path.getsize(merge_tmp) > 0:
            verified, why = verify_media_output(
                [p['mp4'] for p in run], merge_tmp, ffmpeg_path, logger, min_bytes=1)
        if not verified:
            if result.returncode == 0:
                logger.error(f"Stitched output rejected ({why})")
            logger.error(
                f"Segment stitching failed (ffmpeg exit {result.returncode}) — "
                f"leaving {len(run)} segments as separate files. "
                f"stderr: {(result.stderr or '')[-500:]}"
            )
            if os.path.exists(merge_tmp):
                try:
                    os.remove(merge_tmp)
                except Exception:
                    pass
            return _finished_recordings(run)

        # Move the now-superseded individual parts (mp4 + metadata sidecar)
        # out of the way into PendingDeletion — same treatment as raw .ts
        # files — instead of hard-deleting them, in case the stitch needs
        # to be redone or inspected.
        for part in run:
            for src in (part['mp4'], part.get('meta')):
                if src and os.path.exists(src):
                    try:
                        dest = os.path.join(pending_dir, os.path.basename(src))
                        shutil.move(src, dest)
                    except Exception as e:
                        logger.warning(
                            f"Could not move stitched part {os.path.basename(src)} "
                            f"to PendingDeletion: {e}"
                        )

        shutil.move(merge_tmp, final_file)

        probed_dur = _probe_duration(ffmpeg_path, final_file)
        total_elapsed = probed_dur if (probed_dur is not None and probed_dur > 0) else sum(p['elapsed'] for p in run)
        merged_size = os.path.getsize(final_file)
        logger.info(
            f"Stitched recording complete: {os.path.basename(final_file)} "
            f"({human_size(merged_size)}, {format_elapsed(total_elapsed)} total "
            f"across {len(run)} segments)"
        )

        save_metadata(
            final_file, username, platform,
            run[0]['start_wall'].isoformat(),
            total_elapsed,
            run[0].get('title'),
        )
        return _finished_recordings(run, final_file)

    except subprocess.TimeoutExpired:
        logger.error(f"Segment stitching timed out after {scaled_timeout}s — leaving {len(run)} segments as separate files")
        if os.path.exists(merge_tmp):
            try:
                os.remove(merge_tmp)
            except Exception:
                pass
        return _finished_recordings(run)
    except Exception as e:
        logger.error(f"Segment stitching failed: {e} — leaving {len(run)} segments as separate files")
        return _finished_recordings(run)
    finally:
        if os.path.exists(list_file):
            try:
                os.remove(list_file)
            except Exception:
                pass


def finalize_recording_group(parts, group_base_name, processed_path, pending_dir,
                              ffmpeg_path, ffmpeg_timeout, username, platform, logger,
                              max_file_size_gb=0.0, remux_sem=None):
    """Stitch a reconnect-continuity group into continuous final MP4(s).

    Checks stream compatibility (codec, resolution, profile, pixel format, frame
    rate, audio parameters) and ``max_file_size_gb`` before running ``-c copy``
    concatenation so incompatible reconnect segments stay as separate playable
    files instead of producing corrupted single-stsd MP4s.
    """
    if not parts:
        return []
    if len(parts) == 1:
        return _finished_recordings(parts)

    sigs = [_probe_stream_signature(ffmpeg_path, p['mp4']) for p in parts]
    max_bytes = int(float(max_file_size_gb) * (1024 ** 3)) if max_file_size_gb and float(max_file_size_gb) > 0 else 0
    runs = _partition_stitch_groups(parts, sigs, max_bytes, logger)

    ready = []
    for idx, run in enumerate(runs):
        if len(run) == 1:
            ready.extend(_finished_recordings(run))
            continue
        if idx == 0 and group_base_name:
            run_base = group_base_name
        else:
            run_base = os.path.splitext(os.path.basename(run[0]['mp4']))[0]
        ready.extend(_stitch_one_run(
            run, run_base, processed_path, pending_dir,
            ffmpeg_path, ffmpeg_timeout, username, platform, logger,
            remux_sem=remux_sem,
        ))
    return ready


def _check_kick_live(username, logger, stream_check_timeout, cookies_file):
    """Lightweight Kick live check: curl_cffi HTTP API first, streamlink fallback.

    Avoids spawning dozens of heavy ``streamlink --json`` subprocesses during the
    reconnect grace period after a Kick stream ends.
    """
    if _deps.HAS_CURL_CFFI:
        try:
            from msr.presence import fetch_kick_channel
            data = fetch_kick_channel(username, timeout=min(stream_check_timeout, 15))
            if isinstance(data, dict):
                ls = data.get("livestream")
                if isinstance(ls, dict) and ls.get("is_live", True):
                    title = ls.get("session_title") or ""
                    return True, title, None
                return False, None, None
        except Exception as e:
            logger.debug(f"Kick HTTP live check failed, falling back to streamlink: {e}")
    kick_timeout = max(stream_check_timeout, 45)
    return check_stream_kick_api(username, logger, kick_timeout, cookies_file)


# ────────────────────────────────────────────────
#          Recording Worker
# ────────────────────────────────────────────────

def _reap_capture(proc, logger):
    """Kill a capture process (and its children) that is still running.

    Used on the worker's error paths: without it an exception between spawn and
    the normal kill left yt-dlp/streamlink running while the worker slept and
    then spawned a second capture for the same stream.
    """
    if proc is None or proc.poll() is not None:
        return
    logger.warning("Stopping a capture process left running by an error")
    kill_process_tree(proc.pid, logger)
    try:
        proc.wait(timeout=10)
    except Exception:
        try:
            proc.kill()
        except Exception:
            pass


def record_worker(args):
    """Worker process to record a single channel."""
    # log_queue, remux_sem, and initial_probe are optional so older tuple shapes keep working.
    channel_entry, config_dict, stop_event, status_queue, wake_event, runtime = args[:6]
    log_queue = args[6] if len(args) > 6 else None
    remux_sem = args[7] if len(args) > 7 else None
    initial_probe = args[8] if len(args) > 8 else None

    # Reconstruct config in child process
    config = new_parser()
    config.read_dict(config_dict)

    channel_key = channel_entry

    # Get configuration
    root_path = config.get('Paths', 'streams_dir', fallback='') or default_streams_dir()
    quality = config.get('Recording', 'quality', fallback='best')
    max_record_hours = parser_getfloat(config, 'Recording', 'max_record_hours', 12.0)
    min_file_size_mb = parser_getfloat(config, 'Recording', 'min_file_size_mb', 2.0)
    min_disk_space_gb = parser_getfloat(config, 'Recording', 'min_disk_space_gb', 5.0)
    max_file_size_gb  = parser_getfloat(config, 'Recording', 'max_file_size_gb', 8.0)
    verbose = parser_getboolean(config, 'Advanced', 'verbose', False)
    streamlink_debug = parser_getboolean(config, 'Advanced', 'streamlink_debug', False)
    ffmpeg_path = config.get('Advanced', 'ffmpeg_path', fallback='ffmpeg') or 'ffmpeg'
    stream_check_timeout = parser_getint(config, 'Timeouts', 'stream_check_timeout', 30)
    ffmpeg_timeout = parser_getint(config, 'Timeouts', 'ffmpeg_timeout', 600)
    poll_interval_minutes = parser_getfloat(config, 'Timeouts', 'poll_interval_minutes', 3.0)
    poll_jitter_percent = parser_getint(config, 'Timeouts', 'poll_jitter_percent', 20)
    error_backoff_max_minutes = parser_getfloat(config, 'Timeouts', 'error_backoff_max_minutes', 15.0)
    reconnect_grace_minutes = parser_getint(config, 'Timeouts', 'reconnect_grace_minutes', 3)
    reconnect_extended_minutes = parser_getint(config, 'Timeouts', 'reconnect_extended_minutes', 10)
    file_creation_timeout = parser_getint(config, 'Timeouts', 'file_creation_timeout', 60)
    filename_pattern = config.get('Recording', 'filename_pattern', fallback='{username}_{timestamp}') or '{username}_{timestamp}'
    exit_when_offline = parser_getboolean(config, '_Worker', 'exit_when_offline', False)
    from_start_enabled, from_start_max_minutes = yt_live_start.settings(config)

    # Cookies file
    cookies_file = config.get('Paths', 'cookies_file', fallback='') or None
    # In child process the auto-detect ran in the parent; re-check here
    if not cookies_file:
        cookies_file = find_cookies_file(config)

    # Setup logging
    logger = setup_child_logging(root_path, channel_key, log_queue)
    parsed = parse_channel_key(channel_entry)
    if parsed is None:
        logger.error(
            "Refusing to record — channel key is not a known platform "
            "or contains unsafe path characters"
        )
        return
    platform, username = parsed
    if platform != "fishtank":
        # Non-Fishtank workers never need MSR_FISHTANK_PASSWORD; drop it from
        # this worker's environment immediately.
        os.environ.pop(FISHTANK_PASSWORD_ENV, None)
    logger.info(f"Worker STARTED (PID {os.getpid()})")
    if cookies_file:
        logger.info(f"Using cookies file: {cookies_file}")

    # Build URL. username_dir is set here only for custom URLs (may be nested
    # site/user); everyone else sanitizes the username after this block.
    username_dir = None
    if platform == "kick":
        url = f"https://kick.com/{username}"
    elif platform == "twitch":
        url = f"https://twitch.tv/{username}"
    elif platform == "youtube":
        if username.startswith("UC"):
            url = f"https://youtube.com/channel/{username}/live"
        elif username.startswith("@"):
            url = f"https://youtube.com/{username}/live"
        elif "watch?v=" in username or len(username) == 11:
            if "watch?v=" in username:
                url = username if username.startswith("http") else f"https://youtube.com/{username}"
            else:
                url = f"https://youtube.com/watch?v={username}"
        else:
            url = f"https://youtube.com/@{username}/live"
    elif platform == "rumble":
        url = f"https://rumble.com/c/{username}"
    elif platform == "tiktok":
        handle = username.lstrip('@')
        url = f"https://www.tiktok.com/@{handle}/live"
        username = handle  # use actual handle for folders/filenames
    elif platform == "fishtank":
        # username is the camera name / stream ID (e.g. "director", "dirc-5")
        # The real URL is built per-poll using the JWT; store a placeholder
        url = f"fishtank:{username}"
    elif platform == "custom":
        # Custom: the username field IS the full URL
        url = username
        # TikTok live streams are served from /@user/live, not the bare profile page.
        # Silently rewrite so yt-dlp hits the right endpoint even if the user pasted
        # the profile URL rather than the /live URL.
        if 'tiktok.com' in url.lower():
            base = url.split('?')[0].rstrip('/')
            if not base.endswith('/live'):
                url = base + '/live'
                logger.info(f"TikTok: profile URL rewritten to live endpoint: {redact_for_log(url)}")
        username, username_dir = custom_url_folder_names(url)
    else:
        url = f"https://{platform}.com/{username}"

    # Directory paths (but DON'T create them yet — wait until we actually record)
    # Sanitize the username for use as a folder name: preserves leading underscores
    # and mid-string periods (e.g. _avamartinez, boo.tleg) but strips characters
    # that Windows forbids in folder names and trailing dots/spaces.
    # Custom URLs already have a sanitized (possibly nested) relative dir.
    if username_dir is None:
        username_dir = sanitize_path_component(username)

    def _channel_dirs(root):
        # Linux: reuse processed/ or recorded/ (any case) instead of creating
        # Processed/ beside it. Windows: the spelled path, unchanged.
        return channel_record_dirs(root, platform, username_dir)

    recorded_path, processed_path, pending_dir = _channel_dirs(root_path)

    # The recordings folder can go away while we run (unplugged drive). `primary_root` is what
    # the user configured; `root_path` is where this worker records right now (the fallback
    # folder while the main one is unreachable). It is re-checked before every new recording,
    # never in the middle of one.
    primary_root = root_path
    fallback_root = storage.fallback_root(config.get('Paths', 'fallback_dir', fallback=''), primary_root)
    storage_state = "ok"          # what was last logged: "ok", "fallback" or "down"
    storage_logged_at = 0.0

    last_status = None
    stream_title = None  # populated on check

    # ── Polling state ──
    # Normal offline: flat interval with jitter — no backoff.
    # Error: exponential backoff from poll_interval up to error_backoff_max.
    # Reconnect: fast 15s polling for reconnect_grace_minutes after a stream drops.
    poll_base_seconds = poll_interval_minutes * 60
    error_sleep_seconds = poll_base_seconds          # current error backoff (grows on consecutive errors)
    error_backoff_max_seconds = error_backoff_max_minutes * 60
    consecutive_errors = 0

    # Fast reconnect state
    reconnect_mode = False
    reconnect_window = ReconnectWindow(reconnect_grace_minutes * 60,
                                       reconnect_extended_minutes * 60)

    # Consecutive small-file / bad-stream detection.
    # If the stream keeps producing tiny recordings that fail the remux size check
    # (e.g. a stub HLS playlist serving ~20 s of garbage), we back off rather than
    # hammering the server in a tight loop.  Counter resets on any successful remux.
    consecutive_small_remux_fails = 0
    SMALL_REMUX_FAIL_LIMIT = 3        # enter backoff after this many in a row
    SMALL_REMUX_BACKOFF_BASE = 60     # first backoff: 60 s
    SMALL_REMUX_BACKOFF_MAX = 900     # cap at 15 min
    _small_remux_backoff = SMALL_REMUX_BACKOFF_BASE

    # Worker crash backoff: after an unexpected exception the worker restarts
    # after a short delay.  Without backoff this creates a tight crash loop
    # (e.g. the resolve_best_fishtank_variant unpack bug caused 55 crashes in
    # ~100 minutes).  We grow the delay exponentially up to a cap so repeated
    # crashes back off gracefully.  Resets to base on any successful recording.
    _crash_backoff = 60               # current sleep after a crash (seconds)
    CRASH_BACKOFF_BASE = 60           # initial delay
    CRASH_BACKOFF_MAX = 900           # cap at 15 min

    # Micro-fragment throttle: when the server is repeatedly dropping the
    # connection after only a few seconds (e.g. the cameraman 20:12–20:30 storm
    # that produced ~30 × 20-second files), we apply a growing backoff rather
    # than immediately reconnecting.  This avoids hammering the CDN and filling
    # PendingDeletion with dozens of tiny but technically-valid files.
    # Triggers after MICRO_FRAG_LIMIT consecutive recordings shorter than
    # MICRO_FRAG_MIN_SECONDS, regardless of file size (so it catches fragments
    # that pass the min_file_size_mb check).  Resets on any recording that runs
    # longer than MICRO_FRAG_MIN_SECONDS.
    MICRO_FRAG_MIN_SECONDS = 30       # recordings shorter than this count as micro-fragments
    MICRO_FRAG_LIMIT = 5              # consecutive micro-fragments before throttling
    MICRO_FRAG_BACKOFF_BASE = 30      # first throttle sleep (seconds)
    MICRO_FRAG_BACKOFF_MAX = 300      # cap at 5 minutes
    _consecutive_micro_frags = 0
    _micro_frag_backoff = MICRO_FRAG_BACKOFF_BASE

    # ── Reconnect-continuity grouping ──
    # When a stream drops and reconnects within reconnect_grace_minutes, each
    # segment is still recorded/remuxed independently (unchanged below), but
    # we track the completed segments here so they can be stitched into one
    # continuous final file instead of being left as separate small clips.
    # A deliberate max_file_size_gb split is NOT grouped — that's an
    # intentional chunk boundary, not an unplanned drop.
    group_parts = []          # completed segments belonging to the current session
    group_base_name = None    # shared base filename for the current session

    # Background remux of size/resolution-split segments. Recording of the
    # next file starts immediately; these threads remux the closed .ts and
    # stitch any reconnect group that belonged to it.
    remux_lock = threading.Lock()
    bg_remux_state = {"active": 0, "pct": None}
    bg_remux_threads = []     # (thread, join_timeout)
    skip_checking_status = False  # after a split, keep status as Recording
    check_info = {}               # YouTube check extras (video id, start time) for from-start

    def _join_background_remuxes():
        still = [(t, timeout) for t, timeout in bg_remux_threads if t.is_alive()]
        if not still:
            bg_remux_threads.clear()
            return
        logger.info(f"Waiting for {len(still)} background remux(es) to finish...")
        for t, timeout in still:
            t.join(timeout=timeout)
            if t.is_alive():
                logger.warning(
                    f"Background remux thread {t.name} still running after "
                    f"{timeout}s — leaving it; cleanup will pick up leftovers"
                )
        bg_remux_threads[:] = [(t, timeout) for t, timeout in bg_remux_threads if t.is_alive()]

    def _note_telegram(paths, title, started):
        """Tell the main process a recording is final.

        No-op unless uploads are on globally and this channel opted in. The
        channel's topic, when it has one, is copied onto the note.
        """
        if not paths:
            return
        try:
            enabled = bool(runtime.get("telegram_upload"))
        except Exception:
            return
        if not enabled:
            return
        from msr.telegram_queue import queue_if_channel
        when = started.isoformat() if hasattr(started, "isoformat") else (started or "")
        data_dir = os.environ.get("MSR_HOME") or os.getcwd()
        channels_file = config.get("Paths", "channels_file", fallback="channels.json")
        for path in paths:
            try:
                queue_if_channel(data_dir, channels_file, channel_key, True, {
                    "path": path, "channel": username, "platform": platform,
                    "title": title or "", "recorded_at": when or "",
                })
            except Exception:
                logger.debug("telegram: could not queue %s", os.path.basename(str(path)), exc_info=True)

    def _emit_stitched_if_merged(parts, ready):
        if len(parts) <= 1 or not ready:
            return
        orig = [p.get("mp4") for p in parts if p.get("mp4")]
        if set(ready) == set(orig):
            return
        replaced = [p for p in orig if p not in set(ready)]
        try:
            status_queue.put((channel_key, {
                "event": "stitched",
                "final_paths": list(ready),
                "replaced_paths": replaced,
            }))
        except Exception:
            pass

    def _finalize_pending_group():
        nonlocal group_parts, group_base_name
        paths, title, started = [], None, None
        parts_snapshot = list(group_parts)
        if parts_snapshot:
            title = parts_snapshot[0].get("title")
            started = parts_snapshot[0].get("start_wall")
            paths = finalize_recording_group(
                parts_snapshot, group_base_name, processed_path, pending_dir,
                ffmpeg_path, ffmpeg_timeout, username, platform, logger,
                max_file_size_gb=max_file_size_gb, remux_sem=remux_sem,
            ) or []
            _emit_stitched_if_merged(parts_snapshot, paths)
        group_parts = []
        group_base_name = None
        _note_telegram(paths, title, started)

    # Stream metadata shown in the status table (set when variant is resolved)
    stream_info = ""

    # Fishtank: create a per-worker auth manager that caches the JWT
    fishtank_auth = None
    if platform == "fishtank":
        ft_email = config.get('Fishtank', 'email', fallback='')
        ft_password = fishtank_password(config)
        # Drop MSR_FISHTANK_PASSWORD from os.environ once FishtankAuth has read
        # it so child tools (ffmpeg, ffprobe) never inherit it.
        os.environ.pop(FISHTANK_PASSWORD_ENV, None)
        fishtank_auth = FishtankAuth(cookies_file, logger,
                                     email=ft_email, password=ft_password)
        auth_method = "email+password" if (ft_email and ft_password) else "cookie jar"
        logger.info(
            f"[fishtank] Auth manager initialised for stream '{username}' "
            f"(auth method: {auth_method})")
        fishtank_auth.start_background_refresh()

    # No initial stagger: a live channel records at once; later polls are jittered below.

    proc = None              # the running capture, reaped on every error path
    overlap_handoff = {}     # a size/time split's next capture, if one was started
    handed_back = False      # coordinator mode: exited cleanly after offline/grace end
    while not stop_event.is_set():
        try:
            # Live-refresh the poll interval from the shared runtime dict so
            # GUI changes (including custom rates) apply without a restart.
            try:
                _live_poll = float(runtime.get('poll_interval_minutes', poll_interval_minutes))
                if abs(_live_poll - poll_interval_minutes) > 0.001:
                    logger.info(f"Poll interval updated: {poll_interval_minutes}min → {_live_poll}min")
                    poll_interval_minutes = _live_poll
                    poll_base_seconds = poll_interval_minutes * 60
                    # Keep the error backoff floor in sync with the new base
                    error_sleep_seconds = min(error_sleep_seconds, error_backoff_max_seconds)
            except Exception:
                pass  # Manager may be unavailable during shutdown — keep last known value

            # Check the recordings folder: reachable? enough space? else use the fallback folder
            choice = storage.choose_root(primary_root, fallback_root, min_disk_space_gb)
            if choice.ok:
                new_state = "fallback" if choice.on_fallback else "ok"
                if choice.path != root_path:
                    # A new folder only between recordings: parts of an old session stay where
                    # they are (they are already separate MP4s), and an unfinished stitch is dropped.
                    if group_parts:
                        logger.warning("Recordings folder changed - the reconnect parts recorded so far "
                                       "stay as separate files")
                        _note_telegram([p.get("mp4") for p in group_parts if p.get("mp4")],
                                       group_parts[0].get("title"), group_parts[0].get("start_wall"))
                    group_parts = []
                    group_base_name = None
                    root_path = choice.path
                    recorded_path, processed_path, pending_dir = _channel_dirs(root_path)
                if new_state != storage_state:
                    if new_state == "fallback":
                        logger.warning(
                            f"Recordings folder {primary_root} is not available ({choice.reason}). "
                            f"New recordings go to the fallback folder {root_path} and are moved back "
                            f"when the main folder returns.")
                    else:
                        logger.info(f"Recordings folder {primary_root} is available again - "
                                    "recording there from now on")
                    storage_state = new_state
            if not choice.ok:
                if choice.low_space:
                    detail = f"Low disk space: {choice.free_gb:.1f}GB"
                    log_msg = (
                        f"Insufficient disk space: {choice.free_gb:.1f}GB available, "
                        f"{min_disk_space_gb}GB required"
                    )
                    wait_seconds = 300
                else:
                    detail = "drive not available"
                    log_msg = (f"Recordings folder {primary_root} is not available ({choice.reason}) - "
                               "waiting for it to return")
                    wait_seconds = 60   # look again soon: the drive may be back in a minute
                new_status = {
                    "status": "Error",
                    "detail": detail,
                    "size": "", "time": "", "progress": 0,
                }
                if new_status != last_status:
                    status_queue.put((channel_key, new_status))
                    last_status = new_status.copy()
                # One line per change, then a reminder every 30 minutes (not one per check).
                new_state = "low" if choice.low_space else "down"
                if new_state != storage_state or time.monotonic() - storage_logged_at > 1800:
                    logger.error(log_msg)
                    storage_logged_at = time.monotonic()
                storage_state = new_state
                if interruptible_sleep(wait_seconds, wake_event, stop_event):
                    logger.info("Manual check requested — re-checking the recordings folder now")
                continue

            if skip_checking_status:
                # Size/resolution split: keep status as Recording so Clip Now
                # still works during the brief live re-check, and overlay
                # remux progress on the existing detail.
                skip_checking_status = False
                if last_status:
                    new_status = last_status.copy()
                    new_status["status"] = "Recording"
                    new_status["detail"] = _with_remux_suffix(
                        last_status.get("detail", ""),
                        _snapshot_remux_state(bg_remux_state, remux_lock),
                    )
                    if new_status != last_status:
                        status_queue.put((channel_key, new_status))
                        last_status = new_status.copy()
            else:
                new_status = {"status": "Checking...", "detail": "", "size": "", "time": "", "progress": 0}
                if new_status != last_status:
                    status_queue.put((channel_key, new_status))
                    last_status = new_status.copy()

            # Check if stream is live
            need_impersonate = False
            format_urls = None
            rumble_hls_url = None
            recording_url = url  # may be overridden by resolved URL
            if platform == "kick":
                is_live, stream_title, error = _check_kick_live(
                    username, logger, stream_check_timeout, cookies_file)
                if is_live is None:
                    # streamlink check failed — fall back to yt-dlp
                    logger.info("Kick streamlink check inconclusive — falling back to yt-dlp")
                    is_live, stream_title, error, need_impersonate, resolved_url, format_urls = check_stream_ytdlp(url, logger, stream_check_timeout, cookies_file)
                    if resolved_url:
                        recording_url = resolved_url
                        logger.info(f"Using resolved URL for recording: {redact_for_log(recording_url)}")
            elif platform == "rumble":
                is_live, stream_title, rumble_live_url, rumble_hls_url, error = check_stream_rumble_html(
                    username, logger, stream_check_timeout, cookies_file)
                if is_live and rumble_live_url:
                    recording_url = rumble_live_url
                    logger.info(f"Rumble live video URL: {redact_for_log(recording_url)}")
                    if rumble_hls_url:
                        # Channel page already gave us the playlist. Recording
                        # that with ffmpeg skips yt-dlp's Cloudflare-gated
                        # video-page fetch (the 403 on rumble.com/vXXXX).
                        recording_url = rumble_hls_url
                        logger.info(
                            "Rumble: recording HLS from channel page "
                            "(not fetching the video page with yt-dlp)"
                        )
                    else:
                        is_live, stream_title, error, need_impersonate, resolved_url, format_urls = check_stream_ytdlp(
                            rumble_live_url, logger, stream_check_timeout, cookies_file
                        )
                        if resolved_url:
                            recording_url = resolved_url
            elif platform == "tiktok":
                tt_probe = check_tiktok_api_live(
                    username, cookies_file=cookies_file, logger=logger,
                    timeout=min(stream_check_timeout, 15),
                )
                tt_state = tt_probe.get("state") if isinstance(tt_probe, dict) else "inconclusive"
                if tt_state == "live":
                    is_live = True
                    stream_title = tt_probe.get("title")
                    error = None
                elif tt_state == "offline":
                    is_live = False
                    stream_title = None
                    error = None
                elif tt_state == "rate_limited":
                    is_live = False
                    stream_title = None
                    error = tt_probe.get("error") or "TikTok rate limited (HTTP 429)"
                else:
                    is_live, stream_title, error, need_impersonate, resolved_url, format_urls = check_stream_ytdlp(url, logger, stream_check_timeout, cookies_file)
                    if resolved_url:
                        recording_url = resolved_url
                        logger.info(f"Using resolved URL for recording: {redact_for_log(recording_url)}")
                    # yt-dlp often reports 24/7 / US-TTP LIVEs as offline. Confirm
                    # via api-live/user/room, /live HTML roomId, then Webcast.
                    if not is_live:
                        logger.info("TikTok: yt-dlp reported offline — cross-checking via TikTok live APIs")
                        wc_live, _, wc_title, wc_err = check_tiktok_live_webcast(
                            username, cookies_file, logger, stream_check_timeout)
                        if wc_live:
                            logger.info("TikTok: live API confirms LIVE (yt-dlp said offline)")
                            is_live = True
                            stream_title = wc_title or stream_title
                            error = None
                        else:
                            logger.info(f"TikTok live API fallback: {wc_err or 'not live'}")
            elif platform in ["youtube", "custom"]:
                check_info.clear()
                if platform == "custom" and isinstance(initial_probe, dict):
                    probe, initial_probe = initial_probe, None
                    is_live = True
                    stream_title = probe.get("title")
                    error = None
                    need_impersonate = bool(probe.get("need_impersonate"))
                    resolved_url = probe.get("resolved_url")
                    format_urls = probe.get("format_urls")
                    if isinstance(probe.get("check_info"), dict):
                        check_info.update(probe["check_info"])
                    if resolved_url:
                        recording_url = resolved_url
                    logger.info("Using fresh go-live probe from poller — skipping duplicate yt-dlp check")
                else:
                    is_live, stream_title, error, need_impersonate, resolved_url, format_urls = check_stream_ytdlp(
                        url, logger, stream_check_timeout, cookies_file, info=check_info)
                    # If yt-dlp resolved to a different URL (e.g. Rumble channel -> video),
                    # use the resolved URL for recording so yt-dlp can actually download it
                    if resolved_url:
                        recording_url = resolved_url
                        logger.info(f"Using resolved URL for recording: {redact_for_log(recording_url)}")
            elif platform == "fishtank":
                stream_id = fishtank_auth.resolve_stream_id(username)
                is_live, stream_title, error = check_stream_fishtank(
                    stream_id, fishtank_auth, logger, stream_check_timeout
                )
                if is_live:
                    # Build the authenticated HLS URL fresh each time we're about to record
                    hls_url, jwt = fishtank_auth.build_stream_url(stream_id)
                    if hls_url:
                        # Resolve the best-quality variant from the master playlist
                        # so ffmpeg always records at the highest available bitrate
                        # rather than whichever rendition the server lists first.
                        recording_url, stream_info = resolve_best_fishtank_variant(
                            hls_url, jwt, logger, timeout=stream_check_timeout
                        )
                    else:
                        is_live = False
                        error = "could not build stream URL (JWT missing)"
            else:
                is_live, stream_title, error = check_stream_streamlink(url, logger, stream_check_timeout)

            if error:
                consecutive_errors += 1
                new_status = {"status": "Error", "detail": error, "size": "", "time": "", "progress": 0}
                status_queue.put((channel_key, new_status))
                last_status = new_status.copy()
                # Exponential backoff for errors (doubles each time, capped)
                if reconnect_mode:
                    # A stream just dropped: a transient API/CDN error must not
                    # push the next check out by minutes. Retry at the
                    # reconnect cadence without growing the backoff.
                    sleep_time = jittered_sleep(RECONNECT_EXTENDED_POLL_INTERVAL, poll_jitter_percent)
                else:
                    error_sleep_seconds = min(error_sleep_seconds * 2, error_backoff_max_seconds)
                    sleep_time = jittered_sleep(error_sleep_seconds, poll_jitter_percent)
                logger.warning(f"Error (#{consecutive_errors}): {error} — backing off {sleep_time:.0f}s")
                if interruptible_sleep(sleep_time, wake_event, stop_event):
                    logger.info("Manual check requested — skipping error backoff")
                continue

            if not is_live:
                # Successful check (no error), reset error backoff
                consecutive_errors = 0
                error_sleep_seconds = poll_base_seconds

                if reconnect_mode:
                    offline_reason = check_info.get("offline_reason") if platform == "custom" else None
                    if offline_reason in ("private", "away"):
                        logger.info(f"Room is {offline_reason} — skipping reconnect grace period")
                        reconnect_mode = False
                        status_queue.put((channel_key, {
                            "status": "Offline", "detail": f"room {offline_reason}",
                            "size": "", "time": "", "progress": 0, "event": "ended"}))
                        _finalize_pending_group()
                    else:
                        phase, remaining, poll_every = reconnect_window.next_poll()
                        if phase == "fast":
                            new_status = {"status": "Offline", "detail": f"reconnecting ({remaining}s left)", "size": "", "time": "", "progress": 0}
                            if new_status != last_status:
                                status_queue.put((channel_key, new_status))
                                last_status = new_status.copy()
                            logger.info(f"Stream dropped — fast polling ({remaining}s remaining in grace period)")
                            interruptible_sleep(poll_every, wake_event, stop_event)
                            continue
                        elif phase == "extended":
                            new_status = {"status": "Offline", "detail": f"reconnecting, slow ({remaining}s left)", "size": "", "time": "", "progress": 0}
                            if new_status != last_status:
                                status_queue.put((channel_key, new_status))
                                last_status = new_status.copy()
                            logger.info(f"Stream still down — polling every {poll_every}s ({remaining}s remaining in extended grace)")
                            interruptible_sleep(poll_every, wake_event, stop_event)
                            continue
                        else:
                            # Grace period expired — stream didn't come back
                            logger.info("Reconnect grace period expired — resuming normal offline polling")
                            reconnect_mode = False
                            status_queue.put((channel_key, {  # agent control: "ended" event
                                "status": "Offline", "detail": "reconnect grace period over",
                                "size": "", "time": "", "progress": 0, "event": "ended"}))
                            _finalize_pending_group()

                if exit_when_offline:
                    handed_back = True
                    logger.info("Stream offline — handing channel back to idle polling coordinator")
                    break

                # Normal offline — flat interval with jitter (no backoff).
                # When realtime push (Kick/Twitch WebSocket) is actively listening,
                # relax the fallback safety-net poll floor to 10 minutes so idle
                # channels don't spawn streamlink --json every 3 minutes.
                if platform == "youtube" and check_info.get("live_status") == "is_upcoming":
                    sleep_time, detail = youtube_scheduled_poll_delay(
                        check_info.get("release_timestamp"),
                        poll_base_seconds,
                        poll_jitter_percent,
                    )
                else:
                    push_active = False
                    if platform in ("kick", "twitch"):
                        try:
                            push_active = bool(runtime.get(f"{platform}_push:{channel_key}", False))
                        except Exception:
                            push_active = False  # Manager unavailable during shutdown
                    effective_base = max(poll_base_seconds, 600.0) if push_active else poll_base_seconds
                    sleep_time = jittered_sleep(effective_base, poll_jitter_percent)
                    detail = f"next check ~{int(sleep_time)}s"
                    if platform == "fishtank" and getattr(fishtank_auth, "last_detail", None):
                        detail = f"{fishtank_auth.last_detail} - {detail}"
                    if push_active:
                        detail = f"push: listening \u00b7 {detail}"
                new_status = {"status": "Offline", "detail": detail, "size": "", "time": "", "progress": 0}
                if new_status != last_status:
                    status_queue.put((channel_key, new_status))
                    last_status = new_status.copy()
                logger.info(f"Stream offline — sleeping {sleep_time:.0f}s (base {poll_interval_minutes}min ±{poll_jitter_percent}%)")
                if interruptible_sleep(sleep_time, wake_event, stop_event):
                    logger.info("Manual check requested — checking now")
                    new_status = {"status": "Checking...", "detail": "manual check", "size": "", "time": "", "progress": 0}
                    status_queue.put((channel_key, new_status))
                    last_status = new_status.copy()
                continue

            # Stream is live — reset error state and reconnect mode
            consecutive_errors = 0
            error_sleep_seconds = poll_base_seconds
            is_continuation = reconnect_mode
            if reconnect_mode:
                logger.info("Stream reconnected — resuming recording")
                reconnect_mode = False

            # Create directories only when we're about to record
            os.makedirs(recorded_path, exist_ok=True)
            os.makedirs(processed_path, exist_ok=True)
            os.makedirs(pending_dir, exist_ok=True)
            logger.info(f"Folders ready: {recorded_path}")

            logger.info("Stream detected as live — starting capture")

            # Build output filename. If this is a reconnect within the
            # current session, keep the same base name (as a numbered part)
            # so the segments can be stitched back into one continuous file
            # afterwards — instead of starting a fresh, independently-named
            # clip. A genuinely new session (first connect, or the segment
            # right after a deliberate max_file_size_gb split) closes out
            # and stitches whatever group was pending first.
            if is_continuation and group_parts and group_base_name:
                base_name = f"{group_base_name}.part{len(group_parts) + 1}"
            else:
                _finalize_pending_group()
                group_base_name = build_filename(filename_pattern, username, platform, stream_title)
                base_name = group_base_name
            raw_file = os.path.join(recorded_path, f"{base_name}.ts")
            start_wall = datetime.datetime.now()
            start_time = time.monotonic()

            # YouTube: first segment of a broadcast records from its start
            # (yt-dlp --live-from-start); see msr/yt_live_start.py.
            from_start = None
            if platform == "youtube":
                # limit >= the current check interval (+jitter) + 2 min: a start
                # between two slow checks is still caught in full
                from_start_limit = yt_live_start.effective_limit_minutes(
                    from_start_max_minutes, poll_interval_minutes, poll_jitter_percent)
                use_fs, why = yt_live_start.plan(
                    from_start_enabled, from_start_limit, platform, check_info, is_continuation)
                if use_fs:
                    vid = check_info.get("video_id")
                    yt_live_start.mark_seen(vid)   # once per broadcast, also across restarts
                    from_start = yt_live_start.LiveFromStart(
                        os.path.join(recorded_path, base_name), vid,
                        check_info.get("release_timestamp") or check_info.get("timestamp"))
                    raw_file = from_start.merged_file
                    logger.info(f"Recording from the start of the broadcast ({why})")
                elif from_start_enabled:
                    logger.info(f"Recording live, not from the start: {why}")

            new_status = {"status": "Recording", "detail": "starting", "size": "0 B", "time": "0:00", "progress": 0}
            if new_status != last_status:
                status_queue.put((channel_key, new_status))
                last_status = new_status.copy()

            def _build_record_cmd(out_file, fs=None):
                nonlocal stream_info
                if fs is not None:
                    return build_recording_command_ytdlp_from_start(
                        recording_url, fs.stem, config, verbose, streamlink_debug, cookies_file)
                if platform == "kick":
                    # Use streamlink for Kick — it has a JS challenge solver for
                    # Cloudflare that yt-dlp lacks.  Same approach as Twitch.
                    return build_recording_command_streamlink(
                        url, out_file, quality, platform, config, verbose, streamlink_debug)
                if platform == "fishtank":
                    return build_recording_command_fishtank(
                        recording_url, out_file, config, verbose)
                if platform == "rumble" and rumble_hls_url:
                    return build_recording_command_rumble_hls(
                        rumble_hls_url, out_file, config, verbose)
                if platform in ["youtube", "rumble", "custom"]:
                    if format_urls:
                        # Split video+audio tracks (e.g. Chaturbate CMAF) — drive
                        # ffmpeg directly to avoid yt-dlp's live-stream merge deadlock.
                        cmd = build_recording_command_ffmpeg_merge(
                            format_urls.get("video"), format_urls.get("audio"),
                            out_file, config, verbose,
                            manifest_url=format_urls.get("manifest"),
                            http_headers=format_urls.get("http_headers"),
                        )
                        _tbr = format_urls.get("tbr")
                        _w, _h = format_urls.get("width"), format_urls.get("height")
                        _fps = format_urls.get("fps")
                        _parts = []
                        if _w and _h:
                            _parts.append(f"{_w}x{_h}")
                        if _fps:
                            try:
                                _parts.append(f"{round(float(_fps))}fps")
                            except (ValueError, TypeError):
                                pass
                        if _tbr:
                            try:
                                _parts.append(f"{_tbr / 1000:.1f}Mbps")
                            except (ValueError, TypeError):
                                pass
                        if _parts:
                            stream_info = " · ".join(_parts)
                        return cmd
                    return build_recording_command_ytdlp(
                        recording_url, out_file, config, verbose,
                        streamlink_debug, cookies_file,
                        impersonate=need_impersonate)
                return build_recording_command_streamlink(
                    url, out_file, quality, platform, config, verbose, streamlink_debug)

            def _spawn_capture(out_file, fs=None):
                record_cmd = _build_record_cmd(out_file, fs)
                logger.info(f"Starting recording: {redact_cmd_for_log(record_cmd)}")
                return subprocess.Popen(
                    record_cmd,
                    stdout=subprocess.DEVNULL,  # never read: a full pipe would block the capture
                    stderr=subprocess.PIPE,
                    text=True,
                    encoding="utf-8",
                    errors="replace",
                    bufsize=1,
                    **no_window_kwargs(),
                )

            def _refresh_fishtank_url():
                nonlocal recording_url, stream_info
                if platform != "fishtank" or fishtank_auth is None:
                    return
                stream_id = fishtank_auth.resolve_stream_id(username)
                hls_url, jwt = fishtank_auth.build_stream_url(stream_id)
                if hls_url:
                    recording_url, stream_info = resolve_best_fishtank_variant(
                        hls_url, jwt, logger, timeout=stream_check_timeout
                    )

            def _spawn_background_remux(closed_raw, closed_base, closed_size,
                                        closed_wall, closed_elapsed, closed_title,
                                        closed_from_start=None):
                nonlocal group_parts, group_base_name, last_status
                nonlocal consecutive_small_remux_fails, _small_remux_backoff
                nonlocal _crash_backoff, _consecutive_micro_frags, _micro_frag_backoff
                mp4_out = os.path.join(processed_path, f"{closed_base}.mp4")
                scaled_timeout = max(
                    ffmpeg_timeout, int(closed_size / (1024 ** 3) * 60) + 120
                )
                logger.info(
                    f"Remuxing {os.path.basename(closed_raw)} in the background "
                    "— recording continues"
                )
                if scaled_timeout > ffmpeg_timeout:
                    logger.info(
                        f"Large file ({human_size(closed_size)}) — remux timeout "
                        f"scaled to {scaled_timeout}s"
                    )
                closing_parts = group_parts
                closing_name = group_base_name
                bg_processed_path = processed_path   # fixed now: the folder can change before it ends
                bg_pending_dir = pending_dir
                group_parts = []
                group_base_name = None

                with remux_lock:
                    bg_remux_state["active"] += 1
                    bg_remux_state["pct"] = None

                def _on_remux_progress(pct):
                    with remux_lock:
                        bg_remux_state["pct"] = pct

                def _bg_remux(
                    raw_file=closed_raw,
                    mp4_file=mp4_out,
                    timeout=scaled_timeout,
                    start_wall=closed_wall,
                    elapsed=closed_elapsed,
                    stream_title=closed_title,
                    closing_parts=closing_parts,
                    closing_name=closing_name,
                    processed_path=bg_processed_path,
                    pending_dir=bg_pending_dir,
                ):
                    try:
                        time.sleep(2)
                        if closed_from_start is not None:
                            raw_file = yt_live_start.finalize(
                                closed_from_start.stem, ffmpeg_path, logger, timeout)
                            if not raw_file:
                                logger.error("From-start parts could not be merged - kept for the next start")
                                return
                        success, mp4_size, error = process_finished_raw(
                            raw_file, mp4_file, pending_dir, ffmpeg_path, logger,
                            timeout, username, platform, start_wall, elapsed,
                            stream_title, progress_cb=_on_remux_progress,
                            low_priority=True, remux_sem=remux_sem,
                        )
                        if success:
                            closing_parts.append({
                                'mp4': mp4_file,
                                'meta': mp4_file.rsplit('.', 1)[0] + '.meta.json',
                                'start_wall': start_wall,
                                'elapsed': elapsed,
                                'title': stream_title,
                            })
                            ready = finalize_recording_group(
                                closing_parts, closing_name, processed_path,
                                pending_dir, ffmpeg_path, ffmpeg_timeout,
                                username, platform, logger,
                                max_file_size_gb=max_file_size_gb,
                                remux_sem=remux_sem,
                            )
                            _emit_stitched_if_merged(closing_parts, ready)
                            _note_telegram(ready, stream_title, start_wall)
                        else:
                            logger.error(f"Background remux failed: {error}")
                            if error == "output too small":
                                try:
                                    shutil.move(
                                        raw_file,
                                        os.path.join(pending_dir, os.path.basename(raw_file)),
                                    )
                                except Exception:
                                    pass
                    except Exception as e:
                        logger.error(f"Background remux crashed: {e}", exc_info=True)
                    finally:
                        with remux_lock:
                            bg_remux_state["active"] = max(0, bg_remux_state["active"] - 1)
                            if bg_remux_state["active"] == 0:
                                bg_remux_state["pct"] = None

                t = threading.Thread(
                    target=_bg_remux, name=f"remux-{channel_key}", daemon=False,
                )
                t.start()
                bg_remux_threads.append((t, scaled_timeout + 60))

                consecutive_small_remux_fails = 0
                _small_remux_backoff = SMALL_REMUX_BACKOFF_BASE
                _crash_backoff = CRASH_BACKOFF_BASE
                _consecutive_micro_frags = 0
                _micro_frag_backoff = MICRO_FRAG_BACKOFF_BASE

                new_status = {
                    "status": "Recording",
                    "detail": _with_remux_suffix(
                        stream_info or (last_status or {}).get("detail", "") or "starting",
                        _snapshot_remux_state(bg_remux_state, remux_lock),
                    ),
                    "size": (last_status or {}).get("size", ""),
                    "size_bytes": (last_status or {}).get("size_bytes", 0),
                    "time": (last_status or {}).get("time", ""),
                    "progress": (last_status or {}).get("progress", 50),
                    "raw_file": raw_file,
                }
                status_queue.put((channel_key, new_status))
                last_status = new_status.copy()

            proc = _spawn_capture(raw_file, from_start)

            # Size splits start the next capture *before* this process is
            # killed (on_size_limit), then we remux the closed file and
            # monitor the already-running next process — no live-check gap.
            while True:
                overlap_handoff = {}

                def _on_size_limit():
                    _refresh_fishtank_url()
                    next_base = build_filename(
                        filename_pattern, username, platform, stream_title
                    )
                    next_raw = os.path.join(recorded_path, f"{next_base}.ts")
                    next_wall = datetime.datetime.now()
                    next_t0 = time.monotonic()
                    logger.info(
                        "Overlap split: starting next segment while the "
                        "current file keeps recording"
                    )
                    try:
                        next_proc = _spawn_capture(next_raw)
                    except Exception as e:
                        logger.error(f"Overlap split: failed to spawn next capture: {e}")
                        return False
                    wait_s = max(15, min(file_creation_timeout, 45))
                    if wait_until_file_has_data(
                        next_raw, stop_event, min_bytes=65536, timeout=wait_s
                    ):
                        overlap_handoff.update(
                            proc=next_proc,
                            raw_file=next_raw,
                            base_name=next_base,
                            start_wall=next_wall,
                            start_time=next_t0,
                        )
                        return True
                    logger.warning(
                        f"Overlap split: {os.path.basename(next_raw)} did not "
                        f"reach 64 KiB within {wait_s}s"
                    )
                    if next_proc.poll() is None:
                        kill_process_tree(next_proc.pid, logger)
                        try:
                            next_proc.wait(timeout=10)
                        except Exception:
                            pass
                    try:
                        if os.path.exists(next_raw) and os.path.getsize(next_raw) == 0:
                            os.remove(next_raw)
                    except Exception:
                        pass
                    return False

                capture_tool = _capture_tool_name(platform, format_urls, rumble_hls_url)
                capture_diag = {}
                last_status, split_requested = monitor_recording_process(
                    proc, raw_file, start_time, max_record_hours,
                    platform, logger, status_queue, channel_key,
                    stop_event, last_status,
                    # from-start: yt-dlp reads the DASH manifest before any file appears
                    max(file_creation_timeout, 120) if from_start else file_creation_timeout,
                    tool_name_override=capture_tool,
                    verbose=verbose,
                    max_file_size_gb=max_file_size_gb,
                    stream_info=stream_info,
                    ffmpeg_path=config.get('Advanced', 'ffmpeg_path', fallback='ffmpeg') or 'ffmpeg',
                    watch_resolution_changes=(
                        platform == "tiktok"
                        and parser_getboolean(config, 'Recording', 'split_on_resolution_change', True)
                    ),
                    bg_remux_state=bg_remux_state,
                    remux_lock=remux_lock,
                    on_size_limit=_on_size_limit,
                    from_start=from_start,
                    diag=capture_diag,
                )

                next_cap = overlap_handoff.get("proc")
                if split_requested and next_cap is not None:
                    if stop_event.is_set():
                        # Stop during overlap: don't keep the new capture.
                        if next_cap.poll() is None:
                            kill_process_tree(next_cap.pid, logger)
                            try:
                                next_cap.wait(timeout=10)
                            except Exception:
                                pass
                    else:
                        elapsed = time.monotonic() - start_time
                        try:
                            if from_start is not None:
                                closed_size = from_start.total_size()
                            else:
                                closed_size = (
                                    os.path.getsize(raw_file) if os.path.exists(raw_file) else 0
                                )
                        except OSError:
                            closed_size = 0
                        logger.info(
                            f"Recording finished — file size: {human_size(closed_size)}"
                        )
                        _spawn_background_remux(
                            raw_file, base_name, closed_size,
                            start_wall, elapsed, stream_title,
                            closed_from_start=from_start,
                        )
                        from_start = None   # the next part records live
                        proc = next_cap
                        raw_file = overlap_handoff["raw_file"]
                        base_name = overlap_handoff["base_name"]
                        group_base_name = base_name
                        start_wall = overlap_handoff["start_wall"]
                        start_time = overlap_handoff["start_time"]
                        continue

                break

            # Clean up process tree
            if proc.poll() is None:
                logger.info("Stopping recording — killing process tree...")
                kill_process_tree(proc.pid, logger)
                try:
                    proc.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    logger.warning("Process did not terminate after tree kill, force killing...")
                    try:
                        proc.kill()
                        proc.wait(timeout=5)
                    except Exception:
                        pass

            exit_code = proc.returncode
            elapsed = time.monotonic() - start_time

            if from_start is not None:
                if from_start.total_size() < yt_live_start.MIN_DATA_BYTES:
                    # No data: usually DVR off ("no formats that can be downloaded
                    # from the start") or a yt-dlp too old. Record live right away.
                    for p in yt_live_start.media_parts(from_start.stem):
                        _remove_quietly(p)
                    yt_live_start.finalize(from_start.stem, ffmpeg_path, logger)
                    if not stop_event.is_set():
                        # the video id is marked, so the next check records live
                        logger.warning(f"yt-dlp --live-from-start got no data (exit {exit_code}) - "
                                       "recording live instead")
                        reconnect_mode = False
                        time.sleep(2)
                    continue
                else:
                    new_status = {"status": "Processing...", "detail": "joining video + audio",
                                  "size": "", "time": "", "progress": 0}
                    status_queue.put((channel_key, new_status))
                    last_status = new_status.copy()
                    merged = yt_live_start.finalize(
                        from_start.stem, ffmpeg_path, logger, max(ffmpeg_timeout, 3600))
                    if merged:
                        raw_file = merged
                    else:
                        logger.error("From-start parts could not be merged - kept for the next start")
            tool_name = _capture_tool_name(platform, format_urls, rumble_hls_url)
            logger.info(f"{tool_name} exited with code: {exit_code}")

            # If the recording ended on its own (not user-initiated stop) and
            # we captured at least some data, the stream likely dropped.
            # Enter fast reconnect mode to re-check quickly.
            # Exception: a size-based split should skip the grace period entirely —
            # the stream is still live, so remux and immediately start the next segment.
            if split_requested:
                reconnect_mode = False   # don't wait — fall straight through to remux+restart
            elif not stop_event.is_set() and elapsed > 10:
                reconnect_mode = True
                reconnect_window.reset()  # armed at the first post-remux check
                logger.info(
                    f"Recording ended after {format_elapsed(elapsed)} — entering {reconnect_grace_minutes}min "
                    f"reconnect grace period (+{reconnect_extended_minutes}min at {RECONNECT_EXTENDED_POLL_INTERVAL}s), "
                    f"starting after remux"
                )
            if not stop_event.is_set() and not split_requested:
                # agent control: the stream ended on its own -> "offline" event (msr.agent_status)
                status_queue.put((channel_key, {
                    "status": "Offline",
                    "detail": "stream ended" + (", reconnect grace period" if reconnect_mode else ""),
                    "size": "", "time": "", "progress": 0, "event": "offline", "was_recording": True,
                    "duration_seconds": int(elapsed), "in_grace_period": bool(reconnect_mode)}))

            # ── Micro-fragment throttle ─────────────────────────────────────
            # If the server keeps dropping us after only a few seconds (e.g.
            # a CDN reset storm), count consecutive short recordings and apply
            # a growing backoff.  This prevents dozens of tiny files accumulating
            # and reduces unnecessary load on the server.
            if not stop_event.is_set() and not split_requested:
                if elapsed < MICRO_FRAG_MIN_SECONDS:
                    _consecutive_micro_frags += 1
                    if _consecutive_micro_frags >= MICRO_FRAG_LIMIT:
                        throttle_sleep = min(_micro_frag_backoff, MICRO_FRAG_BACKOFF_MAX)
                        _micro_frag_backoff = min(_micro_frag_backoff * 2, MICRO_FRAG_BACKOFF_MAX)
                        logger.warning(
                            f"Micro-fragment storm detected: {_consecutive_micro_frags} consecutive "
                            f"recordings under {MICRO_FRAG_MIN_SECONDS}s — throttling for {throttle_sleep}s"
                        )
                        reconnect_mode = False
                        time.sleep(throttle_sleep)
                else:
                    # Long enough recording — reset fragment counter and backoff
                    if _consecutive_micro_frags >= MICRO_FRAG_LIMIT:
                        logger.info(
                            f"Recording ran {format_elapsed(elapsed)} — micro-fragment throttle reset"
                        )
                    _consecutive_micro_frags = 0
                    _micro_frag_backoff = MICRO_FRAG_BACKOFF_BASE

            # Size-split remux waits in its own thread; don't delay starting
            # the next capture while the closed file's handles drain.
            if not split_requested:
                time.sleep(2)  # let file handles be released

            if not os.path.exists(raw_file) and not stop_event.is_set() and capture_diag.get("offline_confirmed"):
                logger.info("Streamlink confirmed no playable streams — stream is offline")
                new_status = {"status": "Offline", "detail": "stream offline", "size": "", "time": "", "progress": 0}
                if new_status != last_status:
                    status_queue.put((channel_key, new_status))
                    last_status = new_status.copy()
                if exit_when_offline and not reconnect_mode:
                    handed_back = True
                    break
                interruptible_sleep(10, wake_event, stop_event)
                continue

            # ── Alternate streamlink command for Kick ──
            # Kick already records with streamlink. If that first command
            # exited without creating a file, retry with a shorter-retry,
            # always-debug streamlink argv (not yt-dlp — Kick does not use it).
            if not os.path.exists(raw_file) and platform == "kick" and not stop_event.is_set():
                logger.warning(
                    "streamlink did not create output for Kick — retrying with "
                    "alternate streamlink options..."
                )
                new_status = {"status": "Recording", "detail": "retry (streamlink)", "size": "0 B", "time": "0:00", "progress": 0}
                status_queue.put((channel_key, new_status))
                last_status = new_status.copy()

                fallback_cmd = build_recording_command_streamlink_kick(url, raw_file, quality, verbose, streamlink_debug)
                logger.info(f"Fallback recording: {redact_cmd_for_log(fallback_cmd)}")

                start_time = time.monotonic()
                start_wall = datetime.datetime.now()

                try:
                    proc = subprocess.Popen(
                        fallback_cmd,
                        stdout=subprocess.DEVNULL,  # never read: a full pipe would block the capture
                        stderr=subprocess.PIPE,
                        text=True,
                        encoding="utf-8",
                        errors="replace",
                        bufsize=1,
                        **no_window_kwargs(),
                    )

                    last_status, _ = monitor_recording_process(
                        proc, raw_file, start_time, max_record_hours,
                        platform, logger, status_queue, channel_key,
                        stop_event, last_status, file_creation_timeout,
                        tool_name_override="streamlink", verbose=verbose,
                        max_file_size_gb=max_file_size_gb,
                        ffmpeg_path=config.get('Advanced', 'ffmpeg_path', fallback='ffmpeg') or 'ffmpeg',
                        bg_remux_state=bg_remux_state,
                        remux_lock=remux_lock,
                    )

                    if proc.poll() is None:
                        kill_process_tree(proc.pid, logger)
                        try:
                            proc.wait(timeout=10)
                        except subprocess.TimeoutExpired:
                            try:
                                proc.kill()
                                proc.wait(timeout=5)
                            except Exception:
                                pass

                    elapsed = time.monotonic() - start_time
                    logger.info(f"streamlink (fallback) exited with code: {proc.returncode}")
                    time.sleep(2)

                except FileNotFoundError:
                    logger.error("streamlink not found — cannot use as fallback for Kick")
                except Exception as e:
                    logger.error(f"Streamlink fallback failed: {e}")
                    _reap_capture(proc, logger)

            # Check if we actually recorded something
            if not os.path.exists(raw_file):
                # yt-dlp silently changes the extension when merging bestvideo+bestaudio
                # (e.g. -o foo.ts → actually writes foo.mp4).  Check for that before giving up.
                mp4_candidate = os.path.splitext(raw_file)[0] + ".mp4"
                if os.path.exists(mp4_candidate):
                    logger.info(f"yt-dlp merged formats — output is .mp4: {os.path.basename(mp4_candidate)}")
                    raw_file = mp4_candidate
                else:
                    logger.error("Recording file was never created!")
                    new_status = {"status": "Error", "detail": "file not created", "size": "", "time": "", "progress": 0}
                    status_queue.put((channel_key, new_status))
                    time.sleep(60)
                    continue

            file_size = os.path.getsize(raw_file)
            logger.info(f"Recording finished — file size: {human_size(file_size)}")

            if file_size < min_file_size_mb * 1024 * 1024:
                logger.warning(f"Recording too small ({human_size(file_size)}) — deleting")
                try:
                    os.remove(raw_file)
                except Exception as e:
                    logger.error(f"Failed to delete small file: {e}")
                new_status = {"status": "Offline", "detail": "no data captured", "size": "", "time": "", "progress": 0}
                status_queue.put((channel_key, new_status))
                time.sleep(random.uniform(5, 15))
                continue

            # Remux to MP4 (or skip if yt-dlp already produced an MP4)
            mp4_file = os.path.join(processed_path, f"{base_name}.mp4")
            already_mp4 = raw_file.endswith(".mp4")
            file_size_gb = file_size / (1024 ** 3)
            scaled_timeout = max(ffmpeg_timeout, int(file_size_gb * 60) + 120)

            # Resolution-change split, or a size split whose overlap handoff
            # failed: remux in the background and restart via the live check
            # (short gap). Successful size overlaps never reach here.
            if split_requested and not stop_event.is_set():
                _spawn_background_remux(
                    raw_file, base_name, file_size,
                    start_wall, elapsed, stream_title,
                )
                skip_checking_status = True
                continue

            # Stream ended or user stopped — remux on this worker before looping
            if already_mp4:
                new_status = {
                    "status": "Processing...",
                    "detail": human_size(file_size),
                    "size": "", "time": "", "progress": 0,
                }
            else:
                new_status = {
                    "status": "Remuxing...",
                    "detail": human_size(file_size),
                    "size": "", "time": "", "progress": 0,
                }
                if scaled_timeout > ffmpeg_timeout:
                    logger.info(
                        f"Large file ({human_size(file_size)}) — remux timeout "
                        f"scaled to {scaled_timeout}s"
                    )
            if new_status != last_status:
                status_queue.put((channel_key, new_status))
                last_status = new_status.copy()

            success, mp4_size, error = process_finished_raw(
                raw_file, mp4_file, pending_dir, ffmpeg_path, logger,
                scaled_timeout, username, platform, start_wall, elapsed,
                stream_title, remux_sem=remux_sem,
            )

            if success:
                # Successful remux — reset bad-stream counters and crash backoff
                consecutive_small_remux_fails = 0
                _small_remux_backoff = SMALL_REMUX_BACKOFF_BASE
                _crash_backoff = CRASH_BACKOFF_BASE
                _consecutive_micro_frags = 0
                _micro_frag_backoff = MICRO_FRAG_BACKOFF_BASE

                # Track this segment as part of the current continuity group so
                # it can be stitched together with any sibling reconnect
                # segments once the session is known to be over.
                group_parts.append({
                    'mp4': mp4_file,
                    'meta': mp4_file.rsplit('.', 1)[0] + '.meta.json',
                    'start_wall': start_wall,
                    'elapsed': elapsed,
                    'title': stream_title,
                })

                new_status = {
                    "status": "Completed",
                    "detail": human_size(mp4_size),
                    "size": "", "time": "", "progress": 100,
                }
            else:
                logger.error(f"Remux failed: {error}")
                new_status = {"status": "Remux failed", "detail": error or "unknown", "size": "", "time": "", "progress": 0}

                # ── Bad-stream backoff (Bug #1 fix) ──────────────────────────
                # "output too small" means the stream is handing us stub/garbage
                # data that passes the raw min_file_size_mb check but produces a
                # worthless remux.  Delete the tiny mp4 artifact and back off
                # instead of hammering the server in a tight 5-second loop.
                if error == "output too small":
                    # (remux_to_mp4 already discarded its undersized .part; an MP4 of the same
                    # name that is there is an earlier, good recording and is left alone.)
                    # Move the raw .ts to PendingDeletion so it doesn't
                    # accumulate in the Recorded directory
                    try:
                        pending_path = os.path.join(pending_dir, os.path.basename(raw_file))
                        shutil.move(raw_file, pending_path)
                        logger.info(f"Moved bad raw .ts to PendingDeletion: {os.path.basename(raw_file)}")
                    except Exception:
                        pass

                    consecutive_small_remux_fails += 1
                    if consecutive_small_remux_fails >= SMALL_REMUX_FAIL_LIMIT:
                        # Stream is consistently serving garbage — treat as
                        # degraded/offline and apply a growing backoff so we
                        # don't keep hammering its CDN.
                        backoff = min(_small_remux_backoff, SMALL_REMUX_BACKOFF_MAX)
                        _small_remux_backoff = min(_small_remux_backoff * 2, SMALL_REMUX_BACKOFF_MAX)
                        logger.warning(
                            f"Stream has produced {consecutive_small_remux_fails} consecutive "
                            f"undersized recordings — treating as degraded, backing off {backoff}s"
                        )
                        new_status = {
                            "status": "Offline",
                            "detail": f"bad stream data, retry in {backoff}s",
                            "size": "", "time": "", "progress": 0,
                        }
                        if new_status != last_status:
                            status_queue.put((channel_key, new_status))
                            last_status = new_status.copy()
                        # Disable reconnect mode so normal offline polling resumes
                        reconnect_mode = False
                        _finalize_pending_group()
                        time.sleep(backoff)
                        continue

            if new_status != last_status:
                status_queue.put((channel_key, new_status))
                last_status = new_status.copy()

            time.sleep(5)

        except KeyboardInterrupt:
            logger.info("KeyboardInterrupt received — exiting")
            break
        except Exception as e:
            _reap_capture(proc, logger)
            _reap_capture(overlap_handoff.get("proc"), logger)
            if isinstance(e, OSError) and storage.is_drive_error(e, root_path):
                # The recordings drive went away under a recording. Not a crash: no long
                # back-off; the loop top picks the fallback folder (or waits) and carries on.
                logger.error(f"The recordings drive was lost while recording ({storage.classify(e)}) - "
                             f"{root_path}. Looking for it again in a few seconds.")
                status_queue.put((channel_key, {"status": "Error", "detail": "drive not available",
                                                "size": "", "time": "", "progress": 0}))
                time.sleep(5)
                continue
            logger.error(f"Worker crashed: {e}", exc_info=True)
            status_queue.put((channel_key, {"status": "Error", "detail": str(e)[:50], "size": "", "time": "", "progress": 0}))
            logger.warning(f"Worker restarting in {_crash_backoff}s (backoff)")
            time.sleep(_crash_backoff)
            _crash_backoff = min(_crash_backoff * 2, CRASH_BACKOFF_MAX)

    _reap_capture(proc, logger)
    _reap_capture(overlap_handoff.get("proc"), logger)

    # Finish any size-split remux still running, then stitch reconnect
    # segments from the current session.
    _join_background_remuxes()
    _finalize_pending_group()

    if handed_back:
        status_queue.put((channel_key, {
            "status": "Offline", "detail": "idle",
            "size": "", "time": "", "progress": 0, "event": "worker_done"}))

    logger.info("Worker STOPPED")

