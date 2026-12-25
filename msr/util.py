"""Shared helpers: paths, cookies, logging, process control, validation."""
import configparser
import datetime
import hashlib
import json
import logging
import os
import random
import re
import shutil
import signal
import subprocess
import sys
import tempfile
import threading
import time
import traceback
import urllib.request

from msr import deps
from msr.nowindow import no_window_kwargs
from msr.deps import (
    HAS_DENO, HAS_PSUTIL,
    HAS_STREAMLINK, HAS_YTDLP, psutil,
)

# ────────────────────────────────────────────────
#          Constants & Helpers
# ────────────────────────────────────────────────

PENDING_DELETION_FOLDER = "PendingDeletion"

# Channel keys are either a bare Kick name or ``platform:rest``.
# Kick is never stored with a prefix — a colon in a Kick name used to be
# treated as a platform directory (``..\..\Users\Public:out``).
KNOWN_PLATFORMS = frozenset({
    "kick", "twitch", "youtube", "rumble", "tiktok", "fishtank", "custom",
})
_PREFIXED_PLATFORMS = frozenset(KNOWN_PLATFORMS - {"kick"})
_UNSAFE_NAME_CHARS = set(' \t\n\r<>"|?*:/\\')

# How many directory entries to count when several case-variants of one folder exist.
# Enough that a nearly empty Linux sibling loses to the Windows-era tree, and small
# enough that the choice stays a short scandir (it runs when a recording starts, not
# on the library scan).
_DIR_WEIGHT_CAP = 2000


def linux_reuses_dir_case(platform: str | None = None) -> bool:
    """Linux creates a second folder when only the case differs. Windows (and the
    usual macOS volume) does not, so the spelled path is already the existing one.

    ``platform`` defaults to this process. Tests pass ``"win32"`` so the Windows
    answer is checked on Linux too."""
    if platform is None:
        platform = sys.platform
    return platform.startswith("linux")


def _split_parts(parts) -> list[str]:
    out = []
    for part in parts:
        for piece in str(part).replace("\\", "/").split("/"):
            if piece not in ("", "."):
                out.append(piece)
    return out


def _dir_inode(path: str):
    try:
        st = os.lstat(path)
    except OSError:
        return None
    if not getattr(st, "st_ino", 0):
        return None
    return (st.st_dev, st.st_ino)


def matching_dirs(parent: str, name: str) -> list[str]:
    """Real child directories of ``parent`` whose name matches ``name`` ignoring case.

    Symlinks are skipped. The same directory inode is returned once. Nothing is created.
    A case-insensitive volume has at most one match; a case-sensitive one can have several
    (``processed`` and ``Processed``)."""
    if not parent or not name or not os.path.isdir(parent):
        return []
    want = name.lower()
    found = []
    seen = set()
    try:
        with os.scandir(parent) as it:
            for entry in it:
                if entry.name.lower() != want:
                    continue
                try:
                    if entry.is_symlink() or not entry.is_dir(follow_symlinks=False):
                        continue
                    st = entry.stat(follow_symlinks=False)
                except OSError:
                    continue
                ident = (st.st_dev, st.st_ino) if getattr(st, "st_ino", 0) else None
                if ident is not None:
                    if ident in seen:
                        continue
                    seen.add(ident)
                found.append(entry.path)
    except OSError:
        return []
    return found


def _dir_weight(path: str, cap: int = _DIR_WEIGHT_CAP) -> int:
    """How full a directory looks, counting entries (not following links) up to ``cap``."""
    n = 0
    stack = [path]
    seen = set()
    while stack and n < cap:
        current = stack.pop()
        ident = _dir_inode(current)
        if ident is not None:
            if ident in seen:
                continue
            seen.add(ident)
        try:
            with os.scandir(current) as it:
                for entry in it:
                    n += 1
                    if n >= cap:
                        return n
                    try:
                        if entry.is_dir(follow_symlinks=False) and not entry.is_symlink():
                            stack.append(entry.path)
                    except OSError:
                        pass
        except OSError:
            break
    return n


def prefer_dir(paths: list[str], requested: str) -> str:
    """The directory to keep using when several case-variants exist.

    The one that already holds more files wins, so new recordings join the old tree
    instead of the nearly empty sibling Linux created. A tie prefers the all-lowercase
    name (what Windows wrote) and then the exact spelling."""
    if not paths:
        raise ValueError("prefer_dir needs a directory")
    if len(paths) == 1:
        return paths[0]

    def key(path: str):
        base = os.path.basename(path)
        return (_dir_weight(path), base == requested.lower() and base != requested,
                base == requested, base.lower())

    return max(paths, key=key)


def reuse_dir(parent: str, name: str, *, reuse: bool | None = None) -> str:
    """``parent/name``, or on Linux an existing child whose name matches ignoring case.

    Does not create anything. When no child matches, the spelled path is returned so the
    caller can create it with today's name. Windows always returns the spelled path: the
    volume already treats ``Processed`` and ``processed`` as one folder."""
    if reuse is None:
        reuse = linux_reuses_dir_case()
    if not reuse or not parent or not name:
        return os.path.join(parent, name)
    found = matching_dirs(parent, name)
    if not found:
        return os.path.join(parent, name)
    return prefer_dir(found, name)


def reuse_path(parent: str, *parts: str, reuse: bool | None = None) -> str:
    """Join ``parts`` under ``parent``, reusing an existing directory at each step on Linux."""
    path = parent
    for piece in _split_parts(parts):
        path = reuse_dir(path, piece, reuse=reuse)
    return path


def layout_bases(root: str, *, reuse: bool | None = None) -> tuple[str, str, str]:
    """(Recorded, Processed, PendingDeletion) under ``root``, existing case reused on Linux."""
    return (reuse_dir(root, "Recorded", reuse=reuse),
            reuse_dir(root, "Processed", reuse=reuse),
            reuse_dir(root, PENDING_DELETION_FOLDER, reuse=reuse))


def channel_record_dirs(root: str, platform: str, username_dir: str, *,
                        reuse: bool | None = None) -> tuple[str, str, str]:
    """Where one channel's raw file, finished file and PendingDeletion copy go.

    On Linux each existing folder whose name matches ignoring case is reused, so a tree
    that Windows created as ``processed/kick/alice`` keeps receiving files. A folder that
    does not exist yet keeps the spelled name (``Recorded``, ``Processed``, …)."""
    recorded, processed, pending = layout_bases(root, reuse=reuse)
    return (reuse_path(recorded, platform, username_dir, reuse=reuse),
            reuse_path(processed, platform, username_dir, reuse=reuse),
            reuse_path(pending, platform, username_dir, reuse=reuse))


def recorded_scan_bases(root: str, primary: str, *, reuse: bool | None = None) -> list[str]:
    """Raw-file folders to read. Windows: ``primary`` only. Linux: ``primary`` and every
    other case variant of ``Recorded`` that exists. Nothing is created.

    ``reuse=False`` is the Windows answer and ``reuse=True`` is the Linux answer.
    The default follows :func:`linux_reuses_dir_case`."""
    if reuse is None:
        reuse = linux_reuses_dir_case()
    ordered = []
    seen = set()
    candidates = [primary] if primary else []
    if root and reuse:
        candidates.extend(matching_dirs(root, "Recorded"))
    for path in candidates:
        if not path:
            continue
        key = os.path.normcase(os.path.abspath(path))
        if key in seen:
            continue
        seen.add(key)
        ordered.append(path)
    return ordered


def read_layout_paths(root: str, *parts: str, reuse: bool | None = None) -> list[str]:
    """Existing directories matching ``parts`` case-insensitively.

    Windows returns the single spelled path (the volume has one folder either way), which
    is what callers already joined. Linux returns every real match so a lowercase tree is
    not invisible, or the spelled path when nothing is there yet. Nothing is created.

    ``reuse=False`` is the Windows answer and ``reuse=True`` is the Linux answer.
    The default follows :func:`linux_reuses_dir_case`."""
    flat = _split_parts(parts)
    spelled = os.path.join(root, *flat) if root else ""
    if not root:
        return []
    if reuse is None:
        reuse = linux_reuses_dir_case()
    if not reuse:
        return [spelled]
    current = [root]
    for piece in flat:
        nxt = []
        seen = set()
        for parent in current:
            for path in matching_dirs(parent, piece):
                key = os.path.normcase(os.path.abspath(path))
                if key not in seen:
                    seen.add(key)
                    nxt.append(path)
        if not nxt:
            return [spelled]
        current = nxt
    return current or [spelled]


def validate_startup(config, allow_missing_ffmpeg=False):
    """Validate dependencies and config at startup.

    Returns (errors: list[str], warnings: list[str]).
    Errors are fatal — the program cannot work.  Warnings are non-fatal
    but the user should be aware.  When *allow_missing_ffmpeg* is True
    (GUI mode), a missing ffmpeg is downgraded to a warning so the window
    still opens and the user can point Options -> ffmpeg at the binary.
    """
    errors = []
    warnings = []
    warnings.extend(getattr(config, 'coerce_warnings', None) or [])

    # ── Required dependencies ──
    # ffmpeg: honour [Advanced] ffmpeg_path (the worker runs exactly that), so a configured
    # path is enough even when ffmpeg is not on PATH.
    ffmpeg_path = (config.get('Advanced', 'ffmpeg_path', fallback='ffmpeg') or 'ffmpeg').strip() or 'ffmpeg'
    if deps.configure_ffmpeg(ffmpeg_path) is None:
        if ffmpeg_path == 'ffmpeg':
            install_hint = (
                "  Windows: winget install Gyan.FFmpeg  (or https://ffmpeg.org/download.html)\n"
                if os.name == 'nt' else
                "  Linux: sudo apt install ffmpeg  (or use your distro's package manager)\n"
            )
            msg = (
                "ffmpeg not found in PATH.  ffmpeg is required for remuxing recordings and clips.\n"
                f"{install_hint}"
                "  Or set ffmpeg_path in Options -> Other -> ffmpeg (or [Advanced] in config.ini)"
            )
        else:
            msg = (
                f"ffmpeg did not run from the configured ffmpeg_path.\n"
                f"  Current value: {ffmpeg_path}\n"
                "  Fix ffmpeg_path in Options -> Other -> ffmpeg (or [Advanced] in config.ini), "
                "or install ffmpeg and set it back to: ffmpeg"
            )
        (warnings if allow_missing_ffmpeg else errors).append(msg)
    else:
        ffprobe_path = ffprobe_from_ffmpeg(ffmpeg_path)
        if not deps.check_ffprobe(ffprobe_path):
            warnings.append(
                f"ffprobe did not run ({ffprobe_path}).  Clips, previews and stream info need "
                "it; it normally sits next to ffmpeg."
            )

    if not HAS_YTDLP:
        warnings.append(
            "yt-dlp not found in PATH.  YouTube, Rumble, TikTok, and custom URL "
            "recording will not work.\n"
            "  Install: pip install \"yt-dlp[default]\""
        )

    if not HAS_STREAMLINK:
        warnings.append(
            "streamlink not found in PATH.  Kick and Twitch recording will not work.\n"
            "  Install: pip install streamlink"
        )

    # ── Config validation ──
    streams_dir = config.get('Paths', 'streams_dir')

    # Check if streams_dir drive exists (Windows)
    if os.name == 'nt' and len(streams_dir) >= 2 and streams_dir[1] == ':':
        drive = streams_dir[:3]  # e.g. "E:\"
        if not os.path.exists(drive):
            errors.append(
                f"Drive '{drive}' does not exist.  Check streams_dir in config.ini.\n"
                f"  Current value: {streams_dir}"
            )

    # Try to create streams_dir (catches permission errors early)
    if not errors:  # only if drive exists
        try:
            os.makedirs(streams_dir, exist_ok=True)
        except PermissionError:
            errors.append(
                f"Permission denied creating '{streams_dir}'.\n"
                f"  Check that you have write access to this location."
            )
        except OSError as e:
            errors.append(f"Cannot create streams directory '{streams_dir}': {e}")

    # Numeric keys are coerced to defaults in Config._coerce_values before
    # this runs. 0 remains a documented "off" for time limit / split / quota.
    try:
        max_hours = config.getfloat('Recording', 'max_record_hours', fallback=12.0)
        if max_hours is not None and max_hours <= 0:
            warnings.append("max_record_hours is <= 0 — recordings will have no time limit")
    except (ValueError, TypeError, configparser.Error):
        pass

    try:
        max_size = config.getfloat('Recording', 'max_file_size_gb', fallback=8.0)
        if max_size == 0:
            warnings.append("max_file_size_gb is 0 — file size splitting is disabled")
    except (ValueError, TypeError, configparser.Error):
        pass

    try:
        min_space = config.getfloat('Recording', 'min_disk_space_gb', fallback=5.0)
        if min_space == 0:
            warnings.append("min_disk_space_gb is 0 — disk space quota check is disabled")
    except (ValueError, TypeError, configparser.Error):
        pass

    # Check channels file
    channels_file = config.get('Paths', 'channels_file')
    if not os.path.exists(channels_file):
        warnings.append(
            f"Channels file '{channels_file}' not found — will be created on first use.\n"
            "  Add channels in the GUI or with: python msr_ctl.py add NAME"
        )
    else:
        try:
            with open(channels_file, 'r') as f:
                data = json.load(f)
            if not isinstance(data, list):
                warnings.append(f"'{channels_file}' should contain a JSON array, e.g. [\"twitch:zackrawrr\", \"betty-fae\"]")
            elif len(data) == 0:
                warnings.append("No channels configured.  Add channels in the GUI or with: python msr_ctl.py add NAME")
        except json.JSONDecodeError as e:
            warnings.append(f"'{channels_file}' contains invalid JSON: {e}")

    # ── Optional dependency notes ──
    if not HAS_PSUTIL:
        warnings.append("psutil not installed — process cleanup may be less reliable.  Install: pip install psutil")

    if not HAS_DENO:
        # Only warn if YouTube channels are actually enabled — no point warning users
        # who record Twitch/Kick only.
        youtube_enabled = False
        channels_file = config.get('Paths', 'channels_file')
        if os.path.exists(channels_file):
            try:
                with open(channels_file, 'r') as f:
                    ch_data = json.load(f)
                # A bare name is a Kick channel, not YouTube.
                records, _skipped = coerce_channel_records(ch_data)
                youtube_enabled = any(
                    rec["enabled"] and (parse_channel_key(rec["name"]) or ("",))[0] == "youtube"
                    for rec in records
                )
            except Exception:
                pass
        if youtube_enabled:
            warnings.append(
                "Deno not found in PATH — YouTube n-challenge solving will be degraded.\n"
                "  Without Deno, yt-dlp cannot solve YouTube's JS challenge, which may cause\n"
                "  recordings to drop out every ~15s as YouTube serves short-lived stream URLs.\n"
                "  Install Deno: https://deno.com  (then restart MSR)"
            )

    return errors, warnings


def _unsafe_channel_name(name):
    """True if *name* cannot be a Kick/Twitch/… folder component."""
    if not name or name in (".", ".."):
        return True
    if name.startswith("//") or name.startswith("\\\\"):
        return True
    if any(c in _UNSAFE_NAME_CHARS for c in name):
        return True
    if "\x00" in name:
        return True
    return False


def parse_channel_key(channel_key):
    """Return ``(platform, name)`` or ``None`` if the key is unknown or unsafe.

    Kick keys are a bare name (no prefix). Everything else is
    ``platform:rest``. Unknown prefixes, ``file:`` custom URLs, and path
    metacharacters in names are rejected so they cannot become directory
    components.
    """
    if not isinstance(channel_key, str):
        return None
    key = channel_key.strip()
    if not key:
        return None
    if key.startswith("custom:"):
        url = key.split(":", 1)[1].strip()
        if not (url.startswith("http://") or url.startswith("https://")):
            return None
        if len(url) > 500:
            return None
        return "custom", url
    if ":" in key:
        platform, name = key.split(":", 1)
        platform = platform.lower().strip()
        name = name.strip()
        if platform not in _PREFIXED_PLATFORMS:
            return None
        if _unsafe_channel_name(name) or len(name) > 100:
            return None
        return platform, name
    if _unsafe_channel_name(key) or len(key) > 100:
        return None
    return "kick", key


def channel_dedupe_key(channel_key):
    """Key two channel entries collide on: Kick/Twitch names are case-insensitive, and
    Windows folds case and trailing dots/spaces, so ``Foo``, ``foo`` and ``foo.`` are one
    channel (one folder). Other platforms compare exactly."""
    parsed = parse_channel_key(channel_key) if isinstance(channel_key, str) else None
    if parsed and parsed[0] in ("kick", "twitch"):
        return f"{parsed[0]}:{parsed[1].rstrip('. ').lower()}"
    return channel_key


def coerce_channel_records(loaded):
    """Normalize a channels.json list to ``({name, enabled}, …)``.

    Drops entries whose keys fail ``parse_channel_key`` (unknown platform,
    Kick name with ``:``, ``file:`` URL, path traversal). Returns
    ``(records, skipped_names)``.
    """
    records = []
    skipped = []
    seen = set()
    if not isinstance(loaded, list):
        return records, skipped
    for item in loaded:
        enabled = True
        if isinstance(item, str):
            name = item
        elif isinstance(item, dict) and "name" in item:
            name = item["name"]
            enabled = item.get("enabled", True)
        elif isinstance(item, list) and len(item) >= 1 and isinstance(item[0], str):
            name = item[0]
        else:
            continue
        if not isinstance(name, str):
            continue
        if parse_channel_key(name) is None:
            skipped.append(name)
            continue
        if channel_dedupe_key(name) in seen:
            skipped.append(name)
            continue
        seen.add(channel_dedupe_key(name))
        record = {"name": name, "enabled": bool(enabled)}
        if isinstance(item, dict):
            # Absent means off, and off is not written back. An old channels.json
            # loads unchanged and nothing starts uploading until a channel opts in.
            from msr.telegram_queue import telegram_of
            upload, topic = telegram_of(item)
            if upload:
                record["telegram_upload"] = True
            if topic:
                record["telegram_topic"] = topic
        records.append(record)
    return records, skipped


def validate_channel_name(name, platform, existing_channels):
    """Validate a channel name before adding.

    Returns (is_valid: bool, error_message: str | None).
    """
    if not name:
        return False, "Channel name cannot be empty."

    platform = (platform or "").lower().strip()
    if platform not in KNOWN_PLATFORMS:
        return False, f"Unknown platform '{platform}'."

    # Custom platform: user MUST paste a full URL
    if platform == "custom":
        if not (name.startswith('http://') or name.startswith('https://')):
            return False, "Custom channels require a full URL.\n  Example: https://rumble.com/some-stream.html"
        if len(name) > 500:
            return False, "URL is too long (max 500 characters)."
        if not HAS_YTDLP:
            return False, "Custom URLs require yt-dlp, which is not installed.\n  Install: pip install yt-dlp"
        # Check duplicate
        ch_key = f"custom:{name}"
        if ch_key in existing_channels:
            return False, "This URL is already in the list."
        return True, None

    if len(name) > 100:
        return False, "Channel name is too long (max 100 characters)."

    # Check for obviously invalid characters. Colon is included so a Kick
    # name cannot be split into a fake platform directory on load.
    invalid_chars = set(' \t\n\r<>"|?*:/\\')
    found = invalid_chars & set(name)
    if found:
        return False, f"Channel name contains invalid characters: {', '.join(repr(c) for c in found)}"

    if name in (".", ".."):
        return False, "Channel name is not a valid folder name."

    # Check for URL pasting (common mistake — except for custom platform)
    if name.startswith('http://') or name.startswith('https://'):
        return False, "Paste just the channel name, not the full URL.\n  Example: 'asmongold' instead of 'https://kick.com/asmongold'\n\n  For arbitrary URLs, select 'custom' as the platform."

    # Build full channel key and check for duplicate
    ch_key = f"{platform}:{name}" if platform != "kick" else name
    if ch_key in existing_channels or channel_dedupe_key(ch_key) in {
            channel_dedupe_key(k) for k in existing_channels}:
        return False, f"'{ch_key}' is already in the list."

    # Platform-specific tool requirements
    if platform in ("kick", "twitch") and not HAS_STREAMLINK:
        return False, (
            f"Cannot add {platform.title()} channels — streamlink is not installed.\n"
            "  Install: pip install streamlink"
        )

    if platform in ("youtube", "rumble", "tiktok") and not HAS_YTDLP:
        return False, (
            f"Cannot add {platform.title()} channels — yt-dlp is not installed.\n"
            "  Install: pip install \"yt-dlp[default]\""
        )

    if platform == "fishtank":
        from msr.platforms import FishtankAuth, is_known_fishtank_camera
        if not is_known_fishtank_camera(name):
            known = ", ".join(sorted(
                k for k in FishtankAuth.CAMERA_ALIASES
                if not k[-1].isdigit()
            )[:20])
            return False, (
                f"Unknown fishtank camera '{name}'.\n"
                f"  Known names: {known}, …\n"
                f"  Or paste the raw stream id from GET /v1/live-streams "
                f"(e.g. director-as-seen-on, dirc-5). Room names change every season."
            )
        ch_key = f"fishtank:{name}"
        if ch_key in existing_channels:
            return False, f"'{ch_key}' is already in the list."

    return True, None


def human_size(size_bytes):
    """Convert bytes to human-readable format."""
    for unit in ['B', 'KiB', 'MiB', 'GiB']:
        if size_bytes < 1024:
            return f"{size_bytes:.1f} {unit}"
        size_bytes /= 1024
    return f"{size_bytes:.1f} TiB"


def format_elapsed(seconds):
    """Format elapsed time in H:MM:SS or M:SS format."""
    if seconds < 0:
        return "???"
    h = int(seconds // 3600)
    m = int((seconds % 3600) // 60)
    s = int(seconds % 60)
    if h > 0:
        return f"{h:d}:{m:02d}:{s:02d}"
    return f"{m:d}:{s:02d}"


def text_progress_bar(percentage, width=10):
    """Create a text-based progress bar."""
    filled = int(width * percentage / 100)
    bar = "█" * filled + "░" * (width - filled)
    return f"[{bar}] {int(percentage)}%"


def jittered_sleep(base_seconds, jitter_pct=20):
    """Return a sleep duration with random jitter applied.

    Example: base=180s, jitter_pct=20 → random value in [144, 216].
    This prevents synchronized request bursts when monitoring multiple channels.
    """
    jitter_fraction = jitter_pct / 100.0
    low = base_seconds * (1 - jitter_fraction)
    high = base_seconds * (1 + jitter_fraction)
    return random.uniform(low, high)


def interruptible_sleep(seconds, wake_event, stop_event=None):
    """Sleep for up to `seconds`, but wake immediately if wake_event is set.

    Used by the offline/error/reconnect wait paths so the GUI's "Check Now"
    can short-circuit a long poll timer.  Waits in short slices so a global
    stop is also noticed promptly instead of blocking out the full sleep.

    Returns True if woken early by wake_event (manual check requested),
    False on a normal timeout or stop.
    """
    deadline = time.monotonic() + seconds
    while True:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            return False
        if stop_event is not None and stop_event.is_set():
            return False
        # Wait in ≤2s slices so stop_event stays responsive
        if wake_event.wait(timeout=min(remaining, 2.0)):
            wake_event.clear()
            return True


def check_disk_space(path, min_gb=5.0):
    """Return ``(has_enough, free_gb)``.

    ``free_gb`` is ``None`` when usage could not be measured but the path
    is still writable. ``has_enough`` is False when free space is below
    *min_gb*, or when the path cannot be written (fail closed — a
    permission/path error must not keep recording until the volume fills).
    """
    try:
        stat = shutil.disk_usage(path)
        free_gb = stat.free / (1024**3)
        return free_gb >= min_gb, free_gb
    except Exception as e:
        logging.error(f"Failed to check disk space: {e}")
        try:
            os.makedirs(path, exist_ok=True)
            probe = os.path.join(path, ".msr_write_probe")
            with open(probe, "wb") as fh:
                fh.write(b"ok")
            try:
                os.remove(probe)
            except OSError:
                pass
            logging.warning(
                "Could not read free space; streams directory is writable — "
                "continuing without a quota check"
            )
            return True, None
        except Exception as write_err:
            logging.error(
                f"streams directory is not writable ({write_err}) — pausing"
            )
            return False, 0


def ffprobe_from_ffmpeg(ffmpeg_path):
    """Return the ffprobe binary that lives next to *ffmpeg_path*.

    ffmpeg and ffprobe ship as a pair. A configured ``C:\\ffmpeg\\bin\\ffmpeg.exe``
    must use that folder's ffprobe — ``str.replace("ffmpeg", "ffprobe")`` would
    also rewrite the directory name.
    """
    ffmpeg_path = (ffmpeg_path or "ffmpeg").strip() or "ffmpeg"
    directory = os.path.dirname(ffmpeg_path)
    use_exe = ffmpeg_path.lower().endswith(".exe") or (os.name == "nt" and not directory)
    name = "ffprobe.exe" if use_exe else "ffprobe"
    if directory:
        return os.path.join(directory, name)
    return name


# ── GitHub repository for version checks ──
# Update these before publishing to GitHub
GITHUB_OWNER = "ManletPride"   # ← Author's GitHub username
GITHUB_REPO = "Multi-Stream-Recorder"   # ← GitHub repo name


def version_key(v):
    """Sort key for release tags: ``3.2b`` < ``3.2b2`` < ``3.2`` == ``3.2.0`` < ``3.10``.

    A pre-release (any suffix after the numbers: ``b``, ``rc1``, ``-beta.2``) sorts
    before its final release, so someone on a beta is offered the final.
    """
    m = re.match(r'\s*[vV]?(\d+(?:\.\d+)*)(.*)$', str(v or ''))
    if not m:
        return ((0,), 1, '', ())
    nums = tuple(int(n) for n in m.group(1).split('.'))
    while len(nums) > 1 and nums[-1] == 0:
        nums = nums[:-1]
    rest = m.group(2).strip().lstrip('-._').lower()
    if not rest:
        return (nums, 1, '', ())
    tag = re.match(r'[a-z]*', rest).group(0)
    return (nums, 0, tag, tuple(int(n) for n in re.findall(r'\d+', rest)))


def check_for_updates(current_version, callback=None):
    """Check GitHub releases for a newer version.  Runs in a background thread.

    Completely non-blocking and failure-safe.  If the check fails for ANY
    reason (no internet, 404, timeout, rate-limited, JSON error), it silently
    does nothing.

    Args:
        current_version: The running version string (e.g. "3.2b")
        callback: Optional function(latest_tag, release_url, zipball_url)
                  called if a newer version is found. A 2-arg callback is
                  still accepted. The GUI schedules work with root.after.
    """
    def _check():
        try:
            url = f"https://api.github.com/repos/{GITHUB_OWNER}/{GITHUB_REPO}/releases/latest"
            req = urllib.request.Request(url, headers={
                'Accept': 'application/vnd.github+json',
                'User-Agent': f'MultiStreamRecorder/{current_version}',
            })

            from msr.tls import https_context
            with urllib.request.urlopen(req, timeout=10, context=https_context()) as resp:
                data = json.loads(resp.read().decode('utf-8'))

            latest_tag = data.get('tag_name', '').lstrip('vV')
            release_url = data.get('html_url', '')
            zipball_url = data.get('zipball_url', '') or ''

            if not latest_tag or not release_url:
                return

            current_t = version_key(current_version)
            latest_t = version_key(latest_tag)

            if latest_t > current_t and callback:
                try:
                    callback(latest_tag, release_url, zipball_url)
                except TypeError:
                    callback(latest_tag, release_url)

        except Exception:
            pass  # silently ignore ALL failures

    t = threading.Thread(target=_check, daemon=True, name="version-check")
    t.start()


def application_dir():
    """Directory of the user-facing script (or the project root).

    ``__file__`` inside this package is ``msr/util.py``, so cookies.txt sitting
    next to ``Multi-Stream-Recorder.py`` would be missed without this.
    """
    main_file = getattr(sys.modules.get("__main__"), "__file__", None)
    if main_file:
        return os.path.dirname(os.path.abspath(main_file))
    return os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def find_cookies_file(config):
    """Locate a cookies.txt file.  Checks config value first, then common locations."""
    explicit = config.get('Paths', 'cookies_file', fallback='')
    if explicit and os.path.isfile(explicit):
        return explicit
    streams_dir = config.get('Paths', 'streams_dir')
    for candidate in [
        os.path.join(streams_dir, 'cookies.txt'),
        os.path.join(application_dir(), 'cookies.txt'),
    ]:
        if os.path.isfile(candidate):
            return candidate
    return None


def validate_cookies(cookies_path):
    """Parse and validate a Netscape-format cookies.txt file.

    Returns a dict with:
        'valid': bool — file exists and has valid cookie lines
        'path': str — resolved path
        'domains': list[str] — unique domains found
        'total_cookies': int — number of cookie entries
        'auth_expiry': datetime | None — soonest expiry among auth cookies
        'has_expired_auth': bool — True if critical auth cookies have expired
        'expired_domains': list[str] — domains with expired auth cookies
        'warnings': list[str] — human-readable issues
    """
    result = {
        'valid': False, 'path': cookies_path or '', 'domains': [],
        'total_cookies': 0, 'auth_expiry': None, 'has_expired_auth': False,
        'expired_domains': [], 'warnings': [],
    }
    if not cookies_path or not os.path.isfile(cookies_path):
        result['warnings'].append("No cookies.txt file found")
        return result

    # Auth cookies that actually matter for stream access.
    # Only these affect the indicator color and "expires in Xd" display.
    AUTH_COOKIES = {
        # Twitch
        'auth-token', 'api_token', 'login', 'persistent',
        # YouTube (logged-in features)
        'VISITOR_INFO1_LIVE', 'VISITOR_PRIVACY_METADATA',
        '__Secure-ROLLOUT_TOKEN', '__Secure-1PSID', '__Secure-3PSID',
        'SID', 'HSID', 'SSID', 'APISID', 'SAPISID', 'LOGIN_INFO',
        # Kick
        'session_token', 'cookie_preferences_set_v1',
        # Fansly
        'f-s-c',
        # Chaturbate
        'sbr',
        # Rumble
        'a_s',
        # Fishtank
        'sb-wcsaaupukpdmqdjcgaoo-auth-token',
        # TikTok
        'sessionid', 'sessionid_ss', 'sid_tt', 'sid_guard',
    }

    now = time.time()
    domains = set()
    meaningful_domains = set()   # domains with at least one non-zero-expiry cookie
    expired_auth_domains = set()
    auth_earliest = None
    count = 0
    has_netscape_header = False

    try:
        with open(cookies_path, 'r', encoding='utf-8', errors='replace') as f:
            for line in f:
                line = line.strip()
                if line.startswith('# Netscape HTTP Cookie File') or line.startswith('# HTTP Cookie File'):
                    has_netscape_header = True
                    continue
                if not line:
                    continue
                # HttpOnly cookies are prefixed '#HttpOnly_' in the Netscape format —
                # strip the prefix so the line parses normally.  Plain comments skip.
                if line.startswith('#HttpOnly_'):
                    line = line[len('#HttpOnly_'):]
                elif line.startswith('#'):
                    continue

                parts = line.split('\t')
                if len(parts) < 7:
                    continue  # skip malformed lines

                domain = parts[0].lstrip('.')
                cookie_name = parts[5] if len(parts) > 5 else ''
                try:
                    expiry = int(parts[4])
                except (ValueError, IndexError):
                    expiry = 0

                domains.add(domain)
                count += 1

                # A domain only counts as "meaningful" (green dot) if it has at least
                # one cookie with a real expiry — expiry=0 means a session/tracking
                # cookie that any anonymous visit produces (e.g. yt-dlp writing back
                # "country=us"), which has no authentication value.
                if expiry > 0:
                    meaningful_domains.add(domain)

                # Only track expiry for auth cookies (session=0 is ignored)
                if expiry > 0 and cookie_name in AUTH_COOKIES:
                    if expiry < now:
                        expired_auth_domains.add(domain)
                    elif auth_earliest is None or expiry < auth_earliest:
                        auth_earliest = expiry

        result['total_cookies'] = count
        result['domains'] = sorted(domains)
        result['meaningful_domains'] = sorted(meaningful_domains)
        result['expired_domains'] = sorted(expired_auth_domains)
        result['has_expired_auth'] = len(expired_auth_domains) > 0

        if auth_earliest:
            result['auth_expiry'] = datetime.datetime.fromtimestamp(auth_earliest)

        if count == 0:
            result['warnings'].append("cookies.txt exists but contains no valid cookie entries")
        elif not has_netscape_header:
            result['warnings'].append("cookies.txt missing Netscape header — may not work with yt-dlp")
            result['valid'] = count > 0
        else:
            result['valid'] = True

        if expired_auth_domains:
            domains_str = ", ".join(list(expired_auth_domains)[:3])
            result['warnings'].append(f"Expired auth cookies for: {domains_str}")

            if any('youtube' in d for d in expired_auth_domains):
                result['warnings'].append("YouTube auth cookies expired — may cause 403/503 errors")
            if any('kick' in d for d in expired_auth_domains):
                result['warnings'].append("Kick auth cookies expired — may affect stream detection")
            if any('twitch' in d for d in expired_auth_domains):
                result['warnings'].append("Twitch auth cookies expired — subscriber-only streams may fail")

    except Exception as e:
        result['warnings'].append(f"Failed to read cookies file: {e}")

    return result


def get_cookie_domain_for_channel(channel_key):
    """Return the cookie domain to match for a given channel key.

    Examples:
        'twitch:saruei'                          → 'twitch.tv'
        'youtube:@OhDough'                       → 'youtube.com'
        'xqc'  (bare Kick name)                  → 'kick.com'
        'tiktok:somecreator'                     → 'tiktok.com'
        'custom:https://fansly.com/live/YuukoVT' → 'fansly.com'
        'custom:https://chaturbate.com/alice/'   → 'chaturbate.com'
    """
    from urllib.parse import urlparse
    if channel_key.startswith('twitch:'):
        return 'twitch.tv'
    elif channel_key.startswith('youtube:'):
        return 'youtube.com'
    elif channel_key.startswith('fishtank:'):
        return 'fishtank.live'
    elif channel_key.startswith('tiktok:'):
        return 'tiktok.com'
    elif channel_key.startswith('rumble:'):
        return 'rumble.com'
    elif channel_key.startswith('custom:'):
        url = channel_key.split(':', 1)[1]
        try:
            host = (urlparse(url).hostname or '').lower()
            if host.startswith('www.'):
                host = host[4:]
            return host  # e.g. 'fansly.com', 'chaturbate.com', 'rumble.com'
        except Exception:
            return None
    else:
        return 'kick.com'  # bare name = Kick


# Cookie status constants
COOKIE_STATUS_PRESENT = 'present'   # valid, non-expired cookie found
COOKIE_STATUS_MISSING = 'missing'   # no cookie for this domain at all
COOKIE_STATUS_EXPIRED = 'expired'   # domain present but auth cookie expired
COOKIE_STATUS_UNKNOWN = 'unknown'   # can't determine (no cookies file, etc.)

# which theme token colours the cookie dot for each status (msr/themes.py has the colours)
COOKIE_DOT_TOKENS = {
    COOKIE_STATUS_PRESENT: 'ok',
    COOKIE_STATUS_MISSING: 'error',
    COOKIE_STATUS_EXPIRED: 'warn',
    COOKIE_STATUS_UNKNOWN: 'muted',
}


def get_cookie_status_for_channel(channel_key, cookie_info):
    """Return one of the COOKIE_STATUS_* constants for this channel."""
    if not cookie_info or not cookie_info.get('valid'):
        return COOKIE_STATUS_UNKNOWN
    target = get_cookie_domain_for_channel(channel_key)
    if not target:
        return COOKIE_STATUS_UNKNOWN

    def _matches(cookie_domain, target_domain):
        return cookie_domain == target_domain or cookie_domain.endswith('.' + target_domain)

    domains = cookie_info.get('domains', [])
    meaningful_domains = cookie_info.get('meaningful_domains', domains)  # fallback for old cache
    expired_domains = cookie_info.get('expired_domains', [])

    # A domain in `domains` but not `meaningful_domains` only has expiry=0 cookies
    # (anonymous tracking cookies written by yt-dlp) — treat as missing.
    if not any(_matches(d, target) for d in meaningful_domains):
        return COOKIE_STATUS_MISSING
    if any(_matches(d, target) for d in expired_domains):
        return COOKIE_STATUS_EXPIRED
    return COOKIE_STATUS_PRESENT


def extract_domain_from_url(url):
    """Extract a clean domain name from a URL for use as a folder/display name.

    Example: 'https://www.rumble.com/some-stream' → 'rumble'
    """
    try:
        from urllib.parse import urlparse
        parsed = urlparse(url)
        host = parsed.hostname or ''
        # Strip www. and common TLDs for a clean name
        host = host.lower().replace('www.', '')
        # Use the main domain part (e.g. 'rumble' from 'rumble.com')
        parts = host.split('.')
        if len(parts) >= 2:
            return parts[-2]  # e.g. 'rumble' from 'rumble.com'
        return host or 'custom'
    except Exception:
        return 'custom'


def parse_custom_url(url):
    """Parse a custom URL into (platform_name, channel_name) for display.

    Tries to extract the site brand and the username/channel from the path.
    Falls back gracefully to ('unknown', 'unknown') for unparseable URLs.

    Examples:
        'https://chaturbate.com/tatumwest0/'     → ('chaturbate', 'tatumwest0')
        'https://odysee.com/@SomeChannel:5/live' → ('odysee', 'SomeChannel')
        'https://example.com/stream.m3u8'        → ('example', 'unknown')
    """
    try:
        from urllib.parse import urlparse
        parsed = urlparse(url)
        host = (parsed.hostname or '').lower().replace('www.', '')

        # Platform = main domain name (e.g. 'chaturbate' from 'chaturbate.com')
        host_parts = host.split('.')
        platform = host_parts[-2] if len(host_parts) >= 2 else (host or 'unknown')

        # Channel = first meaningful path segment that looks like a username
        path_parts = [s for s in parsed.path.split('/') if s]

        # Common path segments that are NOT usernames (site chrome, categories,
        # playlists). Used so custom URLs like chaturbate.com/alice/ can be
        # nested under custom/chaturbate/alice instead of one bag per site.
        SKIP_SEGMENTS = {
            'live', 'stream', 'watch', 'embed', 'channel', 'user', 'users',
            'c', 's', 'v', 'video', 'videos', 'clip', 'clips',
            'category', 'browse', 'directory', 'search', 'about',
            'hls', 'playlist', 'master', 'index', 'api', 'login', 'signup',
            'followed-cams', 'tags', 'discover', 'accounts', 'promotions',
            'contest', 'privacy', 'terms', 'affiliate', 'static', 'cdn',
            'player', 'room', 'rooms', 'cam', 'cams', 'webcam',
            'female', 'male', 'couple', 'trans',
        }

        channel = None
        for seg in path_parts:
            # Skip file-like segments (stream.m3u8, page.html, etc.)
            if '.' in seg:
                ext = seg.rsplit('.', 1)[1].lower()
                if ext in ('m3u8', 'html', 'htm', 'php', 'asp', 'aspx', 'js', 'json', 'xml', 'ts'):
                    continue

            # Clean up the segment
            clean = seg.strip('/').lstrip('@')

            # Handle Odysee-style claim IDs: @Channel:5 → Channel
            if ':' in clean:
                clean = clean.split(':')[0]

            if clean.lower() not in SKIP_SEGMENTS and len(clean) > 0:
                channel = clean
                break

        return (platform, channel or 'unknown')

    except Exception:
        return ('unknown', 'unknown')


def build_filename(pattern, username, platform, title=None):
    """Build output filename from pattern and metadata."""
    now = datetime.datetime.now()
    replacements = {
        '{username}': username,
        '{platform}': platform,
        '{date}': now.strftime('%Y%m%d'),
        '{time}': now.strftime('%H%M%S'),
        '{timestamp}': now.strftime('%Y%m%d_%H%M%S'),
        '{title}': _sanitize_filename(title) if title else 'untitled',
    }
    result = pattern
    for token, value in replacements.items():
        result = result.replace(token, value)
    return _sanitize_filename(result)


_CONTROL_CHARS_RE = re.compile(r'[\x00-\x1f\x7f]')
_WINDOWS_RESERVED_NAMES = frozenset(
    ["CON", "PRN", "AUX", "NUL"]
    + [f"COM{i}" for i in range(1, 10)] + [f"LPT{i}" for i in range(1, 10)]
)


def _avoid_reserved_name(name):
    """Prefix Windows device names (``nul``, ``con.ts``, ``COM1``) so they can be created."""
    if name.split('.', 1)[0].rstrip(' ').upper() in _WINDOWS_RESERVED_NAMES:
        return '_' + name
    return name


def _sanitize_filename(name):
    """Remove characters that are invalid in filenames."""
    if not name:
        return 'untitled'
    # Replace common bad chars
    for ch in r'<>:"/\|?*':
        name = name.replace(ch, '_')
    # Newlines/tabs/other control characters (stream titles) fail file creation
    name = _CONTROL_CHARS_RE.sub('_', name)
    # Collapse multiple underscores
    while '__' in name:
        name = name.replace('__', '_')
    # Strip leading/trailing dots and spaces only — NOT underscores.
    # Usernames like _avamartinez are valid and should be preserved in filenames.
    name = name.strip('. ')[:200]  # cap length
    return _avoid_reserved_name(name) if name else 'untitled'


def sanitize_path_component(name):
    """Sanitize a username/channel name for safe use as a folder name on Windows.

    Unlike _sanitize_filename this preserves leading underscores (valid in
    TikTok/Twitter handles like _avamartinez) and mid-string periods (boo.tleg),
    while stripping characters Windows won't accept in folder names.
    """
    if not name:
        return 'unknown'
    # Replace Windows-forbidden folder name characters
    for ch in r'<>:"/\|?*':
        name = name.replace(ch, '_')
    name = _CONTROL_CHARS_RE.sub('_', name)
    # Windows silently rejects or misbehaves with folder names ending in '.' or ' '
    name = name.rstrip('. ')
    # A name that became empty or just underscores after sanitization
    return _avoid_reserved_name(name[:100]) if name.strip('_') else 'unknown'


def custom_url_folder_names(url):
    """Map a custom URL to ``(file_username, relative_dir)``.

    ``relative_dir`` is joined under ``Recorded/custom/`` (and the matching
    Processed / Clips / PendingDeletion trees).

    * TikTok custom URLs stay a single handle folder (``custom/<handle>``)
      so existing recordings do not move.
    * Every other site uses ``<site>/<handle>`` when the URL path contains
      a username (e.g. chaturbate.com/alice/ → ``chaturbate/alice``).
    * If the path has no username (direct ``.m3u8``, site root, …) the
      previous one-folder-per-site bag is kept (``<site>``).
    """
    site, handle = parse_custom_url(url)
    site_dir = sanitize_path_component(
        site if site and site != "unknown"
        else (extract_domain_from_url(url) or "custom")
    )
    if "tiktok.com" in (url or "").lower():
        if handle and handle != "unknown":
            name = sanitize_path_component(handle)
            return name, name
        return site_dir, site_dir
    if handle and handle != "unknown":
        user_dir = sanitize_path_component(handle)
        return user_dir, os.path.join(site_dir, user_dir)
    return site_dir, site_dir


def channel_key_to_dirs(channel_key):
    """Map a channel_key to its on-disk (platform, username_dir) pair.

    This MUST mirror record_worker's directory derivation exactly, because
    BackgroundCleaner uses it to match status_dict entries (keyed by
    channel_key) to directories under Recorded/.  Keys are parsed by
    ``parse_channel_key`` (allowlisted platforms; Kick is a bare name).
    Unsafe keys return ``('unknown', 'unknown')`` so they cannot traverse
    out of the recordings tree.

    with wrinkles copied from record_worker:
      • tiktok channels drop a leading '@' — record_worker does
        `username = username.lstrip('@')` before building paths, so
        'tiktok:@qvc' records into Recorded/tiktok/qvc, NOT '.../@qvc'.
      • custom tiktok.com URLs use the parsed handle as a single folder,
      • other custom URLs with a path username nest as ``site/user``
        (chaturbate.com/alice/ → custom/chaturbate/alice); URLs with no
        username stay in the site bag (``custom/chaturbate``).

    Note the '@' is stripped only for tiktok.  YouTube handles keep theirs:
    record_worker uses '@handle' in the URL but never reassigns username, so
    'youtube:@foo' really does record into Recorded/youtube/@foo.
    """
    parsed = parse_channel_key(channel_key)
    if parsed is None:
        return "unknown", "unknown"
    platform, username = parsed

    if platform == "tiktok":
        username = username.lstrip('@')
    elif platform == "custom":
        _, rel = custom_url_folder_names(username)
        return sanitize_path_component(platform), rel

    return sanitize_path_component(platform), sanitize_path_component(username)


def channel_file_stem(username_dir):
    """Last folder component — safe to use in a filename.

    Custom URLs nest as ``chaturbate/mode_bad``. Putting that whole relative
    dir in a filename makes Windows treat the ``\\`` as another directory
    (``.../mode_bad/chaturbate/mode_bad_….mp4``).
    """
    stem = os.path.basename(os.path.normpath(username_dir or ""))
    return stem or "unknown"


def iter_channel_record_dirs(recorded_base):
    """Yield ``(platform, rel_dir, abs_path)`` under Recorded/.

    Walks one extra directory level so ``custom/chaturbate/alice`` is
    visited as well as leftover ``.ts`` files still sitting in the old
    ``custom/chaturbate`` bag.
    """
    if not recorded_base or not os.path.isdir(recorded_base):
        return
    try:
        platforms = os.listdir(recorded_base)
    except OSError:
        return
    for platform in platforms:
        platform_dir = os.path.join(recorded_base, platform)
        if not os.path.isdir(platform_dir):
            continue
        try:
            names = os.listdir(platform_dir)
        except OSError:
            continue
        for name in names:
            path = os.path.join(platform_dir, name)
            if not os.path.isdir(path):
                continue
            yield platform, name, path
            try:
                subnames = os.listdir(path)
            except OSError:
                continue
            for sub in subnames:
                subpath = os.path.join(path, sub)
                if os.path.isdir(subpath):
                    yield platform, os.path.join(name, sub), subpath


def channel_watch_url(channel_key):
    """Return a browser URL for this channel key, or None if unknown.

    Mirrors ``record_worker`` URL construction so Open in Browser hits the
    same site the recorder uses. Kick is the only platform stored as a
    bare name; everything else is ``platform:name``.
    """
    if not channel_key:
        return None
    if channel_key.startswith("custom:"):
        return channel_key.split(":", 1)[1]
    if ":" in channel_key:
        platform, name = channel_key.split(":", 1)
    else:
        platform, name = "kick", channel_key

    if platform == "kick":
        return f"https://kick.com/{name}"
    if platform == "twitch":
        return f"https://twitch.tv/{name}"
    if platform == "youtube":
        if name.startswith("UC"):
            return f"https://youtube.com/channel/{name}/live"
        if name.startswith("@"):
            return f"https://youtube.com/{name}/live"
        if "watch?v=" in name:
            return name if name.startswith("http") else f"https://youtube.com/{name}"
        if len(name) == 11:
            return f"https://youtube.com/watch?v={name}"
        return f"https://youtube.com/@{name}/live"
    if platform == "rumble":
        return f"https://rumble.com/c/{name}"
    if platform == "tiktok":
        handle = name.lstrip("@")
        return f"https://www.tiktok.com/@{handle}/live"
    if platform == "fishtank":
        return "https://www.fishtank.live/"
    return None


def open_local_path(path):
    """Open a file or directory in the OS file browser."""
    if os.name == "nt":
        os.startfile(path)
    elif sys.platform == "darwin":
        subprocess.Popen(["open", path])
    else:
        subprocess.Popen(
            ["xdg-open", path],
            start_new_session=True,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )


def reveal_in_file_browser(path):
    """Open the file browser with this file selected (Explorer /select, Finder -R; elsewhere its folder)."""
    path = os.path.abspath(path)
    if os.name == "nt":
        subprocess.Popen(["explorer", f"/select,{path}"])
    elif sys.platform == "darwin":
        subprocess.Popen(["open", "-R", path])
    else:
        subprocess.Popen(
            ["xdg-open", os.path.dirname(path)],
            start_new_session=True,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )


def open_existing_folder(configured, default="", opener=None):
    """Open the folder named by a config value (blank = `default`) with the same helper as the
    Clips button. Creates nothing. Returns (opened, message): `message` explains a refusal in
    words fit for a themed popup (the path is shown to the user on screen only)."""
    path = (configured or "").strip() or (default or "").strip()
    if not path:
        return False, "No recordings folder is set. Choose one in config.ini ([Paths] streams_dir)."
    path = os.path.abspath(os.path.expanduser(path))
    if not os.path.isdir(path):
        return False, f"The recordings folder does not exist yet:\n{path}\n\nIt is created when the first recording starts."
    try:
        (opener or open_local_path)(path)
    except OSError as exc:
        return False, f"Could not open the recordings folder:\n{path}\n\n{exc}"
    return True, path


# ────────────────────────────────────────────────
#          Process Management
# ────────────────────────────────────────────────

def kill_process_tree(pid, logger=None):
    """Kill a process and all its children.

    Uses psutil when available (cross-platform, reliable).
    Falls back to taskkill /T on Windows or os.kill on Unix.
    """
    if HAS_PSUTIL:
        try:
            parent = psutil.Process(pid)
            children = parent.children(recursive=True)
            # Kill children first, then parent
            for child in children:
                try:
                    child.kill()
                except psutil.NoSuchProcess:
                    pass
            try:
                parent.kill()
            except psutil.NoSuchProcess:
                pass
            # Wait for all to finish
            gone, alive = psutil.wait_procs(children + [parent], timeout=5)
            if alive and logger:
                logger.warning(f"Some processes still alive after kill: {[p.pid for p in alive]}")
            elif logger:
                logger.info(f"Killed process tree for PID {pid} ({len(children)} children)")
        except psutil.NoSuchProcess:
            pass  # already gone
        except Exception as e:
            if logger:
                logger.warning(f"psutil tree kill failed for PID {pid}: {e}")
            # Fall through to OS-level fallback
            _kill_process_tree_fallback(pid, logger)
        return

    _kill_process_tree_fallback(pid, logger)


def _kill_process_tree_fallback(pid, logger=None):
    """Fallback process tree kill without psutil."""
    if os.name == 'nt':
        try:
            result = subprocess.run(
                ['taskkill', '/F', '/T', '/PID', str(pid)],
                capture_output=True, text=True, timeout=10,
                **no_window_kwargs()
            )
            if logger:
                if result.returncode == 0:
                    logger.info(f"Killed process tree for PID {pid}")
                elif "not found" not in result.stderr.lower():
                    logger.warning(f"taskkill returned {result.returncode}: {result.stderr.strip()}")
        except Exception as e:
            if logger:
                logger.warning(f"taskkill failed for PID {pid}: {e}")
            try:
                os.kill(pid, 9)
            except Exception:
                pass
    else:
        try:
            pgid = os.getpgid(pid)
            if pgid != os.getpgrp():
                os.killpg(pgid, signal.SIGKILL)
            else:
                os.kill(pid, signal.SIGKILL)
        except ProcessLookupError:
            pass
        except Exception:
            try:
                os.kill(pid, signal.SIGKILL)
            except Exception:
                pass


# Title of the main Tk window is ``Multi-Stream Recorder v{version}``.
# Second-instance activation matches this prefix so About/error dialogs
# titled ``Multi-Stream Recorder — …`` are not brought to the front.
WINDOW_TITLE_PREFIX = "Multi-Stream Recorder v"

_SPAWN_PARENT_RE = re.compile(r"parent_pid=(\d+)")
_CAPTURE_NAME_MARKERS = ("ffmpeg", "streamlink", "yt-dlp", "yt_dlp")

# Held for the process lifetime so the OS releases it on crash too.
_instance_lock = None


def _cmdline_text(cmdline):
    if not cmdline:
        return ""
    if isinstance(cmdline, (list, tuple)):
        return " ".join(str(p) for p in cmdline)
    return str(cmdline)


# What MSR keeps directly under a recordings folder. Anything else under the same prefix belongs to
# somebody else (another MSR instance's folder nested inside this one, for example).
_INSTANCE_ENTRIES = ("recorded", "processed", PENDING_DELETION_FOLDER.lower(), "clips")
_INSTANCE_FILES = ("stream_recorder.log", ".msr_instance.lock")


def _instance_roots(streams_dir):
    """Normalised recordings folders from one folder or a list of them (blank entries dropped)."""
    if not streams_dir:
        return []
    items = streams_dir if isinstance(streams_dir, (list, tuple, set)) else [streams_dir]
    return [os.path.normcase(os.path.abspath(str(item))) for item in items if item]


def _is_instance_path(path, root):
    """True if ``path`` is ``root`` or something MSR keeps under it (Recorded/, the log...).

    Compared by path component, not by substring: ``E:\\streams2`` and ``E:\\streams-old`` are not
    inside ``E:\\streams``, and neither is another instance nested in it (``E:\\streams\\test``).
    """
    path = os.path.normpath(path) if os.path.isabs(path) else path
    path = os.path.normcase(path)
    if not path.startswith(root):
        return False
    rest = path[len(root):]
    if not rest:
        return True
    if rest[0] not in ("\\", "/"):
        return False
    first = rest.lstrip("\\/").replace("\\", "/").split("/")[0].lower()
    if not first:
        return True
    return first in _INSTANCE_ENTRIES or first.startswith(_INSTANCE_FILES)


def _argv_pieces(text):
    """The path-like pieces of an argv (a list), or of one path / one quoted command line (a string).

    A string is never split on blanks: it is usually ONE path, and ``E:\\streams old`` must not
    look like ``E:\\streams``.
    """
    if isinstance(text, (list, tuple)):
        items = [str(t) for t in text]
    else:
        text = str(text)
        items = [text] + [a or b for a, b in re.findall(r'"([^"]+)"|\'([^\']+)\'', text)]
    for item in items:
        yield item
        if "=" in item:
            yield item.split("=", 1)[1]        # --output=PATH


def _argv_includes_streams_dir(text, streams_dir):
    """True if an argv (or one path) points into a recordings folder (one folder or a list)."""
    roots = _instance_roots(streams_dir)
    if not text or not roots:
        return False
    return any(_is_instance_path(piece, root) for piece in _argv_pieces(text) for root in roots)


def _ffmpeg_is_msr_network_orphan(cmdline, streams_dir):
    """True if this argv is an MSR *network* capture under *streams_dir*.

    Requires both an http(s) input (live download, not a local remux/clip)
    and the streams directory in the argv so a user's unrelated encode of
    some other URL is left alone. Same rule is used for streamlink/yt-dlp.
    """
    if not cmdline or not streams_dir:
        return False
    lower = _cmdline_text(cmdline).lower()
    if "http://" not in lower and "https://" not in lower:
        return False
    return _argv_includes_streams_dir(cmdline, streams_dir)


def _is_multiprocessing_spawn(cmdline):
    """True for a Windows/spawn ``record_worker`` (or Manager) child."""
    text = _cmdline_text(cmdline)
    return "spawn_main" in text or "multiprocessing.spawn" in text


def _spawn_parent_pid(cmdline):
    m = _SPAWN_PARENT_RE.search(_cmdline_text(cmdline))
    return int(m.group(1)) if m else None


def _is_capture_process_name(name):
    n = (name or "").lower()
    return any(m in n for m in _CAPTURE_NAME_MARKERS)


def window_title_is_msr(title):
    """True if *title* is the main MSR window (not an error/About dialog)."""
    return (title or "").startswith(WINDOW_TITLE_PREFIX)


def single_instance_mutex_name(streams_dir):
    """Windows mutex name, unique per recordings folder."""
    key = os.path.normcase(os.path.abspath(streams_dir or "default"))
    digest = hashlib.sha1(key.encode("utf-8"), usedforsecurity=False).hexdigest()[:12]
    return f"Local\\MultiStreamRecorder-{digest}"


def single_instance_lock_path(streams_dir):
    """POSIX lock file sitting in the recordings folder."""
    return os.path.join(streams_dir or ".", ".msr_instance.lock")


def try_acquire_single_instance(streams_dir, logger=None):
    """Claim the per-``streams_dir`` instance lock. True if we own it.

    Fail-open: if the lock cannot be created, this process continues so a
    mutex/flock error never prevents recording.
    """
    if _instance_lock is not None:
        return True
    if os.name == "nt":
        return _acquire_instance_mutex(streams_dir, logger)
    return _acquire_instance_flock(streams_dir, logger)


def release_single_instance():
    """Drop the instance lock (tests; production holds it until exit)."""
    global _instance_lock
    if _instance_lock is None:
        return
    kind, handle = _instance_lock[0], _instance_lock[1]
    _instance_lock = None
    try:
        if kind == "mutex":
            import ctypes
            ctypes.windll.kernel32.CloseHandle(handle)
        elif kind == "flock":
            try:
                handle.close()
            except Exception:
                pass
    except Exception:
        pass


def _acquire_instance_mutex(streams_dir, logger):
    global _instance_lock
    import ctypes
    ERROR_ALREADY_EXISTS = 183
    kernel32 = ctypes.windll.kernel32
    name = single_instance_mutex_name(streams_dir)
    kernel32.SetLastError(0)
    handle = kernel32.CreateMutexW(None, False, name)
    if not handle:
        if logger:
            logger.warning("Single-instance mutex could not be created; continuing")
        return True
    if kernel32.GetLastError() == ERROR_ALREADY_EXISTS:
        kernel32.CloseHandle(handle)
        if logger:
            logger.warning(
                "Another Multi-Stream Recorder is already using %s", streams_dir
            )
        return False
    _instance_lock = ("mutex", handle)
    return True


def _acquire_instance_flock(streams_dir, logger):
    global _instance_lock
    path = single_instance_lock_path(streams_dir)
    try:
        os.makedirs(streams_dir or ".", exist_ok=True)
        fh = open(path, "a+")
    except Exception as e:
        if logger:
            logger.warning("Single-instance lock file could not be created (%s); continuing", e)
        return True
    try:
        import fcntl
        fcntl.flock(fh.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        fh.close()
        if logger:
            logger.warning(
                "Another Multi-Stream Recorder is already using %s", streams_dir
            )
        return False
    except Exception as e:
        fh.close()
        if logger:
            logger.warning("Single-instance flock failed (%s); continuing", e)
        return True
    _instance_lock = ("flock", fh)
    return True


def activate_existing_instance():
    """Restore and focus an already-running MSR window. Windows-only."""
    if os.name != "nt":
        return False
    try:
        import ctypes
        from ctypes import wintypes

        user32 = ctypes.windll.user32
        found = []

        @ctypes.WINFUNCTYPE(wintypes.BOOL, wintypes.HWND, wintypes.LPARAM)
        def _enum(hwnd, _lparam):
            buf = ctypes.create_unicode_buffer(512)
            if user32.GetWindowTextW(hwnd, buf, 512) and window_title_is_msr(buf.value):
                found.append(hwnd)
                return False
            return True

        user32.EnumWindows(_enum, 0)
        if not found:
            return False
        _bring_hwnd_to_front(found[0])
        return True
    except Exception:
        return False


def _bring_hwnd_to_front(hwnd):
    import ctypes
    from ctypes import wintypes

    user32 = ctypes.windll.user32
    kernel32 = ctypes.windll.kernel32
    SW_RESTORE = 9
    SW_SHOW = 5
    if user32.IsIconic(hwnd):
        user32.ShowWindow(hwnd, SW_RESTORE)
    else:
        user32.ShowWindow(hwnd, SW_SHOW)
    user32.BringWindowToTop(hwnd)
    fg = user32.GetForegroundWindow()
    if fg:
        pid = wintypes.DWORD()
        fg_tid = user32.GetWindowThreadProcessId(fg, ctypes.byref(pid))
        this_tid = kernel32.GetCurrentThreadId()
        user32.AttachThreadInput(this_tid, fg_tid, True)
        try:
            user32.SetForegroundWindow(hwnd)
        finally:
            user32.AttachThreadInput(this_tid, fg_tid, False)
    else:
        user32.SetForegroundWindow(hwnd)


def _plan_orphan_kills(procs, streams_dir, keep_pids, spawn_open_paths=None):
    """Decide which leftover workers / captures to kill.

    *procs* is a list of dicts ``{pid, name, cmdline, parent_pid}``.
    *keep_pids* is this instance (GUI + its descendants) — never killed.
    *spawn_open_paths* maps spawn-worker pid → open file paths so a worker
    in reconnect-grace (no ffmpeg child) is still found via the log/.ts.

    *streams_dir* is one recordings folder or a list of them (the main one and the fallback).
    A worker is only planned when its owner process is gone, and paths are matched by component
    (see ``_is_instance_path``), so another instance is never mistaken for a leftover.

    Returns ``(worker_pids, leftover_capture_pids)``. Kill each worker with
    ``kill_process_tree`` first; then SIGKILL leftover captures.
    """
    keep = set(keep_pids or ())
    spawn_open_paths = spawn_open_paths or {}
    by_pid = {p["pid"]: p for p in procs}
    children = {}
    for p in procs:
        children.setdefault(p.get("parent_pid") or 0, []).append(p["pid"])

    def _descendants(pid):
        out = []
        stack = list(children.get(pid, []))
        seen = set()
        while stack:
            cur = stack.pop()
            if cur in seen:
                continue
            seen.add(cur)
            out.append(cur)
            stack.extend(children.get(cur, []))
        return out

    def _spawn_ancestor(pid):
        seen = set()
        row = by_pid.get(pid)
        cur = by_pid.get((row or {}).get("parent_pid"))
        while cur is not None and cur["pid"] not in seen:
            seen.add(cur["pid"])
            if _is_multiprocessing_spawn(cur.get("cmdline")):
                return cur["pid"]
            cur = by_pid.get(cur.get("parent_pid"))
        return None

    workers = set()
    leftover_captures = set()

    for p in procs:
        pid = p["pid"]
        if pid in keep:
            continue
        if not _is_capture_process_name(p.get("name")):
            continue
        if not _ffmpeg_is_msr_network_orphan(p.get("cmdline"), streams_dir):
            continue
        anc = _spawn_ancestor(pid)
        if anc is not None and anc not in keep:
            workers.add(anc)
        else:
            leftover_captures.add(pid)

    for p in procs:
        pid = p["pid"]
        if pid in keep or pid in workers:
            continue
        if not _is_multiprocessing_spawn(p.get("cmdline")):
            continue
        paths = spawn_open_paths.get(pid) or []
        if any(_argv_includes_streams_dir(path, streams_dir) for path in paths):
            workers.add(pid)
            continue
        # Descendant local remux/clip ffmpeg does not count; network
        # captures were already walked above. Also treat a spawn worker
        # with a capture descendant as ours even if the capture's parent
        # chain was incomplete.
        for desc in _descendants(pid):
            drow = by_pid.get(desc)
            if not drow or desc in keep:
                continue
            if _is_capture_process_name(drow.get("name")) and _ffmpeg_is_msr_network_orphan(
                drow.get("cmdline"), streams_dir
            ):
                workers.add(pid)
                leftover_captures.discard(desc)
                break

    foreign_parents = set()
    for wid in list(workers):
        row = by_pid.get(wid)
        pp = _spawn_parent_pid((row or {}).get("cmdline"))
        if pp is None or pp in keep:
            continue
        foreign_parents.add(pp)

    if foreign_parents:
        for p in procs:
            pid = p["pid"]
            if pid in keep or pid in workers:
                continue
            if not _is_multiprocessing_spawn(p.get("cmdline")):
                continue
            if _spawn_parent_pid(p.get("cmdline")) in foreign_parents:
                workers.add(pid)

    # A worker whose parent is still running is not an orphan: it belongs to a live instance
    # (another MSR with a similar folder, say). Only workers whose owner is gone are ours to kill.
    for wid in list(workers):
        owner = _spawn_parent_pid((by_pid.get(wid) or {}).get("cmdline"))
        if owner is not None and owner in by_pid and owner not in keep:
            workers.discard(wid)
            leftover_captures.difference_update(_descendants(wid))

    worker_descendants = set()
    for wid in workers:
        worker_descendants.update(_descendants(wid))
    leftover_captures -= workers
    leftover_captures -= worker_descendants
    leftover_captures -= keep

    return sorted(workers), sorted(leftover_captures)


def _ppid_map():
    """``{pid: parent pid}`` for every process from one system snapshot.

    Asking each process for its ``ppid`` cost about 1 s for ~300 processes on Windows (psutil
    7), on the main thread before the window and before any recording could start. The
    snapshot takes a few ms. Empty if this psutil has no such call (callers then ask per process).
    """
    try:
        return dict(psutil._psplatform.ppid_map())
    except Exception:
        return {}


def _descendant_pids(pid):
    if not HAS_PSUTIL:
        return set()
    try:
        return {c.pid for c in psutil.Process(pid).children(recursive=True)}
    except (psutil.NoSuchProcess, psutil.AccessDenied):
        return set()


def kill_orphan_recording_processes(logger=None, streams_dir=None, keep_pid=None):
    """Kill leftover MSR workers *and* their network captures.

    Killing only ffmpeg leaves the spawn ``record_worker`` alive; it treats
    SIGTERM as a stream drop and reconnects. Workers are identified as
    ``spawn_main`` processes that either parent an MSR network capture
    under *streams_dir* or have an open file there (log / .ts during
    reconnect grace). This instance's PID tree (*keep_pid*) is never killed.

    Local remux/clip ffmpeg (no http) and unrelated encodes are skipped. *streams_dir* may be a
    list (the main folder and the fallback folder): a worker recording into the fallback after a
    crash is a leftover too.
    """
    roots = [str(r) for r in (streams_dir if isinstance(streams_dir, (list, tuple, set)) else [streams_dir]) if r]
    if not roots:
        if logger:
            logger.info("Orphan recording check skipped — no streams directory given")
        return
    streams_dir = roots[0] if len(roots) == 1 else roots
    where = ", ".join(roots)

    keep_pid = os.getpid() if keep_pid is None else keep_pid

    if HAS_PSUTIL:
        try:
            rows = []
            parents = _ppid_map()
            attrs = ["pid", "name", "cmdline"] + ([] if parents else ["ppid"])
            for proc in psutil.process_iter(attrs):
                try:
                    info = proc.info
                    pid = info.get("pid")
                    if not pid:
                        continue
                    rows.append({
                        "pid": pid,
                        "name": info.get("name") or "",
                        "cmdline": info.get("cmdline") or [],
                        "parent_pid": parents.get(pid, 0) if parents else (info.get("ppid") or 0),
                    })
                except (psutil.NoSuchProcess, psutil.AccessDenied):
                    continue

            keep = {keep_pid} | _descendant_pids(keep_pid)
            spawn_open = {}
            for row in rows:
                pid = row["pid"]
                if pid in keep or not _is_multiprocessing_spawn(row["cmdline"]):
                    continue
                try:
                    spawn_open[pid] = [
                        f.path for f in psutil.Process(pid).open_files()
                    ]
                except (psutil.NoSuchProcess, psutil.AccessDenied):
                    spawn_open[pid] = []

            workers, captures = _plan_orphan_kills(
                rows, streams_dir, keep, spawn_open
            )
            for pid in workers:
                if logger:
                    logger.info(
                        f"Killing orphaned record worker (PID {pid}) — "
                        f"leftover spawn process under {where}"
                    )
                kill_process_tree(pid, logger)
            for pid in captures:
                if pid in keep:
                    continue
                try:
                    if logger:
                        logger.info(
                            f"Killing orphaned capture (PID {pid}) — "
                            f"MSR network capture under {where}"
                        )
                    psutil.Process(pid).kill()
                except (psutil.NoSuchProcess, psutil.AccessDenied):
                    continue
        except Exception as e:
            if logger:
                logger.warning(f"Orphan recording check failed: {e}")
        return

    # Fallback for Windows without psutil: cannot inspect command lines safely.
    if os.name != "nt":
        return
    try:
        result = subprocess.run(
            ["tasklist", "/FI", "IMAGENAME eq ffmpeg.exe", "/FO", "CSV", "/NH"],
            capture_output=True, text=True, timeout=10,
            **no_window_kwargs(),
        )
        if result.returncode != 0 or "ffmpeg" not in result.stdout.lower():
            return
        if logger:
            logger.info(
                "Found ffmpeg processes — cannot inspect command lines "
                "without psutil, skipping orphan kill"
            )
    except Exception:
        pass


def kill_orphan_ffmpeg_processes(logger=None, streams_dir=None, keep_pid=None):
    """Backward-compatible name; also kills leftover ``record_worker`` processes."""
    kill_orphan_recording_processes(
        logger=logger, streams_dir=streams_dir, keep_pid=keep_pid
    )


# ────────────────────────────────────────────────
#          Logging
# ────────────────────────────────────────────────

# Query keys whose values must never hit the log. HLS/CDN URLs (Fishtank
# JWTs, Chaturbate session tokens, signed CloudFront URLs, …) carry these
# on the argv we otherwise print in full.
_SENSITIVE_QUERY_KEYS = {
    'jwt', 'tkn', 'token', 'access_token', 'refresh_token',
    'auth', 'authorization', 'sig', 'signature', 'key',
    'api_key', 'apikey', 'password', 'passwd', 'pwd', 'secret',
    'session', 'sessionid', 'playback_token', 'live_stream_token',
    'hash', 'ip', 'expire', 'expires', 'lsig', 'policy', 'key-pair-id',
}
_SENSITIVE_QUERY_SUBSTR = ('token', 'jwt', 'secret', 'passwd', 'password', 'signature')
_SENSITIVE_HEADER_RE = re.compile(
    r'(?i)(\b(?:Authorization|Cookie|Set-Cookie|X-Api-Key|X-Auth-Token|X-Access-Token|X-Session-Token|X-CSRF-Token)\s*:\s*)(.*?)(?=\r|\n|$)',
)
_SENSITIVE_ARG_HEADER_RE = re.compile(
    r'(?i)((?:^|\s)(?:Authorization|Cookie|Set-Cookie|X-Api-Key|X-Auth-Token|X-Access-Token|X-Session-Token|X-CSRF-Token)=)([^\r\n]+)',
)
_URL_USERINFO_RE = re.compile(r'(https?://)([^/@\s]+)@')
_QUERY_PARAM_RE = re.compile(r'([?&])([^=&\s]+)=([^&\s]*)')
# Bot API URLs embed the token in the path (api.telegram.org/bot<token>/...).
# The token itself is digits, a colon, then a long secret. Scrub both.
_BOT_URL_RE = re.compile(r"https?://api\.telegram\.org/bot\S+", re.IGNORECASE)
_BOT_TOKEN_RE = re.compile(r"\d{6,12}:[A-Za-z0-9_-]{20,}")
_NTFY_TOPIC_RE = re.compile(r"(https?://(?:www\.)?ntfy\.sh/)[^\s\"'<>?#]+", re.IGNORECASE)


# Path segments of signed CDN URLs (googlevideo: /expire/N/ei/X/ip/ADDR/.../sig/S/lsig/L)
# whose following segment is a secret or identifies the user.
_SENSITIVE_PATH_KEYS = {'ip', 'sig', 'lsig', 'signature', 'expire', 'ei', 'token', 'jwt', 'sparams', 'n'}
_URL_RE = re.compile(r'https?://[^\s"\'<>]+')


def _summarize_signed_url(url):
    """A URL with secrets in its path (googlevideo: /ip/ADDR/.../sig/S) reduced to what helps
    debugging: host and path up to the first secret segment, for googlevideo the video id and
    itag. None when it has no such path secret (query secrets are masked by redact_for_log)."""
    from urllib.parse import urlsplit
    try:
        parts = urlsplit(url)
    except ValueError:
        return None
    host = parts.hostname or ""
    segs = parts.path.split("/")
    path_keys = [s.lower() for s in segs[1::2]] + [s.lower() for s in segs[2::2]]
    signed_path = any(k in _SENSITIVE_PATH_KEYS - {'n'} for k in path_keys)
    qkeys = [kv.split("=", 1)[0].lower() for kv in parts.query.split("&") if kv]
    signed_query = any(k in _SENSITIVE_QUERY_KEYS or any(p in k for p in _SENSITIVE_QUERY_SUBSTR)
                       for k in qkeys)
    # Query-only secrets elsewhere keep their keys with masked values (redact_for_log below).
    if not (signed_path or (signed_query and host.endswith("googlevideo.com"))):
        return None
    if host.endswith("googlevideo.com"):
        found = {}
        for i, seg in enumerate(segs[:-1]):
            if seg in ("id", "itag") and seg not in found:
                found[seg] = segs[i + 1].split(".")[0]
        for kv in parts.query.split("&"):
            k, _, v = kv.partition("=")
            if k in ("id", "itag") and k not in found:
                found[k] = v.split(".")[0]
        extra = " ".join(f"{k}={found[k]}" for k in ("id", "itag") if k in found)
        return f"{host} \u2026 {extra} [redacted]".replace("  ", " ")
    keep = []
    for seg in segs:
        if seg.lower() in _SENSITIVE_PATH_KEYS - {'n'}:
            keep.append("\u2026")
            break
        keep.append(seg)
    return f"{parts.scheme}://{host}{'/'.join(keep)} [redacted]"


def redact_for_log(text):
    """Strip secret-bearing query values and header fields from a log string.

    Used before logging subprocess argv or resolved stream URLs so a 24h
    Fishtank JWT (or a Cookie/Authorization header ffmpeg was given) does
    not land in stream_recorder.log.
    """
    if not text:
        return text
    text = str(text)
    text = _URL_USERINFO_RE.sub(r'\1***@', text)
    # Signed stream URLs (YouTube googlevideo with the user's IP, Twitch/Kick m3u8 tokens,
    # CloudFront policies...) are replaced as a whole; anything else keeps the masking below.
    text = _URL_RE.sub(lambda m: _summarize_signed_url(m.group(0)) or m.group(0), text)

    def _param(m):
        sep, key = m.group(1), m.group(2)
        kl = key.lower()
        if kl in _SENSITIVE_QUERY_KEYS or any(p in kl for p in _SENSITIVE_QUERY_SUBSTR):
            return f"{sep}{key}=***"
        return m.group(0)

    text = _QUERY_PARAM_RE.sub(_param, text)
    text = _SENSITIVE_HEADER_RE.sub(r'\1***', text)
    text = _SENSITIVE_ARG_HEADER_RE.sub(r'\1***', text)
    text = _BOT_URL_RE.sub("https://api.telegram.org/bot***/...", text)
    text = _BOT_TOKEN_RE.sub("***", text)
    text = _NTFY_TOPIC_RE.sub(r"\1***", text)
    return text


def redact_cmd_for_log(cmd):
    """Join a subprocess argv for logging, with secrets stripped."""
    return ' '.join(redact_for_log(a) for a in cmd)


class RedactLogFilter(logging.Filter):
    """Redact secrets in every log record, including tracebacks and %(channel)s.

    Argv logging already calls ``redact_for_log``. ffmpeg/yt-dlp stderr,
    exception text, and the worker's channel tag (custom URLs with ``?jwt=``)
    used to bypass that. Attaching this filter to the root logger covers
    those paths without finding every ``logger.info``.
    """

    def filter(self, record):
        try:
            record.msg = redact_for_log(record.getMessage())
            record.args = ()
        except Exception:
            if isinstance(getattr(record, "msg", None), str):
                record.msg = redact_for_log(record.msg)
        channel = getattr(record, "channel", None)
        if channel is not None:
            record.channel = redact_for_log(str(channel))
        if record.exc_info and record.exc_info[0] is not None:
            record.exc_text = redact_for_log(
                "".join(traceback.format_exception(*record.exc_info))
            )
        elif record.exc_text:
            record.exc_text = redact_for_log(record.exc_text)
        return True


def _ensure_redact_filter(logger):
    """Attach one RedactLogFilter to a logger or a handler (both have ``filters``)."""
    if not any(isinstance(f, RedactLogFilter) for f in logger.filters):
        logger.addFilter(RedactLogFilter())


def rotate_log_if_needed(log_file, max_bytes, backup_count):
    """Roll stream_recorder.log over at startup if it has grown too large.

    Startup rename-based rotation, before any worker exists. During a run
    SharedRotatingFileHandler enforces the same cap with copy-then-truncate,
    because renaming a file other worker processes hold open fails on Windows.

    Keeps stream_recorder.log.1 … .N, oldest discarded.
    """
    try:
        if max_bytes <= 0 or not os.path.isfile(log_file):
            return
        if os.path.getsize(log_file) < max_bytes:
            return

        oldest = f"{log_file}.{backup_count}"
        if os.path.exists(oldest):
            os.remove(oldest)
        for i in range(backup_count - 1, 0, -1):
            src, dst = f"{log_file}.{i}", f"{log_file}.{i + 1}"
            if os.path.exists(src):
                os.replace(src, dst)
        if backup_count > 0:
            os.replace(log_file, f"{log_file}.1")
        else:
            os.remove(log_file)
    except Exception:
        pass  # logging must never be the thing that stops the app starting


LOG_MAX_BYTES_ENV = "MSR_LOG_MAX_BYTES"
LOG_BACKUPS_ENV = "MSR_LOG_BACKUP_COUNT"


class SharedRotatingFileHandler(logging.FileHandler):
    """Size-capped log file shared by the main process and every worker.

    logging.handlers.RotatingFileHandler renames the active file, which fails
    on Windows while other worker processes hold it open. This handler uses
    copy-then-truncate instead: the current contents are copied to ``.1``
    (older backups shift up) and the live file is truncated in place. Every
    process keeps its append-mode handle, so later writes go to the start of
    the now-empty file. A short-lived lock file stops two processes rotating
    at once. A few lines written between the copy and the truncate can be
    lost; that is the accepted trade-off. Size is checked at most every
    ``check_interval`` seconds.
    """

    def __init__(self, filename, max_bytes, backup_count, encoding="utf-8",
                 check_interval=5.0):
        super().__init__(filename, mode="a", encoding=encoding)
        self.max_bytes = int(max_bytes or 0)
        self.backup_count = int(backup_count or 0)
        self.check_interval = check_interval
        self._next_check = 0.0

    def emit(self, record):
        super().emit(record)
        if self.max_bytes <= 0:
            return
        now = time.monotonic()
        if now < self._next_check:
            return
        self._next_check = now + self.check_interval
        try:
            if os.path.getsize(self.baseFilename) >= self.max_bytes:
                self.rotate()
        except Exception:
            pass  # never let logging take the recorder down

    def rotate(self):
        log_file = self.baseFilename
        lock = log_file + ".rotating"
        try:
            if os.path.exists(lock) and time.time() - os.path.getmtime(lock) > 120:
                os.remove(lock)  # stale lock from a crashed process
            fd = os.open(lock, os.O_CREAT | os.O_EXCL | os.O_WRONLY)
        except OSError:
            return  # another process is rotating right now
        try:
            os.close(fd)
            if os.path.getsize(log_file) < self.max_bytes:
                return  # someone else already rotated
            if self.stream:
                self.stream.flush()
            if self.backup_count > 0:
                for i in range(self.backup_count - 1, 0, -1):
                    src, dst = f"{log_file}.{i}", f"{log_file}.{i + 1}"
                    if os.path.exists(src):
                        os.replace(src, dst)
                shutil.copyfile(log_file, f"{log_file}.1")
            with open(log_file, "r+b") as fh:
                fh.truncate(0)
        finally:
            try:
                os.remove(lock)
            except OSError:
                pass


def _log_limits_from_env():
    try:
        max_bytes = int(os.environ.get(LOG_MAX_BYTES_ENV, 20 * 1024 * 1024))
        backups = int(os.environ.get(LOG_BACKUPS_ENV, 3))
    except ValueError:
        max_bytes, backups = 20 * 1024 * 1024, 3
    return max_bytes, backups


def resolve_log_dir(root_path):
    """The folder stream_recorder.log goes in: ``root_path``, or a fallback if it is unusable.

    ``root_path`` is the recordings folder. If its drive is unplugged or it cannot be created or
    written, logging must still start, or the friendly startup message (``validate_startup``)
    never gets a chance to appear. Fallback: the current folder (the data folder, where
    config.ini lives), else a folder in the system temp dir. Returns ``(directory, problem)``;
    ``problem`` is None when ``root_path`` is used.
    """
    problem = None
    try:
        os.makedirs(root_path, exist_ok=True)
        if os.access(root_path, os.W_OK):
            return root_path, None
        problem = "it is not writable"
    except (OSError, ValueError, TypeError) as e:
        problem = getattr(e, "strerror", None) or type(e).__name__
    if os.name == "nt":
        fallback_log = os.path.join(tempfile.gettempdir(), "MultiStreamRecorder")
    else:
        xdg_cache = (os.environ.get("XDG_CACHE_HOME") or "").strip()
        cache_base = os.path.abspath(os.path.expanduser(xdg_cache)) if xdg_cache else os.path.join(os.path.expanduser("~"), ".cache")
        fallback_log = os.path.join(cache_base, "multi-stream-recorder")
    for candidate in (os.getcwd(), fallback_log):
        try:
            if os.name != "nt" and candidate == fallback_log:
                os.makedirs(candidate, mode=0o700, exist_ok=True)
                try:
                    os.chmod(candidate, 0o700)
                except OSError:
                    pass
            else:
                os.makedirs(candidate, exist_ok=True)
            if os.access(candidate, os.W_OK):
                return candidate, problem
        except OSError:
            continue
    return tempfile.gettempdir(), problem


def setup_logging(root_path, config=None):
    """Setup logging for main process. Returns the log file path."""
    root_path, log_problem = resolve_log_dir(root_path)
    log_file = os.path.join(root_path, "stream_recorder.log")

    # Rotate before the handler opens the file, and before any worker
    # process is spawned (see rotate_log_if_needed for why that matters).
    max_mb = 20.0
    backups = 3
    if config is not None:
        try:
            max_mb = config.getfloat('Cleanup', 'max_log_size_mb', fallback=20.0)
            backups = config.getint('Cleanup', 'log_backup_count', fallback=3)
        except Exception:
            pass
    max_bytes = int(max_mb * 1024 * 1024)
    rotate_log_if_needed(log_file, max_bytes, backups)
    # Workers inherit the environment, so they apply the same cap.
    os.environ[LOG_MAX_BYTES_ENV] = str(max_bytes)
    os.environ[LOG_BACKUPS_ENV] = str(backups)

    formatter = logging.Formatter(
        "%(asctime)s [PID %(process)d] %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S"
    )

    file_handler = SharedRotatingFileHandler(log_file, max_bytes, backups)
    file_handler.setLevel(logging.INFO)
    file_handler.setFormatter(formatter)

    console_handler = logging.StreamHandler()
    console_handler.setLevel(logging.INFO)
    console_handler.setFormatter(formatter)

    logging.root.setLevel(logging.INFO)
    logging.root.addHandler(file_handler)
    logging.root.addHandler(console_handler)
    _ensure_redact_filter(logging.root)
    # Logger filters only see records made by that logger, not ones propagated from
    # named child loggers, so the handlers carry the filter too.
    _ensure_redact_filter(file_handler)
    _ensure_redact_filter(console_handler)
    if log_problem:
        logging.warning(
            f"The recordings folder is not usable for the log file ({log_problem}); "
            f"logging to {log_file} instead")
    return log_file


def setup_child_logging(root_path, channel_key, log_queue=None):
    """Setup logging for a worker process.

    The file handler is the only writer of this process's lines (same format as
    before). ``log_queue`` (a manager queue owned by the GUI session) receives
    a copy for the Logs tab; headless passes none. The queue handler never
    writes the file, so a line is not doubled.
    """
    root_path, _problem = resolve_log_dir(root_path)
    log_file = os.path.join(root_path, "stream_recorder.log")

    for handler in logging.root.handlers[:]:
        logging.root.removeHandler(handler)
        # A forked child inherits the parent's open log file. Drop that fd here.
        # Handler.close() takes the handler lock, which a thread that did not
        # survive the fork may still hold, so close the stream directly.
        stream = getattr(handler, "stream", None)
        if stream is not None and stream not in (sys.stderr, sys.stdout):
            try:
                stream.close()
            except Exception:
                pass
            try:
                handler.stream = None
            except Exception:
                pass

    max_bytes, backups = _log_limits_from_env()
    file_handler = SharedRotatingFileHandler(log_file, max_bytes, backups)
    file_handler.setLevel(logging.INFO)
    file_handler.setFormatter(logging.Formatter(
        "%(asctime)s [PID %(process)d] [%(channel)s] %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S"
    ))

    console_handler = logging.StreamHandler()
    console_handler.setLevel(logging.INFO)
    console_handler.setFormatter(logging.Formatter(
        "%(asctime)s [%(channel)s] %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S"
    ))

    logging.root.setLevel(logging.INFO)
    logging.root.addHandler(file_handler)
    logging.root.addHandler(console_handler)
    if log_queue is not None:
        # Local import: logbridge imports nothing at module level that needs util
        # to be finished, and a headless worker never loads it.
        from msr.logbridge import WorkerLogHandler
        gui_handler = WorkerLogHandler(log_queue)
        gui_handler.setLevel(logging.INFO)
        logging.root.addHandler(gui_handler)
        _ensure_redact_filter(gui_handler)
    _ensure_redact_filter(logging.root)
    # Logger filters only see records made by that logger, not ones propagated from
    # named child loggers, so the handlers carry the filter too.
    _ensure_redact_filter(file_handler)
    _ensure_redact_filter(console_handler)

    return logging.LoggerAdapter(
        logging.getLogger(), {'channel': redact_for_log(channel_key)}
    )
