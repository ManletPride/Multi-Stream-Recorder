"""What an agent needs beyond the live channel table: health, events, finished recordings.

Used by ``msr.control`` (status file and commands). Nothing here holds or returns a secret:
cookie checks report counts, domains and expiry times, never values; Fishtank only says
whether a login is set.
"""

import logging
import os
import threading
import time
from collections import deque

FINISHED_KEEP = 50        # finished recordings remembered this run
FINISHED_IN_STATUS = 20   # of those, how many go into msr_status.json
EVENTS_KEEP = 500
EVENT_KINDS = ("live", "stopped", "remux_started", "finished", "error", "offline", "ended",
               # app-wide (channel null):
               "health_problem", "disk_low", "update_available", "library_action")
HEALTH_EVERY = 60.0       # seconds between health checks for the status file
QUEUE_EVERY = 30.0        # seconds between scans of Recorded/ for the cleanup queue


def iso(ts):
    if not ts:
        return None
    return time.strftime("%Y-%m-%dT%H:%M:%S", time.localtime(ts))


def _newest(folder, suffixes, since=0.0):
    best = None
    try:
        with os.scandir(folder) as it:
            for e in it:
                if not e.is_file() or not e.name.lower().endswith(suffixes):
                    continue
                m = e.stat().st_mtime
                if m >= since and (best is None or m > best[0]):
                    best = (m, e.path, e.stat().st_size)
    except OSError:
        return None
    return best


def channel_dirs(config, key, category):
    """Folders of one channel under Processed/ or Recorded/ (main and fallback drive).

    On Linux every case variant is included so a Windows-era ``processed`` tree is visible.
    Windows still gets the single spelled path."""
    from msr import storage
    from msr.util import channel_key_to_dirs, read_layout_paths
    platform, user = channel_key_to_dirs(key)
    streams = config.get("Paths", "streams_dir", fallback="") or ""
    roots = [streams]
    fb = storage.fallback_root(config.get("Paths", "fallback_dir", fallback=""), streams)
    if fb:
        roots.append(fb)
    out = []
    seen = set()
    for root in roots:
        if not root:
            continue
        for path in read_layout_paths(root, category, platform, *user.split("/")):
            key_path = os.path.normcase(os.path.abspath(path))
            if key_path in seen:
                continue
            seen.add(key_path)
            out.append(path)
    return out


class Tracker:
    """Watches status changes (and presence) and keeps per-channel history plus an event log.

    ``seen(key, status)`` is fed from the recorder's status hook and from the status writer's
    periodic diff; a status that did not change is ignored, so both feeds can overlap.
    """

    def __init__(self, config, clock=time.time):
        self.config = config
        self.clock = clock
        self._cond = threading.Condition()
        self._events = deque(maxlen=EVENTS_KEEP)
        self.seq = 0
        self.finished = deque(maxlen=FINISHED_KEEP)
        self.channels = {}
        self._last = {}
        self._live = {}
        self._cache = {}
        self.finishing = {}       # key -> {"state": waiting_for_cleanup|remuxing, "since", "seq"}
        self.stop_seq = {}        # key -> seq of its last "stopped" event (until it records again)
        self.stop_finished = set()  # keys whose recording finished after that stop
        self._problems = set()      # health problems / monitor issue keys already announced
        self._disk_low = {}
        self._update_tag = None

    def info(self, key):
        return self.channels.setdefault(key, {"last_error": "", "last_error_at": None, "errors": 0,
                                              "restarts": 0, "last_live": None, "last_recorded": None})

    @staticmethod
    def _public_channel(key):
        if not isinstance(key, str) or not key:
            return key
        from msr.status import display_name
        return display_name(key)

    def emit(self, kind, key, **data):
        pub_key = self._public_channel(key)
        with self._cond:
            self.seq += 1
            ev = {"seq": self.seq, "event": kind, "channel": pub_key, "time": self.clock(), **data}
            ev["at"] = iso(ev["time"])
            self._events.append(ev)
            self._cond.notify_all()
        return ev

    def events(self, after=0):
        with self._cond:
            return [e for e in self._events if e["seq"] > after]

    def wait(self, kinds, channel=None, timeout=300.0, after=None):
        """First event of ``kinds`` (for ``channel``) after seq ``after`` (default: from now on)."""
        end = time.monotonic() + max(0.0, float(timeout))
        wanted_ch = self._public_channel(channel) if channel is not None else None
        with self._cond:
            mark = self.seq if after is None else int(after)
            while True:
                for e in self._events:
                    if e["seq"] > mark and e["event"] in kinds and (
                        channel is None or e["channel"] in (channel, wanted_ch)
                    ):
                        return e
                left = end - time.monotonic()
                if left <= 0:
                    return None
                self._cond.wait(min(left, 1.0))

    def events_after(self, after, timeout):
        """Events with seq > after, waiting up to ``timeout`` s for the first one ([] on timeout)."""
        end = time.monotonic() + max(0.0, float(timeout))
        with self._cond:
            while True:
                out = [e for e in self._events if e["seq"] > after]
                left = end - time.monotonic()
                if out or left <= 0:
                    return out
                self._cond.wait(min(left, 1.0))

    # -------------------------------------------------- feeds
    def seen(self, key, st):
        with self._cond:
            self._seen(key, st)

    def _seen(self, key, st):
        st = st or {}
        if st.get("event") == "stitched":
            self._on_stitched(key, st.get("final_paths") or (), st.get("replaced_paths") or ())
            return
        status = str(st.get("status", "") or "")
        detail = str(st.get("detail", "") or "")
        old = self._last.get(key)
        self._last[key] = (status, detail)
        low = status.lower()
        now = self.clock()
        info = self.info(key)
        was_recording = (old or ("",))[0].lower().startswith("recording")
        if low.startswith("recording"):
            info["last_recorded"] = info["last_live"] = now
            if not was_recording:
                self._started(key)
                self._set_live(key, True, "recording")
            return
        if old == (status, detail):
            return
        if st.get("event") in ("offline", "ended"):
            # the stream ended on its own (worker marker): "offline" when the recording stops,
            # "ended" when the reconnect grace period runs out without the stream coming back
            self._live[key] = False
            if st["event"] == "offline":
                self.emit("offline", key, was_recording=bool(st.get("was_recording", was_recording)),
                          duration_seconds=st.get("duration_seconds"),
                          in_grace_period=bool(st.get("in_grace_period")))
            else:
                self.emit("ended", key)
            return
        if low == "stopped" and was_recording and key not in self.finishing:
            self._stopping(key, True)   # stopped outside control (the window's right-click Stop)
        elif low == "completed":
            self._live[key] = False
            self._finished(key, True, "")
        elif low == "remux failed":
            self._live[key] = False
            self._error(info, key, f"Remux failed: {detail}", now)
            self._finished(key, False, detail)
        elif low == "error" or low.startswith("error"):
            self._error(info, key, detail or status, now)
            if "restart" in detail.lower():
                info["restarts"] += 1

    def seen_presence(self, snapshot):
        with self._cond:
            self._seen_presence(snapshot)

    def _seen_presence(self, snapshot):
        for key, p in (snapshot or {}).items():
            live = bool((p or {}).get("live"))
            if live:
                info = self.info(key)
                seen_at = (p or {}).get("updated") or self.clock()
                prev = info.get("last_live")
                if prev is None or seen_at > prev:
                    info["last_live"] = seen_at
            self._set_live(key, live, "presence")

    def _set_live(self, key, live, source):
        was = self._live.get(key, False)
        self._live[key] = live
        if live and not was:
            self.emit("live", key, source=source)

    def _error(self, info, key, text, now):
        info["errors"] += 1
        from msr.util import redact_for_log
        info["last_error"] = redact_for_log(text)[:300]
        info["last_error_at"] = now
        self.emit("error", key, error=info["last_error"])

    def _on_stitched(self, key, final_paths, replaced_paths):
        """Replace superseded reconnect-part entries in ``self.finished`` with stitched MP4(s)."""
        from msr.library import sidecar_seconds
        drop = {
            os.path.normcase(os.path.abspath(p))
            for p in list(replaced_paths or ()) + list(final_paths or ())
            if p
        }
        if drop:
            kept = deque(maxlen=FINISHED_KEEP)
            for item in self.finished:
                p = item.get("path") or ""
                if p and os.path.normcase(os.path.abspath(p)) in drop:
                    continue
                kept.append(item)
            self.finished = kept
        now = self.clock()
        for path in final_paths or ():
            if not path or not os.path.isfile(path):
                continue
            try:
                size = os.path.getsize(path)
            except OSError:
                size = None
            self.finished.append({
                "channel": self._public_channel(key),
                "path": path,
                "size": size,
                "duration_seconds": sidecar_seconds(path),
                "finished_at": iso(now),
                "time": now,
                "remux_ok": True,
            })

    def _finished(self, key, ok, error, path=None):
        """Record a finished recording. Without ``path``: the newest .mp4 in the channel's
        Processed folder (or .ts in Recorded when the remux failed)."""
        from msr.library import sidecar_seconds
        size = None
        if path is None:
            since = self.clock() - 6 * 3600
            hit = None
            try:
                for folder in channel_dirs(self.config, key, "Processed" if ok else "Recorded"):
                    found = _newest(folder, (".mp4",) if ok else (".ts",), since)
                    if found and (hit is None or found[0] > hit[0]):
                        hit = found
            except Exception as e:
                logging.debug(f"agent status: finding the finished file of {key}: {e}")
            path, size = (hit[1], hit[2]) if hit else ("", None)
        elif path:
            try:
                size = os.path.getsize(path)
            except OSError:
                size = None
        entry = {"channel": self._public_channel(key), "path": path, "size": size,
                 "duration_seconds": sidecar_seconds(path) if path and ok else None,
                 "finished_at": iso(self.clock()), "time": self.clock(), "remux_ok": ok}
        if error:
            from msr.util import redact_for_log
            entry["error"] = redact_for_log(error)[:300]
        self.finished.append(entry)
        self.finishing.pop(key, None)
        if key in self.stop_seq:
            self.stop_finished.add(key)
        self.emit("finished", key, path=path, remux_ok=ok)

    # -------------------------------------------------- stop -> cleanup remux -> finished
    def stopping(self, key, was_recording):
        """A channel was stopped (control or window). Returns the seq of its "stopped" event:
        a wait for "finished" after that seq cannot miss the recording's finish."""
        with self._cond:
            return self._stopping(key, was_recording)

    def _stopping(self, key, was_recording):
        if not was_recording:
            # stopping an idle / offline / already stopped channel: nothing happened, no event
            self.finishing.pop(key, None)
            self._live[key] = False
            return self.seq
        ev = self.emit("stopped", key, was_recording=bool(was_recording))
        self.stop_seq[key] = ev["seq"]
        self.stop_finished.discard(key)
        self._live[key] = False
        self._last.pop(key, None)   # its next Recording (restart / re-add) is a new live start
        if was_recording:
            self.finishing[key] = {"state": "waiting_for_cleanup", "since": self.clock(), "seq": ev["seq"]}
        else:
            self.finishing.pop(key, None)
        self._last[key] = ("Stopped", "by user")
        return ev["seq"]

    def prune(self, present):
        """Channels gone from the recorder's status (removed in the window): a recording one is
        a stop; either way its next Recording is a new live start."""
        with self._cond:
            for key in [k for k in self._last if k not in present]:
                if (self._last.get(key) or ("",))[0].lower().startswith("recording") \
                        and key not in self.finishing:
                    self._stopping(key, True)
                self._last.pop(key, None)
                self._live[key] = False

    def started(self, key):
        with self._cond:
            self._started(key)

    def _started(self, key):
        self.stop_seq.pop(key, None)
        self.finishing.pop(key, None)
        self.stop_finished.discard(key)

    def finish_state(self, key):
        """For the status row: "waiting_for_cleanup" / "remuxing" while a stopped recording is
        being finished, else None; and whether it finished since the last stop."""
        with self._cond:
            f = self.finishing.get(key)
            return (f["state"] if f else None), key in self.stop_finished

    def default_after(self, key):
        """Where a "finished" wait for ``key`` starts: its last stop (until it records again)."""
        with self._cond:
            return self.stop_seq.get(key)

    def _key_for(self, platform, user_dir):
        from msr.util import channel_key_to_dirs
        for key in list(self.finishing) + [k for k in self._last if k not in self.finishing]:
            try:
                if channel_key_to_dirs(key) == (platform, user_dir):
                    return key
            except Exception:
                pass
        return None

    def on_cleanup(self, event, *args, **kwargs):
        """Hook for BackgroundCleaner._report (cleanup thread)."""
        with self._cond:
            if event == "remux_started":
                platform, user_dir, raw = args
                key = self._key_for(platform, user_dir)
                if key is None:
                    return
                if key in self.finishing:
                    self.finishing[key]["state"] = "remuxing"
                self.emit("remux_started", key, path=raw)
            elif event == "finished":
                platform, user_dir, path = args
                key = self._key_for(platform, user_dir)
                if key is None:
                    return
                ok = bool(kwargs.get("ok"))
                if not ok:
                    self._error(self.info(key), key, f"Remux failed: {kwargs.get('error', '')}", self.clock())
                self._finished(key, ok, kwargs.get("error", ""), path=path)
            elif event == "channel_done":
                self._nothing_left(args[0])
            elif event == "pass_done":
                started = kwargs.get("started") or 0
                for key in [k for k, f in self.finishing.items() if f["since"] <= started]:
                    self._nothing_left(key)

    def _nothing_left(self, key):
        """The cleanup for a stopped channel ended without a file of it (too small, none, kept)."""
        if key not in self.finishing:
            return
        try:  # a raw file is still there (locked through every pass): a later pass finishes it
            for folder in channel_dirs(self.config, key, "Recorded"):
                if _newest(folder, (".ts",)):
                    return
        except Exception:
            pass
        self.finishing.pop(key, None)
        if key in self.stop_seq:
            self.stop_finished.add(key)
        self.emit("finished", key, path="", remux_ok=None, note="no recording file was left to remux")

    def recent_finished(self, n=FINISHED_IN_STATUS):
        return list(self.finished)[-n:][::-1]

    # -------------------------------------------------- cached health / cleanup queue (status writer)

    def cached(self, name):
        return self._cache.get(name, (0.0, None))[1]

    def forget(self, name):
        self._cache.pop(name, None)

    # -------------------------------------------------- app-wide events
    def seen_health(self, h, report=None):
        """health_problem for each new problem (agent health and the window's Health monitor),
        disk_low when a drive drops below min_disk_space_gb."""
        from msr.util import redact_for_log
        h = h or {}
        now = {("health", p): (p, None) for p in h.get("problems") or []}
        for issue in getattr(report, "issues", None) or ():
            now[("monitor", issue.key)] = (issue.text, issue.level)
        for (source, key), (text, level) in now.items():
            if (source, key) not in self._problems:
                data = {"problem": redact_for_log(str(text)), "source": source}
                if source == "monitor":
                    data.update(issue=key, level=level)
                self.emit("health_problem", None, **data)
        self._problems = set(now)
        for side, d in (h.get("disk") or {}).items():
            low = bool(d and d.get("low"))
            if low and not self._disk_low.get(side):
                self.emit("disk_low", None, drive=side, path=d.get("path"), free_gb=d.get("free_gb"),
                          min_gb=d.get("min_gb"))
            self._disk_low[side] = low

    def seen_update(self, info):
        tag = (info or {}).get("latest") if (info or {}).get("available") else None
        if tag and tag != self._update_tag:
            self.emit("update_available", None, latest=tag)
        self._update_tag = tag or self._update_tag

    def on_library(self, result):
        """msr.library_actions listener: one event per finished library action (window or control)."""
        self.emit("library_action", None, action=result.action, batch=result.batch, done=result.done,
                  bytes=result.bytes, failed=len(result.failed), cancelled=result.cancelled,
                  summary=result.summary)

    def refresh(self, app, force=False):
        cache = self._cache
        now = time.monotonic()
        try:
            self.seen_update(app.update_info())
        except Exception:
            pass
        if force or now - cache.get("health", (-1e9, None))[0] >= HEALTH_EVERY:
            try:
                cache["health"] = (now, health(app.config, update=app.update_info()))
            except Exception as e:
                cache["health"] = (now, {"ok": None, "problems": [f"health check failed: {e}"]})
            try:
                report = app.health_report() if hasattr(app, "health_report") else None
            except Exception:
                report = None
            self.seen_health(cache["health"][1], report)
        if force or now - cache.get("queue", (-1e9, None))[0] >= QUEUE_EVERY:
            busy = busy_channels(app.recorder)
            try:
                cache["queue"] = (now, cleanup_queue(app.config, busy))
            except Exception as e:
                cache["queue"] = (now, [])
                logging.debug(f"agent status: cleanup queue: {e}")


# ------------------------------------------------------------------ health
_cookie_health_cache: dict[str, tuple[tuple[int, int] | None, float, dict]] = {}
_COOKIE_HEALTH_TTL_S = 300.0


def _file_sig(path):
    try:
        st = os.stat(path)
        return (st.st_mtime_ns, st.st_size)
    except OSError:
        return None


def cookie_health(config):
    from msr.util import find_cookies_file, validate_cookies
    try:
        path = find_cookies_file(config)
    except Exception:
        path = None
    if not path:
        return {"found": False}
    sig = _file_sig(path)
    now = time.monotonic()
    hit = _cookie_health_cache.get(path)
    if hit is not None and hit[0] == sig and (now - hit[1]) < _COOKIE_HEALTH_TTL_S:
        return dict(hit[2])
    v = validate_cookies(path)
    exp = v.get("auth_expiry")
    result = {"found": True, "file": os.path.basename(path), "valid": bool(v.get("valid")),
              "cookies": v.get("total_cookies", 0), "domains": len(v.get("domains") or []),
              "earliest_auth_expiry": exp.isoformat(timespec="seconds") if exp else None,
              "auth_expired": bool(v.get("has_expired_auth")),
              "expired_domains": list(v.get("expired_domains") or []),
              "warnings": list(v.get("warnings") or [])}
    _cookie_health_cache[path] = (sig, now, result)
    return dict(result)


def _disk(folder, min_gb):
    from msr.status import _free_gb
    free = _free_gb(folder) if folder else None
    return {"path": folder, "free_gb": free, "min_gb": min_gb,
            "low": free is not None and free < min_gb}


def health(config, update=None, tools=None):
    """Tools, disk, cookies, Fishtank login and a plain list of problems."""
    from msr import status as st
    from msr import storage
    from msr.config import fishtank_password
    if tools is None:
        tools = st._tools()
    problems = []
    main_free = None
    try:
        snap = st.build_status(os.path.abspath(config.config_file), tools=tools, check_running=False)
        problems = list(snap["problems"])
        main_free = (snap.get("config") or {}).get("recordings_folder", {}).get("free_gb")
    except Exception as e:
        problems.append(f"status check failed: {e}")
    min_gb = config.getfloat("Recording", "min_disk_space_gb", fallback=5.0)
    streams = config.get("Paths", "streams_dir", fallback="") or ""
    fb = storage.fallback_root(config.get("Paths", "fallback_dir", fallback=""), streams)
    if main_free is not None and streams:
        main_disk = {"path": streams, "free_gb": main_free, "min_gb": min_gb, "low": main_free < min_gb}
    else:
        main_disk = _disk(streams, min_gb)
    disk = {"main": main_disk, "fallback": _disk(fb, min_gb) if fb else None}
    if disk["fallback"] and disk["fallback"]["low"]:
        problems.append(f"fallback drive free space ({disk['fallback']['free_gb']} GB) is below "
                        f"min_disk_space_gb ({min_gb:g})")
    try:
        cookies = cookie_health(config)
    except Exception as e:
        cookies = {"found": None, "error": str(e)}
    if cookies.get("auth_expired"):
        problems.append("login cookies have expired: " + ", ".join(cookies.get("expired_domains") or []))
    email = bool((config.get("Fishtank", "email", fallback="") or "").strip())
    fishtank = {"login_set": email and bool(fishtank_password(config)), "email_set": email}
    return {"ok": not problems, "problems": problems, "checked_at": iso(time.time()),
            "tools": tools, "disk": disk, "cookies": cookies, "fishtank": fishtank,
            "update": update or {}}


# ------------------------------------------------------------------ files
_cleanup_queue_cache: dict[tuple, tuple[float, dict[str, int | None], list[dict]]] = {}
_CLEANUP_QUEUE_TTL_S = 60.0


def _dir_mtime_sig(path: str) -> int | None:
    try:
        return os.stat(path).st_mtime_ns
    except OSError:
        return None


def _dirs_unchanged(dir_mtimes: dict[str, int | None]) -> bool:
    for path, prev_mtime in dir_mtimes.items():
        if _dir_mtime_sig(path) != prev_mtime:
            return False
    return True


def cleanup_queue(config, busy_keys=()):
    """Raw .ts files waiting in Recorded/ (main and fallback) for the cleanup remux."""
    from msr import storage
    from msr.util import channel_key_to_dirs
    streams = config.get("Paths", "streams_dir", fallback="") or ""
    roots = [streams]
    fb = storage.fallback_root(config.get("Paths", "fallback_dir", fallback=""), streams)
    if fb:
        roots.append(fb)
    busy = set()
    for k in busy_keys:
        platform, user = channel_key_to_dirs(k)
        busy.add(os.path.normcase(os.path.join(platform, *user.split("/"))))
    from msr.util import read_layout_paths
    bases = []
    seen = set()
    for root in roots:
        for base in read_layout_paths(root, "Recorded"):
            base_key = os.path.normcase(os.path.abspath(base))
            if base_key in seen:
                continue
            seen.add(base_key)
            bases.append(base)

    cache_key = (tuple(bases),)
    now = time.monotonic()
    # Idle fast-path: when no channels are busy and our last walk found 0 pending
    # .ts files, skip os.walk while every visited directory's mtime is unchanged.
    if not busy:
        cached = _cleanup_queue_cache.get(cache_key)
        if cached is not None:
            cached_at, dir_mtimes, cached_out = cached
            if not cached_out and (now - cached_at) < _CLEANUP_QUEUE_TTL_S and _dirs_unchanged(dir_mtimes):
                return []

    out = []
    dir_mtimes: dict[str, int | None] = {}
    for base in bases:
        if not os.path.isdir(base):
            dir_mtimes[base] = None
            continue
        _collect_raw(out, base, busy, dir_mtimes)
    out.sort(key=lambda r: r["path"])
    if not busy:
        _cleanup_queue_cache[cache_key] = (now, dir_mtimes, list(out))
    return out


def _collect_raw(out, base, busy, dir_mtimes=None):
    for dirpath, _dirs, files in os.walk(base):
        if dir_mtimes is not None:
            dir_mtimes[dirpath] = _dir_mtime_sig(dirpath)
        rel = os.path.normcase(os.path.relpath(dirpath, base))
        for name in files:
            if not name.lower().endswith(".ts"):
                continue
            path = os.path.join(dirpath, name)
            try:
                s = os.stat(path)
            except OSError:
                continue
            out.append({"path": path, "size": s.st_size, "modified": iso(s.st_mtime),
                        "recording_now": rel in busy})


def parse_since(text, now=None):
    """'24h', '7d', '90m' or a date/time 'YYYY-MM-DD[ HH:MM]' -> epoch seconds."""
    import datetime as _dt
    now = time.time() if now is None else now
    t = str(text or "").strip().lower()
    if not t:
        return 0.0
    units = {"m": 60, "h": 3600, "d": 86400, "w": 7 * 86400}
    if t[-1] in units and t[:-1].replace(".", "", 1).isdigit():
        return now - float(t[:-1]) * units[t[-1]]
    for fmt in ("%Y-%m-%dT%H:%M:%S", "%Y-%m-%dT%H:%M", "%Y-%m-%d %H:%M", "%Y-%m-%d"):
        try:
            return _dt.datetime.strptime(t.upper() if "T" in fmt else t, fmt).timestamp()
        except ValueError:
            pass
    raise ValueError("since must look like 24h, 7d, 2026-10-29 or 2026-10-29 14:00")


def busy_channels(rec):
    """Channels whose files are being written or remuxed right now."""
    try:
        raw = rec.status_dict if rec is not None else None
        if raw is None:
            statuses = {}
        elif hasattr(raw, "copy"):
            statuses = raw.copy()
        else:
            statuses = dict(raw)
    except Exception:
        return []
    out = []
    for key, st in statuses.items():
        low = str((st or {}).get("status", "")).lower()
        if low.startswith(("recording", "remux", "processing", "stitch", "finaliz")):
            out.append(key)
    return out
