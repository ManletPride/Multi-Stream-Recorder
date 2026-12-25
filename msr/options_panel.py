"""The Options tab: Twitch connect plus grouped settings, scrollable.

Rows come from ``GROUPS``. Writes go through ``apply_setting(section, key, value)``
(gui.py: ``control.apply_setting``, the same checks and save as ``config_set``, then live
apply and sync other selectors). Secrets are
never shown or logged.
"""

import logging
import os
import re
import sys
import threading
import tkinter as tk
import webbrowser
from tkinter import filedialog, ttk

from msr import themes as _themes
from msr.scrollview import ScrollArea
from msr.tooltip import Tooltip
from msr import twitch_connect as tc
from msr import twitch_eventsub as te

MANAGE_URL = "https://www.twitch.tv/settings/connections"
MANAGE_TIP = "See or remove apps that can access your Twitch account"
TWITCH_TIP = ("Sign in to Twitch once so MSR gets instant go-live alerts (about 10 channels).\n"
              "No permissions requested; timed checks keep running as backup.")

NOW, NEXT, RESTART = "now", "next recording", "restart"

COOKIE_SYNC_WARNING = "Cookies are your browser login; keep this file out of synced or shared folders."
_SYNCED = ("onedrive", "dropbox", "google drive", "googledrive", "my drive", "desktop", "icloud drive", "iclouddrive")


def in_synced_folder(path):
    """True if a folder in *path* looks like OneDrive/Dropbox/Google Drive/Desktop."""
    if not path:
        return False
    parts = re.split(r"[\\/]+", os.path.abspath(str(path)).lower())[:-1]
    return any(p == s or p.startswith(s + " ") or p.startswith(s + "-") for p in parts for s in _SYNCED)


def row(section, key, label, kind="num", hint="", tip="", applies=NEXT, choices=(), width=8):
    return dict(section=section, key=key, label=label, kind=kind, hint=hint, tip=tip,
                applies=applies, choices=tuple(choices), width=width)


# 0-meanings verified in worker.py / recorder.py / util.py / storage.py.
GROUPS = (
    ("Recording", False, (
        row("Recording", "quality", "Quality", "choice", "best = highest available",
            "streamlink / yt-dlp quality name. Unknown names fall back to best.",
            choices=("best", "1080p60", "1080p", "720p60", "720p", "480p", "worst"), width=10),
        row("Recording", "filename_pattern", "File name", "pattern", "",
            "Tokens: {username} {platform} {date} {time} {timestamp} {title}\n"
            "Keep {timestamp} (or {date}+{time}) so files never collide.", width=28),
        row("Recording", "split_on_resolution_change", "New file when the resolution changes", "bool",
            tip="Starts a fresh file if the stream changes resolution (e.g. TikTok battles);\n"
                "mixing two resolutions in one file breaks playback."),
        row("Recording", "max_record_hours", "Max part length (h)", hint="0 = no limit",
            tip="Long streams are cut into parts of at most this length (seamless hand-off)."),
        row("Recording", "max_file_size_gb", "Split files at (GB)", hint="0 = never split by size",
            tip="The next part starts before this one closes, so nothing is lost."),
        row("Recording", "min_disk_space_gb", "Min free space (GB)", hint="0 = no free-space check",
            tip="New recordings wait while the recordings drive has less free space than this."),
    )),
    ("YouTube", False, (
        row("YouTube", "live_from_start", "Record from the start of the broadcast", "bool",
            hint="keeps what aired before MSR noticed",
            tip="yt-dlp --live-from-start on the first part of a broadcast: it catches up\n"
                "faster than real time, then follows live. No DVR = normal live recording."),
        row("YouTube", "live_from_start_max_minutes", "Only if live for at most (min)",
            hint="minutes, at least check interval + 2; raise it to grab older footage (more like a VOD download)", width=6,
            tip="Covers a start missed between checks. Older broadcasts record from now, no backlog.\n"
                "Never less than the check interval + 2 min. 0 = no limit."),
    )),
    ("Checking", False, (
        row("Timeouts", "poll_interval_minutes", "Check every (min)", hint="0.5\u2013120",
            tip="How often offline channels are checked. Kick and Twitch instant alerts\n"
                "wake a channel sooner; these checks always keep running.", applies=NOW),
    )),
    ("Folders", False, (
        row("Paths", "streams_dir", "Recordings", "dir", "used from the next start",
            "Changing it while recording is refused. MSR's one-copy-per-folder lock\n"
            "moves with it at the next start.", applies=RESTART, width=34),
        row("Clipping", "clips_dir", "Clips + screenshots", "dir", "blank = Recordings\\Clips",
            applies=NOW, width=34),
        row("Paths", "fallback_dir", "Backup (drive gone)", "dir", "blank = temp folder, off = pause",
            "Where recording continues while the recordings drive is unplugged;\n"
            "files move back when it returns.", width=34),
        row("Paths", "cookies_file", "Cookies file", "file", "blank = find automatically",
            "Netscape cookies.txt for logged-in streams (subscriber-only, age-gated).", width=34),
    )),
    ("Clips", False, (
        row("Clipping", "clip_length_seconds", "Clip length (s)", hint="5\u20131800", applies=NOW,
            tip="Same setting as Clip Length in the bottom bar."),
        row("Clipping", "screenshot_format", "Screenshot format", "choice", "jpg is ~5x smaller than png",
            choices=("jpg", "png", "webp"), applies=NOW, width=6),
        row("Clipping", "screenshot_quality", "Screenshot quality", hint="", applies=NOW,
            tip="jpg: 2\u201331, lower is better.  webp: 50\u2013100, higher is better.  png: ignored."),
    )),
    ("Cleanup", False, (
        row("Cleanup", "purge_on_startup", "Empty old PendingDeletion files at start", "bool", applies=RESTART),
        row("Cleanup", "auto_purge_days", "Keep PendingDeletion (days)", hint="0 = never delete",
            applies=RESTART),
        row("Cleanup", "max_log_size_mb", "Rotate log at (MB)", hint="0 = never rotate", applies=RESTART),
        row("Cleanup", "log_backup_count", "Old logs kept", hint="0 = keep none", applies=RESTART),
    )),
    ("Sounds", False, (
        row("Sounds", "go_live", "Chime when a channel goes live", "sound", applies=NOW, choices=("live",),
            tip="Plays when a channel starts recording - not for split parts or reconnects."),
        row("Sounds", "problems", "Alert when something needs attention", "sound", applies=NOW, choices=("problem",),
            tip="Recording error, low disk space, recordings drive gone, cookies expired.\n"
                "The same problem sounds again only after 5 minutes."),
        row("Sounds", "clip_saved", "Tick when a clip or screenshot is saved", "sound", applies=NOW,
            choices=("clip",)),
        row("Sounds", "quiet_while_locked", "Quiet while Windows is locked", "bool", applies=NOW),
    )),
    ("Fishtank login", False, (
        row("Fishtank", "email", "Email", "text", "", width=28),
        row("Fishtank", "password", "Password", "password", "", width=20,
            tip="Encrypted in config.ini (Windows DPAPI, or a user-only key on Linux); never logged.\n"
                "MSR_FISHTANK_PASSWORD, if set, wins and keeps it out of the file."),
    )),
    ("Other", False, (
        row("Library", "extra_dirs", "Extra Library folders", "dirlist", "scan only, ; separated",
            "Videos are matched to a site and channel (sidecar, then folder names). Never cleaned up. "
            "The Library tab can add and remove these too.", applies=NOW, width=34),
        row("Health", "check_minutes", "Health check every (min)", hint="0 = off",
            tip="Free space, recordings that stopped growing, sites whose checks all keep failing.\n"
                "Reads the status table only: no extra network, check rates unchanged.", applies=NOW),
        row("Control", "enabled", "Agent control (msr_ctl)", "bool", applies=RESTART,
            tip="Local control server + status file used by msr_ctl and agents."),
        row("Advanced", "ffmpeg_path", "ffmpeg", "ffmpeg", "", "Program name on PATH or a full path.",
            applies=RESTART, width=28),
    )),
    ("Advanced timing", True, (
        row("Timeouts", "reconnect_grace_minutes", "Fast re-checks after a drop (min)",
            hint="15 s checks; 0 = off"),
        row("Timeouts", "reconnect_extended_minutes", "Then 30 s checks for (min)", hint="0 = off"),
        row("Timeouts", "error_backoff_max_minutes", "Longest wait after errors (min)",
            hint="0 = retry without waiting (not advised)"),
        row("Timeouts", "poll_jitter_percent", "Check-time jitter (%)", hint="0\u2013100, 0 = exact",
            tip="Random spread so channels are not all checked in the same second."),
    )),
)


def all_rows():
    for _title, _collapsed, rows in GROUPS:
        yield from rows


def default_for(section, key):
    from msr.config import Config
    from msr.control import EXTRA_SETTINGS
    d = dict(Config.DEFAULT_CONFIG.get(section, {}))
    d.update(EXTRA_SETTINGS.get(section, {}))
    return d.get(key, "")


def preview_name(pattern):
    from msr.util import build_filename
    pattern = (pattern or "").strip()
    if not pattern:
        return "(empty - {username}_{timestamp} is used)"
    return build_filename(pattern, "channel", "twitch", "Stream title") + ".mp4"


def _fishtank_test(email, password):
    from msr.platforms import FishtankAuth
    auth = FishtankAuth(None, logging.getLogger("msr.options"), email=email, password=password)
    return bool(auth._login_with_credentials())


def _ffmpeg_check(path):
    from msr.deps import check_ffmpeg
    return check_ffmpeg(path)


class OptionsPanel:
    def __init__(self, container, config, data_dir, apply_setting, on_twitch_changed=None,
                 tooltip=None, api=te, connect_job=tc.ConnectJob, opener=webbrowser.open,
                 ask_dir=None, ask_file=None, fishtank_test=_fishtank_test, ffmpeg_check=_ffmpeg_check,
                 environ=os.environ, sound_test=None, open_updates=None,
                 on_telegram_changed=None, telegram_status=None, telegram_test=None,
                 on_push_wake_changed=None, push_wake_status=None, push_wake_test=None,
                 yt_websub_status=None, yt_websub_sync=None):
        self.config = config
        self.data_dir = data_dir
        self.apply_setting = apply_setting
        self.on_twitch_changed = on_twitch_changed or (lambda: None)
        self.api = api
        self.connect_job = connect_job
        self.opener = opener
        self.ask_dir = ask_dir or (lambda initial: filedialog.askdirectory(parent=self.frame, initialdir=initial or None))
        self.ask_file = ask_file or (lambda initial: filedialog.askopenfilename(parent=self.frame, initialdir=initial or None))
        self.fishtank_test = fishtank_test
        self.ffmpeg_check = ffmpeg_check
        self.environ = environ
        self.sound_test = sound_test
        self.open_updates = open_updates
        self.on_telegram_changed = on_telegram_changed
        self.telegram_status = telegram_status
        self.telegram_test = telegram_test
        self.on_push_wake_changed = on_push_wake_changed
        self.push_wake_status = push_wake_status
        self.push_wake_test = push_wake_test
        self.yt_websub_status = yt_websub_status
        self.yt_websub_sync = yt_websub_sync
        self._tg_labels = []
        self._pw_labels = []
        self.tip = tooltip or Tooltip  # same helper as the rest of the window (msr/tooltip.py)
        self.job = None
        self._foreign = None   # a sign-in started elsewhere (control); shown, not driven
        self._uri = ""
        self._code = ""
        self.vars = {}
        self.hints = {}
        self.groups = {}
        t = _themes.current()

        # Same scrolling frame as the Library overview (scrollbar on the right,
        # wheel over the entries). The form does not stretch: it is as tall as
        # its rows, and a short window scrolls.
        self.area = ScrollArea(container, padding=10)
        self.frame = self.area.frame
        self.canvas = self.area.canvas
        self.scroll = self.area.scroll
        self.body = self.area.body
        self._win = self.area.window

        self._build_twitch(t)
        self._build_push_wake(t)
        if open_updates is not None:
            self._build_updates()
        self._build_telegram(t)
        for title, collapsed, rows in GROUPS:
            self._build_group(title, collapsed, rows, t)
        self.message = ttk.Label(self.body, text="", foreground=t["muted"])
        self.message.pack(fill=tk.X, pady=(6, 0))
        self.refresh_status()

    def _wheel_on(self, event=None):
        self.area.wheel_on(event)

    def _wheel_off(self, event=None):
        self.area.wheel_off(event)

    def _wheel_unmap(self, event):
        self.area.wheel_unmap(event)

    def _wheel(self, event):
        self.area.wheel(event)

    # -- building --

    def _build_twitch(self, t):
        tw = ttk.LabelFrame(self.body, text=" Twitch instant alerts ", padding=(8, 4))
        tw.pack(fill=tk.X)
        r = ttk.Frame(tw)
        r.pack(fill=tk.X)
        self.push_var = tk.BooleanVar(value=bool(self.config.getboolean("Twitch", "push_enabled", False)))
        self.push_cb = ttk.Checkbutton(r, text="Use instant alerts", variable=self.push_var, command=self._toggle_push)
        self.push_cb.pack(side=tk.LEFT)
        self.connect_btn = ttk.Button(r, text="Connect Twitch", command=self.connect)
        self.connect_btn.pack(side=tk.LEFT, padx=(10, 4))
        self.disconnect_btn = ttk.Button(r, text="Disconnect", command=self.disconnect)
        self.disconnect_btn.pack(side=tk.LEFT)
        self.manage_btn = ttk.Button(r, text="Manage on Twitch", command=self.manage)
        self.manage_btn.pack(side=tk.LEFT, padx=(4, 0))
        self.tip(self.manage_btn, MANAGE_TIP)
        self.status = ttk.Label(r, text="")
        self.status.pack(side=tk.LEFT, padx=(10, 0))
        for w in (self.push_cb, self.connect_btn):
            self.tip(w, TWITCH_TIP)
        self.code_row = ttk.Frame(tw)
        self.code_lbl = ttk.Label(self.code_row, text="")
        self.code_lbl.pack(side=tk.LEFT)
        self.link = ttk.Label(self.code_row, text="", cursor="hand2", font=("Segoe UI", 9, "underline"),
                              foreground=t["link"])
        self.link.pack(side=tk.LEFT, padx=(4, 8))
        self.link.bind("<Button-1>", lambda _e: self.open_link())
        ttk.Button(self.code_row, text="Copy code", command=self.copy_code).pack(side=tk.LEFT)
        ttk.Button(self.code_row, text="Cancel", command=self.cancel).pack(side=tk.LEFT, padx=(4, 0))

    def _build_push_wake(self, t):
        """Opt-in external go-live wake via private ntfy/SSE topic (YouTube, TikTok, etc.)."""
        box = ttk.LabelFrame(self.body, text=" External push alerts (YouTube / TikTok / ntfy) ", padding=(8, 4))
        box.pack(fill=tk.X, pady=(8, 0))
        self._pw_box = box

        head = ttk.Frame(box)
        head.pack(fill=tk.X)
        enabled = str(self.config.get("PushWake", "enabled", "false")).strip().lower() in ("1", "true", "yes", "on")
        self.pw_enabled = tk.BooleanVar(value=enabled)

        def _on_pw_toggle():
            on = bool(self.pw_enabled.get())
            self._commit("PushWake", "enabled", "true" if on else "false")
            if on:
                self._set_pw_expanded(True)

        cb = ttk.Checkbutton(
            head, text="Listen for external go-live alerts", variable=self.pw_enabled,
            command=_on_pw_toggle,
        )
        cb.pack(side=tk.LEFT)
        self.tip(cb, "Keeps one idle HTTPS stream open to your private ntfy topic.\n"
                     "Forward TikTok/YouTube phone notifications or YouTube WebSub alerts\n"
                     "to wake enabled channels within seconds without extra site scraping.")
        self.vars[("PushWake", "enabled")] = self.pw_enabled

        self._pw_details = ttk.Frame(box)
        self._pw_expanded = False
        self._pw_toggle_btn = ttk.Button(
            head, text="\u25b8 Configure",
            command=lambda: self._set_pw_expanded(not self._pw_expanded),
        )
        self._pw_toggle_btn.pack(side=tk.LEFT, padx=(10, 0))

        self.pw_head_status = ttk.Label(head, text="", foreground=t["muted"])
        self.pw_head_status.pack(side=tk.LEFT, padx=(10, 0))
        self._pw_labels.append(self.pw_head_status)

        self.pw_intro = ttk.Label(
            self._pw_details,
            text=(
                "Receive instant go-live wakes for YouTube, TikTok, or any site via a private ntfy topic "
                "\u2014 no port forwarding, zero extra site polling. Normal polling stays active as fallback."
            ),
            wraplength=640, foreground=t["muted"],
        )
        self.pw_intro.pack(fill=tk.X, pady=(4, 4))
        self._pw_labels.append(self.pw_intro)

        grid = ttk.Frame(self._pw_details)
        grid.pack(fill=tk.X)
        grid.columnconfigure(2, weight=1)

        # Row 0: Topic URL (stored encrypted; entry stays blank once saved so screenshots never leak it)
        ttk.Label(grid, text="Topic URL").grid(row=0, column=0, sticky="w", pady=1)
        url_cell = ttk.Frame(grid)
        url_cell.grid(row=0, column=1, sticky="w", padx=6, pady=1)
        url_var = tk.StringVar(value="")
        url_entry = ttk.Entry(url_cell, textvariable=url_var, width=28, show="\u2022")
        url_entry.pack(side=tk.LEFT)
        url_entry.bind("<Return>", lambda _e: self._commit_push_wake_secret("topic_url", url_var), add="+")
        url_entry.bind("<FocusOut>", lambda _e: self._commit_push_wake_secret("topic_url", url_var), add="+")
        self.tip(url_entry, "Private ntfy topic URL (e.g. https://ntfy.sh/msr-… or your self-hosted ntfy).\n"
                            "Encrypted at rest and hidden on screen. Click Generate for a random private topic.")
        self.pw_gen_btn = ttk.Button(url_cell, text="Generate", command=self._generate_push_wake_topic)
        self.pw_gen_btn.pack(side=tk.LEFT, padx=(4, 0))
        self.tip(self.pw_gen_btn, "Creates a fresh 192-bit random private ntfy.sh topic, saves it, turns alerts on,\n"
                                  "and copies the URL to your clipboard.")
        self.pw_copy_btn = ttk.Button(url_cell, text="Copy URL", command=self._copy_push_wake_url)
        self.pw_copy_btn.pack(side=tk.LEFT, padx=(4, 0))
        ttk.Button(url_cell, text="Clear",
                   command=lambda: self._clear_push_wake_secret("topic_url", url_var)
                   ).pack(side=tk.LEFT, padx=(4, 0))
        url_hint = ttk.Label(grid, text="", foreground=t["muted"])
        url_hint.grid(row=0, column=2, sticky="w")
        self.hints[("PushWake", "topic_url")] = url_hint
        self.vars[("PushWake", "topic_url")] = url_var
        self._pw_labels.append(url_hint)

        # Row 1: Optional Access token
        ttk.Label(grid, text="Access token").grid(row=1, column=0, sticky="w", pady=1)
        tok_cell = ttk.Frame(grid)
        tok_cell.grid(row=1, column=1, sticky="w", padx=6, pady=1)
        tok_var = tk.StringVar(value="")
        tok_entry = ttk.Entry(tok_cell, textvariable=tok_var, width=28, show="\u2022")
        tok_entry.pack(side=tk.LEFT)
        tok_entry.bind("<Return>", lambda _e: self._commit_push_wake_secret("token", tok_var), add="+")
        tok_entry.bind("<FocusOut>", lambda _e: self._commit_push_wake_secret("token", tok_var), add="+")
        self.tip(tok_entry, "Optional Bearer token (for self-hosted ntfy with auth or ntfy Pro).\n"
                            "Leave blank for a random private ntfy.sh topic. Encrypted at rest.")
        ttk.Button(tok_cell, text="Clear",
                   command=lambda: self._clear_push_wake_secret("token", tok_var)
                   ).pack(side=tk.LEFT, padx=(4, 0))
        tok_hint = ttk.Label(grid, text="", foreground=t["muted"])
        tok_hint.grid(row=1, column=2, sticky="w")
        self.hints[("PushWake", "token")] = tok_hint
        self.vars[("PushWake", "token")] = tok_var
        self._pw_labels.append(tok_hint)

        # Row 2: Automatic YouTube WebSub push (Cloudflare Worker — Option A auto-deploy or Option B manual)
        ttk.Label(grid, text="YouTube push").grid(row=2, column=0, sticky="w", pady=1)
        yt_cell = ttk.Frame(grid)
        yt_cell.grid(row=2, column=1, sticky="w", padx=6, pady=1)
        self.pw_yt_setup_btn = ttk.Button(
            yt_cell, text="Set up YouTube push\u2026", command=self._open_yt_websub_setup,
        )
        self.pw_yt_setup_btn.pack(side=tk.LEFT)
        self.tip(
            self.pw_yt_setup_btn,
            "Guided setup for instant YouTube go-live alerts via a free Cloudflare Worker.\n"
            "Supports 1-click automatic deployment or manual paste; MSR auto-subscribes & renews channels.",
        )
        self.pw_yt_sync_btn = ttk.Button(yt_cell, text="Sync now", command=self._sync_yt_websub)
        self.pw_yt_sync_btn.pack(side=tk.LEFT, padx=(4, 0))
        self.pw_yt_clear_btn = ttk.Button(yt_cell, text="Clear", command=self._clear_yt_websub)
        self.pw_yt_clear_btn.pack(side=tk.LEFT, padx=(4, 0))
        yt_hint = ttk.Label(grid, text="", foreground=t["muted"])
        yt_hint.grid(row=2, column=2, sticky="w")
        self.hints[("PushWake", "yt_worker_url")] = yt_hint
        self._pw_labels.append(yt_hint)

        actions = ttk.Frame(self._pw_details)
        actions.pack(fill=tk.X, pady=(6, 0))
        self.pw_test_btn = ttk.Button(actions, text="Test connection", command=self._push_wake_test)
        self.pw_test_btn.pack(side=tk.LEFT)
        self.tip(self.pw_test_btn, "Sends a harmless test ping to your topic and confirms MSR receives it.")
        self.pw_guide_btn = ttk.Button(actions, text="Setup guide\u2026", command=self._open_push_wake_guide)
        self.pw_guide_btn.pack(side=tk.LEFT, padx=(6, 0))
        self.tip(self.pw_guide_btn, "Ready-to-paste examples for Android (MacroDroid/Tasker), iPhone, curl, and YouTube WebSub.")
        self.pw_status = ttk.Label(actions, text="", foreground=t["muted"], wraplength=420)
        self.pw_status.pack(side=tk.LEFT, padx=(10, 0))
        self._pw_labels.append(self.pw_status)
        self._pw_feedback = None  # (text, tone_token) shown inline next to Test / Setup guide

        self._pw_refresh_hints()
        self._set_pw_expanded(enabled)
        self._refresh_push_wake_status()
        if self.push_wake_status is not None:
            self.frame.after(1500, self._poll_push_wake)

    def _set_pw_expanded(self, expanded):
        self._pw_expanded = bool(expanded)
        if self._pw_expanded:
            if not self._pw_details.winfo_manager():
                self._pw_details.pack(fill=tk.X)
            self._pw_toggle_btn.configure(text="\u25be Hide settings")
        else:
            if self._pw_details.winfo_manager():
                self._pw_details.pack_forget()
            self._pw_toggle_btn.configure(text="\u25b8 Configure")

    def _pw_refresh_hints(self):
        from msr import push_wake as pw
        from msr.config import secret_is_saved
        url_state = secret_is_saved(self.config, "PushWake", "topic_url")
        url_lab = self.hints.get(("PushWake", "topic_url"))
        if url_lab is not None:
            if url_state == "saved":
                masked_url = pw.mask_topic_url(pw.read_topic_url(self.config))
                url_lab.configure(text=f"saved ({masked_url})" if masked_url else "saved \u2014 paste to replace")
            elif url_state == "unreadable":
                url_lab.configure(text="saved on another PC \u2014 paste or click Generate")
            else:
                url_lab.configure(text="not set \u2014 click Generate or paste a URL")
        try:
            self.pw_copy_btn.state(["!disabled"] if url_state == "saved" else ["disabled"])
        except tk.TclError:
            pass

        tok_state = secret_is_saved(self.config, "PushWake", "token")
        tok_lab = self.hints.get(("PushWake", "token"))
        if tok_lab is not None:
            tok_lab.configure(text={
                "saved": "saved \u2014 type to replace",
                "unreadable": "saved on another PC \u2014 type it again",
            }.get(tok_state, "optional (self-hosted or protected ntfy)"))

        from msr import yt_websub as ytw
        try:
            yt_info = (
                self.yt_websub_status() if self.yt_websub_status is not None
                else ytw.config_status_snapshot(self.config, self.data_dir)
            ) or {}
        except Exception:
            yt_info = {}
        yt_configured = bool(yt_info.get("configured"))
        yt_lab = self.hints.get(("PushWake", "yt_worker_url"))
        if yt_lab is not None:
            yt_lab.configure(text=str(yt_info.get("line") or "Not configured"))
        for btn in (getattr(self, "pw_yt_sync_btn", None), getattr(self, "pw_yt_clear_btn", None)):
            if btn is not None:
                try:
                    btn.state(["!disabled"] if yt_configured else ["disabled"])
                except tk.TclError:
                    pass

    def _commit_push_wake_secret(self, key, var):
        val = var.get().strip()
        if not val:
            return
        self._commit("PushWake", key, val)
        var.set("")
        self._pw_refresh_hints()
        self._refresh_push_wake_status()

    def _clear_push_wake_secret(self, key, var):
        var.set("")
        self._commit("PushWake", key, "")
        self._pw_refresh_hints()
        self._refresh_push_wake_status()

    def _set_pw_feedback(self, text, tone="muted"):
        self._pw_feedback = (text, tone) if text else None
        t = _themes.current()
        try:
            self.pw_status.configure(text=text or "", foreground=t[tone])
        except tk.TclError:
            pass

    def _generate_push_wake_topic(self):
        from msr import dialogs, push_wake as pw
        from msr.config import secret_is_saved
        if secret_is_saved(self.config, "PushWake", "topic_url") == "saved":
            if not dialogs.ask_yes_no(
                self.frame,
                "Replace Topic URL",
                "You already have a saved Topic URL.\n\n"
                "Generate a new random Topic URL? Any existing phone rule or script "
                "sending to the old URL will need the new one.",
                default_yes=False,
            ):
                return
        url = pw.generate_private_topic_url()
        try:
            self.apply_setting("PushWake", "topic_url", url)
            if not self.pw_enabled.get():
                self.pw_enabled.set(True)
                self.apply_setting("PushWake", "enabled", "true")
        except Exception as exc:
            self._set_pw_feedback(str(exc), "error")
            self._say(str(exc), error=True)
            return
        self._set_pw_expanded(True)
        self._pw_refresh_hints()
        self._refresh_push_wake_status()
        try:
            self.frame.clipboard_clear()
            self.frame.clipboard_append(url)
            msg = "Generated private Topic URL and copied it to clipboard."
        except tk.TclError:
            msg = "Generated private Topic URL and enabled alerts."
        self._set_pw_feedback(msg, "ok")
        self._say(msg)
        if self.on_push_wake_changed:
            try:
                self.on_push_wake_changed()
            except Exception:
                logging.debug("push wake generate", exc_info=True)

    def _copy_push_wake_url(self):
        from msr import push_wake as pw
        url = pw.read_topic_url(self.config)
        if not url:
            msg = "No Topic URL saved yet \u2014 click Generate first."
            self._set_pw_feedback(msg, "warn")
            self._say(msg, error=True)
            return
        try:
            self.frame.clipboard_clear()
            self.frame.clipboard_append(url)
            self._set_pw_feedback("Topic URL copied to clipboard.", "ok")
            self._say("Topic URL copied to clipboard.")
        except tk.TclError:
            self._set_pw_feedback("Could not copy to clipboard.", "error")
            self._say("Could not copy to clipboard.", error=True)

    def _push_wake_test(self):
        from msr import push_wake as pw
        runner = self.push_wake_test or (lambda: pw.send_test_wake(self.config))
        try:
            self.pw_test_btn.state(["disabled"])
        except tk.TclError:
            pass
        self._set_pw_feedback("Sending test alert\u2026", "info")
        self._say("Sending test alert\u2026")
        self._background(runner, self._push_wake_tested)

    def _push_wake_tested(self, res):
        try:
            self.pw_test_btn.state(["!disabled"])
        except tk.TclError:
            pass
        if res[0] != "ok":
            err = str(res[1])
            self._set_pw_feedback(err, "error")
            self._say(err, error=True)
            return
        result = res[1] if isinstance(res[1], dict) else {"ok": False, "error": str(res[1])}
        if result.get("ok"):
            msg = result.get("message") or "Test alert succeeded."
            self._set_pw_feedback(msg, "ok")
            self._say(msg)
        else:
            err = result.get("error") or "Test alert failed."
            self._set_pw_feedback(err, "error")
            self._say(err, error=True)
        self._refresh_push_wake_status()

    def _open_push_wake_guide(self):
        from msr import dialogs, push_wake as pw
        from msr.config import secret_is_saved
        url = pw.read_topic_url(self.config)
        has_tok = secret_is_saved(self.config, "PushWake", "token") == "saved"
        guide = pw.setup_guide_text(url, has_token=has_tok)
        t = _themes.current()
        win, frame = dialogs.new_dialog(self.frame, "External push alerts \u2014 Setup guide")
        win.resizable(True, True)
        text_wrap = ttk.Frame(frame)
        text_wrap.pack(fill=tk.BOTH, expand=True)
        txt = tk.Text(
            text_wrap, width=78, height=24, wrap=tk.WORD,
            bg=t["log_bg"], fg=t["log_fg"], insertbackground=t["log_fg"],
            selectbackground=t["select_bg"], selectforeground=t["select_fg"],
            relief=tk.FLAT, borderwidth=1, font=("Consolas", 9),
        )
        sb = ttk.Scrollbar(text_wrap, orient=tk.VERTICAL, command=txt.yview)
        txt.configure(yscrollcommand=sb.set)
        txt.insert("1.0", guide)
        txt.configure(state=tk.DISABLED)
        txt.pack(side=tk.LEFT, fill=tk.BOTH, expand=True)
        sb.pack(side=tk.RIGHT, fill=tk.Y)

        btn_row = ttk.Frame(frame)
        btn_row.pack(fill=tk.X, pady=(10, 0))
        if url:
            copy_url_btn = ttk.Button(btn_row, text="Copy Topic URL")

            def _copy_url_in_dlg():
                self._copy_push_wake_url()
                try:
                    copy_url_btn.configure(text="Copied URL!")
                except tk.TclError:
                    pass

            copy_url_btn.configure(command=_copy_url_in_dlg)
            copy_url_btn.pack(side=tk.LEFT)

        copy_guide_btn = ttk.Button(btn_row, text="Copy guide")

        def _copy_guide():
            try:
                win.clipboard_clear()
                win.clipboard_append(guide)
                copy_guide_btn.configure(text="Copied!")
                self._say("Setup guide copied to clipboard.")
            except tk.TclError:
                pass

        copy_guide_btn.configure(command=_copy_guide)
        copy_guide_btn.pack(side=tk.LEFT, padx=(6 if url else 0, 0))
        close_btn = ttk.Button(btn_row, text="Close", command=win.destroy)
        close_btn.pack(side=tk.RIGHT)
        win.bind("<Escape>", lambda _e: win.destroy())
        dialogs.run_modal(win, self.frame, focus=close_btn)

    def _open_yt_websub_setup(self):
        from msr.yt_websub_dialog import open_yt_websub_dialog

        def _after_saved():
            self.pw_enabled.set(bool(self.config.getboolean("PushWake", "enabled", False)))
            if self.pw_enabled.get():
                self._set_pw_expanded(True)
            self._pw_refresh_hints()
            self._refresh_push_wake_status()
            if self.on_push_wake_changed:
                try:
                    self.on_push_wake_changed()
                except Exception:
                    logging.debug("yt websub saved", exc_info=True)

        open_yt_websub_dialog(
            self.frame,
            config=self.config,
            apply_setting=self.apply_setting,
            on_saved=_after_saved,
            sync_channels=self.yt_websub_sync,
            opener=self.opener,
        )
        self._pw_refresh_hints()
        self._refresh_push_wake_status()

    def _sync_yt_websub(self):
        if self.yt_websub_sync is None:
            self._set_pw_feedback("YouTube push sync runs while MSR is open.", "warn")
            return
        try:
            self.pw_yt_sync_btn.state(["disabled"])
        except tk.TclError:
            pass
        self._set_pw_feedback("Subscribing enabled YouTube channels\u2026", "info")

        def _done(res):
            self._pw_refresh_hints()
            if res[0] != "ok":
                self._set_pw_feedback(str(res[1]), "error")
                return
            result = res[1] if isinstance(res[1], dict) else {"ok": False, "error": str(res[1])}
            if result.get("ok"):
                self._set_pw_feedback(result.get("message") or "YouTube channels subscribed.", "ok")
            else:
                self._set_pw_feedback(result.get("error") or "YouTube subscription sync failed.", "error")

        self._background(self.yt_websub_sync, _done)

    def _clear_yt_websub(self):
        self._commit("PushWake", "yt_worker_url", "")
        self._commit("PushWake", "yt_hub_secret", "")
        self._pw_refresh_hints()
        self._set_pw_feedback("Cleared YouTube Worker URL.", "muted")

    def _reflect_push_wake(self, key):
        if key in ("topic_url", "token", "yt_worker_url", "yt_hub_secret"):
            var = self.vars.get(("PushWake", key))
            if var is not None:
                var.set("")
            self._pw_refresh_hints()
            self._refresh_push_wake_status()
            return
        var = self.vars.get(("PushWake", key))
        if var is None:
            return
        cur = self.config.get("PushWake", key, "false")
        on = str(cur).strip().lower() in ("1", "true", "yes", "on")
        var.set(on)
        if key == "enabled" and on:
            self._set_pw_expanded(True)
        self._refresh_push_wake_status()

    def _refresh_push_wake_status(self):
        from msr import push_wake as pw
        try:
            info = (self.push_wake_status() if self.push_wake_status is not None
                    else pw.config_status_snapshot(self.config)) or {}
        except Exception:
            info = {}
        line = str(info.get("line") or "")
        state = str(info.get("state") or "off")
        t = _themes.current()
        if state == "connected":
            colour = t["ok"]
        elif state in ("error", "unconfigured"):
            colour = t["error"] if state == "error" else t["warn"]
        else:
            colour = t["muted"]
        sig = (line, colour)
        if sig != getattr(self, "_pw_status_sig", None):
            self._pw_status_sig = sig
            try:
                self.pw_head_status.configure(text="" if state == "off" else line, foreground=colour)
                if not getattr(self, "_pw_feedback", None):
                    self.pw_status.configure(text=line, foreground=colour)
            except tk.TclError:
                return
        self._pw_refresh_hints()
        return bool(info.get("enabled"))

    def _poll_push_wake(self):
        try:
            if not self.frame.winfo_exists():
                return
            visible = bool(self.frame.winfo_viewable())
        except tk.TclError:
            return
        enabled = self._refresh_push_wake_status() if visible else False
        delay = 1500 if (visible and enabled) else 5000
        try:
            self.frame.after(delay, self._poll_push_wake)
        except tk.TclError:
            pass

    def _build_updates(self):
        """Shortcut to the Updates window (versions, one-click pip update with rollback)."""
        box = ttk.LabelFrame(self.body, text=" Updates ", padding=(8, 4))
        box.pack(fill=tk.X, pady=(8, 0))
        btn = ttk.Button(box, text="Updates\u2026", command=self.open_updates)
        btn.pack(side=tk.LEFT)
        ttk.Label(box, text="yt-dlp, streamlink, ffmpeg and packages; nothing updates on its own",
                  style="Muted.TLabel").pack(side=tk.LEFT, padx=(10, 0))
        self.tip(btn, "When a site stops recording, an old yt-dlp / streamlink is the usual cause.\n"
                      "Updates are one click and the previous version is put back if it fails.")

    def _build_telegram(self, t):
        """Upload finished recordings into one forum topic. Dense, same widgets as the other groups."""
        from msr import telegram_api
        from msr.config import secret_is_saved
        box = ttk.LabelFrame(self.body, text=" Telegram ", padding=(8, 4))
        box.pack(fill=tk.X, pady=(8, 0))
        self._tg_box = box
        self._tg_widgets = []
        installed = telegram_api.installed()
        self._tg_installed = installed

        def remember(widget):
            self._tg_widgets.append(widget)
            if not installed:
                try:
                    widget.state(["disabled"])
                except tk.TclError:
                    widget.configure(state=tk.DISABLED)
            return widget

        head = ttk.Frame(box)
        head.pack(fill=tk.X)
        enabled = str(self.config.get("Telegram", "enabled", "false")).strip().lower() in ("1", "true", "yes", "on")
        self.tg_enabled = tk.BooleanVar(value=enabled)

        def _on_tg_toggle_enabled():
            on = bool(self.tg_enabled.get())
            self._commit("Telegram", "enabled", "true" if on else "false")
            if on:
                self._set_tg_expanded(True)

        cb = remember(ttk.Checkbutton(
            head, text="Upload finished recordings", variable=self.tg_enabled,
            command=_on_tg_toggle_enabled))
        cb.pack(side=tk.LEFT)
        self.tip(cb, "After a recording is remuxed, MSR uploads it in the background.\n"
                     "A channel is included only when this is on and that channel's\n"
                     "Telegram box is ticked. Off until you turn this on.")
        self.vars[("Telegram", "enabled")] = self.tg_enabled

        self._tg_details = ttk.Frame(box)
        self._tg_expanded = False
        self._tg_toggle_btn = ttk.Button(
            head, text="\u25b8 Configure",
            command=lambda: self._set_tg_expanded(not self._tg_expanded),
        )
        self._tg_toggle_btn.pack(side=tk.LEFT, padx=(10, 0))
        if not installed:
            self._tg_head_note = ttk.Label(head, text="(Telethon not installed)", foreground=t["warn"])
            self._tg_head_note.pack(side=tk.LEFT, padx=(8, 0))
        else:
            self._tg_head_note = None

        hint = ("Telethon is not installed, so this is off. Install it (pip install Telethon) and restart MSR."
                if not installed else
                "Bot token only — MSR never logs in as you. Files over 2000 MB are split, without re-encoding.")
        self.tg_intro = ttk.Label(self._tg_details, text=hint, wraplength=640, foreground=t["warn" if not installed else "muted"])
        self.tg_intro.pack(fill=tk.X, pady=(4, 4))
        self._tg_labels.append(self.tg_intro)

        grid = ttk.Frame(self._tg_details)
        grid.pack(fill=tk.X)
        grid.columnconfigure(2, weight=1)
        self._tg_grid = grid
        specs = (
            ("api_id", "API id", "from my.telegram.org", 12, False),
            ("api_hash", "API hash", "", 22, True),
            ("bot_token", "Bot token", "from BotFather", 22, True),
            ("chat_id", "Group id", "supergroup, starts with -100", 18, False),
            ("topic_id", "Topic id", "last number in the t.me/c/… link", 8, False),
            ("owner_id", "Your user id", "so MSR can confirm the group is yours", 14, False),
        )
        for row_i, (key, label, hint_text, width, secret) in enumerate(specs):
            ttk.Label(grid, text=label).grid(row=row_i, column=0, sticky="w", pady=1)
            cell = ttk.Frame(grid)
            cell.grid(row=row_i, column=1, sticky="w", padx=6, pady=1)
            current = "" if secret else str(self.config.get("Telegram", key, "") or "")
            var = tk.StringVar(value=current)
            entry = remember(ttk.Entry(cell, textvariable=var, width=width, show="\u2022" if secret else ""))
            entry.pack(side=tk.LEFT)
            entry.bind("<Return>", lambda e, k=key, v=var, s=secret: self._commit_telegram(k, v, s), add="+")
            entry.bind("<FocusOut>", lambda e, k=key, v=var, s=secret: self._commit_telegram(k, v, s), add="+")
            if secret:
                remember(ttk.Button(cell, text="Clear",
                                    command=lambda k=key, v=var: self._clear_telegram(k, v))
                         ).pack(side=tk.LEFT, padx=(4, 0))
            text = hint_text
            if secret:
                text = {"saved": "saved — type to replace",
                        "unreadable": "saved on another PC — type it again"}.get(
                    secret_is_saved(self.config, "Telegram", key), "not set")
            lab = ttk.Label(grid, text=text, foreground=t["muted"])
            lab.grid(row=row_i, column=2, sticky="w")
            self.hints[("Telegram", key)] = lab
            self._tg_labels.append(lab)
            self.vars[("Telegram", key)] = var
            self.tip(entry, {
                "api_id": "The number from my.telegram.org → API development tools. Not a secret.",
                "api_hash": "From the same page. Encrypted at rest (Windows DPAPI, or a key\n"
                            "private to your user on Linux). Never logged.",
                "bot_token": "BotFather gives this. The bot is added to your group as an admin.\n"
                             "MSR does not log in with your phone number. Encrypted at rest, same as the api hash.",
                "chat_id": "From a topic link t.me/c/1234567890/55 the group id is -1001234567890.",
                "topic_id": "The number after the last slash in that link (55 in the example). General is often 1.",
                "owner_id": "Your numeric Telegram user id. Uploads are refused if this user is not in the group.",
            }[key])

        delete = str(self.config.get("Telegram", "delete_after_upload", "false")).strip().lower() in ("1", "true", "yes", "on")
        self.tg_delete = tk.BooleanVar(value=delete)
        del_row = ttk.Frame(self._tg_details)
        del_row.pack(fill=tk.X, pady=(4, 0))
        del_cb = remember(ttk.Checkbutton(
            del_row, text="Delete the local file after Telegram confirms every part",
            variable=self.tg_delete,
            command=lambda: self._commit("Telegram", "delete_after_upload",
                                         "true" if self.tg_delete.get() else "false")))
        del_cb.pack(side=tk.LEFT)
        self.vars[("Telegram", "delete_after_upload")] = self.tg_delete
        self.tip(del_cb, "Off unless you tick this. The file is removed only after every part\n"
                         "has been confirmed. A failed or partial upload keeps it.")
        self.tg_delete_warn = ttk.Label(
            self._tg_details, text="Off by default. A failed or partial upload keeps the recording. Deleting it cannot be undone.",
            foreground=t["warn"], wraplength=640)
        self.tg_delete_warn.pack(fill=tk.X)
        self._tg_labels.append(self.tg_delete_warn)

        actions = ttk.Frame(self._tg_details)
        actions.pack(fill=tk.X, pady=(4, 0))
        self.tg_test = remember(ttk.Button(actions, text="Send test message", command=self._telegram_test))
        self.tg_test.pack(side=tk.LEFT)
        self.tip(self.tg_test, "Posts one plain sentence in the topic and checks the bot, the group and your user id.")
        self.tg_status = ttk.Label(actions, text="", foreground=t["muted"])
        self.tg_status.pack(side=tk.LEFT, padx=(10, 0))
        self._tg_labels.append(self.tg_status)
        self._set_tg_expanded(enabled)
        if self.telegram_status is not None:
            self.frame.after(1000, self._poll_telegram)

    def _set_tg_expanded(self, expanded):
        self._tg_expanded = bool(expanded)
        if self._tg_expanded:
            if not self._tg_details.winfo_manager():
                self._tg_details.pack(fill=tk.X)
            self._tg_toggle_btn.configure(text="\u25be Hide settings")
        else:
            if self._tg_details.winfo_manager():
                self._tg_details.pack_forget()
            self._tg_toggle_btn.configure(text="\u25b8 Configure")

    def _commit_telegram(self, key, var, secret):
        if secret:
            if var.get():
                self._commit("Telegram", key, var.get())
                var.set("")
                self._telegram_secret_hint(key)
            return
        self._commit("Telegram", key, var.get())

    def _clear_telegram(self, key, var):
        var.set("")
        self._commit("Telegram", key, "")
        self._telegram_secret_hint(key)

    def _telegram_secret_hint(self, key):
        from msr.config import secret_is_saved
        lab = self.hints.get(("Telegram", key))
        if lab is None:
            return
        text = {"saved": "saved — type to replace",
                "unreadable": "saved on another PC — type it again"}.get(
            secret_is_saved(self.config, "Telegram", key), "not set")
        lab.configure(text=text)

    def _reflect_telegram(self, key):
        if key in ("api_hash", "bot_token"):
            var = self.vars.get(("Telegram", key))
            if var is not None:
                var.set("")
            self._telegram_secret_hint(key)
            return
        var = self.vars.get(("Telegram", key))
        if var is None:
            return
        cur = self.config.get("Telegram", key, "")
        if isinstance(var, tk.BooleanVar):
            on = str(cur).strip().lower() in ("1", "true", "yes", "on")
            var.set(on)
            if key == "enabled" and on:
                self._set_tg_expanded(True)
        else:
            var.set(str(cur or ""))

    def _telegram_test(self):
        if not self.telegram_test:
            self._say("The test runs while MSR is open.", error=True)
            return
        try:
            self.tg_test.state(["disabled"])
        except tk.TclError:
            pass
        self._background(self.telegram_test, self._telegram_tested)

    def _telegram_tested(self, res):
        if self._tg_installed:
            try:
                self.tg_test.state(["!disabled"])
            except tk.TclError:
                pass
        if res[0] != "ok":
            self._say(str(res[1]), error=True)
            return
        result = res[1] if isinstance(res[1], dict) else {"ok": False, "error": str(res[1])}
        if result.get("ok"):
            self._say("Test message sent to the topic.")
        else:
            self._say(result.get("error") or "Test failed.", error=True)

    def _poll_telegram(self):
        try:
            if not self.frame.winfo_exists():
                return
            visible = bool(self.frame.winfo_viewable())
        except tk.TclError:
            return
        enabled = False
        if self.telegram_status is not None and visible:
            try:
                info = self.telegram_status() or {}
            except Exception:
                info = {}
            enabled = bool(info.get("enabled"))
            line = str(info.get("line") or "")
            error = str(info.get("error") or "")
            t = _themes.current()
            colour = t["error"] if info.get("state") in ("paused", "missing") and error else t["muted"]
            sig = (line, colour)
            if sig != getattr(self, "_tg_status_sig", None):
                self._tg_status_sig = sig
                try:
                    self.tg_status.configure(text=line, foreground=colour)
                except tk.TclError:
                    return
        delay = 1000 if (visible and enabled) else 5000
        try:
            self.frame.after(delay, self._poll_telegram)
        except tk.TclError:
            pass

    def _build_group(self, title, collapsed, rows, t):
        holder = ttk.Frame(self.body)
        holder.pack(fill=tk.X, pady=(8, 0))
        box = ttk.LabelFrame(holder, text=f" {title} ", padding=(8, 4))
        box.columnconfigure(2, weight=1)
        if collapsed:
            btn = ttk.Button(holder, text=f"\u25b8 {title}")

            def toggle(b=btn, f=box, name=title):
                if f.winfo_manager():
                    f.pack_forget()
                    b.configure(text=f"\u25b8 {name}")
                else:
                    f.pack(fill=tk.X)
                    b.configure(text=f"\u25be {name}")
            btn.configure(command=toggle)
            btn.pack(anchor="w")
            self.groups[title] = (box, toggle)
        else:
            box.pack(fill=tk.X)
            self.groups[title] = (box, None)
        for i, spec in enumerate(rows):
            self._build_row(box, i, spec, t)
        if title == "Folders":
            self.cookie_warn = ttk.Label(box, text="", foreground=t["warn"])
            self.cookie_warn.grid(row=len(rows), column=0, columnspan=3, sticky="w")
            self._cookie_warning()
        elif title == "Sounds" and sys.platform != "win32":
            self._sounds_note = ttk.Label(
                box,
                text="System sound alerts use Windows sounds and are silent on Linux.",
                foreground=t["muted"],
            )
            self._sounds_note.grid(row=len(rows), column=0, columnspan=3, sticky="w", pady=(2, 0))

    def _run_sound_test(self, ev):
        if not self.sound_test:
            return
        res = self.sound_test(ev)
        if res is False:
            self._say("System sound alerts are Windows-only." if sys.platform != "win32"
                      else "Could not play system sound.")

    def _build_row(self, box, i, spec, t):
        s, k, kind = spec["section"], spec["key"], spec["kind"]
        cur = self.config.get(s, k, default_for(s, k))
        if kind in ("bool", "sound"):
            v = tk.BooleanVar(value=str(cur).strip().lower() in ("1", "true", "yes", "on"))
            w = ttk.Checkbutton(box, text=spec["label"], variable=v,
                                command=lambda: self._commit(s, k, "true" if v.get() else "false"))
            w.grid(row=i, column=0, columnspan=1 if kind == "sound" else 2 if spec["hint"] else 3,
                   sticky="w", pady=1)
            if kind == "bool" and spec["hint"]:
                hint = ttk.Label(box, text=spec["hint"], foreground=t["muted"])
                hint.grid(row=i, column=2, sticky="w")
                self.hints[(s, k)] = hint
            if kind == "sound":
                ttk.Button(box, text="Test", width=6,
                           command=lambda ev=spec["choices"][0]: self._run_sound_test(ev)
                           ).grid(row=i, column=1, sticky="w", padx=6, pady=1)
        else:
            ttk.Label(box, text=spec["label"]).grid(row=i, column=0, sticky="w", pady=1)
            cell = ttk.Frame(box)
            cell.grid(row=i, column=1, sticky="w", padx=6, pady=1)
            v = tk.StringVar(value="" if kind == "password" else cur)
            if kind == "choice":
                w = ttk.Combobox(cell, textvariable=v, values=spec["choices"], width=spec["width"])
                w.bind("<<ComboboxSelected>>", lambda _e: self._commit(s, k, v.get()), add="+")
            else:
                w = ttk.Entry(cell, textvariable=v, width=spec["width"], show="\u2022" if kind == "password" else "")
            w.pack(side=tk.LEFT)
            for ev in ("<Return>", "<FocusOut>"):
                w.bind(ev, lambda _e: self._commit_field(spec, v), add="+")
            if kind in ("dir", "file", "dirlist", "ffmpeg"):
                ttk.Button(cell, text="\u2026", width=3, command=lambda: self._browse(spec, v)).pack(side=tk.LEFT, padx=(2, 0))
            if kind == "ffmpeg":
                ttk.Button(cell, text="Check", command=lambda: self.check_ffmpeg(v.get())).pack(side=tk.LEFT, padx=(4, 0))
            if kind == "password":
                def _clear_pw(sec=s, key=k, var=v):
                    var.set("")
                    self._commit(sec, key, "")
                    self._password_hint()
                ttk.Button(cell, text="Clear", command=_clear_pw).pack(side=tk.LEFT, padx=(4, 0))
                ttk.Button(cell, text="Test login", command=self.test_fishtank).pack(side=tk.LEFT, padx=(4, 0))
            hint = ttk.Label(box, text=spec["hint"], foreground=t["muted"])
            hint.grid(row=i, column=2, sticky="w")
            self.hints[(s, k)] = hint
            if kind == "pattern":
                v.trace_add("write", lambda *_: self._preview_pattern(v.get()))
                self._preview_pattern(cur)
            if kind == "password":
                self._password_hint()
            if (s, k) == ("Clipping", "screenshot_quality"):
                self._quality_hint()
        if spec["tip"]:
            self.tip(w, spec["tip"])
        self.vars[(s, k)] = v

    # -- row helpers --

    def _preview_pattern(self, pattern):
        h = self.hints.get(("Recording", "filename_pattern"))
        if h is not None:
            try:
                h.configure(text="\u2192 " + preview_name(pattern))
            except Exception:
                h.configure(text="")

    def _quality_hint(self):
        fmt = (self.config.get("Clipping", "screenshot_format", "jpg") or "jpg").lower()
        h = self.hints.get(("Clipping", "screenshot_quality"))
        if h is not None:
            h.configure(text={"png": "png ignores quality", "webp": "50\u2013100, higher is better"}
                        .get(fmt, "2\u201331, lower is better"))

    def _password_hint(self):
        h = self.hints.get(("Fishtank", "password"))
        if h is None:
            return
        from msr.config import FISHTANK_PASSWORD_ENV
        if (self.environ.get(FISHTANK_PASSWORD_ENV) or "").strip():
            text = f"set by {FISHTANK_PASSWORD_ENV} (wins)"
        else:
            from msr.config import secret_is_saved
            text = {"saved": "saved - type to replace",
                    "unreadable": "saved on another PC/user - type it again"}.get(
                secret_is_saved(self.config, "Fishtank", "password"), "not set")
        h.configure(text=text)

    def _commit_field(self, spec, v):
        if spec["kind"] == "password":
            if v.get():
                self._commit(spec["section"], spec["key"], v.get())
                v.set("")
            return
        self._commit(spec["section"], spec["key"], v.get())

    def _browse(self, spec, v):
        cur = v.get().strip()
        if spec["kind"] in ("file", "ffmpeg"):
            got = self.ask_file(os.path.dirname(cur) if cur else "")
        else:
            got = self.ask_dir(cur.split(";")[-1].strip() if cur and cur.lower() != "off" else "")
        if not got:
            return
        got = os.path.normpath(got)
        if spec["kind"] == "dirlist":
            parts = [p.strip() for p in cur.split(";") if p.strip()]
            if got not in parts:
                parts.append(got)
            got = ";".join(parts)
        v.set(got)
        self._commit(spec["section"], spec["key"], got)

    def cookies_path(self):
        """Configured cookies file, else the auto-found one ('' if none)."""
        cur = str(self.config.get("Paths", "cookies_file", "") or "").strip()
        if cur:
            return cur
        try:
            from msr.util import find_cookies_file
            return find_cookies_file(self.config) or ""
        except Exception:
            return ""

    def _cookie_warning(self):
        lbl = getattr(self, "cookie_warn", None)
        if lbl is None:
            return
        if in_synced_folder(self.cookies_path()):
            lbl.configure(text="\u26a0 " + COOKIE_SYNC_WARNING)
            lbl.grid()
        else:
            lbl.configure(text="")
            lbl.grid_remove()

    def _say(self, text, error=False):
        t = _themes.current()
        self.message.configure(text=text, foreground=t["error"] if error else t["muted"])

    def _commit(self, section, key, value):
        from msr.config import SECRET_KEYS, secret_is_saved
        current = self.config.get(section, key, default_for(section, key))
        if str(value).strip() == str(current or "").strip():
            # Encrypted secrets live in <key>_dpapi / <key>_box while the plaintext
            # key is ""; allow Clear ("") to reach apply_setting so the saved copy is removed.
            clearing_saved_secret = (
                (section, key) in SECRET_KEYS
                and not str(value).strip()
                and bool(secret_is_saved(self.config, section, key))
            )
            if not clearing_saved_secret:
                return
        try:
            saved = self.apply_setting(section, key, value)
        except Exception as e:
            self._say(str(e), error=True)
            self.reflect(section, key)
            return
        from msr.control import masked
        spec = next((r for r in all_rows() if (r["section"], r["key"]) == (section, key)), None)
        when = {NOW: "", RESTART: " (applies after restarting MSR)",
                NEXT: " (applies from the next recording)"}.get(spec["applies"] if spec else NOW, "")
        label = spec["label"] if spec else f"{section}.{key}"
        shown = masked(key, saved)
        self._say(f"Saved {label}" + (f" = {shown}" if shown not in ("", "<set>") else "") + when)
        self.reflect(section, key)
        if section == "Telegram" and self.on_telegram_changed:
            try:
                self.on_telegram_changed()
            except Exception:
                logging.debug("telegram setting", exc_info=True)
        if section == "PushWake" and self.on_push_wake_changed:
            try:
                self.on_push_wake_changed()
            except Exception:
                logging.debug("push wake setting", exc_info=True)

    def reflect(self, section, key):
        """Show the stored value (after a failed edit or a change from elsewhere)."""
        if (section, key) == ("Twitch", "push_enabled"):
            self.push_var.set(bool(self.config.getboolean("Twitch", "push_enabled", False)))
            return
        if (section, key) == ("Clipping", "screenshot_format"):
            self._quality_hint()
        if (section, key) in (("Paths", "cookies_file"), ("Paths", "streams_dir")):
            self._cookie_warning()
        if (section, key) == ("Fishtank", "password"):
            self._password_hint()
            return
        if section == "Telegram":
            self._reflect_telegram(key)
            return
        if section == "PushWake":
            self._reflect_push_wake(key)
            return
        v = self.vars.get((section, key))
        if v is None:
            return
        cur = self.config.get(section, key, default_for(section, key))
        if isinstance(v, tk.BooleanVar):
            v.set(str(cur).strip().lower() in ("1", "true", "yes", "on"))
        else:
            v.set(cur)

    # -- background checks (thread + after(); never block Tk) --

    def _background(self, work, done):
        box = []
        threading.Thread(target=lambda: box.append(self._safe(work)), daemon=True, name="options-check").start()

        def pick(tries=0):
            if box:
                done(box[0])
            elif tries < 240:
                self.frame.after(250, lambda: pick(tries + 1))
        self.frame.after(100, pick)

    @staticmethod
    def _safe(work):
        try:
            return ("ok", work())
        except Exception as e:
            return ("error", type(e).__name__)

    def check_ffmpeg(self, path):
        path = (path or "ffmpeg").strip() or "ffmpeg"
        h = self.hints[("Advanced", "ffmpeg_path")]
        h.configure(text="checking\u2026", foreground=_themes.current()["muted"])

        def done(res):
            t = _themes.current()
            ver = res[1] if res[0] == "ok" else None
            h.configure(text=(f"ffmpeg {str(ver).split()[0]}" if ver else "does not run"),
                        foreground=t["ok"] if ver else t["error"])
        self._background(lambda: self.ffmpeg_check(path), done)

    def test_fishtank(self):
        from msr.config import fishtank_password
        email = str(self.vars[("Fishtank", "email")].get() or "").strip()
        typed = self.vars[("Fishtank", "password")].get()
        password = typed or fishtank_password(self.config)
        h = self.hints[("Fishtank", "password")]
        if not email or not password:
            h.configure(text="enter email and password first", foreground=_themes.current()["warn"])
            return
        h.configure(text="testing\u2026", foreground=_themes.current()["muted"])

        def done(res):
            t = _themes.current()
            ok = res == ("ok", True)
            h.configure(text="login OK" if ok else "login failed", foreground=t["ok"] if ok else t["error"])
        self._background(lambda: self.fishtank_test(email, password), done)

    # -- Twitch --

    def client_id(self):
        return tc.client_id_for(self.config)

    def _toggle_push(self):
        self._commit("Twitch", "push_enabled", "true" if self.push_var.get() else "false")
        self.on_twitch_changed()

    def refresh_status(self, state=None, login=None):
        if state is None:
            state, login = tc.status_of(self.data_dir, self.client_id(), self.api)
        t = _themes.current()
        busy = bool(self.job and self.job.running())
        foreign = bool(self._foreign and self._foreign.running())
        if foreign:
            text, color = "Sign-in already in progress (started by an agent)\u2026", t["info"]
            busy = True
        elif busy:
            text, color = "Waiting for approval on twitch.tv\u2026", t["info"]
        elif state == "connected":
            text, color = f"Connected as {login or '?'}", t["ok"]
        elif state == "expired":
            text, color = "Expired \u2013 connect again", t["warn"]
        else:
            text, color = "Not connected", t["muted"]
        self.state = state
        self.status.configure(text=text, foreground=color)
        self.connect_btn.configure(state=tk.DISABLED if busy else tk.NORMAL,
                                   text="Reconnect" if state == "connected" else "Connect Twitch")
        self.disconnect_btn.configure(state=tk.NORMAL if state != "none" and not busy else tk.DISABLED)
        if not busy:
            self.code_row.pack_forget()

    def connect(self):
        if self.job and self.job.running():
            return
        other = tc.active()
        if other is not None and other is not self.job:
            return self._show_foreign(other)
        self._say("")
        job = self.connect_job(self.client_id(), self.data_dir, api=self.api)
        job.owner = "options"
        try:
            self.job = job.start()
        except tc.SignInBusy as e:
            return self._show_foreign(e.job)
        self.refresh_status()
        self.frame.after(100, self._poll)

    def cancel(self):
        job = self.job or self._foreign or tc.active()
        if job:
            job.cancel()

    def _show_foreign(self, job):
        """Another sign-in runs: show its code and state; poll until it ends."""
        first = self._foreign is not job
        self._foreign = job
        info = getattr(job, "info", {}) or {}
        if info.get("user_code") and info.get("user_code") != self._code:
            self._code = info["user_code"]
            self._uri = te.safe_verification_uri(info.get("verification_url"), self._code)
            self.code_lbl.configure(text=f"Code {self._code} \u2013 open")
            self.link.configure(text=self._uri)
            self.code_row.pack(fill=tk.X, pady=(4, 0))
        if first:
            self._say("A Twitch sign-in is already in progress; approve it or Cancel.")
        if job.running():
            self.refresh_status()
            self.frame.after(250, lambda: self._foreign is job and self._show_foreign(job))
        else:
            self._foreign = None
            self._say("")
            self.refresh_status()

    def disconnect(self):
        """Revoke + delete on a thread so a slow network never freezes the GUI."""
        self.disconnect_btn.configure(state=tk.DISABLED)
        self._say("Disconnecting\u2026")

        def done(res):
            if res != ("ok", True):
                logging.getLogger("msr.options").warning(
                    "Twitch: could not revoke the token online; deleted it locally. "
                    "Use Manage on Twitch to remove MSR's access.")
                self._say("Disconnected locally (Twitch unreachable) \u2013 use Manage on Twitch to remove access.")
            else:
                self._say("Twitch disconnected; timed checks continue.")
            self.refresh_status()
            self.on_twitch_changed()
        self._background(lambda: tc.disconnect(self.data_dir, self.api), done)

    def manage(self):
        self.opener(MANAGE_URL)

    def open_link(self):
        if self._uri:
            self.opener(te.safe_verification_uri(self._uri, self._code))

    def copy_code(self):
        if self._code:
            self.frame.clipboard_clear()
            self.frame.clipboard_append(self._code)
            self._say("Code copied.")

    def _poll(self):
        job = self.job
        if job is None:
            return
        try:
            while True:
                self._handle(job.events.get_nowait())
        except Exception:
            pass
        if job.running() or not job.events.empty():
            self.frame.after(250, self._poll)
        else:
            self.refresh_status()

    def _handle(self, ev):
        kind = ev[0]
        if kind == "code":
            self._code = ev[2]
            self._uri = te.safe_verification_uri(ev[1], self._code)
            self.code_lbl.configure(text=f"Code {self._code} \u2013 open")
            self.link.configure(text=self._uri)
            self.code_row.pack(fill=tk.X, pady=(4, 0))
            self._say(f"Approve in the browser within {int(ev[3]) // 60} min.")
        elif kind == "connected":
            self.job = None
            if not self.push_var.get():
                self.push_var.set(True)
                self._commit("Twitch", "push_enabled", "true")
            self._say("Connected. Instant alerts start now for running sessions.")
            self.refresh_status("connected", ev[1])
            self.on_twitch_changed()
        else:
            self.job = None
            self._say({"expired": "Code expired \u2013 click Connect Twitch again.",
                       "cancelled": "Cancelled."}.get(kind, f"Twitch: {ev[-1]}"))
            self.refresh_status()

    def activate(self):
        """Tab opened: validate the saved token on a thread."""
        cid = self.client_id()

        def done(res):
            if res[0] == "ok" and not (self.job and self.job.running()) and not self._foreign:
                self.refresh_status(*res[1])
        other = tc.active()
        if other is not None and other is not self.job:
            self._show_foreign(other)
        self._background(lambda: tc.check_online(self.data_dir, cid, self.api), done)

    def apply_theme(self):
        t = _themes.current()
        self.area.apply_theme()
        self.link.configure(foreground=t["link"])
        for h in self.hints.values():
            h.configure(foreground=t["muted"])
        if getattr(self, "_tg_head_note", None) is not None:
            self._tg_head_note.configure(foreground=t["warn"])
        if getattr(self, "_sounds_note", None) is not None:
            self._sounds_note.configure(foreground=t["muted"])
        if getattr(self, "tg_intro", None) is not None:
            self.tg_intro.configure(foreground=t["warn" if not self._tg_installed else "muted"])
        if getattr(self, "tg_delete_warn", None) is not None:
            self.tg_delete_warn.configure(foreground=t["warn"])
        if getattr(self, "tg_status", None) is not None and not (self.tg_status.cget("text") or ""):
            self.tg_status.configure(foreground=t["muted"])
        if getattr(self, "pw_intro", None) is not None:
            self.pw_intro.configure(foreground=t["muted"])
        self._pw_status_sig = None
        if getattr(self, "_pw_feedback", None):
            fb_text, fb_tone = self._pw_feedback
            self._set_pw_feedback(fb_text, fb_tone)
        if getattr(self, "pw_status", None) is not None:
            self._refresh_push_wake_status()
        self._preview_pattern(self.vars[("Recording", "filename_pattern")].get())
        self.refresh_status()
