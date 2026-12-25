"""config.ini defaults and accessors."""
import datetime
import io
import logging
import os
import shutil
import subprocess
import configparser

from msr import dpapi, history, storage

# Values are literal: a ``%`` in a password or a filename pattern must not be read as
# interpolation (the default parser raises on ``100%`` and on ``P@ss%word``).
# Every ConfigParser in the program is built through this.
def new_parser(**kwargs):
    kwargs.setdefault("interpolation", None)
    return configparser.ConfigParser(**kwargs)


def default_streams_dir():
    """Recordings folder for a fresh config.ini (not ``E:\\Streams``).

    Windows: ``%USERPROFILE%\\Videos\\Multi-Stream Recorder``
    POSIX: ``~/Videos/Multi-Stream Recorder``
    Existing config.ini values are left alone.
    """
    if os.name == "nt":
        base = os.environ.get("USERPROFILE") or os.path.expanduser("~")
        videos = os.path.join(base, "Videos")
    else:
        videos = os.path.join(os.path.expanduser("~"), "Videos")
    return os.path.join(videos, "Multi-Stream Recorder")


def parser_getfloat(parser, section, key, default):
    """float from a ConfigParser; invalid/missing → *default* (never raises)."""
    try:
        return parser.getfloat(section, key, fallback=default)
    except (ValueError, TypeError, configparser.Error):
        return default


def parser_getint(parser, section, key, default):
    try:
        return parser.getint(section, key, fallback=default)
    except (ValueError, TypeError, configparser.Error):
        return default


def parser_getboolean(parser, section, key, default):
    try:
        return parser.getboolean(section, key, fallback=default)
    except (ValueError, TypeError, configparser.Error):
        return default


# (section, key, kind, default, min_v, max_v)
# kind is 'float', 'int', or 'bool'. min_v/max_v None = no clamp.
# Values outside the range are reset to *default* (not silently clamped),
# except where 0 is a documented "off" (max_record_hours, max_file_size_gb,
# min_disk_space_gb, auto_purge_days, max_log_size_mb).
def _coerce_specs():
    return (
        ("Recording", "max_record_hours", "float", 12.0, 0.0, None),
        ("Recording", "max_file_size_gb", "float", 8.0, 0.0, None),
        ("Recording", "min_disk_space_gb", "float", 5.0, 0.0, None),
        ("Recording", "min_file_size_mb", "float", 2.0, 0.0, None),
        ("Timeouts", "stream_check_timeout", "int", 30, 1, None),
        ("Timeouts", "ffmpeg_timeout", "int", 600, 1, None),
        ("Timeouts", "poll_interval_minutes", "float", 3.0, 0.5, 120.0),
        ("Timeouts", "poll_jitter_percent", "int", 20, 0, 100),
        ("Timeouts", "error_backoff_max_minutes", "float", 15.0, 0.0, None),
        ("Timeouts", "reconnect_grace_minutes", "int", 3, 0, None),
        ("Timeouts", "reconnect_extended_minutes", "int", 10, 0, None),
        ("Timeouts", "file_creation_timeout", "int", 60, 1, None),
        ("Cleanup", "auto_purge_days", "int", 7, 0, None),
        ("Cleanup", "max_log_size_mb", "float", 20.0, 0.0, None),
        ("Cleanup", "log_backup_count", "int", 3, 0, None),
        ("Clipping", "clip_length_seconds", "int", 30, 5, 1800),
        ("Clipping", "screenshot_quality", "int", 2, 0, 100),
        ("Recording", "split_on_resolution_change", "bool", True, None, None),
        ("Cleanup", "purge_on_startup", "bool", True, None, None),
        ("Twitch", "push_enabled", "bool", False, None, None),
        ("YouTube", "live_from_start", "bool", True, None, None),
        ("YouTube", "live_from_start_max_minutes", "float", 15.0, 0.0, 7200.0),
        ("Health", "check_minutes", "float", 10.0, 0.0, 1440.0),
        ("Sounds", "go_live", "bool", False, None, None),
        ("Sounds", "problems", "bool", False, None, None),
        ("Sounds", "clip_saved", "bool", False, None, None),
        ("Sounds", "quiet_while_locked", "bool", True, None, None),
        ("Telegram", "enabled", "bool", False, None, None),
        ("Telegram", "delete_after_upload", "bool", False, None, None),
        ("PushWake", "enabled", "bool", False, None, None),
        ("Advanced", "verbose", "bool", False, None, None),
        ("Advanced", "streamlink_debug", "bool", False, None, None),
        ("GUI", "dark_mode", "bool", True, None, None),
        ("GUI", "minimize_to_tray", "bool", True, None, None),
        ("GUI", "notifications", "bool", True, None, None),
    )


FISHTANK_PASSWORD_ENV = "MSR_FISHTANK_PASSWORD"
SUBPROCESS_SECRET_ENV = (FISHTANK_PASSWORD_ENV,)


def clean_subprocess_env(env=None):
    """Return a copy of *env* (default ``os.environ``) with MSR secret env vars removed.

    External child tools (``ffmpeg``, ``ffprobe``, ``streamlink``, ``yt-dlp``,
    ``pip``, ``git``, file browsers) never need ``MSR_FISHTANK_PASSWORD`` and
    should not inherit it in their process environment.
    """
    src = os.environ if env is None else env
    return {k: v for k, v in src.items() if k not in SUBPROCESS_SECRET_ENV}


def install_subprocess_env_filter(subprocess_module=subprocess):
    """Strip ``SUBPROCESS_SECRET_ENV`` from every ``subprocess.Popen`` (once).

    Composes cleanly with ``msr.nowindow.install()`` on Windows and works on all
    platforms. When no secret env var is set, ``args`` and ``kwargs`` are left
    untouched. Returns True if installed on this call.
    """
    popen = subprocess_module.Popen
    if getattr(popen, "_msr_env_filtered", False):
        return False

    class _FilteredEnvPopen(popen):
        _msr_env_filtered = True

        def __init__(self, *args, **kwargs):
            if len(args) > 10:
                env = args[10]
                if env is None:
                    if any(k in os.environ for k in SUBPROCESS_SECRET_ENV):
                        args = (*args[:10], clean_subprocess_env(), *args[11:])
                elif any(k in env for k in SUBPROCESS_SECRET_ENV):
                    args = (*args[:10], clean_subprocess_env(env), *args[11:])
            else:
                env = kwargs.get("env")
                if env is None:
                    if any(k in os.environ for k in SUBPROCESS_SECRET_ENV):
                        kwargs["env"] = clean_subprocess_env()
                elif any(k in env for k in SUBPROCESS_SECRET_ENV):
                    kwargs["env"] = clean_subprocess_env(env)
            super().__init__(*args, **kwargs)

    subprocess_module.Popen = _FilteredEnvPopen
    return True


install_subprocess_env_filter()


# Credentials are not stored in the clear. Windows: ``<key>_dpapi`` (DPAPI), and
# ``<key>`` left blank so an older MSR just sees no password. Elsewhere:
# ``<key>_box`` (msr/filecrypt.py). The key file is outside the data folder, so a
# copied config.ini does not decrypt. A value that cannot be encrypted is left
# as it was; it is never deleted.
SECRET_KEYS = (
    ("Fishtank", "password"),
    # api_hash (my.telegram.org) and the BotFather token. api id, group id,
    # topic id and owner id are not secrets and stay in config.ini.
    ("Telegram", "api_hash"),
    ("Telegram", "bot_token"),
    # Private ntfy/SSE topic URL (acts like a shared secret on public ntfy.sh)
    # and optional Bearer access token.
    ("PushWake", "topic_url"),
    ("PushWake", "token"),
    ("PushWake", "yt_hub_secret"),
)
_noted = set()


def _note_once(msg):
    if msg not in _noted:
        _noted.add(msg)
        logging.getLogger().warning(msg)


def _secret_aad(section: str, key: str) -> bytes:
    return f"config:{str(section).lower()}.{str(key).lower()}".encode("utf-8")


def _decrypt_box(blob: str, aad: bytes = b""):
    from msr import filecrypt
    return filecrypt.decrypt_text(blob, aad=aad)


def read_secret(config, section, key):
    """Plaintext value if set, else the decrypted copy ('' if missing or unreadable).

    Windows stores ``<key>_dpapi``. Other systems store ``<key>_box``. A value
    saved on the other kind of machine does not decrypt. A failure leaves the
    stored copy in place and asks for the value again.
    """
    plain = str(config.get(section, key, fallback='') or '')
    if plain.strip():
        return plain
    aad = _secret_aad(section, key)
    box = str(config.get(section, key + '_box', fallback='') or '').strip()
    enc = str(config.get(section, key + '_dpapi', fallback='') or '').strip()
    if box and not dpapi.available():
        try:
            return _decrypt_box(box, aad=aad)
        except Exception:
            _note_once(f"{section} {key} in config.ini can't be decrypted on this PC/user - "
                       "please enter it again in Options")
            return ''
    if not enc:
        if box:
            _note_once(f"{section} {key} in config.ini can't be decrypted on this PC/user - "
                       "please enter it again in Options")
        return ''
    if dpapi.available():
        try:
            return dpapi.decrypt_text(enc, entropy=aad)
        except Exception:
            pass
    _note_once(f"{section} {key} in config.ini can't be decrypted on this PC/user - "
               "please enter it again in Options")
    return ''


def secret_is_saved(config, section, key):
    """'' (none), 'saved', or 'unreadable' - for hints; never returns the value."""
    if str(config.get(section, key, fallback='') or '').strip():
        return 'saved'
    has_copy = bool(str(config.get(section, key + '_dpapi', fallback='') or '').strip()
                    or str(config.get(section, key + '_box', fallback='') or '').strip())
    if not has_copy:
        return ''
    return 'saved' if read_secret(config, section, key) else 'unreadable'


def fishtank_password(config):
    """The Fishtank password: ``MSR_FISHTANK_PASSWORD`` if set, else ``[Fishtank] password``.

    The environment variable lets the password stay out of config.ini (and its history).
    ``config`` is anything with ``get(section, option, fallback=...)``.
    """
    from_env = os.environ.get(FISHTANK_PASSWORD_ENV, "")
    if from_env.strip():
        return from_env
    return read_secret(config, 'Fishtank', 'password')


class Config:
    """Manages application configuration from config.ini"""

    DEFAULT_CONFIG = {
        'Paths': {
            'streams_dir': '',  # filled with default_streams_dir() at load
            'channels_file': 'channels.json',
            'cookies_file': '',  # auto-detected if empty
            # Where recording continues while streams_dir is unreachable (an unplugged drive).
            # Blank = a folder in the system temp folder; 'off' = pause instead. Moved back when
            # streams_dir returns.
            'fallback_dir': '',
        },
        'Recording': {
            'quality': 'best',
            'max_record_hours': '12.0',
            'max_file_size_gb': '8.0',   # split when file exceeds this size (0 = off); next capture
                                         # starts first (overlap), then the closed file remuxes in
                                         # the background. Resolution-change splits still stop first.
            'split_on_resolution_change': 'true',  # end + start a fresh segment if the live video's
                                                    # resolution changes mid-stream (e.g. TikTok multi-
                                                    # guest battles), instead of muxing two resolutions
                                                    # into one file, which corrupts playback
            'min_disk_space_gb': '5.0',
            'min_file_size_mb': '2.0',
            # Pattern tokens: {username}, {platform}, {date}, {time}, {timestamp}, {title}
            'filename_pattern': '{username}_{timestamp}',
        },
        'Timeouts': {
            'stream_check_timeout': '30',
            'ffmpeg_timeout': '600',
            'poll_interval_minutes': '3',     # base interval for offline stream checks
            'poll_jitter_percent': '20',      # random ±% added to each poll (avoids synchronized bursts)
            'error_backoff_max_minutes': '15', # max delay after server errors (backoff resets on success)
            'reconnect_grace_minutes': '3',   # fast 15s polling after a stream drops unexpectedly
            'reconnect_extended_minutes': '10',  # then 30s polling this long before normal offline polling
            'file_creation_timeout': '60',    # seconds to wait for output file to appear
        },
        'Cleanup': {
            'auto_purge_days': '7',          # delete PendingDeletion files older than N days (0=disabled)
            'purge_on_startup': 'true',
            # stream_recorder.log is rotated at startup once it passes this
            # size (0 = never rotate).  Rotation happens at launch rather than
            # continuously because recording workers share the file — see
            # rotate_log_if_needed().
            'max_log_size_mb': '20',
            'log_backup_count': '3',
        },
        'Sounds': {
            # Optional Windows system sounds, all off by default (msr/sounds.py).
            'go_live': 'false',      # a channel starts recording (not splits / resumed parts)
            'problems': 'false',     # recording error, low disk, drive gone, cookies expired
            'clip_saved': 'false',   # Clip Now / screenshot finished
            'quiet_while_locked': 'true',
        },
        'Health': {
            # Periodic health check (msr/health.py): free space, stalled recordings, sites whose
            # go-live checks all fail. Minutes; 0 = off. No network, check rates unchanged.
            'check_minutes': '10',
        },
        'Twitch': {
            # Instant go-live via Twitch EventSub (opt-in). Authorize once with
            # python -m msr.twitch_eventsub authorize ; polling always continues.
            'push_enabled': 'false',
            # MSR's registered public Twitch app (Device Code Flow, no secret)
            'client_id': 'cpdfs62hlro5hyzyzlfogd8gshbnu4',
        },
        'YouTube': {
            # Record a newly found broadcast from its start (yt-dlp --live-from-start), so what
            # aired before MSR noticed is kept. Only the first part of a broadcast; reconnects
            # and splits record live. Off, or no DVR on the stream = normal live recording.
            'live_from_start': 'true',
            # Only for a start missed between checks: a broadcast live longer than this (minutes)
            # records from now, with no backlog. Never below the check interval + 2 min.
            # 0 = no limit (grabs up to yt-dlp's 120 h, more like a VOD download).
            'live_from_start_max_minutes': '15',
        },
        'Advanced': {
            # Passes --verbose to yt-dlp/streamlink AND disables the stderr
            # noise filter, so a single YouTube recording can emit ~17 MiB of
            # log an hour (mostly ffmpeg's per-segment HLS cuepoint chatter).
            # Default off — turn on only when diagnosing a specific failure.
            'verbose': 'false',
            'streamlink_debug': 'false',
            'ffmpeg_path': 'ffmpeg',
            # false = do not create/use MSR's own .venv (you manage the Python environment)
            'use_venv': 'true',
            # yt-dlp --extractor-args youtube:player_client value.
            # Blank = let yt-dlp choose (recommended).  Its defaults favour
            # clients that don't require a PO Token; pinning the wrong one
            # here causes "No video formats found!" on otherwise-live
            # streams.  Only set this to work around a YouTube regression.
            'youtube_player_client': '',
        },
        'GUI': {
            'dark_mode': 'true',
            'minimize_to_tray': 'true',
            'notifications': 'true',
            'window_state_file': 'window_state.json',
        },
        'Telegram': {
            # Optional upload of a finished recording into one forum topic.
            # Off until the user fills this in. api_hash and bot_token are not
            # stored in the clear: ``*_dpapi`` on Windows, ``*_box`` elsewhere
            # (the same user key as the Fishtank password).
            'enabled': 'false',
            'api_id': '',
            'api_hash': '',
            'bot_token': '',
            'chat_id': '',       # supergroup id, starts with -100
            'topic_id': '',      # forum topic (the last number in a t.me/c/… link)
            'owner_id': '',      # the user's numeric id; uploads are refused if they are not in the group
            'delete_after_upload': 'false',  # remove the local file only after every part is confirmed
        },
        'PushWake': {
            # Opt-in external go-live wake via one outbound HTTPS SSE stream (ntfy).
            # Zero port forwarding, zero extra site scraping; triggers an immediate
            # live check on already-enabled channels when an alert mentions them.
            # topic_url, token, and yt_hub_secret are stored encrypted (*_dpapi / *_box).
            'enabled': 'false',
            'topic_url': '',
            'token': '',
            'yt_worker_url': '',
            'yt_hub_secret': '',
        },
        'Fishtank': {
            # Email and password for fishtank.live login.
            # Used by the recorder to obtain a fresh MistServer JWT via
            # POST /v1/auth/log-in — the only reliable auth method since
            # the GET /v1/auth session-check endpoint returns null once the
            # 15-minute Supabase access token expires.
            # Leave blank to fall back to cookie-jar auth (requires fresh cookies).
            # The password can instead be set in the MSR_FISHTANK_PASSWORD environment
            # variable, which wins over this file and keeps it out of config.ini.
            # On disk it is ``password_dpapi`` (Windows) or ``password_box`` (elsewhere).
            'email': '',
            'password': '',
        },
        'Updates': {
            'daily_check': 'true',
        },
        'Clipping': {
            # Length of the instant clip cut from the live .ts, in seconds.
            # Remembered across restarts; changeable live from the GUI's
            # Clip Length selector.
            'clip_length_seconds': '30',
            # Where clips/screenshots are written. Blank = streams_dir/Clips.
            'clips_dir': '',
            # Screenshot output format: jpg (default), png, or webp.
            # jpg is ~5x smaller than png at visually indistinguishable
            # quality for a 1080p frame; png is lossless but ~2 MB a shot.
            'screenshot_format': 'jpg',
            # Quality knob — meaning depends on the format above:
            #   jpg  : 2–31,  LOWER is better (2 = near-lossless)
            #   webp : 0–100, HIGHER is better (80–90 is a good range)
            #   png  : ignored (always lossless)
            'screenshot_quality': '2',
        },
    }

    def __init__(self, config_file='config.ini'):
        self.config_file = config_file
        self.config = new_parser()
        self.coerce_warnings = []
        # Set when config.ini could not be read as it is. ``load_problem`` is a short,
        # secret-free description; ``_unreadable`` means the settings in memory are
        # the built-in defaults (the file on disk is left untouched until a save).
        self.load_problem = None
        self._unreadable = False
        self._backed_up = False
        self._load_or_create()

    def _backup_broken_file(self):
        """Copy a config.ini we could not read cleanly to ``config.ini.broken-<stamp>`` (once)."""
        if self._backed_up or not self.load_problem or not os.path.isfile(self.config_file):
            return
        self._backed_up = True
        stamp = datetime.datetime.now().strftime("%Y%m%d-%H%M%S")
        target = f"{self.config_file}.broken-{stamp}"
        n = 1
        while os.path.exists(target):
            n += 1
            target = f"{self.config_file}.broken-{stamp}-{n}"
        try:
            with open(self.config_file, "rb") as src:
                raw = src.read()
            cleaned = history.strip_secrets(raw)
            if os.name != "nt":
                fd = os.open(target, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
                with os.fdopen(fd, "wb") as dst:
                    dst.write(cleaned)
            else:
                with open(target, "wb") as dst:
                    dst.write(cleaned)
                try:
                    from msr.winacl import restrict_to_current_user
                    restrict_to_current_user(target)
                except Exception:
                    pass
            logging.warning(
                f"config.ini had a problem ({self.load_problem}); a secret-stripped copy is saved as "
                f"{os.path.basename(target)} before it is rewritten")
        except OSError as e:
            logging.warning(f"Could not save a copy of the unreadable config.ini first: {e}")

    def _write(self):
        """Write config.ini; returns False (and keeps the settings in memory) if the disk says no.

        The file is replaced in one step, so a failing disk or a pulled plug cannot leave half a
        file, and a read-only or missing folder is a warning, not a crash.
        """
        # Keep the file as it is now in the history (Restore previous...) before overwriting it.
        self._backup_broken_file()
        history.snapshot(self.config_file)
        self._protect_secrets()
        buffer = io.StringIO()
        self.config.write(buffer)
        data = buffer.getvalue().replace('\n', os.linesep).encode('utf-8')
        try:
            history.atomic_write(self.config_file, data)
        except OSError as e:
            storage.write_failed("config.ini", self.config_file, e)
            return False
        storage.write_ok("config.ini", self.config_file)
        return True

    def _plain_secrets(self):
        return [(s, k) for s, k in SECRET_KEYS
                if str(self.get(s, k, fallback='') or '').strip()]

    def _protect_secrets(self):
        """Move plaintext credentials out of the file that is about to be written.

        Windows: DPAPI blob in ``<key>_dpapi`` for every secret. Elsewhere: every
        secret becomes ``<key>_box`` (the key stays in the user config directory).
        A value that cannot be encrypted is left in place. It is not deleted and
        not replaced with a blank.
        """
        if dpapi.available():
            for section, key in self._plain_secrets():
                try:
                    enc = dpapi.encrypt_text(self.get(section, key), entropy=_secret_aad(section, key))
                except Exception:
                    logging.warning(f"Could not encrypt {section} {key}; left as it was")
                    continue
                self.config.set(section, key + '_dpapi', enc)
                self.config.set(section, key, '')
            return
        from msr import filecrypt
        for section, key in self._plain_secrets():
            try:
                enc = filecrypt.encrypt_text(self.get(section, key), aad=_secret_aad(section, key))
            except Exception:
                logging.warning(
                    f"{section}.{key} could not be encrypted and was left unchanged. "
                    "The secret key file is missing or not usable; enter it again in "
                    "Options once that file is fixed.")
                continue
            self.config.set(section, key + '_box', enc)
            self.config.set(section, key, '')

    def _write_startup(self):
        """Write needed by loading itself (missing defaults, coerced values).

        Skipped while the in-memory settings are only the fallback defaults: the file the
        user wrote must not be replaced by defaults just because it failed to parse.
        """
        if not self._unreadable:
            self._write()

    def save(self):
        """Write config.ini (the previous version goes to the history first). False if it failed."""
        return self._write()

    def reload(self):
        """Re-read config.ini, e.g. after a restore, so a later save does not undo it."""
        self.config = new_parser()
        self.load_problem = None
        self._unreadable = False
        self._backed_up = False
        self._load_or_create()

    def _read_existing(self):
        """Parse config.ini into ``self.config``; never raises.

        A UTF-8 BOM (Notepad) is accepted and a non-UTF-8 file is tried as cp1252. A file
        that only breaks the strict parser (a duplicate option) is read leniently, the last
        value wins. Anything else (no section header, unreadable) leaves the defaults in
        memory. The problem text names a line or an option, never a value (it may be a
        password).
        """
        problem = None
        for encoding in ('utf-8-sig', 'cp1252'):
            parser = new_parser()
            try:
                with open(self.config_file, 'r', encoding=encoding) as f:
                    parser.read_file(f)
            except UnicodeDecodeError:
                problem = "it is not valid UTF-8 text"
                continue
            except (configparser.DuplicateOptionError, configparser.DuplicateSectionError) as e:
                option = getattr(e, 'option', None)
                problem = (f"option '{option}' appears twice in [{e.section}] (line {e.lineno})"
                           if option else f"section [{e.section}] appears twice (line {e.lineno})")
                lenient = new_parser(strict=False)
                try:
                    with open(self.config_file, 'r', encoding=encoding) as f:
                        lenient.read_file(f)
                    self.config = lenient
                    self.load_problem = problem
                    return
                except (configparser.Error, UnicodeDecodeError, OSError):
                    break
            except configparser.MissingSectionHeaderError as e:
                problem = f"line {e.lineno} is outside any [section]"
                break
            except configparser.Error as e:
                problem = f"{type(e).__name__} near line {getattr(e, 'lineno', None) or '?'}"
                break
            except OSError as e:
                problem = f"it cannot be read ({e.strerror or type(e).__name__})"
                break
            else:
                self.config = parser
                if encoding != 'utf-8-sig':
                    self.load_problem = "it is not UTF-8 text (read as Windows-1252)"
                return
        self.load_problem = problem or "it could not be parsed"
        self._unreadable = True
        self.config = new_parser()

    def _migrate_from_start_hours(self):
        """[YouTube] live_from_start_max_hours -> live_from_start_max_minutes.

        The old default (12) is dropped so the new default (15 min) applies; any other value
        is kept as minutes (hours x 60, at most 7200). Returns True if the file changed.
        """
        old = 'live_from_start_max_hours'
        if not self.config.has_option('YouTube', old):
            return False
        raw = self.config.get('YouTube', old, fallback='')
        self.config.remove_option('YouTube', old)
        if self.config.has_option('YouTube', 'live_from_start_max_minutes'):
            return True
        try:
            hours = float(raw)
        except ValueError:
            return True
        if hours != 12.0:
            minutes = min(7200.0, max(0.0, hours * 60))
            self.config.set('YouTube', 'live_from_start_max_minutes', f"{minutes:g}")
        return True

    def _load_or_create(self):
        defaults = self.DEFAULT_CONFIG
        if os.path.exists(self.config_file):
            self._read_existing()
            updated = self._migrate_from_start_hours()
            for section, options in defaults.items():
                if not self.config.has_section(section):
                    self.config.add_section(section)
                    updated = True
                for key, value in options.items():
                    if not self.config.has_option(section, key):
                        if section == 'Paths' and key == 'streams_dir':
                            value = default_streams_dir()
                        self.config.set(section, key, value)
                        updated = True
            if self._plain_secrets():
                updated = True  # encrypt plaintext credentials (DPAPI or the user key)
            if updated:
                self._write_startup()
        else:
            for section, options in defaults.items():
                self.config.add_section(section)
                for key, value in options.items():
                    if section == 'Paths' and key == 'streams_dir':
                        value = default_streams_dir()
                    self.config.set(section, key, value)
            self._write()
            logging.info(f"Created default config file: {self.config_file}")

        self.coerce_warnings = self._coerce_values()
        if self.load_problem:
            if self._unreadable:
                note = (f"config.ini could not be read ({self.load_problem}): using the built-in "
                        "settings for this run. The file was left as it is.")
            else:
                note = (f"config.ini has a problem ({self.load_problem}); it was read as well as "
                        "possible. A copy is saved before the file is next rewritten.")
            self.coerce_warnings.insert(0, note)

    def _coerce_values(self):
        """Replace unparseable or out-of-range values with defaults. Persist if needed."""
        warnings = []
        changed = False

        streams = (self.get('Paths', 'streams_dir', fallback='') or '').strip()
        if not streams:
            path = default_streams_dir()
            self.config.set('Paths', 'streams_dir', path)
            warnings.append(f"streams_dir was empty — using {path}")
            changed = True

        shot = (self.get('Clipping', 'screenshot_format', fallback='jpg') or 'jpg').strip().lower()
        if shot not in ('jpg', 'jpeg', 'png', 'webp'):
            self.config.set('Clipping', 'screenshot_format', 'jpg')
            warnings.append(
                f"screenshot_format '{shot}' is not jpg/png/webp — using jpg"
            )
            changed = True

        ffmpeg_path = (self.get('Advanced', 'ffmpeg_path', fallback='') or '').strip()
        if not ffmpeg_path:
            self.config.set('Advanced', 'ffmpeg_path', 'ffmpeg')
            warnings.append("ffmpeg_path was empty — using ffmpeg")
            changed = True

        pattern = (self.get('Recording', 'filename_pattern', fallback='') or '').strip()
        if not pattern:
            self.config.set('Recording', 'filename_pattern', '{username}_{timestamp}')
            warnings.append("filename_pattern was empty — using {username}_{timestamp}")
            changed = True

        for section, key, kind, default, min_v, max_v in _coerce_specs():
            raw = self.get(section, key, fallback=None)
            if kind == 'bool':
                try:
                    self.config.getboolean(section, key)
                except (ValueError, TypeError, configparser.Error):
                    self.config.set(section, key, 'true' if default else 'false')
                    warnings.append(
                        f"{section}.{key}={raw!r} is not a boolean — using {default}"
                    )
                    changed = True
                continue
            try:
                if kind == 'float':
                    val = self.config.getfloat(section, key)
                else:
                    val = self.config.getint(section, key)
            except (ValueError, TypeError, configparser.Error):
                self.config.set(section, key, str(default))
                warnings.append(
                    f"{section}.{key}={raw!r} is not a valid {kind} — using {default}"
                )
                changed = True
                continue
            if min_v is not None and val < min_v:
                self.config.set(section, key, str(default))
                warnings.append(
                    f"{section}.{key}={val} is below {min_v} — using {default}"
                )
                changed = True
            elif max_v is not None and val > max_v:
                self.config.set(section, key, str(default))
                warnings.append(
                    f"{section}.{key}={val} is above {max_v} — using {default}"
                )
                changed = True

        if changed:
            try:
                self._write_startup()
            except OSError as e:
                logging.warning(f"Could not write coerced config.ini: {e}")
        return warnings

    # Convenience accessors
    def get(self, section, key, fallback=None):
        return self.config.get(section, key, fallback=fallback)

    def getfloat(self, section, key, fallback=None):
        return parser_getfloat(self.config, section, key, fallback)

    def getint(self, section, key, fallback=None):
        return parser_getint(self.config, section, key, fallback)

    def getboolean(self, section, key, fallback=None):
        return parser_getboolean(self.config, section, key, fallback)
