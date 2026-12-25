# Multi-Stream Recorder v3.4.1

A quick patch release on top of `v3.4.0` fixing two cross-platform issues caught by CI on Windows and Python 3.12, plus a minor platform guard in dialog placement.

## Fixed

- **Windows PushWake `stop()` hang.** Reading SSE sockets in 0.5 s slices (`READ_SLICE_SECONDS`) with an overall 90 s deadline lets `ExternalPushListener.stop()` unblock immediately on Windows Winsock instead of waiting up to 90 s, and avoids closing the stream while the reader thread is still alive.
- **Python ≤3.12 Netscape session cookies.** `_load_tiktok_cookiejar()` now normalizes cookies with `expires == 0` to `expires = None, discard = True`, preventing Python 3.12 and earlier from treating session cookies as expired in 1970 and dropping them from lightweight TikTok requests.
- **Win32 `work_area()` platform guard.** Guarded the `ctypes.windll.user32` lookup with `if sys.platform == "win32":` so Linux monitor detection tests cleanly across platforms.

## Upgrade notes

- No new dependencies or config migrations; existing `config.ini`, `channels.json`, cookies, Twitch sign-in, Telegram setup, PushWake settings, and recordings are kept as-is.
- Install from the in-app update banner or **Updates…** dialog (a git checkout updates via `git pull --ff-only` and a restart).

Full list of changes: [CHANGELOG.md](https://github.com/ManletPride/Multi-Stream-Recorder/blob/v3.4.1/CHANGELOG.md).
