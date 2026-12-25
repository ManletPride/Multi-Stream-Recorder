# Multi-Stream Recorder v3.4.0

A maintenance, efficiency, and push-alert release combining multi-day live audit fixes, faster and quieter polling across platforms, Linux multi-monitor dialog placement fixes, and opt-in external push wake alerts. The Tkinter UI remains the default frontend; no new required packages or config migrations.

## Added (opt-in)

- **PushWake external push alerts.** Connect a private outbound HTTPS SSE `ntfy` topic under **Options → External push alerts** to wake enabled, watched channels immediately from phone notification forwarders or bridges. Off by default; secrets are encrypted at rest and redacted from logs, history, and worker processes.
- **YouTube WebSub setup wizard.** Optional automatic Cloudflare Worker deployer (using a one-time API token never stored on disk) or manual `workers.dev` verification that resolves `@handle` IDs and auto-renews YouTube PubSubHubbub subscriptions every 4 days.

## Improved

- **Faster, quieter polling.** YouTube uses a lightweight single-request HTML live/scheduled probe with countdown backoff; TikTok checks the live API before spawning `yt-dlp`; Kick worker checks prefer the lightweight HTTP probe before `streamlink`.
- **Custom URL efficiency.** Routine `yt-dlp` check logs drop to `DEBUG`, `private` and `away` rooms skip the 15 s fast reconnect grace period, and the poller hands its fresh go-live probe directly to the spawned worker to eliminate the duplicate `yt-dlp --dump-json` call.
- **Kick ended-stream handling.** Tightened `streamlink` retries (`--retry-streams 5 --retry-max 2`), detected `"no playable streams found"` to confirm offline status, and skipped redundant fallback retries and 60 s error sleeps.
- **Lower idle overhead.** Single-RPC status snapshots, cached status-panel redraw signatures, idle backoff on `TkPump` and the Telegram uploader, immediate shutdown wakes on `LogBridge` and `SerialExecutor`, reduced duplicate `health()` / `channel_rows()` work, 5 s tray-dock checks, and debounced Clip Editor scrub grabs.

## Fixed

- **DVR / Clip Editor off-screen placement on Linux multi-monitor setups.** Queries per-monitor bounds via `xrandr --listmonitors` on Linux instead of using the combined multi-monitor screen width, and on Wayland/XWayland clamps dialog sizes to the parent monitor and centers over the parent instead of replaying stale `+X+Y` offsets from another monitor.
- **Chaturbate HLS `End of file` log spam & mislabelled tool names.** Passes `-http_persistent 0` to `ffmpeg` merge inputs, suppresses benign CDN keep-alive EOF messages unless verbose logging is enabled, and accurately labels direct `ffmpeg` and Kick `streamlink` captures instead of `[yt-dlp]`.
- **Safe segment stitching & metadata.** Checks video/audio stream compatibility and `max_file_size_gb` before lossless concatenation, scales stitch timeouts by combined size, stores probed durations in `.meta.json` (including in `BackgroundCleaner`), and updates finished recording tracking after stitches.
- **Twitch EventSub & Kick push reconnects.** Adds a 15 s reconnect delay after dirty EventSub drops with active subscriptions to reduce HTTP 429 quota churn, handles >10-channel reconnect summaries and immediate 429 socket close/backoff cleanly, dedupes rapid Kick `StreamerIsLive` events, silences `"Websocket connected"` chatter, ensures `start_channel` registers new channels, and detaches `xdg-open` on POSIX.

## Upgrade notes

- No new required dependencies; existing `config.ini`, `channels.json`, cookies, Twitch sign-in, Telegram setup, and recordings are kept as-is.
- PushWake and YouTube WebSub are completely optional and disabled unless you turn them on in **Options**.
- Install from the in-app update banner or **Updates…** dialog (a git checkout updates via `git pull --ff-only` and a restart).

Full list of changes: [CHANGELOG.md](https://github.com/ManletPride/Multi-Stream-Recorder/blob/v3.4.0/CHANGELOG.md).
