# Multi-Stream Recorder v3.3.1

A reliability and hardening release following multi-day continuous testing and a full codebase review. No new packages or config migrations.

## Multi-day reliability

- **Kick & Twitch push stability.** Hardened Kick Pusher and Twitch EventSub reconnection across multi-day runs, including clean EventSub `session_reconnect` handoff, bounded backoff on transient dropouts, and cleanup of stale subscriptions.
- **Quieter status & bounded memory.** Coalesced unchanged status snapshots during idle periods, kept `PendingDeletion` purges running on schedule during long sessions, tightened `multiprocessing.Manager` cleanup, and bounded preview/cache memory growth.

## Safety & recording

- **Safer fallback drive recovery.** When the main recordings folder comes back after a temporary fallback, MSR now remuxes only the `.ts` files actually moved back—never touching active `.remux_part` files—and respects the global 2-remux concurrency cap.
- **Cleaner & supervisor coordination.** Case-folded `BackgroundCleaner` busy paths, re-drained `status_queue` before classifying clean worker exits, coordinated stop/spawn transitions under `_spawn_lock`, guarded POSIX fallback kills against signalling MSR's own process group, and decoded child tool output as UTF-8 with `errors="replace"`.

## Security, control & Telegram

- **Clearing encrypted secrets.** Clearing a saved secret in **Options** now reliably deletes its encrypted `*_box` / `*_dpapi` copy.
- **Control & updater hardening.** Remote `config set` now also refuses `Paths.streams_dir` and `Paths.cookies_file`. In-app `git pull` updates stop active recordings first, zipball downloads validate every redirect hop before following, `apply_update` hardens process-alive checks on 64-bit Windows and Linux zombies, and the single-instance lock is released before relaunching.
- **Telegram uploader fixes.** Fixed tight retry loops on rejected per-channel forum topics, added automatic reconnect on dropped Telethon sessions, closed the transport cleanly on its owning thread, allowed uploading from the fallback folder, and cleaned up temporary split-part folders on failure.

## GUI, Clip Editor & Library

- **Resilient GUI timers.** `refresh_status`, `refresh_logs`, periodic cookie checks, and the Disk/NIC meter now snapshot `status_dict` safely and reschedule inside `finally` blocks so a transient error cannot freeze the window.
- **Clip Editor.** Fixed MPEG-TS duration detection on recordings longer than 13 hours 15 minutes (33-bit PTS half-wrap), stopped `AudioPlayer` from spinning or leaking `ffmpeg` if the audio sink dies mid-playback, cleaned up properly on `<Destroy>`, and fixed EOF handling when audio is unavailable.
- **Library & recordings index.** Deduplicated and pruned `library_moves.json` on delete/trash, allowed restoring from `PendingDeletion` even if `Processed` / `Recorded` / `Clips` do not yet exist on disk (routing manifest-less screenshots to `Clips`), fixed Windows Recycle Bin buffer sizing and multi-drive capacity checks, refreshed busy channels during long delete batches, and guarded `recordings_index.py` against junction/reparse-point loops with responsive cancellation.

## Upgrade notes

- No new dependencies; existing `config.ini`, `channels.json`, cookies, Twitch sign-in, Telegram setup, and recordings are kept as-is.
- Install from the in-app update banner or **Updates…** dialog (a git checkout updates via `git pull --ff-only` and a restart).

Full list of changes: [CHANGELOG.md](https://github.com/ManletPride/Multi-Stream-Recorder/blob/v3.3.1/CHANGELOG.md).
