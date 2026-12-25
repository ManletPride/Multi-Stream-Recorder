"""Themed Tkinter setup wizard for automatic YouTube WebSub push (Cloudflare Worker).

Offers both:
- Option A (Automatic): user pastes a one-time Cloudflare API token (never saved
  to disk); MSR deploys the stateless Worker, binds encrypted secrets, verifies
  /health, and subscribes enabled YouTube channels.
- Option B (Manual): user copies the Worker JS & Topic URL, deploys in Cloudflare
  themselves, pastes the *.workers.dev URL, and MSR verifies /health and handles
  all channel subscriptions & 4-day renewals automatically.
"""

from __future__ import annotations

import threading
import tkinter as tk
from tkinter import ttk
import webbrowser

from msr import dialogs
from msr import push_wake as _pw
from msr import themes as _themes
from msr import yt_websub as _ytw


def open_yt_websub_dialog(
    parent: tk.Misc,
    *,
    config,
    apply_setting,
    on_saved=None,
    sync_channels=None,
    opener=webbrowser.open,
    deploy_fn=_ytw.deploy_cloudflare_worker,
    verify_fn=_ytw.verify_worker,
) -> None:
    """Open the modal themed YouTube Instant Push setup dialog."""
    t = _themes.current()
    win, frame = dialogs.new_dialog(parent, "YouTube instant push \u2014 Setup", padding=12)
    win.resizable(True, True)

    # Intro
    intro = ttk.Label(
        frame,
        text=(
            "Get instant go-live alerts for your enabled YouTube channels using a free Cloudflare Worker "
            "(100,000 alerts/day, no credit card). Once connected, MSR automatically resolves @handles to "
            "channel IDs and renews YouTube subscriptions every 4 days."
        ),
        wraplength=640,
        foreground=t["muted"],
    )
    intro.pack(fill=tk.X, pady=(0, 8))

    # Step 1: Free Cloudflare account link
    acct_row = ttk.Frame(frame)
    acct_row.pack(fill=tk.X, pady=(0, 8))
    ttk.Button(
        acct_row,
        text="1. Get a free Cloudflare account \u2197",
        command=lambda: opener(_ytw.CLOUDFLARE_SIGNUP_URL),
    ).pack(side=tk.LEFT)
    ttk.Label(
        acct_row,
        text="Free tier, no credit card needed. Skip if you already have an account.",
        foreground=t["muted"],
    ).pack(side=tk.LEFT, padx=(8, 0))

    # Status helper (declared early so Option A and B can update it)
    status_lbl_holder = [None]
    busy_widgets: list[ttk.Widget] = []

    def _set_status(text: str, tone: str = "muted") -> None:
        lbl = status_lbl_holder[0]
        if lbl is None:
            return
        cur_t = _themes.current()
        try:
            if win.winfo_exists():
                lbl.configure(text=text, foreground=cur_t[tone])
        except tk.TclError:
            pass

    def _set_busy(busy: bool) -> None:
        state_flag = ["disabled"] if busy else ["!disabled"]
        for w in busy_widgets:
            try:
                if win.winfo_exists():
                    w.state(state_flag)
            except tk.TclError:
                pass

    def _ensure_topic_url() -> tuple[str, str]:
        """Return (topic_url, token), generating a private Topic URL if none is saved yet."""
        url = _pw.read_topic_url(config)
        if not url:
            url = _pw.generate_private_topic_url()
            apply_setting("PushWake", "topic_url", url)
        if not config.getboolean("PushWake", "enabled", False):
            apply_setting("PushWake", "enabled", "true")
        return url, _pw.read_token(config)

    def _run_bg(work, done) -> None:
        box = []

        def _worker():
            try:
                box.append(("ok", work()))
            except Exception as exc:
                box.append(("error", str(exc)))

        threading.Thread(target=_worker, daemon=True, name="yt-websub-dialog").start()

        def _poll(tries=0):
            try:
                if not win.winfo_exists():
                    return
            except tk.TclError:
                return
            if box:
                done(box[0])
            elif tries < 400:
                win.after(150, lambda: _poll(tries + 1))

        win.after(100, _poll)

    # ── Option A: Automatic setup (API token, one-time) ──
    opt_a = ttk.LabelFrame(frame, text=" Option A \u2014 Automatic setup (Recommended) ", padding=(10, 6))
    opt_a.pack(fill=tk.X, pady=(0, 8))
    ttk.Label(
        opt_a,
        text=(
            "1. Click 'Create API token' below \u2192 Create Token \u2192 click 'Use template' next to "
            "'Edit Cloudflare Workers' \u2192 Continue to summary \u2192 Create Token \u2192 copy it.\n"
            "2. Paste the token below and click Deploy. MSR uses it once in memory to deploy your "
            "Worker + encrypted secrets and NEVER saves your Cloudflare token."
        ),
        wraplength=615,
        foreground=t["muted"],
    ).pack(fill=tk.X, pady=(0, 6))

    tok_link_row = ttk.Frame(opt_a)
    tok_link_row.pack(fill=tk.X, pady=(0, 6))
    ttk.Button(
        tok_link_row,
        text="Create Cloudflare API token \u2197",
        command=lambda: opener(_ytw.CLOUDFLARE_TOKENS_URL),
    ).pack(side=tk.LEFT)
    ttk.Button(
        tok_link_row,
        text="Open Cloudflare Workers \u2197",
        command=lambda: opener(_ytw.CLOUDFLARE_WORKERS_URL),
    ).pack(side=tk.LEFT, padx=(6, 0))

    a_grid = ttk.Frame(opt_a)
    a_grid.pack(fill=tk.X)
    a_grid.columnconfigure(2, weight=1)

    ttk.Label(a_grid, text="Cloudflare API token").grid(row=0, column=0, sticky="w", pady=2)
    cf_tok_var = tk.StringVar(value="")
    cf_tok_entry = ttk.Entry(a_grid, textvariable=cf_tok_var, width=36, show="\u2022")
    cf_tok_entry.grid(row=0, column=1, sticky="w", padx=6, pady=2)
    ttk.Label(a_grid, text="one-time use, never saved", foreground=t["muted"]).grid(row=0, column=2, sticky="w")

    ttk.Label(a_grid, text="Account ID (optional)").grid(row=1, column=0, sticky="w", pady=2)
    cf_acc_var = tk.StringVar(value="")
    cf_acc_entry = ttk.Entry(a_grid, textvariable=cf_acc_var, width=36)
    cf_acc_entry.grid(row=1, column=1, sticky="w", padx=6, pady=2)
    ttk.Label(a_grid, text="leave blank to auto-detect", foreground=t["muted"]).grid(row=1, column=2, sticky="w")

    # ── Option B: Manual setup (no API token given to MSR) ──
    opt_b = ttk.LabelFrame(frame, text=" Option B \u2014 Manual setup (no API token given to MSR) ", padding=(10, 6))
    opt_b.pack(fill=tk.X, pady=(0, 8))
    ttk.Label(
        opt_b,
        text=(
            "Prefer not to paste a Cloudflare API token? Create a Worker in Cloudflare, paste the code "
            "below, add secret NTFY_URL = your Topic URL (Worker Settings \u2192 Variables and Secrets), "
            "then paste your Worker URL here. MSR still handles all channel subscriptions & 4-day renewals."
        ),
        wraplength=615,
        foreground=t["muted"],
    ).pack(fill=tk.X, pady=(0, 6))

    b_tools = ttk.Frame(opt_b)
    b_tools.pack(fill=tk.X, pady=(0, 6))
    copy_code_btn = ttk.Button(b_tools, text="Copy Worker code")
    copy_url_btn = ttk.Button(b_tools, text="Copy Topic URL")

    def _copy_worker_code():
        try:
            win.clipboard_clear()
            win.clipboard_append(_ytw.WORKER_JS)
            copy_code_btn.configure(text="Copied code!")
            _set_status("Worker JavaScript copied to clipboard.", "ok")
        except tk.TclError:
            _set_status("Could not copy Worker code to clipboard.", "error")

    def _copy_topic_url():
        try:
            url, _tok = _ensure_topic_url()
            win.clipboard_clear()
            win.clipboard_append(url)
            copy_url_btn.configure(text="Copied Topic URL!")
            _set_status("Private Topic URL copied to clipboard (set this as NTFY_URL secret in Cloudflare).", "ok")
            if on_saved:
                on_saved()
        except Exception as exc:
            _set_status(str(exc), "error")

    copy_code_btn.configure(command=_copy_worker_code)
    copy_url_btn.configure(command=_copy_topic_url)
    copy_code_btn.pack(side=tk.LEFT)
    copy_url_btn.pack(side=tk.LEFT, padx=(6, 0))
    ttk.Button(
        b_tools,
        text="Open Cloudflare Workers \u2197",
        command=lambda: opener(_ytw.CLOUDFLARE_WORKERS_URL),
    ).pack(side=tk.LEFT, padx=(6, 0))

    b_url_row = ttk.Frame(opt_b)
    b_url_row.pack(fill=tk.X)
    ttk.Label(b_url_row, text="Worker URL").pack(side=tk.LEFT)
    worker_url_var = tk.StringVar(value=_ytw.read_worker_url(config))
    worker_url_entry = ttk.Entry(b_url_row, textvariable=worker_url_var, width=44)
    worker_url_entry.pack(side=tk.LEFT, padx=6, fill=tk.X, expand=True)

    def _finish_save(worker_url: str, hub_secret: str | None, base_msg: str) -> None:
        try:
            apply_setting("PushWake", "yt_worker_url", worker_url)
            if hub_secret is not None:
                apply_setting("PushWake", "yt_hub_secret", hub_secret)
            if not config.getboolean("PushWake", "enabled", False):
                apply_setting("PushWake", "enabled", "true")
        except Exception as exc:
            _set_busy(False)
            _set_status(str(exc), "error")
            return
        worker_url_var.set(worker_url)
        if on_saved:
            try:
                on_saved()
            except Exception:
                pass
        if sync_channels is None:
            _set_busy(False)
            _set_status(base_msg, "ok")
            return
        _set_status(base_msg + " Subscribing YouTube channels\u2026", "info")

        def _after_sync(sres):
            _set_busy(False)
            if sres[0] == "ok" and isinstance(sres[1], dict) and sres[1].get("ok"):
                _set_status(f"{base_msg} {sres[1].get('message', '')}".strip(), "ok")
            elif sres[0] == "ok" and isinstance(sres[1], dict):
                _set_status(f"{base_msg} ({sres[1].get('error', 'channel sync pending')})", "warn")
            else:
                _set_status(base_msg, "ok")
            if on_saved:
                try:
                    on_saved()
                except Exception:
                    pass

        _run_bg(sync_channels, _after_sync)

    def _do_deploy():
        api_tok = cf_tok_var.get().strip()
        acc_id = cf_acc_var.get().strip()
        if not api_tok:
            _set_status("Paste your Cloudflare API token above first.", "warn")
            return
        try:
            ntfy_url, ntfy_tok = _ensure_topic_url()
        except Exception as exc:
            _set_status(str(exc), "error")
            return
        _set_busy(True)
        _set_status("Deploying Worker to Cloudflare\u2026", "info")

        def _work():
            return deploy_fn(api_tok, ntfy_url, ntfy_token=ntfy_tok, account_id=acc_id)

        def _done(res):
            # Wipe API token from entry immediately on completion
            cf_tok_var.set("")
            if res[0] != "ok":
                _set_busy(False)
                _set_status(str(res[1]), "error")
                return
            result = res[1] if isinstance(res[1], dict) else {"ok": False, "error": str(res[1])}
            if not result.get("ok"):
                _set_busy(False)
                _set_status(result.get("error") or "Cloudflare deployment failed.", "error")
                return
            _finish_save(
                result["worker_url"],
                result.get("hub_secret", ""),
                result.get("message") or f"Deployed {result['worker_url']}.",
            )

        _run_bg(_work, _done)

    def _do_verify_manual():
        raw_url = worker_url_var.get().strip()
        if not raw_url:
            _set_status("Paste your Cloudflare Worker URL first.", "warn")
            return
        _set_busy(True)
        _set_status("Verifying Worker /health\u2026", "info")

        def _done(res):
            if res[0] != "ok":
                _set_busy(False)
                _set_status(str(res[1]), "error")
                return
            result = res[1] if isinstance(res[1], dict) else {"ok": False, "error": str(res[1])}
            if not result.get("ok"):
                _set_busy(False)
                _set_status(result.get("error") or "Worker verification failed.", "error")
                return
            # If the manual Worker has no HUB_SECRET configured, clear any old local hub secret.
            new_secret = None if result.get("hmac") else ""
            _finish_save(
                result["worker_url"],
                new_secret,
                result.get("message") or f"Verified {result['worker_url']}.",
            )

        _run_bg(lambda: verify_fn(raw_url), _done)

    deploy_btn = ttk.Button(opt_a, text="Deploy Worker automatically", command=_do_deploy)
    deploy_btn.pack(anchor="w", pady=(6, 0))
    verify_btn = ttk.Button(b_url_row, text="Save & verify", command=_do_verify_manual)
    verify_btn.pack(side=tk.LEFT)
    busy_widgets.extend([deploy_btn, verify_btn, cf_tok_entry, cf_acc_entry, worker_url_entry])

    # Bottom status & Close
    status_lbl = ttk.Label(frame, text="", wraplength=640, foreground=t["muted"])
    status_lbl.pack(fill=tk.X, pady=(2, 8))
    status_lbl_holder[0] = status_lbl

    bottom = ttk.Frame(frame)
    bottom.pack(fill=tk.X)
    close_btn = ttk.Button(bottom, text="Close", command=win.destroy)
    close_btn.pack(side=tk.RIGHT)
    win.bind("<Escape>", lambda _e: win.destroy())
    dialogs.run_modal(win, parent, focus=cf_tok_entry)
