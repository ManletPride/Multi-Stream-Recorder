"""Tests for YouTube WebSub auto-push, Cloudflare Worker deployer, and Tk/Qt setup dialogs."""
from __future__ import annotations

import json
import os
import re
import sys
import tempfile
import time
import unittest
from unittest import mock

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

from msr import control, dpapi, history, push_wake as pw, themes, yt_websub as ytw  # noqa: E402
from msr.config import Config, read_secret, secret_is_saved  # noqa: E402
from msr.telegram_queue import config_for_worker  # noqa: E402


class WorkerTemplateAndGuardTests(unittest.TestCase):
    def test_embedded_worker_js_matches_repo_file_exactly(self):
        repo_path = os.path.join(ROOT, "workers", "yt-websub", "worker.js")
        with open(repo_path, encoding="utf-8") as fh:
            disk_js = fh.read()
        self.assertEqual(ytw.WORKER_JS, disk_js)

    def test_gitignore_covers_yt_websub_state(self):
        with open(os.path.join(ROOT, ".gitignore"), encoding="utf-8") as fh:
            gi = fh.read()
        self.assertIn("yt_websub_state.json", gi)

    def test_tk_dialog_uses_only_valid_theme_tokens(self):
        path = os.path.join(ROOT, "msr", "yt_websub_dialog.py")
        with open(path, encoding="utf-8") as fh:
            src = fh.read()
        used = set(re.findall(r'\bt\["([^"]+)"\]', src))
        unknown = used - set(themes.COLOR_TOKENS)
        self.assertEqual(unknown, set(), f"Unknown theme token(s): {unknown}")


class WorkerUrlAndHealthTests(unittest.TestCase):
    def test_normalize_worker_url_valid_and_invalid(self):
        self.assertEqual(
            ytw.normalize_worker_url("https://msr-youtube-wake.alice.workers.dev/health"),
            "https://msr-youtube-wake.alice.workers.dev",
        )
        self.assertEqual(
            ytw.normalize_worker_url("https://msr-youtube-wake.alice.workers.dev/"),
            "https://msr-youtube-wake.alice.workers.dev",
        )
        self.assertEqual(
            ytw.normalize_worker_url("http://127.0.0.1:8787/"),
            "http://127.0.0.1:8787",
        )
        self.assertEqual(ytw.normalize_worker_url(""), "")

        for bad in (
            "http://msr-youtube-wake.alice.workers.dev",
            "https://user:pass@msr-youtube-wake.alice.workers.dev",
            "https://msr-youtube-wake.alice.workers.dev?a=1",
            "https://msr-youtube-wake.alice.workers.dev#frag",
            "https://msr-youtube-wake.alice.workers.dev/../x",
            "file:///tmp/x",
            "not-a-url",
        ):
            ok, msg = ytw.validate_worker_url(bad)
            self.assertFalse(ok, f"Expected rejection for {bad!r}, got {msg!r}")

    def test_verify_worker_checks_service_and_ntfy_configured(self):
        def ok_req(method, url, headers=None, timeout=10.0):
            self.assertEqual(url, "https://msr-youtube-wake.alice.workers.dev/health")
            body = json.dumps({"ok": True, "service": "msr-yt-websub", "configured": True, "hmac": True}).encode()
            return 200, {}, body

        res = ytw.verify_worker("https://msr-youtube-wake.alice.workers.dev", request_fn=ok_req)
        self.assertTrue(res["ok"], res)
        self.assertTrue(res["hmac"])
        self.assertIn("HMAC signed", res["message"])

        def missing_secret_req(method, url, headers=None, timeout=10.0):
            body = json.dumps({"ok": True, "service": "msr-yt-websub", "configured": False, "hmac": False}).encode()
            return 200, {}, body

        res2 = ytw.verify_worker("https://msr-youtube-wake.alice.workers.dev", request_fn=missing_secret_req)
        self.assertFalse(res2["ok"])
        self.assertIn("NTFY_URL", res2["error"])


class CloudflareDeployTests(unittest.TestCase):
    def test_deploy_cloudflare_worker_auto_detects_account_and_binds_secrets(self):
        calls = []
        acc_id = "0123456789abcdef0123456789abcdef"
        ntfy_url = "https://ntfy.sh/msr-PrivateTopicForDeploy12345"

        def fake_cf(method, url, headers=None, body=None, timeout=20.0):
            calls.append((method, url, dict(headers or {}), body))
            self.assertEqual(headers.get("Authorization"), "Bearer cf_one_time_token_xyz")
            if url.endswith("/client/v4/accounts?per_page=20"):
                return 200, {}, json.dumps({"success": True, "result": [{"id": acc_id, "name": "My Account"}]}).encode()
            if url.endswith(f"/accounts/{acc_id}/workers/subdomain"):
                return 200, {}, json.dumps({"success": True, "result": {"subdomain": "alice-dev"}}).encode()
            if method == "PUT" and url.endswith(f"/accounts/{acc_id}/workers/scripts/msr-youtube-wake"):
                raw = body.decode("utf-8")
                self.assertIn("NTFY_URL", raw)
                self.assertIn(ntfy_url, raw)
                self.assertIn("HUB_SECRET", raw)
                self.assertIn("NTFY_TOKEN", raw)
                self.assertIn("tk_ntfy_optional", raw)
                self.assertIn("export default", raw)
                return 200, {}, json.dumps({"success": True, "result": {"id": "msr-youtube-wake"}}).encode()
            if method == "POST" and url.endswith(f"/accounts/{acc_id}/workers/scripts/msr-youtube-wake/subdomain"):
                self.assertEqual(body, b'{"enabled":true}')
                return 200, {}, json.dumps({"success": True, "result": {"enabled": True}}).encode()
            raise AssertionError(f"Unexpected call: {method} {url}")

        res = ytw.deploy_cloudflare_worker(
            "cf_one_time_token_xyz",
            ntfy_url,
            ntfy_token="tk_ntfy_optional",
            api_fn=fake_cf,
            verify_fn=lambda u: {"ok": True, "hmac": True},
            sleep_fn=lambda _s: None,
        )
        self.assertTrue(res["ok"], res)
        self.assertEqual(res["worker_url"], "https://msr-youtube-wake.alice-dev.workers.dev")
        self.assertTrue(res["verified"])
        self.assertTrue(len(res["hub_secret"]) >= 32)
        self.assertEqual(len(calls), 4)
        # API token must never leak in the returned payload
        self.assertNotIn("cf_one_time_token_xyz", json.dumps(res))

    def test_deploy_reports_missing_subdomain_and_bad_token(self):
        ntfy_url = "https://ntfy.sh/msr-PrivateTopicForDeploy12345"

        res_401 = ytw.deploy_cloudflare_worker(
            "bad_tok", ntfy_url,
            api_fn=lambda *a, **k: (401, {}, b'{"success":false,"errors":[{"message":"Invalid token"}]}'),
        )
        self.assertFalse(res_401["ok"])
        self.assertIn("Edit Cloudflare Workers", res_401["error"])

        acc_id = "abcdef0123456789abcdef0123456789"

        def no_sub(method, url, **k):
            if "subdomain" in url:
                return 404, {}, b'{"success":false}'
            return 200, {}, json.dumps({"success": True, "result": [{"id": acc_id, "name": "New"}]}).encode()

        res_404 = ytw.deploy_cloudflare_worker("good_tok", ntfy_url, api_fn=no_sub)
        self.assertFalse(res_404["ok"])
        self.assertIn("workers.dev", res_404["error"])
        self.assertIn(acc_id, res_404["error"])


class ResolveAndManagerTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        env = mock.patch.dict(os.environ, {"MSR_SECRET_DIR": os.path.join(self.tmp.name, "keys")})
        env.start()
        self.addCleanup(env.stop)
        self.cfg_path = os.path.join(self.tmp.name, "config.ini")
        self.cfg = Config(self.cfg_path)
        control.apply_setting(self.cfg, "PushWake", "enabled", "true")
        control.apply_setting(self.cfg, "PushWake", "topic_url", "https://ntfy.sh/msr-PrivateTopic1234567890")
        control.apply_setting(self.cfg, "PushWake", "yt_worker_url", "https://msr-youtube-wake.alice.workers.dev")
        control.apply_setting(self.cfg, "PushWake", "yt_hub_secret", "hs_super_secret_value_12345")

    def test_extract_and_resolve_youtube_channel_id(self):
        uc = "UC1234567890abcdefghij12"
        self.assertEqual(ytw.resolve_youtube_channel_id(f"youtube:{uc}", request_fn=lambda *a, **k: self.fail("should not fetch")), uc)

        html = f'<html><head><link rel="canonical" href="https://www.youtube.com/channel/{uc}"></head></html>'
        got = ytw.resolve_youtube_channel_id(
            "youtube:@OhDough",
            request_fn=lambda *a, **k: (200, {}, html.encode("utf-8")),
        )
        self.assertEqual(got, uc)

    def test_channel_alias_matching_and_allowlist(self):
        uc = "UC1234567890abcdefghij12"
        msg = pw.parse_sse_data(json.dumps({
            "event": "message",
            "title": "YouTube",
            "click": f"https://www.youtube.com/channel/{uc}",
            "message": json.dumps({"channel": f"youtube:{uc}", "name": "Completely Different Display Name"}),
        }))
        aliases = {uc.lower(): ["youtube:@OhDough", "youtube:@DisabledChannel"]}
        # Only youtube:@OhDough is in watched_keys; disabled channel must NEVER be woken
        matched = pw.match_wake_channels(msg, ["youtube:@OhDough"], channel_aliases=aliases)
        self.assertEqual(matched, ["youtube:@OhDough"])

    def test_manager_resolves_subscribes_caches_renews_and_rotates(self):
        now = [1700000000.0]
        resolved_calls = []
        sub_calls = []
        emitted_aliases = []

        uc_ohdough = "UC1111111111111111111111"
        uc_direct = "UC2222222222222222222222"

        def fake_resolve(key):
            resolved_calls.append(key)
            return uc_ohdough if key == "youtube:@OhDough" else None

        def fake_sub(uc_id, cb, *, hub_secret="", mode="subscribe", lease_seconds=0):
            sub_calls.append((uc_id, cb, hub_secret, mode))
            return True, ""

        mgr = ytw.YouTubeWebSubManager(
            self.cfg,
            data_dir=self.tmp.name,
            on_aliases_updated=lambda a: emitted_aliases.append(dict(a)),
            resolve_fn=fake_resolve,
            subscribe_fn=fake_sub,
            wall_clock=lambda: now[0],
            sleep_fn=lambda _s: None,
            spacing_seconds=0.0,
        )
        mgr.set_channels(["youtube:@OhDough", f"youtube:{uc_direct}", "kick:vimp", "tiktok:@alice"])

        # First sync resolves @OhDough once and subscribes both YouTube channels with hub_secret
        r1 = mgr.sync_now()
        self.assertTrue(r1["ok"], r1)
        self.assertEqual(r1["subscribed"], 2)
        self.assertEqual(r1["newly_subscribed"], 2)
        self.assertEqual(resolved_calls, ["youtube:@OhDough"])
        self.assertEqual(len(sub_calls), 2)
        self.assertEqual(sub_calls[0][2], "hs_super_secret_value_12345")
        self.assertEqual(emitted_aliases[-1].get(uc_ohdough.lower()), ["youtube:@OhDough"])

        # Second sync 1 hour later: leases still fresh -> 0 network calls!
        now[0] += 3600.0
        r2 = mgr.sync_now()
        self.assertTrue(r2["ok"])
        self.assertEqual(r2["newly_subscribed"], 0)
        self.assertEqual(len(sub_calls), 2)

        # Advance past 4-day renew window -> automatically renews both!
        now[0] += ytw.RENEW_AFTER_SECONDS + 10.0
        r3 = mgr.sync_now()
        self.assertEqual(r3["newly_subscribed"], 2)
        self.assertEqual(len(sub_calls), 4)
        self.assertEqual(len(resolved_calls), 1)  # channel ID stayed cached!

        # Rotating Worker URL invalidates fingerprint -> re-subscribes immediately!
        control.apply_setting(self.cfg, "PushWake", "yt_worker_url", "https://msr-youtube-wake.bob.workers.dev")
        r4 = mgr.sync_now()
        self.assertEqual(r4["newly_subscribed"], 2)
        self.assertEqual(sub_calls[-1][1], "https://msr-youtube-wake.bob.workers.dev")

    def test_yt_hub_secret_is_encrypted_masked_and_stripped(self):
        with open(self.cfg_path, encoding="utf-8") as fh:
            raw = fh.read()
        self.assertNotIn("hs_super_secret_value_12345", raw)
        suffix = "_dpapi" if dpapi.available() else "_box"
        self.assertIn("yt_hub_secret" + suffix, raw)
        fresh = Config(self.cfg_path)
        self.assertEqual(read_secret(fresh, "PushWake", "yt_hub_secret"), "hs_super_secret_value_12345")
        self.assertEqual(secret_is_saved(fresh, "PushWake", "yt_hub_secret"), "saved")
        self.assertNotIn("PushWake", config_for_worker(fresh, platform="youtube"))

        stripped = history.strip_secrets(
            b"[PushWake]\nyt_hub_secret = hs_super_secret_value_12345\n"
        ).decode("utf-8")
        self.assertNotIn("hs_super_secret_value_12345", stripped)
        self.assertIn(history.KEPT_OUT, stripped)


class QtDialogTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        env = mock.patch.dict(os.environ, {"MSR_SECRET_DIR": os.path.join(self.tmp.name, "keys")})
        env.start()
        self.addCleanup(env.stop)
        self.cfg = Config(os.path.join(self.tmp.name, "config.ini"))

    def test_qt_dialog_option_a_deploy_and_option_b_manual_verify(self):
        try:
            from PySide6.QtWidgets import QApplication
            from msr.qt.pump import UiInvoker
            from msr.qt.yt_websub_dialog import YouTubeWebSubDialog
        except ImportError as exc:
            self.skipTest(f"PySide6 unavailable: {exc}")

        app = QApplication.instance() or QApplication(["test"])
        invoker = UiInvoker()
        synced = []

        def apply(s, k, v):
            return control.apply_setting(self.cfg, s, k, v)

        def fake_deploy(api_tok, ntfy_url, ntfy_token="", account_id=""):
            self.assertEqual(api_tok, "cf_ephemeral_token_999")
            self.assertTrue(ntfy_url.startswith("https://ntfy.sh/msr-"))
            return {
                "ok": True,
                "worker_url": "https://msr-youtube-wake.alice.workers.dev",
                "hub_secret": "hs_deployed_secret_777",
                "verified": True,
                "message": "Deployed and verified.",
            }

        def fake_verify(url):
            return {
                "ok": True,
                "worker_url": "https://manual-worker.alice.workers.dev",
                "hmac": False,
                "message": "Worker verified.",
            }

        dlg = YouTubeWebSubDialog(
            None,
            config=self.cfg,
            apply_setting=apply,
            invoker=invoker,
            sync_channels=lambda: synced.append(1) or {"ok": True, "message": "Subscribed 2/2 YouTube channels."},
            deploy_fn=fake_deploy,
            verify_fn=fake_verify,
        )
        self.addCleanup(dlg.deleteLater)

        # Option A: auto-generates Topic URL, deploys, clears CF token box, saves worker + secret, syncs!
        dlg.cf_tok_edit.setText("cf_ephemeral_token_999")
        dlg._do_deploy()
        deadline = time.monotonic() + 3.0
        while "2/2" not in dlg.status_lbl.text() and time.monotonic() < deadline:
            app.processEvents()
            time.sleep(0.01)
        self.assertIn("2/2", dlg.status_lbl.text())
        self.assertEqual(dlg.cf_tok_edit.text(), "")
        self.assertEqual(ytw.read_worker_url(self.cfg), "https://msr-youtube-wake.alice.workers.dev")
        self.assertEqual(ytw.read_hub_secret(self.cfg), "hs_deployed_secret_777")
        self.assertTrue(pw.read_topic_url(self.cfg).startswith("https://ntfy.sh/msr-"))
        # Cloudflare API token must NEVER appear in config.ini
        with open(self.cfg.config_file, encoding="utf-8") as fh:
            self.assertNotIn("cf_ephemeral_token_999", fh.read())

        # Option B: switching to a manual Worker without HMAC clears old yt_hub_secret cleanly
        dlg.worker_url_edit.setText("https://manual-worker.alice.workers.dev")
        dlg._do_verify_manual()
        deadline = time.monotonic() + 3.0
        while len(synced) < 2 and time.monotonic() < deadline:
            app.processEvents()
            time.sleep(0.01)
        app.processEvents()
        self.assertEqual(ytw.read_worker_url(self.cfg), "https://manual-worker.alice.workers.dev")
        self.assertEqual(ytw.read_hub_secret(self.cfg), "")


if __name__ == "__main__":
    unittest.main()
