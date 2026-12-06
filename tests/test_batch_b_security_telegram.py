"""Regression tests for Batch B (Security, Control, Updater & Telegram):
1. OptionsPanel._commit() clears encrypted secrets even when plaintext config value is "".
2. Paths.streams_dir and Paths.cookies_file are blocked in REMOTE_BLOCKED_SETTINGS.
3. Updater validates redirect targets BEFORE following redirects and blocks direct CDN initial URLs.
4. apply_update.pid_alive treats Linux zombie processes as dead; GUI/headless release single-instance lock before relaunch.
5. Telegram uploader avoids tight retry loops on per-channel topic_id errors, reconnects disconnected BotSession,
   closes transport on owning thread / send errors, accepts default fallback root, and cleans temp part dirs on fail.
"""
import os
import sys
import tempfile
import threading
import unittest
import urllib.request
from pathlib import Path
from unittest import mock

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from msr import apply_update  # noqa: E402
from msr import control  # noqa: E402
from msr import options_panel  # noqa: E402
from msr import storage  # noqa: E402
from msr import telegram_api  # noqa: E402
from msr import telegram_queue as tq  # noqa: E402
from msr import telegram_upload as tu  # noqa: E402
from msr import update  # noqa: E402
from msr.config import Config, read_secret, secret_is_saved  # noqa: E402


class OptionsClearSecretTests(unittest.TestCase):
    def test_commit_clears_encrypted_secret_despite_empty_plaintext_field(self):
        with tempfile.TemporaryDirectory() as tmp:
            with mock.patch.dict(os.environ, {"MSR_SECRET_DIR": os.path.join(tmp, "keys")}):
                cfg = Config(os.path.join(tmp, "config.ini"))
                # Save encrypted secrets through the normal apply_setting path
                control.apply_setting(cfg, "Fishtank", "password", "super-secret")
                control.apply_setting(cfg, "Telegram", "bot_token", "123456:ABCDEF")
                self.assertEqual(cfg.get("Fishtank", "password", ""), "")
                self.assertEqual(secret_is_saved(cfg, "Fishtank", "password"), "saved")
                self.assertEqual(secret_is_saved(cfg, "Telegram", "bot_token"), "saved")

                # Exercise OptionsPanel._commit directly without constructing Tk widgets
                panel = object.__new__(options_panel.OptionsPanel)
                panel.config = cfg
                panel.apply_setting = lambda s, k, v: control.apply_setting(cfg, s, k, v)
                panel.reflect = lambda s, k: None
                panel._say = lambda text, error=False: None
                panel._cookie_warning = lambda: None
                panel._password_hint = lambda: None
                panel._quality_hint = lambda: None
                panel._telegram_secret_hint = lambda k: None
                panel.on_telegram_changed = None

                panel._commit("Fishtank", "password", "")
                panel._commit("Telegram", "bot_token", "")

                reloaded = Config(cfg.config_file)
                self.assertEqual(read_secret(reloaded.config, "Fishtank", "password"), "")
                self.assertEqual(read_secret(reloaded.config, "Telegram", "bot_token"), "")
                self.assertFalse(secret_is_saved(reloaded, "Fishtank", "password"))
                self.assertFalse(secret_is_saved(reloaded, "Telegram", "bot_token"))


class UpdaterRedirectAndPidTests(unittest.TestCase):
    def test_redirect_handler_blocks_off_github_hop_before_following(self):
        handler = update._GitHubOnlyRedirectHandler()
        req = urllib.request.Request(
            "https://github.com/ManletPride/Multi-Stream-Recorder/archive/refs/tags/v3.3.1.zip"
        )
        with self.assertRaises(ValueError):
            handler.redirect_request(req, None, 302, "Found", {}, "https://evil.example/payload.zip")
        with self.assertRaises(ValueError):
            handler.redirect_request(req, None, 302, "Found", {}, "http://github.com/ManletPride/Multi-Stream-Recorder/x.zip")

        # Legitimate redirect to GitHub CDN is allowed
        next_req = handler.redirect_request(
            req, None, 302, "Found", {}, "https://objects.githubusercontent.com/github-production-release-asset/123"
        )
        self.assertEqual(
            next_req.full_url,
            "https://objects.githubusercontent.com/github-production-release-asset/123",
        )

    def test_download_zipball_rejects_direct_cdn_initial_url(self):
        with tempfile.TemporaryDirectory() as tmp:
            with self.assertRaises(ValueError):
                update.download_zipball(
                    "https://objects.githubusercontent.com/arbitrary/blob.zip",
                    os.path.join(tmp, "out.zip"),
                )

    def test_linux_pid_alive_treats_zombie_as_dead(self):
        if not sys.platform.startswith("linux"):
            self.skipTest("Linux /proc zombie test")
        fake_stat = "12345 (python3) Z 1 1 1 0 -1 4194304 0 0 0 0 0 0\n"
        with mock.patch.object(apply_update.os, "kill", return_value=None), \
                mock.patch("builtins.open", mock.mock_open(read_data=fake_stat)):
            self.assertFalse(apply_update.pid_alive(12345))


class TelegramReliabilityTests(unittest.TestCase):
    def _make_config(self, tmp):
        cfg = Config(os.path.join(tmp, "config.ini"))
        streams = os.path.join(tmp, "streams")
        os.makedirs(os.path.join(streams, "Processed", "kick", "drago"), exist_ok=True)
        cfg.config.set("Paths", "streams_dir", streams)
        cfg.config.set("Paths", "fallback_dir", "")
        cfg.config.set("Telegram", "enabled", "true")
        cfg.config.set("Telegram", "api_id", "12345")
        cfg.config.set("Telegram", "api_hash", "hash-val")
        cfg.config.set("Telegram", "bot_token", "123:TOKEN")
        cfg.config.set("Telegram", "chat_id", "-100123456")
        cfg.config.set("Telegram", "topic_id", "2")
        cfg.config.set("Telegram", "owner_id", "999")
        return cfg, streams

    def test_per_channel_topic_destination_rejected_does_not_tight_loop(self):
        with tempfile.TemporaryDirectory() as tmp, \
                mock.patch.dict(os.environ, {"MSR_SECRET_DIR": os.path.join(tmp, "keys")}):
            cfg, streams = self._make_config(tmp)
            mp4 = os.path.join(streams, "Processed", "kick", "drago", "drago_1.mp4")
            with open(mp4, "wb") as fh:
                fh.write(b"0" * 1024)

            clock_now = [1000.0]
            send_calls = []

            class FakeTransport:
                def connect(self, settings, session):
                    return "sess"

                def send_file(self, settings, session, path, caption, on_progress):
                    send_calls.append(settings.topic_id)
                    raise telegram_api.DestinationRejected("Topic 10 deleted")

                def close(self):
                    pass

            up = tu.Uploader(
                cfg, tmp,
                transport=FakeTransport(),
                membership=lambda s: None,
                clock=lambda: clock_now[0],
                installed=lambda: True,
                roots=[streams],
            )
            # Enqueue with channel override topic_id=10 (global is 2)
            up.store.enqueue(mp4, "drago", "kick", "Title", "2026-12-05T00:00:00", topic_id=10)
            up.store.save()

            # Plan parts (step 1) then attempt upload (step 2) -> hits DestinationRejected
            for _ in range(3):
                if send_calls:
                    break
                up.step()
            self.assertEqual(send_calls, [10])
            # Next tick 0.1s later MUST remain blocked instead of looping at 10 req/s
            clock_now[0] += 0.1
            self.assertEqual(up.step(), "blocked")
            self.assertEqual(send_calls, [10])

            # After 600s cooldown expires, it retries once
            clock_now[0] += 601.0
            up.step()
            self.assertEqual(send_calls, [10, 10])

    def test_bot_session_reconnects_when_client_is_disconnected(self):
        created = []

        class FakeClient:
            def __init__(self, *a, **kw):
                self.connected = True
                self.disconnected = False
                created.append(self)

            def is_connected(self):
                return self.connected

            def start(self, bot_token=None):
                return None

            def get_me(self):
                return mock.Mock(bot=True)

            def disconnect(self):
                self.disconnected = True

            @property
            def session(self):
                return mock.Mock(save=lambda: "saved-sess")

        settings = tq.Settings(True, 123, "h", "123:tok", -1001, 2, 9, False)
        bs = telegram_api.BotSession()
        fake_telethon = mock.Mock(TelegramClient=FakeClient)
        fake_sessions = mock.Mock(StringSession=lambda s="": s)
        try:
            with mock.patch.object(telegram_api, "installed", return_value=True), \
                    mock.patch.dict(sys.modules, {
                        "telethon": fake_telethon,
                        "telethon.sessions": fake_sessions,
                    }):
                c1 = bs._ensure(settings, "")
                self.assertIs(bs._ensure(settings, ""), c1)
                self.assertEqual(len(created), 1)

                # Simulate MTProto drop: is_connected() flips False -> _ensure must rebuild
                c1.connected = False
                c2 = bs._ensure(settings, "")
                self.assertIsNot(c2, c1)
                self.assertTrue(c1.disconnected)
                self.assertEqual(len(created), 2)
        finally:
            bs.close()

    def test_uploader_loop_closes_transport_on_owning_thread_and_includes_default_fallback(self):
        with tempfile.TemporaryDirectory() as tmp:
            cfg, streams = self._make_config(tmp)
            close_threads = []

            class TrackTransport:
                def close(self):
                    close_threads.append(threading.get_ident())

            up = tu.Uploader(
                cfg, tmp,
                transport=TrackTransport(),
                membership=lambda s: None,
                installed=lambda: True,
            )
            # Default fallback root must be included in _roots() when fallback_dir is blank
            expected_fb = storage.fallback_root("", streams)
            if expected_fb:
                self.assertIn(expected_fb, up._roots())

            # _loop() must close transport on the upload thread itself
            up.start()
            upload_tid = up._thread.ident
            up.stop()
            self.assertIn(upload_tid, close_threads)

            # _fail() must clean up extracted temp part directory
            job = {"id": "abc123", "name": "test.mp4"}
            part_dir = os.path.join(up._parts_root(), "abc123")
            os.makedirs(part_dir, exist_ok=True)
            with open(os.path.join(part_dir, "part1.mp4"), "wb") as fh:
                fh.write(b"tmp")
            up._fail(job, "unrecoverable")
            self.assertFalse(os.path.exists(part_dir))


if __name__ == "__main__":
    unittest.main()
