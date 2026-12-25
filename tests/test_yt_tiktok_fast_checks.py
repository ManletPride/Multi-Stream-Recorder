"""Tests for YouTube lightweight live probe + scheduled countdown and TikTok API-first polling."""
from __future__ import annotations

import json
import logging
import os
import queue
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from msr import platforms  # noqa: E402
from msr import poller as poller_mod  # noqa: E402
from msr import presence as presence_mod  # noqa: E402
from msr.config import Config  # noqa: E402

LOG = logging.getLogger("test.yt_tiktok_fast")
LOG.addHandler(logging.NullHandler())
LOG.propagate = False


def _make_config(tmp: str) -> Config:
    cfg = Config(os.path.join(tmp, "config.ini"))
    streams = os.path.join(tmp, "streams")
    os.makedirs(streams, exist_ok=True)
    cfg.config.set("Paths", "streams_dir", streams)
    cfg.config.set("Recording", "min_disk_space_gb", "0.0")
    cfg.config.set("Timeouts", "poll_interval_minutes", "3")
    cfg.config.set("Timeouts", "poll_jitter_percent", "0")
    cfg.save()
    return cfg


def _drain(q: queue.Queue) -> list[tuple[str, dict]]:
    out = []
    while True:
        try:
            out.append(q.get_nowait())
        except queue.Empty:
            return out


def _yt_html(player_obj: dict, *, prefix: str = "var ytInitialPlayerResponse = ") -> str:
    return (
        "<!doctype html><html><head></head><body>"
        f"<script>{prefix}{json.dumps(player_obj)};</script>"
        "</body></html>"
    )


class YouTubeHtmlParserTests(unittest.TestCase):
    def test_parses_live_broadcast(self):
        html = _yt_html({
            "playabilityStatus": {"status": "OK"},
            "videoDetails": {
                "videoId": "abcDEF12345",
                "title": 'Live {Show} "Special"',
                "isLive": True,
                "isLiveContent": True,
            },
            "microformat": {
                "playerMicroformatRenderer": {
                    "liveBroadcastDetails": {
                        "isLiveNow": True,
                        "startTimestamp": "2026-12-17T10:00:00+00:00",
                    }
                }
            },
        })
        res = platforms.parse_youtube_live_html(html)
        self.assertEqual(res["state"], "live")
        self.assertEqual(res["video_id"], "abcDEF12345")
        self.assertEqual(res["title"], 'Live {Show} "Special"')
        self.assertIsNotNone(res["started_at"])

    def test_parses_scheduled_upcoming_from_offline_slate_and_window_var(self):
        html = _yt_html(
            {
                "playabilityStatus": {
                    "status": "LIVE_STREAM_OFFLINE",
                    "liveStreamability": {
                        "liveStreamabilityRenderer": {
                            "videoId": "schedVID123",
                            "offlineSlate": {
                                "liveStreamOfflineSlateRenderer": {
                                    "scheduledStartTime": "1800003600",
                                }
                            },
                        }
                    },
                },
                "videoDetails": {"videoId": "schedVID123", "title": "Upcoming Stream", "isUpcoming": True},
            },
            prefix='window["ytInitialPlayerResponse"] = ',
        )
        res = platforms.parse_youtube_live_html(html)
        self.assertEqual(res["state"], "upcoming")
        self.assertEqual(res["video_id"], "schedVID123")
        self.assertEqual(res["title"], "Upcoming Stream")
        self.assertEqual(res["scheduled_start"], 1800003600.0)

    def test_parses_offline_channel_page_and_ended_vod(self):
        chan_html = (
            '<html><head><link rel="canonical" href="https://www.youtube.com/channel/UC1234567890"></head>'
            "<body><script>var ytInitialData = {};</script></body></html>"
        )
        self.assertEqual(platforms.parse_youtube_live_html(chan_html)["state"], "offline")

        ended_html = _yt_html({
            "playabilityStatus": {"status": "OK"},
            "videoDetails": {"videoId": "oldVOD12345", "title": "Past Stream", "isLive": False, "isUpcoming": False},
            "microformat": {"playerMicroformatRenderer": {"liveBroadcastDetails": {"isLiveNow": False, "endTimestamp": "2026-12-16T10:00:00Z"}}},
        })
        self.assertEqual(platforms.parse_youtube_live_html(ended_html)["state"], "offline")

    def test_members_only_and_consent_walls_return_inconclusive(self):
        members_html = _yt_html({
            "playabilityStatus": {"status": "LOGIN_REQUIRED"},
            "videoDetails": {"videoId": "mem12345678"},
        })
        self.assertEqual(platforms.parse_youtube_live_html(members_html)["state"], "inconclusive")
        consent_html = '<html><form action="https://consent.youtube.com/save"></form></html>'
        self.assertEqual(platforms.parse_youtube_live_html(consent_html)["state"], "inconclusive")
        self.assertEqual(platforms.parse_youtube_live_html("")["state"], "inconclusive")


class YouTubeScheduledCountdownAndYtdlpTests(unittest.TestCase):
    def test_countdown_relaxes_when_far_and_tightens_in_launch_window(self):
        now = 1_800_000_000.0
        # 3 hours away -> relaxes to 10 min (fewer requests than 3 min poll_base)
        wait_far, detail_far = platforms.youtube_scheduled_poll_delay(now + 10800, 180.0, jitter_percent=0, now=now)
        self.assertEqual(wait_far, 600.0)
        self.assertIn("scheduled in 3h", detail_far)

        # 30 minutes away -> 5 min
        wait_mid, detail_mid = platforms.youtube_scheduled_poll_delay(now + 1800, 180.0, jitter_percent=0, now=now)
        self.assertEqual(wait_mid, 300.0)
        self.assertIn("scheduled in 30m", detail_mid)

        # 5 minutes away -> <= 2 min, never overshoots T-2m
        wait_near, _ = platforms.youtube_scheduled_poll_delay(now + 300, 180.0, jitter_percent=0, now=now)
        self.assertEqual(wait_near, 120.0)

        # T-90s (inside launch window) -> tight 20s lightweight checks
        wait_tminus, detail_tminus = platforms.youtube_scheduled_poll_delay(now + 90, 180.0, jitter_percent=0, now=now)
        self.assertEqual(wait_tminus, 20.0)
        self.assertIn("checking every ~20s", detail_tminus)

        # T+3m (creator 3 min late) -> stays on 20s checks
        wait_late, detail_late = platforms.youtube_scheduled_poll_delay(now - 180, 180.0, jitter_percent=0, now=now)
        self.assertEqual(wait_late, 20.0)
        self.assertIn("starting soon", detail_late)

        # T+20m (very late/rescheduled) -> relaxes back to normal poll_base
        wait_very_late, detail_very_late = platforms.youtube_scheduled_poll_delay(now - 1200, 180.0, jitter_percent=0, now=now)
        self.assertEqual(wait_very_late, 180.0)
        self.assertIn("delayed", detail_very_late)

        # Unknown start time -> normal poll_base, no error
        wait_unk, detail_unk = platforms.youtube_scheduled_poll_delay(None, 180.0, jitter_percent=0, now=now)
        self.assertEqual(wait_unk, 180.0)
        self.assertIn("scheduled", detail_unk)

    def test_check_stream_ytdlp_treats_is_upcoming_as_non_error_with_timestamp(self):
        payload = {
            "id": "upVID123456",
            "is_live": False,
            "live_status": "is_upcoming",
            "title": "Scheduled Stream",
            "release_timestamp": 1800001000,
        }
        done = mock.Mock(returncode=0, stdout=json.dumps(payload), stderr="")
        info = {}
        with mock.patch.object(platforms.subprocess, "run", return_value=done), \
                mock.patch.object(platforms, "HAS_YTDLP", True):
            live, title, err, *_ = platforms.check_stream_ytdlp("https://youtube.com/@chan/live", LOG, info=info)
        self.assertFalse(live)
        self.assertEqual(title, "Scheduled Stream")
        self.assertIsNone(err, "is_upcoming must NOT return an error that triggers exponential backoff")
        self.assertEqual(info["live_status"], "is_upcoming")
        self.assertEqual(info["release_timestamp"], 1800001000)

    def test_check_stream_ytdlp_parses_upcoming_stderr_without_error(self):
        done = mock.Mock(returncode=1, stdout="", stderr="ERROR: This live event will begin in 12 minutes.")
        info = {}
        with mock.patch.object(platforms.subprocess, "run", return_value=done), \
                mock.patch.object(platforms, "HAS_YTDLP", True):
            live, _title, err, *_ = platforms.check_stream_ytdlp("https://youtube.com/@chan/live", LOG, info=info)
        self.assertFalse(live)
        self.assertIsNone(err)
        self.assertEqual(info.get("live_status"), "is_upcoming")
        self.assertIsNotNone(info.get("release_timestamp"))


class LightweightHttpSessionProbeTests(unittest.TestCase):
    def tearDown(self):
        platforms.close_probe_session()
        platforms._tiktok_cj_cache.clear()

    def test_youtube_http_probe_sends_socs_cookie_and_handles_429(self):
        seen = []

        class FakeResp:
            def __init__(self, code, text=""):
                self.status_code = code
                self.text = text

        class FakeSession:
            def __init__(self):
                self.closed = False

            def get(self, url, timeout=15, headers=None):
                seen.append((url, dict(headers or {})))
                if len(seen) == 1:
                    return FakeResp(200, _yt_html({"playabilityStatus": {"status": "OK"}, "videoDetails": {"videoId": "v1", "title": "Go", "isLive": True}}))
                return FakeResp(429, "")

            def close(self):
                self.closed = True

        sess = FakeSession()
        with mock.patch.object(platforms, "HAS_CURL_CFFI", True), \
                mock.patch.object(platforms, "_get_probe_session", return_value=sess):
            r1 = platforms.check_youtube_live_html("https://youtube.com/@demo/live", logger=LOG)
            r2 = platforms.check_youtube_live_html("https://youtube.com/@demo/live", logger=LOG)
        self.assertEqual(seen[0][0], "https://www.youtube.com/@demo/live")
        self.assertIn("SOCS=CAI", seen[0][1].get("Cookie", ""))
        self.assertEqual(r1["state"], "live")
        self.assertEqual(r1["title"], "Go")
        self.assertEqual(r2["state"], "inconclusive")
        self.assertTrue(r2["rate_limited"])

    def test_tiktok_api_live_parses_live_offline_429_and_scopes_cookies(self):
        with tempfile.TemporaryDirectory() as tmp:
            jar = os.path.join(tmp, "cookies.txt")
            with open(jar, "w", encoding="utf-8") as fh:
                fh.write("# Netscape HTTP Cookie File\n")
                fh.write(".tiktok.com\tTRUE\t/\tTRUE\t0\tsid_tt\tTIKTOK_ONLY\n")
                fh.write(".youtube.com\tTRUE\t/\tTRUE\t0\tSAPISID\tYT_SECRET\n")

            seen_headers = []
            responses = [
                (200, json.dumps({"statusCode": 0, "data": {"user": {"roomId": "77", "status": 2}, "liveRoom": {"status": 2, "title": "TT Live"}}})),
                (200, json.dumps({"statusCode": 0, "data": {"user": {"roomId": "77", "status": 4}, "liveRoom": {"status": 4}}})),
                (429, ""),
                (200, json.dumps({"statusCode": 10000, "message": "verify"})),
            ]

            class FakeSession:
                def get(self, url, timeout=15, headers=None):
                    seen_headers.append(dict(headers or {}))
                    code, text = responses.pop(0)
                    return mock.Mock(status_code=code, text=text)

                def close(self):
                    pass

            with mock.patch.object(platforms, "HAS_CURL_CFFI", True), \
                    mock.patch.object(platforms, "_get_probe_session", return_value=FakeSession()):
                r_live = platforms.check_tiktok_api_live("@alice", cookies_file=jar, logger=LOG)
                r_off = platforms.check_tiktok_api_live("@alice", cookies_file=jar, logger=LOG)
                r_429 = platforms.check_tiktok_api_live("@alice", cookies_file=jar, logger=LOG)
                r_waf = platforms.check_tiktok_api_live("@alice", cookies_file=jar, logger=LOG)

            self.assertEqual(r_live["state"], "live")
            self.assertEqual(r_live["title"], "TT Live")
            self.assertEqual(r_off["state"], "offline")
            self.assertEqual(r_429["state"], "rate_limited")
            self.assertEqual(r_waf["state"], "inconclusive")
            cookie_hdr = seen_headers[0].get("Cookie", "")
            self.assertIn("sid_tt=TIKTOK_ONLY", cookie_hdr)
            self.assertNotIn("YT_SECRET", cookie_hdr, "cookies from other domains must never leak to TikTok")

    def test_load_tiktok_cookiejar_normalizes_py312_session_cookie_expires_zero(self):
        import http.cookiejar

        with tempfile.TemporaryDirectory() as tmp:
            jar_path = os.path.join(tmp, "cookies.txt")
            with open(jar_path, "w", encoding="utf-8") as fh:
                fh.write("# Netscape HTTP Cookie File\n")

            session_cookie = http.cookiejar.Cookie(
                version=0, name="sid_tt", value="SESSION_VAL", port=None, port_specified=False,
                domain=".tiktok.com", domain_specified=True, domain_initial_dot=True,
                path="/", path_specified=True, secure=True, expires=0, discard=False,
                comment=None, comment_url=None, rest={}, rfc2109=False,
            )
            expired_cookie = http.cookiejar.Cookie(
                version=0, name="old_tok", value="EXPIRED", port=None, port_specified=False,
                domain=".tiktok.com", domain_specified=True, domain_initial_dot=True,
                path="/", path_specified=True, secure=True, expires=1, discard=False,
                comment=None, comment_url=None, rest={}, rfc2109=False,
            )

            def fake_load(self, _path, ignore_discard=False, ignore_expires=False):
                self.set_cookie(session_cookie)
                self.set_cookie(expired_cookie)

            platforms._tiktok_cj_cache.pop(jar_path, None)
            with mock.patch.object(http.cookiejar.MozillaCookieJar, "load", fake_load):
                cj = platforms._load_tiktok_cookiejar(jar_path, LOG)
            platforms._tiktok_cj_cache.pop(jar_path, None)

            self.assertIsNone(session_cookie.expires)
            self.assertTrue(session_cookie.discard)
            self.assertEqual(expired_cookie.expires, 1)
            hdr = platforms._cookie_header_for_url(cj, "https://www.tiktok.com/api-live/user/room/?uniqueId=alice")
            self.assertIn("sid_tt=SESSION_VAL", hdr)
            self.assertNotIn("old_tok=EXPIRED", hdr)


class PollerYouTubeAndTikTokIntegrationTests(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.tmp = self._tmp.name
        self.addCleanup(self._tmp.cleanup)
        self.cfg = _make_config(self.tmp)

    def test_youtube_poller_uses_lightweight_probe_and_countdown_without_ytdlp(self):
        mono = [1000.0]
        wall = [1_800_000_000.0]
        q = queue.Queue()
        launched = []
        pres = presence_mod.PresenceStore()

        # Sequence: 1) scheduled 2 hours away -> 600s wait; 2) scheduled 60s away -> 20s wait; 3) LIVE -> spawn!
        probes = [
            {"state": "upcoming", "title": "Big Show", "video_id": "v1", "scheduled_start": wall[0] + 7200, "rate_limited": False},
            {"state": "upcoming", "title": "Big Show", "video_id": "v1", "scheduled_start": wall[0] + 60, "rate_limited": False},
            {"state": "live", "title": "Big Show", "video_id": "v1", "started_at": wall[0], "rate_limited": False},
        ]

        coord = poller_mod.PollCoordinator(
            self.cfg, {"poll_interval_minutes": 3.0}, q,
            on_live=lambda ch: (launched.append(ch), True)[1],
            presence=pres, data_dir=self.tmp,
            clock=lambda: mono[0], wall_clock=lambda: wall[0],
            youtube_http=lambda *_a, **_k: probes.pop(0),
        )
        coord.add_channel("youtube:@creator", immediate=True)

        with mock.patch.object(poller_mod, "check_stream_ytdlp") as ytdlp_mock:
            # 1) 2h away -> relaxed 600s wait, zero error count, clean Offline status
            coord.step_once()
            slot = coord._slots["youtube:@creator"]
            self.assertEqual(slot.consecutive_errors, 0)
            self.assertEqual(slot.next_due - mono[0], 600.0)
            ev1 = [st for ch, st in _drain(q) if ch == "youtube:@creator"][-1]
            self.assertEqual(ev1["status"], "Offline")
            self.assertIn("scheduled in 2h", ev1["detail"])

            # 2) Launch window (T-60s) -> tight 20s wait
            mono[0] += 600.0
            coord.step_once()
            self.assertEqual(slot.next_due - mono[0], 20.0)
            ev2 = [st for ch, st in _drain(q) if ch == "youtube:@creator"][-1]
            self.assertIn("checking every ~20s", ev2["detail"])

            # 3) Goes live -> launches capture worker immediately
            mono[0] += 20.0
            coord.step_once()
            self.assertEqual(launched, ["youtube:@creator"])
            self.assertFalse(slot.scheduled_upcoming)
            self.assertTrue(pres.get("youtube:@creator")["live"])
            ytdlp_mock.assert_not_called()

    def test_youtube_429_backs_off_without_spawning_ytdlp(self):
        mono = [500.0]
        q = queue.Queue()
        coord = poller_mod.PollCoordinator(
            self.cfg, {"poll_interval_minutes": 3.0}, q,
            on_live=lambda ch: True, data_dir=self.tmp,
            clock=lambda: mono[0],
            youtube_http=lambda *_a, **_k: {"state": "inconclusive", "rate_limited": True},
        )
        coord.add_channel("youtube:@creator", immediate=True)
        with mock.patch.object(poller_mod, "check_stream_ytdlp") as ytdlp_mock:
            coord.step_once()
        ytdlp_mock.assert_not_called()
        slot = coord._slots["youtube:@creator"]
        self.assertEqual(slot.consecutive_errors, 1)
        self.assertGreaterEqual(slot.next_due - mono[0], 180.0)

    def test_tiktok_poller_api_first_skips_ytdlp_on_live_offline_and_429(self):
        mono = [100.0]
        q = queue.Queue()
        launched = []
        responses = {
            "liveuser": {"state": "live", "title": "Hello", "room_id": "1", "error": None},
            "offuser": {"state": "offline", "title": None, "room_id": "2", "error": None},
            "rluser": {"state": "rate_limited", "title": None, "room_id": None, "error": "TikTok rate limited (HTTP 429)"},
            "wafuser": {"state": "inconclusive", "title": None, "room_id": None, "error": None},
        }
        coord = poller_mod.PollCoordinator(
            self.cfg, {"poll_interval_minutes": 3.0}, q,
            on_live=lambda ch: (launched.append(ch), True)[1],
            data_dir=self.tmp, clock=lambda: mono[0],
            tiktok_http=lambda user, **_k: responses[user],
        )
        for u in responses:
            coord.add_channel(f"tiktok:{u}", immediate=True)

        with mock.patch.object(poller_mod, "check_stream_ytdlp", return_value=(False, None, None, False, None, None)) as ytdlp_mock, \
                mock.patch.object(poller_mod, "check_tiktok_live_webcast", return_value=(False, None, None, "offline")) as wc_mock:
            coord.step_once()

        self.assertEqual(launched, ["tiktok:liveuser"])
        # yt-dlp and multi-endpoint webcast ran ONLY for wafuser (inconclusive), never for live/offline/429!
        self.assertEqual(ytdlp_mock.call_count, 1)
        self.assertIn("wafuser", ytdlp_mock.call_args[0][0])
        self.assertEqual(wc_mock.call_count, 1)
        self.assertEqual(coord._slots["tiktok:rluser"].consecutive_errors, 1)
        self.assertEqual(coord._slots["tiktok:offuser"].consecutive_errors, 0)


if __name__ == "__main__":
    unittest.main()
