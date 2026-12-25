"""Twitch go-live push via EventSub WebSocket (opt-in, additive to polling).

Mirrors KickPushListener: one socket, a ``stream.online`` notification for a
recording channel calls ``recorder.check_now(key)``; presence-only channels
just update the presence store. Never starts, stops or kills a recording.
Without a token, client id or websocket-client it logs once and does nothing.
"""

import logging
import threading
import time

from msr import twitch_eventsub as te
from msr.deps import HAS_WEBSOCKET

RECONNECT_BASE = 5
DIRTY_DROP_RECONNECT_DELAY = 15
RECONNECT_MAX = 600
FAILURE_LOG_EVERY = 3600
VALIDATE_EVERY = 3600
HANDOFF_TIMEOUT = 25


def _login(key):
    return key.split(":", 1)[1].lower() if key.startswith("twitch:") else None


class TwitchPushListener:
    def __init__(self, recorder, config, presence=None, data_dir=".", api=te,
                 clock=time.monotonic, ws_factory=None):
        self.recorder = recorder
        self.config = config
        self.presence = presence
        self.data_dir = data_dir
        self.api = api
        self.clock = clock
        self._ws_factory = ws_factory
        self.logger = logging.getLogger()
        self._lock = threading.RLock()
        self._stop = threading.Event()
        self._thread = None
        self._ws = None
        self._old_ws = None
        self._pending_ws = None
        self._ws_thread = None
        self._pending_thread = None
        self._in_run_loop = False
        self._wanted = set()      # twitch:<login> keys with a worker
        self._watch = set()       # presence only
        self._ids = {}            # login -> broadcaster id
        self._subs = {}           # login -> subscription id (current session)
        self._session_id = None
        self._reconnect_url = None
        self._keepalive = te.KEEPALIVE_SECONDS
        self._last_msg = 0.0
        self._last_validate = 0.0
        self._seen = []           # recent message ids (dedupe)
        self._tok = None
        self._auth_failed = False
        self._limit_logged = False
        self._last_fail_log = -FAILURE_LOG_EVERY
        self._healthy = False
        self._ever_connected = False
        self._dropped_at = None
        from msr.recorder import CatchUp
        self._catchup = CatchUp()

    # -- public API (same shape as KickPushListener) --

    def enabled(self):
        return bool(self.config.getboolean("Twitch", "push_enabled", False))

    def client_id(self):
        return (self.config.get("Twitch", "client_id", "") or "").strip() or te.DEFAULT_CLIENT_ID

    def start(self):
        if not self.enabled():
            return
        if not HAS_WEBSOCKET:
            self.logger.info("Twitch push: websocket-client not installed - polling only")
            return
        if not self.client_id():
            self.logger.info("Twitch push: no [Twitch] client_id - polling only")
            return
        tok = self.api.load_token(self.data_dir)
        if not tok or tok.get("client_id") != self.client_id():
            self.logger.info("Twitch push: not authorized yet - polling only "
                             "(run: python -m msr.twitch_eventsub authorize)")
            return
        self._tok = tok
        if self._thread and self._thread.is_alive():
            return
        self._stop.clear()
        self._thread = threading.Thread(target=self._run, daemon=True, name="twitch-push")
        self._thread.start()

    def _close_all_sockets(self):
        with self._lock:
            sockets = [self._ws, self._pending_ws, self._old_ws]
        for ws in sockets:
            if ws is not None:
                try:
                    ws.close()
                except Exception:
                    pass

    def stop(self):
        self._stop.set()
        self._close_all_sockets()

    def restart(self):
        """Pick up a new token / the push setting without restarting the session."""
        self.stop()
        t = self._thread
        if t is not None and t.is_alive():
            t.join(5)
        self._thread = None
        self._auth_failed = False
        self._session_id = None
        self._reconnect_url = None
        self._old_ws = None
        self._pending_ws = None
        self._ws_thread = None
        self._pending_thread = None
        with self._lock:
            self._subs.clear()
        self._clear_flags()
        self.start()

    def set_channels(self, keys, watch=None):
        new = {k for k in keys if _login(k)}
        with self._lock:
            left = self._wanted - new
            self._wanted = new
            self._watch = ({k for k in (watch or []) if _login(k)} if watch is not None
                           else self._watch) - new
            keep = {_login(k) for k in self._wanted | self._watch}
            gone = [l for l in self._subs if l not in keep]
        for k in left:
            self._set_flag(k, False)
        if self._session_id:
            for login in gone:
                self._unsubscribe(login)
            threading.Thread(target=self._subscribe_all, daemon=True).start()

    def covered(self):
        with self._lock:
            return set(self._subs)

    # -- connection loop --

    def _log_failure(self, what):
        now = self.clock()
        if now - self._last_fail_log >= FAILURE_LOG_EVERY:
            self._last_fail_log = now
            self.logger.warning(f"Twitch push: {what} - polling continues")
        else:
            self.logger.debug(f"Twitch push: {what}")

    def _store(self):
        return te.TokenStore(self.data_dir, self.api)

    def _ensure_token(self):
        tok = self._store().get_fresh()
        if self.clock() - self._last_validate >= VALIDATE_EVERY:
            try:
                self.api.validate(tok)
            except te.TwitchAuthError:
                tok = self._force_refresh(tok)
                self.api.validate(tok)
            self._last_validate = self.clock()
        self._tok = tok
        return tok

    def _force_refresh(self, tok):
        """After a 401: one forced refresh (skipped if someone already rotated it)."""
        tok = self._store().get_fresh(force=True, used=(tok or {}).get("refresh_token"))
        self._tok = tok
        return tok

    def _with_auth_retry(self, tok, call):
        """call(tok); on a 401 refresh once and retry. Returns (result, tok)."""
        try:
            return call(tok), tok
        except te.TwitchAuthError:
            tok = self._force_refresh(tok)
            return call(tok), tok

    def _create_ws(self, url):
        if self._ws_factory is not None:
            return self._ws_factory(
                url, on_message=self._on_message, on_error=self._on_socket_error)
        import websocket
        return websocket.WebSocketApp(
            url, on_message=self._on_message, on_error=self._on_socket_error)

    def _start_watchdog(self, ws):
        watchdog = threading.Thread(target=self._watchdog, args=(ws,),
                                    daemon=True, name="twitch-push-watchdog")
        watchdog.start()

    def _run_handoff(self, old_ws, url):
        """Connect to Twitch's reconnect_url while keeping *old_ws* open until
        the new socket receives session_welcome (EventSub WebSocket spec)."""
        ws_new = None
        try:
            ws_new = self._create_ws(url)
            with self._lock:
                if self._stop.is_set() or self._old_ws is not old_ws:
                    return
                self._pending_ws = ws_new
            # Bound the handoff wait so a silent server cannot leave both sockets stuck.
            def _timeout():
                if self._stop.wait(HANDOFF_TIMEOUT):
                    return
                with self._lock:
                    stuck = self._pending_ws is ws_new
                if stuck:
                    self._log_failure("reconnect handoff timed out")
                    try:
                        ws_new.close()
                    except Exception:
                        pass
            threading.Thread(target=_timeout, daemon=True, name="twitch-push-handoff-timeout").start()
            ws_new.run_forever()
        except Exception as e:
            self._log_failure(f"reconnect handoff failed ({e})")
        finally:
            close_old = None
            with self._lock:
                if self._pending_thread is threading.current_thread():
                    self._pending_thread = None
                if ws_new is None or self._pending_ws is ws_new:
                    # Handoff failed before session_welcome: tear down old_ws so _run()
                    # falls back to a fresh connection and re-subscribes.
                    if self._pending_ws is ws_new:
                        self._pending_ws = None
                    self._reconnect_url = None
                    if self._old_ws is old_ws:
                        close_old = old_ws
                        self._old_ws = None
            if close_old is not None:
                try:
                    close_old.close()
                except Exception:
                    pass

    def _run(self):
        backoff = RECONNECT_BASE
        self._in_run_loop = True
        try:
            while not self._stop.is_set():
                try:
                    self._ensure_token()
                except te.TwitchAuthError as e:
                    self._auth_off(str(e))
                    return
                except Exception as e:
                    self._log_failure(f"token check failed ({e})")
                else:
                    url = self._reconnect_url or self.api.ws_url(te.KEEPALIVE_SECONDS)
                    carried = bool(self._reconnect_url)
                    self._reconnect_url = None
                    if not carried:
                        self._session_id = None
                        with self._lock:
                            self._subs.clear()
                    self._healthy = False
                    had_subs = False
                    try:
                        ws = self._create_ws(url)
                        with self._lock:
                            self._ws = ws
                            self._old_ws = None
                            self._pending_ws = None
                            self._ws_thread = None
                            self._pending_thread = None
                        self._last_msg = self.clock()
                        self._start_watchdog(ws)
                        ws.run_forever()
                        # Follow any server-requested handoff chain until the active
                        # socket actually disconnects or stop is requested.
                        while True:
                            with self._lock:
                                next_thread = self._ws_thread
                                if next_thread is not None:
                                    self._ws_thread = None
                                else:
                                    next_thread = self._pending_thread
                                    self._pending_thread = None
                            if next_thread is None:
                                break
                            next_thread.join()
                    except Exception as e:
                        self._log_failure(f"connection failed ({e})")
                    finally:
                        with self._lock:
                            self._ws = None
                            self._old_ws = None
                            self._pending_ws = None
                            self._ws_thread = None
                            self._pending_thread = None
                            if not self._reconnect_url:
                                had_subs = bool(self._subs)
                        if not self._reconnect_url:
                            if self._healthy and self._dropped_at is None:
                                self._dropped_at = self.clock()
                            self._session_id = None
                            self._clear_flags()
                if self._stop.is_set() or self._auth_failed:
                    break
                if self._reconnect_url:
                    continue
                if self._healthy:
                    backoff = RECONNECT_BASE
                    wait_for = DIRTY_DROP_RECONNECT_DELAY if had_subs else RECONNECT_BASE
                else:
                    wait_for = backoff
                if self._stop.wait(wait_for):
                    break
                backoff = min(backoff * 2, RECONNECT_MAX)
        finally:
            self._in_run_loop = False

    def _on_socket_error(self, ws, e):
        with self._lock:
            is_stale = ws is self._old_ws or (
                self._ws is not None and ws is not self._ws and ws is not self._pending_ws
            )
            is_pending = ws is self._pending_ws
        if is_stale:
            self.logger.debug(f"Twitch push: ignoring error on superseded socket: {e}")
        elif self._healthy and not is_pending:
            self.logger.debug(f"Twitch push: socket error after connect: {e}")
        else:
            self._log_failure(f"socket error: {e}")

    def _watchdog(self, ws):
        """No keepalive/notification for keepalive+10 s means the socket is dead."""
        while not self._stop.wait(2):
            if self._ws is not ws:
                return
            if self.clock() - self._last_msg > self._keepalive + 10:
                self._log_failure("keepalive missed - reconnecting")
                try:
                    ws.close()
                except Exception:
                    pass
                return

    def _on_message(self, ws, raw):
        self._last_msg = self.clock()
        m = self.api.parse_message(raw)
        t = m["type"]
        mid = m.get("message_id")
        if mid:
            if mid in self._seen:
                return
            self._seen = (self._seen + [mid])[-200:]
        if t == "welcome":
            self._keepalive = int(m.get("keepalive") or te.KEEPALIVE_SECONDS)
            old_to_close = None
            promoted_ws = False
            with self._lock:
                carried = self._session_id is not None
                self._session_id = m.get("session_id")
                self._healthy = True
                if self._pending_ws is ws or self._old_ws is not None:
                    old_to_close = self._old_ws
                    self._old_ws = None
                    if self._pending_ws is ws:
                        self._ws = ws
                        self._pending_ws = None
                        if self._pending_thread is not None:
                            self._ws_thread = self._pending_thread
                            self._pending_thread = None
                        promoted_ws = True
                    self._reconnect_url = None
            if promoted_ws:
                self._start_watchdog(ws)
            if old_to_close is not None and old_to_close is not ws:
                try:
                    old_to_close.close()
                except Exception:
                    pass
            if carried:
                self.logger.info("Twitch push: moved to new server, subscriptions kept")
                with self._lock:
                    logins = list(self._subs)
                for login in logins:
                    self._flag_login(login, True)
            else:
                reconnect = self._ever_connected
                self._ever_connected = True
                dropped, self._dropped_at = self._dropped_at, None
                threading.Thread(target=self._subscribe_all, kwargs={
                    "reconnect": reconnect,
                    "gap": (self.clock() - dropped) if (reconnect and dropped) else None},
                    daemon=True, name="twitch-push-subscribe").start()
        elif t == "reconnect":
            url = m.get("reconnect_url")
            safe_url = te.safe_reconnect_url(url)
            if not safe_url:
                if url:
                    self.logger.warning("Twitch push: ignored reconnect URL not on twitch.tv; reconnecting normally")
                self._reconnect_url = None
                try:
                    ws.close()
                except Exception:
                    pass
                return
            # Per Twitch EventSub WebSocket spec, keep the current socket open
            # until the replacement socket connects and receives session_welcome;
            # closing early causes Twitch to reject the handoff with code 4007.
            with self._lock:
                self._reconnect_url = safe_url
                self._old_ws = ws
                should_spawn = (
                    (self._in_run_loop or self._ws_factory is not None)
                    and self._pending_ws is None
                    and self._pending_thread is None
                )
                if should_spawn:
                    t_new = threading.Thread(
                        target=self._run_handoff, args=(ws, safe_url),
                        daemon=True, name="twitch-push-reconnect")
                    self._pending_thread = t_new
                else:
                    t_new = None
            if t_new is not None:
                t_new.start()
        elif t == "notification" and m.get("sub_type") == "stream.online":
            login = m.get("login") or self._login_for_id(m.get("broadcaster_id"))
            if login:
                self._handle_live(login, m)
        elif t == "revocation":
            login = self._login_for_id(m.get("broadcaster_id"))
            with self._lock:
                if login:
                    self._subs.pop(login, None)
            if login:
                self._flag_login(login, False)
            self.logger.info(f"Twitch push: subscription revoked for {login} ({m.get('status')})")
            if m.get("status") == "authorization_revoked":
                self._auth_off("authorization revoked")

    # -- subscriptions --

    def _login_for_id(self, bid):
        for login, i in self._ids.items():
            if i == bid:
                return login
        return None

    def _priority(self):
        with self._lock:
            wanted = sorted(_login(k) for k in self._wanted)
            watch = sorted(_login(k) for k in self._watch)
        return wanted + [l for l in watch if l not in wanted]

    def _subscribe_all(self, reconnect=False, gap=None):
        session = self._session_id
        if not session:
            return
        try:
            tok = self._ensure_token()
            todo = [l for l in self._priority() if l not in self._subs]
            missing = [l for l in todo if l not in self._ids]
            if missing:
                ids, tok = self._with_auth_retry(tok, lambda t: self.api.lookup_user_ids(t, missing))
                self._ids.update(ids)
            limit_hit = False
            for login in todo:
                if self._stop.is_set() or session != self._session_id:
                    return
                if len(self._subs) >= te.MAX_TOTAL_COST:
                    self._log_limit()
                    break
                bid = self._ids.get(login)
                if not bid:
                    continue
                (status, sub_id, _, _), tok = self._with_auth_retry(
                    tok, lambda t, b=bid: self.api.create_subscription(t, session, b))
                if status == "ok":
                    with self._lock:
                        self._subs[login] = sub_id
                    self._flag_login(login, True)
                    (self.logger.debug if reconnect else self.logger.info)(
                        f"Twitch push: listening for {login}")
                elif status == "limit":
                    limit_hit = True
                    if self._subs:
                        self._log_limit()
                    break
            if todo and not self._subs:
                # 0 subscriptions accepted (e.g. HTTP 429 while a dead prior
                # session still holds cost 10/10 for ~10-60s). Mark unhealthy so
                # _run() backs off exponentially instead of resetting to 5s, and
                # close the socket immediately instead of waiting for 4003.
                self._healthy = False
                why = ("subscription quota temporarily full (429) - backing off"
                       if limit_hit else "no subscription accepted")
                self._log_failure(why)
                with self._lock:
                    ws = self._ws if self._session_id == session else None
                if ws is not None:
                    try:
                        ws.close()
                    except Exception:
                        pass
            elif reconnect:
                self._reconnect_summary(gap)
        except te.TwitchAuthError as e:
            self._auth_off(str(e))
        except Exception as e:
            self._log_failure(f"subscribe failed ({e})")

    def _reconnect_summary(self, gap):
        queued = self._catchup.due()
        took = f" in {gap:.0f} s" if gap is not None else ""
        self.logger.info(f"Twitch push: connection dropped, reconnected{took} - re-subscribed "
                         f"{len(self._subs)} channel(s)" + (" (catch-up check queued)" if queued else ""))
        if queued and self.recorder is not None:
            with self._lock:
                wanted = sorted(self._wanted)
            try:
                self.recorder.catch_up_check(wanted, "Twitch push")
            except Exception as e:
                self.logger.debug(f"Twitch push: catch-up check failed: {e}")

    def _unsubscribe(self, login):
        with self._lock:
            sub_id = self._subs.pop(login, None)
        self._flag_login(login, False)
        if sub_id and self._tok:
            try:
                self.api.delete_subscription(self._tok, sub_id)
            except Exception:
                pass

    def _log_limit(self):
        if not self._limit_logged:
            self._limit_logged = True
            self.logger.warning(f"Twitch push: Twitch allows {te.MAX_TOTAL_COST} go-live "
                                "subscriptions per authorization - other Twitch channels "
                                "rely on polling")

    def _auth_off(self, why):
        self._auth_failed = True
        self._stop.set()
        self.logger.warning(f"Twitch push: {why} - turned off, polling continues "
                            "(authorize again to re-enable)")
        self._close_all_sockets()
        self._clear_flags()

    # -- events --

    def _handle_live(self, login, m):
        key = f"twitch:{login}"
        with self._lock:
            recording = key in self._wanted
        if self.presence is not None:
            try:
                self.presence.update(key, True, None, m.get("started_at"), source="push")
            except Exception:
                pass
        if not recording:
            self.logger.info(f"Twitch push: {login} went LIVE (presence only)")
            return
        self.logger.info(f"Twitch push: {login} went LIVE - waking worker")
        if self.recorder is not None:
            try:
                self.recorder.check_now(key, from_push=True)
            except TypeError:
                self.recorder.check_now(key)

    # -- worker status flag --

    def _flag_login(self, login, value):
        key = f"twitch:{login}"
        with self._lock:
            if value and key not in self._wanted:
                return
        self._set_flag(key, value)

    def _set_flag(self, key, value):
        if self.recorder is None:
            return
        try:
            self.recorder.runtime[f"twitch_push:{key}"] = bool(value)
        except Exception:
            pass

    def _clear_flags(self):
        with self._lock:
            keys = list(self._wanted)
        for k in keys:
            self._set_flag(k, False)
