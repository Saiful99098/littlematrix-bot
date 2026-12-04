"""Fix 85 — persist + reuse the Quotex SSID (session token) so the
bot stops doing a full HTTP login ~50-60 times a day (the owner,
2026-12-04).

Run: python tests/test_fix_85.py

Why: every connect() built a fresh Quotex client and did a full HTTP
login, because the SSID token was never persisted — get_profile()
set session_data["token"] in memory only, and get_settings()'s
update_session() ran BEFORE the token existed (and only when the
window.settings regex matched, which the live site no longer
exposes). The 403 hits the login's access-page GET, so ~50-60 full
logins/day is ~50-60 chances a day to get throttled. The live test
on the owner's PC (2026-12-04) proved a saved SSID authorizes a
fresh WS open with no HTTP login (ACCEPTED at 4.8 min, 6.6 min,
1.3h). This fix:

- Lever 1: success_login() persists the session (token + cookies +
  user_agent) to session.json AFTER get_profile() sets the token.
- Lever 4: the SSID is also saved in the DB (collector_state key
  "quotex_ssid") so it survives deploys; the DB is read first,
  session.json is the fallback.
- The CHECKER lives in SharedQuotexSession.connect() — the single
  choke point every job goes through: load the saved SSID, try a
  WS-only open; if the WS rejects the SSID (auth_status FAILED),
  persist the wipe (DB + file) and do exactly ONE full login for a
  fresh SSID; if that login fails with 403/429, record the Fix 84
  throttle and propagate — no retry loop. While the throttle is
  active, a dead-SSID re-login defers (QuotexLoginThrottled).
- The stream's poll loop returns at once when auth_status is
  FAILED, instead of waiting for the 3-min stale window.

Tests (mock-based — NO real login, NO real credentials, NO bot run):
a) success_login() persists the token to session.json after
   get_profile() sets it.
b) connect() with a saved token opens the WS with it — no HTTP
   login (the token is unchanged by the connect).
c) THE DEAD-SSID LOOP: a WS rejection wipes the token AND persists
   the wipe (DB + file cleared), exactly one full login follows,
   and the next connect() reuses the fresh SSID — the dead SSID is
   never retried.
d) DB persist/load with the real store: SSID saved to the DB, loaded
   when the file is absent (deploy survival); DB preferred over the
   file when both exist; clear() wipes both.
e) Throttle harmony: a dead-SSID re-login defers (no login
   attempted) while Fix 84's throttle is active — Fix 87: the
   top-of-connect() check fires before any client is built, so
   the dead SSID is not wiped until the throttle clears; once it
   clears, the saved SSID is tried, rejected, wiped, and exactly
   one full login happens; a throttled connect flows through the
   collector loop as a DEFER (no 180s retry — the retry would only
   defer again — and no 10-min 429 rest).
f) The checker: a failed full login (403) records the throttle and
   does not loop (exactly two connect attempts total).
g) Poll-loop auth_status FAILED triggers an immediate reconnect
   (first poll), while a session without auth_failed runs on.
"""
from __future__ import annotations

import asyncio
import sys
import tempfile
from pathlib import Path
from types import SimpleNamespace

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
sys.path.insert(0, str(Path(__file__).resolve().parent))

from tests.test_live_stream import (  # noqa: E402
    _CountingSleep,
    _StopLoop,
    _tmp_db,
    FakeSession,
)

from bot import collector, config, live_stream  # noqa: E402
from bot.quotex_client import (  # noqa: E402
    QuotexLoginThrottled,
    QuotexRateLimited,
)
from pyquotex.global_value import AuthStatus  # noqa: E402
import pyquotex.config as pq_config  # noqa: E402


class _FakeQuotexClient:
    """Scripted Quotex client for the checker. `results` is one
    (ok, message, auth_status, new_token) tuple per connect() call:
    `auth_status` is the WS auth state the connect ends in, and
    `new_token` is the SSID a successful full login produces
    (None = the token is left as injected)."""

    def __init__(self, results):
        self.session_data = {"token": None, "cookies": None,
                             "user_agent": "UA"}
        # Shared by reference (NOT copied): the factory hands the
        # same script list to every client, so the re-login client
        # takes the next scripted result instead of replaying the
        # dead-SSID client's failure.
        self.results = results
        self.connects = 0
        self.closed = 0
        self.api = SimpleNamespace(state=SimpleNamespace(
            auth_status=AuthStatus.NOT_AUTHENTICATED,
            websocket_error_reason=None))

    async def connect(self):
        self.connects += 1
        # The script is shared across clients: each connect() takes
        # the NEXT scripted result, so a re-login client does not
        # replay the dead-SSID client's failure. Unscripted extra
        # connects succeed (a fresh WS open).
        if self.results:
            ok, message, auth, new_token = self.results.pop(0)
        else:
            ok, message, auth = True, "ok", AuthStatus.AUTHENTICATED
            new_token = None
        self.api.state.auth_status = auth
        if new_token is not None:
            self.session_data["token"] = new_token
        return ok, message

    async def close(self):
        self.closed += 1


class _FakeSsidStore:
    """In-memory DB + file stores for the checker."""

    def __init__(self, db=None, file=None):
        self.db = dict(db) if db else None
        self.file = dict(file) if file else None
        self.saves = []
        self.clears = 0

    def load(self):
        if self.db and self.db.get("token"):
            return dict(self.db)
        if self.file and self.file.get("token"):
            return dict(self.file)
        return None

    def save(self, data):
        payload = {"token": data.get("token"),
                   "cookies": data.get("cookies"),
                   "user_agent": data.get("user_agent")}
        self.db = dict(payload)
        self.file = dict(payload)
        self.saves.append(payload)

    def clear(self):
        self.db = None
        self.file = {"token": None, "cookies": None, "user_agent": None}
        self.clears += 1


def _checker_session(store, results):
    """A SharedQuotexSession wired to scripted clients; returns
    (session, clients) so the test can count connect() calls."""
    clients = []

    def factory(**kwargs):
        client = _FakeQuotexClient(results)
        clients.append(client)
        return client

    session = collector.SharedQuotexSession(
        ssid_store=store, client_factory=factory)
    return session, clients


def test_login_persists_ssid_after_get_profile():
    """a) success_login() writes the token to session.json once
    get_profile() has set it — the persist that get_settings()
    used to (not) do before the token existed."""
    from pyquotex.network.login import Login

    tmp = tempfile.TemporaryDirectory()
    old_base = pq_config.base_dir
    pq_config.base_dir = Path(tmp.name)
    try:
        api = SimpleNamespace(
            https_url="https://qxbroker.com", lang="en",
            username="fix85-test@example.com",
            session_data={"token": None, "cookies": None,
                          "user_agent": "UA"})
        login = Login(api)

        async def fake_get_settings():
            api.session_data["cookies"] = "c=1"
            return login.response, {}

        async def fake_get_profile():
            # Models get_profile() (login.py:155): the digest API
            # hands back the WS session token.
            api.session_data["token"] = "SSID-TOKEN-40-CHARS"
            return login.response

        login.get_settings = fake_get_settings
        login.get_profile = fake_get_profile
        login.response = SimpleNamespace(url="https://qxbroker.com/en/trade")
        ok, msg = asyncio.run(login.success_login())
        assert ok, msg
        from pyquotex.config import load_session
        saved = load_session(api.username)
        assert saved.get("token") == "SSID-TOKEN-40-CHARS", saved
        print("PASS a) login persists the SSID to session.json "
              "after get_profile()")
    finally:
        pq_config.base_dir = old_base


def test_connect_reuses_saved_ssid():
    """b) connect() with a saved token opens the WS with it — the
    token is unchanged by the connect (a full login would have
    replaced it), and the SSID is saved again afterwards."""
    collector.clear_login_throttle()
    store = _FakeSsidStore(
        db={"token": "SAVED-SSID", "cookies": "c=1", "user_agent": "UA"})
    session, clients = _checker_session(
        store, [(True, "ok", AuthStatus.AUTHENTICATED, None)])
    assert asyncio.run(session.connect()) is True
    assert len(clients) == 1 and clients[0].connects == 1, clients
    assert clients[0].session_data["token"] == "SAVED-SSID", \
        clients[0].session_data
    assert store.saves and store.saves[-1]["token"] == "SAVED-SSID", \
        store.saves
    print("PASS b) connect() reuses the saved SSID — no HTTP login")


def test_dead_ssid_loop_terminates_with_one_full_login():
    """c) THE DEAD-SSID LOOP: the WS rejects the saved SSID, the
    wipe is persisted (DB + file), exactly one full login follows,
    and the next connect() reuses the fresh SSID — the dead SSID
    is never retried."""
    collector.clear_login_throttle()
    store = _FakeSsidStore(
        db={"token": "DEAD-SSID", "cookies": "c=1", "user_agent": "UA"},
        file={"token": "DEAD-SSID", "cookies": "c=1", "user_agent": "UA"})
    session, clients = _checker_session(store, [
        (False, "Websocket connection rejected.", AuthStatus.FAILED, None),
        (True, "ok", AuthStatus.AUTHENTICATED, "FRESH-SSID"),
    ])
    assert asyncio.run(session.connect()) is True
    assert len(clients) == 2, \
        f"expected exactly one full login after the dead SSID, got {len(clients)}"
    assert clients[0].connects == 1 and clients[1].connects == 1
    assert store.clears == 1, "the wipe must be persisted"
    assert store.db and store.db["token"] == "FRESH-SSID", store.db
    assert store.file and store.file["token"] == "FRESH-SSID", store.file
    # The next connect() reuses the fresh SSID — never DEAD-SSID.
    session2, clients2 = _checker_session(
        store, [(True, "ok", AuthStatus.AUTHENTICATED, None)])
    assert asyncio.run(session2.connect()) is True
    assert clients2[0].session_data["token"] == "FRESH-SSID", \
        clients2[0].session_data
    assert clients2[0].connects == 1
    print("PASS c) dead SSID: wipe persisted, exactly one full login, "
          "fresh SSID reused afterwards")


def test_db_ssid_store_survives_missing_file():
    """d) The real store: SSID saved to the DB, loaded when the
    file is absent (deploy survival); DB preferred over the file
    when both exist; clear() wipes both."""
    db, tmpdb = _tmp_db()
    tmpdir = tempfile.TemporaryDirectory()
    old_base = pq_config.base_dir
    pq_config.base_dir = Path(tmpdir.name)
    try:
        from pyquotex.config import load_session, update_session
        store = collector._DbSsidStore(db=db)
        store.save({"token": "DB-SSID", "cookies": "c=9",
                    "user_agent": "UA9"})
        assert (Path(tmpdir.name) / "session.json").exists()
        # A deploy wipes the file: the DB still has the SSID.
        (Path(tmpdir.name) / "session.json").unlink()
        assert store.load()["token"] == "DB-SSID", store.load()
        # The file returns with a DIFFERENT token: the DB still wins.
        update_session(config.QUOTEX_EMAIL,
                       {"token": "FILE-SSID", "cookies": None,
                        "user_agent": "UA"})
        assert store.load()["token"] == "DB-SSID", store.load()
        # The DB key cleared: the file is the fallback.
        db.set_state(collector._SSID_STATE_KEY, "")
        assert store.load()["token"] == "FILE-SSID", store.load()
        # clear() wipes both stores.
        store.clear()
        assert store.load() is None, store.load()
        assert load_session(config.QUOTEX_EMAIL).get("token") is None
        print("PASS d) DB SSID survives a missing file, DB preferred "
              "over file, clear() wipes both")
    finally:
        pq_config.base_dir = old_base


def test_dead_ssid_relogin_defers_while_throttled():
    """e) While Fix 84's throttle is active, a dead-SSID re-login
    defers — Fix 87: connect() raises QuotexLoginThrottled at the
    top, before any client is built or any WS attempt is made, so
    the dead SSID is NOT wiped yet. Once the throttle clears, the
    next connect() tries the saved SSID, the WS rejects it, the
    wipe is persisted, and exactly one full login happens."""
    collector.clear_login_throttle()
    try:
        collector.note_login_throttle(600)
        store = _FakeSsidStore(
            db={"token": "DEAD-SSID", "cookies": "c=1", "user_agent": "UA"})
        session, clients = _checker_session(store, [
            (False, "Websocket connection rejected.", AuthStatus.FAILED, None),
            (True, "ok", AuthStatus.AUTHENTICATED, "FRESH-SSID"),
        ])
        try:
            asyncio.run(session.connect())
            raise AssertionError("connect() must defer while throttled")
        except QuotexLoginThrottled:
            pass
        assert len(clients) == 0, \
            f"no client may be built while throttled, got {len(clients)}"
        assert store.clears == 0, \
            "the dead SSID is not wiped until the throttle clears"
        assert store.db and store.db["token"] == "DEAD-SSID", store.db
        # Throttle cleared: the saved SSID is tried, rejected,
        # wiped, and exactly one full login happens.
        collector.clear_login_throttle()
        assert asyncio.run(session.connect()) is True
        assert len(clients) == 2, \
            f"expected the dead-SSID attempt + one full login, got {len(clients)}"
        assert clients[0].connects == 1 and clients[1].connects == 1
        assert store.clears == 1, "the dead SSID was still wiped"
        assert store.db and store.db["token"] == "FRESH-SSID", store.db
        print("PASS e) dead-SSID re-login defers while throttled "
              "(no client, no wipe yet), exactly one full login "
              "after it clears")
    finally:
        collector.clear_login_throttle()


class _ThrottledSession:
    """A session whose connect() always defers (Fix 85)."""

    def __init__(self):
        self.connects = 0

    async def connect(self):
        self.connects += 1
        raise QuotexLoginThrottled("login throttled — retry later")

    async def close(self):
        pass


class _RecordingSleep:
    """Fake sleep that records the requested durations and raises
    _StopLoop after max_calls."""

    def __init__(self, max_calls):
        self.sleeps = []
        self.max_calls = max_calls

    async def __call__(self, seconds):
        self.sleeps.append(seconds)
        if len(self.sleeps) > self.max_calls:
            raise _StopLoop


def test_throttled_connect_defers_in_collector_loop():
    """e2) A throttled connect flows through the collector loop as
    a DEFER (Fix 87 — the old 180s-retry behaviour is GONE by
    design): _one_run returns "throttled", the loop does NOT retry
    after 180s (the retry would only defer again — no HTTP
    request), NOT a 10-min 429 rest, and NOT a crash. The next
    30-min cycle tries again once the throttle clears."""
    db, tmpdb = _tmp_db()
    session = _ThrottledSession()
    sleep = _RecordingSleep(max_calls=4)
    try:
        asyncio.run(collector.collector_loop(
            db=db, session_factory=lambda: session, sleep=sleep))
    except _StopLoop:
        pass
    assert session.connects >= 2, session.connects
    assert 180 not in sleep.sleeps, \
        f"a throttled login must not take the 180s retry: {sleep.sleeps}"
    assert 600 not in sleep.sleeps, \
        f"a throttled login must not take the 10-min 429 rest: {sleep.sleeps}"
    assert all(s == config.COLLECTOR_INTERVAL_SECONDS
               for s in sleep.sleeps), \
        f"only the 30-min cycle sleeps expected: {sleep.sleeps}"
    assert not isinstance(QuotexLoginThrottled("x"), QuotexRateLimited), \
        "QuotexLoginThrottled must not be caught as a 429"
    print("PASS e2) throttled connect defers in the collector loop "
          "(no 180s retry, no 429 rest, no crash)")


def test_failed_full_login_records_throttle_and_does_not_loop():
    """f) The checker: valid SSID -> WS-only open (see b); invalid
    SSID -> exactly one full login (see c); a failed full login
    (403) records the throttle and does not loop — exactly two
    connect attempts total, nothing saved."""
    collector.clear_login_throttle()
    try:
        store = _FakeSsidStore(
            db={"token": "DEAD-SSID", "cookies": "c=1", "user_agent": "UA"},
            file={"token": "DEAD-SSID", "cookies": "c=1",
                  "user_agent": "UA"})
        session, clients = _checker_session(store, [
            (False, "Websocket connection rejected.", AuthStatus.FAILED, None),
            (False, "Error on access page: 403",
             AuthStatus.NOT_AUTHENTICATED, None),
        ])
        try:
            asyncio.run(session.connect())
            raise AssertionError("connect() must raise on a failed login")
        except RuntimeError as exc:
            assert "403" in str(exc), exc
        assert len(clients) == 2, \
            f"expected exactly two connect attempts, got {len(clients)}"
        assert clients[0].connects == 1 and clients[1].connects == 1
        assert collector.login_throttle_active(), \
            "the 403 must record the Fix 84 throttle"
        assert store.db is None and store.file["token"] is None, \
            "no SSID may be saved after a failed login"
        print("PASS f) failed full login (403) records the throttle "
              "and does not loop")
    finally:
        collector.clear_login_throttle()


def test_poll_loop_returns_at_once_on_auth_failed():
    """g) The poll loop returns on the FIRST poll when the session's
    SSID was rejected (auth_status FAILED) — it does not wait for
    the 3-min stale window. A session without auth_failed() runs
    on as before."""
    db, tmpdb = _tmp_db()

    class _AuthFailedSession(FakeSession):
        def auth_failed(self):
            return True

    session = _AuthFailedSession(event_from_poll=999, tail_candles=[])
    sleep = _CountingSleep(max_calls=50)
    asyncio.run(live_stream._poll_loop(db, session, sleep, assets=[]))
    assert sleep.calls == 1, \
        f"poll loop ran {sleep.calls} polls before returning"
    # Control: a session without auth_failed() does NOT return early.
    plain = FakeSession(event_from_poll=999, tail_candles=[])
    sleep2 = _CountingSleep(max_calls=3)
    try:
        asyncio.run(live_stream._poll_loop(db, plain, sleep2, assets=[]))
        raise AssertionError("plain session must run until _StopLoop")
    except _StopLoop:
        pass
    assert sleep2.calls == 4, sleep2.calls
    print("PASS g) poll loop returns at once on auth_status FAILED")


if __name__ == "__main__":
    test_login_persists_ssid_after_get_profile()
    test_connect_reuses_saved_ssid()
    test_dead_ssid_loop_terminates_with_one_full_login()
    test_db_ssid_store_survives_missing_file()
    test_dead_ssid_relogin_defers_while_throttled()
    test_throttled_connect_defers_in_collector_loop()
    test_failed_full_login_records_throttle_and_does_not_loop()
    test_poll_loop_returns_at_once_on_auth_failed()
    print("FIX 85 OK — 8/8")
