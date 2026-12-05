"""Fix 92 (the owner, 2026-12-05): SSID refresh via the authenticated
digest endpoint.

Fix 91 proved the SSID value never refreshes on its own inside a
live session (no browser-side renewal, no refresh API in the
library). Fix 92 is the DIFFERENT approach the owner asked for:
build it so Quotex understands the bot wants to log in, and gives
it the SSID — re-issue the SAME call the login flow itself makes
right after sign-in (success_login -> Login.get_profile): one
authenticated GET to /api/v1/cabinets/digest with the session
cookies, whose response carries data.token. No sign-in page, no
credentials POST, no authenticate(), no reconnect() — the live
session just asks for its token again. The GET goes through the
proxy (the Login Browser is built with api.proxies), the same way
the WS upgrade and the HTTP tail-fill already work from Render.

SharedQuotexSession.refresh_ssid():
(a) digest returns a NEW token -> session SSID + DB store updated;
(b) digest returns the SAME token -> DB unchanged, no crash;
(c) digest errors / returns no token -> DB unchanged, no crash,
    and the login path (authenticate/reconnect) was NEVER invoked;
(d) the poll loop never refreshes while the WS is down;
(e) the poll loop refreshes once on the first poll, then not again
    until 30 minutes pass (one GET per interval, no retry storm).

Whether Quotex actually issues a NEW token on re-call is UNVERIFIED
against the real server — these tests are mock-based. Live
verification needs a running Worker with a live session: watch the
DB quotex_ssid token (and the "Fix 92" log lines) after deploy.

Run: .venv-test/bin/python tests/test_fix_92.py
"""
from __future__ import annotations

import asyncio
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
sys.path.insert(0, str(Path(__file__).resolve().parent))

from tests.test_live_stream import (  # noqa: E402
    _CountingSleep,
    _StopLoop,
    _tmp_db,
    FakeSession,
)

from bot import collector, live_stream  # noqa: E402


class _FakeDigestResponse:
    """Stand-in for the curl_cffi response get_profile() sees."""

    is_success = True
    status_code = 200


class _FakeLogin:
    """Fake Login Browser: get_profile() scripts the digest outcome.

    outcome "new": the digest carries a fresh token (session_data
    token is replaced, exactly like the real Login.get_profile).
    outcome "same": the digest carries the current token (no change).
    outcome "none": the digest carries no token (no change — the
    real get_profile only writes when the token is truthy).
    outcome "error": the digest GET raises (network failure).
    """

    def __init__(self, api, outcome):
        self.api = api
        self.outcome = outcome
        self.calls = 0
        self.closed = 0

    async def get_profile(self):
        self.calls += 1
        if self.outcome == "error":
            raise RuntimeError("digest boom")
        if self.outcome == "new":
            self.api.session_data["token"] = "FRESH-TOKEN-92"
        return _FakeDigestResponse()

    async def close(self):
        self.closed += 1


class _FakeApi:
    """Fake QuotexAPI: session_data shared with the client (like
    production, where connect() binds api.session_data to the
    client's dict), a proxied Login, and flags proving the login
    path was never invoked."""

    def __init__(self, token, outcome):
        self.session_data = {"token": token, "cookies": "c",
                             "user_agent": "ua"}
        self._login = _FakeLogin(self, outcome)
        self.authenticate_calls = 0
        self.reconnect_calls = 0

    @property
    def login(self):
        return self._login

    async def authenticate(self):
        self.authenticate_calls += 1
        return False, "must not be called"

    async def reconnect(self):
        self.reconnect_calls += 1


class _FakeClient:
    """Fake Quotex client: api + session_data (same dict)."""

    def __init__(self, api):
        self.api = api
        self.session_data = api.session_data


class _RecordingSsidStore:
    """Fake SSID store: records saves, keeps the saved token."""

    def __init__(self, token):
        self.saved = {"token": token, "cookies": "c", "user_agent": "ua"}
        self.saves = 0
        self.clears = 0

    def load(self):
        return dict(self.saved)

    def save(self, data):
        self.saves += 1
        self.saved = dict(data)

    def clear(self):
        self.clears += 1
        self.saved = {}


def _make_session(token="OLD-TOKEN-92", outcome="new"):
    """A SharedQuotexSession wired to fake client/api/login/store."""
    api = _FakeApi(token, outcome)
    client = _FakeClient(api)
    store = _RecordingSsidStore(token)
    session = collector.SharedQuotexSession(
        ssid_store=store, client_factory=lambda *a, **k: client)
    session.client = client
    session.connected = True
    return session, api, client, store


def test_fix92_new_token_saved():
    """a) Digest returns a NEW token -> refresh_ssid() True, the
    session SSID + DB store are updated, the Login Browser is
    closed, and authenticate()/reconnect() were never called."""
    session, api, client, store = _make_session(outcome="new")
    result = asyncio.run(session.refresh_ssid())
    assert result is True, result
    assert client.session_data["token"] == "FRESH-TOKEN-92", client.session_data
    assert store.saves == 1, store.saves
    assert store.saved["token"] == "FRESH-TOKEN-92", store.saved
    assert store.clears == 0, store.clears
    assert api._login.calls == 1, api._login.calls
    assert api._login.closed == 1, api._login.closed
    assert api.authenticate_calls == 0, api.authenticate_calls
    assert api.reconnect_calls == 0, api.reconnect_calls
    print("PASS Fix 92a) digest returns a NEW token -> session SSID + "
          "DB updated, login path never invoked")


def test_fix92_same_token_kept():
    """b) Digest returns the SAME token -> refresh_ssid() False, the
    DB store is untouched (no overwrite with the same value), and
    the login path was never invoked."""
    session, api, client, store = _make_session(outcome="same")
    result = asyncio.run(session.refresh_ssid())
    assert result is False, result
    assert client.session_data["token"] == "OLD-TOKEN-92", client.session_data
    assert store.saves == 0, store.saves
    assert store.saved["token"] == "OLD-TOKEN-92", store.saved
    assert api._login.calls == 1, api._login.calls
    assert api.authenticate_calls == 0, api.authenticate_calls
    assert api.reconnect_calls == 0, api.reconnect_calls
    print("PASS Fix 92b) digest returns the SAME token -> DB unchanged, "
          "no login attempt")


def test_fix92_digest_error_no_crash_no_login():
    """c) Digest GET raises (and, separately, carries no token) ->
    refresh_ssid() False, DB unchanged, no crash, and the login
    path was NEVER invoked."""
    session, api, client, store = _make_session(outcome="error")
    result = asyncio.run(session.refresh_ssid())
    assert result is False, result
    assert client.session_data["token"] == "OLD-TOKEN-92", client.session_data
    assert store.saves == 0, store.saves
    assert api._login.calls == 1, api._login.calls
    assert api.authenticate_calls == 0, api.authenticate_calls
    assert api.reconnect_calls == 0, api.reconnect_calls
    session2, api2, client2, store2 = _make_session(outcome="none")
    result2 = asyncio.run(session2.refresh_ssid())
    assert result2 is False, result2
    assert store2.saves == 0, store2.saves
    assert api2.authenticate_calls == 0, api2.authenticate_calls
    assert api2.reconnect_calls == 0, api2.reconnect_calls
    print("PASS Fix 92c) digest error / no token -> DB unchanged, no "
          "crash, login path never invoked")


class _RefreshSession(FakeSession):
    """FakeSession with a recording refresh_ssid()."""

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.refresh_calls = 0

    async def refresh_ssid(self):
        self.refresh_calls += 1
        return False


def _run_poll_loop(db, session, max_polls):
    """Run _poll_loop until the fake sleep stops it."""
    try:
        asyncio.run(live_stream._poll_loop(
            db, session, _CountingSleep(max_polls),
            assets=["BTCUSD_otc"]))
    except _StopLoop:
        pass


def test_fix92_poll_loop_skips_when_disconnected():
    """d) The poll loop never refreshes while the WS is down:
    is_connected() False on the first poll -> the loop returns at
    once and refresh_ssid() is never called."""
    db, tmp = _tmp_db()
    session = _RefreshSession(connected_polls=0)
    _run_poll_loop(db, session, 5)
    assert session.refresh_calls == 0, session.refresh_calls
    print("PASS Fix 92d) poll loop skips SSID refresh while the WS "
          "is disconnected")


def test_fix92_poll_loop_refreshes_once_per_interval():
    """e) The poll loop refreshes once on the first poll, then not
    again until 30 minutes pass — one digest GET per interval, no
    retry storm (real time barely advances across the fake polls)."""
    db, tmp = _tmp_db()
    session = _RefreshSession(connected_polls=None)
    _run_poll_loop(db, session, 30)
    assert session.refresh_calls == 1, session.refresh_calls
    print("PASS Fix 92e) poll loop refreshes once on the first poll, "
          "then not again within 30 minutes")


def main():
    tests = [
        ("(a) new token -> session + DB updated, no login",
         test_fix92_new_token_saved),
        ("(b) same token -> DB unchanged, no login",
         test_fix92_same_token_kept),
        ("(c) digest error / no token -> no crash, no login",
         test_fix92_digest_error_no_crash_no_login),
        ("(d) poll loop skips refresh while disconnected",
         test_fix92_poll_loop_skips_when_disconnected),
        ("(e) poll loop refreshes once per 30-min interval",
         test_fix92_poll_loop_refreshes_once_per_interval),
    ]
    failed = 0
    for name, fn in tests:
        print(f"Fix 92 {name} ...")
        try:
            fn()
        except AssertionError as exc:
            failed += 1
            print(f"  FAIL: {exc}")
    print(f"\nFix 92: {len(tests) - failed}/{len(tests)} passed")
    return 1 if failed else 0


if __name__ == "__main__":
    raise SystemExit(main())
