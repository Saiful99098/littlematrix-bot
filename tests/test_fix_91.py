"""Fix 91 — INVESTIGATION ONLY: self-renewing SSID. VERDICT: NOT
BUILDABLE (the owner, 2026-12-05).

The idea was: while the WS is connected, the collector reads the
CURRENT SSID from its authenticated session every 30 min and
saves it to collector_state key quotex_ssid, so the DB always
holds a fresh SSID and a Worker restart never needs a manual
inject again.

The investigation found NO refresh mechanism in the vendored
pyquotex library — so there is nothing to read that is newer
than the injected SSID. Building a periodic task that re-saves
the same token would be a FAKE renewal (false confidence), so
Fix 91 was NOT built. This file locks the finding in as tests:
if a future library change introduces a real refresh path,
these tests fail loudly and Fix 91 should be revisited.

Code evidence (all in this tree):
(1) The SSID token is fetched exactly ONCE per login:
    Login.get_profile() (pyquotex/network/login.py) GETs
    /api/v1/cabinets/digest and stores data.token — and it is
    called ONLY from success_login(), i.e. only during a full
    HTTP login.
(2) Settings.get_settings() (pyquotex/network/settings.py) also
    GETs the digest endpoint but only returns the JSON — it never
    reads data.token and never writes session_data.
(3) No WS message updates the SSID: QuotexAPI._on_message
    (pyquotex/api.py) sets auth_status on authorization/reject
    and s_authorization, but never assigns state.SSID. The only
    state.SSID assignment in the whole library is in
    authenticate(), at login.
(4) There is no refresh/renew/rotate API anywhere in the
    library. The only "re-authenticate" path,
    AccountMixin.reconnect(), is just api.authenticate() — a FULL
    HTTP login, which is exactly what Quotex 403-blocks from
    Render via proxy.
(5) Behavioural: a session that connects twice with a fake
    client keeps the IDENTICAL token — re-reading the session
    never yields a new value.

Run: .venv-test/bin/python tests/test_fix_91.py
"""
from __future__ import annotations

import asyncio
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
sys.path.insert(0, str(Path(__file__).resolve().parent))

from bot import collector  # noqa: E402

ROOT = Path(__file__).resolve().parent.parent


def _read(rel):
    return (ROOT / rel).read_text(encoding="utf-8")


def test_fix91_token_fetched_only_at_login():
    """(1) Login.get_profile() (the digest call that sets the
    token) is invoked exactly once in the whole login module —
    from success_login() only. No other code path fetches a token."""
    src = _read("pyquotex/network/login.py")
    assert src.count("await self.get_profile()") == 1, \
        src.count("await self.get_profile()")
    assert src.index("async def success_login") < \
        src.index("await self.get_profile()")
    # Count code lines only (two more mentions live in comments).
    code = "\n".join(ln for ln in src.splitlines()
                     if not ln.strip().startswith("#"))
    assert code.count("get_profile()") == 1, code.count("get_profile()")
    print("PASS Fix 91(1) token fetched only at login "
          "(get_profile called once, from success_login)")


def test_fix91_digest_settings_never_writes_token():
    """(2) Settings.get_settings() GETs the same digest endpoint
    but never touches the token: no 'token' string and no
    session_data[...] write in the whole file."""
    src = _read("pyquotex/network/settings.py")
    assert "token" not in src, "settings.py mentions a token"
    assert "session_data[" not in src, "settings.py writes session_data"
    print("PASS Fix 91(2) Settings.get_settings never reads/writes "
          "the token")


def test_fix91_ws_messages_never_update_ssid():
    """(3) _on_message never assigns state.SSID, and the only
    state.SSID assignment in api.py is inside authenticate()
    (login time). A live WS never delivers a new SSID."""
    src = _read("pyquotex/api.py")
    assert src.count("state.SSID =") == 1, src.count("state.SSID =")
    assert src.index("async def authenticate") < \
        src.index("state.SSID =")
    start = src.index("async def _on_message")
    end = src.index("\n    def _on_error", start)
    assert "SSID" not in src[start:end], "SSID in _on_message"
    print("PASS Fix 91(3) WS messages never update the SSID; the "
          "only assignment is in authenticate() at login")


def test_fix91_no_refresh_api_exists():
    """(4) No refresh/renew/rotate API exists on Quotex or
    QuotexAPI, and the only re-auth path (AccountMixin.reconnect)
    is a full HTTP login via authenticate()."""
    from pyquotex.api import QuotexAPI
    from pyquotex.stable_api import Quotex

    for name in ("refresh_ssid", "renew_session", "rotate_token",
                 "refresh_token", "renew_ssid"):
        assert not hasattr(Quotex, name), f"Quotex.{name} exists"
        assert not hasattr(QuotexAPI, name), f"QuotexAPI.{name} exists"
    src = _read("pyquotex/_api/account.py")
    assert "await self.api.authenticate()" in src
    print("PASS Fix 91(4) no refresh/renew API exists; reconnect() "
          "is just a full HTTP login")


class _FixedTokenClient:
    """Fake pyquotex client whose session token never changes —
    like the real lib: connect() with an injected SSID keeps that
    SSID; nothing refreshes it."""

    def __init__(self, *args, **kwargs):
        self.session_data = {"token": None, "cookies": None,
                             "user_agent": None}
        self.api = None

    async def connect(self):
        return True, "ok"

    async def check_connect(self):
        return True

    async def close(self):
        return None


class _RecordingSsidStore:
    def __init__(self):
        self.saved = {"token": "FAKE-TOKEN-1",
                      "cookies": "c", "user_agent": "ua"}

    def load(self):
        return dict(self.saved)

    def save(self, data):
        self.saved = dict(data)

    def clear(self):
        self.saved = {}


def test_fix91_reread_yields_same_token():
    """(5) Behavioural: a session that connects, drops its client
    (as a reconnect would) and connects again holds the IDENTICAL
    token both times — re-reading the session never yields a new
    value, so there is nothing for a self-renewal task to save."""
    collector.clear_login_throttle()
    store = _RecordingSsidStore()
    session = collector.SharedQuotexSession(
        ssid_store=store, client_factory=_FixedTokenClient)
    assert asyncio.run(session.connect()) is True
    assert store.saved.get("token") == "FAKE-TOKEN-1", store.saved
    session.connected = False
    session.client = None
    assert asyncio.run(session.connect()) is True
    assert store.saved.get("token") == "FAKE-TOKEN-1", store.saved
    print("PASS Fix 91(5) two connects hold the identical token — "
          "re-reading the session yields nothing new")


def main():
    tests = [
        ("(1) token fetched only at login",
         test_fix91_token_fetched_only_at_login),
        ("(2) digest settings never writes the token",
         test_fix91_digest_settings_never_writes_token),
        ("(3) WS messages never update the SSID",
         test_fix91_ws_messages_never_update_ssid),
        ("(4) no refresh/renew API exists",
         test_fix91_no_refresh_api_exists),
        ("(5) re-read yields the same token",
         test_fix91_reread_yields_same_token),
    ]
    failed = 0
    for name, fn in tests:
        print(f"Fix 91 {name} ...")
        try:
            fn()
        except AssertionError as exc:
            failed += 1
            print(f"  FAIL: {exc}")
    print(f"\nFix 91: {len(tests) - failed}/{len(tests)} passed")
    return 1 if failed else 0


if __name__ == "__main__":
    raise SystemExit(main())
