"""Fix 86 — the WebSocket must go through the proxy on the
SSID-reuse path too (the owner, 2026-12-04).

Run: python tests/test_fix_86.py

Why: on the SSID-reuse path authenticate() is skipped
(AccountMixin.connect), so api.browser stays the default
Browser() built in QuotexAPI.__init__ — with NO proxies.
_connect_once (pyquotex/ws/client.py) reuses
self.api.browser._client, so the WS upgrade went DIRECT from
Render's datacenter IP. After a full HTTP login authenticate()
replaces self.browser with the proxied Login Browser, so the
full-login path was fine — only the reuse path was direct. That
is not the cause of the current 403s (no SSID has ever been
saved to the DB, so the reuse path never ran live) — but the
first successful login after the throttle clears saves an SSID,
and the very next connect would have opened its WebSocket
direct and failed again (WS 403/429, or authorization/reject
if the SSID is IP-tied).

Fix: QuotexAPI.__init__ constructs its default Browser with
proxies=self.proxies, so _connect_once reuses a proxied session
in BOTH paths. This also covers api.browser HTTP calls
(send_http_request_v1/v2 — GetHistory/Logout) on the reuse
path.

Tests (mock-based — NO real login, NO real credentials, NO bot
run):
a) api.browser carries the proxies on construction (and None
   when no proxy is configured).
b) the reuse path's WS connect builds its session WITH the
   proxy — the AsyncSession _connect_once would use is created
   with the proxy kwargs (never direct).
c) the full-login path still works: the Login Browser (which
   authenticate() installs as api.browser) carries the proxy.
"""
from __future__ import annotations

import asyncio
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
sys.path.insert(0, str(Path(__file__).resolve().parent))

from pyquotex.api import QuotexAPI  # noqa: E402
import pyquotex.network.navigator as navigator  # noqa: E402

PROXIES = {"http": "http://user:pass@proxy.example:8080",
           "https": "http://user:pass@proxy.example:8080"}


def _make_api(proxies):
    """A real QuotexAPI — construction is local only (no network,
    no login)."""
    return QuotexAPI("market-qx.info", "fix86-test@example.com",
                     "not-a-real-password", "en", proxies=proxies)


def test_default_browser_carries_proxies():
    """a) api.browser carries the proxies on construction; with no
    proxy configured it carries None (direct, as before)."""
    api = _make_api(PROXIES)
    assert api.browser.proxies == PROXIES, api.browser.proxies
    assert api.proxies == PROXIES, api.proxies
    plain = _make_api(None)
    assert plain.browser.proxies is None, plain.browser.proxies
    print("PASS a) api.browser carries the proxies on construction")


class _RecordingSession:
    """Fake curl_cffi AsyncSession: records the kwargs it was
    built with. No network."""

    def __init__(self, **kwargs):
        self.kwargs = kwargs
        self._closed = False

    async def close(self):
        self._closed = True


def test_reuse_path_ws_session_is_proxied():
    """b) The session _connect_once would use on the reuse path is
    built WITH the proxy: Browser.ensure_client() passes
    api.browser.proxies into the AsyncSession. Before Fix 86 the
    default Browser had proxies=None, so the kwargs had no proxy
    at all (direct datacenter IP)."""
    api = _make_api(PROXIES)
    created = []
    orig = navigator.AsyncSession

    def fake_session(**kwargs):
        sess = _RecordingSession(**kwargs)
        created.append(sess)
        return sess

    navigator.AsyncSession = fake_session
    try:
        # This is exactly what _connect_once does on the reuse
        # path: api.browser is the default Browser (authenticate()
        # was skipped), and it builds its session here.
        session = asyncio.run(api.browser.ensure_client())
    finally:
        navigator.AsyncSession = orig
    assert len(created) == 1, created
    assert created[0].kwargs.get("proxies") == PROXIES, \
        f"WS session built without the proxy: {created[0].kwargs}"
    assert session is created[0]
    # Control: no proxy configured -> no proxies kwarg (direct,
    # as before — the bot simply has no proxy to use).
    plain = _make_api(None)
    created2 = []

    def fake_session2(**kwargs):
        sess = _RecordingSession(**kwargs)
        created2.append(sess)
        return sess

    navigator.AsyncSession = fake_session2
    try:
        asyncio.run(plain.browser.ensure_client())
    finally:
        navigator.AsyncSession = orig
    assert "proxies" not in created2[0].kwargs, created2[0].kwargs
    print("PASS b) reuse path WS session is built WITH the proxy")


def test_full_login_path_browser_still_proxied():
    """c) The full-login path is unchanged: api.login is the Login
    Browser (the one authenticate() installs as api.browser after
    a successful HTTP login), and it carries the proxy — so a
    full login still opens its WebSocket through the proxy."""
    from pyquotex.network.login import Login

    api = _make_api(PROXIES)
    login = api.login
    assert isinstance(login, Login), type(login)
    assert login.proxies == PROXIES, login.proxies
    # The default browser and the Login Browser are different
    # objects: authenticate() replaces the former with the latter.
    assert login is not api.browser
    print("PASS c) full-login path still proxied via the Login "
          "Browser")


if __name__ == "__main__":
    test_default_browser_carries_proxies()
    test_reuse_path_ws_session_is_proxied()
    test_full_login_path_browser_still_proxied()
    print("FIX 86 OK — 3/3")
