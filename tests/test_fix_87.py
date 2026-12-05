"""Fix 87 — check the login throttle BEFORE the first connect
attempt, so a throttled bot stops dripping full HTTP logins
(the owner, 2026-12-04).

Run: python tests/test_fix_87.py

Why: SharedQuotexSession.connect() consulted the Fix 84
throttle in exactly ONE place — the dead-SSID branch. With no
saved SSID the first attempt fired a full HTTP login
unconditionally, so during a throttle with no saved SSID the
bot still dripped ~5-6 logins/hour (collector 48-96/day +
stream 48-144/day), which may prolong the block — and every
deploy reset the in-process throttle state, restarting the
cooldown ladder at 10 minutes. The 403s themselves are NOT
caused by the code (zip audit 1/3: the throttle started on the
old code, before the 8faf47e deploy), but the drip extends
them.

Fix: connect() checks login_throttle_active() at the top, before
the first attempt, and raises QuotexLoginThrottled — no HTTP
request, no client built. Every caller handles it as a DEFER:
the stream loop sleeps out the remaining throttle (branch
already existed); the collector's _one_run returns "throttled"
and the loop does NOT retry after 180s; Catch-Up's per-session
handler skips the session; Fill Gaps reports "throttled, try
again later". Accepted trade-off: the collector's deliberate
429 rule + 180s retry become defers while the throttle is
still active, and a stale/long throttle recording can stall
collection until it expires.

Tests (mock-based — NO real login, NO real credentials, NO bot
run):
a) throttle active + no SSID -> connect() raises
   QuotexLoginThrottled and NO client is built (no HTTP
   request at all).
b) throttle NOT active -> connect() proceeds normally (full
   login with no SSID; WS-only reuse with a saved SSID).
c) the collector loop defers gracefully on QuotexLoginThrottled
   (no crash, no 180s retry, no 429 rest, no tight loop).
d) the stream loop's QuotexLoginThrottled branch still works
   (sleeps the remaining throttle; falls back to 600s when the
   throttle already expired).
e) Catch-Up skips a throttled session (job returns, no raise)
   and Fill Gaps reports "throttled" (no crash, no login).
"""
from __future__ import annotations

import asyncio
import json
import sys
from datetime import datetime
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
sys.path.insert(0, str(Path(__file__).resolve().parent))

from tests.test_live_stream import (  # noqa: E402
    _StopLoop,
    _tmp_db,
)
from tests.test_fix_84 import (  # noqa: E402
    _FailConnectSession,
    _RecordingBot,
    _RecordingSleep,
)
from tests.test_fix_85 import (  # noqa: E402
    _checker_session,
    _FakeSsidStore,
    _ThrottledSession,
)
from tests.test_fix_56 import (  # noqa: E402
    _load_today_with_gaps,
    _no_sleep,
    _range_hhmms,
    _tmp_collector_db,
)

from bot import collector, config, handlers, live_stream  # noqa: E402
from bot.candles_db import DHAKA  # noqa: E402
from bot.quotex_client import QuotexLoginThrottled  # noqa: E402
from pyquotex.global_value import AuthStatus  # noqa: E402


def test_top_check_defers_with_no_http_request():
    """a) Throttle active + no saved SSID -> connect() raises
    QuotexLoginThrottled at the top and builds NO client at all
    — no HTTP request can have happened."""
    collector.clear_login_throttle()
    try:
        collector.note_login_throttle(600)
        store = _FakeSsidStore(db=None, file=None)
        session, clients = _checker_session(store, [])
        try:
            asyncio.run(session.connect())
            raise AssertionError(
                "connect() must defer while throttled")
        except QuotexLoginThrottled:
            pass
        assert len(clients) == 0, \
            f"no client may be built while throttled, got {len(clients)}"
        assert collector.login_throttle_active(), \
            "the defer must not clear the throttle"
        print("PASS a) throttle active + no SSID -> QuotexLoginThrottled, "
              "no client built (no HTTP request)")
    finally:
        collector.clear_login_throttle()


def test_connect_proceeds_when_throttle_clear():
    """b) Throttle NOT active -> connect() proceeds normally: a
    full login with no saved SSID, and a WS-only reuse with a
    saved SSID (Fix 85 still works)."""
    collector.clear_login_throttle()
    try:
        # No SSID: one full login.
        store = _FakeSsidStore(db=None, file=None)
        session, clients = _checker_session(store, [
            (True, "ok", AuthStatus.AUTHENTICATED, "FRESH-SSID"),
        ])
        assert asyncio.run(session.connect()) is True
        assert len(clients) == 1 and clients[0].connects == 1
        assert store.db and store.db["token"] == "FRESH-SSID", store.db
        # Saved SSID: WS-only open, token unchanged.
        store2 = _FakeSsidStore(
            db={"token": "SAVED-SSID", "cookies": "c=1",
                "user_agent": "UA"})
        session2, clients2 = _checker_session(store2, [
            (True, "ok", AuthStatus.AUTHENTICATED, None),
        ])
        assert asyncio.run(session2.connect()) is True
        assert clients2[0].session_data["token"] == "SAVED-SSID", \
            clients2[0].session_data
        print("PASS b) throttle clear -> full login (no SSID) and "
              "WS-only reuse (saved SSID) both proceed")
    finally:
        collector.clear_login_throttle()


def test_collector_loop_defers_on_throttled():
    """c) A throttled connect flows through the collector loop as
    a DEFER: _one_run returns "throttled", the loop does NOT retry
    after 180s and does NOT take a 10-min 429 rest — it just waits
    for the next 30-min cycle. No crash, no tight loop."""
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
    print("PASS c) collector loop defers on QuotexLoginThrottled "
          "(no 180s retry, no 429 rest, no crash)")


def test_stream_loop_throttled_branch():
    """d) The stream loop's QuotexLoginThrottled branch still
    works: with the throttle active it sleeps the remaining
    throttle (and retries after); with no throttle recorded it
    falls back to a 600s sleep. Neither spins on the short
    backoff."""
    db, tmpdb = _tmp_db()
    # d1) Throttle active (600s): sleeps ~600s each iteration.
    calls = {"connects": 0}

    def factory():
        return _FailConnectSession(
            QuotexLoginThrottled("login throttled — retry later"), calls)

    collector.note_login_throttle(600)
    sleep = _RecordingSleep(max_calls=3)
    try:
        asyncio.run(live_stream.live_stream_loop(
            db=db, session_factory=factory, sleep=sleep))
    except _StopLoop:
        pass
    finally:
        collector.clear_login_throttle()
    assert calls["connects"] == 4, calls
    assert len(sleep.sleeps) == 4, sleep.sleeps
    assert all(590 <= s <= 600 for s in sleep.sleeps), sleep.sleeps
    assert 10 not in sleep.sleeps, \
        f"a throttled stream must not use the 10s backoff: {sleep.sleeps}"
    # d2) No throttle recorded: the branch falls back to 600s.
    calls2 = {"connects": 0}

    def factory2():
        return _FailConnectSession(
            QuotexLoginThrottled("login throttled — retry later"), calls2)

    sleep2 = _RecordingSleep(max_calls=2)
    try:
        asyncio.run(live_stream.live_stream_loop(
            db=db, session_factory=factory2, sleep=sleep2))
    except _StopLoop:
        pass
    assert calls2["connects"] == 3, calls2
    assert sleep2.sleeps == [600, 600, 600], sleep2.sleeps
    print("PASS d) stream loop QuotexLoginThrottled branch sleeps "
          "the throttle (600s), falls back to 600s when expired")


def test_catch_up_and_fill_gaps_defer():
    """e) Catch-Up skips a throttled session (the job returns its
    dict, no raise) and Fill Gaps writes a request flag for the
    Collector Worker instead of logging in (Fix 88 — the main
    bot has no Quotex session any more, so _gap_fill_once is
    gone and no login is attempted at all)."""
    collector.clear_login_throttle()
    # e1) Catch-Up: throttle NOT active at start (so it does not
    # defer at the top), but every session's connect() defers.
    db = _tmp_collector_db()
    now = datetime(2026, 12, 1, 12, 0, tzinfo=DHAKA)
    gap_hhmms = _range_hhmms(3, 0, 180)  # 03:00-05:59 missing
    _load_today_with_gaps(db, "USDMXN_otc", "2026-12-01", gap_hhmms,
                          seed_base=100, up_to="12:00")
    assert collector.catch_up_needed(db, now)[0] is True
    session = _ThrottledSession()
    real_now = collector.dhaka_now
    collector.dhaka_now = lambda: now
    try:
        result = asyncio.run(collector.run_catch_up(
            db, session_factory=lambda: session, now=now,
            sleep=_no_sleep))
    finally:
        collector.dhaka_now = real_now
        collector.clear_login_throttle()
    assert isinstance(result, dict), result
    assert result["sessions_connected"] == 0, result
    assert result["reason"] == "all sessions failed to log in", result
    assert session.connects == 3, \
        f"all 3 sessions must attempt (and defer): {session.connects}"
    assert len(result["session_failures"]) == 3, result
    # e2) Fill Gaps (Fix 88): the main bot no longer logs in at
    # all — _gap_fill_once is gone. The job writes a pending
    # gapfill_request flag for the Collector Worker and tells the
    # owner it was requested. No session is created.
    db2, tmp2 = _tmp_db()
    date = "2026-11-27"
    now2 = datetime(2026, 11, 27, 19, 30, tzinfo=DHAKA)
    gap2 = {f"02:{m:02d}" for m in range(41, 60)}
    _load_today_with_gaps(db2, "USDPHP_otc", date, gap2,
                          seed_base=100, up_to="19:30")
    assert not hasattr(handlers, "_gap_fill_once"), \
        "_gap_fill_once must be gone (Fix 88: no login in main bot)"
    bot = _RecordingBot()
    job_result = asyncio.run(handlers._gap_fill_job(
        bot, 999, db=db2, user_id=999, now=now2))
    assert isinstance(job_result, dict), job_result
    flag = json.loads(db2.get_state("gapfill_request"))
    assert flag["status"] == "pending", flag
    assert flag["date"] == date, flag
    assert flag["assets"] == ["USDPHP_otc"], flag
    assert any("Gap-fill requested" in (t or "") for t in bot.edits), \
        bot.edits
    print("PASS e) Catch-Up skips throttled sessions, Fill Gaps "
          "writes a request flag (no login)")


if __name__ == "__main__":
    test_top_check_defers_with_no_http_request()
    test_connect_proceeds_when_throttle_clear()
    test_collector_loop_defers_on_throttled()
    test_stream_loop_throttled_branch()
    test_catch_up_and_fill_gaps_defer()
    print("FIX 87 OK — 5/5")
