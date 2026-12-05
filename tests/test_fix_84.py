"""Fix 84 — make the live stream drop less often and recover from
Quotex 403/429 throttling without hammering logins (the owner,
2026-12-04).

Run: python tests/test_fix_84.py

Why: on 2026-12-04 the stream dropped repeatedly (11:05, 11:47,
11:54, 12:03) and every reconnect retried a login every ~40-80s
while Quotex kept refusing with 403 ("Error on access page") and
429 ("Refused WebSocket upgrade"). Each retry extends the throttle.
Three things were wrong:
- a 403 was treated like any transient error (10s -> 300s backoff);
- a WS-upgrade 429 arrived as a plain RuntimeError, not as
  QuotexRateLimited, so the 10-minute 429 rest never fired for it,
  and the vendored WS client's own auto-reconnect retried upgrades
  every 1-30s;
- the never-ticked trigger reconnected a 3.5-minute-old run for 21
  assets that had simply not ticked yet (11:05 drop);
- Catch-Up fired 3 logins in ~4s and Fill Gaps fired 1 more while
  the throttle was already active, because no job knew about the
  others' 403s.

Tests:
a) a 403 cools down 10 min, then 20, then 30 (cap) — not 10s.
b) a WS-upgrade 429 (plain RuntimeError) rests 10 min like a 429.
c) a transient error keeps the short backoff — the Fix 90 ladder
   10s -> 30s -> 60s (was 10s -> 20s -> 40s doubling before Fix 90).
d) a QuotexRateLimited 429 still rests 10 min on the first 429
   (unchanged; Fix 90 escalates later 429s to 20/30 min).
e) the never-ticked trigger confirms first: no reconnect at 200s,
   reconnect only after grace + 60s confirmation.
f) Catch-Up defers (0 sessions) while the login throttle is active.
g) the throttle-state helpers (note/active/left/clear, longer wins).
h) the classification helpers (429 vs 403 vs transient).
i) the WS upgrade-refused backoff helper (60s for 429/403, else None).
j) Fill Gaps never logs in (Fix 88): it writes a pending flag
   for the Collector Worker, throttle or not.
"""
from __future__ import annotations

import asyncio
import json
import logging
import sys
import tempfile
from datetime import datetime
from pathlib import Path
from types import SimpleNamespace

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
sys.path.insert(0, str(Path(__file__).resolve().parent))

from tests.test_live_stream import (  # noqa: E402
    _CaptureHandler,
    _ClockSleep,
    _FakeClock,
    _StopLoop,
    _TickScriptSession,
    _never_ticked_setup,
    _tmp_db,
)
from tests.test_fix_56 import (  # noqa: E402
    _load_today_with_gaps,
    _no_sleep,
    _range_hhmms,
    _tmp_collector_db,
)

from bot import collector, config, handlers, live_stream  # noqa: E402
from bot.candles_db import DHAKA  # noqa: E402
from bot.quotex_client import QuotexRateLimited  # noqa: E402
from pyquotex.ws.client import _upgrade_refused_backoff_base  # noqa: E402


class _RecordingSleep:
    """Fake sleep that records the requested durations and raises
    _StopLoop after max_calls (like _CountingSleep, but the
    durations are the assertion)."""

    def __init__(self, max_calls):
        self.sleeps = []
        self.max_calls = max_calls

    async def __call__(self, seconds):
        self.sleeps.append(seconds)
        if len(self.sleeps) > self.max_calls:
            raise _StopLoop


class _FailConnectSession:
    """Fake session whose connect() always raises `error`."""

    def __init__(self, error, calls):
        self.error = error
        self.calls = calls

    async def connect(self):
        self.calls["connects"] += 1
        raise self.error

    async def get_open_assets(self):
        return ["BTCUSD_otc"]

    async def start_asset_streams(self, assets, period=60):
        return None

    def generated_candles(self):
        return {}

    def generated_ticks(self):
        return {}

    async def is_connected(self):
        return True

    async def fetch_asset_span(self, asset, seconds_back):
        return []

    async def close(self):
        return None


def test_fix84_403_cools_down():
    """a) A 403 cools down 10 min, then 20, then 30 (cap) — the
    stream must not retry a refused login every ~1 minute."""
    db, tmp = _tmp_db()
    calls = {"connects": 0}
    error = RuntimeError(
        "Quotex login failed: Error on access page: 403")

    def factory():
        return _FailConnectSession(error, calls)

    sleep = _RecordingSleep(2)
    try:
        try:
            asyncio.run(live_stream.live_stream_loop(
                db=db, session_factory=factory, sleep=sleep))
        except _StopLoop:
            pass
    finally:
        collector.clear_login_throttle()
    # 600, then 1200, then 1800 (cap: 600 * 2**2 = 2400 -> 1800).
    assert sleep.sleeps == [600, 1200, 1800], sleep.sleeps
    assert calls["connects"] == 3, calls
    print("PASS Fix 84a) 403 cools down 600 -> 1200 -> 1800s "
          "(not 10s)")


def test_fix84_ws_upgrade_429_rests():
    """b) A WS-upgrade 429 arrives as a plain RuntimeError, not as
    QuotexRateLimited — it must still rest 10 minutes."""
    db, tmp = _tmp_db()
    calls = {"connects": 0}
    error = RuntimeError(
        "Quotex login failed: Failed to perform, curl: (22) Refused "
        "WebSocket upgrade: 429")

    def factory():
        return _FailConnectSession(error, calls)

    sleep = _RecordingSleep(1)
    try:
        try:
            asyncio.run(live_stream.live_stream_loop(
                db=db, session_factory=factory, sleep=sleep))
        except _StopLoop:
            pass
    finally:
        collector.clear_login_throttle()
    assert sleep.sleeps[0] == 600, sleep.sleeps
    assert calls["connects"] == 2, calls
    print("PASS Fix 84b) WS-upgrade 429 (RuntimeError) rests 600s")


def test_fix84_transient_keeps_short_backoff():
    """c) A transient (non-throttle) error keeps the short backoff
    — the Fix 90 ladder 10s -> 30s -> 60s (was 10 -> 20 -> 40s
    doubling before Fix 90). The cooldown is only for 403/429."""
    db, tmp = _tmp_db()
    calls = {"connects": 0}

    def factory():
        return _FailConnectSession(RuntimeError("boom"), calls)

    sleep = _RecordingSleep(2)
    try:
        asyncio.run(live_stream.live_stream_loop(
            db=db, session_factory=factory, sleep=sleep))
    except _StopLoop:
        pass
    assert sleep.sleeps == [10, 30, 60], sleep.sleeps
    assert calls["connects"] == 3, calls
    print("PASS Fix 84c) transient error keeps 10 -> 30 -> 60s backoff "
          "(Fix 90 ladder)")


def test_fix84_rate_limited_still_rests():
    """d) A QuotexRateLimited 429 still rests 10 minutes (the
    pre-existing branch, unchanged)."""
    db, tmp = _tmp_db()
    calls = {"connects": 0}

    def factory():
        return _FailConnectSession(
            QuotexRateLimited("Quotex temporarily blocked us (429)."),
            calls)

    sleep = _RecordingSleep(1)
    try:
        try:
            asyncio.run(live_stream.live_stream_loop(
                db=db, session_factory=factory, sleep=sleep))
        except _StopLoop:
            pass
    finally:
        collector.clear_login_throttle()
    assert sleep.sleeps[0] == 600, sleep.sleeps
    print("PASS Fix 84d) QuotexRateLimited still rests 600s")


class _TimedTickSession(_TickScriptSession):
    """_TickScriptSession that records the fake-clock time of each
    connect (so the test can prove WHEN the reconnect happened)."""

    def __init__(self, clock, eth_stop, times):
        super().__init__(clock, eth_stop)
        self.times = times

    async def connect(self):
        self.times.append(self.clock.time())
        return await super().connect()


def test_fix84_never_ticked_confirms_first():
    """e) The never-ticked trigger confirms first: with ETH never
    ticking, the loop must NOT reconnect at 200s (grace 180s only),
    and must reconnect only after grace + 60s confirmation."""
    start = int(datetime(2026, 11, 27, 12, 0).timestamp())
    # Short run: 200 polls = 200s of fake time — grace (180s) has
    # passed, confirmation (60s) has not. No reconnect yet.
    db, tmp, clock = _never_ticked_setup(start, start - 1800)
    session = _TimedTickSession(clock, start, [])
    real_time = live_stream.time
    live_stream.time = clock
    try:
        try:
            asyncio.run(live_stream.live_stream_loop(
                db=db, session_factory=lambda: session,
                sleep=_ClockSleep(clock, max_calls=200)))
        except _StopLoop:
            pass
    finally:
        live_stream.time = real_time
    assert session.connects == 1, session.connects
    # Long run: 300 polls — the reconnect lands only after
    # 180s grace + 60s confirmation (>= start + 240).
    db2, tmp2, clock2 = _never_ticked_setup(start, start - 1800)
    times = []
    session2 = _TimedTickSession(clock2, start, times)
    live_stream.time = clock2
    cap = _CaptureHandler()
    logger = logging.getLogger("littlematrix.live_stream")
    logger.addHandler(cap)
    try:
        try:
            asyncio.run(live_stream.live_stream_loop(
                db=db2, session_factory=lambda: session2,
                sleep=_ClockSleep(clock2, max_calls=300)))
        except _StopLoop:
            pass
    finally:
        live_stream.time = real_time
        logger.removeHandler(cap)
    assert session2.connects >= 2, session2.connects
    assert len(times) >= 2, times
    assert times[1] >= start + 240, times
    assert any("watching" in m for m in cap.records), cap.records
    print("PASS Fix 84e) never-ticked confirms first: no reconnect "
          "at 200s, reconnect at >= +240s")


def test_fix84_catch_up_defers_while_throttled():
    """f) Catch-Up defers (0 sessions, no logins) while the login
    throttle recorded by another job is active."""
    db = _tmp_collector_db()
    now = datetime(2026, 12, 1, 12, 0, tzinfo=DHAKA)
    gap_hhmms = _range_hhmms(3, 0, 180)  # 03:00-05:59 missing
    _load_today_with_gaps(db, "USDMXN_otc", "2026-12-01", gap_hhmms,
                          seed_base=100, up_to="12:00")
    assert collector.catch_up_needed(db, now)[0] is True
    created = []

    def factory():
        created.append(1)
        from tests.test_collector_db import FakeSession
        return FakeSession(now=now)

    real_now = collector.dhaka_now
    collector.dhaka_now = lambda: now
    collector.note_login_throttle(600)
    try:
        result = asyncio.run(collector.run_catch_up(
            db, session_factory=factory, now=now, sleep=_no_sleep))
    finally:
        collector.dhaka_now = real_now
        collector.clear_login_throttle()
    assert result["started"] is False, result
    assert "throttled" in result["reason"], result
    assert result["sessions_created"] == 0, result
    assert created == [], created
    print("PASS Fix 84f) Catch-Up defers while throttled "
          "(0 sessions, no logins)")


def test_fix84_throttle_state_helpers():
    """g) The shared throttle state: note/active/left/clear, and a
    longer recording extends the deadline while a shorter one
    never shortens it."""
    collector.clear_login_throttle()
    assert collector.login_throttle_active() is False
    assert collector.login_throttle_seconds_left() == 0.0
    collector.note_login_throttle(600, now=1000.0)
    assert collector.login_throttle_active(now=1500.0) is True
    assert collector.login_throttle_seconds_left(now=1500.0) == 100.0
    assert collector.login_throttle_active(now=1600.0) is False
    collector.note_login_throttle(100, now=2000.0)  # until 2100
    collector.note_login_throttle(600, now=2000.0)  # until 2600
    assert collector.login_throttle_seconds_left(now=2000.0) == 600.0
    collector.note_login_throttle(10, now=2000.0)  # must NOT shorten
    assert collector.login_throttle_seconds_left(now=2000.0) == 600.0
    collector.clear_login_throttle()
    assert collector.login_throttle_active() is False
    print("PASS Fix 84g) throttle state: note/active/left/clear, "
          "longer wins")


def test_fix84_classification_helpers():
    """h) is_rate_limited / is_login_blocked classify the exact
    Quotex failure wordings (and nothing else)."""
    assert collector.is_rate_limited(
        QuotexRateLimited("Quotex temporarily blocked us (429).")) is True
    assert collector.is_rate_limited(RuntimeError(
        "Failed to perform, curl: (22) Refused WebSocket upgrade: "
        "429")) is True
    assert collector.is_rate_limited(RuntimeError(
        "Quotex login failed: Error on access page: 403")) is False
    assert collector.is_rate_limited(RuntimeError("boom")) is False
    assert collector.is_login_blocked(RuntimeError(
        "Quotex login failed: Error on access page: 403")) is True
    assert collector.is_login_blocked(RuntimeError("boom")) is False
    assert collector.is_login_blocked(QuotexRateLimited("429")) is False
    print("PASS Fix 84h) classification: 429 vs 403 vs transient")


def test_fix84_ws_upgrade_backoff_helper():
    """i) The vendored WS client's upgrade-refused backoff: 60s base
    for a refused upgrade (429/403), None (policy base) otherwise."""
    assert _upgrade_refused_backoff_base(RuntimeError(
        "Failed to perform, curl: (22) Refused WebSocket upgrade: "
        "429")) == 60.0
    assert _upgrade_refused_backoff_base(RuntimeError(
        "Error on access page: 403")) == 60.0
    assert _upgrade_refused_backoff_base(RuntimeError(
        "WebSocket closed: reason=Failed to WS_SEND")) is None
    assert _upgrade_refused_backoff_base(Exception("boom")) is None
    assert _upgrade_refused_backoff_base(None) is None
    print("PASS Fix 84i) WS upgrade-refused backoff base is 60s")


class _RecordingBot:
    """Minimal fake Telegram bot: records sends/edits."""

    def __init__(self):
        self.sends = []
        self.edits = []

    async def send_message(self, chat_id, text, parse_mode=None,
                           reply_markup=None):
        self.sends.append(text)
        return SimpleNamespace(message_id=1)

    async def edit_message_text(self, chat_id, message_id, text,
                                parse_mode=None, reply_markup=None):
        self.edits.append(text)


def test_fix84_gap_fill_defers_while_throttled():
    """j) Fill Gaps never logs in — even while the login throttle
    is active it just writes a pending gapfill_request flag for
    the Collector Worker (Fix 88 split: the main bot has no
    Quotex session at all, so the throttle is irrelevant here)."""
    db, tmp = _tmp_db()
    date = "2026-11-27"
    now = datetime(2026, 11, 27, 19, 30, tzinfo=DHAKA)
    gap_hhmms = {f"02:{m:02d}" for m in range(41, 60)}
    _load_today_with_gaps(db, "USDPHP_otc", date, gap_hhmms,
                          seed_base=100, up_to="19:30")
    assert db.count_candles("USDPHP_otc", date) < 1440
    calls = {"sessions": 0, "connects": 0}

    class _CountingSession:
        def __init__(self, *args, **kwargs):
            calls["sessions"] += 1

        async def connect(self):
            calls["connects"] += 1
            return True

        async def close(self):
            return None

    bot = _RecordingBot()
    collector.note_login_throttle(600)
    old_session = collector.SharedQuotexSession
    collector.SharedQuotexSession = _CountingSession
    try:
        result = asyncio.run(handlers._gap_fill_job(
            bot, 999, db=db, user_id=999, now=now))
    finally:
        collector.SharedQuotexSession = old_session
        collector.clear_login_throttle()
    assert isinstance(result, dict), result
    assert calls == {"sessions": 0, "connects": 0}, calls
    flag = json.loads(db.get_state("gapfill_request"))
    assert flag["status"] == "pending", flag
    assert flag["date"] == date, flag
    assert any("Gap-fill requested" in (t or "") for t in bot.edits), \
        bot.edits
    print("PASS Fix 84j) Fill Gaps writes a flag, never logs in "
          "(0 logins, throttle or not)")


def main():
    tests = [
        ("(a) 403 cools down 600 -> 1200 -> 1800s",
         test_fix84_403_cools_down),
        ("(b) WS-upgrade 429 rests 600s",
         test_fix84_ws_upgrade_429_rests),
        ("(c) transient keeps 10 -> 30 -> 60s (Fix 90 ladder)",
         test_fix84_transient_keeps_short_backoff),
        ("(d) QuotexRateLimited still rests 600s",
         test_fix84_rate_limited_still_rests),
        ("(e) never-ticked confirms first",
         test_fix84_never_ticked_confirms_first),
        ("(f) Catch-Up defers while throttled",
         test_fix84_catch_up_defers_while_throttled),
        ("(g) throttle state helpers",
         test_fix84_throttle_state_helpers),
        ("(h) classification helpers",
         test_fix84_classification_helpers),
        ("(i) WS upgrade-refused backoff helper",
         test_fix84_ws_upgrade_backoff_helper),
        ("(j) Fill Gaps writes a flag, never logs in",
         test_fix84_gap_fill_defers_while_throttled),
    ]
    failed = 0
    for name, fn in tests:
        print(f"Fix 84 {name} ...")
        try:
            fn()
        except AssertionError as exc:
            failed += 1
            print(f"  FAIL: {exc}")
    print(f"\nFix 84: {len(tests) - failed}/{len(tests)} passed")
    return 1 if failed else 0


if __name__ == "__main__":
    raise SystemExit(main())
