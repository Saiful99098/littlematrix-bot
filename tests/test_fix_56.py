"""Fix 56 — 3-session catch-up mode (the owner, 2026-12-01).

Run: python tests/test_fix_56.py

Why: a lot of data was missing (the proxy session died — live
stream login 403 at 12:10, new logins intermittently 403 all day),
and one session collects slowly while the 3 collectors (backfill,
incremental, live stream) share one Quotex session, so one blocks
the others (flapping + 10-min delays, missing candles). The
owner's design: a temporary "catch-up mode" that uses 3 separate
sessions to collect the missing data fast, verifies it, then
reverts to just 1 session (normal safe mode). The sessions are
split BY COLLECTOR (owner, 2026-12-01): session 1 = live stream
only, session 2 = 30-day backfill only, session 3 = 30-min
incremental only — NOT an asset-list split.

Tests:
a) catch-up does NOT activate when there are no significant gaps
   (stays in 1-session mode: 0 sessions created).
b) catch_up_needed threshold (default 120 min): 180 missing -> True,
   30 missing -> False.
c) sessions split by collector: 3 sessions, logins sequential
   (live, backfill, incremental), run_backfill only on the backfill
   session, run_incremental only on the incremental session,
   fill_gaps only on the live session; sessions distinct.
d) verify-and-fill loop fills the seeded gaps and reports complete.
e) after verification the extra sessions are closed and only 1
   session remains (normal mode resumed).
f) a 403 on one session does not stop the other two.
g) the 429 rule is preserved per session (rest, retry once).
h) the loop auto-trigger condition (backfill running / catch-up
   running / backfill not done today / gaps below threshold / all
   clear).
i) the loop does NOT auto-start catch-up when there are no gaps.
j) the loop DOES auto-start catch-up when the backfill is done and
   gaps exceed the threshold.
"""
from __future__ import annotations

import asyncio
import sys
from datetime import datetime, timedelta
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
sys.path.insert(0, str(Path(__file__).resolve().parent))

from tests.synthetic_data import make_day, to_raw  # noqa: E402
from tests.test_collector_db import FakeSession  # noqa: E402
from tests.test_collector_db import _tmp_db as _tmp_collector_db  # noqa: E402
from tests.test_fix_52 import _load_asset_days  # noqa: E402
from tests.test_fix_53 import _DriveSleep, _run_loop  # noqa: E402

from bot import collector, config  # noqa: E402
from bot.candles_db import DHAKA, utc_iso  # noqa: E402
from bot.collector import rows_from_raw  # noqa: E402
from bot.quotex_client import QuotexRateLimited  # noqa: E402


async def _no_sleep(seconds):
    """Injected sleep for run_catch_up: instant (no real waits)."""
    return None


def _range_hhmms(start_h, start_m, minutes):
    """HH:MM strings for `minutes` consecutive minutes starting at
    start_h:start_m (avoids the "00:60" trap of range() on minutes)."""
    out = set()
    h, m = start_h, start_m
    for _ in range(minutes):
        out.add(f"{h:02d}:{m:02d}")
        m += 1
        if m == 60:
            m, h = 0, h + 1
    return out


def _load_today_with_gaps(db, asset, date_str, gap_hhmms=frozenset(),
                          seed_base=100, up_to="12:00"):
    """Load today 00:00-`up_to` for `asset`, minus the gap minutes."""
    day = make_day(asset, date_str, seed=seed_base)
    day = [c for c in day
           if c["hhmm"] <= up_to and c["hhmm"] not in gap_hhmms]
    db.insert_candles(asset, rows_from_raw(to_raw(day)))


def _minute_index(dt):
    return int(dt.timestamp()) // 60


def _gap_indices(date_str, gap_hhmms):
    out = set()
    for hhmm in gap_hhmms:
        h, m = hhmm.split(":")
        y, mo, d = (int(x) for x in date_str.split("-"))
        out.add(_minute_index(datetime(y, mo, d, int(h), int(m),
                                       tzinfo=DHAKA)))
    return out


class _NamedSession(FakeSession):
    """FakeSession with a name; records connect order in a list."""

    def __init__(self, name, order, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.name = name
        self._order = order

    async def connect(self):
        self._order.append(self.name)
        return await super().connect()


class _FailConnectSession(FakeSession):
    """FakeSession whose login fails with a 403 (dead proxy)."""

    async def connect(self):
        raise RuntimeError(
            "Quotex login failed: Error on access page: 403")


class _RateLimitedFetchSession(FakeSession):
    """FakeSession whose history fetches always hit 429."""

    async def fetch_asset_span(self, asset, seconds_back):
        raise QuotexRateLimited("Quotex temporarily blocked us (429).")


def _counting(fn):
    """Wrap a collector coroutine to count calls and record the
    session it ran on (by _catch_up_role tag + object id)."""
    calls = []

    async def _wrapper(*args, **kwargs):
        session = args[1] if len(args) > 1 else kwargs.get("session")
        calls.append((getattr(session, "_catch_up_role", None),
                      id(session)))
        return await fn(*args, **kwargs)

    return calls, _wrapper


def _set_backfill_days(n):
    old = config.BACKFILL_DAYS
    config.BACKFILL_DAYS = n
    return old


def test_fix56_no_gaps_stays_single_session():
    """a) No significant gaps -> catch-up does not start: 0 sessions
    created, no logins at all."""
    db = _tmp_collector_db()
    now = datetime(2026, 12, 1, 12, 0, tzinfo=DHAKA)
    for asset in ("USDMXN_otc", "EURUSD_otc"):
        _load_today_with_gaps(db, asset, "2026-12-01", seed_base=100)
    created = []
    real_now = collector.dhaka_now
    collector.dhaka_now = lambda: now
    try:
        result = asyncio.run(collector.run_catch_up(
            db, session_factory=lambda: created.append(1) or FakeSession(
                now=collector.dhaka_now()),
            now=now, sleep=_no_sleep))
    finally:
        collector.dhaka_now = real_now
    assert result["needed"] is False, result
    assert result["started"] is False, result
    assert created == [], created
    print("PASS Fix 56a) no gaps -> catch-up does not start "
          "(0 sessions created)")


def test_fix56_needed_threshold():
    """b) Threshold (default 120 min): 180 missing -> needed, 30
    missing -> not needed."""
    db = _tmp_collector_db()
    now = datetime(2026, 12, 1, 12, 0, tzinfo=DHAKA)
    big = _range_hhmms(0, 0, 120) | _range_hhmms(3, 0, 60)  # 180 min
    small = _range_hhmms(0, 0, 30)  # 30 min
    _load_today_with_gaps(db, "USDMXN_otc", "2026-12-01", big, 100)
    _load_today_with_gaps(db, "EURUSD_otc", "2026-12-01", small, 200)
    needed, missing = collector.catch_up_needed(db, now)
    # Measured missing is 1 less per asset than the nominal gap:
    # the 12:00 candle is stored but not in the 720 completed
    # minutes (00:00-11:59) the trigger counts.
    assert needed is True and missing == 208, (needed, missing)
    # Only the small gap: below threshold.
    db2 = _tmp_collector_db()
    _load_today_with_gaps(db2, "USDMXN_otc", "2026-12-01",
                          frozenset(), 100)
    _load_today_with_gaps(db2, "EURUSD_otc", "2026-12-01", small, 200)
    needed2, missing2 = collector.catch_up_needed(db2, now)
    assert needed2 is False and missing2 == 29, (needed2, missing2)
    print("PASS Fix 56b) threshold 120 min: 208 missing -> needed, "
          "29 missing -> not needed")


def test_fix56_sessions_split_by_collector():
    """c) The 3 sessions are split BY COLLECTOR: logins happen in
    order live, backfill, incremental; run_backfill runs only on
    the backfill session, run_incremental only on the incremental
    session, fill_gaps only on the live session; sessions distinct."""
    db = _tmp_collector_db()
    now = datetime(2026, 12, 1, 12, 0, tzinfo=DHAKA)
    gap_hhmms = {f"00:{m:02d}" for m in range(20, 28)} | \
        {f"03:{m:02d}" for m in range(37, 43)}
    recent = [(now - timedelta(days=i)).strftime("%Y-%m-%d")
              for i in range(1, 6)]  # 5 window days
    for asset in ("USDMXN_otc", "EURUSD_otc"):
        _load_asset_days(db, asset, recent, seed_base=100)
        _load_today_with_gaps(db, asset, "2026-12-01", gap_hhmms,
                              seed_base=200)
    order = []
    names = ["s1", "s2", "s3"]
    made = []

    def _factory():
        s = _NamedSession(names[len(made)], order, now=now)
        made.append(s)
        return s

    bf_calls, bf_wrapped = _counting(collector.run_backfill)
    inc_calls, inc_wrapped = _counting(collector.run_incremental)
    fg_calls, fg_wrapped = _counting(collector.fill_gaps)
    orig_bf, orig_inc, orig_fg = (collector.run_backfill,
                                  collector.run_incremental,
                                  collector.fill_gaps)
    collector.run_backfill, collector.run_incremental, collector.fill_gaps = (
        bf_wrapped, inc_wrapped, fg_wrapped)
    old_days = _set_backfill_days(5)
    real_now = collector.dhaka_now
    collector.dhaka_now = lambda: now
    try:
        result = asyncio.run(collector.run_catch_up(
            db, session_factory=_factory, now=now, sleep=_no_sleep,
            threshold_minutes=10))
    finally:
        collector.run_backfill, collector.run_incremental, collector.fill_gaps = (
            orig_bf, orig_inc, orig_fg)
        config.BACKFILL_DAYS = old_days
        collector.dhaka_now = real_now
    assert result["started"] is True, result
    assert result["sessions_created"] == 3, result
    assert result["sessions_connected"] == 3, result
    # Logins sequential, in role order: s1=live, s2=backfill, s3=incremental.
    assert order == ["s1", "s2", "s3"], order
    assert len(made) == 3 and len({id(s) for s in made}) == 3, made
    assert {r for r, _ in bf_calls} == {"backfill"}, bf_calls
    assert {r for r, _ in inc_calls} == {"incremental"}, inc_calls
    assert {r for r, _ in fg_calls} == {"live"}, fg_calls
    # Each collector's session is distinct (no shared session).
    bf_ids = {i for _, i in bf_calls}
    inc_ids = {i for _, i in inc_calls}
    fg_ids = {i for _, i in fg_calls}
    assert len(bf_ids | inc_ids | fg_ids) == 3, (bf_ids, inc_ids, fg_ids)
    # Role tags match creation order.
    assert made[0]._catch_up_role == "live", made[0]._catch_up_role
    assert made[1]._catch_up_role == "backfill", made[1]._catch_up_role
    assert made[2]._catch_up_role == "incremental", made[2]._catch_up_role
    print("PASS Fix 56c) 3 sessions split by collector — logins "
          "sequential (live, backfill, incremental), each collector "
          "only on its own session")


def test_fix56_verify_and_fill():
    """d) Verify-and-fill loop fills the seeded gaps and reports
    complete: today's gaps gone, the incomplete old day full."""
    db = _tmp_collector_db()
    now = datetime(2026, 12, 1, 12, 0, tzinfo=DHAKA)
    gap_hhmms = {f"00:{m:02d}" for m in range(20, 28)} | \
        {f"03:{m:02d}" for m in range(37, 43)}  # 14 min
    recent = [(now - timedelta(days=i)).strftime("%Y-%m-%d")
              for i in range(1, 6)]
    _load_asset_days(db, "USDMXN_otc", recent, seed_base=100)
    # EURUSD_otc: one old day incomplete (only 100 candles).
    _load_asset_days(db, "EURUSD_otc", recent[:4], seed_base=100)
    day = make_day("EURUSD_otc", recent[4], seed=104)
    db.insert_candles("EURUSD_otc",
                      rows_from_raw(to_raw(day[:100])))
    assert db.count_candles("EURUSD_otc", recent[4]) == 100
    for asset in ("USDMXN_otc", "EURUSD_otc"):
        _load_today_with_gaps(db, asset, "2026-12-01", gap_hhmms,
                              seed_base=200)
    old_days = _set_backfill_days(5)
    real_now = collector.dhaka_now
    collector.dhaka_now = lambda: now
    try:
        result = asyncio.run(collector.run_catch_up(
            db, session_factory=lambda: FakeSession(now=now),
            now=now, sleep=_no_sleep, threshold_minutes=10))
    finally:
        config.BACKFILL_DAYS = old_days
        collector.dhaka_now = real_now
    assert result["complete"] is True, result
    assert result["passes"] >= 1, result
    for asset in ("USDMXN_otc", "EURUSD_otc"):
        assert db.count_candles(asset, "2026-12-01") == 721, asset
        times = {r["time"] for r in db.get_candles(asset, "2026-12-01")}
        for hhmm in gap_hhmms:
            h, m = hhmm.split(":")
            ts = int(datetime(2026, 12, 1, int(h), int(m),
                              tzinfo=DHAKA).timestamp())
            assert ts in times, (asset, hhmm)
    assert db.count_candles("EURUSD_otc", recent[4]) == 1440, recent[4]
    print("PASS Fix 56d) verify-and-fill: today's gaps filled, "
          "incomplete old day full, result complete")


def test_fix56_reverts_to_one_session():
    """e) After verification the extra sessions are closed and only
    1 session remains (normal mode resumed)."""
    db = _tmp_collector_db()
    now = datetime(2026, 12, 1, 12, 0, tzinfo=DHAKA)
    gap_hhmms = {f"00:{m:02d}" for m in range(20, 28)}
    recent = [(now - timedelta(days=i)).strftime("%Y-%m-%d")
              for i in range(1, 6)]
    for asset in ("USDMXN_otc", "EURUSD_otc"):
        _load_asset_days(db, asset, recent, seed_base=100)
        _load_today_with_gaps(db, asset, "2026-12-01", gap_hhmms,
                              seed_base=200)
    made = []

    def _factory():
        s = FakeSession(now=now)
        made.append(s)
        return s

    old_days = _set_backfill_days(5)
    real_now = collector.dhaka_now
    collector.dhaka_now = lambda: now
    try:
        result = asyncio.run(collector.run_catch_up(
            db, session_factory=_factory, now=now, sleep=_no_sleep,
            threshold_minutes=10))
    finally:
        config.BACKFILL_DAYS = old_days
        collector.dhaka_now = real_now
    assert result["complete"] is True, result
    assert result["mode"] == "normal", result
    assert result["sessions_closed"] == 3, result
    assert len(made) == 3, made
    assert all(s.connected is False for s in made), [
        s.connected for s in made]
    assert collector.catch_up_running() is False
    print("PASS Fix 56e) after verification all 3 sessions closed, "
          "mode back to normal (1 session)")


def test_fix56_403_on_one_session_does_not_stop_others():
    """f) A 403 on one session (the backfill login) does not stop
    the other two: live + incremental still run and fill today's
    gaps; the failure is reported, and the backfill is left for
    the daily auto-backfill."""
    db = _tmp_collector_db()
    now = datetime(2026, 12, 1, 12, 0, tzinfo=DHAKA)
    gap_hhmms = {f"00:{m:02d}" for m in range(20, 28)} | \
        {f"03:{m:02d}" for m in range(37, 43)}
    recent = [(now - timedelta(days=i)).strftime("%Y-%m-%d")
              for i in range(1, 6)]
    _load_asset_days(db, "USDMXN_otc", recent, seed_base=100)
    # EURUSD_otc: one old day incomplete — only the backfill could
    # fill it, so the backfill 403 leaves the catch-up incomplete
    # (and backfill_done must be reset for the daily auto-backfill).
    _load_asset_days(db, "EURUSD_otc", recent[:4], seed_base=100)
    day = make_day("EURUSD_otc", recent[4], seed=104)
    db.insert_candles("EURUSD_otc",
                      rows_from_raw(to_raw(day[:100])))
    assert db.count_candles("EURUSD_otc", recent[4]) == 100
    for asset in ("USDMXN_otc", "EURUSD_otc"):
        _load_today_with_gaps(db, asset, "2026-12-01", gap_hhmms,
                              seed_base=200)
    db.set_state("backfill_done", "true")  # proves the reset below
    made = []

    def _factory():
        # Creation order = role order: live, backfill, incremental.
        if len(made) == 1:
            s = _FailConnectSession(now=now)
        else:
            s = FakeSession(now=now)
        made.append(s)
        return s

    bf_calls, bf_wrapped = _counting(collector.run_backfill)
    inc_calls, inc_wrapped = _counting(collector.run_incremental)
    fg_calls, fg_wrapped = _counting(collector.fill_gaps)
    orig_bf, orig_inc, orig_fg = (collector.run_backfill,
                                  collector.run_incremental,
                                  collector.fill_gaps)
    collector.run_backfill, collector.run_incremental, collector.fill_gaps = (
        bf_wrapped, inc_wrapped, fg_wrapped)
    old_days = _set_backfill_days(5)
    real_now = collector.dhaka_now
    collector.dhaka_now = lambda: now
    try:
        result = asyncio.run(collector.run_catch_up(
            db, session_factory=_factory, now=now, sleep=_no_sleep,
            threshold_minutes=10))
    finally:
        collector.run_backfill, collector.run_incremental, collector.fill_gaps = (
            orig_bf, orig_inc, orig_fg)
        config.BACKFILL_DAYS = old_days
        collector.dhaka_now = real_now
    assert bf_calls == [], bf_calls  # backfill never ran (login 403)
    assert inc_calls, inc_calls  # incremental still ran
    assert fg_calls, fg_calls  # live gap-fill still ran
    assert "backfill" in result["session_failures"], result
    assert "403" in result["session_failures"]["backfill"], result
    # Today's gaps healed by the live session despite the 403.
    for asset in ("USDMXN_otc", "EURUSD_otc"):
        assert db.count_candles(asset, "2026-12-01") == 721, asset
    # Incomplete (backfill never ran) -> backfill_done reset so the
    # daily auto-backfill retries tomorrow.
    assert db.get_state("backfill_done") == "false", \
        db.get_state("backfill_done")
    print("PASS Fix 56f) 403 on the backfill session does not stop "
          "live + incremental; failure reported, backfill left for "
          "the daily auto-backfill")


def test_fix56_429_rule_per_session():
    """g) 429 rule preserved per session: the backfill session hits
    429, rests, retries once (run_backfill called exactly twice
    for it), then stops — the other two sessions still complete
    their work and the run is bounded."""
    db = _tmp_collector_db()
    now = datetime(2026, 12, 1, 12, 0, tzinfo=DHAKA)
    gap_hhmms = {f"00:{m:02d}" for m in range(20, 28)} | \
        {f"03:{m:02d}" for m in range(37, 43)}
    recent = [(now - timedelta(days=i)).strftime("%Y-%m-%d")
              for i in range(1, 6)]
    for asset in ("USDMXN_otc", "EURUSD_otc"):
        _load_asset_days(db, asset, recent, seed_base=100)
        _load_today_with_gaps(db, asset, "2026-12-01", gap_hhmms,
                              seed_base=200)
    made = []

    def _factory():
        # Creation order = role order: live, backfill, incremental.
        if len(made) == 1:
            s = _RateLimitedFetchSession(now=now)
        else:
            s = FakeSession(now=now)
        made.append(s)
        return s

    bf_calls, bf_wrapped = _counting(collector.run_backfill)
    inc_calls, inc_wrapped = _counting(collector.run_incremental)
    fg_calls, fg_wrapped = _counting(collector.fill_gaps)
    orig_bf, orig_inc, orig_fg = (collector.run_backfill,
                                  collector.run_incremental,
                                  collector.fill_gaps)
    collector.run_backfill, collector.run_incremental, collector.fill_gaps = (
        bf_wrapped, inc_wrapped, fg_wrapped)
    old_days = _set_backfill_days(5)
    real_now = collector.dhaka_now
    collector.dhaka_now = lambda: now
    try:
        result = asyncio.run(collector.run_catch_up(
            db, session_factory=_factory, now=now, sleep=_no_sleep,
            threshold_minutes=10, max_passes=1))
    finally:
        collector.run_backfill, collector.run_incremental, collector.fill_gaps = (
            orig_bf, orig_inc, orig_fg)
        config.BACKFILL_DAYS = old_days
        collector.dhaka_now = real_now
    assert len(bf_calls) == 2, bf_calls  # initial + one retry, then stop
    assert inc_calls, inc_calls  # incremental unaffected
    assert fg_calls, fg_calls  # live unaffected
    assert result["session_failures"].get("backfill") == "rate_limited", \
        result
    # Live + incremental healed today's gaps despite the 429.
    for asset in ("USDMXN_otc", "EURUSD_otc"):
        assert db.count_candles(asset, "2026-12-01") == 721, asset
    print("PASS Fix 56g) 429 rule per session: backfill retried once "
          "(2 calls) then stopped; live + incremental unaffected")


def test_fix56_auto_trigger_condition():
    """h) Loop auto-trigger condition: False when the backfill is
    running, when a catch-up is running, when the backfill has
    not run today, or when gaps are below threshold; True only
    when the backfill is done and gaps exceed the threshold."""
    db = _tmp_collector_db()
    now = datetime(2026, 12, 1, 12, 0, tzinfo=DHAKA)
    # Mid-day hole (starts 01:00, after the first 00:00 candle) so
    # find_gaps() sees it — the auto-trigger's second stage needs
    # a real hole, not a gap before the first candle.
    big = _range_hhmms(1, 0, 150)  # 150 min missing on USDMXN
    _load_today_with_gaps(db, "USDMXN_otc", "2026-12-01", big, 100)
    _load_today_with_gaps(db, "EURUSD_otc", "2026-12-01",
                          frozenset(), 200)
    # Backfill not done today -> False (even with big gaps).
    db.set_state("backfill_done", "false")
    db.set_state("last_backfill", utc_iso(now - timedelta(days=1)))
    assert collector.catch_up_auto_trigger_ok(
        db, False, False, now) is False
    # Backfill done today, nothing running -> True.
    db.set_state("backfill_done", "true")
    db.set_state("backfill_window", "full-day")
    db.set_state("last_backfill", utc_iso(now))
    assert collector.catch_up_auto_trigger_ok(
        db, False, False, now) is True
    # Backfill running -> False.
    assert collector.catch_up_auto_trigger_ok(
        db, True, False, now) is False
    # Catch-up already running -> False.
    assert collector.catch_up_auto_trigger_ok(
        db, False, True, now) is False
    # Gaps below threshold -> False.
    db2 = _tmp_collector_db()
    _load_today_with_gaps(db2, "USDMXN_otc", "2026-12-01",
                          frozenset(), 100)
    _load_today_with_gaps(db2, "EURUSD_otc", "2026-12-01",
                          frozenset(), 200)
    db2.set_state("backfill_done", "true")
    db2.set_state("backfill_window", "full-day")
    db2.set_state("last_backfill", utc_iso(now))
    assert collector.catch_up_auto_trigger_ok(
        db2, False, False, now) is False
    print("PASS Fix 56h) auto-trigger condition: only when backfill "
          "done + big gaps + nothing running")


def test_fix56_loop_does_not_auto_start_when_no_gaps():
    """i) The loop does NOT auto-start catch-up when there are no
    significant gaps (even with the backfill done today)."""
    db = _tmp_collector_db()
    now = datetime(2026, 12, 1, 12, 0, tzinfo=DHAKA)
    for asset in ("USDMXN_otc", "EURUSD_otc"):
        _load_today_with_gaps(db, asset, "2026-12-01", frozenset(), 100)
    db.set_state("backfill_done", "true")
    db.set_state("backfill_window", "full-day")
    db.set_state("last_backfill", utc_iso(now))
    calls = []
    orig = collector.run_catch_up

    async def _counting_catch_up(*args, **kwargs):
        calls.append(1)
        return {"started": False, "needed": False, "complete": True}

    collector.run_catch_up = _counting_catch_up
    real_now = collector.dhaka_now
    collector.dhaka_now = lambda: now
    try:
        _run_loop(db, lambda: FakeSession(now=collector.dhaka_now()),
                  _DriveSleep(advance_to=None, yields=10, stop_on=3))
    finally:
        collector.run_catch_up = orig
        collector.dhaka_now = real_now
    assert calls == [], calls
    print("PASS Fix 56i) loop does NOT auto-start catch-up when "
          "there are no gaps")


def test_fix56_loop_auto_starts_when_gaps_big():
    """j) The loop DOES auto-start catch-up when the backfill is
    done today and gaps exceed the threshold."""
    db = _tmp_collector_db()
    now = datetime(2026, 12, 1, 12, 0, tzinfo=DHAKA)
    # Mid-day hole (starts 01:00, after the first 00:00 candle) so
    # find_gaps() sees it — the auto-trigger's second stage needs
    # a real hole, not a gap before the first candle.
    big = _range_hhmms(1, 0, 180)  # 180 min missing on USDMXN
    _load_today_with_gaps(db, "USDMXN_otc", "2026-12-01", big, 100)
    _load_today_with_gaps(db, "EURUSD_otc", "2026-12-01",
                          frozenset(), 200)
    db.set_state("backfill_done", "true")
    db.set_state("backfill_window", "full-day")
    db.set_state("last_backfill", utc_iso(now))
    calls = []
    orig = collector.run_catch_up

    async def _counting_catch_up(*args, **kwargs):
        calls.append(1)
        return {"started": True, "needed": True, "complete": True,
                "passes": 1, "candles_inserted": 0}

    collector.run_catch_up = _counting_catch_up
    real_now = collector.dhaka_now
    collector.dhaka_now = lambda: now
    try:
        _run_loop(db, lambda: FakeSession(now=collector.dhaka_now()),
                  _DriveSleep(advance_to=None, yields=60, stop_on=3))
    finally:
        collector.run_catch_up = orig
        collector.dhaka_now = real_now
    assert len(calls) >= 1, calls
    print("PASS Fix 56j) loop auto-starts catch-up when backfill done "
          f"+ big gaps (run_catch_up called {len(calls)}x)")


def main():
    test_fix56_no_gaps_stays_single_session()
    test_fix56_needed_threshold()
    test_fix56_sessions_split_by_collector()
    test_fix56_verify_and_fill()
    test_fix56_reverts_to_one_session()
    test_fix56_403_on_one_session_does_not_stop_others()
    test_fix56_429_rule_per_session()
    test_fix56_auto_trigger_condition()
    test_fix56_loop_does_not_auto_start_when_no_gaps()
    test_fix56_loop_auto_starts_when_gaps_big()
    print("ALL FIX 56 TESTS PASSED")


if __name__ == "__main__":
    main()
