"""Fix 55 — startup backfill must not block the 30-min incremental
collector + today gap-fill after the backfill (the owner, 2026-12-01).

Run: python tests/test_fix_55.py

Why: at startup the backfill was `await`ed BEFORE the 30-min loop,
so after the 2026-12-01 00:13 deploy the 30-day backfill (6-10
hours) blocked the incremental collector entirely — Bot Status
Last collection stayed at 2026-11-30 23:46:46 and every asset grew
the same live-stream disconnect gaps (00:20-00:27, 03:37-03:42,
05:35, 06:33-06:37, 07:03-07:08, 08:45, 09:00, 09:30). And
run_incremental only fetches the last 30+10 min, so it never fills
OLD gaps. Fix 55: the startup backfill runs as a background task
(reusing Fix 53's _auto_backfill_runner + guard), the incremental
loop starts at once, and after any successful backfill today's
gaps are filled too (reusing fill_gaps()).

Tests:
a) [Fix 58] loop runs the incremental with NO startup backfill
   (the startup backfill is gone — the loop never calls
   run_backfill).
b) [Fix 58] loop starts NO backfill across cycles (no guard
   needed anymore).
c) [Fix 58] loop runs NO post-backfill today gap-fill — the
   seeded gaps stay for the separate worker (Fix 58g).
d) [Fix 58] 429 rule on the incremental (rest, retry once),
   run_backfill never called (its 429 rule moved to the worker).
e) incremental collector still fetches the recent window (no
   regression): last_collection updates, no backfill started.
"""
from __future__ import annotations

import sys
from datetime import datetime, timedelta
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
sys.path.insert(0, str(Path(__file__).resolve().parent))

from tests.synthetic_data import make_day, to_raw  # noqa: E402
from tests.test_collector_db import FakeSession  # noqa: E402
from tests.test_collector_db import _tmp_db as _tmp_collector_db  # noqa: E402
from tests.test_fix_52 import _load_asset_days  # noqa: E402
from tests.test_fix_53 import (  # noqa: E402
    _BlockingSession, _DriveSleep, _run_loop)

from bot import collector  # noqa: E402
from bot.candles_db import DHAKA, utc_iso  # noqa: E402
from bot.collector import rows_from_raw  # noqa: E402


def _counting(fn):
    """Wrap a collector coroutine to count calls (delegates)."""
    calls = []

    async def _wrapper(*args, **kwargs):
        calls.append(1)
        return await fn(*args, **kwargs)

    return calls, _wrapper


def test_fix55_loop_runs_incremental_while_backfill_blocked():
    """a) [Fix 58] No startup backfill anymore: the loop runs the
    incremental on schedule and never calls run_backfill — even
    with the backfill not done today (the old code launched one
    as a background task here)."""
    db = _tmp_collector_db()
    now = datetime(2026, 12, 1, 10, 0, tzinfo=DHAKA)
    db.set_state("backfill_done", "false")
    db.set_state("last_backfill", utc_iso(now - timedelta(days=1)))
    bf_calls, bf_wrapped = _counting(collector.run_backfill)
    inc_calls, inc_wrapped = _counting(collector.run_incremental)
    orig_bf, orig_inc = collector.run_backfill, collector.run_incremental
    collector.run_backfill, collector.run_incremental = bf_wrapped, inc_wrapped
    real_now = collector.dhaka_now
    collector.dhaka_now = lambda: now
    try:
        _run_loop(db, lambda: _BlockingSession(now=collector.dhaka_now()),
                  _DriveSleep(advance_to=None, yields=10, stop_on=3))
    finally:
        collector.run_backfill, collector.run_incremental = orig_bf, orig_inc
        collector.dhaka_now = real_now
    assert len(bf_calls) == 0, bf_calls
    assert len(inc_calls) >= 1, inc_calls
    print("PASS Fix 55a) [Fix 58] loop runs the incremental with NO "
          f"startup backfill (run_backfill={len(bf_calls)}, "
          f"run_incremental={len(inc_calls)})")


def test_fix55_loop_starts_only_one_startup_backfill():
    """b) [Fix 58] No backfill guard needed anymore: across several
    incremental cycles the loop starts NO backfill at all."""
    db = _tmp_collector_db()
    now = datetime(2026, 12, 1, 10, 0, tzinfo=DHAKA)
    db.set_state("backfill_done", "false")
    db.set_state("last_backfill", utc_iso(now - timedelta(days=1)))
    bf_calls, bf_wrapped = _counting(collector.run_backfill)
    inc_calls, inc_wrapped = _counting(collector.run_incremental)
    orig_bf, orig_inc = collector.run_backfill, collector.run_incremental
    collector.run_backfill, collector.run_incremental = bf_wrapped, inc_wrapped
    real_now = collector.dhaka_now
    collector.dhaka_now = lambda: now
    try:
        _run_loop(db, lambda: _BlockingSession(now=collector.dhaka_now()),
                  _DriveSleep(advance_to=None, yields=10, stop_on=5))
    finally:
        collector.run_backfill, collector.run_incremental = orig_bf, orig_inc
        collector.dhaka_now = real_now
    assert len(bf_calls) == 0, bf_calls
    assert len(inc_calls) >= 2, inc_calls
    print("PASS Fix 55b) [Fix 58] loop starts NO backfill across "
          f"cycles (run_backfill={len(bf_calls)}, "
          f"run_incremental={len(inc_calls)})")


class _GapDroppingSession(FakeSession):
    """FakeSession that drops the gap minutes on LARGE-span fetches
    (the backfill) but returns them on small spans (the today
    gap-fill / incremental) — so only the today gap-fill can heal
    the seeded gaps."""

    def __init__(self, drop_minute_indices, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self._drop = set(drop_minute_indices)

    async def fetch_asset_span(self, asset, seconds_back):
        rows = await super().fetch_asset_span(asset, seconds_back)
        if int(seconds_back) > 86400:
            rows = [r for r in rows
                    if int(r["time"]) // 60 not in self._drop]
        return rows


def _minute_index(dt):
    return int(dt.timestamp()) // 60


def _load_today_with_gaps(db, asset, date_str, gap_hhmms, seed_base=100):
    """Load today 00:00-12:00 for `asset`, minus the gap minutes."""
    day = make_day(asset, date_str, seed=seed_base)
    day = [c for c in day
           if c["hhmm"] <= "12:00" and c["hhmm"] not in gap_hhmms]
    db.insert_candles(asset, rows_from_raw(to_raw(day)))


def test_fix55_today_gap_fill_after_backfill():
    """c) [Fix 58] The loop NO LONGER runs a post-backfill today
    gap-fill (there is no backfill anymore): the seeded gaps
    (00:20-00:27, 03:37-03:42) stay missing after the loop runs —
    only the separate worker (Fix 58g) heals them now. The
    incremental still runs (recent window only)."""
    db = _tmp_collector_db()
    now = datetime(2026, 12, 1, 12, 0, tzinfo=DHAKA)  # Tuesday
    today_str = "2026-12-01"
    gap_hhmms = {f"00:{m:02d}" for m in range(20, 28)} | \
        {f"03:{m:02d}" for m in range(37, 43)}  # 00:20-00:27, 03:37-03:42
    assets = ("USDMXN_otc", "EURUSD_otc")
    recent = [(now - timedelta(days=i)).strftime("%Y-%m-%d")
              for i in range(1, 11)]  # 2026-11-30..21
    for asset in assets:
        _load_asset_days(db, asset, recent, seed_base=100)
        _load_today_with_gaps(db, asset, today_str, gap_hhmms,
                              seed_base=200)
    # Today seeded 00:00-12:00 (721 min) minus the 14 gap minutes.
    for asset in assets:
        assert db.count_candles(asset, today_str) == 721 - 14, \
            db.count_candles(asset, today_str)
    db.set_state("backfill_done", "false")
    db.set_state("last_backfill", utc_iso(now - timedelta(days=1)))
    fg_calls, fg_wrapped = _counting(collector.fill_gaps)
    inc_calls, inc_wrapped = _counting(collector.run_incremental)
    orig_fg, orig_inc = collector.fill_gaps, collector.run_incremental
    collector.fill_gaps, collector.run_incremental = fg_wrapped, inc_wrapped
    real_now = collector.dhaka_now
    collector.dhaka_now = lambda: now
    try:
        _run_loop(
            db,
            lambda: FakeSession(now=collector.dhaka_now()),
            _DriveSleep(advance_to=None, yields=10, stop_on=3))
    finally:
        collector.fill_gaps, collector.run_incremental = orig_fg, orig_inc
        collector.dhaka_now = real_now
    assert len(fg_calls) == 0, fg_calls
    assert len(inc_calls) >= 1, inc_calls
    for asset in assets:
        # Gaps still missing (the incremental only covers the
        # recent 40 minutes, not 00:20-00:27 / 03:37-03:42).
        assert db.count_candles(asset, today_str) == 721 - 14, \
            (asset, db.count_candles(asset, today_str))
        times = {r["time"] for r in db.get_candles(asset, today_str)}
        for hhmm in gap_hhmms:
            h, m = hhmm.split(":")
            ts = int(datetime(2026, 12, 1, int(h), int(m),
                              tzinfo=DHAKA).timestamp())
            assert ts not in times, (asset, hhmm)
    print("PASS Fix 55c) [Fix 58] loop runs NO post-backfill "
          "gap-fill (fill_gaps called 0x, seeded gaps stay missing "
          "for the separate worker)")


def test_fix55_backfill_429_retries_once_then_stops():
    """d) [Fix 58] 429 rule on the incremental, no backfill: the
    loop's incremental hits 429, rests, retries once — and
    run_backfill is never called (the backfill 429 rule moved to
    the separate worker, Fix 58d)."""
    db = _tmp_collector_db()
    now = datetime(2026, 12, 1, 10, 0, tzinfo=DHAKA)
    db.set_state("backfill_done", "false")
    db.set_state("last_backfill", utc_iso(now - timedelta(days=1)))
    bf_calls, bf_wrapped = _counting(collector.run_backfill)
    inc_calls, inc_wrapped = _counting(collector.run_incremental)
    orig_bf, orig_inc = collector.run_backfill, collector.run_incremental
    collector.run_backfill, collector.run_incremental = bf_wrapped, inc_wrapped
    real_now = collector.dhaka_now
    collector.dhaka_now = lambda: now
    try:
        _run_loop(db, lambda: FakeSession(raise_429=True,
                                          now=collector.dhaka_now()),
                  _DriveSleep(advance_to=None, yields=10, stop_on=8))
    finally:
        collector.run_backfill, collector.run_incremental = orig_bf, orig_inc
        collector.dhaka_now = real_now
    assert len(bf_calls) == 0, bf_calls
    assert len(inc_calls) >= 2, inc_calls
    print("PASS Fix 55d) [Fix 58] incremental 429 -> rest, retry "
          f"once (run_backfill={len(bf_calls)}, "
          f"run_incremental={len(inc_calls)})")


def test_fix55_incremental_still_fetches_recent_window():
    """e) No regression: with the backfill already done today, the
    loop still runs the incremental on schedule (last_collection
    updates, recent candles stored) and starts no backfill."""
    db = _tmp_collector_db()
    now = datetime(2026, 12, 1, 12, 0, tzinfo=DHAKA)
    db.set_state("backfill_done", "true")
    db.set_state("backfill_window", "full-day")
    db.set_state("last_backfill", utc_iso(now))
    bf_calls, bf_wrapped = _counting(collector.run_backfill)
    inc_calls, inc_wrapped = _counting(collector.run_incremental)
    orig_bf, orig_inc = collector.run_backfill, collector.run_incremental
    collector.run_backfill, collector.run_incremental = bf_wrapped, inc_wrapped
    real_now = collector.dhaka_now
    collector.dhaka_now = lambda: now
    try:
        _run_loop(db, lambda: FakeSession(now=collector.dhaka_now()),
                  _DriveSleep(advance_to=None, yields=10, stop_on=3))
    finally:
        collector.run_backfill, collector.run_incremental = orig_bf, orig_inc
        collector.dhaka_now = real_now
    assert len(bf_calls) == 0, bf_calls
    assert len(inc_calls) >= 1, inc_calls
    assert db.get_state("last_collection"), "last_collection not set"
    assert db.count_total() > 0, "incremental stored nothing"
    print("PASS Fix 55e) incremental still fetches the recent window "
          f"(run_backfill={len(bf_calls)}, run_incremental="
          f"{len(inc_calls)}, {db.count_total()} candles, "
          "last_collection set)")


def main():
    test_fix55_loop_runs_incremental_while_backfill_blocked()
    test_fix55_loop_starts_only_one_startup_backfill()
    test_fix55_today_gap_fill_after_backfill()
    test_fix55_backfill_429_retries_once_then_stops()
    test_fix55_incremental_still_fetches_recent_window()
    print("ALL FIX 55 TESTS PASSED")


if __name__ == "__main__":
    main()
