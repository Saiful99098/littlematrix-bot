"""Fix 52 — FS days picker to 30 days + smart 30-day backfill
(the owner, 2026-11-30).

Run: python tests/test_fix_52.py

Why: more days of history makes the FS win% far more reliable.
9/10 = 90% pins the true win rate only to ~60-98%; 27/30 = 90%
pins it to ~74-97%. So the same 80-85% filter picks genuinely
stronger minutes. The change is deliberately SMALL: only the
picker (handlers) and the backfill (collector) change — the signal
engines, Checker, Backtest Lab, AI Signal and Auto Live are
untouched, and the FS path already accepted any `days` value
(recent_completed_dates probes backwards with has_date()).

Fix:
- Picker (db mode): 1-10 as before, plus a 15/20/25/30 row;
  text says "up to the last 30 full days".
- config.BACKFILL_DAYS default 5 -> 30 (.env.example too).
- Backfill: _backfill_seconds_back — an asset missing ANY old
  day in the window fetches the FULL span (the plain tail only
  reaches back to its last stored candle, so its old gap would
  never fill); an asset complete for old days fetches just the
  recent tail. Complete assets are still skipped outright
  (_asset_backfill_complete) and the loop still runs the backfill
  at most once a day, so a re-run never re-fetches 30 days.

Tests:
a) picker offers 1-30, rows valid, tapping 15/20/25/30 stores it.
b) backfill_dates(30) = 30 dates; BACKFILL_DAYS default is 30.
c) _backfill_seconds_back: full span when old days missing,
   tail only when old days complete.
d) end-to-end: 10-day DB + 30-day backfill fills the 20 old days;
   a second run inserts 0.
e) FS generation with fs_days=30 runs and returns a valid signal
   text (engines handle 30 days).
"""
from __future__ import annotations

import asyncio
import sys
import time
from datetime import datetime, timedelta
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
sys.path.insert(0, str(Path(__file__).resolve().parent))

from tests.synthetic_data import force_candle, make_day, to_raw  # noqa: E402
from tests.test_collector_db import FakeSession  # noqa: E402
from tests.test_fix_33 import Ctx  # noqa: E402
from tests.test_fixes_13_21 import (  # noqa: E402
    FakeContext, FakeQuery, _drive, _last_buttons, _setup,
    _setup_users, _tmp_db)

from bot import collector, config, handlers  # noqa: E402
from bot.candles_db import DHAKA  # noqa: E402
from bot.collector import (  # noqa: E402
    _backfill_seconds_back, backfill_dates, day_window_utc,
    fetch_seconds_back, rows_from_raw, run_backfill)


def test_fix52_picker_offers_30_days():
    """Db-mode picker: 1-5 on row 1, 6-10 on row 2, 11-15 on row 3,
    16-20 on row 4, 21-25 on row 5, 26-30 on row 6, Back on row 7;
    text says 'last 30 full days'. Tapping 13 / 27 stores the
    count and moves on to the win-% prompt (same as the old
    1-10 taps). Fix 59: every day 1-30 has its own button now
    (the old 15/20/25/30 row is gone)."""
    db, tmp = _tmp_db()
    restore = _setup(db)
    restore_users = _setup_users()
    try:
        ctx = FakeContext()
        q = FakeQuery("menu_futures")
        asyncio.run(handlers._show_futures_days_question(q, ctx))
        by_cb = {b.callback_data: b for b in _last_buttons(q)}
        for n in range(1, 31):
            assert f"fs_days_{n}" in by_cb, by_cb
        rows = [[b.callback_data for b in row]
                for row in q.markups[-1].inline_keyboard]
        assert rows[0] == [f"fs_days_{n}" for n in (1, 2, 3, 4, 5)], rows
        assert rows[1] == [f"fs_days_{n}" for n in (6, 7, 8, 9, 10)], rows
        assert rows[2] == [f"fs_days_{n}" for n in (11, 12, 13, 14, 15)], rows
        assert rows[3] == [f"fs_days_{n}" for n in (16, 17, 18, 19, 20)], rows
        assert rows[4] == [f"fs_days_{n}" for n in (21, 22, 23, 24, 25)], rows
        assert rows[5] == [f"fs_days_{n}" for n in (26, 27, 28, 29, 30)], rows
        assert rows[6] == ["menu_main"], rows
        assert "last 30 full days" in q.texts[-1], q.texts[-1]
        for n in (13, 27):
            asyncio.run(handlers._show_futures_days_question(q, ctx))
            _drive(ctx, q, f"fs_days_{n}")
            assert ctx.user_data["fs_days"] == n, ctx.user_data
            assert "Win rate filter" in q.texts[-1], q.texts[-1]
            assert ctx.user_data["flow"] == "futures_pct", ctx.user_data
    finally:
        restore_users()
        restore()
    print("PASS Fix 52a) picker offers 1-30 days (rows 1-5, 6-10, "
          "11-15, 16-20, 21-25, 26-30); tapping 13/27 stores it")


def test_fix52_backfill_dates_30():
    """backfill_dates(30) = 30 consecutive completed days, newest
    first; the BACKFILL_DAYS default (no env override) is 30."""
    now = datetime(2026, 11, 25, 12, 0, tzinfo=DHAKA)
    dates = backfill_dates(30, now)
    assert len(dates) == 30, dates
    assert dates[0] == "2026-11-24", dates
    assert dates[-1] == "2026-10-26", dates
    for i in range(29):
        assert (datetime.strptime(dates[i], "%Y-%m-%d")
                - datetime.strptime(dates[i + 1], "%Y-%m-%d")) == timedelta(days=1), dates
    for d in dates:
        start, end = day_window_utc(d)
        assert (end - start) == timedelta(hours=24), d
    assert config.BACKFILL_DAYS == 30, config.BACKFILL_DAYS
    print("PASS Fix 52b) backfill_dates(30) = 30 consecutive completed "
          "days (2026-11-24..2026-10-26); BACKFILL_DAYS default 30")


def _load_asset_days(db, asset, date_strs, seed_base=100, up_to=None):
    """Load full synthetic days for `asset`; the LAST date may be cut
    at `up_to` (HH:MM) to simulate a partial today."""
    for di, ds in enumerate(date_strs):
        day = make_day(asset, ds, seed=seed_base + di)
        if up_to is not None and di == len(date_strs) - 1:
            day = [c for c in day if c["hhmm"] <= up_to]
        db.insert_candles(asset, rows_from_raw(to_raw(day)))


def test_fix52_backfill_span_missing_old_days():
    """_backfill_seconds_back: an asset with recent data but missing
    OLD days gets the FULL span (the plain tail would only fetch
    minutes and its old gap would never fill); an asset complete
    for old days gets just the recent tail."""
    db, tmp = _tmp_db()
    now = datetime(2026, 11, 25, 12, 0, tzinfo=DHAKA)
    dates = backfill_dates(30, now)
    oldest_start, _ = day_window_utc(dates[-1])
    full = fetch_seconds_back(oldest_start, now)
    # Asset A: recent 10 days + today to 12:00, the 20 old days
    # missing — must get the full span (~30.5 days of seconds).
    recent = dates[:10]  # 2026-11-24 .. 2026-11-15
    _load_asset_days(db, "AAA_otc", recent + ["2026-11-25"],
                     seed_base=100, up_to="12:00")
    assert db.count_candles("AAA_otc", "2026-10-26") == 0
    got_a = _backfill_seconds_back(db, "AAA_otc", dates, oldest_start, now)
    assert got_a == full, (got_a, full)
    # Asset B: all 30 old days complete, today only to 06:00 —
    # only the tail is needed (last candle 06:00 -> now 12:00
    # = 6h10m = 22,200 s).
    _load_asset_days(db, "BBB_otc", dates + ["2026-11-25"],
                     seed_base=300, up_to="06:00")
    assert db.count_candles("BBB_otc", "2026-10-26") == 1440
    got_b = _backfill_seconds_back(db, "BBB_otc", dates, oldest_start, now)
    assert 20000 <= got_b <= 24000, got_b
    print(f"PASS Fix 52c) backfill span: missing old days -> full span "
          f"({got_a}s); old days complete -> tail only ({got_b}s)")


def test_fix52_backfill_fills_old_gap():
    """End-to-end (fake session): a 10-day DB (the pre-Fix-52
    state) + a 30-day backfill fills exactly the 20 missing old
    days; a second 30-day run inserts 0 (smart skip)."""
    db, tmp = _tmp_db()
    now = datetime(2026, 11, 25, 12, 0, tzinfo=DHAKA)
    done, total10 = asyncio.run(
        run_backfill(db, FakeSession(now=now), days=10, now=now))
    assert total10 == 2 * (10 * 1440 + 721), total10
    assert db.count_candles("USDMXN_otc", "2026-10-26") == 0
    done, total30 = asyncio.run(
        run_backfill(db, FakeSession(now=now), days=30, now=now))
    assert total30 == 2 * 20 * 1440, total30
    assert db.count_candles("USDMXN_otc", "2026-10-26") == 1440
    assert db.count_candles("EURUSD_otc", "2026-10-26") == 1440
    assert len(db.get_dates()) == 31, db.get_dates()  # 30 + today
    done2, total2 = asyncio.run(
        run_backfill(db, FakeSession(now=now), days=30, now=now))
    assert total2 == 0, total2
    print("PASS Fix 52d) 30-day backfill fills the 20 missing old days "
          f"({total30} new) and a re-run inserts 0")


def _seed_30d_with_pattern(db, assets, dates):
    """3 assets x 30 days via make_day, with a persistent pattern
    forced in: AAA 09:00 CALL on 27/30 days, BBB 10:00 PUT on
    27/30, CCC 11:00 CALL on 24/30. The forced days alone guarantee
    win_rate >= 80% for each (27/30 = 90%, 24/30 = 80%), so the
    80% filter MUST find all three — this proves the 30-day
    majority vote works end to end. (On unforced random data only
    ~2 minutes in 3 assets pass 80% over 30 days by chance, which
    is correct statistics, not a bug — real data has persistent
    patterns, random data does not.)"""
    forced = {"AAA_otc": ("09:00", "CALL", 27),
              "BBB_otc": ("10:00", "PUT", 27),
              "CCC_otc": ("11:00", "CALL", 24)}
    for ai, asset in enumerate(assets):
        hhmm, direction, n_force = forced[asset]
        for di, ds in enumerate(dates):
            day = make_day(asset, ds, seed=500 + ai * 37 + di)
            if di < n_force:
                force_candle(day, hhmm, direction)
            db.insert_candles(asset, rows_from_raw(to_raw(day)))


def test_fix52_fs_days_30_runs():
    """The engines accept 30 days: seed 3 assets x 30 days (dates
    relative to real today, so the test never goes stale) with a
    forced persistent pattern, and run the real FS path with
    fs_days=30, 80% — the three forced signals must be found."""
    today = datetime.now(DHAKA).date()
    dates = [(today - timedelta(days=i)).strftime("%Y-%m-%d")
             for i in range(1, 31)]
    db, tmp = _tmp_db()
    assets = ["AAA_otc", "BBB_otc", "CCC_otc"]
    _seed_30d_with_pattern(db, assets, dates)
    assert db.recent_completed_dates(30) == sorted(dates), (
        db.recent_completed_dates(30))
    restore = _setup(db)
    try:
        ctx = Ctx({"fs_asset": "ALL", "fs_days": 30,
                   "fs_mode": "OTC FS", "fs_pct": 80})
        t0 = time.monotonic()
        text = asyncio.run(
            handlers._compute_futures_text(ctx, "00:00", "23:59"))
        dt = time.monotonic() - t0
        assert "<code>AAA-OTC,09:00 M1 CALL</code>" in text, text[:1500]
        assert "<code>BBB-OTC,10:00 M1 PUT</code>" in text, text[:1500]
        # Fix 65: CCC 11:00 (forced 24/30 = 80% M1) is NO LONGER
        # in the capped list — its MTG1 win% is 95% sel / 100%
        # val (it PASSES the gates), but hour 11 is flood-filled
        # with background slots at val 100% / sel 100%, and the
        # 6/hour cap displaces it. The 30-day vote itself still
        # works — verified directly on the stats below instead
        # of through the capped list.
        from bot.signal_engine import (  # noqa: E402
            split_validation_dates, win_rate_from_stats)
        sel_d, val_d = split_validation_dates(dates)
        st_sel = db.get_minute_stats(
            ["CCC_otc"], sel_d, "00:00", "23:59")["CCC_otc"]["11:00"]
        st_val = db.get_minute_stats(
            ["CCC_otc"], val_d, "00:00", "23:59")["CCC_otc"]["11:00"]
        sel_wr, _v = win_rate_from_stats(st_sel, "CALL")
        val_wr, _v = win_rate_from_stats(st_val, "CALL")
        assert sel_wr >= 0.80 and val_wr >= 0.70, (sel_wr, val_wr)
        print(f"PASS Fix 52e) FS with 30 days finds the forced pattern: "
              f"3 assets x 30 days, 80%, {text.count('<code>')} signals "
              f"in {dt:.2f}s (CCC 11:00 MTG1 sel {sel_wr:.0%} / val "
              f"{val_wr:.0%} — passes the gates, cap-displaced in "
              f"hour 11 by the MTG1 flood)")
    finally:
        restore()


def main():
    test_fix52_picker_offers_30_days()
    test_fix52_backfill_dates_30()
    test_fix52_backfill_span_missing_old_days()
    test_fix52_backfill_fills_old_gap()
    test_fix52_fs_days_30_runs()
    print("ALL FIX 52 TESTS PASSED")


if __name__ == "__main__":
    main()
