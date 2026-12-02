"""Fix 53 — daily auto-backfill after midnight Dhaka + Backtest Lab
days picker to 30 (the owner, 2026-11-30).

Run: python tests/test_fix_53.py

Why: the backfill ran ONLY on bot startup, never on a daily timer.
Fix 52's 30-day backfill was SKIPPED on deploy #7 (2026-11-30
~22:43) because it had already run that day at 10:00 (5-day
setting) and BACKFILL_WINDOW ("full-day") did not change — and the
date changing to midnight did not trigger it either (the 30-min
loop only runs the incremental collector). So the old 20 days
never filled until the next restart. Fix 53 adds a daily check
to the loop: after midnight Dhaka, if the backfill has not run
today, the bot starts it by itself as a background task (the
incremental runs keep going, never blocked), fetching only the
missing dates (Fix 52's smart skip). 429: rest 10 min, retry
once, stop until tomorrow. At most one auto-backfill at a time;
a failed run is not retried until tomorrow.

Also (scope addition): Backtest Lab (Signal Filter) days picker
1-10 -> 1-30 (15/20/25/30 row, same as the FS picker); the
handler already accepted any N and the filter has no day cap
(_win_rate_and_pattern just takes the last N dates).

Tests:
a) _backfill_already_done_today: True when last_backfill is today,
   False when yesterday / missing / window changed / not done.
b) [Fix 58] loop NEVER triggers an auto-backfill when the date
   changes to tomorrow mid-run (the daily auto-backfill moved to
   the separate worker, bot/backfill_worker.py).
c) loop does NOT trigger when last_backfill is today.
d) [Fix 58] loop starts NO auto-backfill across cycles.
e) [Fix 58] loop leaves the missing old days alone (only the
   incremental runs; the worker fills them — see Fix 58e).
f) Backtest Lab picker offers 1-30; tapping 15/20/25/30 stores it.
"""
from __future__ import annotations

import asyncio
import sys
import tempfile
from datetime import datetime, timedelta, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
sys.path.insert(0, str(Path(__file__).resolve().parent))

from tests.synthetic_data import make_day, to_raw  # noqa: E402
from tests.test_collector_db import FakeSession  # noqa: E402
from tests.test_collector_db import _tmp_db as _tmp_collector_db  # noqa: E402
from tests.test_fix_52 import _load_asset_days  # noqa: E402
from tests.test_fixes_13_21 import _setup_users  # noqa: E402
from tests.test_multiselect import (  # noqa: E402
    FakeContext, FakeQuery, _drive, _send_text, _setup, _tmp_db)

from bot import collector  # noqa: E402
from bot.candles_db import DHAKA, utc_iso  # noqa: E402
from bot.collector import _backfill_already_done_today, rows_from_raw  # noqa: E402


class _StopLoop(Exception):
    pass


def _dhaka_date_of(utc_iso_str):
    """Dhaka date of a stored UTC 'YYYY-MM-DD HH:MM:SS' string.

    last_backfill is stored as UTC, so the raw [:10] is the UTC
    date — for 00:00-06:00 Dhaka that is the previous day. Tests
    must compare Dhaka dates, not the raw prefix.
    """
    dt = datetime.strptime(utc_iso_str, "%Y-%m-%d %H:%M:%S").replace(
        tzinfo=timezone.utc)
    return dt.astimezone(DHAKA).strftime("%Y-%m-%d")


def test_fix53_backfill_due_check():
    """_backfill_already_done_today: True only when done + window
    matches + last_backfill is today (Dhaka date)."""
    db = _tmp_collector_db()
    now = datetime(2026, 11, 25, 12, 0, tzinfo=DHAKA)
    assert _backfill_already_done_today(db, now) is False
    db.set_state("backfill_done", "true")
    db.set_state("backfill_window", "full-day")
    db.set_state("last_backfill", utc_iso(now))
    assert _backfill_already_done_today(db, now) is True
    db.set_state("last_backfill", utc_iso(now - timedelta(days=1)))
    assert _backfill_already_done_today(db, now) is False
    db.set_state("last_backfill", utc_iso(now))
    db.set_state("backfill_window", "half-day")
    assert _backfill_already_done_today(db, now) is False
    db.set_state("backfill_window", "full-day")
    db.set_state("backfill_done", "false")
    assert _backfill_already_done_today(db, now) is False
    # Midnight window (the bug Fix 53 fixes): a backfill that ran
    # at 00:30 Dhaka is stored as 18:30 UTC the day before — its
    # raw [:10] is "yesterday", but in Dhaka terms it ran today,
    # so the check must still say True (else the auto-backfill
    # would re-trigger every 30 min from midnight to 06:00).
    late = datetime(2026, 11, 26, 0, 30, tzinfo=DHAKA)
    db.set_state("backfill_done", "true")
    db.set_state("backfill_window", "full-day")
    db.set_state("last_backfill", utc_iso(late))
    assert utc_iso(late)[:10] == "2026-11-25", utc_iso(late)
    assert _backfill_already_done_today(
        db, datetime(2026, 11, 26, 1, 0, tzinfo=DHAKA)) is True
    print("PASS Fix 53a) _backfill_already_done_today: today=True, "
          "yesterday/window-changed/not-done=False; midnight window "
          "(00:30 Dhaka stored as prev-day UTC) still counts as done")


class _DriveSleep:
    """Fake sleep for collector_loop: on the first call, advance the
    frozen clock to `advance_to` (past midnight); sleep `yields`
    x 0.05s per call so background tasks run; raise _StopLoop on
    call >= `stop_on`.

    Real time (not just zero-yields): the background auto-backfill
    awaits asyncio.sleep(1) between batches, so zero-yields alone
    would never let it finish before the loop is stopped."""

    def __init__(self, advance_to=None, yields=40, stop_on=2):
        self.calls = 0
        self.advance_to = advance_to
        self.yields = yields
        self.stop_on = stop_on

    async def __call__(self, seconds):
        self.calls += 1
        if self.calls == 1 and self.advance_to is not None:
            collector.dhaka_now = lambda: self.advance_to
        for _ in range(self.yields):
            await asyncio.sleep(0.05)
        if self.calls >= self.stop_on:
            raise _StopLoop


def _run_loop(db, session_factory, sleep):
    """Run collector_loop until the fake sleep stops it."""
    try:
        asyncio.run(collector.collector_loop(
            db=db, session_factory=session_factory, sleep=sleep))
    except _StopLoop:
        pass
    else:
        raise AssertionError("loop ended without the fake sleep stopping it")


def test_fix53_loop_triggers_auto_backfill_after_midnight():
    """Fix 58: the loop NEVER triggers an auto-backfill anymore —
    not even when the date changes mid-run. Startup skips
    (last_backfill is today), the clock advances past midnight,
    and the next cycles run only the incremental; last_backfill
    stays yesterday. (The daily auto-backfill moved to the
    separate worker, bot/backfill_worker.py.)"""
    db = _tmp_collector_db()
    today = datetime(2026, 11, 25, 23, 30, tzinfo=DHAKA)
    tomorrow = datetime(2026, 11, 26, 0, 30, tzinfo=DHAKA)
    db.set_state("backfill_done", "true")
    db.set_state("backfill_window", "full-day")
    db.set_state("last_backfill", utc_iso(today))
    calls = []
    orig = collector.run_backfill

    async def _counting(*args, **kwargs):
        calls.append(1)
        return await orig(*args, **kwargs)

    collector.run_backfill = _counting
    real_now = collector.dhaka_now
    collector.dhaka_now = lambda: today
    try:
        _run_loop(db, lambda: FakeSession(now=collector.dhaka_now()),
                  _DriveSleep(advance_to=tomorrow, yields=10, stop_on=3))
    finally:
        collector.run_backfill = orig
        collector.dhaka_now = real_now
    assert calls == [], calls
    last_bf = db.get_state("last_backfill")
    assert last_bf and _dhaka_date_of(last_bf) == "2026-11-25", last_bf
    print("PASS Fix 53b) [Fix 58] loop does NOT trigger an "
          "auto-backfill after midnight (run_backfill called 0 "
          "times, last_backfill still 2026-11-25)")


def test_fix53_loop_does_not_trigger_when_done_today():
    """When last_backfill is today, the loop never calls
    run_backfill — neither at startup nor from the daily check."""
    db = _tmp_collector_db()
    now = datetime(2026, 11, 25, 12, 0, tzinfo=DHAKA)
    db.set_state("backfill_done", "true")
    db.set_state("backfill_window", "full-day")
    db.set_state("last_backfill", utc_iso(now))
    calls = []
    orig = collector.run_backfill

    async def _counting(*args, **kwargs):
        calls.append(1)
        return await orig(*args, **kwargs)

    collector.run_backfill = _counting
    real_now = collector.dhaka_now
    collector.dhaka_now = lambda: now
    try:
        _run_loop(db, lambda: FakeSession(now=collector.dhaka_now()),
                  _DriveSleep(advance_to=None, yields=10, stop_on=3))
    finally:
        collector.run_backfill = orig
        collector.dhaka_now = real_now
    assert calls == [], calls
    assert _dhaka_date_of(db.get_state("last_backfill")) == "2026-11-25"
    print("PASS Fix 53c) loop does NOT trigger the auto-backfill when "
          "last_backfill is today (run_backfill called 0 times)")


class _BlockingSession(FakeSession):
    """FakeSession whose LARGE-span fetches (the backfill) block on
    an event, while small spans (the 30-min incremental) return at
    once — so the auto-backfill starts but never finishes, letting
    the test prove the loop does not start a second one."""

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.go = asyncio.Event()

    async def fetch_asset_span(self, asset, seconds_back):
        if int(seconds_back) > 86400:
            await self.go.wait()
        return await super().fetch_asset_span(asset, seconds_back)


def test_fix53_loop_starts_only_one_auto_backfill():
    """Fix 58: there is no auto-backfill to guard anymore — while
    the date rolls over mid-run, the loop starts NO backfill at
    all (run_backfill called 0 times across cycles)."""
    db = _tmp_collector_db()
    today = datetime(2026, 11, 25, 23, 30, tzinfo=DHAKA)
    tomorrow = datetime(2026, 11, 26, 0, 30, tzinfo=DHAKA)
    db.set_state("backfill_done", "true")
    db.set_state("backfill_window", "full-day")
    db.set_state("last_backfill", utc_iso(today))
    calls = []
    orig = collector.run_backfill

    async def _counting(*args, **kwargs):
        calls.append(1)
        return await orig(*args, **kwargs)

    collector.run_backfill = _counting
    real_now = collector.dhaka_now
    collector.dhaka_now = lambda: today
    try:
        _run_loop(db, lambda: _BlockingSession(now=collector.dhaka_now()),
                  _DriveSleep(advance_to=tomorrow, yields=10, stop_on=3))
    finally:
        collector.run_backfill = orig
        collector.dhaka_now = real_now
    assert len(calls) == 0, calls
    print("PASS Fix 53d) [Fix 58] loop starts NO auto-backfill "
          "across cycles (run_backfill called 0 times)")


def test_fix53_auto_backfill_fills_only_missing_days():
    """Fix 58: the loop NO LONGER fills the missing old days — a
    10-day DB (2026-11-16..25) stays 10 days after midnight (the
    20 missing days are the separate worker's job now, covered
    by Fix 58e). Only the incremental runs (today 00:00-00:29,
    2*30 = 60 candles)."""
    db = _tmp_collector_db()
    today = datetime(2026, 11, 25, 23, 30, tzinfo=DHAKA)
    tomorrow = datetime(2026, 11, 26, 0, 30, tzinfo=DHAKA)
    seeded_dates = [(today - timedelta(days=i)).strftime("%Y-%m-%d")
                    for i in range(0, 10)]  # 2026-11-25..16
    for asset in ("USDMXN_otc", "EURUSD_otc"):
        _load_asset_days(db, asset, seeded_dates, seed_base=100)
    assert db.count_total() == 2 * 10 * 1440, db.count_total()
    db.set_state("backfill_done", "true")
    db.set_state("backfill_window", "full-day")
    db.set_state("last_backfill", utc_iso(today))
    calls = []
    orig = collector.run_backfill

    async def _counting(*args, **kwargs):
        calls.append(1)
        return await orig(*args, **kwargs)

    collector.run_backfill = _counting
    real_now = collector.dhaka_now
    collector.dhaka_now = lambda: today
    try:
        _run_loop(db, lambda: FakeSession(now=collector.dhaka_now()),
                  _DriveSleep(advance_to=tomorrow, yields=10, stop_on=3))
    finally:
        collector.run_backfill = orig
        collector.dhaka_now = real_now
    assert calls == [], calls
    assert _dhaka_date_of(db.get_state("last_backfill")) == "2026-11-25"
    assert db.count_candles("USDMXN_otc", "2026-10-27") == 0
    assert db.count_candles("USDMXN_otc", "2026-11-15") == 0
    assert len(db.get_dates()) == 11, db.get_dates()  # 10 seeded + today
    # Seeded 2*10*1440 = 28800; only the incremental adds today
    # 00:00-00:29 (2*30 = 60 — the still-forming 00:30 minute is
    # not stored). The 20 missing old days stay missing.
    assert db.count_total() == 28800 + 60, db.count_total()
    print("PASS Fix 53e) [Fix 58] loop leaves the 20 missing old "
          "days alone (only the incremental's 60 candles added); "
          "11 dates in DB")


def test_fix53_backtest_picker_offers_30_days():
    """Backtest Lab days picker: 1-5 on row 1, 6-10 on row 2,
    11-15 on row 3, 16-20 on row 4, 21-25 on row 5, 26-30 on
    row 6, Back on row 7. Tapping 13/27 stores it and asks for
    the win-% (the handler already accepted any N; the filter
    has no day cap). Fix 59: every day 1-30 has its own button
    now (the old 15/20/25/30 row is gone)."""
    db, tmp = _tmp_db()
    restore = _setup(db)
    restore_users = _setup_users()
    try:
        ctx = FakeContext()
        q = FakeQuery("menu_backtest")
        _drive(ctx, q, "menu_backtest")
        _drive(ctx, q, "backtest_mode_OTC")
        upd = _send_text(ctx, "BTCUSD-OTC,09:02 M1 CALL\n"
                              "BTCUSD-OTC,09:12 M1 CALL")
        kb = upd.message.markups[-1]
        rows = [[b.callback_data for b in row]
                for row in kb.inline_keyboard]
        assert rows[0] == ["backtest_days_1", "backtest_days_2",
                           "backtest_days_3", "backtest_days_4",
                           "backtest_days_5"], rows
        assert rows[1] == ["backtest_days_6", "backtest_days_7",
                           "backtest_days_8", "backtest_days_9",
                           "backtest_days_10"], rows
        assert rows[2] == ["backtest_days_11", "backtest_days_12",
                           "backtest_days_13", "backtest_days_14",
                           "backtest_days_15"], rows
        assert rows[3] == ["backtest_days_16", "backtest_days_17",
                           "backtest_days_18", "backtest_days_19",
                           "backtest_days_20"], rows
        assert rows[4] == ["backtest_days_21", "backtest_days_22",
                           "backtest_days_23", "backtest_days_24",
                           "backtest_days_25"], rows
        assert rows[5] == ["backtest_days_26", "backtest_days_27",
                           "backtest_days_28", "backtest_days_29",
                           "backtest_days_30"], rows
        assert rows[6] == ["menu_main"], rows
        for n in (13, 27):
            ctx2 = FakeContext()
            ctx2.user_data.update(
                {"backtest_lines": [{"asset": "BTCUSD-OTC",
                                     "hhmm": "09:02",
                                     "direction": "CALL"}],
                 "flow": "backtest_days"})
            q2 = FakeQuery(f"backtest_days_{n}")
            _drive(ctx2, q2, f"backtest_days_{n}")
            assert ctx2.user_data["backtest_days"] == n, n
            assert ctx2.user_data["flow"] == "backtest_pct", n
            assert "minimum win rate" in q2.texts[-1], q2.texts[-1]
            assert f"{n} day(s)" in q2.texts[-1], q2.texts[-1]
    finally:
        restore_users()
        restore()
    print("PASS Fix 53f) Backtest Lab picker offers 1-30 days "
          "(rows 1-5, 6-10, 11-15, 16-20, 21-25, 26-30); tapping "
          "13/27 stores it")


def main():
    test_fix53_backfill_due_check()
    test_fix53_loop_triggers_auto_backfill_after_midnight()
    test_fix53_loop_does_not_trigger_when_done_today()
    test_fix53_loop_starts_only_one_auto_backfill()
    test_fix53_auto_backfill_fills_only_missing_days()
    test_fix53_backtest_picker_offers_30_days()
    print("ALL FIX 53 TESTS PASSED")


if __name__ == "__main__":
    main()
