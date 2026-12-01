"""Fix 58 — move the 30-day backfill OUT of the main bot into a
separate collector (the owner, 2026-12-01).

Run: python tests/test_fix_58.py

Why: the backfill lived in the main bot (startup backfill, Fix 55;
daily auto-backfill after midnight Dhaka, Fix 53; loop auto-trigger
for Catch-Up Mode, Fix 56) and its heavy fetch/store batches kept
blocking the event loop — /start and buttons froze for minutes and
the live stream went silent (2026-12-01: 15:00, 15:55, 17:01),
even after the Fix 57 store throttle, because the FETCH still
blocks. Fix 58 removes every automatic backfill from the bot loop
(the loop runs ONLY the 30-min incremental from now on) and adds a
separate worker (bot/backfill_worker.py, run as a Render Cron Job)
that runs the same run_backfill() in its own process, own Quotex
login, same DB. The manual Catch-Up Mode button stays, with all 3
of its sessions.

Tests:
a) the loop starts with NO backfill task (backfill not done today).
b) a day rollover mid-run never triggers a backfill either.
c) the manual Catch-Up button/job still exists and its
   backfill-session path is intact (run_backfill runs on the
   backfill session).
d) the worker runs ONE backfill pass (days=30) and exits: run()
   calls run_backfill exactly once with days=30; main() returns
   0 on success, 1 when the run fails after its retry, 2 when
   there is no Quotex login.
e) the worker fills only missing days and skips complete days
   (a second run inserts 0).
f) the Fix 54 weekend skip applies in the worker (real-market
   Sat/Sun skipped, OTC fetched).
g) the worker fills TODAY's gaps BEFORE the backfill: a seeded
   mid-day hole today is healed by the gap-fill step (the
   backfill's large-span fetch drops those minutes, so only the
   gap-fill can heal them), and the backfill still runs after it.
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
from tests.test_fix_55 import (  # noqa: E402
    _GapDroppingSession, _load_today_with_gaps, _minute_index)
from tests.test_fix_57 import _SATURDAY, _TwoAssetSession  # noqa: E402

from bot import backfill_worker, collector, config, handlers  # noqa: E402
from bot.candles_db import DHAKA, utc_iso  # noqa: E402
from bot.collector import rows_from_raw  # noqa: E402
from bot.quotex_client import QuotexRateLimited  # noqa: E402


def _counting(fn):
    """Wrap a collector coroutine to count calls (delegates)."""
    calls = []

    async def _wrapper(*args, **kwargs):
        calls.append((args, kwargs))
        return await fn(*args, **kwargs)

    return calls, _wrapper


async def _no_sleep(seconds):
    """Injected sleep for run_catch_up / worker: instant."""
    return None


def _load_today_full(db, asset, date_str, seed_base=100):
    """Load today 00:00-12:00 for `asset` (721 minutes)."""
    day = make_day(asset, date_str, seed=seed_base)
    day = [c for c in day if c["hhmm"] <= "12:00"]
    db.insert_candles(asset, rows_from_raw(to_raw(day)))


def test_fix58_loop_starts_no_backfill():
    """a) No startup backfill anymore: with the backfill NOT done
    today, the loop starts and runs the incremental — run_backfill
    is never called (the old code started one here)."""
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
        _run_loop(db, lambda: FakeSession(now=collector.dhaka_now()),
                  _DriveSleep(advance_to=None, yields=10, stop_on=3))
    finally:
        collector.run_backfill, collector.run_incremental = orig_bf, orig_inc
        collector.dhaka_now = real_now
    assert len(bf_calls) == 0, bf_calls
    assert len(inc_calls) >= 1, inc_calls
    print("PASS Fix 58a) loop starts with NO backfill task "
          f"(run_backfill={len(bf_calls)}, "
          f"run_incremental={len(inc_calls)})")


def test_fix58_day_rollover_never_triggers_backfill():
    """b) No daily auto-backfill anymore: the clock rolls past
    midnight mid-run and the loop still never calls run_backfill
    — last_backfill stays yesterday, the incremental keeps going."""
    db = _tmp_collector_db()
    today = datetime(2026, 11, 25, 23, 30, tzinfo=DHAKA)
    tomorrow = datetime(2026, 11, 26, 0, 30, tzinfo=DHAKA)
    db.set_state("backfill_done", "true")
    db.set_state("backfill_window", "full-day")
    db.set_state("last_backfill", utc_iso(today))
    bf_calls, bf_wrapped = _counting(collector.run_backfill)
    inc_calls, inc_wrapped = _counting(collector.run_incremental)
    orig_bf, orig_inc = collector.run_backfill, collector.run_incremental
    collector.run_backfill, collector.run_incremental = bf_wrapped, inc_wrapped
    real_now = collector.dhaka_now
    collector.dhaka_now = lambda: today
    try:
        _run_loop(db, lambda: FakeSession(now=collector.dhaka_now()),
                  _DriveSleep(advance_to=tomorrow, yields=10, stop_on=3))
    finally:
        collector.run_backfill, collector.run_incremental = orig_bf, orig_inc
        collector.dhaka_now = real_now
    assert len(bf_calls) == 0, bf_calls
    assert len(inc_calls) >= 1, inc_calls
    assert db.get_state("last_backfill") == utc_iso(today), \
        db.get_state("last_backfill")
    print("PASS Fix 58b) day rollover never triggers a backfill "
          f"(run_backfill={len(bf_calls)}, "
          f"run_incremental={len(inc_calls)}, last_backfill "
          "still yesterday)")


def test_fix58_manual_catch_up_intact():
    """c) Manual Catch-Up still exists and its backfill-session
    path is intact: the admin dashboard still has the Catch-Up
    Mode button, _catch_up_job still exists, and run_catch_up
    still runs run_backfill on the backfill session (3 sessions,
    split by collector)."""
    # (1) Dashboard button + job wiring.
    stats = {"total": 1, "online": 1, "premium": 0, "free": 1}
    kb = handlers._admin_dashboard_keyboard(stats)
    callbacks = [b.callback_data for row in kb.inline_keyboard
                 for b in row]
    assert "admin_catch_up" in callbacks, callbacks
    assert hasattr(handlers, "_catch_up_job"), "no _catch_up_job"
    # (2) Backfill-session path through run_catch_up.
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
    roles = []

    def _role_counting(fn):
        async def _wrapper(*args, **kwargs):
            session = args[1] if len(args) > 1 else kwargs.get("session")
            roles.append(getattr(session, "_catch_up_role", None))
            return await fn(*args, **kwargs)
        return _wrapper

    orig_bf = collector.run_backfill
    collector.run_backfill = _role_counting(orig_bf)
    old_days = config.BACKFILL_DAYS
    config.BACKFILL_DAYS = 5
    real_now = collector.dhaka_now
    collector.dhaka_now = lambda: now
    try:
        result = asyncio.run(collector.run_catch_up(
            db, session_factory=lambda: FakeSession(now=now),
            now=now, sleep=_no_sleep, threshold_minutes=10))
    finally:
        collector.run_backfill = orig_bf
        config.BACKFILL_DAYS = old_days
        collector.dhaka_now = real_now
    assert result["started"] is True, result
    assert result["sessions_created"] == 3, result
    assert roles == ["backfill"], roles
    print("PASS Fix 58c) manual Catch-Up intact — dashboard button "
          "+ _catch_up_job present, run_backfill ran on the "
          "backfill session only")


def test_fix58_worker_runs_one_pass_and_exits():
    """d) The worker runs ONE backfill pass (days=30) and exits:
    run() calls run_backfill exactly once with days=30; main()
    returns 0 on success, 1 when the run fails after its retry,
    2 when there is no Quotex login."""
    # (1) run() calls run_backfill once with days=30.
    db = _tmp_collector_db()
    now = datetime(2026, 12, 1, 12, 0, tzinfo=DHAKA)
    bf_calls, bf_wrapped = _counting(collector.run_backfill)
    orig_bf = collector.run_backfill
    collector.run_backfill = bf_wrapped
    old_days = config.BACKFILL_DAYS
    config.BACKFILL_DAYS = 30
    orig_pause = collector.config.BACKFILL_BATCH_PAUSE_SECONDS
    collector.config.BACKFILL_BATCH_PAUSE_SECONDS = 0.05
    try:
        done, total = asyncio.run(backfill_worker.run(
            db, now=now,
            session_factory=lambda: FakeSession(now=now),
            sleep=_no_sleep))
    finally:
        collector.run_backfill = orig_bf
        config.BACKFILL_DAYS = old_days
        collector.config.BACKFILL_BATCH_PAUSE_SECONDS = orig_pause
    assert len(bf_calls) == 1, bf_calls
    assert bf_calls[0][1].get("days") == 30, bf_calls
    assert done == 2 and total > 0, (done, total)
    # (2) main() exit paths (fake db + fake run, no real login/DB).
    fake_db = _tmp_collector_db()
    orig_build = backfill_worker.build_db
    orig_run = backfill_worker.run
    orig_login = config.has_quotex_login
    backfill_worker.build_db = lambda: fake_db
    config.has_quotex_login = lambda: True
    try:
        async def _ok(_db, **kwargs):
            return (2, 100)

        backfill_worker.run = _ok
        assert backfill_worker.main([]) == 0, "success must exit 0"

        async def _fails(_db, **kwargs):
            raise QuotexRateLimited("Quotex temporarily blocked us (429).")

        backfill_worker.run = _fails
        assert backfill_worker.main([]) == 1, "failed run must exit 1"
    finally:
        backfill_worker.build_db = orig_build
        backfill_worker.run = orig_run
        config.has_quotex_login = orig_login
    config.has_quotex_login = lambda: False
    try:
        assert backfill_worker.main([]) == 2, "no login must exit 2"
    finally:
        config.has_quotex_login = orig_login
    print("PASS Fix 58d) worker runs ONE backfill pass (days=30); "
          "main() exits 0 / 1 / 2 (success / failed run / no login)")


def test_fix58_worker_skips_complete_days():
    """e) The worker fills only missing days and skips complete
    ones: a 10-day DB missing 5 days fills exactly those 5, and a
    second run inserts 0 (idempotent — never refetched)."""
    db = _tmp_collector_db()
    now = datetime(2026, 12, 1, 12, 0, tzinfo=DHAKA)
    window = [(now - timedelta(days=i)).strftime("%Y-%m-%d")
              for i in range(1, 11)]  # 2026-11-30..21
    for asset in ("USDMXN_otc", "EURUSD_otc"):
        _load_asset_days(db, asset, window[:5], seed_base=100)
        _load_today_full(db, asset, "2026-12-01", seed_base=200)
    assert db.count_total() == 2 * 5 * 1440 + 2 * 721, db.count_total()
    orig_pause = collector.config.BACKFILL_BATCH_PAUSE_SECONDS
    try:
        collector.config.BACKFILL_BATCH_PAUSE_SECONDS = 0.05
        before = db.count_total()
        done, total = asyncio.run(backfill_worker.run(
            db, days=10, now=now,
            session_factory=lambda: FakeSession(now=now),
            sleep=_no_sleep))
        # The returned `total` counts rows WRITTEN (re-written
        # rows count too — insert_candles upserts), so assert on
        # distinct DB rows instead: exactly the 5 missing days
        # were added, nothing else.
        assert db.count_total() - before == 2 * 5 * 1440, \
            (before, db.count_total())
        assert db.count_total() == 2 * 10 * 1440 + 2 * 721, db.count_total()
        done2, total2 = asyncio.run(backfill_worker.run(
            db, days=10, now=now,
            session_factory=lambda: FakeSession(now=now),
            sleep=_no_sleep))
        assert total2 == 0, total2  # second run: nothing missing
        assert done2 == 2, done2
        assert db.count_total() == 2 * 10 * 1440 + 2 * 721, db.count_total()
    finally:
        collector.config.BACKFILL_BATCH_PAUSE_SECONDS = orig_pause
    print("PASS Fix 58e) worker fills only the 5 missing days "
          f"({db.count_total() - before} new distinct candles), "
          "second run inserts 0")


def test_fix58_worker_weekend_skip():
    """f) The Fix 54 weekend skip applies in the worker: on a
    Saturday, a real-market asset (AUDJPY, weekdays full) is
    skipped and only the OTC asset fills."""
    db = _tmp_collector_db()
    weekdays = [(datetime(2026, 11, 23) + timedelta(days=i)).strftime("%Y-%m-%d")
                for i in range(5)]  # 2026-11-23..27, Mon-Fri
    _load_asset_days(db, "AUDJPY", weekdays, seed_base=100)
    assert db.count_total() == 5 * 1440, db.count_total()
    orig_pause = collector.config.BACKFILL_BATCH_PAUSE_SECONDS
    try:
        collector.config.BACKFILL_BATCH_PAUSE_SECONDS = 0.05
        done, total = asyncio.run(backfill_worker.run(
            db, days=5, now=_SATURDAY,
            session_factory=lambda: _TwoAssetSession(now=_SATURDAY),
            sleep=_no_sleep))
    finally:
        collector.config.BACKFILL_BATCH_PAUSE_SECONDS = orig_pause
    assert db.count_candles("AUDJPY", "2026-11-28") == 0, \
        "real-market asset fetched on a Saturday"
    assert db.count_total() == 5 * 1440 + 7921, db.count_total()
    assert total == 7921, total  # only the OTC asset stored anything
    print("PASS Fix 58f) weekend skip in the worker (AUDJPY skipped "
          "on Sat, EURUSD_otc filled 7921 candles)")


def test_fix58_worker_fills_today_gaps_first():
    """g) The worker fills TODAY's gaps BEFORE the backfill: a
    seeded mid-day hole today (03:00-03:09) is healed, and the
    backfill still runs after it. The session drops the hole
    minutes on LARGE-span fetches (the backfill), so only the
    gap-fill step (small span) can heal the hole — proving the
    order, not just that the hole is gone."""
    db = _tmp_collector_db()
    now = datetime(2026, 12, 1, 12, 0, tzinfo=DHAKA)  # Tuesday
    hole_hhmms = {f"03:{m:02d}" for m in range(0, 10)}  # 03:00-03:09
    hole_indices = {_minute_index(datetime(2026, 12, 1, 3, m, tzinfo=DHAKA))
                    for m in range(0, 10)}
    window = [(now - timedelta(days=i)).strftime("%Y-%m-%d")
              for i in range(1, 11)]  # 2026-11-30..21
    for asset in ("USDMXN_otc", "EURUSD_otc"):
        _load_asset_days(db, asset, window[:5], seed_base=100)
        _load_today_with_gaps(db, asset, "2026-12-01", hole_hhmms,
                              seed_base=200)
    for asset in ("USDMXN_otc", "EURUSD_otc"):
        assert db.count_candles(asset, "2026-12-01") == 721 - 10, asset
    order = []

    def _recording(name, fn):
        async def _wrapper(*args, **kwargs):
            order.append(name)
            return await fn(*args, **kwargs)
        return _wrapper

    orig_fg, orig_bf = collector.fill_gaps, collector.run_backfill
    collector.fill_gaps = _recording("fill_gaps", orig_fg)
    collector.run_backfill = _recording("run_backfill", orig_bf)
    orig_pause = collector.config.BACKFILL_BATCH_PAUSE_SECONDS
    collector.config.BACKFILL_BATCH_PAUSE_SECONDS = 0.05
    try:
        done, total = asyncio.run(backfill_worker.run(
            db, days=10, now=now,
            session_factory=lambda: _GapDroppingSession(
                hole_indices, now=now),
            sleep=_no_sleep))
    finally:
        collector.fill_gaps, collector.run_backfill = orig_fg, orig_bf
        collector.config.BACKFILL_BATCH_PAUSE_SECONDS = orig_pause
    # Order: gap-fill first, backfill second.
    assert order == ["fill_gaps", "run_backfill"], order
    # The hole is healed (only the gap-fill could heal it — the
    # backfill's fetch dropped those minutes).
    for asset in ("USDMXN_otc", "EURUSD_otc"):
        times = {r["time"] for r in db.get_candles(asset, "2026-12-01")}
        for m in range(0, 10):
            ts = int(datetime(2026, 12, 1, 3, m, tzinfo=DHAKA).timestamp())
            assert ts in times, (asset, f"03:{m:02d}")
        # The backfill still did its job: the oldest missing day full.
        assert db.count_candles(asset, "2026-11-21") == 1440, asset
    assert done == 2, done
    print("PASS Fix 58g) worker fills today's gaps BEFORE the "
          "backfill (hole 03:00-03:09 healed, order fill_gaps -> "
          "run_backfill, oldest day full)")


def main():
    test_fix58_loop_starts_no_backfill()
    test_fix58_day_rollover_never_triggers_backfill()
    test_fix58_manual_catch_up_intact()
    test_fix58_worker_runs_one_pass_and_exits()
    test_fix58_worker_skips_complete_days()
    test_fix58_worker_weekend_skip()
    test_fix58_worker_fills_today_gaps_first()
    print("ALL FIX 58 TESTS PASSED")


if __name__ == "__main__":
    main()
