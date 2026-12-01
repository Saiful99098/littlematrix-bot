"""Fix 48 — AI history check must use get_candle (load test, 2026-11-30).

Run: python tests/test_fix_48.py

Problem: ai_next_signal's 4th check (history) loaded
`history_days` FULL days via load_days_from_db() (7200 rows) and
scanned each day for the one candle at the next minute's HH:MM.
Fix: db.get_candle(asset, date, hhmm) (Fix 42, O(1) indexed
lookup) returns that same candle directly.

Regression: ai_next_signal's "history" check matches the
direction computed the old way (full-day loads + scan), the
signal still completes, and it is fast.
"""
from __future__ import annotations

import sys
import time
from datetime import datetime, timedelta
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
sys.path.insert(0, str(Path(__file__).resolve().parent))

from bot.signal_engine import (  # noqa: E402
    ai_next_signal, available_signal_dates, candle_direction,
    load_days_from_db, majority_vote)
from tests.test_fix_33 import _seed_fast  # noqa: E402
from tests.test_fixes_13_21 import _setup, _tmp_db  # noqa: E402


def _old_history(db, asset, hhmm, history_days, now):
    """The pre-Fix-48 history direction (full-day loads + scan)."""
    dates, _ = available_signal_dates(db, asset, history_days, now=now)
    dirs = []
    for day in load_days_from_db(db, asset, dates):
        for c in day:
            if str(c.get("datetime", ""))[11:16] == hhmm:
                dirs.append(candle_direction(c))
                break
    direction, win_rate, calls, puts = majority_vote(dirs)
    if direction and (calls + puts) >= 3 and win_rate >= 0.60:
        return direction
    return None


def main():
    db, tmp = _tmp_db()
    restore = _setup(db)
    try:
        assert db.backend == "sqlite", db.backend
        asset = "BTCUSD_otc"
        # Fix 54 (test fix, 2026-12-01): seed by the DHAKA date, not
        # the system (UTC) date — between 00:00-06:00 Dhaka the UTC
        # date is the previous day, so the old code seeded up to
        # yesterday while ai_next_signal reads today (Dhaka) and
        # found no candles (len(recent) < 21 -> early return, all
        # checks None). The engine was correct; the test seeded the
        # wrong dates.
        from zoneinfo import ZoneInfo
        today = datetime.now(ZoneInfo("Asia/Dhaka")).date()
        dates = [(today - timedelta(days=i)).strftime("%Y-%m-%d")
                 for i in range(5, -1, -1)]
        n = _seed_fast(db, [asset], dates)
        assert n == 6 * 1440, n
        now = datetime.now(ZoneInfo("Asia/Dhaka"))
        next_min = (now.replace(second=0, microsecond=0)
                    + timedelta(minutes=1))
        hhmm = next_min.strftime("%H:%M")

        # 1. The history check matches the old computation.
        direction, checks, n_candles = ai_next_signal(
            db, asset, min_agree=3, now=now)
        want = _old_history(db, asset, hhmm, 5, now)
        assert checks["history"] == want, (checks["history"], want)
        print(f"history check matches old way: {checks['history']} "
              f"(direction={direction}, candles={n_candles})")

        # 2. Speed: 50 AI signals well under a few seconds (the old
        # path loaded 7200 rows per signal).
        t0 = time.monotonic()
        for _ in range(50):
            ai_next_signal(db, asset, min_agree=3, now=now)
        dt = time.monotonic() - t0
        print(f"50 ai_next_signal calls in {dt:.3f}s")
        assert dt < 5.0, f"too slow: {dt:.2f}s"
        print("FIX 48 OK")
    finally:
        restore()
        tmp.cleanup()


if __name__ == "__main__":
    main()
