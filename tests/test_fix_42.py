"""Fix 42 — get_candle must not load a full day (load test, 2026-11-30).

Run: python tests/test_fix_42.py

Problem (found by the load test, stage 50): CandleDB.get_candle
loaded the asset's FULL day (1440 candles) via get_candles() and
scanned it for one minute — O(1440) per lookup.
_win_rate_and_pattern (filters.py) calls it twice per date per
line (T and T-1), so one 5-line backtest fetched ~57,600 rows on
the event loop; under 50 concurrent users the loop froze for
131 s and AI/FS calls timed out (120 s).

Fix: get_candle queries the single minute directly (indexed
(asset, ts) range, at most one row) — O(1) per lookup, the same
candle back. The 60-second window (not exact ts equality) matches
the minute even if a candle was stored a few seconds off the
boundary.

Regression: get_candle returns exactly the candle the full-day
path returns (same O/H/L/C + datetime) for several minutes
including the Dhaka day boundaries (00:00 / 23:59), returns None
for a missing minute/date, and 500 lookups complete in under a
second (the old full-day path needs ~3-5 s for the same 500).
"""
from __future__ import annotations

import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
sys.path.insert(0, str(Path(__file__).resolve().parent))

from tests.test_fix_33 import _seed_fast  # noqa: E402
from tests.test_fixes_13_21 import _setup, _tmp_db  # noqa: E402


def main():
    db, tmp = _tmp_db()
    restore = _setup(db)
    try:
        assert db.backend == "sqlite", db.backend
        asset = "BTCUSD_otc"
        dates = ["2026-11-25", "2026-11-26", "2026-11-27"]
        n = _seed_fast(db, [asset], dates)
        assert n == 3 * 1440, n

        # 1. get_candle agrees with the full-day path, incl. the
        # Dhaka day boundaries (00:00 and 23:59 are the UTC
        # rollover edges: 00:00 Dhaka = 18:00 UTC prev day).
        for date in dates:
            day = db.get_candles(asset, date)
            by_hhmm = {c["datetime"][11:16]: c for c in day}
            for hhmm in ("00:00", "00:01", "09:02", "12:33", "23:58",
                         "23:59"):
                got = db.get_candle(asset, date, hhmm)
                want = by_hhmm.get(hhmm)
                assert got is not None, (date, hhmm)
                assert want is not None, (date, hhmm)
                assert got == want, (date, hhmm, got, want)
        print("get_candle matches the full-day path (incl. 00:00/23:59)")

        # 2. Missing minute / missing date -> None.
        assert db.get_candle(asset, "2026-11-20", "09:02") is None
        # A gap minute: delete one candle, then it must be None.
        db._execute(
            "DELETE FROM candles WHERE asset = ? AND ts = ?",
            (asset, "2026-11-25 03:02:00"))
        # 09:02 Dhaka = 03:02 UTC, so deleting that UTC row gaps it.
        assert db.get_candle(asset, "2026-11-25", "09:02") is None
        print("missing minute/date returns None")

        # 3. Speed: 500 lookups in under a second. The old
        # full-day path fetches 1440 rows per lookup (~3-5 s for
        # 500); the indexed single-minute query is ~0.1 ms each.
        t0 = time.monotonic()
        for i in range(500):
            hhmm = "%02d:%02d" % (i % 24, (i * 7) % 60)
            db.get_candle(asset, dates[i % 3], hhmm)
        dt = time.monotonic() - t0
        print(f"500 get_candle calls in {dt:.3f}s")
        assert dt < 1.0, f"too slow: {dt:.2f}s for 500 lookups"
        print("FIX 42 OK")
    finally:
        restore()
        tmp.cleanup()


if __name__ == "__main__":
    main()
