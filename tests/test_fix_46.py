"""Fix 46 — get_recent_candles must fetch at most n rows (load test, 2026-11-30).

Run: python tests/test_fix_46.py

Problem: callers that only need the most recent candles (AI
signal's last 60, the chart's last 30) loaded the asset's FULL
day (1440 rows) via get_candles() and sliced [-n:] — 1695 such
loads in a 15-user run, ~2.7M row conversions. Fix: CandleDB.
get_recent_candles(asset, n, date_str) fetches at most `n` rows
(indexed ORDER BY ts DESC LIMIT n).

Regression: get_recent_candles(asset, n, date) returns exactly
the rows get_candles(date)[-n:] returns (same values, ascending
time), including the Dhaka day boundaries; without a date it
returns the last n overall (spanning midnight when today is
short); an unknown asset returns []; and 200 calls are fast.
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
        dates = ["2026-11-29", "2026-11-30"]
        n = _seed_fast(db, [asset], dates)
        assert n == 2 * 1440, n

        # 1. Matches get_candles(date)[-n:] for several n + dates.
        for date in dates:
            day = db.get_candles(asset, date)
            for k in (1, 5, 30, 60, 500, 1440):
                got = db.get_recent_candles(asset, k, date)
                want = day[-k:]
                assert got == want, (date, k, len(got), len(want))
        print("matches get_candles(date)[-n:] for n=1..1440")

        # 2. No date -> last n overall (spans midnight: the last
        # 30 overall end at 23:59 of the last date here).
        all_rows = db.get_candles(asset, dates[0]) + \
            db.get_candles(asset, dates[1])
        for k in (1, 30, 100):
            got = db.get_recent_candles(asset, k)
            assert got == all_rows[-k:], (k, len(got))
        print("last-n-overall matches too")

        # 3. Unknown asset -> [].
        assert db.get_recent_candles("NOPE_otc", 30, dates[0]) == []
        assert db.get_recent_candles("NOPE_otc", 30) == []
        print("unknown asset returns []")

        # 4. Speed: 200 calls (30 rows each) well under a second.
        t0 = time.monotonic()
        for _ in range(200):
            db.get_recent_candles(asset, 30, dates[1])
        dt = time.monotonic() - t0
        print(f"200 get_recent_candles(30) calls in {dt:.3f}s")
        assert dt < 1.0, f"too slow: {dt:.2f}s"
        print("FIX 46 OK")
    finally:
        restore()
        tmp.cleanup()


if __name__ == "__main__":
    main()
