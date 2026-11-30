"""Fix 47 — _live_price(today_only) must fetch one row (load test, 2026-11-30).

Run: python tests/test_fix_47.py

Problem: _live_price(asset, today_only=True) loaded the asset's
FULL day (1440 rows) via get_candles() just for the last candle's
close — and the OTC Board calls it for all 92 assets per render
(1380 calls / 14 s in a 15-user run). Fix: get_recent_candles(1,
today) fetches one row.

Regression: _live_price(today_only=True) returns exactly the
last candle's close of today (same as the old full-day load),
None for an asset with no candles today, and 200 calls are fast.
"""
from __future__ import annotations

import sys
import time
from datetime import datetime, timedelta
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
sys.path.insert(0, str(Path(__file__).resolve().parent))

from bot import handlers  # noqa: E402
from tests.test_fix_33 import _seed_fast  # noqa: E402
from tests.test_fixes_13_21 import _setup, _tmp_db  # noqa: E402


def main():
    db, tmp = _tmp_db()
    restore = _setup(db)
    try:
        assert db.backend == "sqlite", db.backend
        today = handlers._today_date_str()
        yesterday = (datetime.strptime(today, "%Y-%m-%d").date()
                     - timedelta(days=1)).strftime("%Y-%m-%d")
        asset = "BTCUSD_otc"
        n = _seed_fast(db, [asset], [yesterday, today])
        assert n == 2 * 1440, n

        # 1. Same price as the old full-day load.
        day = db.get_candles(asset, today)
        want = float(day[-1]["C"])
        got = handlers._live_price(asset, today_only=True)
        assert got == want, (got, want)
        print(f"_live_price(today_only) = {got} (last candle close)")

        # 2. No candles today -> None (seed an asset only yesterday).
        _seed_fast(db, ["ETHUSD_otc"], [yesterday])
        assert handlers._live_price("ETHUSD_otc",
                                    today_only=True) is None
        print("no candles today -> None")

        # 3. Speed: 200 calls well under a second (the old path
        # loaded 1440 rows per call).
        t0 = time.monotonic()
        for _ in range(200):
            handlers._live_price(asset, today_only=True)
        dt = time.monotonic() - t0
        print(f"200 _live_price(today_only) calls in {dt:.3f}s")
        assert dt < 1.0, f"too slow: {dt:.2f}s"
        print("FIX 47 OK")
    finally:
        restore()
        tmp.cleanup()


if __name__ == "__main__":
    main()
