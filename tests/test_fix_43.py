"""Fix 43 — recent_completed_dates must not full-scan (load test, 2026-11-30).

Run: python tests/test_fix_43.py

Problem: the multi-asset FS path called db.get_dates() (no asset)
on EVERY generation — a full-table DISTINCT scan (~0.94 s on
1.4M rows) just to learn the last few dates. Fix: CandleDB.
recent_completed_dates() probes backwards from yesterday with
has_date() (indexed LIMIT 1, ~1 ms each).

Regression: recent_completed_dates returns exactly the dates the
old expression `[d for d in get_dates() if d < today][-n:]`
returns (including skipping a gap date), falls back to today when
no completed day has data, and is fast (well under the ~0.94 s
the full scan took).
"""
from __future__ import annotations

import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
sys.path.insert(0, str(Path(__file__).resolve().parent))

from tests.test_fix_33 import _seed_fast  # noqa: E402
from tests.test_fixes_13_21 import _setup, _tmp_db  # noqa: E402


def _old_way(db, n, today):
    all_dates = db.get_dates()
    completed = [d for d in all_dates if d < today] or all_dates
    return completed[-n:]


def main():
    db, tmp = _tmp_db()
    restore = _setup(db)
    try:
        assert db.backend == "sqlite", db.backend
        asset = "BTCUSD_otc"
        dates = ["2026-11-21", "2026-11-22", "2026-11-23",
                 "2026-11-24", "2026-11-25", "2026-11-26",
                 "2026-11-27", "2026-11-28", "2026-11-29",
                 "2026-11-30"]
        n = _seed_fast(db, [asset], dates)
        assert n == 10 * 1440, n
        today = "2026-11-30"

        # 1. Matches the old expression for several n.
        for k in (1, 3, 5, 9, 10):
            got = db.recent_completed_dates(k, today)
            want = _old_way(db, k, today)
            assert got == want, (k, got, want)
        print("matches the old get_dates() expression")

        # 2. Skips a gap date (delete a whole day).
        db._execute(
            "DELETE FROM candles WHERE asset = ? AND ts >= ? AND ts < ?",
            (asset, "2026-11-26 18:00:00", "2026-11-27 18:00:00"))
        # 2026-11-27 Dhaka = 2026-11-26 18:00 UTC .. 2026-11-27 18:00 UTC.
        got = db.recent_completed_dates(5, today)
        want = _old_way(db, 5, today)
        assert got == want, (got, want)
        assert "2026-11-27" not in got, got
        print("skips a gap date:", got)

        # 3. Fallback: only today has data -> [today].
        db2, tmp2 = _tmp_db()
        restore2 = _setup(db2)
        try:
            _seed_fast(db2, [asset], ["2026-11-30"])
            got = db2.recent_completed_dates(5, "2026-11-30")
            assert got == ["2026-11-30"], got
        finally:
            restore2()
            tmp2.cleanup()
        print("falls back to today when no completed day has data")

        # 4. Speed: far under the ~0.94 s full scan.
        t0 = time.monotonic()
        for _ in range(20):
            db.recent_completed_dates(9, today)
        dt = (time.monotonic() - t0) / 20
        print(f"recent_completed_dates(9): {dt * 1000:.1f} ms/call")
        assert dt < 0.2, f"too slow: {dt:.2f}s/call"
        print("FIX 43 OK")
    finally:
        restore()
        tmp.cleanup()


if __name__ == "__main__":
    main()
