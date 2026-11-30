"""Fix 45 — get_assets() must be cached (load test, 2026-11-30).

Run: python tests/test_fix_45.py

Problem: get_assets() runs `SELECT DISTINCT asset FROM candles`
— a full-index scan (~0.1 s on 1.4M rows) — and is called on
EVERY analysis-picker render and EVERY FS generation (257 calls
/ 25 s in a 15-user run). Fix: a per-database 60 s cache
(_ASSETS_CACHE); a brand-new asset shows up within a minute.

Regression: get_assets() returns the correct sorted list, repeat
calls are served from the cache (fast), and a newly added asset
appears once the cache entry expires.
"""
from __future__ import annotations

import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
sys.path.insert(0, str(Path(__file__).resolve().parent))

from bot import candles_db as _cdb  # noqa: E402
from tests.test_fix_33 import _seed_fast  # noqa: E402
from tests.test_fixes_13_21 import _setup, _tmp_db  # noqa: E402


def main():
    db, tmp = _tmp_db()
    restore = _setup(db)
    try:
        assert db.backend == "sqlite", db.backend
        assets = ["BTCUSD_otc", "ETHUSD_otc", "USDMXN_otc"]
        n = _seed_fast(db, assets, ["2026-11-29", "2026-11-30"])
        assert n == 3 * 2 * 1440, n

        # 1. Correct sorted list.
        got = db.get_assets()
        assert got == sorted(assets), got
        print("get_assets() returns the correct sorted list")

        # 2. Repeat calls are cached (fast): 200 calls in well
        # under a second. Uncached, each is a ~0.1 s index scan.
        t0 = time.monotonic()
        for _ in range(200):
            assert db.get_assets() == sorted(assets)
        dt = time.monotonic() - t0
        print(f"200 get_assets() calls in {dt:.3f}s")
        assert dt < 1.0, f"too slow (cache not working?): {dt:.2f}s"

        # 3. A newly added asset appears once the entry expires.
        _seed_fast(db, ["XRPUSD_otc"], ["2026-11-30"])
        assert db.get_assets() == sorted(assets), "cache should hide it"
        key = (db.database_url, str(db.sqlite_path))
        with _cdb._ASSETS_CACHE_LOCK:
            at, lst = _cdb._ASSETS_CACHE[key]
            _cdb._ASSETS_CACHE[key] = (
                at - _cdb._ASSETS_CACHE_TTL - 1, lst)
        got = db.get_assets()
        assert got == sorted(assets + ["XRPUSD_otc"]), got
        print("new asset appears after cache expiry:", got)
        print("FIX 45 OK")
    finally:
        restore()
        tmp.cleanup()


if __name__ == "__main__":
    main()
