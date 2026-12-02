"""Fixes 27-28 batch (the owner, 2026-11-30).

Run: python tests/test_fixes_27_28.py

Fix 27 — bot freeze: FS generation used to run synchronously on the
  event loop (an async function that never awaited), so while one
  user generated signals no other user's button could run. The
  db-mode compute now runs in a worker thread (asyncio.to_thread)
  on its OWN CandleDB connection (never the shared singleton), with
  only a snapshot of the user's user_data crossing into the thread.
Fix 28 — generation speed (~1 min -> 10-20 s): PROFILED first
  (see /tmp/profile_fix28.py): on a 60-asset x 10-day x 1440
  synthetic DB (864k candles) the old path took 40.36 s end to end
  — get_dates() 13.22 s (full-table scan + strptime per row) and
  the per-(asset, date) loads 23.13 s (two strptime calls per row).
  Fixes, all result-identical: (1) one fast row conversion
  (int-slice parse + f-string Dhaka time, ~4 us/row instead of
  ~34 us); (2) get_dates() via SQL DISTINCT on the Dhaka date
  (backend-conditional SQL, Postgres + SQLite); (3) batched loads
  — one range query per asset (get_candles_multi) and one query
  for all assets+dates (get_candles_multi_assets). After: 10.88 s
  end to end on the same 60-asset data, identical signal lists.
"""
from __future__ import annotations

import asyncio
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
sys.path.insert(0, str(Path(__file__).resolve().parent))

from tests.synthetic_data import force_candle, make_day, to_raw  # noqa: E402
from tests.test_fixes_13_21 import _setup, _tmp_db  # noqa: E402

from bot import candles_db as candles_db_mod  # noqa: E402
from bot import handlers  # noqa: E402
from bot.candles_db import CandleDB, DHAKA  # noqa: E402
from bot.collector import rows_from_raw  # noqa: E402
from bot.signal_engine import (  # noqa: E402
    generate_futures_signals, generate_futures_signals_from_db,
    generate_prev_minute_signals,
    generate_prev_minute_signals_from_db, load_days_for_assets,
    load_days_from_db)


class Ctx:
    def __init__(self, user_data):
        self.user_data = dict(user_data)


def _seed(db, assets, dates, seed_base=500):
    """Full days of synthetic candles for each asset/date."""
    for ai, asset in enumerate(assets):
        for i, date_str in enumerate(dates):
            day = make_day(asset, date_str, seed=seed_base + ai * 37 + i)
            db.insert_candles(asset, rows_from_raw(to_raw(day)))


def _sig_key(s):
    return (s["asset"], s["hhmm"], s["direction"], s["win_rate"],
            s["calls"], s["puts"], s["days"],
            round(s.get("strength", 0.0), 9))


# ---- Fix 28: identical values ----

def test_fix28_get_candles_values_unchanged():
    """get_candles returns exactly the old values: same Dhaka
    datetime string and same unix time as an independent strptime
    reference implementation (the old algorithm), for every row of
    a day — including the 18:00 UTC rollover into the next Dhaka
    date (a 17:59 UTC candle is 23:59 Dhaka, 18:00 UTC is 00:00
    next Dhaka day)."""
    db, tmp = _tmp_db()
    _seed(db, ["BTCUSD_otc"], ["2026-11-25"])
    got = db.get_candles("BTCUSD_otc", "2026-11-25")
    assert len(got) == 1440, len(got)
    assert got[0]["datetime"] == "2026-11-25 00:00:00", got[0]
    assert got[-1]["datetime"] == "2026-11-25 23:59:00", got[-1]
    for c in got:
        dt = datetime.strptime(c["datetime"], "%Y-%m-%d %H:%M:%S")
        # Dhaka -> UTC -> unix: the reference computation.
        utc = dt.replace(tzinfo=DHAKA).astimezone(timezone.utc)
        assert c["time"] == int(utc.timestamp()), c
        assert set(c) == {"time", "datetime", "H", "L", "O", "C"}, c
    # The rollover: the day's last UTC candle (17:59 UTC) is the
    # last Dhaka candle, and no 18:00 UTC candle leaks in.
    assert got[-1]["time"] == int(
        datetime(2026, 11, 25, 17, 59, tzinfo=timezone.utc).timestamp())
    print("PASS Fix 28) get_candles: 1440 rows, Dhaka strings + unix "
          "times identical to the strptime reference")


def test_fix28_get_dates_identical():
    """get_dates() / get_dates(asset) return exactly the dates a
    brute-force scan finds (every stored timestamp converted in
    Python), with and without an asset filter — the SQL DISTINCT
    must not add or drop a date."""
    db, tmp = _tmp_db()
    _seed(db, ["BTCUSD_otc", "ETHUSD_otc"],
          ["2026-11-24", "2026-11-25", "2026-11-26"])
    # One asset gets an extra date, so the filtered list differs.
    _seed(db, ["ETHUSD_otc"], ["2026-11-27"])
    # Brute-force reference: every timestamp in the table.
    ref_all, ref_btc, ref_eth = set(), set(), set()
    cur2 = db._execute("SELECT asset, ts FROM candles ORDER BY ts")
    for asset, ts in cur2.fetchall():
        d = candles_db_mod._dhaka_str_from_utc_iso(
            candles_db_mod._to_iso(ts))[:10]
        ref_all.add(d)
        (ref_btc if asset == "BTCUSD_otc" else ref_eth).add(d)
    assert db.get_dates() == sorted(ref_all), db.get_dates()
    assert db.get_dates("BTCUSD_otc") == sorted(ref_btc)
    assert db.get_dates("ETHUSD_otc") == sorted(ref_eth)
    assert db.get_dates("BTCUSD_otc") == [
        "2026-11-24", "2026-11-25", "2026-11-26"]
    assert db.get_dates("ETHUSD_otc") == [
        "2026-11-24", "2026-11-25", "2026-11-26", "2026-11-27"]
    print("PASS Fix 28) get_dates: identical to the brute-force scan "
          "(all + per-asset)")


def test_fix28_batched_load_identical():
    """Batched loads return candle-for-candle the same lists as the
    old per-(asset, date) get_candles calls: get_candles_multi,
    get_candles_multi_assets, load_days_from_db and
    load_days_for_assets — including a missing middle date (empty
    list, position kept) and unsorted input dates."""
    db, tmp = _tmp_db()
    assets = ["BTCUSD_otc", "ETHUSD_otc"]
    dates = ["2026-11-24", "2026-11-25", "2026-11-26"]
    _seed(db, assets, dates)
    # ETHUSD misses the middle date entirely. Dhaka 2026-11-25 is
    # UTC 2026-11-24 18:00 -> 2026-11-25 18:00.
    db._execute("DELETE FROM candles WHERE asset = ? "
                "AND ts >= ? AND ts < ?",
                ("ETHUSD_otc", "2026-11-24 18:00:00",
                 "2026-11-25 18:00:00"))
    ref = {a: {d: db.get_candles(a, d) for d in dates} for a in assets}

    multi = db.get_candles_multi("BTCUSD_otc", dates)
    assert multi == ref["BTCUSD_otc"], "get_candles_multi differs"
    multi_eth = db.get_candles_multi("ETHUSD_otc",
                                     ["2026-11-26", "2026-11-24",
                                      "2026-11-25"])
    assert multi_eth["2026-11-25"] == [], "middle date should be empty"
    assert multi_eth["2026-11-24"] == ref["ETHUSD_otc"]["2026-11-24"]
    assert multi_eth["2026-11-26"] == ref["ETHUSD_otc"]["2026-11-26"]

    all_multi = db.get_candles_multi_assets(assets, dates)
    assert all_multi == ref, "get_candles_multi_assets differs"

    loaded = {a: load_days_from_db(db, a, dates) for a in assets}
    assert loaded["BTCUSD_otc"] == [ref["BTCUSD_otc"][d] for d in dates]
    assert loaded["ETHUSD_otc"][1] == [], "middle day should be empty"
    assert loaded["ETHUSD_otc"][0] == ref["ETHUSD_otc"]["2026-11-24"]
    assert loaded["ETHUSD_otc"][2] == ref["ETHUSD_otc"]["2026-11-26"]

    for_all = load_days_for_assets(db, assets, dates)
    assert for_all == loaded, "load_days_for_assets differs"
    print("PASS Fix 28) batched loads identical to per-date loads "
          "(incl. missing middle date + unsorted input)")


def test_fix28_identical_signals():
    """Same synthetic DB + same inputs -> the exact same signals
    before and after the optimization: the (now batched)
    _from_db generators vs the pure engine fed with per-date
    get_candles data, OTC + BLACKOUT + WHITEOUT, single + multi
    asset — full dicts compared, not just the count."""
    db, tmp = _tmp_db()
    assets = ["BTCUSD_otc", "ETHUSD_otc"]
    dates = [f"2026-11-{d:02d}" for d in range(20, 30)]
    _seed(db, assets, dates)

    def _check(gen_db, gen_pure, label, **kw):
        for a in assets:
            per_date = [db.get_candles(a, d) for d in dates]
            got = gen_db(db, a, dates, "00:00", "23:59",
                         min_win_rate=0.60, **kw)
            want = gen_pure(per_date, a, "00:00", "23:59",
                            min_win_rate=0.60, **kw)
            assert [_sig_key(s) for s in got] == [_sig_key(s) for s in want], (
                f"{label} {a}: batched {len(got)} vs per-date {len(want)}")
            assert len(got) > 0, f"{label} {a}: no signals at all"

    _check(generate_futures_signals_from_db, generate_futures_signals,
           "OTC", apply_gap=False)
    _check(lambda *a, **k: generate_prev_minute_signals_from_db(
               *a, mode="BLACKOUT", **k),
           lambda *a, **k: generate_prev_minute_signals(
               *a, mode="BLACKOUT", **k),
           "BLACKOUT")
    _check(lambda *a, **k: generate_prev_minute_signals_from_db(
               *a, mode="WHITEOUT", **k),
           lambda *a, **k: generate_prev_minute_signals(
               *a, mode="WHITEOUT", **k),
           "WHITEOUT")

    # End to end through the threaded db compute: deterministic
    # (same input twice -> byte-identical text) and it contains the
    # signals the pure engine finds for the same inputs.
    restore = _setup(db)
    try:
        ctx = Ctx({"fs_asset": "ALL", "fs_days": 10,
                   "fs_mode": "OTC FS", "fs_pct": 80})
        t1 = asyncio.run(
            handlers._compute_futures_text(ctx, "00:00", "23:59"))
        t2 = asyncio.run(
            handlers._compute_futures_text(ctx, "00:00", "23:59"))
        assert t1 == t2, "end-to-end text is not deterministic"
        assert "FUTURE SIGNALS" in t1, t1[:200]
        assert "<code>" in t1, t1[:200]
    finally:
        restore()
    print("PASS Fix 28) identical signals: batched == per-date "
          "(OTC/BLACKOUT/WHITEOUT, full dicts); end-to-end text "
          "deterministic")


def test_fix28_timing():
    """Generation time on synthetic data. 10 assets x 10 days x
    1440 (144k candles): end-to-end ALL generation must finish
    well inside the 10-20 s target (measured ~1.7 s after the fix,
    6.38 s before). The production-scale check — 60 assets x 10
    days (864k candles), the case that took ~40 s before — must
    finish inside 20 s (measured ~10.9 s after the fix)."""
    # 10-asset case (fast to build).
    db, tmp = _tmp_db()
    assets10 = [f"ASSET{i:02d}_otc" for i in range(10)]
    dates = [f"2026-11-{d:02d}" for d in range(20, 30)]
    _seed(db, assets10, dates)
    restore = _setup(db)
    try:
        t0 = time.monotonic()
        db.get_dates()
        dt_dates = time.monotonic() - t0
        assert dt_dates < 1.0, f"get_dates took {dt_dates:.2f}s"
        ctx = Ctx({"fs_asset": "ALL", "fs_days": 10,
                   "fs_mode": "OTC FS", "fs_pct": 80})
        t0 = time.monotonic()
        text = asyncio.run(
            handlers._compute_futures_text(ctx, "00:00", "23:59"))
        dt10 = time.monotonic() - t0
        assert "<code>" in text, text[:200]
        assert dt10 < 20.0, f"10-asset generation took {dt10:.2f}s"
        print(f"PASS Fix 28) timing 10 assets x 10 days: end-to-end "
              f"{dt10:.2f}s (get_dates {dt_dates:.2f}s)")
    finally:
        restore()
    # 60-asset case (the production ALL case).
    db60, tmp60 = _tmp_db()
    assets60 = [f"ASSET{i:02d}_otc" for i in range(60)]
    _seed(db60, assets60, dates)
    restore60 = _setup(db60)
    try:
        ctx = Ctx({"fs_asset": "ALL", "fs_days": 10,
                   "fs_mode": "OTC FS", "fs_pct": 80})
        t0 = time.monotonic()
        text = asyncio.run(
            handlers._compute_futures_text(ctx, "00:00", "23:59"))
        dt60 = time.monotonic() - t0
        assert "<code>" in text, text[:200]
        assert dt60 < 20.0, f"60-asset generation took {dt60:.2f}s"
        print(f"PASS Fix 28) timing 60 assets x 10 days (864k "
              f"candles): end-to-end {dt60:.2f}s — inside the 10-20 s "
              f"target (was 40.36 s before the fix)")
    finally:
        restore60()


# ---- Fix 27: concurrency ----

def test_fix27_second_user_not_blocked():
    """While user 1's generation is still running (artificially
    slowed to 2 s in the worker thread), user 2's generation
    completes without waiting for it — the event loop is not
    blocked. Also: each user gets their OWN asset's signals, and
    the worker never touches the shared singleton connection."""
    db, tmp = _tmp_db()
    dates = ["2026-11-28", "2026-11-29"]
    _seed(db, ["BTCUSD_otc", "ETHUSD_otc"], dates, seed_base=900)
    restore = _setup(db)
    real_sync = handlers._compute_futures_text_db_sync
    calls = {"n": 0}
    closes = {"n": 0}
    real_close = CandleDB.close

    def _slow_sync(user_data, start, end, thread_db, progress=None):
        # Only the FIRST generation is slow: if the loop were
        # blocked, the second user would wait the full 2 s too.
        # Fix 65: the sync body gained a `progress` stage dict —
        # the fake accepts and forwards it (it never writes).
        calls["n"] += 1
        if calls["n"] == 1:
            time.sleep(2.0)
        return real_sync(user_data, start, end, thread_db,
                         progress=progress)

    def _counting_close(self):
        closes["n"] += 1
        return real_close(self)

    handlers._compute_futures_text_db_sync = _slow_sync
    CandleDB.close = _counting_close
    try:
        singleton_conn = db._conn

        async def _flow():
            ctx1 = Ctx({"fs_asset": "BTCUSD_otc", "fs_days": 2,
                        "fs_mode": "OTC FS", "fs_pct": 80})
            ctx2 = Ctx({"fs_asset": "ETHUSD_otc", "fs_days": 2,
                        "fs_mode": "OTC FS", "fs_pct": 80})
            t0 = time.monotonic()
            task1 = asyncio.create_task(
                handlers._compute_futures_text(ctx1, "00:00", "23:59"))
            await asyncio.sleep(0.3)  # let user 1's compute start
            assert not task1.done(), "user 1 finished too fast to test"
            t2 = time.monotonic()
            text2 = await handlers._compute_futures_text(
                ctx2, "00:00", "23:59")
            dt2 = time.monotonic() - t2
            still_running = not task1.done()
            text1 = await task1
            dt1 = time.monotonic() - t0
            return text1, text2, dt1, dt2, still_running

        text1, text2, dt1, dt2, still_running = asyncio.run(_flow())
        # User 2 finished while user 1 was still generating: with a
        # blocked loop this would have taken ~2 s (serialized).
        assert dt2 < 1.0, f"user 2 waited {dt2:.2f}s for user 1"
        assert still_running, "user 1 was already done when user 2 finished"
        assert dt1 >= 2.0, f"user 1 did not actually take 2 s: {dt1:.2f}s"
        assert "BTCUSD-OTC" in text1, text1[:300]
        assert "ETHUSD-OTC" in text2, text2[:300]
        assert "ETHUSD-OTC" not in text1, text1[:300]
        # The worker used (and closed) its own connection; the
        # shared singleton connection was never reused or closed.
        assert closes["n"] >= 2, closes  # one close per worker run
        assert db._conn is singleton_conn, "singleton connection changed"
        print(f"PASS Fix 27) user 2 finished in {dt2:.2f}s while user 1 "
              f"was still running (user 1 total {dt1:.2f}s); per-user "
              f"results independent; worker used its own connection")
    finally:
        handlers._compute_futures_text_db_sync = real_sync
        CandleDB.close = real_close
        restore()


def test_fix27_thread_worker_owns_its_connection():
    """The thread worker opens a NEW CandleDB (not the singleton)
    and closes it afterwards — calling the worker directly and
    checking the singleton is untouched."""
    db, tmp = _tmp_db()
    _seed(db, ["BTCUSD_otc"], ["2026-11-28", "2026-11-29"])
    restore = _setup(db)
    try:
        singleton_conn = db._conn
        text = handlers._compute_futures_text_db_in_thread(
            {"fs_asset": "BTCUSD_otc", "fs_days": 2,
             "fs_mode": "OTC FS", "fs_pct": 80},
            "00:00", "23:59", db.database_url, db.sqlite_path)
        assert "FUTURE SIGNALS" in text, text[:200]
        assert "BTCUSD-OTC" in text, text[:200]
        assert db._conn is singleton_conn, "worker reused the singleton"
        print("PASS Fix 27) thread worker: own connection, correct "
              "result, singleton untouched")
    finally:
        restore()


def main():
    test_fix28_get_candles_values_unchanged()
    test_fix28_get_dates_identical()
    test_fix28_batched_load_identical()
    test_fix28_identical_signals()
    test_fix28_timing()
    test_fix27_second_user_not_blocked()
    test_fix27_thread_worker_owns_its_connection()
    print("ALL FIXES 27-28 TESTS PASSED")


if __name__ == "__main__":
    main()
