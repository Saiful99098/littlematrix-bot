"""Fix 33 — max-case generation: SQL aggregation + real concurrency
(the owner, 2026-11-30).

Run: python tests/test_fix_33.py

Problem: ALL assets + 9-10 days + 92% took 3+ minutes on Render
with NO signal output, and while it ran the bot answered NOBODY
(/start at 10:28 and 10:33 got no reply). Cause: the generation
loaded ~1.19M raw candles into Python and majority-voted /
strength-checked them in pure-Python loops — CPU-bound, so the
GIL starved the event loop. Fix 27's asyncio.to_thread could not
help real CPU work, and its test only proved it with a sleep
(which releases the GIL).

Fix: CandleDB.get_minute_stats() aggregates per-(asset, HH:MM)
calls/puts + representative candle in ONE SQL query (GROUP BY +
indexed joins back for the rep rows), and the stats engines
(generate_futures_signals_from_stats /
generate_prev_minute_signals_from_stats) mirror the old raw-candle
engines exactly on that aggregation. The db-mode FS path
(_compute_futures_text_db_sync) now uses the stats path only; the
live/sample branch is untouched. Threading (asyncio.to_thread,
Fix 27) is KEPT — the concurrency test below proves it with the
REAL max-case generation, not a sleep.

Measured on this machine (local SQLite, 92 assets x 9 days =
1,192,320 candles, ALL + 92%): BEFORE 12.86 s end to end, AFTER
~5.5 s. (Local SQLite was never the 3-minute case — on Render the
same old path also moved ~1M rows over the Postgres network
first, which is where the minutes went; the SQL path returns
~132k small aggregated rows instead.)
"""
from __future__ import annotations

import asyncio
import random
import sys
import time
from datetime import datetime, timedelta
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
sys.path.insert(0, str(Path(__file__).resolve().parent))

from tests.synthetic_data import force_candle, make_day, to_raw  # noqa: E402
from tests.test_fixes_13_21 import _setup, _tmp_db  # noqa: E402

from bot import handlers  # noqa: E402
from bot.candles_db import CandleDB  # noqa: E402
from bot.collector import rows_from_raw  # noqa: E402
from bot.signal_engine import (  # noqa: E402
    generate_futures_signals, generate_futures_signals_from_db,
    generate_futures_signals_from_db_stats,
    generate_futures_signals_from_stats,
    generate_prev_minute_signals, generate_prev_minute_signals_from_db,
    generate_prev_minute_signals_from_db_stats,
    generate_prev_minute_signals_from_stats, load_days_from_db,
    normalize_candle)


class Ctx:
    def __init__(self, user_data):
        self.user_data = dict(user_data)


def _sig_key(s):
    return (s["asset"], s["hhmm"], s["direction"], s["win_rate"],
            s["calls"], s["puts"], s["days"],
            round(s.get("strength", 0.0), 9))


def _seed_fast(db, assets, dates, seed_base=500):
    """1 full Dhaka day per (asset, date), inserted with raw SQL.

    Dhaka date D minute m = UTC (D-1) 18:00 + m minutes. Prices are
    a seeded random walk like synthetic_data.make_day (2% DOJI).
    Same seeder the BEFORE benchmark used, so before/after times
    compare on identical data. SQLite only (the test DBs are)."""
    assert db.backend == "sqlite", db.backend
    sql = ("INSERT OR IGNORE INTO candles (asset, ts, open, high, low, close) "
           "VALUES (?, ?, ?, ?, ?, ?)")
    for di, date_str in enumerate(dates):
        d = datetime.strptime(date_str, "%Y-%m-%d").date()
        base = datetime(d.year, d.month, d.day, 0, 0) - timedelta(hours=6)
        ts_strs = [(base + timedelta(minutes=m)).strftime("%Y-%m-%d %H:%M:%S")
                   for m in range(1440)]
        for ai, asset in enumerate(assets):
            rng = random.Random(seed_base + ai * 37 + di)
            price = 19.90
            rows = []
            for m in range(1440):
                o = price
                c = o + rng.uniform(-0.008, 0.008)
                if rng.random() < 0.02:
                    c = o
                h = max(o, c) + rng.uniform(0, 0.002)
                low = min(o, c) - rng.uniform(0, 0.002)
                rows.append((asset, ts_strs[m], round(o, 5), round(h, 5),
                             round(low, 5), round(c, 5)))
                price = c
            db._executemany(sql, rows)
    return db.count_total()


# ---- regression: SQL stats vs brute-force Python ------------------

def test_fix33_stats_match_brute_force():
    """get_minute_stats() == the values a brute-force Python scan
    of get_candles() finds: calls/puts per (asset, HH:MM), the rep
    candle = the NEWEST day's candle, rep_voting = the newest
    NON-DOJI day's candle — including a missing middle day and a
    DOJI-only minute (rep_voting None there)."""
    db, tmp = _tmp_db()
    assets = ["BTCUSD_otc", "ETHUSD_otc"]
    dates = ["2026-11-24", "2026-11-25", "2026-11-26"]
    for ai, asset in enumerate(assets):
        for i, date_str in enumerate(dates):
            day = make_day(asset, date_str, seed=700 + ai * 37 + i)
            if asset == "BTCUSD_otc":
                force_candle(day, "10:00", "DOJI")  # DOJI every day
                force_candle(day, "09:00",
                             "CALL" if i == 0 else "DOJI")
            db.insert_candles(asset, rows_from_raw(to_raw(day)))
    # ETHUSD misses the middle date entirely.
    db._execute("DELETE FROM candles WHERE asset = ? "
                "AND ts >= ? AND ts < ?",
                ("ETHUSD_otc", "2026-11-24 18:00:00",
                 "2026-11-25 18:00:00"))
    stats = db.get_minute_stats(assets, dates, "00:00", "23:59")
    assert set(stats) == set(assets)
    for asset in assets:
        by_date = {d: {normalize_candle(c)["hhmm"]: normalize_candle(c)
                       for c in db.get_candles(asset, d)}
                   for d in dates}
        for hhmm in ["00:00", "09:00", "10:00", "12:34", "23:59"]:
            got = stats[asset].get(hhmm)
            assert got is not None, (asset, hhmm)
            calls = puts = 0
            rep = rep_voting = None
            for d in dates:  # oldest -> newest: overwrite = newest wins
                c = by_date[d].get(hhmm)
                if c is None:
                    continue
                rep = c
                if c["close"] > c["open"]:
                    calls += 1
                    rep_voting = c
                elif c["close"] < c["open"]:
                    puts += 1
                    rep_voting = c
            assert got["calls"] == calls, (asset, hhmm, got, calls)
            assert got["puts"] == puts, (asset, hhmm, got, puts)
            for key, want in (("rep", rep), ("rep_voting", rep_voting)):
                if want is None:
                    assert got[key] is None, (asset, hhmm, key, got)
                else:
                    for f in ("open", "high", "low", "close"):
                        assert got[key][f] == want[f], (
                            asset, hhmm, key, f, got[key], want)
    # The DOJI-only minute: 0 votes, rep present, rep_voting None.
    assert stats["BTCUSD_otc"]["10:00"]["calls"] == 0
    assert stats["BTCUSD_otc"]["10:00"]["puts"] == 0
    assert stats["BTCUSD_otc"]["10:00"]["rep"] is not None
    assert stats["BTCUSD_otc"]["10:00"]["rep_voting"] is None
    # ETHUSD's missing middle day: votes come from 2 days only.
    assert stats["ETHUSD_otc"]["12:34"]["calls"] + \
        stats["ETHUSD_otc"]["12:34"]["puts"] <= 2
    print("PASS Fix 33) get_minute_stats == brute-force scan "
          "(counts, rep, rep_voting, DOJI-only minute, missing day)")


# ---- regression: OLD vs NEW signal dicts, identical --------------

def _seed_edge_cases(db):
    """2 assets x 3 days with forced edge cases (see test below)."""
    assets = ["BTCUSD_otc", "ETHUSD_otc"]
    dates = ["2026-11-24", "2026-11-25", "2026-11-26"]
    for ai, asset in enumerate(assets):
        for i, date_str in enumerate(dates):
            day = make_day(asset, date_str, seed=800 + ai * 37 + i)
            # 10:00 DOJI on every day -> skipped by both engines.
            force_candle(day, "10:00", "DOJI")
            # 11:00: CALL / PUT / DOJI -> 1-1 tie -> skipped.
            force_candle(day, "11:00",
                         ["CALL", "PUT", "DOJI"][i])
            # 09:00 (T-1 for the 09:01 BW signal): only the oldest
            # day votes (CALL); the other two are DOJI. The BW rep
            # must be that oldest day's candle, NOT a DOJI rep.
            force_candle(day, "09:00",
                         "CALL" if i == 0 else "DOJI")
            # 12:00: CALL / CALL / PUT -> 2-1, rep = newest day.
            force_candle(day, "12:00",
                         "CALL" if i < 2 else "PUT")
            db.insert_candles(asset, rows_from_raw(to_raw(day)))
    # ETHUSD misses the middle date entirely (gap day).
    db._execute("DELETE FROM candles WHERE asset = ? "
                "AND ts >= ? AND ts < ?",
                ("ETHUSD_otc", "2026-11-24 18:00:00",
                 "2026-11-25 18:00:00"))
    return assets, dates


def test_fix33_old_vs_new_identical():
    """OLD (raw candles) vs NEW (SQL stats) produce IDENTICAL full
    signal dicts on the same DB: OTC + BLACKOUT + WHITEOUT, single
    + multi asset, with and without the per-asset gap, full day +
    a sparse hour (03:00-03:59) + a window starting at 00:00.
    Edge cases: DOJI-only minute skipped, 1-1 tie skipped,
    missing middle day, T=00:00 never a BW signal, BW rep from
    the newest NON-DOJI T-1 day. Also the _from_db_stats wrappers
    == the _from_db wrappers."""
    db, tmp = _tmp_db()
    assets, dates = _seed_edge_cases(db)

    def _check_old_new(gen_old, gen_new, label, **kw):
        for a in assets:
            per_date = [db.get_candles(a, d) for d in dates]
            stats = db.get_minute_stats([a], dates, "00:00",
                                        "23:59").get(a, {})
            for (start, end) in [("00:00", "23:59"), ("03:00", "03:59"),
                                 ("00:00", "01:59")]:
                got = gen_new(stats, a, start, end,
                              n_days=len(dates), **kw)
                want = gen_old(per_date, a, start, end, **kw)
                assert [_sig_key(s) for s in got] == \
                    [_sig_key(s) for s in want], (
                    f"{label} {a} {start}-{end}: new {len(got)} vs "
                    f"old {len(want)}")
                assert len(got) > 0 or (start, end) == ("03:00", "03:59"), \
                    f"{label} {a} {start}-{end}: no signals at all"
                # No signal at a DOJI-only minute or a tied minute
                # (OTC: the minute itself; BW: the minute AFTER it,
                # since a BW signal at T votes on T-1). ETHUSD's
                # missing middle day breaks the 11:00 tie (only one
                # voting day left), so its 11:01 BW signal is
                # legitimate and is NOT in the banned set.
                if "OUT" in label:
                    bad = ("10:01", "11:01") if a == "BTCUSD_otc" \
                        else ("10:01",)
                else:
                    bad = ("10:00", "11:00")
                assert not any(s["hhmm"] in bad for s in got), \
                    f"{label} {a}: edge minute kept"
            # The 09:01 BW signal (from the 09:00 T-1 votes) must
            # exist and carry the oldest day's strong rep candle
            # (strength 0.10/0.12 = 0.83, not a DOJI 0.0).
            # Fix 41: the engine's win_rate is the TRUE win%, and
            # this fixture's random 09:01 T candles may score
            # below the 0.60 gate, so the rep check uses a
            # permissive gate — the rep comes from T-1 (09:00)
            # and is unaffected by the gate.
            if "BLACKOUT" in label or "WHITEOUT" in label:
                rep_kw = dict(kw)
                rep_kw["min_win_rate"] = 0.0
                sigs = gen_new(stats, a, "00:00", "23:59",
                               n_days=len(dates), **rep_kw)
                s901 = [s for s in sigs if s["hhmm"] == "09:01"]
                assert len(s901) == 1, f"{label} {a}: no 09:01 signal"
                assert s901[0]["strength"] > 0.8, (
                    f"{label} {a}: BW rep is not the strong T-1 "
                    f"candle: {s901[0]}")
                assert not any(s["hhmm"] == "00:00" for s in sigs), (
                    f"{label} {a}: T=00:00 produced a signal")

    _check_old_new(generate_futures_signals,
                   generate_futures_signals_from_stats,
                   "OTC", min_win_rate=0.60, apply_gap=False)
    _check_old_new(generate_futures_signals,
                   generate_futures_signals_from_stats,
                   "OTC+gap", min_win_rate=0.60, apply_gap=True)
    _check_old_new(lambda *a, **k: generate_prev_minute_signals(
                       *a, mode="BLACKOUT", **k),
                   lambda *a, **k: generate_prev_minute_signals_from_stats(
                       *a, mode="BLACKOUT", **k),
                   "BLACKOUT", min_win_rate=0.60)
    _check_old_new(lambda *a, **k: generate_prev_minute_signals(
                       *a, mode="WHITEOUT", **k),
                   lambda *a, **k: generate_prev_minute_signals_from_stats(
                       *a, mode="WHITEOUT", **k),
                   "WHITEOUT", min_win_rate=0.60)

    # DB wrappers: _from_db_stats == _from_db (OTC + BW).
    for a in assets:
        assert [_sig_key(s) for s in generate_futures_signals_from_db_stats(
            db, a, dates, "00:00", "23:59", min_win_rate=0.60,
            apply_gap=False)] == [_sig_key(s) for s in
            generate_futures_signals_from_db(
                db, a, dates, "00:00", "23:59", min_win_rate=0.60,
                apply_gap=False)], f"from_db_stats OTC {a}"
        assert [_sig_key(s) for s in generate_prev_minute_signals_from_db_stats(
            db, a, dates, "00:00", "23:59", mode="BLACKOUT",
            min_win_rate=0.60)] == [_sig_key(s) for s in
            generate_prev_minute_signals_from_db(
                db, a, dates, "00:00", "23:59", mode="BLACKOUT",
                min_win_rate=0.60)], f"from_db_stats BLACKOUT {a}"
    print("PASS Fix 33) OLD vs NEW signal dicts identical (OTC/BW, "
          "gap on/off, full day + sparse hour + 00:00 window, "
          "DOJI-only + tie + missing day + T=00:00 edges)")


def test_fix33_filter_win_rate_stats_equivalent():
    """Fix 30's BW win% recomputation: the stats version
    (calls/puts from get_minute_stats) keeps EXACTLY the same
    signals as the days-data version on the same BW candidates —
    OTC (dict win_rate) and the live branch (no data) unchanged."""
    db, tmp = _tmp_db()
    assets, dates = _seed_edge_cases(db)
    all_stats = db.get_minute_stats(assets, dates, "00:00", "23:59")
    all_days = {a: load_days_from_db(db, a, dates) for a in assets}
    for mode in ("BLACKOUT", "WHITEOUT"):
        sigs_old, sigs_new = [], []
        for a in assets:
            per_date = [db.get_candles(a, d) for d in dates]
            sigs_old.extend(generate_prev_minute_signals(
                per_date, a, "00:00", "23:59", mode=mode,
                min_win_rate=0.60))
            sigs_new.extend(generate_prev_minute_signals_from_stats(
                all_stats[a], a, "00:00", "23:59", mode=mode,
                min_win_rate=0.60, n_days=len(dates)))
        assert [_sig_key(s) for s in sigs_old] == \
            [_sig_key(s) for s in sigs_new], f"{mode}: engines differ"
        kept_days, _ = handlers._filter_win_rate(
            sigs_old, 0.80, all_days, True)
        kept_stats, _ = handlers._filter_win_rate(
            sigs_new, 0.80, None, True, stats_by_asset=all_stats)
        assert [_sig_key(s) for s in kept_days] == \
            [_sig_key(s) for s in kept_stats], (
            f"{mode}: Fix 30 stats filter != days-data filter")
        assert len(kept_stats) > 0, f"{mode}: filter kept nothing"
    # OTC path (dict win_rate) is untouched by the new parameter.
    sigs = []
    for a in assets:
        sigs.extend(generate_futures_signals_from_stats(
            all_stats[a], a, "00:00", "23:59", min_win_rate=0.60,
            apply_gap=False, n_days=len(dates)))
    kept, _ = handlers._filter_win_rate(sigs, 0.80)
    kept2, _ = handlers._filter_win_rate(sigs, 0.80, None, False,
                                         stats_by_asset=all_stats)
    assert [_sig_key(s) for s in kept] == [_sig_key(s) for s in kept2]
    print("PASS Fix 33) Fix 30 BW filter: stats == days-data "
          "(BLACKOUT/WHITEOUT); OTC dict path unchanged")


# ---- speed + concurrency on the max case --------------------------

def _max_db():
    """92 assets x 9 days (1,192,320 candles) — the reported max
    case (ALL + 9 days + 92%). Returns (db, tmpdir)."""
    tmp = __import__("tempfile").TemporaryDirectory()
    db = CandleDB(database_url="",
                  sqlite_path=Path(tmp.name) / "candles.db").init()
    assets = [f"ASSET{i:02d}_otc" for i in range(92)]
    dates = [f"2026-11-{d:02d}" for d in range(20, 29)]
    _seed_fast(db, assets, dates)
    return db, tmp


def test_fix33_speed_max_case(db=None, _text_out=None):
    """Max case (ALL, 9 days, 92%) end to end through the real
    handler path: must finish inside the 10-20 s target. The
    returned text is deterministic (same input twice -> identical
    text) and carries the signals the stats engine finds. BEFORE
    the fix the same DB took 12.86 s locally (and 3+ min on
    Render, where ~1M rows also crossed the network)."""
    own = db is None
    if own:
        db, tmp = _max_db()
    restore = _setup(db)
    try:
        ctx = Ctx({"fs_asset": "ALL", "fs_days": 9,
                   "fs_mode": "OTC FS", "fs_pct": 92})
        t0 = time.monotonic()
        text = asyncio.run(
            handlers._compute_futures_text(ctx, "00:00", "23:59"))
        dt = time.monotonic() - t0
        assert "<code>" in text, text[:200]
        assert text.count("<code>") >= 50, text[:200]
        assert dt < 20.0, f"max-case generation took {dt:.2f}s"
        if _text_out is not None:
            _text_out["text"] = text
        print(f"PASS Fix 33) speed: ALL 92 assets x 9 days, 92% "
              f"end-to-end {dt:.2f}s (target 10-20 s; BEFORE 12.86 s "
              f"locally, 3+ min on Render)")
        return dt, text
    finally:
        restore()


def test_fix33_concurrency_real(db=None, expected_text=None):
    """REAL concurrency (no sleep stands in for the load): user 1
    starts the max-case ALL generation; while it runs, a
    heartbeat task and a simulated /start reply run on the event
    loop, and user 2 runs a real single-asset generation. Assert
    the /start reply lands within a few seconds, user 2 finishes
    in under 5 s while user 1 is still generating, user 1 still
    completes with the correct (deterministic) signals, and each
    user gets only their own signals."""
    own = db is None
    if own:
        db, tmp = _max_db()
    restore = _setup(db)
    try:
        async def _flow():
            gaps = []
            stop = {"done": False}

            async def _heartbeat():
                last = time.monotonic()
                while not stop["done"]:
                    await asyncio.sleep(0.05)
                    now = time.monotonic()
                    gaps.append(now - last)
                    last = now

            async def _fake_start_reply():
                # What /start needs from the loop: a task that
                # wakes, does a little sync work and returns.
                await asyncio.sleep(0.2)
                return handlers._today_date_str()

            hb = asyncio.create_task(_heartbeat())
            ctx1 = Ctx({"fs_asset": "ALL", "fs_days": 9,
                        "fs_mode": "OTC FS", "fs_pct": 92})
            ctx2 = Ctx({"fs_asset": "ASSET00_otc", "fs_days": 9,
                        "fs_mode": "OTC FS", "fs_pct": 92})
            t0 = time.monotonic()
            task1 = asyncio.create_task(
                handlers._compute_futures_text(ctx1, "00:00", "23:59"))
            await asyncio.sleep(0.3)  # let user 1's generation start
            assert not task1.done(), "user 1 finished too fast to test"
            # Another user's /start, mid-generation.
            t_start = time.monotonic()
            start_task = asyncio.create_task(_fake_start_reply())
            start_reply = await start_task
            dt_start = time.monotonic() - t_start
            # User 2's own (real) generation, mid-generation.
            t2 = time.monotonic()
            text2 = await handlers._compute_futures_text(
                ctx2, "00:00", "23:59")
            dt2 = time.monotonic() - t2
            still_running = not task1.done()
            text1 = await task1
            dt1 = time.monotonic() - t0
            stop["done"] = True
            await hb
            return (text1, text2, dt1, dt2, dt_start, start_reply,
                    still_running, max(gaps) if gaps else 0.0)

        (text1, text2, dt1, dt2, dt_start, _reply, still_running,
         max_gap) = asyncio.run(_flow())
        assert dt_start < 5.0, f"/start reply took {dt_start:.2f}s"
        assert max_gap < 5.0, f"event loop stalled {max_gap:.2f}s"
        assert dt2 < 5.0, f"user 2 waited {dt2:.2f}s for user 1"
        assert still_running, "user 1 was already done when user 2 finished"
        assert "<code>" in text1 and "<code>" in text2
        assert "ASSET00-OTC" in text2, text2[:300]
        assert "ASSET01-OTC" not in text2, text2[:300]
        assert "ASSET01-OTC" in text1, text1[:300]
        if expected_text is not None:
            assert text1 == expected_text, \
                "user 1's text differs from the solo run"
        print(f"PASS Fix 33) concurrency (REAL load): /start reply in "
              f"{dt_start:.2f}s, user 2 finished in {dt2:.2f}s while "
              f"user 1 was still running (user 1 total {dt1:.2f}s), "
              f"max event-loop gap {max_gap:.2f}s; per-user results "
              f"independent")
    finally:
        restore()


def main():
    test_fix33_stats_match_brute_force()
    test_fix33_old_vs_new_identical()
    test_fix33_filter_win_rate_stats_equivalent()
    db, tmp = _max_db()
    try:
        _text_out = {}
        test_fix33_speed_max_case(db, _text_out)
        test_fix33_concurrency_real(db, _text_out["text"])
    finally:
        db.close()
    print("ALL FIX 33 TESTS PASSED")


if __name__ == "__main__":
    main()
