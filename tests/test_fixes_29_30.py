"""Fixes 29-30 batch (the owner, 2026-11-30).

Run: python tests/test_fixes_29_30.py

Fix 29 — Signal Filter: days picker offers ALL 10 days (1-10,
same 1-5 / 6-10 / Back layout as the FS days picker, Fix 25) and
the menu_filter intro no longer says "I will check every line
against the database ..." — only "Send the signal list to
filter. Each line looks like: BTCUSD-OTC,09:02 M1 CALL" remains.
The filter_days_ handler already parsed any number, so 4/6/7/8/
9/10 work with no handler change.

Fix 32 (2026-11-30) renamed the Signal Filter to Backtest Lab:
menu_filter -> menu_backtest, filter_days_ -> backtest_days_,
flow filter_list/filter_days/filter_pct -> backtest_list/
backtest_days/backtest_pct, user_data filter_lines/filter_days
-> backtest_lines/backtest_days. The flow itself is unchanged.

Fix 30 — Signal Filter win% check in ALL 4 FS generators (OTC,
Blackout, Whiteout, Real Market): after the per-hour round-robin
(Fix 24) / after the single-asset _gen, signals with win_rate
over the SELECTED days below the TYPED % are dropped. OTC/Real
use the engine's dict win_rate (the same majority-vote win% the
Filter computes); Blackout/Whiteout recompute the win% from the
preloaded days data, because the T-1 engine's dict win_rate is
the consistency of the T-1 votes, NOT how often the T candle
itself went in the signal direction (see _filter_win_rate).
Blackout/Whiteout direction logic is untouched.
"""
from __future__ import annotations

import asyncio
import re
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
sys.path.insert(0, str(Path(__file__).resolve().parent))

from tests.synthetic_data import force_candle, make_day, to_raw  # noqa: E402
from tests.test_multiselect import (  # noqa: E402
    FakeContext, FakeQuery, _drive, _send_text, _setup, _tmp_db)

from bot import handlers  # noqa: E402
from bot.collector import rows_from_raw  # noqa: E402
from bot.filters import _win_rate_and_pattern, parse_line  # noqa: E402
from bot.signal_engine import (  # noqa: E402
    generate_prev_minute_signals, load_days_from_db)

DATES = ["2026-11-20", "2026-11-21", "2026-11-22", "2026-11-23"]


class Ctx:
    def __init__(self, user_data):
        self.user_data = dict(user_data)


def _doji_day(asset, date_str, seed, forced):
    """One full day where EVERY minute is DOJI except the forced
    {hhmm: direction} minutes. DOJI minutes cast no vote, so the
    only signals the engine can produce are the forced ones —
    the end-to-end counts below are exact, not at the mercy of
    the random walk."""
    day = make_day(asset, date_str, seed=seed)
    for c in day:
        if c["hhmm"] in forced:
            continue
        c["close"] = c["open"]
        c["high"] = c["open"] + 0.001
        c["low"] = c["open"] - 0.001
    for hhmm, direction in forced.items():
        force_candle(day, hhmm, direction)
    return day


def _seed_otc_days(db):
    """BTCUSD + ETHUSD, 4 days. Per asset: 09:02 CALL 4/4
    (win 1.0), 09:12 CALL 3/4 + PUT 1/4 (win 0.75), 09:22 PUT
    4/4 (win 1.0). Everything else DOJI."""
    for asset, seed in (("BTCUSD_otc", 11), ("ETHUSD_otc", 21)):
        for i, d in enumerate(DATES):
            forced = {"09:02": "CALL", "09:22": "PUT",
                      "09:12": "CALL" if i < 3 else "PUT"}
            day = _doji_day(asset, d, seed + i, forced)
            db.insert_candles(asset, rows_from_raw(to_raw(day)))


def _seed_bw_days(db, asset="BTCUSD_otc"):
    """4 days for the Blackout/Whiteout windows. 10:xx is the
    BLACKOUT hour, 11:xx the WHITEOUT hour. In each hour one
    T is a true win (T candle matches the signal direction 4/4)
    and one T is a true loss (0/4) while its T-1 votes are a
    perfect 4/4 — so the dict win_rate is 1.0 for BOTH, and only
    the recomputed T win% can tell them apart."""
    for i, d in enumerate(DATES):
        forced = {
            # BLACKOUT (signal = OPPOSITE of T-1):
            "10:01": "CALL", "10:02": "PUT",    # T-win 4/4 -> kept
            "10:11": "CALL", "10:12": "CALL",   # T-win 0/4 -> dropped
            # WHITEOUT (signal = SAME as T-1):
            "11:01": "PUT", "11:02": "PUT",     # T-win 4/4 -> kept
            "11:11": "PUT", "11:12": "CALL",    # T-win 0/4 -> dropped
        }
        day = _doji_day(asset, d, seed=31 + i, forced=forced)
        db.insert_candles(asset, rows_from_raw(to_raw(day)))


def _seed_real_days(db):
    """EURUSD (non-OTC, Real Market), 4 days: same 09:xx shape
    as the OTC seed."""
    for i, d in enumerate(DATES):
        forced = {"09:02": "CALL", "09:22": "PUT",
                  "09:12": "CALL" if i < 3 else "PUT"}
        day = _doji_day("EURUSD", d, seed=41 + i, forced=forced)
        db.insert_candles("EURUSD", rows_from_raw(to_raw(day)))


def _signal_lines(text):
    """Signal lines out of an FS result text: the <code> lines."""
    return re.findall(r"<code>([^<]+)</code>", text or "")


def _filter_win_pct(db, line, days=4):
    """Independent Filter-style win% for one output line, straight
    from the DB (filters._win_rate_and_pattern)."""
    parsed = parse_line(line)
    assert parsed is not None, line
    win_rate, votes, _pat = _win_rate_and_pattern(
        db, parsed["asset"], parsed["hhmm"], parsed["direction"],
        days, handlers._today_date_str())
    assert win_rate is not None and votes > 0, line
    return win_rate


# ---- Fix 29 ----

def test_fix29_intro_and_days_picker():
    """menu_backtest intro (Fix 32: renamed from menu_filter):
    the 'I will check every line...' text is gone, the 'Send the
    signal list...' line + example remain. Fix 34 (2026-11-30)
    added a mode picker FIRST — menu_backtest shows OTC /
    Blackout / Whiteout / Real Market, and the intro appears
    after tapping a mode. The days picker after pasting a list
    offers all 10 days in the FS layout (row 1: 1-5, row 2:
    6-10, row 3: Back), and tapping 4/6/7/8/9/10 asks for the
    win-% threshold."""
    db, tmp = _tmp_db()
    restore = _setup(db)
    try:
        ctx = FakeContext()
        q = FakeQuery("menu_backtest")
        _drive(ctx, q, "menu_backtest")
        picker = q.texts[-1]
        assert "Which signal type" in picker, picker
        _drive(ctx, q, "backtest_mode_OTC")
        intro = q.texts[-1]
        assert "Send the signal list to filter" in intro, intro
        assert "BTCUSD-OTC,09:02 M1 CALL" in intro, intro
        assert "I will check every line" not in intro, intro
        assert "win % over the past days" not in intro, intro
        assert "keep only the strong ones" not in intro, intro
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
        # Fix 59: every day 1-30 has its own button (rows of 5),
        # Back moves to row 7.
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
        labels = [b.text for row in kb.inline_keyboard for b in row]
        assert labels[:10] == ["1 Day", "2 Days", "3 Days", "4 Days",
                               "5 Days", "6 Days", "7 Days", "8 Days",
                               "9 Days", "10 Days"], labels
        # Every day 1-10 (incl. the previously missing 4/6/7/8/9/10)
        # is accepted by the existing handler and asks for the %.
        for n in (1, 2, 3, 4, 5, 6, 7, 8, 9, 10):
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
        restore()
    print("PASS Fix 29) intro text removed (example line kept, after "
          "the Fix 34 mode picker); days picker offers 1-10 in FS "
          "layout; backtest_days_ accepts every day 1-10")


# ---- Fix 30: the helper, unit level ----

def test_fix30_helper_otc_uses_dict_win_rate():
    """OTC/Real: dict win_rate is the Filter win% — typed 90%
    keeps 1.00/0.95/0.90, drops 0.85/0.70 (removed = 2)."""
    signals = [{"asset": "BTCUSD_otc", "hhmm": f"09:{m:02d}",
                "direction": "CALL", "win_rate": wr, "calls": 4,
                "puts": 0, "days": 4}
               for m, wr in ((2, 1.0), (12, 0.95), (22, 0.90),
                             (32, 0.85), (42, 0.70))]
    kept, removed = handlers._filter_win_rate(signals, 0.90)
    assert removed == 2, (removed, kept)
    assert [s["win_rate"] for s in kept] == [1.0, 0.95, 0.90], kept
    kept0, removed0 = handlers._filter_win_rate([], 0.90)
    assert (kept0, removed0) == ([], 0)
    print("PASS Fix 30) helper OTC: typed 90% kept 3, removed 2 "
          "(0.85 + 0.70); empty pool -> 0 removed")


def _mk_bw_day(date_str, hhmm_dirs):
    """One normalized day for the BW helper test: only the given
    {hhmm: direction} minutes are non-DOJI."""
    day = []
    for hhmm, direction in hhmm_dirs.items():
        if direction == "CALL":
            o, c = 1.00, 1.10
        else:
            o, c = 1.10, 1.00
        day.append({"datetime": f"{date_str} {hhmm}:00",
                    "hhmm": hhmm, "open": o, "high": 1.11,
                    "low": 0.99, "close": c})
    return day


def test_fix30_helper_blackout_recomputes_t_win():
    """Blackout: the dict win_rate is T-1 consistency, NOT the
    Filter win%. Signal A has dict win_rate 1.0 but its T candle
    went PUT only 2/4 days (T-win 0.50) -> dropped at typed 90%.
    Signal B has dict win_rate 0.60 but its T candle went CALL
    4/4 days (T-win 1.00) -> kept. Direction is preserved, and a
    signal whose T candles are all DOJI (no votes) is dropped."""
    days_data = {
        "BTCUSD_otc": [
            _mk_bw_day("2026-11-20", {"10:02": "PUT",
                                      "10:12": "CALL"}),
            _mk_bw_day("2026-11-21", {"10:02": "PUT",
                                      "10:12": "CALL"}),
            _mk_bw_day("2026-11-22", {"10:02": "CALL",
                                      "10:12": "CALL"}),
            _mk_bw_day("2026-11-23", {"10:02": "CALL",
                                      "10:12": "CALL"}),
        ]}
    signals = [
        {"asset": "BTCUSD_otc", "hhmm": "10:02", "direction": "PUT",
         "win_rate": 1.0, "calls": 0, "puts": 4, "days": 4},
        {"asset": "BTCUSD_otc", "hhmm": "10:12", "direction": "CALL",
         "win_rate": 0.60, "calls": 3, "puts": 2, "days": 4},
        {"asset": "BTCUSD_otc", "hhmm": "10:22", "direction": "PUT",
         "win_rate": 1.0, "calls": 0, "puts": 4, "days": 4},
    ]
    kept, removed = handlers._filter_win_rate(
        signals, 0.90, days_data, is_bw=True)
    assert removed == 2, (removed, kept)
    assert len(kept) == 1 and kept[0]["hhmm"] == "10:12", kept
    assert kept[0]["direction"] == "CALL", kept  # direction untouched
    print("PASS Fix 30) helper BLACKOUT: dict 1.0/T-win 0.50 dropped, "
          "dict 0.60/T-win 1.00 kept, all-DOJI T dropped "
          "(removed 2, kept 1)")


# ---- Fix 30: end to end through the db compute, all 4 modes ----

def test_fix30_end_to_end_otc_multi():
    """OTC FS, SELECT ALL, typed 90%, 4 days, window 09:00-09:59.
    The cross-asset filter keeps the 0.75 signal as a sparse-hour
    fill (hour 09 has only 2 primary signals); Fix 30 removes
    exactly that 1 signal per asset. Kept: 09:02 CALL + 09:22
    PUT for BOTH assets, and every kept line's Filter win% is
    >= 90%. (Fix 64: the old 7-min gap used to drop the second
    asset's same-minute signal — different assets at the same
    minute are independent trades now, so both are kept.)"""
    db, tmp = _tmp_db()
    _seed_otc_days(db)
    restore = _setup(db)
    try:
        ctx = Ctx({"fs_asset": "ALL", "fs_days": 4,
                   "fs_mode": "OTC FS", "fs_pct": 90})
        text = asyncio.run(
            handlers._compute_futures_text(ctx, "09:00", "09:59"))
        lines = _signal_lines(text)
        assert "BTCUSD-OTC,09:02 M1 CALL" in lines, lines
        assert "BTCUSD-OTC,09:22 M1 PUT" in lines, lines
        assert "ETHUSD-OTC,09:02 M1 CALL" in lines, lines
        assert "ETHUSD-OTC,09:22 M1 PUT" in lines, lines
        assert "BTCUSD-OTC,09:12 M1 CALL" not in lines, lines
        assert "ETHUSD-OTC,09:12 M1 CALL" not in lines, lines
        # The sparse fills were removed, not re-filled: exactly
        # the four 100% signals remain (two per asset).
        assert len(lines) == 4, lines
        for line in lines:
            assert _filter_win_pct(db, line) >= 0.90, line
        print(f"PASS Fix 30) OTC FS multi: kept {len(lines)}, "
              f"removed 2 (the 75% sparse fills); every kept line "
              f"win% >= 90%")
    finally:
        restore()


def test_fix30_end_to_end_blackout_whiteout():
    """BLACKOUT + WHITEOUT FS, single asset, typed 90%, 4 days.
    Both modes: the 4/4 T-win signal is kept, the 0/4 T-win
    signal is dropped. Fix 41: the engine's dict win_rate IS
    the true win% now, so the 0/4 signal (win_rate 0.0) never
    leaves the engine — the gate drops it, and the Fix 30
    recomputation agrees. Lines print WITHOUT a direction, and
    the engine direction (BLACKOUT = opposite T-1, WHITEOUT =
    same as T-1) is unchanged."""
    db, tmp = _tmp_db()
    _seed_bw_days(db)
    restore = _setup(db)
    try:
        days_data = load_days_from_db(db, "BTCUSD_otc", DATES)
        # Direction logic unchanged: BLACKOUT 10:02 is PUT
        # (T-1 CALL 4/4, opposite), WHITEOUT 11:02 is PUT
        # (T-1 PUT 4/4, same). Their dict win_rate is the TRUE
        # win% (4/4 = 1.0). The 0/4 signals (10:12, 11:12)
        # have true win% 0.0 and are dropped by the engine's
        # gate, so they are not emitted at all.
        bw = generate_prev_minute_signals(
            days_data, "BTCUSD_otc", "10:00", "10:59",
            mode="BLACKOUT", min_win_rate=0.70)
        by_hhmm = {s["hhmm"]: s for s in bw}
        assert by_hhmm["10:02"]["direction"] == "PUT", by_hhmm
        assert by_hhmm["10:02"]["win_rate"] == 1.0, by_hhmm
        assert "10:12" not in by_hhmm, by_hhmm
        wo = generate_prev_minute_signals(
            days_data, "BTCUSD_otc", "11:00", "11:59",
            mode="WHITEOUT", min_win_rate=0.70)
        by_hhmm = {s["hhmm"]: s for s in wo}
        assert by_hhmm["11:02"]["direction"] == "PUT", by_hhmm
        assert by_hhmm["11:02"]["win_rate"] == 1.0, by_hhmm
        assert "11:12" not in by_hhmm, by_hhmm

        ctx = Ctx({"fs_asset": "BTCUSD_otc", "fs_days": 4,
                   "fs_mode": "BLACKOUT FS", "fs_pct": 90})
        text = asyncio.run(
            handlers._compute_futures_text(ctx, "10:00", "10:59"))
        lines = _signal_lines(text)
        assert lines == ["BTCUSD-OTC,10:02 M1"], lines
        assert not any("CALL" in ln or "PUT" in ln for ln in lines), lines
        ctx = Ctx({"fs_asset": "BTCUSD_otc", "fs_days": 4,
                   "fs_mode": "WHITEOUT FS", "fs_pct": 90})
        text = asyncio.run(
            handlers._compute_futures_text(ctx, "11:00", "11:59"))
        lines = _signal_lines(text)
        assert lines == ["BTCUSD-OTC,11:02 M1"], lines
        assert not any("CALL" in ln or "PUT" in ln for ln in lines), lines
    finally:
        restore()
    print("PASS Fix 30) BLACKOUT + WHITEOUT: 4/4 T-win kept, 0/4 "
          "T-win dropped despite dict win_rate 1.0; no direction "
          "printed; engine direction logic unchanged")


def test_fix30_end_to_end_real_market():
    """REAL MARKET FS, single asset (EURUSD), typed 90%, 4 days:
    09:02 CALL (100%) + 09:22 PUT (100%) kept, 09:12 CALL (75%)
    dropped, every kept line win% >= 90%."""
    db, tmp = _tmp_db()
    _seed_real_days(db)
    restore = _setup(db)
    try:
        ctx = Ctx({"fs_asset": "EURUSD", "fs_days": 4,
                   "fs_mode": "REAL", "fs_pct": 90})
        text = asyncio.run(
            handlers._compute_futures_text(ctx, "09:00", "09:59"))
        lines = _signal_lines(text)
        assert "EURUSD,09:02 M1 CALL" in lines, lines
        assert "EURUSD,09:22 M1 PUT" in lines, lines
        assert "EURUSD,09:12 M1 CALL" not in lines, lines
        assert len(lines) == 2, lines
        for line in lines:
            assert _filter_win_pct(db, line) >= 0.90, line
    finally:
        restore()
    print("PASS Fix 30) REAL MARKET FS: kept 2 (100% signals), "
          "75% signal dropped; every kept line win% >= 90%")


def test_fix30_all_removed_returns_no_signals():
    """Edge case: the filter removes ALL signals — never an empty
    list. BLACKOUT, window 10:12 only: the single candidate has
    dict win_rate 1.0 but T-win 0/4, so Fix 30 drops it and the
    existing 'No signals found after the filter.' message comes
    back (no <code> lines)."""
    db, tmp = _tmp_db()
    _seed_bw_days(db)
    restore = _setup(db)
    try:
        ctx = Ctx({"fs_asset": "BTCUSD_otc", "fs_days": 4,
                   "fs_mode": "BLACKOUT FS", "fs_pct": 90})
        text = asyncio.run(
            handlers._compute_futures_text(ctx, "10:12", "10:12"))
        assert "No signals found after the filter." in text, text
        assert _signal_lines(text) == [], text
    finally:
        restore()
    print("PASS Fix 30) all-removed edge case: 'No signals found "
          "after the filter.', no empty list")


def main():
    test_fix29_intro_and_days_picker()
    test_fix30_helper_otc_uses_dict_win_rate()
    test_fix30_helper_blackout_recomputes_t_win()
    test_fix30_end_to_end_otc_multi()
    test_fix30_end_to_end_blackout_whiteout()
    test_fix30_end_to_end_real_market()
    test_fix30_all_removed_returns_no_signals()
    print("ALL FIXES 29-30 TESTS PASSED")


if __name__ == "__main__":
    main()
