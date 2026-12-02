"""Fix 41 — Blackout/Whiteout rank/select by TRUE win%, not T-1
consistency (the owner, 2026-11-30).

Problem (measured, Fix 38, local SQLite, ALL + 9 days + 92% +
00:00-23:00, 30 assets): the BW engine's dict win_rate was the
T-1 vote CONSISTENCY (how consistently T-1 pointed one way), not
how often T actually went in the signal direction. The Fix 24
round-robin ranked/filled by that consistency (95 signals,
3-6/hour), but Fix 30 recomputed the TRUE win% (clusters
30-69%) and dropped 94/95 (Blackout) / 95/95 (Whiteout). The
Fix 38 top-up could only recover 15 / 7 — the high-true-win%
candidates were never selected in the first place.

Fix: both BW engines (raw + stats) now put the TRUE win% in
"win_rate" (same definition _filter_win_rate judges by: T-minute
calls if the direction is CALL else puts, over all non-DOJI T
votes) when n_days >= 2 and the T minute has votes; the T-1
consistency is kept in "t1_win_rate". With < 2 days, or no T
votes, win_rate stays the T-1 consistency (1-day live data
keeps win_rate 1.0). Direction logic (from the T-1 majority)
is unchanged; OTC is untouched.

Run: python tests/test_fix_41.py
"""
from __future__ import annotations

import re
import sys
from collections import Counter
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
sys.path.insert(0, str(Path(__file__).resolve().parent))

from tests.synthetic_data import force_candle, make_day, to_raw  # noqa: E402
from tests.test_fixes_13_21 import _tmp_db  # noqa: E402

from bot import handlers  # noqa: E402
from bot.collector import rows_from_raw  # noqa: E402
from bot.signal_engine import (  # noqa: E402
    cross_asset_filter, generate_futures_signals_from_stats,
    generate_prev_minute_signals, generate_prev_minute_signals_from_stats)

DATES_9 = ["2026-11-2%d" % d for d in range(1, 10)]  # 21..29 Nov


def _strong_candle(direction="CALL"):
    """A strong rep candle (body 0.10, range 0.12, ratio 0.83)."""
    if direction == "CALL":
        return {"open": 1.00, "high": 1.11, "low": 0.99, "close": 1.10}
    return {"open": 1.10, "high": 1.11, "low": 0.99, "close": 1.00}


def _stats_entry(calls, puts, rep_dir="CALL"):
    rep = _strong_candle(rep_dir)
    return {"calls": calls, "puts": puts, "rep": rep,
            "rep_voting": dict(rep)}


# ---------------------------------------------------------------------------
# (a) The engines rank by TRUE win%, not T-1 consistency
# ---------------------------------------------------------------------------

def test_fix41_stats_engine_win_rate_is_true_win_rate():
    """WHITEOUT, stats engine: minute A has T-1 consistency 1.0
    but true win% 2/9; minute B has T-1 consistency 5/9 but true
    win% 8/9. The dict win_rate must be the TRUE win% (0.22 /
    0.89) and t1_win_rate the T-1 consistency (1.0 / 0.56).
    BLACKOUT on the same stats flips the direction and the true
    win% follows the flipped direction."""
    stats = {
        "09:59": _stats_entry(9, 0),   # T-1 for 10:00: unanimous CALL
        "10:00": _stats_entry(2, 7),   # T: CALL 2/9
        "10:04": _stats_entry(5, 4),   # T-1 for 10:05: CALL 5/9
        "10:05": _stats_entry(8, 1),   # T: CALL 8/9
    }
    wo = generate_prev_minute_signals_from_stats(
        stats, "AAA_otc", "10:00", "10:05", mode="WHITEOUT",
        min_win_rate=0.20, n_days=9)
    by_hhmm = {s["hhmm"]: s for s in wo}
    # 10:01 is generated too (its T-1, 10:00, is in the stats; its
    # T minute is not, so win_rate falls back to T-1 consistency).
    assert set(by_hhmm) == {"10:00", "10:01", "10:05"}, by_hhmm
    # WHITEOUT keeps the T-1 majority (CALL at 10:00/10:05).
    assert by_hhmm["10:00"]["direction"] == "CALL"
    assert by_hhmm["10:05"]["direction"] == "CALL"
    assert abs(by_hhmm["10:00"]["win_rate"] - 2 / 9) < 1e-9, by_hhmm
    assert abs(by_hhmm["10:05"]["win_rate"] - 8 / 9) < 1e-9, by_hhmm
    assert by_hhmm["10:00"]["t1_win_rate"] == 1.0
    assert abs(by_hhmm["10:05"]["t1_win_rate"] - 5 / 9) < 1e-9
    assert by_hhmm["10:01"]["direction"] == "PUT"
    assert abs(by_hhmm["10:01"]["win_rate"] - 7 / 9) < 1e-9, by_hhmm
    assert abs(by_hhmm["10:01"]["t1_win_rate"] - 7 / 9) < 1e-9
    # BLACKOUT flips the direction; the true win% follows it.
    # (Gate 0.10 so the 10:05 signal, true win% 1/9, is kept.)
    bo = generate_prev_minute_signals_from_stats(
        stats, "AAA_otc", "10:00", "10:05", mode="BLACKOUT",
        min_win_rate=0.10, n_days=9)
    by_hhmm = {s["hhmm"]: s for s in bo}
    assert set(by_hhmm) == {"10:00", "10:01", "10:05"}, by_hhmm
    assert by_hhmm["10:00"]["direction"] == "PUT"
    assert by_hhmm["10:05"]["direction"] == "PUT"
    assert abs(by_hhmm["10:00"]["win_rate"] - 7 / 9) < 1e-9, by_hhmm
    assert abs(by_hhmm["10:05"]["win_rate"] - 1 / 9) < 1e-9, by_hhmm
    assert by_hhmm["10:01"]["direction"] == "CALL"
    assert abs(by_hhmm["10:01"]["win_rate"] - 7 / 9) < 1e-9, by_hhmm
    print("PASS Fix 41a) stats engine win_rate is the TRUE win% "
          "(WHITEOUT 0.22/0.89, BLACKOUT 0.78/0.11); t1 kept aside")


def test_fix41_raw_engine_win_rate_matches_stats_engine():
    """Same numbers through the RAW engine (days data): its
    win_rate must equal the stats engine's true win% (raw <->
    stats equivalence, Fix 33), and the direction still comes
    from the T-1 majority."""
    # 9 days: T-1 (09:59) CALL every day; T (10:00) CALL 2 days,
    # PUT 7 days. WHITEOUT -> CALL, MTG1-aware true win% 3/9
    # (2 M1 wins + 1 recovery); BLACKOUT -> PUT, 9/9 (7 M1
    # wins + 2 recoveries). Fix 65: the MTG1-aware win%.
    days = []
    for di in range(9):
        day = make_day("AAA_otc", DATES_9[di], seed=300 + di)
        force_candle(day, "09:59", "CALL")
        force_candle(day, "10:00", "CALL" if di < 2 else "PUT")
        days.append(to_raw(day))
    wo = generate_prev_minute_signals(
        days, "AAA_otc", "10:00", "10:00", mode="WHITEOUT",
        min_win_rate=0.20)
    assert len(wo) == 1, wo
    assert wo[0]["direction"] == "CALL"
    # Fix 65: MTG1-aware — 2 M1 wins + 1 recovered loss
    # (a PUT day whose T+1 10:01 went CALL) = 3/9, not 2/9.
    assert abs(wo[0]["win_rate"] - 3 / 9) < 1e-9, wo
    assert wo[0]["t1_win_rate"] == 1.0
    bo = generate_prev_minute_signals(
        days, "AAA_otc", "10:00", "10:00", mode="BLACKOUT",
        min_win_rate=0.20)
    assert len(bo) == 1, bo
    assert bo[0]["direction"] == "PUT"
    # Fix 65: MTG1-aware — 7 M1 wins + BOTH CALL-day losses
    # recovered (their T+1 10:01 went PUT) = 9/9 = 1.0.
    assert abs(bo[0]["win_rate"] - 1.0) < 1e-9, bo
    # Stats engine on the same data gives the same win_rate.
    # (Fetch stats from 09:59 so the T-1 minute is included —
    # get_minute_stats only returns minutes inside [start, end].)
    db, tmp = _tmp_db()
    for di, date_str in enumerate(DATES_9):
        day = make_day("AAA_otc", date_str, seed=300 + di)
        force_candle(day, "09:59", "CALL")
        force_candle(day, "10:00", "CALL" if di < 2 else "PUT")
        db.insert_candles("AAA_otc", rows_from_raw(to_raw(day)))
    stats = db.get_minute_stats(["AAA_otc"], DATES_9,
                                "09:59", "10:00").get("AAA_otc", {})
    wo_s = generate_prev_minute_signals_from_stats(
        stats, "AAA_otc", "10:00", "10:00", mode="WHITEOUT",
        min_win_rate=0.20, n_days=9)
    assert len(wo_s) == 1, wo_s
    assert wo_s[0]["win_rate"] == wo[0]["win_rate"], (wo_s, wo)
    assert wo_s[0]["direction"] == wo[0]["direction"]
    print("PASS Fix 41a) raw engine win_rate == stats engine win_rate "
          "(true win%, directions from T-1 majority)")


def test_fix41_cross_filter_ranks_true_win_rate_first():
    """(a) selection: two candidates 2 minutes apart on the SAME
    asset, same direction (a same-move dedupe conflict — only
    one can be kept). The high-T-1-consistency / low-true-win%
    one must LOSE to the high-true-win% one — before Fix 41
    the 1.0-consistency candidate won. (Fix 64: the old 7-min
    gap that used to force this choice is gone; the dedupe
    forces it now, on the same asset.)"""
    hi_cons = {"asset": "AAA_otc", "hhmm": "10:00", "direction": "CALL",
               "win_rate": 2 / 9, "t1_win_rate": 1.0, "strength": 0.9,
               "calls": 0, "puts": 9, "days": 9}
    hi_true = {"asset": "AAA_otc", "hhmm": "10:02", "direction": "CALL",
               "win_rate": 8 / 9, "t1_win_rate": 5 / 9, "strength": 0.9,
               "calls": 8, "puts": 1, "days": 9}
    kept = cross_asset_filter([hi_cons, hi_true], min_win_rate=0.20,
                              apply_dedupe=True, min_per_hour=3,
                              floor_win_rate=0.20)
    assert [s["hhmm"] for s in kept] == ["10:02"], kept
    assert kept[0]["asset"] == "AAA_otc"
    print("PASS Fix 41a) cross_asset_filter selects the high TRUE "
          "win% candidate over the high T-1-consistency one")


def test_fix41_one_day_keeps_old_behaviour():
    """(e) With 1 day, win_rate stays the T-1 consistency (1.0)
    and the signal is kept — the live/sample path is unchanged
    (its 'win_rate is always 1.0' assumption still holds)."""
    day = make_day("AAA_otc", DATES_9[0], seed=310)
    force_candle(day, "09:59", "CALL")
    force_candle(day, "10:00", "PUT")  # T went AGAINST the signal
    days = [to_raw(day)]
    wo = generate_prev_minute_signals(
        days, "AAA_otc", "10:00", "10:00", mode="WHITEOUT")
    assert len(wo) == 1, wo
    assert wo[0]["win_rate"] == 1.0, wo  # T-1 consistency, not 0.0
    assert wo[0]["direction"] == "CALL"
    stats = {"09:59": _stats_entry(1, 0), "10:00": _stats_entry(0, 1)}
    wo_s = generate_prev_minute_signals_from_stats(
        stats, "AAA_otc", "10:00", "10:00", mode="WHITEOUT",
        min_win_rate=0.70, n_days=1)
    assert len(wo_s) == 1, wo_s
    assert wo_s[0]["win_rate"] == 1.0, wo_s
    print("PASS Fix 41e) 1-day BW keeps win_rate 1.0 (T-1 "
          "consistency); live path unchanged")


# ---------------------------------------------------------------------------
# (b) End to end: GOOD minutes (true win% 1.0) beat BAD minutes
# (T-1 consistency 1.0, true win% 0.78) in every hour
# ---------------------------------------------------------------------------

def _seed_good_bad(db, assets, dates, mode):
    """Per asset, per hour 00/01/02: GOOD minutes (T-1 split 6/3,
    T matches the signal direction 9/9 -> true win% 1.0) and BAD
    minutes (T-1 unanimous 9/0, T matches 7/9 -> true win%
    0.78). Good: asset 0 at :05/:20, asset 1 at :12/:27. Bad:
    asset 0 at :35/:50, asset 1 at :42/:57. Returns
    (good, bad) as sets of (asset, hhmm). Fix 65: the BAD
    minutes' loss-day T+1 is forced opposite, so no MTG1
    recovery lifts their true win% — it stays 0.78."""
    good_min = [["05", "20"], ["12", "27"]]
    bad_min = [["35", "50"], ["42", "57"]]
    good, bad = set(), set()
    for ai, asset in enumerate(assets):
        for di, date_str in enumerate(dates):
            day = make_day(asset, date_str, seed=900 + ai * 37 + di)
            for hour in ("00", "01", "02"):
                for mm in good_min[ai]:
                    t = f"{hour}:{mm}"
                    prev = f"{hour}:{int(mm) - 1:02d}"
                    # T-1: CALL days 0-5, PUT days 6-8 (majority CALL).
                    force_candle(day, prev, "CALL" if di < 6 else "PUT")
                    # Signal direction: BLACKOUT PUT / WHITEOUT CALL.
                    sig = "PUT" if mode == "BLACKOUT" else "CALL"
                    force_candle(day, t, sig)  # T matches 9/9
                    good.add((asset, t))
                for mm in bad_min[ai]:
                    t = f"{hour}:{mm}"
                    prev = f"{hour}:{int(mm) - 1:02d}"
                    force_candle(day, prev, "CALL")  # unanimous
                    sig = "PUT" if mode == "BLACKOUT" else "CALL"
                    # T matches 7/9 days, opposite on days 7-8.
                    force_candle(day, t,
                                 sig if di < 7 else
                                 ("CALL" if sig == "PUT" else "PUT"))
                    # Fix 65: on the two loss days (7-8) the NEXT
                    # minute is forced to the OPPOSITE of the
                    # signal direction, so the loss can NOT recover
                    # via MTG1 — the BAD minute's MTG1 TRUE win%
                    # stays 7/9 = 0.78 (below the 0.92 bar), and
                    # its validation win% is 1/3 (below the 0.60
                    # floor). Without this, the background T+1
                    # recovered both losses and the BAD minute
                    # scored MTG1 9/9 = 1.0 — indistinguishable
                    # from GOOD, and the test's premise broke.
                    if di >= 7:
                        nxt = f"{hour}:{int(mm) + 1:02d}"
                        force_candle(
                            day, nxt,
                            "CALL" if sig == "PUT" else "PUT")
                    bad.add((asset, t))
            db.insert_candles(asset, rows_from_raw(to_raw(day)))
    return good, bad


def _signal_lines(text):
    return re.findall(r"([A-Z0-9]+-OTC),(\d{2}:\d{2}) M1(?: (CALL|PUT))?",
                      text)


def _run_bw_e2e_good_bad(mode):
    db, tmp = _tmp_db()
    assets = ["AAA_otc", "BBB_otc"]
    good, bad = _seed_good_bad(db, assets, DATES_9, mode)
    user_data = {"fs_asset": "ALL", "fs_days": 9,
                 "fs_mode": f"{mode} FS", "fs_pct": 92}
    text = handlers._compute_futures_text_db_sync(
        user_data, "00:00", "02:59", db)
    lines = _signal_lines(text)
    got = {(a.replace("-OTC", "_otc"), h) for a, h, _ in lines}
    per_hour = Counter(h[:2] for _, h, _ in lines)
    return text, got, per_hour, good, bad


def test_fix41_e2e_blackout_good_beats_bad():
    """(b) Blackout end-to-end: every hour >= 2 signals; the
    GOOD minutes (true win% 1.0) are selected and NO bad minute
    (T-1 consistency 1.0, true win% 0.78) appears — before Fix 41
    the bad minutes ranked first and the hour ended up topped-up
    with 0.78 signals instead."""
    text, got, per_hour, good, bad = _run_bw_e2e_good_bad("BLACKOUT")
    assert got, text[:500]
    for hour in ("00", "01", "02"):
        assert per_hour[hour] >= 2, (hour, per_hour)
        assert len([g for g in got if g[1][:2] == hour
                    and g in good]) >= 2, (hour, got)
    assert not (got & bad), f"bad minutes selected: {got & bad}"
    assert all(d == "" for _, _, d in _signal_lines(text)), text[:300]
    print("PASS Fix 41b) Blackout e2e: every hour >= 2, GOOD minutes "
          "selected, no BAD minute in the output")


def test_fix41_e2e_whiteout_good_beats_bad():
    """(b) Whiteout end-to-end: same guarantee as Blackout."""
    text, got, per_hour, good, bad = _run_bw_e2e_good_bad("WHITEOUT")
    assert got, text[:500]
    for hour in ("00", "01", "02"):
        assert per_hour[hour] >= 2, (hour, per_hour)
        assert len([g for g in got if g[1][:2] == hour
                    and g in good]) >= 2, (hour, got)
    assert not (got & bad), f"bad minutes selected: {got & bad}"
    assert all(d == "" for _, _, d in _signal_lines(text)), text[:300]
    print("PASS Fix 41b) Whiteout e2e: every hour >= 2, GOOD minutes "
          "selected, no BAD minute in the output")


# ---------------------------------------------------------------------------
# (d) OTC is unchanged
# ---------------------------------------------------------------------------

def test_fix41_otc_unchanged():
    """(d) OTC mode: the OTC engine, the cross filter and the
    Fix 30 OTC branch were not touched by Fix 41, so the OTC
    e2e result equals an independent recomputation of the same
    pipeline (same approach as the Fix 38 OTC test). Fix 61
    (the owner, 2026-12-02): OTC now validates when N >= 6,
    so the recomputed pipeline here is the NEW one — selection
    stats (9 days -> 6+3), validation annotation, Fix 30 with
    the validation floor (N=9 -> 60%), and the two-tier
    top-up. The OLD pipeline comparison (no validation at all)
    lives in test_fix_61's N<6 test. Fix 63 (the owner,
    2026-12-02): the per-hour top-up is OFF in all four
    modes, so the recomputed pipeline here is the Fix 63 one
    — cross_asset_filter(min_per_hour=0), no _top_up_bw_hours
    call."""
    db, tmp = _tmp_db()
    assets = [f"AST{i:02d}_otc" for i in range(10)]
    for ai, asset in enumerate(assets):
        for i, date_str in enumerate(DATES_9):
            day = make_day(asset, date_str, seed=500 + ai * 37 + i)
            db.insert_candles(asset, rows_from_raw(to_raw(day)))
    user_data = {"fs_asset": "ALL", "fs_days": 9,
                 "fs_mode": "OTC FS", "fs_pct": 92}
    text = handlers._compute_futures_text_db_sync(
        user_data, "00:00", "23:00", db)
    from bot.signal_engine import (  # noqa: E402
        annotate_validation, split_validation_dates, validation_floor)
    sel_dates, val_dates = split_validation_dates(DATES_9)
    sel_stats = db.get_minute_stats(assets, sel_dates,
                                    "00:00", "23:00")
    val_stats = db.get_minute_stats(assets, val_dates,
                                    "00:00", "23:00")
    all_signals = []
    for a in assets:
        all_signals.extend(generate_futures_signals_from_stats(
            sel_stats.get(a, {}), a, "00:00", "23:00",
            min_win_rate=0.72, apply_gap=False,
            n_days=len(sel_dates)))
    annotate_validation(all_signals, val_stats)
    # Fix 66: the two gates run BEFORE the ranking / dedupe /
    # caps (mirroring the handler) — a gate-failing signal must
    # not win a dedupe or cap slot over a gate-passing one.
    gated, _rem, dropped = handlers._filter_win_rate(
        all_signals, 0.92, None, False, stats_by_asset=None,
        val_floor=validation_floor(len(DATES_9)),
        return_dropped=True)
    kept = cross_asset_filter(gated, min_win_rate=0.92,
                              apply_dedupe=True, min_per_hour=0,
                              floor_win_rate=0.72)
    # Fix 63: NO top-up — the dropped candidates stay dropped.
    expected = {(s["asset"].upper().replace("_OTC", "-OTC"), s["hhmm"])
                for s in kept}
    got = {(a, h) for a, h, _ in _signal_lines(text)}
    assert got == expected, (len(got), len(expected),
                             sorted(got ^ expected)[:5])
    # And the OTC engine's win_rate is still the majority vote
    # (not a T-1 anything): a 6-day selection-stats minute
    # reports (direction wins + MTG1 recoveries)/votes exactly
    # (Fix 65: the vote is MTG1-aware now).
    st = sel_stats[assets[0]]
    sigs = generate_futures_signals_from_stats(
        st, assets[0], "00:00", "23:00", min_win_rate=0.72,
        apply_gap=False, n_days=len(sel_dates))
    for s in sigs:
        c = st[s["hhmm"]]["calls"] if s["direction"] == "CALL" \
            else st[s["hhmm"]]["puts"]
        v = st[s["hhmm"]]["calls"] + st[s["hhmm"]]["puts"]
        assert abs(s["win_rate"] - (c + s.get("mtg_wins", 0)) / v) \
            < 1e-9, s
    print("PASS Fix 41d) OTC unchanged: e2e == independent pipeline, "
          "OTC win_rate still the majority vote")


if __name__ == "__main__":
    test_fix41_stats_engine_win_rate_is_true_win_rate()
    test_fix41_raw_engine_win_rate_matches_stats_engine()
    test_fix41_cross_filter_ranks_true_win_rate_first()
    test_fix41_one_day_keeps_old_behaviour()
    test_fix41_e2e_blackout_good_beats_bad()
    test_fix41_e2e_whiteout_good_beats_bad()
    test_fix41_otc_unchanged()
    print("ALL FIX 41 TESTS PASSED")
