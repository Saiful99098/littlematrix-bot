"""Fix 38 — Blackout/Whiteout minimum-per-hour top-up (the owner,
2026-11-30).

Problem: Blackout/Whiteout FS with ALL assets + max % (92%+) +
max days (9-10) + window 00:00-23:00 returned only ~6 signals for
the WHOLE day — most hours empty. Cause (measured, local SQLite,
30 assets x 9 days, 92%): the Fix 24 round-robin DID fill every
hour (95 signals, 3-6/hour), but Fix 30 then recomputed the TRUE
BW win% (how often T actually went in the signal direction) and
dropped 94 of 95 (Blackout) / 95 of 95 (Whiteout) — the true BW
win% clusters at 30-69% (T-1 -> T persistence is weak), and at
9 days + 92% a signal needs a perfect 9/9 record. Only 11
(Blackout) / 7 (Whiteout) dropped signals sat above the 72%
floor. OTC was fine (93 -> 87, only 6 dropped).

Fix: after Fix 30, BW-only, top sparse hours (< 3 signals) back
up from the DROPPED candidates, best true win% first, down to
the floor max(typed% - 20, 60%), respecting the 7-min gap, the
max 6/hour cap and the per-2h cap. OTC / Real Market unchanged
(Fix 30 drop, no re-fill).

Run: python tests/test_fix_38.py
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
    cross_asset_filter, generate_prev_minute_signals_from_stats)

DATES_9 = ["2026-11-2%d" % d for d in range(1, 10)]  # 21..29 Nov


def _sig(asset, hhmm, direction, true_wr, strength=0.5, win_rate=1.0):
    """A signal dict as _filter_win_rate returns it (dropped ones
    carry _true_wr)."""
    return {"asset": asset, "hhmm": hhmm, "direction": direction,
            "win_rate": win_rate, "strength": strength,
            "_true_wr": true_wr}


def test_fix38_topup_fills_sparse_hour_to_3():
    """(a) An hour with 0 kept signals and 3+ above-floor dropped
    candidates ends up with 3, all >= floor."""
    kept = [_sig("AAA_otc", "09:10", "PUT", 1.0)]
    dropped = [
        _sig("AAA_otc", "01:05", "PUT", 0.89),
        _sig("BBB_otc", "01:12", "PUT", 0.85),
        _sig("AAA_otc", "01:20", "CALL", 0.80),
        _sig("BBB_otc", "01:27", "CALL", 0.75),
        _sig("AAA_otc", "01:35", "PUT", 0.60),  # below floor 0.72
    ]
    out = handlers._top_up_bw_hours(kept, dropped, 0.72, min_per_hour=3)
    by_hour = Counter(s["hhmm"][:2] for s in out)
    assert by_hour["01"] == 3, by_hour
    assert by_hour["09"] == 1, by_hour  # untouched hour
    added = [s for s in out if s["hhmm"][:2] == "01"]
    assert all(s["_true_wr"] >= 0.72 for s in added), added
    # The below-floor candidate (0.60) is never added.
    assert not any(s["hhmm"] == "01:35" for s in out)
    # Best true win% first: 0.89, 0.85, 0.80 — not the 0.75 one.
    assert sorted(s["_true_wr"] for s in added) == [0.80, 0.85, 0.89]


def test_fix38_hour_already_full_is_unchanged():
    """(b) An hour that already has >= 3 signals at the typed %
    gets no top-up."""
    kept = [_sig("AAA_otc", f"05:{m:02d}", "PUT", 1.0)
            for m in (5, 20, 35)]
    dropped = [_sig("BBB_otc", "05:50", "CALL", 0.85)]
    out = handlers._top_up_bw_hours(kept, dropped, 0.72, min_per_hour=3)
    assert len(out) == 3
    assert out == sorted(kept, key=lambda s: (s["hhmm"], s["asset"]))


def test_fix38_topup_respects_gap_and_cap():
    """(c) A candidate within 7 minutes of a kept signal is
    skipped (the next-best is tried); an hour never exceeds 6."""
    kept = [_sig("AAA_otc", "03:10", "PUT", 1.0),
            _sig("AAA_otc", "03:40", "PUT", 1.0)]
    dropped = [
        _sig("BBB_otc", "03:14", "CALL", 0.90),  # 4 min from 03:10
        _sig("BBB_otc", "03:25", "CALL", 0.88),  # 15 min away: OK
        _sig("AAA_otc", "03:47", "PUT", 0.86),   # 7 min from 03:40: OK
        _sig("BBB_otc", "03:55", "PUT", 0.84),
    ]
    out = handlers._top_up_bw_hours(kept, dropped, 0.72, min_per_hour=4)
    hhmm = sorted(s["hhmm"] for s in out)
    assert "03:14" not in hhmm  # gap-blocked (4 min from 03:10)
    assert "03:25" in hhmm and "03:47" in hhmm  # next-best tried
    assert "03:55" not in hhmm  # stops at min_per_hour=4
    assert len([s for s in out if s["hhmm"][:2] == "03"]) == 4
    mins = sorted(int(h[:2]) * 60 + int(h[3:]) for h in hhmm)
    assert all(b - a >= 7 for a, b in zip(mins, mins[1:])), hhmm


def _seed_bw(db, assets, dates, mode):
    """Seed a DB with a forced BW pattern: for each asset and each
    hour 00/01/02, three target minutes (staggered >= 7 min apart
    across assets) whose T-1 votes are unanimous (consistency 1.0)
    and whose TRUE win% is 8/9 = 0.89 (below the typed 92%, above
    the 72% floor) — so Fix 30 drops them and Fix 38 restores
    them. Blackout: T-1 CALL -> direction PUT, T PUT 8/9 days.
    Whiteout: T-1 CALL -> direction CALL, T CALL 8/9 days."""
    minutes = [["05", "20", "35"], ["12", "27", "42"]]
    for ai, asset in enumerate(assets):
        for di, date_str in enumerate(dates):
            day = make_day(asset, date_str, seed=900 + ai * 37 + di)
            for hour in ("00", "01", "02"):
                for mm in minutes[ai % len(minutes)]:
                    t = f"{hour}:{mm}"
                    prev = f"{hour}:{int(mm) - 1:02d}"
                    force_candle(day, prev, "CALL")
                    if mode == "BLACKOUT":
                        # T PUT on days 0-7, CALL on day 8 (odd one).
                        force_candle(day, t, "PUT" if di < 8 else "CALL")
                    else:  # WHITEOUT
                        force_candle(day, t, "CALL" if di < 8 else "PUT")
            db.insert_candles(asset, rows_from_raw(to_raw(day)))


def _signal_lines(text):
    """BW/OTC signal lines (asset,HH:MM M1 [CALL|PUT]) from a result."""
    return re.findall(r"([A-Z0-9]+-OTC),(\d{2}:\d{2}) M1(?: (CALL|PUT))?",
                      text)


def _run_bw_e2e(mode):
    db, tmp = _tmp_db()
    _seed_bw(db, ["AAA_otc", "BBB_otc"], DATES_9, mode)
    user_data = {"fs_asset": "ALL", "fs_days": 9,
                 "fs_mode": f"{mode} FS", "fs_pct": 92}
    text = handlers._compute_futures_text_db_sync(
        user_data, "00:00", "02:59", db)
    lines = _signal_lines(text)
    per_hour = Counter(h[:2] for _, h, _ in lines)
    return text, lines, per_hour


def test_fix38_e2e_blackout_hours_filled():
    """(e) Blackout end-to-end: every hour in 00:00-02:59 ends with
    >= 2 signals in BW format (no direction on the lines). Fix 63
    (the owner, 2026-12-02): the per-hour top-up is OFF, so the
    hours are filled by validation-passing signals only — the
    forced 8/9 (TRUE win% 0.89 < typed 92%) signals stay dropped
    and are NOT restored from the floor."""
    text, lines, per_hour = _run_bw_e2e("BLACKOUT")
    assert lines, text[:500]
    for hour in ("00", "01", "02"):
        assert per_hour[hour] >= 2, (hour, per_hour)
    assert all(d == "" for _, _, d in lines), lines  # no direction


def test_fix38_e2e_whiteout_hours_filled():
    """(e) Whiteout end-to-end: same guarantee as Blackout
    (Fix 63: no top-up — validation-passing signals only)."""
    text, lines, per_hour = _run_bw_e2e("WHITEOUT")
    assert lines, text[:500]
    for hour in ("00", "01", "02"):
        assert per_hour[hour] >= 2, (hour, per_hour)
    assert all(d == "" for _, _, d in lines), lines


def test_fix38_otc_unchanged():
    """(d) OTC mode: the top-up never ran there before Fix 61
    (Fix 30 drop, no re-fill), so a sparse OTC hour stayed
    sparse. Fix 61 (the owner, 2026-12-02) extends validation
    + the two-tier top-up to ALL FOUR modes when N >= 6, so
    the expected pipeline here is the NEW one — generation
    from the SELECTION stats (9 days -> 6+3), validation
    annotation, validation-first ranking, Fix 30 with the
    validation floor (N=9 -> 60%), and the top-up. The OLD
    pipeline comparison (no validation at all) lives in
    test_fix_61's N<6 test. Fix 63 (the owner, 2026-12-02):
    the per-hour top-up is OFF in all four modes, so the
    recomputed pipeline here is the Fix 63 one —
    cross_asset_filter(min_per_hour=0), no _top_up_bw_hours
    call — and the handler must match it exactly."""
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
    # Independent pipeline: the Fix 61 pipeline (selection
    # stats + validation + two-tier top-up).
    from bot.signal_engine import (  # noqa: E402
        annotate_validation, generate_futures_signals_from_stats,
        split_validation_dates, validation_floor)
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


def test_fix38_filter_returns_dropped_with_true_wr():
    """_filter_win_rate(return_dropped=True) hands back the dropped
    BW signals annotated with their recomputed true win%."""
    db, tmp = _tmp_db()
    _seed_bw(db, ["AAA_otc"], DATES_9, "BLACKOUT")
    stats = db.get_minute_stats(["AAA_otc"], DATES_9, "00:00", "02:59")
    sigs = generate_prev_minute_signals_from_stats(
        stats.get("AAA_otc", {}), "AAA_otc", "00:00", "02:59",
        mode="BLACKOUT", min_win_rate=0.72, n_days=9)
    assert sigs, "engine produced no signals"
    kept = cross_asset_filter(sigs, min_win_rate=0.80, apply_dedupe=True,
                              min_per_hour=3, floor_win_rate=0.72)
    # Fix 65: the cross filter used to run at 0.92, keeping only
    # the win_rate-1.0 signals — whose MTG1 TRUE win% is also
    # 1.0 (their one M1 loss recovered), so NOTHING was dropped
    # and the test's premise broke. At 0.80 the 0.889 signals
    # (forced, TRUE win% 8/9 when their loss does NOT recover)
    # reach the filter, so drops happen again and the
    # return_dropped=True behaviour is still exercised.
    kept2, _rem, dropped = handlers._filter_win_rate(
        kept, 0.92, None, True, stats_by_asset=stats,
        return_dropped=True)
    assert dropped, "expected dropped signals"
    for s in dropped:
        assert 0.0 <= s["_true_wr"] <= 1.0, s
    # The forced signals have true win% 8/9.
    assert any(abs(s["_true_wr"] - 8 / 9) < 1e-9 for s in dropped), dropped
    # Default callers still get the 2-tuple.
    out = handlers._filter_win_rate(kept, 0.92, None, True,
                                    stats_by_asset=stats)
    assert isinstance(out, tuple) and len(out) == 2


if __name__ == "__main__":
    test_fix38_topup_fills_sparse_hour_to_3()
    test_fix38_hour_already_full_is_unchanged()
    test_fix38_topup_respects_gap_and_cap()
    test_fix38_e2e_blackout_hours_filled()
    test_fix38_e2e_whiteout_hours_filled()
    test_fix38_otc_unchanged()
    test_fix38_filter_returns_dropped_with_true_wr()
    print("ALL FIX 38 TESTS PASSED")
