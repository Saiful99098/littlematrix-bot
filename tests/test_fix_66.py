"""Fix 66 (the owner, 2026-12-02): harden the MTG1-aware FS
selection from Fix 65.

Fix 65 proved MTG1 as a TRADING method helps (same M1-selected
set scored 81.2% M1-only -> 89.6% MTG1-aware) but MTG1 as a
SELECTION criterion hurts: the MTG1-selected list realised only
76.6% (36/47), because MTG1 win% is noisier (253 slots pass
both gates vs 23 M1-only) and ranking by MTG1 validation win%
displaces TRUE minutes with background slots whose edge comes
from a lucky/forced neighbour minute (AAA1 00:08: M1 sel 11/20,
but its T+1 00:09 is a forced CALL 20/20, so all 9 PUT losses
recover -> MTG1 sel/val 100%).

Fix 66 — two gates, in BOTH windows (selection + validation):
  (a) direct winner: M1 win% >= typed% AND M1 validation >=
      the validation floor (6-13 days 60%, 14-19 65%, 20-30 70%);
  (b) recovery slot: MTG1 win% >= typed% AND M1 win% >= the
      recovery floor max(typed% - 20, 60%), AND the same M1
      floor in validation (MTG1 validation >= floor).
Ranking is M1-validation-first, then MTG1 validation, then M1
selection. The M1 floor is the guard: a slot whose MTG1 win%
is inflated only by a forced neighbour minute (low M1 win%)
is excluded, while a genuine recovery signal (decent on M1,
pushed over the line by MTG1) is included. No new SQL (Fix 65's
LEAD query already returns both counts), no new UI, max 6/hour,
Fix 63 natural distribution, Fix 64 dedupe — all untouched.

Run: .venv-test/bin/python tests/test_fix_66.py
"""
import os
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from test_fixes_13_21 import _tmp_db
from test_fix_61 import (
    _history_dates, _score_mtg1, _seed_backtest_db, _score, _run_mode,
    _old_flow_otc,
)
from test_fix_63 import (
    _per_hour, _gaps_vary, _new_pipeline_otc,
)
from test_fix_64 import (
    _gaps, _median, _no_same_move_dup, _pipeline_otc,
)
from test_fix_65 import (
    _to_tuples, _to_key, _ASSETS, _UD_OTC_30,
)
from bot.signal_engine import (
    generate_futures_signals_from_stats,
    win_rate_from_stats, m1_win_rate_from_stats,
    split_validation_dates, validation_floor, annotate_validation,
    cross_asset_filter, is_same_move, hhmm_to_minutes,
)
from bot.handlers import _filter_win_rate, _fix66_passes
from bot import handlers  # noqa: E402  (display_asset below)


def _old65_set(db, assets, dates, start, end, min_wr=0.80,
               floor_wr=0.60):
    """The Fix 65 MTG1-selected set, recomputed with the OLD
    gates + OLD ranking on the same stats: engine (floor) ->
    annotate -> rank MTG1-validation-first -> keep MTG1 sel
    >= typed% AND MTG1 val >= floor -> dedupe + 6/hour cap.
    Used ONLY as the side-by-side comparison for (a): the Fix
    65 code itself is gone (Fix 66 replaced the gates and the
    ranking), so this local reimplementation is the honest
    same-DB Fix 65 reference. It must reproduce the recorded
    Fix 65 measurement (48 signals, 36/47 = 76.6% realised)
    on this fixture."""
    sel_dates, val_dates = split_validation_dates(dates)
    floor = validation_floor(len(dates))
    sel_stats = db.get_minute_stats(assets, sel_dates, start, end,
                                    mtg1=True)
    val_stats = db.get_minute_stats(assets, val_dates, start, end,
                                    mtg1=True)
    all_signals = []
    for a in assets:
        all_signals.extend(
            generate_futures_signals_from_stats(
                sel_stats.get(a, {}), a, start, end,
                min_win_rate=floor_wr, apply_gap=False,
                n_days=len(sel_dates)))
    annotate_validation(all_signals, val_stats)
    # Fix 65 ranking: MTG1 validation first, then MTG1 selection.
    all_signals.sort(key=lambda s: (-s.get("_val_wr",
                                           s.get("win_rate", 0.0)),
                                    -s.get("win_rate", 0.0),
                                    -s.get("strength", 0.0),
                                    s["hhmm"], s["asset"]))
    # Pass 1 — the cross_asset_filter old path: MTG1 sel >=
    # typed%, same-move dedupe, 6/hour + 12/2h caps.
    kept = []
    per_hour, per_2h = {}, {}
    for s in all_signals:
        if s.get("win_rate", 0.0) < min_wr:
            continue
        if any(is_same_move(s, k) for k in kept):
            continue
        hour = s["hhmm"][:2]
        if per_hour.get(hour, 0) >= 6:
            continue
        seg = hhmm_to_minutes(s["hhmm"]) // 120
        if per_2h.get(seg, 0) >= 12:
            continue
        kept.append(s)
        per_hour[hour] = per_hour.get(hour, 0) + 1
        per_2h[seg] = per_2h.get(seg, 0) + 1
    # Pass 2 — the Fix 65 gates (_filter_win_rate): MTG1 sel
    # >= typed% AND MTG1 val >= floor. (The handler ran the
    # caps first and the gates second, so an hour can end with
    # fewer than 6 — mirroring that order matters here.)
    out = [s for s in kept
           if s.get("win_rate", 0.0) >= min_wr
           and s.get("_val_wr", s.get("win_rate", 0.0)) >= floor]
    out.sort(key=lambda s: (s["hhmm"], s["asset"]))
    return out


def _true_minutes(asset_index, hours=range(8)):
    """TRUE minute hhmm strings for one asset in the Fix 61
    backtest fixture: the TRUE minute is :{i*6:02d} in every
    hour (see _seed_backtest_db: true_m = f"{h:02d}:{i*6:02d}")."""
    return {f"{h:02d}:{asset_index * 6:02d}" for h in hours}


def _gate_audit(signals, db, assets, dates, min_wr=0.80):
    """Every kept signal must pass one of the two Fix 66 gates
    (recomputed from the selection + validation stats, not
    trusted from the dicts). Returns (n_direct, n_recovery)
    and asserts the audit holds for every signal."""
    sel_dates, val_dates = split_validation_dates(dates)
    floor = validation_floor(len(dates))
    # Same rounding as _fix66_passes: 0.80 - 0.20 is
    # 0.6000000000000001 in binary floating point, which would
    # wrongly fail an exact-60% M1 win rate at the boundary.
    rec_floor = round(max(min_wr - 0.20, 0.60), 2)
    sel_stats = db.get_minute_stats(assets, sel_dates, "00:00",
                                    "07:59", mtg1=True)
    val_stats = db.get_minute_stats(assets, val_dates, "00:00",
                                    "07:59", mtg1=True)
    n_direct = n_recovery = 0
    for s in signals:
        st_sel = sel_stats.get(s["asset"], {}).get(s["hhmm"], {})
        st_val = val_stats.get(s["asset"], {}).get(s["hhmm"], {})
        sel_mtg, _ = win_rate_from_stats(st_sel, s["direction"])
        sel_m1, _ = m1_win_rate_from_stats(st_sel, s["direction"])
        val_mtg, _ = win_rate_from_stats(st_val, s["direction"])
        val_m1, _ = m1_win_rate_from_stats(st_val, s["direction"])
        sel_mtg = sel_mtg or 0.0
        sel_m1 = sel_m1 or 0.0
        val_mtg = val_mtg or 0.0
        val_m1 = val_m1 or 0.0
        direct = sel_m1 >= min_wr and val_m1 >= floor
        recovery = (sel_mtg >= min_wr and sel_m1 >= rec_floor
                    and val_mtg >= floor and val_m1 >= rec_floor)
        assert direct or recovery, (
            f"{s} passes NEITHER Fix 66 gate "
            f"(sel M1 {sel_m1:.0%} / MTG1 {sel_mtg:.0%}, "
            f"val M1 {val_m1:.0%} / MTG1 {val_mtg:.0%})")
        if direct:
            n_direct += 1
        else:
            n_recovery += 1
    return n_direct, n_recovery


def test_a_backtest_beats_baseline():
    """(a) HEADLINE backtest (same DB as Fix 65: 8 assets x 30
    days, 80%, 00:00-07:59, held-out day): the Fix 66 handler
    list, scored MTG1-aware (how it will be traded), must
    realise >= the M1-selected baseline 81.2% (39/48,
    M1-scored). Side by side, same DB: the Fix 65
    MTG1-selected set (~76.6%) and the M1-selected set
    (81.2% M1-scored / 89.6% MTG1-scored). Recovery signals
    (gate (b) only) must be present, and TRUE minutes must
    outnumber the Fix 65 set's — the flood displacement is
    what Fix 66 fixes."""
    db, tmp = _tmp_db()
    try:
        dates = _history_dates(30)
        held_out = _seed_backtest_db(db, _ASSETS, dates)
        # Fix 66: the real handler path.
        new66, _t = _run_mode(db, _UD_OTC_30, "00:00", "07:59")
        # Fix 65: the old MTG1-selected set, same DB.
        old65 = _old65_set(db, _ASSETS, dates, "00:00", "07:59")
        old65_t = _to_tuples(old65)
        # M1 baseline: the Fix 64 pipeline, M1-only stats.
        old64 = _pipeline_otc(db, _ASSETS, dates, "00:00", "07:59",
                              min_wr=0.80, floor_wr=0.60, mtg1=False)
        old64_t = _to_tuples(old64)
        w66, l66, _ = _score_mtg1(new66, held_out)
        w65, l65, _ = _score_mtg1(old65_t, held_out)
        wm1, lm1, _ = _score(old64_t, held_out)
        wm1m, lm1m, _ = _score_mtg1(old64_t, held_out)
        acc66 = w66 / (w66 + l66)
        acc65 = w65 / (w65 + l65)
        acc_m1 = wm1 / (wm1 + lm1)
        acc_m1_mtg = wm1m / (wm1m + lm1m)
        print(f"  M1-selected set, M1-scored   : {wm1}/{wm1 + lm1} "
              f"= {acc_m1:.1%} (baseline 81.2%)")
        print(f"  M1-selected set, MTG1-scored : {wm1m}/{wm1m + lm1m} "
              f"= {acc_m1_mtg:.1%} (MTG1 trading helps)")
        print(f"  Fix 65 MTG1-selected, MTG1-scored: "
              f"{w65}/{w65 + l65} = {acc65:.1%} "
              f"({len(old65)} signals, recorded 76.6%)")
        print(f"  Fix 66 handler, MTG1-scored  : {w66}/{w66 + l66} "
              f"= {acc66:.1%} ({len(new66)} signals)")
        assert abs(acc_m1 - 0.812) < 0.02, (
            f"M1 baseline moved: {acc_m1:.1%} (expected ~81.2%)")
        assert acc65 < 0.812, (
            f"Fix 65 problem did not reproduce: {acc65:.1%} — "
            "the comparison is meaningless if the old set is "
            "already above the baseline")
        assert acc66 >= 0.812, (
            f"Fix 66 realised {acc66:.1%}, below the M1-selected "
            f"baseline 81.2% — the hardening did not work")
        # Recovery signals (gate (b) only) must be present,
        # and every kept signal must pass one of the gates.
        kept66 = _new_pipeline_otc(db, _ASSETS, dates, "00:00",
                                   "07:59")
        assert {(a, h) for a, h, _d in new66} == \
            {(handlers.display_asset(s["asset"]), s["hhmm"])
             for s in kept66}, "handler != pipeline (Fix 66)"
        n_direct, n_recovery = _gate_audit(
            kept66, db, _ASSETS, dates)
        print(f"  gates: {n_direct} direct + {n_recovery} recovery "
              f"= {len(kept66)} signals")
        assert n_recovery >= 1, (
            "no recovery signal in the Fix 66 list — gate (b) "
            "never fired, the MTG1 winners the owner asked for "
            "are still missing")
        # TRUE minutes: Fix 66 must keep more of them than the
        # Fix 65 flood did (13-17 of 48 recorded).
        def _true_count(sigs):
            n = 0
            for s in sigs:
                asset = s["asset"] if isinstance(s, dict) \
                    else s[0].replace("-OTC", "_otc")
                hhmm = s["hhmm"] if isinstance(s, dict) else s[1]
                idx = int(asset[3]) if asset.startswith("AAA") \
                    else None
                if idx is not None and hhmm in _true_minutes(idx):
                    n += 1
            return n
        true66 = _true_count(kept66)
        true65 = _true_count(old65)
        print(f"  TRUE minutes: Fix 66 {true66}, Fix 65 {true65}")
        assert true66 > true65, (
            f"Fix 66 keeps {true66} TRUE minutes, not more than "
            f"Fix 65's {true65} — the displacement is not fixed")
        print("  (a) PASS")
    finally:
        tmp.cleanup()


def test_b_noise_slot_excluded():
    """(b) The AAA1 00:08-type noise slot — MTG1 sel/val 100%
    on a forced neighbour minute, M1 sel < 60% — must NOT be
    in the Fix 66 list, while it WAS in the Fix 65 set. The
    slot is found from the stats (not hardcoded): any slot
    with MTG1 sel >= 95% and MTG1 val >= 90% but M1 sel <
    60%."""
    db, tmp = _tmp_db()
    try:
        dates = _history_dates(30)
        _seed_backtest_db(db, _ASSETS, dates)
        sel_dates, val_dates = split_validation_dates(dates)
        sel_stats = db.get_minute_stats(_ASSETS, sel_dates, "00:00",
                                        "07:59", mtg1=True)
        val_stats = db.get_minute_stats(_ASSETS, val_dates, "00:00",
                                        "07:59", mtg1=True)
        noise = []
        for a in _ASSETS:
            for hhmm, st in sel_stats.get(a, {}).items():
                calls, puts = st["calls"], st["puts"]
                votes = calls + puts
                if votes == 0:
                    continue
                direction = "CALL" if calls > puts else "PUT"
                sel_mtg, _ = win_rate_from_stats(st, direction)
                sel_m1, _ = m1_win_rate_from_stats(st, direction)
                vst = val_stats.get(a, {}).get(hhmm, {})
                val_mtg, _ = win_rate_from_stats(vst, direction)
                if (sel_mtg or 0) >= 0.95 and (val_mtg or 0) >= 0.90 \
                        and (sel_m1 or 0) < 0.60:
                    noise.append((a, hhmm, direction, sel_m1,
                                  sel_mtg, val_mtg))
        print(f"  neighbour-inflated slots found: {len(noise)}")
        for n in noise[:5]:
            print(f"    {n[0]} {n[1]} {n[2]}: M1 sel {n[3]:.0%}, "
                  f"MTG1 sel {n[4]:.0%}, MTG1 val {n[5]:.0%}")
        assert noise, (
            "no neighbour-inflated slot in the fixture — the "
            "Fix 65 Finding #1 case did not reproduce")
        new66, _t = _run_mode(db, _UD_OTC_30, "00:00", "07:59")
        new_keys = {(a.replace("-OTC", "_otc"), h)
                    for a, h, _d in new66}
        old65 = _old65_set(db, _ASSETS, dates, "00:00", "07:59")
        old_keys = {(s["asset"], s["hhmm"]) for s in old65}
        leaked = [(a, h) for a, h, _d, *_ in noise
                  if (a, h) in new_keys]
        assert not leaked, (
            f"noise slots leaked into Fix 66: {leaked}")
        was_in = [(a, h) for a, h, _d, *_ in noise
                  if (a, h) in old_keys]
        print(f"  noise slots in Fix 65 set: {len(was_in)} "
              f"(Fix 66: 0)")
        assert was_in, (
            "the noise slots were not in the Fix 65 set either "
            "— the comparison proves nothing")
        print("  (b) PASS")
    finally:
        tmp.cleanup()


def test_c_two_gates_unit():
    """(c) The two gates, unit level — _filter_win_rate on
    hand-built dicts (OTC branch) and on hand-built stats
    (BW branch), plus the m1_win_rate_from_stats math and the
    annotate_validation _val_m1_wr annotation."""
    # m1_win_rate_from_stats math: calls=6, puts=4, mtg_calls=2
    # -> CALL M1 0.60 (MTG1-aware is 0.80).
    st = {"calls": 6, "puts": 4, "mtg_calls": 2, "mtg_puts": 0}
    m1c, votes = m1_win_rate_from_stats(st, "CALL")
    assert (m1c, votes) == (0.60, 10), (m1c, votes)
    m1p, _ = m1_win_rate_from_stats(st, "PUT")
    assert m1p == 0.40, m1p
    wr, _ = win_rate_from_stats(st, "CALL")
    assert wr == 0.80, wr  # MTG1-aware, unchanged
    # annotate_validation sets _val_m1_wr (M1-only) next to _val_wr.
    sigs = [{"asset": "AAA_otc", "hhmm": "09:00", "direction": "CALL",
             "win_rate": 0.90, "_m1_wr": 0.80, "strength": 0.9}]
    annotate_validation(sigs, {"AAA_otc": {"09:00": dict(st)}})
    assert sigs[0]["_val_wr"] == 0.80, sigs[0]
    assert sigs[0]["_val_m1_wr"] == 0.60, sigs[0]
    # OTC branch, typed 80%, val floor 70% (30 days).
    def _sig(mtg, m1, vmtg, vm1):
        return {"asset": "AAA_otc", "hhmm": "10:00",
                "direction": "CALL", "win_rate": mtg,
                "_m1_wr": m1, "_val_wr": vmtg, "_val_m1_wr": vm1,
                "strength": 0.9}
    cases = [
        # (mtg, m1, vmtg, vm1, keep?, why)
        (0.85, 0.85, 0.80, 0.75, True, "direct winner"),
        (0.85, 0.70, 0.80, 0.65, True, "recovery slot"),
        (1.00, 0.55, 1.00, 0.50, False, "noise: M1 55% < 60%"),
        (0.87, 0.87, 0.60, 0.60, False, "LUCKY-like: val 60% < 70%"),
        (0.85, 0.60, 0.75, 0.60, True, "recovery floor boundary"),
        (0.79, 0.79, 0.90, 0.90, False, "MTG1 sel 79% < typed 80%"),
    ]
    for mtg, m1, vmtg, vm1, keep, why in cases:
        kept, _ = _filter_win_rate(
            [_sig(mtg, m1, vmtg, vm1)], 0.80, None, False,
            stats_by_asset=None, val_floor=0.70)
        assert bool(kept) == keep, (why, kept)
    # No-validation path (val_floor None): selection gates only.
    kept, _ = _filter_win_rate(
        [_sig(0.85, 0.70, 0.80, 0.65)], 0.80, None, False,
        stats_by_asset=None, val_floor=None)
    assert len(kept) == 1, kept
    kept, _ = _filter_win_rate(
        [_sig(1.00, 0.55, 1.00, 0.50)], 0.80, None, False,
        stats_by_asset=None, val_floor=None)
    assert kept == [], kept
    # BW stats branch: same gates from the aggregated counts.
    stats = {"AAA_otc": {"10:00": dict(st)}}  # CALL: M1 0.60, MTG1 0.80
    sigs = [{"asset": "AAA_otc", "hhmm": "10:00",
             "direction": "CALL", "win_rate": 0.80,
             "_m1_wr": 0.60, "_val_wr": 0.80, "_val_m1_wr": 0.60,
             "t1_win_rate": 0.60, "days": 10}]
    kept, _ = _filter_win_rate(sigs, 0.80, None, True,
                               stats_by_asset=stats, val_floor=0.70)
    assert len(kept) == 1 and kept[0].get("_true_wr") == 0.80, kept
    assert kept[0].get("_m1_wr") == 0.60, kept
    # BW noise: M1 0.50, MTG1 1.00 (all losses recover) -> out.
    st_noise = {"calls": 10, "puts": 10, "mtg_calls": 10,
                "mtg_puts": 0}
    stats_n = {"AAA_otc": {"10:00": dict(st_noise)}}
    kept_n, _ = _filter_win_rate(sigs, 0.80, None, True,
                                 stats_by_asset=stats_n,
                                 val_floor=0.70)
    assert kept_n == [], kept_n
    print("  (c) PASS")


def test_d_ranking_m1_validation_first():
    """(d) Ranking is M1-validation-first: when the same-move
    dedupe forces a choice (same asset + same direction within
    3 minutes), cross_asset_filter keeps the high-M1-validation
    signal even though its MTG1 validation win% is lower —
    and without any validation annotation the order is the old
    MTG1-aware win_rate order (control). The mirror of the
    Fix 61d test, with the Fix 66 key order."""
    hi_mtg = {"asset": "AAA_otc", "hhmm": "09:00", "direction": "CALL",
              "win_rate": 0.95, "_val_wr": 0.95, "_val_m1_wr": 0.50,
              "_m1_wr": 0.90, "strength": 0.9}
    hi_m1 = {"asset": "AAA_otc", "hhmm": "09:02", "direction": "CALL",
             "win_rate": 0.80, "_val_wr": 0.80, "_val_m1_wr": 0.85,
             "_m1_wr": 0.75, "strength": 0.9}
    kept = cross_asset_filter([hi_mtg, hi_m1], min_win_rate=0.70,
                              apply_dedupe=True, min_per_hour=0)
    assert [s["hhmm"] for s in kept] == ["09:02"], kept
    # Control: no validation annotation anywhere -> the
    # MTG1-aware win_rate order (the old order).
    c1 = {k: v for k, v in hi_mtg.items()
          if k not in ("_val_wr", "_val_m1_wr")}
    c2 = {k: v for k, v in hi_m1.items()
          if k not in ("_val_wr", "_val_m1_wr")}
    kept2 = cross_asset_filter([c1, c2], min_win_rate=0.70,
                               apply_dedupe=True, min_per_hour=0)
    assert [s["hhmm"] for s in kept2] == ["09:00"], kept2
    print("  (d) PASS")


def test_e_caps_distribution_gaps():
    """(e) Caps + natural distribution + natural gaps on the
    Fix 66 handler list (same backtest DB): max 6/hour,
    per-hour counts NOT all 3 (Fix 63 top-up still off), gaps
    vary (min < 7 and max > 7, Fix 64), no same-move
    duplicate survives."""
    db, tmp = _tmp_db()
    try:
        dates = _history_dates(30)
        _seed_backtest_db(db, _ASSETS, dates)
        sigs, _t = _run_mode(db, _UD_OTC_30, "00:00", "07:59")
        assert sigs, "expected signals"
        counts = _per_hour(sigs)
        assert all(counts[h] <= 6 for h in counts), dict(counts)
        assert not all(n == 3 for n in counts.values()), counts
        kept = _new_pipeline_otc(db, _ASSETS, dates, "00:00", "07:59")
        kept_t = _to_tuples(kept)
        gaps = _gaps(kept_t)
        assert _gaps_vary(kept_t), f"gaps do not vary: {gaps}"
        assert min(gaps) < 7 and max(gaps) > 7, (
            f"gaps look fixed: min {min(gaps)} max {max(gaps)}")
        assert _no_same_move_dup(kept_t), "same-move duplicate kept"
        print(f"  per-hour {dict(counts)}, gaps min {min(gaps)} "
              f"median {_median(gaps)} max {max(gaps)}")
        print("  (e) PASS")
    finally:
        tmp.cleanup()


def test_f_all_four_modes():
    """(f) All 4 FS modes inherit Fix 66: handler == the
    independent pipeline for OTC / Real / Blackout / Whiteout
    (the Fix 65j pattern, fresh DB per mode so each mode's
    asset set is exactly the pipeline's)."""
    dates = _history_dates(30)
    # OTC
    db, tmp = _tmp_db()
    try:
        _seed_backtest_db(db, _ASSETS, dates)
        sigs, _t = _run_mode(db, _UD_OTC_30, "00:00", "07:59")
        kept = _new_pipeline_otc(db, _ASSETS, dates, "00:00", "07:59")
        assert {(a, h) for a, h, _d in sigs} == \
            {(handlers.display_asset(s["asset"]), s["hhmm"])
             for s in kept}, "OTC"
        assert all(_per_hour(sigs)[h] <= 6 for h in _per_hour(sigs))
        assert _no_same_move_dup(sigs)
    finally:
        tmp.cleanup()
    # Real (non-_otc assets, same fixture shape as Fix 61 h1)
    db2, tmp2 = _tmp_db()
    try:
        real_assets = ["EURUSD", "GBPUSD", "AUDJPY", "NZDUSD",
                       "USDCAD", "USDCHF", "EURGBP", "AUDUSD"]
        from test_fix_61 import _insert_window_days, _otc_force  # noqa: E402
        for i, a in enumerate(real_assets):
            _insert_window_days(db2, a, dates, _otc_force(i, range(2)),
                                seed_base=1100 + i * 29, end="01:59")
        sigs_r, _t = _run_mode(
            db2, {"fs_asset": "ALL", "fs_days": 30, "fs_mode": "REAL",
                  "fs_pct": 80}, "00:00", "01:59")
        kept_r = _new_pipeline_otc(db2, real_assets, dates,
                                   "00:00", "01:59")
        assert {(a, h) for a, h, _d in sigs_r} == \
            {(s["asset"], s["hhmm"]) for s in kept_r}, "REAL"
        assert all(_per_hour(sigs_r)[h] <= 6 for h in _per_hour(sigs_r))
        assert _no_same_move_dup(sigs_r)
    finally:
        tmp2.cleanup()
    # Blackout + Whiteout
    for mode, sig_dir in (("BLACKOUT FS", "PUT"), ("WHITEOUT FS", "CALL")):
        db3, tmp3 = _tmp_db()
        try:
            from test_fix_61 import _seed_bw_fixture  # noqa: E402
            bw_assets = _seed_bw_fixture(db3, dates, sig_dir)
            sigs_b, _t = _run_mode(
                db3, {"fs_asset": "ALL", "fs_days": 30,
                      "fs_mode": mode, "fs_pct": 80}, "00:00", "01:59")
            kept_b = _new_pipeline_otc(
                db3, bw_assets, dates, "00:00", "01:59",
                is_bw=True,
                bw_mode={"BLACKOUT FS": "BLACKOUT",
                         "WHITEOUT FS": "WHITEOUT"}[mode])
            assert {(a, h) for a, h, _d in sigs_b} == \
                {(handlers.display_asset(s["asset"]), s["hhmm"])
                 for s in kept_b}, mode
            assert all(_per_hour(sigs_b)[h] <= 6
                       for h in _per_hour(sigs_b))
            assert _no_same_move_dup(sigs_b)
        finally:
            tmp3.cleanup()
    print("  (f) PASS")


def test_g_heaviest_timing():
    """(g) Heaviest case, same shape as Fix 65 (d): 90 assets
    x 30 days, 80%, 00:00-23:00 — NEW (Fix 66 handler) vs OLD
    (M1-only pre-Fix-61 flow, no top-up). Fix 66 adds NO new
    query (same LEAD query as Fix 65; the gates and ranking
    are Python-side), so NEW must stay within the same 3x
    sanity bound. The absolute 10-20s budget is REPORTED with
    a BLOCKER warning when exceeded — the local SQLite harness
    cannot prove it (Fix 61 precedent); it must be verified
    live on Render Postgres after deploy. The temp DB lives
    under tests/ and is removed afterwards."""
    from pathlib import Path
    import tempfile
    from bot.candles_db import CandleDB
    from synthetic_data import make_day, to_raw
    from bot.collector import rows_from_raw

    dates = _history_dates(30)
    tmp = tempfile.TemporaryDirectory(
        prefix="fix66-timing-",
        dir=str(Path(__file__).resolve().parent))
    try:
        db = CandleDB(database_url="",
                      sqlite_path=Path(tmp.name) / "candles.db").init()
        assets = [f"A{i:02d}_otc" for i in range(90)]
        db._execute("DROP INDEX IF EXISTS idx_candles_ts")
        print("  seeding 90 assets x 30 full days ...")
        t0 = time.time()
        for i, asset in enumerate(assets):
            for j, ds in enumerate(dates):
                day = make_day(asset, ds, seed=5000 + i * 31 + j)
                db.insert_candles(asset, rows_from_raw(to_raw(day)))
        print(f"  seeded in {time.time() - t0:.1f}s")
        t0 = time.time()
        db._execute(
            "CREATE INDEX IF NOT EXISTS idx_candles_ts ON candles (ts)")
        print(f"  ts index built in {time.time() - t0:.1f}s")
        user_data = {"fs_asset": "ALL", "fs_days": 30,
                     "fs_mode": "OTC FS", "fs_pct": 80}
        best_old = best_new = None
        for round_no in range(2):
            t0 = time.time()
            old = _old_flow_otc(db, assets, dates, "00:00", "23:00",
                                min_wr=0.80, min_per_hour=0, mtg1=False)
            dt_old = time.time() - t0
            t0 = time.time()
            new, _t = _run_mode(db, user_data, "00:00", "23:00")
            dt_new = time.time() - t0
            print(f"  round {round_no + 1}: OLD {dt_old:.2f}s "
                  f"({len(old)} sig), NEW {dt_new:.2f}s ({len(new)} sig)")
            best_old = dt_old if best_old is None else min(best_old, dt_old)
            best_new = dt_new if best_new is None else min(best_new, dt_new)
        print(f"  BEST: OLD {best_old:.2f}s, NEW {best_new:.2f}s "
              f"(ratio {best_new / best_old:.2f}x)")
        assert best_new <= 3.0 * best_old, (
            f"NEW {best_new:.2f}s is >3x OLD {best_old:.2f}s — "
            f"catastrophic slowdown, investigate before shipping")
        assert len(new) > 0, "NEW handler returned 0 signals"
        if best_new > 20.0:
            print(f"  BLOCKER: NEW {best_new:.2f}s exceeds the 10-20s "
                  f"budget on the local harness (OLD {best_old:.2f}s, "
                  f"ratio {best_new / best_old:.2f}x) — verify live "
                  f"on Render Postgres after deploy before calling "
                  f"the budget met; this is the Fix 65 timing item, "
                  f"NOT fixed by Fix 66 (no new query was added)")
        print("  (g) PASS (timing REPORTED with BLOCKER warning — "
              "see above, not silently passed)")
    finally:
        tmp.cleanup()


def main():
    tests = [
        ("(a) backtest beats M1 baseline", test_a_backtest_beats_baseline),
        ("(b) noise slot excluded", test_b_noise_slot_excluded),
        ("(c) two gates, unit level", test_c_two_gates_unit),
        ("(d) ranking M1-validation-first",
         test_d_ranking_m1_validation_first),
        ("(e) caps / distribution / gaps", test_e_caps_distribution_gaps),
        ("(f) all four modes", test_f_all_four_modes),
        ("(g) heaviest-case timing", test_g_heaviest_timing),
    ]
    failed = 0
    for name, fn in tests:
        print(f"Fix 66 {name} ...")
        try:
            fn()
        except AssertionError as exc:
            failed += 1
            print(f"  FAIL: {exc}")
    print(f"\nFix 66: {len(tests) - failed}/{len(tests)} passed")
    return 1 if failed else 0


if __name__ == "__main__":
    raise SystemExit(main())
