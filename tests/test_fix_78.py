"""Fix 78 (the owner, 2026-12-03 19:25): Checker MTG1-aware
counting — the summary, the loss list and the stored feedback
must all count the SAME final result.

- MTG mode (with_mtg1=True): M1 LOSS + MTG1 WIN -> WIN;
  M1 LOSS + MTG1 LOSS -> LOSS; M1 LOSS + MTG1 DOJI -> DOJI
  (excluded from accuracy, exactly like an M1 DOJI). M1 WIN
  stays WIN; M1 DOJI stays DOJI; NO DATA stays NO DATA.
- Non-MTG mode (with_mtg1=False): MTG1 is NOT consulted at
  all — the M1 result is final, exactly as before.
- Summary: win/loss/doji/no_data + accuracy % follow the NEW
  counting (accuracy = WIN / (WIN + LOSS)).
- SHOW LOSS CANDLE list matches the loss count EXACTLY in
  BOTH modes. ROOT CAUSE of the old 7-vs-6 bug (summary 7
  losses, list 6 candles): the summary counted MTG1-DOJI
  lines as LOSS while the list builder excluded them. Both now
  use the ONE final_checker_result function.
- Per-line display: the MTG1 recovery stays visible on the
  line (check sticker + dot, the existing style) — the line
  symbol already matched the counted result, so no display
  change was needed; the tests pin it.
- Fix 76 interaction: stored Checker feedback rows carry the
  FINAL result — an M1 LOSS + MTG1 DOJI line is NOT stored
  (learning must not learn it as a loss); a recovered line
  stores a win, a true loss stores a loss.

Run: .venv-test/bin/python tests/test_fix_78.py
"""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
sys.path.insert(0, str(Path(__file__).resolve().parent))

from test_fixes_13_21 import _tmp_db
from test_fix_76 import (_checker_lookup, _checker_results, _seed_day,
                         _seed_score, _YESTERDAY, _TODAY_STR, _NOW_ISO)
from tests.synthetic_data import force_candle, make_day, to_raw

from bot import handlers
from bot import learning_worker
from bot.checker import (build_lookup, check_signals, final_checker_result,
                         format_check_results)
from bot.premium_emoji import pe


def _list_a_lookup():
    """Lookup for the 7-vs-6 reconstruction: 7 PUT lines whose
    T candle is CALL (all M1 LOSS). T+1: 10:11 DOJI (the one
    MTG1-DOJI line), every other T+1 CALL (MTG1 LOSS for PUT)."""
    forced = {
        "10:10": "CALL", "10:11": "DOJI",
        "10:20": "CALL", "10:21": "CALL",
        "10:30": "CALL", "10:31": "CALL",
        "10:40": "CALL", "10:41": "CALL",
        "10:50": "CALL", "10:51": "CALL",
        "11:00": "CALL", "11:01": "CALL",
        "11:10": "CALL", "11:11": "CALL",
    }
    day = make_day("AAA_otc", _YESTERDAY, seed=7)
    for hhmm, direction in forced.items():
        force_candle(day, hhmm, direction)
    raw = [c for c in to_raw(day)
           if c["datetime"][11:16] in forced]
    return build_lookup(raw, "AAA_otc")


_LIST_A = ["AAA-OTC,10:10 M1 PUT", "AAA-OTC,10:20 M1 PUT",
           "AAA-OTC,10:30 M1 PUT", "AAA-OTC,10:40 M1 PUT",
           "AAA-OTC,10:50 M1 PUT", "AAA-OTC,11:00 M1 PUT",
           "AAA-OTC,11:10 M1 PUT"]


def test_a_mtg1_win_counts_as_win():
    """(a) MTG1 WIN -> WIN count: the M1 LOSS recovered by
    MTG1 counts as a win (final WIN), and the line shows the
    recovery (check sticker + dot)."""
    _db, _tmp, results, summary = _checker_results()
    try:
        rec = results[1]  # 10:00 PUT: M1 LOSS, T+1 PUT -> MTG1 WIN
        assert rec["result"] == "LOSS" and rec.get("mtg1") == "WIN", rec
        assert rec["final"] == "WIN", rec
        assert summary["win"] == 2 and summary["loss"] == 0, summary
        assert handlers._checker_losses(results) == [], results
        text = format_check_results(results, summary,
                                    date_str=_YESTERDAY, mode="OTC")
        line = [ln for ln in text.splitlines()
                if "AAA-OTC,10:00 M1 PUT" in ln][0]
        assert line.endswith(pe("check") + "."), line
        print("  MTG1 recovery: final WIN, counted as win, line shows ✅.")
        print("  (a) PASS")
    finally:
        _db.close()
        _tmp.cleanup()


def test_b_mtg1_loss_counts_as_loss():
    """(b) MTG1 LOSS -> LOSS count: an M1 loss whose MTG1
    minute also loses counts as a loss and IS in the loss
    list (line shows the cross)."""
    lookup = _list_a_lookup()
    results, summary = check_signals(
        _LIST_A, lookup, _YESTERDAY, with_mtg1=True, mode="OTC")
    true_loss = results[1]  # 10:20 PUT: M1 LOSS, T+1 CALL -> MTG1 LOSS
    assert true_loss["result"] == "LOSS", true_loss
    assert true_loss.get("mtg1") == "LOSS", true_loss
    assert true_loss["final"] == "LOSS", true_loss
    assert summary["loss"] == 6, summary
    losses = handlers._checker_losses(results)
    assert len(losses) == 6, losses
    assert {"asset": "AAA-OTC", "hhmm": "10:20",
            "direction": "PUT"} in losses, losses
    text = format_check_results(results, summary,
                                date_str=_YESTERDAY, mode="OTC")
    line = [ln for ln in text.splitlines()
            if "AAA-OTC,10:20 M1 PUT" in ln][0]
    assert line.endswith(pe("cross")), line
    print("  MTG1 loss: final LOSS, counted, in the list, line shows ❌")
    print("  (b) PASS")


def test_c_mtg1_doji_counts_as_doji():
    """(c) MTG1 DOJI -> DOJI count: an M1 loss whose MTG1
    minute is a DOJI counts as DOJI (excluded from accuracy,
    exactly like an M1 DOJI) — NOT a loss, NOT in the list.
    The line shows minus + dot."""
    lookup = _list_a_lookup()
    results, summary = check_signals(
        _LIST_A, lookup, _YESTERDAY, with_mtg1=True, mode="OTC")
    doji_line = results[0]  # 10:10 PUT: M1 LOSS, T+1 DOJI
    assert doji_line["result"] == "LOSS", doji_line
    assert doji_line.get("mtg1") == "DOJI", doji_line
    assert doji_line["final"] == "DOJI", doji_line
    assert summary["doji"] == 1 and summary["loss"] == 6, summary
    assert summary["win"] == 0 and summary["no_data"] == 0, summary
    assert summary["total"] == 7 and summary["win_pct"] == 0.0, summary
    losses = handlers._checker_losses(results)
    assert all(l["hhmm"] != "10:10" for l in losses), losses
    text = format_check_results(results, summary,
                                date_str=_YESTERDAY, mode="OTC")
    line = [ln for ln in text.splitlines()
            if "AAA-OTC,10:10 M1 PUT" in ln][0]
    assert line.endswith(pe("minus") + "."), line
    print("  MTG1 DOJI: final DOJI, not a loss, not in the list, ➖.")
    print("  (c) PASS")


def test_d_non_mtg_mode_unchanged():
    """(d) Non-MTG mode UNCHANGED: MTG1 is never consulted —
    the M1 result is final for every line, the summary is the
    M1 counts, and the loss list holds ALL M1 losses."""
    lookup = _list_a_lookup()
    results, summary = check_signals(
        _LIST_A, lookup, _YESTERDAY, with_mtg1=False, mode="OTC")
    assert all(r["final"] == r["result"] for r in results), results
    assert all("mtg1" not in r for r in results), results
    assert summary == {"total": 7, "win": 0, "loss": 7, "doji": 0,
                       "no_data": 0, "win_pct": 0.0}, summary
    losses = handlers._checker_losses(results)
    assert len(losses) == 7 == summary["loss"], losses
    assert {l["hhmm"] for l in losses} == {
        "10:10", "10:20", "10:30", "10:40", "10:50", "11:00", "11:10"
    }, losses
    print("  non-MTG: M1 final, 7 losses counted, 7 in the list")
    print("  (d) PASS")


def test_e_accuracy_on_new_counts():
    """(e) Accuracy = WIN / (WIN + LOSS) on the NEW counts:
    2 wins + 1 loss (+ 1 DOJI excluded) -> 66.7%."""
    lookup = _checker_lookup()
    results, summary = check_signals(
        ["AAA-OTC,10:00 M1 CALL",   # M1 WIN
         "AAA-OTC,10:00 M1 PUT",    # LOSS + MTG1 WIN -> WIN
         "AAA-OTC,10:01 M1 CALL",   # LOSS + MTG1 LOSS -> LOSS
         "AAA-OTC,10:02 M1 CALL"],  # LOSS + MTG1 DOJI -> DOJI
        lookup, _YESTERDAY, with_mtg1=True, mode="OTC")
    assert [r["final"] for r in results] == [
        "WIN", "WIN", "LOSS", "DOJI"], results
    assert summary == {"total": 4, "win": 2, "loss": 1, "doji": 1,
                       "no_data": 0, "win_pct": 66.7}, summary
    text = format_check_results(results, summary,
                                date_str=_YESTERDAY, mode="OTC")
    assert "Accuracy: 66.7%" in text, text
    assert f"Total: 4 | {pe('check')} 2 | {pe('cross')} 1 | " \
           f"{pe('minus')} 1 | ? 0" in text, text
    print("  2 win / 1 loss / 1 doji -> accuracy 66.7%")
    print("  (e) PASS")


def test_f_loss_list_matches_loss_count_7_vs_6():
    """(f) REGRESSION for the 7-vs-6 bug, with the exact
    scenario that produced it: 7 M1 losses, exactly 1 with an
    MTG1 DOJI. OLD counting gave summary loss 7 but a list of
    6; NEW counting gives summary loss 6 AND a list of 6.
    The same equality holds in both modes and for the mixed
    Fix 76 list (0 losses -> empty list)."""
    lookup = _list_a_lookup()
    results, summary = check_signals(
        _LIST_A, lookup, _YESTERDAY, with_mtg1=True, mode="OTC")
    # The OLD rules, computed inline for the record.
    old_loss = sum(1 for r in results
                   if r["result"] == "LOSS" and r.get("mtg1") != "WIN")
    old_list = [r for r in results
                if r["result"] == "LOSS"
                and r.get("mtg1") not in ("WIN", "DOJI")]
    assert (old_loss, len(old_list)) == (7, 6), (old_loss, old_list)
    # The NEW rules: equal by construction (one shared function).
    assert summary["loss"] == 6, summary
    assert len(handlers._checker_losses(results)) == 6, results
    assert len(handlers._checker_losses(results)) == summary["loss"]
    assert len(handlers._checker_payout_losses(results)) == \
        summary["loss"], "SHOW PAYOUT list must match too"
    # Non-MTG mode: 7 == 7.
    results_nm, summary_nm = check_signals(
        _LIST_A, lookup, _YESTERDAY, with_mtg1=False, mode="OTC")
    assert summary_nm["loss"] == 7, summary_nm
    assert len(handlers._checker_losses(results_nm)) == 7
    # Mixed Fix 76 list, MTG mode: 0 losses -> empty list.
    _db, _tmp, results_b, summary_b = _checker_results()
    try:
        assert summary_b["loss"] == 0, summary_b
        assert handlers._checker_losses(results_b) == [], results_b
        assert handlers._checker_payout_losses(results_b) == [], results_b
    finally:
        _db.close()
        _tmp.cleanup()
    print("  old (7, 6) -> new (6, 6); non-MTG (7, 7); mixed (0, 0)")
    print("  (f) PASS")


def test_g_per_line_recovery_visible():
    """(g) Per-line display: a recovered line shows check +
    dot, an MTG1-DOJI line minus + dot, a true loss the cross
    — the symbol already matched the counted result, so this
    pins the existing rendering against the new counting."""
    lookup = _checker_lookup()
    results, summary = check_signals(
        ["AAA-OTC,10:00 M1 CALL", "AAA-OTC,10:00 M1 PUT",
         "AAA-OTC,10:01 M1 CALL", "AAA-OTC,10:02 M1 CALL"],
        lookup, _YESTERDAY, with_mtg1=True, mode="OTC")
    text = format_check_results(results, summary,
                                date_str=_YESTERDAY, mode="OTC")
    win_line = [ln for ln in text.splitlines()
                if "AAA-OTC,10:00 M1 CALL" in ln][0]
    rec_line = [ln for ln in text.splitlines()
                if "AAA-OTC,10:00 M1 PUT" in ln][0]
    loss_line = [ln for ln in text.splitlines()
                 if "AAA-OTC,10:01 M1 CALL" in ln][0]
    doji_line = [ln for ln in text.splitlines()
                 if "AAA-OTC,10:02 M1 CALL" in ln][0]
    assert win_line.endswith(pe("check")), win_line
    assert rec_line.endswith(pe("check") + "."), rec_line
    assert loss_line.endswith(pe("cross")), loss_line
    assert doji_line.endswith(pe("minus") + "."), doji_line
    assert "Total: 4" in text and "Accuracy: 66.7%" in text, text
    print("  ✅ / ✅. / ❌ / ➖. — symbols match the counted results")
    print("  (g) PASS")


def test_h_fix76_interaction_final_result_stored():
    """(h) Fix 76 interaction: the stored rows carry the FINAL
    result. List A stores exactly its 6 true losses (0, 0) —
    the MTG1-DOJI line is absent. The worker then learns a
    loss for a true-loss slot (score drops, slot deleted below
    80%) and learns NOTHING for the DOJI slot (score untouched
    at 0.85)."""
    db, tmp = _tmp_db()
    try:
        db.ensure_learning_tables()
        _seed_score(db, "AAA_otc", "10:20", "PUT")
        _seed_score(db, "AAA_otc", "10:10", "PUT")
        lookup = _list_a_lookup()
        results, _summary = check_signals(
            _LIST_A, lookup, _YESTERDAY, with_mtg1=True, mode="OTC")
        handlers._store_checker_results(db, results, _YESTERDAY)
        rows = db.get_unverified_checker_backtest()
        assert len(rows) == 6, rows
        assert all(r[5] == 0 and r[6] == 0 for r in rows), rows
        assert all(r[1] == "AAA_otc" and r[4] == "checker"
                   for r in rows), rows
        assert {r[2] for r in rows} == {
            "10:20", "10:30", "10:40", "10:50", "11:00", "11:10"}, rows
        stats = learning_worker._verify_yesterday(
            db, _YESTERDAY, _NOW_ISO)
        assert stats["cb_checked"] == 6, stats
        assert stats["cb_wins"] == 0 and stats["cb_losses"] == 6, stats
        # True loss: 1 live loss -> 0.6*0 + 0.4*0.85 = 0.34 < 0.80
        # -> slot DELETED (candles untouched, scores only).
        assert db.get_scores_for_slot("AAA_otc", "10:20", "PUT") == {}, \
            db.get_scores_for_slot("AAA_otc", "10:20", "PUT")
        # MTG1-DOJI slot: never stored -> untouched at 0.85.
        got = db.get_scores_for_slot("AAA_otc", "10:10", "PUT")
        assert "30d_80p" in got, got
        score, _m1, _mt, _sd, lw, lv = got["30d_80p"]
        assert abs(score - 0.85) < 1e-9 and (lw, lv) == (0, 0), got
        assert stats["slots_deleted"] == 1, stats
        print("  6 true losses stored + learned; DOJI slot untouched 0.85")
        print("  (h) PASS")
    finally:
        db.close()
        tmp.cleanup()


def test_i_one_shared_function():
    """(i) Single source of truth: for every (results,
    summary) pair, the summary counts ARE the counts of the
    entries' "final" values, and BOTH loss lists have exactly
    summary["loss"] entries — in both modes, OTC and BW.
    Entries without "final" (older shape) fall back to
    recomputing from result + mtg1."""
    lookup = _list_a_lookup()
    cases = []
    for lines, mode, mtg in [
            (_LIST_A, "OTC", True), (_LIST_A, "OTC", False)]:
        cases.append(check_signals(lines, lookup, _YESTERDAY,
                                   with_mtg1=mtg, mode=mode))
    _db, _tmp, results_b, summary_b = _checker_results()
    try:
        cases.append((results_b, summary_b))
        # BW: WHITEOUT 10:00 recovers (final WIN), BLACKOUT
        # 10:02 is MTG1 DOJI (final DOJI).
        bw_lookup = _checker_lookup()
        cases.append(check_signals(
            ["AAA-OTC,10:00 M1"], bw_lookup, _YESTERDAY,
            with_mtg1=True, mode="WHITEOUT"))
        cases.append(check_signals(
            ["AAA-OTC,10:02 M1"], bw_lookup, _YESTERDAY,
            with_mtg1=True, mode="BLACKOUT"))
        for results, summary in cases:
            finals = [r["final"] for r in results]
            assert summary["win"] == finals.count("WIN"), summary
            assert summary["loss"] == finals.count("LOSS"), summary
            assert summary["doji"] == finals.count("DOJI"), summary
            assert summary["no_data"] == finals.count("NO DATA"), summary
            assert len(handlers._checker_losses(results)) == \
                summary["loss"], (results, summary)
            assert len(handlers._checker_payout_losses(results)) == \
                summary["loss"], (results, summary)
        # Fallback for entries without "final".
        assert handlers._final_result(
            {"result": "LOSS", "mtg1": "WIN"}) == "WIN"
        assert handlers._final_result(
            {"result": "LOSS", "mtg1": "DOJI"}) == "DOJI"
        assert handlers._final_result(
            {"result": "LOSS", "mtg1": "LOSS"}) == "LOSS"
        assert handlers._final_result({"result": "LOSS"}) == "LOSS"
        assert handlers._final_result({"result": "WIN"}) == "WIN"
        # The shared function itself, all nine cells.
        assert final_checker_result("LOSS", "WIN", True) == "WIN"
        assert final_checker_result("LOSS", "LOSS", True) == "LOSS"
        assert final_checker_result("LOSS", "DOJI", True) == "DOJI"
        assert final_checker_result("LOSS", "NO DATA", True) == "LOSS"
        assert final_checker_result("LOSS", None, True) == "LOSS"
        assert final_checker_result("WIN", None, True) == "WIN"
        assert final_checker_result("DOJI", None, True) == "DOJI"
        assert final_checker_result("NO DATA", None, True) == "NO DATA"
        assert final_checker_result("LOSS", "WIN", False) == "LOSS"
        print("  summary == final counts; both lists == loss; fallback OK")
        print("  (i) PASS")
    finally:
        _db.close()
        _tmp.cleanup()


def test_j_mtg1_no_data_loss_stands():
    """(j) MTG1 NO DATA leaves the M1 loss standing (LOSS):
    the T+1 minute has no candle at all, so there is nothing
    to recover with — the loss counts and IS in the list."""
    day = make_day("AAA_otc", _YESTERDAY, seed=7)
    force_candle(day, "10:05", "PUT")
    raw = [c for c in to_raw(day)
           if c["datetime"][11:16] == "10:05"]
    lookup = build_lookup(raw, "AAA_otc")
    results, summary = check_signals(
        ["AAA-OTC,10:05 M1 CALL"], lookup, _YESTERDAY,
        with_mtg1=True, mode="OTC")
    assert results[0]["result"] == "LOSS", results
    assert results[0].get("mtg1") == "NO DATA", results
    assert results[0]["final"] == "LOSS", results
    assert summary == {"total": 1, "win": 0, "loss": 1, "doji": 0,
                       "no_data": 0, "win_pct": 0.0}, summary
    assert len(handlers._checker_losses(results)) == 1, results
    print("  MTG1 NO DATA: loss stands, counted, in the list")
    print("  (j) PASS")


def test_k_bw_lines_use_final_too():
    """(k) Directionless Blackout/Whiteout lines flow through
    the SAME final result: a WHITEOUT loss recovered by MTG1
    is a counted WIN (not in the list); a BLACKOUT loss with
    an MTG1 DOJI is a counted DOJI (not in the list)."""
    lookup = _checker_lookup()
    rec_results, rec_summary = check_signals(
        ["AAA-OTC,10:00 M1"], lookup, _YESTERDAY,
        with_mtg1=True, mode="WHITEOUT")
    assert rec_results[0]["result"] == "LOSS", rec_results
    assert rec_results[0].get("_expected") == "PUT", rec_results
    assert rec_results[0].get("mtg1") == "WIN", rec_results
    assert rec_results[0]["final"] == "WIN", rec_results
    assert rec_summary["win"] == 1 and rec_summary["loss"] == 0, \
        rec_summary
    assert handlers._checker_losses(rec_results) == [], rec_results
    doji_results, doji_summary = check_signals(
        ["AAA-OTC,10:02 M1"], lookup, _YESTERDAY,
        with_mtg1=True, mode="BLACKOUT")
    assert doji_results[0]["result"] == "LOSS", doji_results
    assert doji_results[0].get("mtg1") == "DOJI", doji_results
    assert doji_results[0]["final"] == "DOJI", doji_results
    assert doji_summary["doji"] == 1 and doji_summary["loss"] == 0, \
        doji_summary
    assert handlers._checker_losses(doji_results) == [], doji_results
    print("  BW recovery -> WIN, BW MTG1-DOJI -> DOJI, lists empty")
    print("  (k) PASS")


def main():
    tests = [
        ("(a) MTG1 WIN -> WIN count", test_a_mtg1_win_counts_as_win),
        ("(b) MTG1 LOSS -> LOSS count", test_b_mtg1_loss_counts_as_loss),
        ("(c) MTG1 DOJI -> DOJI count", test_c_mtg1_doji_counts_as_doji),
        ("(d) non-MTG mode unchanged",
         test_d_non_mtg_mode_unchanged),
        ("(e) accuracy on new counts", test_e_accuracy_on_new_counts),
        ("(f) loss list == loss count (7-vs-6)",
         test_f_loss_list_matches_loss_count_7_vs_6),
        ("(g) per-line recovery visible",
         test_g_per_line_recovery_visible),
        ("(h) Fix 76 interaction: final stored",
         test_h_fix76_interaction_final_result_stored),
        ("(i) one shared function", test_i_one_shared_function),
        ("(j) MTG1 NO DATA: loss stands",
         test_j_mtg1_no_data_loss_stands),
        ("(k) BW lines use final too", test_k_bw_lines_use_final_too),
    ]
    failed = 0
    for name, fn in tests:
        print(f"Fix 78 {name} ...")
        try:
            fn()
        except AssertionError as exc:
            failed += 1
            print(f"  FAIL: {exc}")
    print(f"\nFix 78: {len(tests) - failed}/{len(tests)} passed")
    return 1 if failed else 0


if __name__ == "__main__":
    raise SystemExit(main())
