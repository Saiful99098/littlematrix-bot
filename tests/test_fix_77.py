"""Fix 77 (the owner, 2026-12-03 18:48/18:51): loss signals'
payout — STORE it + SHOW PAYOUT button (Checker).

(a) Store: when a signal is generated or checked, the asset's
payout % live at that moment is saved with the signal — a
`payout` column on fs_generated, auto_live_sent and
checker_backtest_checked (fresh DBs get it from the schema,
existing DBs via the tolerant migration in CandleDB.init() /
ensure_learning_tables()). NO backfill: past signals have no
payout stored and that data is unrecoverable.
Fix 79 CHANGED the Checker part: Checker rows now store NULL
— the payout live at CHECK time is the WRONG payout for a
morning signal (a 00:18 loss showed the 9 PM payout). The
display looks the loss-TIME payout up from timestamped
payout_snapshots instead (see test_fix_79.py). FS rows still
store the payout live at generation time and Auto Live rows
the payout live at send time — both ARE the signal's own
time, so both stay correct.
(b) Checker button: SHOW PAYOUT below SHOW LOSS CANDLE, in
ALL 4 modes (the keyboard is mode-agnostic), shown exactly
when SHOW LOSS CANDLE shows (the list has final losses).
(c) On click: ONLY the signals that LOST, title
"LOSS SIGNALS — PAYOUT", one line each — red premium ❌ at
the start (OUTSIDE the <code>, tg-emoji does not render
inside <code>), `ASSET,HH:MM M1 DIR` left, payout % right.
No space after the comma (the bot's line format, NOT the
mockup generator's `USDMXN-OTC, 22:35`). BW lines print with
NO direction. Missing payout -> `—` in the same column,
NEVER a made-up number (the rule picked for this fix).
(d) ALIGNED (refinement 18:51): monospace + space-padding —
the payout token is right-aligned in a 4-char field and the
signal prefix is padded to the LONGEST prefix in that list +
2 spaces, so every % sits at ONE shared character index and
no line wraps (lines are ~31 chars max).
IMPORTANT — do NOT confuse with Fix 75: this monospace is
ONLY for the SHOW PAYOUT list (signal-list style). Fix 75
still removes ALL monospace from My Status.
(e) Scope guard: Checker result text, accuracy math, MTG1
line, SHOW LOSS CANDLE behaviour and all 4 modes' flows stay
EXACTLY as before. Storing is a side-effect only
(best-effort, never blocks the user on a DB error).

Run: .venv-test/bin/python tests/test_fix_77.py
"""
import inspect
import re
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
sys.path.insert(0, str(Path(__file__).resolve().parent))

from test_fixes_13_21 import _tmp_db
from test_fix_76 import _checker_lookup, _checker_results, _YESTERDAY
from test_multiselect import FakeContext, FakeQuery, _drive

from bot import auto_live, candles_db, handlers
from bot.candles_db import CandleDB
from bot.checker import check_signals, format_check_results
from bot.premium_emoji import pe

_GEN_DATE = _YESTERDAY
_NOW = "2026-12-03 12:00:00"


def _seed_payouts(db):
    """Live payout snapshot (the collector's payouts table):
    AAA 91%, USDMXN 75%, USDPKR 82%, EURUSD 88%, GBPJPY 79%."""
    db.set_payouts([
        ("AAA_otc", 91, True, _NOW),
        ("USDMXN_otc", 75, True, _NOW),
        ("USDPKR_otc", 82, True, _NOW),
        ("EURUSD_otc", 88, True, _NOW),
        ("GBPJPY_otc", 79, True, _NOW),
    ])


def _seed_snapshots(db):
    """Fix 79: timestamped payout snapshots for the AAA losses
    the click tests use — 91% at 10:00 and 10:02 on the check
    date, i.e. the payout AT THE LOSSES' OWN TIME."""
    db.store_payout_snapshots([
        ("AAA_otc", 91, f"{_YESTERDAY} 10:00:00"),
        ("AAA_otc", 91, f"{_YESTERDAY} 10:02:00"),
    ])


def _pct_index(line):
    """Character index of '%' inside the <code>...</code>
    content of one payout line (the shared-column check)."""
    m = re.search(r"<code>(.*)</code>", line)
    assert m, f"no <code> in line: {line!r}"
    return m.group(1).index("%")


def test_a_payout_stored_at_generate_check_time():
    """(a) Payout stored at generate / send time: FS list rows
    carry the payout live at generation, Auto Live rows the
    payout live at send time (both ARE the signal's own time,
    so both stay correct). An asset with no payout snapshot
    stores NULL (never a made-up number). Old 5/6-tuple calls
    without a payout still work (back-compat with Fix 71).
    Fix 79: Checker rows now store NULL — the payout live at
    CHECK time is the wrong payout for a morning signal, so
    nothing is stored at check time; the display looks the
    loss-TIME payout up from payout_snapshots instead."""
    db, tmp = _tmp_db()
    try:
        db.ensure_learning_tables()
        _seed_payouts(db)
        # FS: USDMXN has a payout (75), SOLUSD has none.
        handlers._store_fs_generated_list(db, [
            {"asset": "USDMXN_otc", "hhmm": "22:35",
             "direction": "CALL"},
            {"asset": "SOLUSD_otc", "hhmm": "01:28",
             "direction": "PUT"},
        ], _GEN_DATE, 30, 80)
        rows = db._execute(
            "SELECT asset, minute, direction, payout FROM fs_generated"
        ).fetchall()
        got = {(r[0], r[1], r[2]): r[3] for r in rows}
        assert got.get(("USDMXN_otc", "22:35", "CALL")) == 75, got
        assert got.get(("SOLUSD_otc", "01:28", "PUT")) is None, got
        # Old-style 5-tuple call (no payout element) still stores.
        db.store_fs_generated(_GEN_DATE, [
            ("EURUSD_otc", "14:05", "CALL", 30, 80)])
        got = {(r[0], r[1], r[2]): r[3] for r in db._execute(
            "SELECT asset, minute, direction, payout FROM fs_generated"
        ).fetchall()}
        assert got.get(("EURUSD_otc", "14:05", "CALL")) is None, got
        # Checker: Fix 79 — rows store NULL now (no check-time
        # payout); a ZZZ line with no payout snapshot also NULL.
        _db, _tmp, results, _summary = _checker_results()
        try:
            handlers._store_checker_results(db, results, _YESTERDAY)
        finally:
            _db.close()
            _tmp.cleanup()
        handlers._store_checker_results(db, [
            {"asset": "ZZZ_otc", "hhmm": "10:00", "direction": "CALL",
             "result": "WIN", "actual": "CALL"}], _YESTERDAY)
        payouts = db.get_stored_payouts(_YESTERDAY, "checker")
        assert payouts.get(("AAA_otc", "10:00", "CALL")) is None, payouts
        assert payouts.get(("AAA_otc", "10:00", "PUT")) is None, payouts
        assert payouts.get(("ZZZ_otc", "10:00", "CALL")) is None, payouts
        # Fix 78: the 10:02 CALL line is M1 LOSS + MTG1 DOJI, so
        # it counts as DOJI and is NOT stored at all (no key).
        assert ("AAA_otc", "10:02", "CALL") not in payouts, payouts
        assert len(payouts) == 3, payouts  # DOJI + NO DATA excluded
        # Auto Live: payout at send time; no-payout call -> NULL.
        db.record_auto_live_sent(_YESTERDAY, "USDMXN_otc", "22:35",
                                 "CALL", payout=75)
        db.record_auto_live_sent(_YESTERDAY, "SOLUSD_otc", "01:28",
                                 "PUT")
        rows = db._execute(
            "SELECT asset, minute, direction, payout FROM auto_live_sent"
        ).fetchall()
        got = {(r[0], r[1], r[2]): r[3] for r in rows}
        assert got.get(("USDMXN_otc", "22:35", "CALL")) == 75, got
        assert got.get(("SOLUSD_otc", "01:28", "PUT")) is None, got
        # Wiring: _send_signal passes the live payout through.
        src = inspect.getsource(auto_live._send_signal)
        assert "payout=payout" in src, src
        assert "get_payouts()" in src, src
        print("  FS 75 / Auto Live 75 stored; Checker NULL (Fix 79); "
              "no-payout -> NULL")
        print("  (a) PASS")
    finally:
        db.close()
        tmp.cleanup()


def test_b_show_payout_button_all_modes():
    """(b) SHOW PAYOUT sits BELOW SHOW LOSS CANDLE and appears
    exactly when it does (list has final losses); with no
    losses neither button shows. The keyboard builder is
    mode-agnostic (takes only has_losses — no mode parameter),
    so the button is in ALL 4 Checker modes (OTC, Real,
    Blackout, Whiteout) by construction."""
    sig = inspect.signature(handlers._checker_result_keyboard)
    assert list(sig.parameters) == ["has_losses"], sig
    kb = handlers._checker_result_keyboard(True)
    rows = [[(b.text, b.callback_data) for b in row]
            for row in kb.inline_keyboard]
    flat = [b for row in rows for b in row]
    assert ("SHOW LOSS CANDLE", "checker_loss_candles") in flat, rows
    assert ("SHOW PAYOUT", "checker_show_payout") in flat, rows
    loss_row = next(i for i, row in enumerate(rows)
                    if ("SHOW LOSS CANDLE", "checker_loss_candles") in row)
    pay_row = next(i for i, row in enumerate(rows)
                   if ("SHOW PAYOUT", "checker_show_payout") in row)
    assert pay_row == loss_row + 1, rows  # directly BELOW
    assert ("Back to Menu", "menu_main") in flat, rows
    # Money icon on the button: _btn puts the premium icon in
    # icon_custom_emoji_id (the text stays plain "SHOW PAYOUT"
    # — premium-only buttons carry no Unicode emoji in text).
    from bot.premium_emoji import BUTTON_ICONS
    pay_btn = next(b for row in kb.inline_keyboard for b in row
                   if b.callback_data == "checker_show_payout")
    assert getattr(pay_btn, "icon_custom_emoji_id", None) == \
        BUTTON_ICONS["money"], pay_btn
    kb_empty = handlers._checker_result_keyboard(False)
    flat_empty = [b.callback_data for row in kb_empty.inline_keyboard
                  for b in row]
    assert "checker_show_payout" not in flat_empty, flat_empty
    assert "checker_loss_candles" not in flat_empty, flat_empty
    print("  SHOW PAYOUT below SHOW LOSS CANDLE; absent with no losses")
    print("  (b) PASS")


def _losses_for_click_test():
    """Checker results with MTG1 OFF, so BOTH M1 losses are
    final: 10:00 PUT (T CALL) and 10:02 CALL (T PUT)."""
    lookup = _checker_lookup()
    results, _summary = check_signals(
        ["AAA-OTC,10:00 M1 CALL",   # WIN
         "AAA-OTC,10:00 M1 PUT",    # LOSS
         "AAA-OTC,10:02 M1 CALL"],  # LOSS
        lookup, _YESTERDAY, with_mtg1=False, mode="OTC")
    return results


def test_c_click_shows_only_losses_exact_format():
    """(c) Tapping SHOW PAYOUT sends ONLY the loss lines, in
    the exact format: title, red premium ❌ outside the code,
    `ASSET,HH:MM M1 DIR` (NO space after the comma), payout %
    right-aligned. The WIN line is absent; no other text."""
    db, tmp = _tmp_db()
    try:
        db.ensure_learning_tables()
        _seed_payouts(db)
        _seed_snapshots(db)  # Fix 79: the click reads snapshots now
        results = _losses_for_click_test()
        handlers._store_checker_results(db, results, _YESTERDAY)
        ctx = FakeContext()
        ctx.user_data["checker_payout_losses"] = \
            handlers._checker_payout_losses(results)
        ctx.user_data["checker_loss_date"] = _YESTERDAY
        real_get_db = candles_db.get_candle_db
        candles_db.get_candle_db = lambda: db
        try:
            _drive(ctx, FakeQuery("checker_show_payout"),
                   "checker_show_payout")
        finally:
            candles_db.get_candle_db = real_get_db
        assert len(ctx.bot.messages) == 1, ctx.bot.messages
        text = ctx.bot.messages[0][1]
        lines = text.split("\n")
        assert lines[0] == "<b>LOSS SIGNALS — PAYOUT</b>", lines
        assert len(lines) == 3, lines  # title + 2 losses only
        cross = pe("cross")
        # Prefixes: 20 and 21 chars -> width 23; token " 91%".
        assert lines[1] == (
            f"{cross} <code>{'AAA-OTC,10:00 M1 PUT'.ljust(23)} 91%</code>"
        ), lines[1]
        assert lines[2] == (
            f"{cross} <code>{'AAA-OTC,10:02 M1 CALL'.ljust(23)} 91%</code>"
        ), lines[2]
        assert "10:00 M1 CALL" not in text, text  # the WIN line absent
        assert "USDMXN" not in text and "GBPJPY" not in text, text
        assert ", " not in text, text  # no space after the comma
        print("  click -> title + 2 loss lines, exact format, WIN absent")
        print("  (c) PASS")
    finally:
        db.close()
        tmp.cleanup()


def test_d_missing_payout_shows_dash_aligned():
    """(d) MISSING-PAYOUT RULE: a loss with no payout recorded
    (pre-deploy signal, or an asset with no payout snapshot)
    shows `—` in the SAME column — right-aligned in the same
    4-char field, so the `—` sits exactly where % would sit —
    and NEVER a made-up number."""
    losses = [
        {"asset": "USDMXN-OTC", "hhmm": "22:35", "direction": "CALL",
         "expected": "CALL"},
        {"asset": "ZZZ-OTC", "hhmm": "10:00", "direction": "PUT",
         "expected": "PUT"},   # no payout recorded anywhere
    ]
    payouts = {("USDMXN_otc", "22:35", "CALL"): 75}
    text = handlers._format_payout_list(losses, payouts)
    lines = text.split("\n")
    assert len(lines) == 3, lines
    assert lines[1].endswith(" 75%</code>"), lines[1]
    assert lines[2].endswith("   —</code>"), lines[2]
    # The dash sits at the same character index as the % sign.
    m = re.search(r"<code>(.*)</code>", lines[2])
    assert m.group(1).index("—") == _pct_index(lines[1]), lines
    # No digit anywhere in the missing-payout line's token.
    token = m.group(1).split("M1 PUT")[-1]
    assert not re.search(r"\d", token), token
    assert "75%" in lines[1] and "75" not in lines[2], lines
    print("  missing payout -> '—' at the % column, no fake number")
    print("  (d) PASS")


def test_e_alignment_mixed_names_mockup_lines():
    """(e) ALIGNMENT (refinement 18:51 + mockup): the % is at
    the SAME character index in every line, including a mixed
    list with short and long asset names — and the mockup's
    four lines (USDMXN 75, USDPKR 82, EURUSD 88, GBPJPY 79)
    each stay on ONE line (no wrap: longest line 30 chars)."""
    losses = [
        {"asset": "USDMXN-OTC", "hhmm": "22:35", "direction": "CALL",
         "expected": "CALL"},
        {"asset": "USDPKR-OTC", "hhmm": "09:12", "direction": "PUT",
         "expected": "PUT"},
        {"asset": "EURUSD-OTC", "hhmm": "14:05", "direction": "CALL",
         "expected": "CALL"},
        {"asset": "GBPJPY-OTC", "hhmm": "18:47", "direction": "PUT",
         "expected": "PUT"},
        {"asset": "SOLUSD-OTC", "hhmm": "01:28", "direction": "PUT",
         "expected": "PUT"},  # short asset, same column
        {"asset": "BRLUSD-OTC", "hhmm": "18:21", "direction": None,
         "expected": "CALL"},  # BW line: NO direction printed
    ]
    payouts = {
        ("USDMXN_otc", "22:35", "CALL"): 75,
        ("USDPKR_otc", "09:12", "PUT"): 82,
        ("EURUSD_otc", "14:05", "CALL"): 88,
        ("GBPJPY_otc", "18:47", "PUT"): 79,
        ("SOLUSD_otc", "01:28", "PUT"): 95,
        ("BRLUSD_otc", "18:21", "CALL"): 80,
    }
    text = handlers._format_payout_list(losses, payouts)
    lines = text.split("\n")
    assert lines[0] == "<b>LOSS SIGNALS — PAYOUT</b>", lines
    assert len(lines) == 7, lines
    idxs = [_pct_index(ln) for ln in lines[1:]]
    assert len(set(idxs)) == 1, (idxs, lines)  # ONE shared column
    assert idxs[0] == 29, idxs  # longest prefix 24 + 2 + 3
    for ln in lines[1:]:
        m = re.search(r"<code>(.*)</code>", ln)
        assert "\n" not in m.group(1), ln
        assert len(m.group(1)) <= 31, ln  # never wraps
        assert ln.startswith(pe("cross") + " <code>"), ln
    # BW line: no CALL/PUT printed, payout still found via
    # the derived direction. Prefix 19 chars -> padded to the
    # shared width 26, then " 80%": 8 spaces after M1.
    assert lines[6].endswith(
        f"{'BRLUSD-OTC,18:21 M1':<26} 80%</code>"), lines[6]
    assert "CALL" not in lines[6] and "PUT" not in lines[6], lines[6]
    # Exact mockup lines, byte-checked.
    assert lines[1].endswith("USDMXN-OTC,22:35 M1 CALL   75%</code>"), lines[1]
    assert lines[3].endswith("EURUSD-OTC,14:05 M1 CALL   88%</code>"), lines[3]
    print("  % at index 29 on all 6 lines; longest line 30 chars; BW clean")
    print("  (e) PASS")


def test_f_bw_loss_uses_derived_direction():
    """(f) A directionless Blackout/Whiteout LOSS stores its
    derived direction (for the DB lookup) but PRINTS with no
    direction: WHITEOUT on T-1 PUT derives PUT, T 10:00 CALL
    -> LOSS. The payout is found through the derived key."""
    db, tmp = _tmp_db()
    try:
        db.ensure_learning_tables()
        _seed_payouts(db)
        _seed_snapshots(db)  # Fix 79: payout comes from snapshots now
        lookup = _checker_lookup()
        results, _summary = check_signals(
            ["AAA-OTC,10:00 M1"], lookup, _YESTERDAY,
            with_mtg1=False, mode="WHITEOUT")
        assert results[0]["result"] == "LOSS", results
        assert results[0]["direction"] is None, results
        assert results[0].get("_expected") == "PUT", results
        losses = handlers._checker_payout_losses(results)
        assert losses == [{"asset": "AAA-OTC", "hhmm": "10:00",
                           "direction": None, "expected": "PUT"}], losses
        handlers._store_checker_results(db, results, _YESTERDAY)
        # Fix 79: the stored payout is NULL now; the 91% comes
        # from the snapshot at the loss's own 10:00.
        payouts = db.get_stored_payouts(_YESTERDAY, "checker")
        assert payouts.get(("AAA_otc", "10:00", "PUT")) is None, payouts
        payouts = handlers._payout_map_for_losses(db, losses, _YESTERDAY)
        assert payouts.get(("AAA_otc", "10:00", "PUT")) == 91, payouts
        text = handlers._format_payout_list(losses, payouts)
        assert "AAA-OTC,10:00 M1   91%" in text, text
        assert "CALL" not in text and "PUT" not in text, text
        print("  BW loss: derived PUT for lookup, no direction printed")
        print("  (f) PASS")
    finally:
        db.close()
        tmp.cleanup()


def test_g_checker_output_unchanged_regression():
    """(g) REGRESSION: the payout store hooks change NOTHING
    about the existing Checker — results, summary, formatted
    text and _checker_losses are identical before and after
    storing, and the formatted payout list is a SEPARATE
    message (nothing about it leaks into the result text)."""
    import copy
    db, tmp, results, summary = _checker_results()
    try:
        _seed_payouts(db)
        before_results = copy.deepcopy(results)
        before_summary = dict(summary)
        before_losses = copy.deepcopy(handlers._checker_losses(results))
        text_before = format_check_results(
            results, summary, date_str=_YESTERDAY, mode="OTC")
        handlers._store_checker_results(db, results, _YESTERDAY)
        text_after = format_check_results(
            results, summary, date_str=_YESTERDAY, mode="OTC")
        assert results == before_results, "checker results mutated"
        assert summary == before_summary, "checker summary mutated"
        assert text_before == text_after, "formatted text changed"
        assert handlers._checker_losses(results) == before_losses, \
            "SHOW LOSS CANDLE list changed"
        assert "PAYOUT" not in text_after, text_after
        assert "75%" not in text_after and "91%" not in text_after, \
            text_after
        print("  checker text + losses identical; payout list separate")
        print("  (g) PASS")
    finally:
        db.close()
        tmp.cleanup()


def test_h_sql_audit_and_migration():
    """(h) Postgres-vs-SQLite audit (Fix 62 lesson) + the
    migration: `payout INTEGER` is in all three CREATE TABLEs,
    the tolerant migration uses ADD COLUMN IF NOT EXISTS
    (Postgres) with a SQLite try/except fallback, the new SQL
    has no bare SUM, and get_stored_payouts returns {} (not a
    crash) when the column is missing — the caller then shows
    `—`, never a fake number."""
    src = candles_db.SCHEMA_LEARNING
    for table in ("fs_generated", "auto_live_sent",
                  "checker_backtest_checked"):
        m = re.search(
            rf"CREATE TABLE IF NOT EXISTS {table} \((.*?)\);",
            src, re.S)
        assert m and "payout INTEGER" in m.group(1), (table, src)
    mig = inspect.getsource(CandleDB._ensure_payout_columns)
    assert "ADD COLUMN IF NOT EXISTS payout INTEGER" in mig, mig
    assert "ADD COLUMN payout INTEGER" in mig, mig
    for name in ("store_fs_generated", "record_auto_live_sent",
                 "store_checker_backtest_checked",
                 "get_stored_payouts"):
        fn_src = inspect.getsource(getattr(CandleDB, name))
        for m in re.finditer(r"SUM\s*\(", fn_src):
            window = fn_src[m.start():m.start() + 30]
            assert window.startswith("SUM(CASE WHEN"), \
                f"bare SUM in Fix 77 SQL ({name}): {window!r}"
    # Missing column -> {} instead of raising.
    db, tmp = _tmp_db()
    try:
        db.ensure_learning_tables()
        try:
            db._execute(
                "ALTER TABLE checker_backtest_checked "
                "DROP COLUMN payout")
            assert db.get_stored_payouts(_YESTERDAY, "checker") == {}, \
                "missing column must return {}"
            print("  missing payout column -> {} (caller shows —)")
        except Exception as exc:
            # Very old SQLite without DROP COLUMN: cover the
            # same path with a raising stand-in instead.
            class _NoCol:
                def _execute(self, *a, **k):
                    raise RuntimeError("no such column (test)")
            assert CandleDB.get_stored_payouts(_NoCol(), _YESTERDAY,
                                                "checker") == {}
            print(f"  DROP COLUMN unsupported here ({exc}); "
                  "fallback path returns {}")
        print("  payout INTEGER in 3 tables; migration tolerant; no bare SUM")
        print("  (h) PASS")
    finally:
        db.close()
        tmp.cleanup()


def main():
    tests = [
        ("(a) payout stored at generate/check/send time",
         test_a_payout_stored_at_generate_check_time),
        ("(b) SHOW PAYOUT button in all 4 modes",
         test_b_show_payout_button_all_modes),
        ("(c) click shows only losses, exact format",
         test_c_click_shows_only_losses_exact_format),
        ("(d) missing payout shows — aligned",
         test_d_missing_payout_shows_dash_aligned),
        ("(e) alignment, mixed names + mockup lines",
         test_e_alignment_mixed_names_mockup_lines),
        ("(f) BW loss: derived direction, none printed",
         test_f_bw_loss_uses_derived_direction),
        ("(g) checker output unchanged (regression)",
         test_g_checker_output_unchanged_regression),
        ("(h) SQL audit + migration",
         test_h_sql_audit_and_migration),
    ]
    failed = 0
    for name, fn in tests:
        print(f"Fix 77 {name} ...")
        try:
            fn()
        except AssertionError as exc:
            failed += 1
            print(f"  FAIL: {exc}")
    print(f"\nFix 77: {len(tests) - failed}/{len(tests)} passed")
    return 1 if failed else 0


if __name__ == "__main__":
    raise SystemExit(main())
