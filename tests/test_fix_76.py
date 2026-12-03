"""Fix 76 (the owner, 2026-12-03 18:31/18:32): Checker +
Backtest Lab feedback into learning.

Until Fix 76 the morning verifier only knew the FS lists
(fs_generated) and the sent Auto Live signals (auto_live_sent)
— Checker and Backtest Lab results were never stored, so they
could not feed learning. Now every signal either tool checks
is recorded in the NEW checker_backtest_checked table, and the
nightly worker folds those outcomes into the learned scores
with the SAME 60% live + 40% backtest weighting as the FS +
Auto Live feedback (no new weighting invented).

- Checker rows carry their outcome already (judged at check
  time): m1_win 1/0, mtg1_win 1 = MTG1 recovery / 0 = no
  recovery / None = MTG1 not asked (Non-MTG). DOJI / NO DATA
  lines are never stored (excluded like the Checker excludes
  them). Directionless Blackout/Whiteout lines store their
  derived direction (that date's T-1 candle).
- Fix 78: the stored outcome is the FINAL MTG1-aware result —
  an M1 LOSS + MTG1 DOJI line counts as DOJI and is NOT
  stored (learning must not learn it as a loss).
- Backtest Lab rows are PENDING future signals for today
  (both outcomes NULL); the worker verifies them against
  that date's candles on the next morning run, exactly like
  an fs_generated row. Rows for a day still in progress stay
  unverified and are retried tomorrow, never counted as losses.
- Storing is a side-effect only: the Checker / Backtest Lab
  flows, inputs, outputs, texts and buttons are UNCHANGED,
  and a DB error while storing never blocks the user (fails
  open, same as the usage-tracking pattern). Db mode only —
  production runs db mode; the live/sample path does not store,
  like fs_generated.
- Postgres-compatibility (Fix 62 lesson): the new SQL is
  Postgres-safe by construction (same INSERT ... ON CONFLICT
  DO NOTHING / INSERT OR IGNORE pattern as store_fs_generated)
  and the new SQL text is audited in test (g).

Run: .venv-test/bin/python tests/test_fix_76.py
"""
import inspect
import re
import sys
from datetime import datetime, timedelta
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
sys.path.insert(0, str(Path(__file__).resolve().parent))

from test_fixes_13_21 import _tmp_db
from tests.synthetic_data import force_candle, make_day, to_raw

from bot import handlers
from bot import learning_worker
from bot.candles_db import DHAKA
from bot.checker import build_lookup, check_signals, format_check_results
from bot.collector import rows_from_raw
from bot.filters import filter_signals_by_db, parse_line
from bot.premium_emoji import pe

_TODAY = datetime.now(DHAKA).date()
_YESTERDAY = (_TODAY - timedelta(days=1)).isoformat()
_TODAY_STR = _TODAY.isoformat()
_NOW_ISO = "2026-12-03 12:00:00"


def _seed_day(db, asset, date_str, forced, seed=7):
    """One full day of candles for `asset` on `date_str`,
    with {hhmm: direction} forced (CALL/PUT/DOJI)."""
    day = make_day(asset, date_str, seed=seed)
    for hhmm, direction in forced.items():
        force_candle(day, hhmm, direction)
    db.insert_candles(asset, rows_from_raw(to_raw(day)))


def _seed_rising_today(db, asset):
    """Today as one smooth rising day (close climbs every
    minute), so the EMA trend is UP — the Backtest Lab trend
    check then passes for CALL lines. The 09:59 candle is
    CALL, so a directionless Blackout line at 10:00 derives
    PUT and a Whiteout line derives CALL."""
    day = make_day(asset, _TODAY_STR, seed=11)
    for c in day:
        minute = int(c["hhmm"][:2]) * 60 + int(c["hhmm"][3:5])
        c["open"] = round(19.0 + minute * 0.001, 5)
        c["close"] = round(c["open"] + 0.0005, 5)
        c["high"] = round(c["close"] + 0.0002, 5)
        c["low"] = round(c["open"] - 0.0002, 5)
    db.insert_candles(asset, rows_from_raw(to_raw(day)))


def _checker_fixture_db():
    """Temp SQLite DB + one AAA_otc day (yesterday) with the
    minutes the checker test needs, and the learning tables.
    09:59 PUT (T-1 for the BW line), 10:00 CALL, 10:01 PUT
    (MTG1 recovery for a PUT at 10:00), 10:02 PUT, 10:03 DOJI.
    10:05 has no forced candle — but make_day fills every
    minute, so NO DATA is covered by the BBB-OTC line (an
    asset with no candles at all that day)."""
    db, tmp = _tmp_db()
    db.ensure_learning_tables()
    _seed_day(db, "AAA_otc", _YESTERDAY, {
        "09:59": "PUT", "10:00": "CALL", "10:01": "PUT",
        "10:02": "PUT", "10:03": "DOJI",
    })
    return db, tmp


def _checker_lookup():
    """The checker lookup for the canned day, built from ONLY
    the minutes the test needs (09:59–10:03). A full-day lookup
    would also answer 10:05 — the checker's _lookup_candle
    falls back to ANY asset's candle at that time when the
    asset's own is missing — so the NO DATA line needs a
    minute with no candle at all in the lookup."""
    day = make_day("AAA_otc", _YESTERDAY, seed=7)
    for hhmm, direction in {
            "09:59": "PUT", "10:00": "CALL", "10:01": "PUT",
            "10:02": "PUT", "10:03": "DOJI"}.items():
        force_candle(day, hhmm, direction)
    raw = [c for c in to_raw(day)
           if c["datetime"][11:16] in
           ("09:59", "10:00", "10:01", "10:02", "10:03")]
    return build_lookup(raw, "AAA_otc")


def _checker_results():
    """(results, summary) for the canned OTC list, MTG1 on,
    against the checker fixture's lookup."""
    db, tmp = _checker_fixture_db()
    try:
        lookup = _checker_lookup()
        lines = [
            "AAA-OTC,10:00 M1 CALL",   # T CALL -> M1 WIN
            "AAA-OTC,10:00 M1 PUT",    # T CALL -> LOSS; T+1 PUT -> MTG1 WIN
            "AAA-OTC,10:02 M1 CALL",   # T PUT -> LOSS; T+1 DOJI -> stands
            "AAA-OTC,10:03 M1 CALL",   # T DOJI -> DOJI (excluded)
            "BBB-OTC,10:05 M1 CALL",   # no candle -> NO DATA (excluded)
        ]
        results, summary = check_signals(
            lines, lookup, _YESTERDAY, with_mtg1=True, mode="OTC")
        return db, tmp, results, summary
    except Exception:
        db.close()
        tmp.cleanup()
        raise


def test_a_checker_stores_checked_signals():
    """(a) Checker stores its checked signals: M1 win, M1 loss,
    MTG1 recovery, MTG1 DOJI (loss stands); DOJI and NO DATA
    lines are NOT stored. A directionless Blackout line stores
    its derived direction. Storing twice does not duplicate.
    Fix 78: the M1 LOSS + MTG1 DOJI line counts as DOJI, so
    it is NOT stored (learning must not learn it as a loss);
    the summary counts it as a doji, not a loss."""
    db, tmp, results, summary = _checker_results()
    try:
        assert summary == {"total": 5, "win": 2, "loss": 0, "doji": 2,
                           "no_data": 1, "win_pct": 100.0}, summary
        assert [r["final"] for r in results] == [
            "WIN", "WIN", "DOJI", "DOJI", "NO DATA"], results
        handlers._store_checker_results(db, results, _YESTERDAY)
        # Blackout directionless line: T-1 09:59 PUT -> expected
        # CALL -> T 10:00 CALL -> WIN, stored direction CALL.
        lookup = _checker_lookup()
        bw_results, _bw_summary = check_signals(
            ["AAA-OTC,10:00 M1"], lookup, _YESTERDAY,
            with_mtg1=False, mode="BLACKOUT")
        assert bw_results[0]["result"] == "WIN", bw_results
        handlers._store_checker_results(db, bw_results, _YESTERDAY)
        rows = db.get_unverified_checker_backtest()
        got = {(a, m, d, s, mw, tw) for
               (_dt, a, m, d, s, mw, tw) in rows}
        assert ("AAA_otc", "10:00", "CALL", "checker", 1, None) in got, got
        assert ("AAA_otc", "10:00", "PUT", "checker", 0, 1) in got, got
        assert ("AAA_otc", "10:02", "CALL", "checker", 0, 0) not in got, \
            got  # Fix 78: MTG1 DOJI counts as DOJI — not stored
        assert len(rows) == 2, rows  # DOJI + NO DATA excluded
        assert all(r[0] == _YESTERDAY for r in rows), rows
        # Storing the same results again duplicates nothing.
        handlers._store_checker_results(db, results, _YESTERDAY)
        handlers._store_checker_results(db, bw_results, _YESTERDAY)
        assert len(db.get_unverified_checker_backtest()) == 2, \
            db.get_unverified_checker_backtest()
        print("  checker: WIN + MTG1 recovery stored; MTG1 DOJI not stored;")
        print("  DOJI/NO DATA excluded; BW line stored as CALL; no dupes")
        print("  (a) PASS")
    finally:
        db.close()
        tmp.cleanup()


def test_b_backtest_stores_checked_signals():
    """(b) Backtest Lab stores its checked signals as PENDING
    rows for today (both outcomes NULL, verified = 0): OTC
    lines with their direction, a directionless Blackout line
    with the direction derived from today's T-1 (rising day:
    T-1 CALL -> BLACKOUT derives PUT). A directionless line
    for an asset with no candles today is skipped."""
    db, tmp = _tmp_db()
    try:
        db.ensure_learning_tables()
        _seed_rising_today(db, "AAA_otc")
        lines = [parse_line("AAA-OTC,10:00 M1 CALL"),
                 parse_line("AAA-OTC,10:02 M1 PUT"),
                 parse_line("AAA-OTC,10:00 M1"),
                 parse_line("BBB-OTC,10:00 M1")]
        handlers._store_backtest_lines(db, lines, _TODAY_STR, "BLACKOUT")
        rows = db.get_unverified_checker_backtest()
        got = {(a, m, d, s, mw, tw) for
               (_dt, a, m, d, s, mw, tw) in rows}
        assert ("AAA_otc", "10:00", "CALL", "backtest", None, None) in got, got
        assert ("AAA_otc", "10:02", "PUT", "backtest", None, None) in got, got
        assert ("AAA_otc", "10:00", "PUT", "backtest", None, None) in got, got
        assert len(rows) == 3, rows  # BBB line skipped (no T-1 today)
        assert all(r[0] == _TODAY_STR and r[4] == "backtest"
                   for r in rows), rows
        print("  backtest: 3 pending rows for today; undeterminable line skipped")
        print("  (b) PASS")
    finally:
        db.close()
        tmp.cleanup()


def _seed_score(db, asset, minute, direction, setting="30d_80p",
                m1_wr=0.85, mtg1_wr=0.85, score=0.85):
    db.upsert_learned_scores([{
        "asset": asset, "minute": minute, "direction": direction,
        "setting": setting, "m1_wr": m1_wr, "mtg1_wr": mtg1_wr,
        "score": score, "sample_days": 30, "live_wins": 0,
        "live_votes": 0, "updated_at": _NOW_ISO}])


def test_c_worker_feedback_reads_new_table():
    """(c) The worker's feedback step picks up the new rows:
    checker wins + a backtest pending row verified against
    yesterday's candles fold into the scores with the SAME
    60% live + 40% backtest weighting (score 0.94 after one
    live win on an 0.85 backtest row). Fix 78: the M1 LOSS +
    MTG1 DOJI line is NOT stored by the hook, so it never
    reaches the worker — its slot keeps its 0.85 score
    untouched (no live loss, no deletion). Rows are marked
    verified; a pending row for a day still in progress
    (today) stays unverified for the next run."""
    db, tmp = _tmp_db()
    try:
        db.ensure_learning_tables()
        _seed_day(db, "AAA_otc", _YESTERDAY, {
            "09:59": "PUT", "10:00": "CALL", "10:01": "PUT",
            "10:02": "PUT", "10:03": "DOJI",
        })
        _seed_score(db, "AAA_otc", "10:00", "CALL")
        _seed_score(db, "AAA_otc", "10:00", "PUT")
        _seed_score(db, "AAA_otc", "10:02", "CALL")
        # Store through the hook (not directly): the MTG1-DOJI
        # line must be excluded by the hook itself (Fix 78).
        _cdb, _ctmp, results, _summary = _checker_results()
        try:
            handlers._store_checker_results(db, results, _YESTERDAY)
        finally:
            _cdb.close()
            _ctmp.cleanup()
        db.store_checker_backtest_checked(_YESTERDAY, [
            # Backtest pending: T 10:02 PUT -> M1 WIN for PUT.
            ("AAA_otc", "10:02", "PUT", "backtest", None, None),
        ])
        # Pending row for TODAY (day in progress): must stay
        # unverified for the next run.
        db.store_checker_backtest_checked(_TODAY_STR, [
            ("AAA_otc", "10:00", "CALL", "backtest", None, None)])
        stats = learning_worker._verify_yesterday(
            db, _YESTERDAY, _NOW_ISO)
        assert stats["cb_checked"] == 3, stats
        assert stats["cb_wins"] == 3, stats
        assert stats["cb_losses"] == 0, stats
        # 10:00 CALL: 1 live win -> 0.6*1.0 + 0.4*0.85 = 0.94.
        got = db.get_scores_for_slot("AAA_otc", "10:00", "CALL")
        assert "30d_80p" in got, got
        score, _m1, _mt, _sd, lw, lv = got["30d_80p"]
        assert (lw, lv) == (1, 1), got["30d_80p"]
        assert abs(score - 0.94) < 1e-9, got["30d_80p"]
        # 10:00 PUT: MTG1 recovery win -> same 0.94.
        got = db.get_scores_for_slot("AAA_otc", "10:00", "PUT")
        score, _m1, _mt, _sd, lw, lv = got["30d_80p"]
        assert (lw, lv) == (1, 1) and abs(score - 0.94) < 1e-9, got
        # 10:02 CALL: MTG1 DOJI counts as DOJI (Fix 78) — never
        # stored, so the slot is UNTOUCHED: still 0.85, no live
        # votes, NOT deleted.
        got = db.get_scores_for_slot("AAA_otc", "10:02", "CALL")
        assert "30d_80p" in got, got
        score, _m1, _mt, _sd, lw, lv = got["30d_80p"]
        assert abs(score - 0.85) < 1e-9 and (lw, lv) == (0, 0), got
        # 10:02 PUT had no stored score row: nothing to update,
        # no crash — but its row IS marked verified.
        assert stats["slots_updated"] == 2, stats
        assert stats["slots_deleted"] == 0, stats
        remaining = db.get_unverified_checker_backtest()
        assert len(remaining) == 1, remaining
        assert remaining[0][0] == _TODAY_STR, remaining
        print("  worker: 3 checked (3 win / 0 loss); scores 0.94 / 0.94;")
        print("  MTG1-DOJI slot untouched at 0.85; today-pending row left")
        print("  (c) PASS")
    finally:
        db.close()
        tmp.cleanup()


def test_d_empty_new_table_behaves_as_before():
    """(d) Empty new table: the worker behaves EXACTLY as
    before — cb_checked 0, no crash, no score change; the FS
    + Auto Live feedback still works (one FS win folds in)."""
    db, tmp = _tmp_db()
    try:
        db.ensure_learning_tables()
        _seed_day(db, "AAA_otc", _YESTERDAY, {
            "10:00": "CALL", "10:01": "PUT"})
        _seed_score(db, "AAA_otc", "10:00", "CALL")
        db.store_fs_generated(_YESTERDAY, [
            ("AAA_otc", "10:00", "CALL", 30, 80)])
        stats = learning_worker._verify_yesterday(
            db, _YESTERDAY, _NOW_ISO)
        assert stats["cb_checked"] == 0, stats
        assert stats["cb_wins"] == 0 and stats["cb_losses"] == 0, stats
        assert stats["fs_checked"] == 1 and stats["fs_wins"] == 1, stats
        got = db.get_scores_for_slot("AAA_otc", "10:00", "CALL")
        score, _m1, _mt, _sd, lw, lv = got["30d_80p"]
        assert (lw, lv) == (1, 1) and abs(score - 0.94) < 1e-9, got
        print("  empty new table: cb 0, FS feedback unchanged (score 0.94)")
        print("  (d) PASS")
    finally:
        db.close()
        tmp.cleanup()


def test_e_outputs_unchanged_regression():
    """(e) REGRESSION: the store hooks change NOTHING about the
    existing outputs — the Checker results, summary and
    formatted text are identical before and after storing,
    and the Backtest Lab filter keeps exactly the same lines.
    The store helpers take their input as read-only (the
    results list and the parsed lines are unmutated)."""
    db, tmp, results, summary = _checker_results()
    try:
        import copy
        before_results = copy.deepcopy(results)
        before_summary = dict(summary)
        text_before = format_check_results(
            results, summary, date_str=_YESTERDAY, mode="OTC")
        handlers._store_checker_results(db, results, _YESTERDAY)
        text_after = format_check_results(
            results, summary, date_str=_YESTERDAY, mode="OTC")
        assert results == before_results, "checker results mutated"
        assert summary == before_summary, "checker summary mutated"
        assert text_before == text_after, "formatted text changed"
        # Golden values for the canned list (Fix 78: the M1 LOSS
        # + MTG1 DOJI line counts as DOJI, so loss 0, doji 2,
        # accuracy 100.0%). The M1 results are unchanged — only
        # the COUNTED ("final") results moved.
        assert [r["result"] for r in results] == [
            "WIN", "LOSS", "LOSS", "DOJI", "NO DATA"], results
        assert [r["final"] for r in results] == [
            "WIN", "WIN", "DOJI", "DOJI", "NO DATA"], results
        assert results[1].get("mtg1") == "WIN", results[1]
        assert results[2].get("mtg1") == "DOJI", results[2]
        assert f"Total: 5 | {pe('check')} 2 | {pe('cross')} 0 | " \
               f"{pe('minus')} 2 | ? 1" in text_after, text_after
        assert "Accuracy: 100.0%" in text_after, text_after
        # Backtest Lab: 3 history days, 10:00 CALL wins 3/3,
        # 10:02 PUT wins 0/3; today's trend is UP. Kept = the
        # CALL line only — identical with or without storing.
        bdb, btmp = _tmp_db()
        try:
            bdb.ensure_learning_tables()
            for i, d in enumerate([
                    (_TODAY - timedelta(days=3)).isoformat(),
                    (_TODAY - timedelta(days=2)).isoformat(),
                    _YESTERDAY]):
                _seed_day(bdb, "BBB_otc", d, {
                    "09:59": "DOJI", "10:00": "CALL", "10:02": "CALL",
                }, seed=20 + i)
            _seed_rising_today(bdb, "BBB_otc")
            lines = [parse_line("BBB-OTC,10:00 M1 CALL"),
                     parse_line("BBB-OTC,10:02 M1 PUT")]
            lines_before = copy.deepcopy(lines)
            kept, stats = filter_signals_by_db(
                bdb, lines, 3, 70, _TODAY_STR, mode="OTC")
            assert [k["hhmm"] for k in kept] == ["10:00"], kept
            assert stats["kept"] == 1 and stats["total"] == 2, stats
            handlers._store_backtest_lines(
                bdb, lines, _TODAY_STR, "OTC")
            assert lines == lines_before, "backtest lines mutated"
            kept2, stats2 = filter_signals_by_db(
                bdb, lines, 3, 70, _TODAY_STR, mode="OTC")
            assert kept2 == kept and stats2 == stats, "filter changed"
            print("  checker text + results identical; backtest keeps 10:00 only")
            print("  (e) PASS")
        finally:
            bdb.close()
            btmp.cleanup()
    finally:
        db.close()
        tmp.cleanup()


def test_f_db_error_never_blocks():
    """(f) A DB error while storing NEVER blocks the user: the
    store helpers swallow the failure and return normally, so
    the check / filter reply still goes out."""
    db, tmp = _tmp_db()
    try:
        db.ensure_learning_tables()

        class _Broken:
            def store_checker_backtest_checked(self, *a, **k):
                raise RuntimeError("disk full (test)")

        broken = _Broken()
        # No raise from either helper, even with a raising DB.
        handlers._store_checker_results(broken, [
            {"asset": "AAA_otc", "hhmm": "10:00", "direction": "CALL",
             "result": "WIN", "actual": "CALL"}], _YESTERDAY)
        handlers._store_backtest_lines(broken, [
            {"asset": "AAA_otc", "hhmm": "10:00", "direction": "CALL"}],
            _TODAY_STR, "OTC")
        # And with a real DB whose table is missing (dropped —
        # init() creates it, so drop it first): the helper must
        # still not raise.
        db2, tmp2 = _tmp_db()
        try:
            db2._execute("DROP TABLE checker_backtest_checked")
            handlers._store_checker_results(db2, [
                {"asset": "AAA_otc", "hhmm": "10:00",
                 "direction": "CALL", "result": "WIN",
                 "actual": "CALL"}], _YESTERDAY)
        finally:
            db2.close()
            tmp2.cleanup()
        print("  raising DB + missing table: both helpers return normally")
        print("  (f) PASS")
    finally:
        db.close()
        tmp.cleanup()


def test_g_sql_audit_new_table():
    """(g) Postgres-vs-SQLite audit (Fix 62 lesson): the NEW
    Fix 76 SQL text has no bare SUM(boolean) — it has no SUM
    at all — and the new table + index are in the schema with
    the same INSERT ... ON CONFLICT / INSERT OR IGNORE
    two-backend pattern as store_fs_generated."""
    from bot import candles_db
    from bot.candles_db import CandleDB
    assert "checker_backtest_checked" in candles_db.SCHEMA_LEARNING
    assert "idx_cb_checked_unverified" in candles_db.SCHEMA_LEARNING
    assert ("PRIMARY KEY (check_date, asset, minute, direction, source)"
            in candles_db.SCHEMA_LEARNING)
    src = candles_db.SCHEMA_LEARNING
    for name in ("store_checker_backtest_checked",
                 "get_unverified_checker_backtest",
                 "mark_checker_backtest_verified",
                 "prune_old_generated"):
        src += inspect.getsource(getattr(CandleDB, name))
    for m in re.finditer(r"SUM\s*\(", src):
        window = src[m.start():m.start() + 30]
        assert window.startswith("SUM(CASE WHEN"), \
            f"bare SUM in Fix 76 SQL: {window!r}"
    assert "ON CONFLICT" in src and "INSERT OR IGNORE" in src, src
    worker_src = inspect.getsource(learning_worker)
    assert "get_unverified_checker_backtest" in worker_src, \
        "worker never reads the new table"
    assert "mark_checker_backtest_verified" in worker_src
    print("  new table + index in schema; no SUM; worker reads + marks it")
    print("  (g) PASS")


def main():
    tests = [
        ("(a) checker stores checked signals", test_a_checker_stores_checked_signals),
        ("(b) backtest stores checked signals", test_b_backtest_stores_checked_signals),
        ("(c) worker feedback reads new table", test_c_worker_feedback_reads_new_table),
        ("(d) empty new table = as before", test_d_empty_new_table_behaves_as_before),
        ("(e) outputs unchanged (regression)", test_e_outputs_unchanged_regression),
        ("(f) DB error never blocks", test_f_db_error_never_blocks),
        ("(g) SQL audit (no bare SUM)", test_g_sql_audit_new_table),
    ]
    failed = 0
    for name, fn in tests:
        print(f"Fix 76 {name} ...")
        try:
            fn()
        except AssertionError as exc:
            failed += 1
            print(f"  FAIL: {exc}")
    print(f"\nFix 76: {len(tests) - failed}/{len(tests)} passed")
    return 1 if failed else 0


if __name__ == "__main__":
    raise SystemExit(main())
