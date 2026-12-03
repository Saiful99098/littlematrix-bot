"""Fix 79 (the owner, 2026-12-03 21:01): SHOW PAYOUT showed the
WRONG payout — the payout live at CHECK time, not at the loss's
own time. A morning 00:18 signal showed the 9 PM payout (83%).

(a) Snapshot lookup: the payout nearest (before AND after) to
the loss's own HH:MM on that date, within a +/-30 min window
(the window is documented in the ledger: captures run every
~2 min, so a live signal is normally ~2 min from a snapshot;
the window only tolerates capture gaps).
(b) Snapshot outside the window -> missing (None), never a
far-away payout dragged in. The exactly-30-min boundary is
INSIDE the window; 31 min is outside.
(c) Missing snapshot -> None (the display prints '—').
(d) REGRESSION (the exact reported bug): a 00:18 loss checked
at 21:00 must NOT show the 21:00 payout of 83% — the Checker
store writes NULL now, and the click shows the 00:18
snapshot (75%).
(e) Auto Live payout recording UNCHANGED: payout at send time
IS the signal's own time, so it stays correct.
(f) Fix 77 alignment still green (the (d)/(e) tests of
test_fix_77 re-run here).
(g) 60-day snapshot cleanup: 61-day-old snapshots pruned, the
exactly-60-day boundary kept, recent kept; the worker's
_cleanup prunes them with the candles.
(h) SQL audit + wiring: payout_snapshots table + index in the
schema, no bare SUM in the new SQL, _capture_payouts writes
snapshots, _store_checker_results no longer calls
_live_payouts, the click branch uses _payout_map_for_losses.
(i) _capture_payouts end-to-end (stub session): one capture
writes the latest-value payouts row AND the timestamped
snapshot rows.

Run: .venv-test/bin/python tests/test_fix_79.py
"""
import asyncio
import inspect
import re
import sys
from datetime import timedelta
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
sys.path.insert(0, str(Path(__file__).resolve().parent))

from test_fixes_13_21 import _tmp_db
from test_fix_76 import _TODAY, _TODAY_STR, _YESTERDAY
from test_fix_77 import (
    test_d_missing_payout_shows_dash_aligned,
    test_e_alignment_mixed_names_mockup_lines,
)
from test_multiselect import FakeContext, FakeQuery, _drive

from bot import auto_live, candles_db, collector, handlers, learning_worker
from bot.candles_db import CandleDB

_WINDOW = 30  # +/- minutes, the documented Fix 79 window


def _seed_snapshots_79(db):
    """AAA snapshots on the check date: 10:00 -> 80, 10:04 ->
    84, 10:10 -> 88. (Gaps on purpose: nothing between 10:10
    and 21:00, so the window tests have something to miss.)"""
    db.store_payout_snapshots([
        ("AAA_otc", 80, f"{_YESTERDAY} 10:00:00"),
        ("AAA_otc", 84, f"{_YESTERDAY} 10:04:00"),
        ("AAA_otc", 88, f"{_YESTERDAY} 10:10:00"),
    ])


def test_a_lookup_nearest_before_and_after():
    """(a) Nearest snapshot wins, before AND after the signal
    time; an exact-timestamp snapshot wins outright."""
    db, tmp = _tmp_db()
    try:
        db.ensure_learning_tables()
        _seed_snapshots_79(db)
        # 10:03: 10:04 is 1 min away (after), 10:00 is 3 min
        # away (before) -> the AFTER snapshot wins (84).
        assert db.get_payout_at("AAA_otc", _YESTERDAY, "10:03") == 84
        # 10:01: 10:00 is 1 min away (before), 10:04 is 3 min
        # away (after) -> the BEFORE snapshot wins (80).
        assert db.get_payout_at("AAA_otc", _YESTERDAY, "10:01") == 80
        # Exact hit.
        assert db.get_payout_at("AAA_otc", _YESTERDAY, "10:04") == 84
        assert db.get_payout_at("AAA_otc", _YESTERDAY, "10:10") == 88
        # Asset names are normalized (DB spelling vs display).
        assert db.get_payout_at("AAA-OTC", _YESTERDAY, "10:03") == 84
        print("  nearest before (80) / after (84) / exact (84) all win")
        print("  (a) PASS")
    finally:
        db.close()
        tmp.cleanup()


def test_b_outside_window_is_missing():
    """(b) A snapshot farther than +/-30 min is NOT dragged in:
    10:40 is exactly 30 min from 10:10 (inside), 10:41 is 31
    min away (outside), 11:00 is 50 min away (outside)."""
    db, tmp = _tmp_db()
    try:
        db.ensure_learning_tables()
        _seed_snapshots_79(db)
        assert db.get_payout_at("AAA_otc", _YESTERDAY, "10:40") == 88, \
            "exactly 30 min must be inside the window"
        assert db.get_payout_at("AAA_otc", _YESTERDAY, "10:41") is None, \
            "31 min must be outside the window"
        assert db.get_payout_at("AAA_otc", _YESTERDAY, "11:00") is None
        assert db.get_payout_at("AAA_otc", _YESTERDAY, "09:29") is None, \
            "09:29 is 31 min before 10:00"
        assert db.get_payout_at("AAA_otc", _YESTERDAY, "09:30") == 80, \
            "09:30 is exactly 30 min before 10:00"
        print("  30 min in / 31 min out, both sides of the window")
        print("  (b) PASS")
    finally:
        db.close()
        tmp.cleanup()


def test_c_missing_snapshot_is_none():
    """(c) No snapshots at all, or none for this asset, or a
    bad time string -> None (the display prints '—')."""
    db, tmp = _tmp_db()
    try:
        db.ensure_learning_tables()
        assert db.get_payout_at("AAA_otc", _YESTERDAY, "10:00") is None
        _seed_snapshots_79(db)
        assert db.get_payout_at("ZZZ_otc", _YESTERDAY, "10:00") is None
        assert db.get_payout_at("AAA_otc", _YESTERDAY, "99:99") is None
        assert db.get_payout_at("AAA_otc", "not-a-date", "10:00") is None
        print("  empty table / unknown asset / bad time -> None")
        print("  (c) PASS")
    finally:
        db.close()
        tmp.cleanup()


def test_d_regression_morning_loss_no_9pm_payout():
    """(d) REGRESSION — the exact reported bug. A 00:18 loss
    checked at 21:00: the live payouts table says 83% at check
    time, the 00:18 snapshot says 75%. The store must write
    NULL (never the 83%), and the click must show 75% — the
    83% must appear NOWHERE in the payout message."""
    db, tmp = _tmp_db()
    try:
        db.ensure_learning_tables()
        # Check time is 21:00: the live table says 83%.
        db.set_payouts([("AAA_otc", 83, True, f"{_YESTERDAY} 21:00:00")])
        # Snapshots: 75% at the loss's own 00:18, 83% at 21:00.
        db.store_payout_snapshots([
            ("AAA_otc", 75, f"{_YESTERDAY} 00:18:00"),
            ("AAA_otc", 83, f"{_YESTERDAY} 21:00:00"),
        ])
        results = [{"asset": "AAA-OTC", "hhmm": "00:18",
                    "direction": "CALL", "result": "LOSS"}]
        handlers._store_checker_results(db, results, _YESTERDAY)
        payouts = db.get_stored_payouts(_YESTERDAY, "checker")
        assert payouts.get(("AAA_otc", "00:18", "CALL")) is None, payouts
        # The click: loss-time lookup, not the stored value.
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
        assert "75%" in text, text
        assert "83%" not in text, text  # the 9 PM payout is GONE
        assert "AAA-OTC,00:18 M1 CALL" in text, text
        # And the same loss with NO 00:18 snapshot shows '—',
        # not the 21:00 payout (an old signal, pre-snapshots).
        db2, tmp2 = _tmp_db()
        try:
            db2.ensure_learning_tables()
            db2.set_payouts(
                [("AAA_otc", 83, True, f"{_YESTERDAY} 21:00:00")])
            db2.store_payout_snapshots(
                [("AAA_otc", 83, f"{_YESTERDAY} 21:00:00")])
            got = handlers._payout_map_for_losses(
                db2, handlers._checker_payout_losses(results), _YESTERDAY)
            assert got.get(("AAA_otc", "00:18", "CALL")) is None, got
            text2 = handlers._format_payout_list(
                handlers._checker_payout_losses(results), got)
            assert "—" in text2 and "83%" not in text2, text2
        finally:
            db2.close()
            tmp2.cleanup()
        print("  00:18 loss shows 75%, never the 21:00 83%; no snapshot -> —")
        print("  (d) PASS")
    finally:
        db.close()
        tmp.cleanup()


def test_e_auto_live_payout_unchanged():
    """(e) Auto Live payout recording UNCHANGED: payout at send
    time IS the signal's own time. record_auto_live_sent still
    stores the payout, and _send_signal still passes the live
    payout through."""
    db, tmp = _tmp_db()
    try:
        db.ensure_learning_tables()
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
        src = inspect.getsource(auto_live._send_signal)
        assert "payout=payout" in src, src
        assert "get_payouts()" in src, src
        print("  Auto Live still stores the send-time payout (75)")
        print("  (e) PASS")
    finally:
        db.close()
        tmp.cleanup()


def test_f_fix77_alignment_still_green():
    """(f) Fix 77 alignment still green: the (d) missing-payout
    and (e) alignment tests of test_fix_77 re-run here."""
    test_d_missing_payout_shows_dash_aligned()
    test_e_alignment_mixed_names_mockup_lines()
    print("  (f) PASS")


def test_g_snapshot_cleanup_boundary():
    """(g) 60-day snapshot cleanup: a 61-day-old snapshot is
    pruned, the exactly-60-day boundary snapshot is KEPT, a
    recent one is KEPT. The worker's _cleanup prunes them with
    the candles (wiring checked by source)."""
    db, tmp = _tmp_db()
    try:
        db.ensure_learning_tables()
        cutoff = (_TODAY - timedelta(days=60)).isoformat()
        old = (_TODAY - timedelta(days=61)).isoformat()
        db.store_payout_snapshots([
            ("AAA_otc", 80, f"{old} 12:00:00"),
            ("AAA_otc", 84, f"{cutoff} 12:00:00"),
            ("AAA_otc", 88, f"{_TODAY_STR} 12:00:00"),
        ])
        deleted = db.prune_old_payout_snapshots(cutoff)
        assert deleted == 1, deleted
        assert db.get_payout_at("AAA_otc", old, "12:00") is None
        assert db.get_payout_at("AAA_otc", cutoff, "12:00") == 84
        assert db.get_payout_at("AAA_otc", _TODAY_STR, "12:00") == 88
        src = inspect.getsource(learning_worker._cleanup)
        assert "prune_old_payout_snapshots" in src, src
        print("  61-day pruned (1), 60-day boundary + recent kept")
        print("  (g) PASS")
    finally:
        db.close()
        tmp.cleanup()


def test_h_sql_audit_and_wiring():
    """(h) Postgres-vs-SQLite audit (Fix 62 lesson) + wiring:
    the payout_snapshots table + index are in the schema, the
    new SQL has no bare SUM, _capture_payouts writes snapshots,
    _store_checker_results no longer touches _live_payouts, and
    the click branch uses _payout_map_for_losses (not
    get_stored_payouts)."""
    src = candles_db.SCHEMA_PAYOUT_SNAPSHOTS
    assert "CREATE TABLE IF NOT EXISTS payout_snapshots" in src, src
    assert "idx_payout_snapshots_asset_time" in src, src
    assert "captured_at TEXT NOT NULL" in src, src
    for name in ("store_payout_snapshots", "get_payout_at",
                 "prune_old_payout_snapshots"):
        fn_src = inspect.getsource(getattr(CandleDB, name))
        for m in re.finditer(r"SUM\s*\(", fn_src):
            window = fn_src[m.start():m.start() + 30]
            assert window.startswith("SUM(CASE WHEN"), \
                f"bare SUM in Fix 79 SQL ({name}): {window!r}"
    cap_src = inspect.getsource(collector._capture_payouts)
    assert "store_payout_snapshots" in cap_src, cap_src
    store_src = inspect.getsource(handlers._store_checker_results)
    assert "_live_payouts" not in store_src, store_src
    # The click branch lives in the callback dispatcher; find it
    # by source text instead of by function name.
    handlers_src = inspect.getsource(handlers)
    assert "_payout_map_for_losses(_db(), losses, loss_date)" \
        in handlers_src, "click branch must use the snapshot map"
    assert "get_stored_payouts(loss_date" not in handlers_src, \
        "click branch must not read check-time payouts anymore"
    print("  schema + index present; no bare SUM; wiring correct")
    print("  (h) PASS")


class _StubSession:
    """Minimal Quotex session stub: get_payouts() only."""
    async def get_payouts(self):
        return {"AAA_otc": (91, True), "USDMXN_otc": (75, False)}


def test_i_capture_payouts_writes_snapshots():
    """(i) _capture_payouts end-to-end (stub session): one
    capture writes the latest-value payouts rows AND the
    timestamped snapshot rows for the same assets."""
    db, tmp = _tmp_db()
    try:
        db.ensure_learning_tables()
        asyncio.run(collector._capture_payouts(db, _StubSession()))
        live = {a: p for a, p, _o, _u in db.get_payouts()}
        assert live.get("AAA_otc") == 91.0, live
        assert live.get("USDMXN_otc") == 75.0, live
        rows = db._execute(
            "SELECT asset, payout FROM payout_snapshots").fetchall()
        got = {r[0]: r[1] for r in rows}
        assert got.get("AAA_otc") == 91, got
        assert got.get("USDMXN_otc") == 75, got
        assert len(rows) == 2, rows
        print("  one capture -> payouts rows + snapshot rows, same values")
        print("  (i) PASS")
    finally:
        db.close()
        tmp.cleanup()


def main():
    tests = [
        ("(a) lookup: nearest before / after / exact",
         test_a_lookup_nearest_before_and_after),
        ("(b) outside the +/-30 min window -> missing",
         test_b_outside_window_is_missing),
        ("(c) missing snapshot -> None",
         test_c_missing_snapshot_is_none),
        ("(d) REGRESSION: 00:18 loss, not the 21:00 payout",
         test_d_regression_morning_loss_no_9pm_payout),
        ("(e) Auto Live payout recording unchanged",
         test_e_auto_live_payout_unchanged),
        ("(f) Fix 77 alignment still green",
         test_f_fix77_alignment_still_green),
        ("(g) 60-day snapshot cleanup boundary",
         test_g_snapshot_cleanup_boundary),
        ("(h) SQL audit + wiring",
         test_h_sql_audit_and_wiring),
        ("(i) _capture_payouts writes snapshots",
         test_i_capture_payouts_writes_snapshots),
    ]
    failed = 0
    for name, fn in tests:
        print(f"Fix 79 {name} ...")
        try:
            fn()
        except AssertionError as exc:
            failed += 1
            print(f"  FAIL: {exc}")
    print(f"\nFix 79: {len(tests) - failed}/{len(tests)} passed")
    return 1 if failed else 0


if __name__ == "__main__":
    raise SystemExit(main())
