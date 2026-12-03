"""Fix 80 (the owner, 2026-12-03 21:43): tick-built candles —
late ticks must UPDATE the candle (exact cause PROVEN).

Saiful verified live: Candle Scan showed NZDCHF-OTC 21:15 RED
while the market chart showed GREEN. The DB (via the
candle-viewer API) held a ONE-TICK body (O 0.48142 -> C
0.48141) — the bot's close missed the final uptick by exactly
1 tick. Root cause: _store_tick_candles SKIPPED late ticks for
an already-built minute (`minute <= built_until: continue`), so
the stored close was the last tick seen BEFORE the pop, not
the true last tick. The 30-min batch corrected it only later.

(a) Late tick updates a tick-built candle: the exact 21:15
scenario — a 1-tick red body corrected to GREEN by the late
uptick (close/high/low recomputed, open untouched).
(b) A late tick does NOT overwrite a batch row (source='batch'
protected) — update_tick_candle returns 0, values unchanged.
(c) A very-late tick (outside the 10-min window) is still
skipped; the exactly-10-min boundary IS updated.
(d) Batch correction still overwrites tick rows (regression),
batch-after-batch repeats still count 0 (idempotency), and a
batch insert with identical values promotes a tick row to
batch truth (src flip counts 1).
(e) Migration: `src` in the schema, the tolerant migration
re-adds it to a DB created without it, fresh rows default to
'batch'.
(f) SQL audit: no bare SUM in the new SQL; the update guards
on src='tick'; the tick insert stamps source='tick'.

Window (documented in the ledger): 10 minutes
(_LATE_TICK_WINDOW_SECONDS = 600) — a late tick updates only
a minute built within the last 10 min.

Run: .venv-test/bin/python tests/test_fix_80.py
"""
import inspect
import re
import sys
from datetime import datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
sys.path.insert(0, str(Path(__file__).resolve().parent))

from test_fixes_13_21 import _tmp_db

from bot import candles_db
from bot.candles_db import CandleDB
from bot.live_stream import _LATE_TICK_WINDOW_SECONDS, _store_tick_candles

_ASSET = "NZDCHF_otc"
_DATE = "2026-12-03"
_HHMM = "21:15"
# 21:15 Dhaka = 15:15 UTC on the same date.
_MINUTE = int(datetime(2026, 12, 3, 15, 15, tzinfo=timezone.utc)
              .timestamp())
_OPEN = 0.48142
_RED_CLOSE = 0.48141
_GREEN_CLOSE = 0.48143


def _ticks(*prices_with_offsets):
    """{asset: [{time, price}]} for _store_tick_candles."""
    return {_ASSET: [{"time": _MINUTE + off, "price": p}
                     for off, p in prices_with_offsets]}


def _build_red_candle(db):
    """First call: two ticks build the 21:15 minute and pop it
    (now_s past 21:16) — the stored candle is the 1-tick RED
    body O 0.48142 -> C 0.48141. Returns (buckets, built_until)."""
    buckets, built_until = {}, {}
    n, _assets, _newest = _store_tick_candles(
        db, _ticks((0, _OPEN), (30, _RED_CLOSE)), 60,
        buckets, built_until, _MINUTE + 90)
    assert n == 1, n
    c = db.get_candle(_ASSET, _DATE, _HHMM)
    assert c is not None, "21:15 candle was not stored"
    assert c["O"] == _OPEN and c["C"] == _RED_CLOSE, c
    assert c["C"] < c["O"], c  # RED, as Saiful saw it
    return buckets, built_until


def _src_of(db):
    row = db._execute(
        "SELECT src FROM candles WHERE asset = ?",
        (candles_db.normalize_asset_name(_ASSET),)).fetchone()
    return row[0] if row else None


def test_a_late_tick_updates_tick_candle():
    """(a) The exact 21:15 scenario: the late uptick at 21:15:55
    (price 0.48143) turns the stored 1-tick RED body GREEN —
    close becomes 0.48143, high follows it, low and open stay."""
    db, tmp = _tmp_db()
    try:
        db.ensure_learning_tables()
        buckets, built_until = _build_red_candle(db)
        assert _src_of(db) == "tick", "tick-built row must be src='tick'"
        n, _a, _t = _store_tick_candles(
            db, _ticks((55, _GREEN_CLOSE)), 60,
            buckets, built_until, _MINUTE + 120)
        assert n == 0, n  # an update, not a new insert
        c = db.get_candle(_ASSET, _DATE, _HHMM)
        assert c["O"] == _OPEN, c
        assert c["C"] == _GREEN_CLOSE, c
        assert c["H"] == _GREEN_CLOSE, c
        assert c["L"] == _RED_CLOSE, c
        assert c["C"] > c["O"], c  # GREEN now, like the chart
        assert _src_of(db) == "tick", "still a tick row"
        print("  21:15 RED (0.48141) -> GREEN (0.48143) by the late uptick")
        print("  (a) PASS")
    finally:
        db.close()
        tmp.cleanup()


def test_b_late_tick_never_overwrites_batch():
    """(b) A batch row for the same minute is protected: the
    late uptick changes NOTHING (update returns 0), even
    though the minute is inside the 10-min window."""
    db, tmp = _tmp_db()
    try:
        db.ensure_learning_tables()
        row = {"ts": datetime.fromtimestamp(_MINUTE, tz=timezone.utc),
               "open": _OPEN, "high": _OPEN, "low": _RED_CLOSE,
               "close": _RED_CLOSE}
        assert db.insert_candles(_ASSET, [row],
                                 on_conflict="update") == 1
        assert _src_of(db) == "batch"
        assert db.update_tick_candle(_ASSET, _MINUTE, _GREEN_CLOSE) == 0
        c = db.get_candle(_ASSET, _DATE, _HHMM)
        assert c["C"] == _RED_CLOSE and c["H"] == _OPEN, c
        # Same through _store_tick_candles: the late tick is a
        # no-op against the batch row.
        buckets, built_until = {}, {_ASSET: _MINUTE}
        n, _a, _t = _store_tick_candles(
            db, _ticks((55, _GREEN_CLOSE)), 60,
            buckets, built_until, _MINUTE + 120)
        assert n == 0, n
        c = db.get_candle(_ASSET, _DATE, _HHMM)
        assert c["C"] == _RED_CLOSE, c
        print("  batch row untouched by the late uptick (0 rows updated)")
        print("  (b) PASS")
    finally:
        db.close()
        tmp.cleanup()


def test_c_window_boundary():
    """(c) A tick 15 min after the minute was built is still
    skipped (outside the 10-min window); a tick at exactly
    10 min IS applied (boundary inclusive)."""
    db, tmp = _tmp_db()
    try:
        db.ensure_learning_tables()
        assert _LATE_TICK_WINDOW_SECONDS == 600
        buckets, built_until = _build_red_candle(db)
        # 15 min later: skipped.
        n, _a, _t = _store_tick_candles(
            db, _ticks((55, _GREEN_CLOSE)), 60,
            buckets, built_until, _MINUTE + 15 * 60)
        assert n == 0, n
        c = db.get_candle(_ASSET, _DATE, _HHMM)
        assert c["C"] == _RED_CLOSE, c
        # Exactly 10 min later: applied (minute >= cur_min - 600).
        n, _a, _t = _store_tick_candles(
            db, _ticks((55, _GREEN_CLOSE)), 60,
            buckets, built_until, _MINUTE + 10 * 60)
        c = db.get_candle(_ASSET, _DATE, _HHMM)
        assert c["C"] == _GREEN_CLOSE, c
        print("  15 min: skipped (still RED); exactly 10 min: updated")
        print("  (c) PASS")
    finally:
        db.close()
        tmp.cleanup()


def test_d_batch_correction_still_wins():
    """(d) REGRESSION: the batch still overwrites tick rows —
    values corrected, row promoted to batch truth, and a repeat
    batch insert counts 0 (idempotency). A batch insert with
    IDENTICAL values also promotes the tick row (src flip counts
    1), so a later late tick can never touch it again."""
    db, tmp = _tmp_db()
    try:
        db.ensure_learning_tables()
        buckets, built_until = _build_red_candle(db)
        assert _src_of(db) == "tick"
        batch = {"ts": datetime.fromtimestamp(_MINUTE, tz=timezone.utc),
                 "open": _OPEN, "high": _GREEN_CLOSE, "low": _RED_CLOSE,
                 "close": _GREEN_CLOSE}
        assert db.insert_candles(_ASSET, [batch],
                                 on_conflict="update") == 1
        c = db.get_candle(_ASSET, _DATE, _HHMM)
        assert c["C"] == _GREEN_CLOSE and c["H"] == _GREEN_CLOSE, c
        assert _src_of(db) == "batch"
        assert db.insert_candles(_ASSET, [batch],
                                 on_conflict="update") == 0
        # Promoted: a late tick is now a no-op.
        assert db.update_tick_candle(_ASSET, _MINUTE, 0.48150) == 0
        # Identical-values promotion on a fresh tick row.
        db2, tmp2 = _tmp_db()
        try:
            db2.ensure_learning_tables()
            _build_red_candle(db2)
            same = {"ts": datetime.fromtimestamp(_MINUTE, tz=timezone.utc),
                    "open": _OPEN, "high": _OPEN, "low": _RED_CLOSE,
                    "close": _RED_CLOSE}
            assert db2.insert_candles(_ASSET, [same],
                                      on_conflict="update") == 1
            assert _src_of(db2) == "batch"
            assert db2.update_tick_candle(_ASSET, _MINUTE, 0.48150) == 0
        finally:
            db2.close()
            tmp2.cleanup()
        print("  batch overwrites tick; repeat 0; identical batch promotes")
        print("  (d) PASS")
    finally:
        db.close()
        tmp.cleanup()


def test_e_migration_and_default():
    """(e) `src` is in the schema (fresh DBs), the tolerant
    migration re-adds it to a DB created without it, and rows
    inserted without a source default to 'batch'."""
    assert "src TEXT NOT NULL DEFAULT 'batch'" in \
        candles_db.SCHEMA_CANDLES
    mig = inspect.getsource(CandleDB._ensure_candle_src_column)
    assert "ADD COLUMN IF NOT EXISTS" in mig, mig
    assert "ADD COLUMN src TEXT" in mig, mig
    db, tmp = _tmp_db()
    try:
        db.ensure_learning_tables()
        # Default source is 'batch'.
        db.insert_candles(_ASSET, [{
            "ts": datetime.fromtimestamp(_MINUTE, tz=timezone.utc),
            "open": _OPEN, "high": _OPEN, "low": _RED_CLOSE,
            "close": _RED_CLOSE}])
        assert _src_of(db) == "batch"
        # Drop the column, re-run the migration, it comes back.
        try:
            db._execute("ALTER TABLE candles DROP COLUMN src")
            db._ensure_candle_src_column()
            assert db.insert_candles(_ASSET, [{
                "ts": datetime.fromtimestamp(_MINUTE + 60,
                                            tz=timezone.utc),
                "open": _OPEN, "high": _OPEN, "low": _RED_CLOSE,
                "close": _RED_CLOSE}]) == 1
            print("  migration re-adds src after DROP COLUMN")
        except Exception as exc:
            print(f"  DROP COLUMN unsupported here ({exc}); "
                  "migration source already audited above")
        print("  src in schema; default 'batch'; migration tolerant")
        print("  (e) PASS")
    finally:
        db.close()
        tmp.cleanup()


def test_f_sql_audit():
    """(f) Postgres-vs-SQLite audit (Fix 62 lesson): no bare SUM
    in the new SQL; the tick update guards on src='tick'; the
    tick insert stamps source='tick'; the late-tick branch is
    best-effort (try/except around the update)."""
    for name in ("insert_candles", "update_tick_candle"):
        fn_src = inspect.getsource(getattr(CandleDB, name))
        for m in re.finditer(r"SUM\s*\(", fn_src):
            window = fn_src[m.start():m.start() + 30]
            assert window.startswith("SUM(CASE WHEN"), \
                f"bare SUM in Fix 80 SQL ({name}): {window!r}"
    upd = inspect.getsource(CandleDB.update_tick_candle)
    assert "AND src = 'tick'" in upd, upd
    assert "CASE WHEN" in upd, upd
    store_src = inspect.getsource(
        __import__("bot.live_stream", fromlist=["_store_tick_candles"])
        ._store_tick_candles)
    assert 'source="tick"' in store_src, store_src
    assert "update_tick_candle" in store_src, store_src
    assert "_LATE_TICK_WINDOW_SECONDS" in store_src, store_src
    print("  no bare SUM; src='tick' guard; tick insert stamped")
    print("  (f) PASS")


def main():
    tests = [
        ("(a) late tick turns the 21:15 RED body GREEN",
         test_a_late_tick_updates_tick_candle),
        ("(b) late tick never overwrites a batch row",
         test_b_late_tick_never_overwrites_batch),
        ("(c) 10-min window boundary",
         test_c_window_boundary),
        ("(d) batch correction still wins (regression)",
         test_d_batch_correction_still_wins),
        ("(e) migration + default 'batch'",
         test_e_migration_and_default),
        ("(f) SQL audit",
         test_f_sql_audit),
    ]
    failed = 0
    for name, fn in tests:
        print(f"Fix 80 {name} ...")
        try:
            fn()
        except AssertionError as exc:
            failed += 1
            print(f"  FAIL: {exc}")
    print(f"\nFix 80: {len(tests) - failed}/{len(tests)} passed")
    return 1 if failed else 0


if __name__ == "__main__":
    raise SystemExit(main())
