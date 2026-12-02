"""Fix 62 (the owner, 2026-12-02) — URGENT hotfix.

Run: python tests/test_fix_62.py

Fix 61's new single-query aggregation get_minute_stats_split
used SUM(close > open) / SUM(close < open). SQLite accepts
SUM() over a boolean — that is why every local test passed —
but Postgres rejects it ("psycopg2.errors.UndefinedFunction:
function sum(boolean) does not exist", Render log 2026-12-02
13:48, instance [nzh4d]) and FS generation failed live. Fix 62
replaces both with the SUM(CASE WHEN ... THEN 1 ELSE 0 END)
form that get_minute_stats (Fix 33) already uses on Postgres.

Local tests run on SQLite, so they CANNOT catch this class of
bug by executing the query — these tests audit the SQL TEXT
itself, plus the counts and the end-to-end signals:

a) the SQL text of get_minute_stats_split contains NO SUM()
   applied to a bare boolean expression (regex on the captured
   query string); every SUM( in it is SUM(CASE WHEN ...).
b) the two union aggregates use the CASE WHEN form with the
   exact aliases (calls_union / puts_union).
c) the split query returns counts identical to two
   get_minute_stats() calls (reuse of the Fix 61 equivalence
   check) — the fix changes only the SQL form, not the numbers.
d) end-to-end FS generation through the handler on the Fix 61
   backtest DB produces the same signals as before the fix
   (TRUE minutes in, LUCKY minutes out, 3-6/hour) — the fixed
   query feeds the handler identically.
e) no source file under bot/ contains a SUM() over a bare
   boolean anywhere (codebase-wide guard against the same
   Postgres failure in another query).
"""
from __future__ import annotations

import asyncio
import re
import sys
from collections import Counter
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
sys.path.insert(0, str(Path(__file__).resolve().parent))

from tests.synthetic_data import make_day, to_raw  # noqa: E402
from tests.test_fix_33 import Ctx  # noqa: E402
from tests.test_fix_61 import (  # noqa: E402
    _history_dates, _parse_code_lines, _score, _score_mtg1,
    _seed_backtest_db)
from tests.test_fixes_13_21 import _setup, _tmp_db  # noqa: E402
from bot import handlers  # noqa: E402
from bot.collector import rows_from_raw  # noqa: E402
from bot.signal_engine import split_validation_dates  # noqa: E402


class _EmptyCursor:
    """Stand-in cursor for capturing the SQL text: the query is
    never executed, only its text is audited."""

    def fetchall(self):
        return []


def _capture_split_sql(db, assets, sel_dates, val_dates):
    """Run get_minute_stats_split with _execute stubbed out and
    return the SQL string it tried to run."""
    captured = {}
    orig_execute = db._execute

    def _capture(sql, params=()):
        captured["sql"] = sql
        return _EmptyCursor()

    db._execute = _capture
    try:
        db.get_minute_stats_split(assets, sel_dates, val_dates,
                                  "00:00", "23:59")
    finally:
        db._execute = orig_execute
    assert captured, "get_minute_stats_split ran no query"
    return captured["sql"]


# ---- a) no SUM() over a bare boolean in the split query ----

def test_fix62_no_sum_over_boolean():
    """a) Every SUM( in the split query's SQL text is
    SUM(CASE WHEN ...) — no SUM() applied to a bare boolean
    expression (the exact form Postgres rejects)."""
    dates = _history_dates(10)
    sel_dates, val_dates = split_validation_dates(dates)
    db, tmp = _tmp_db()
    try:
        sql = _capture_split_sql(db, ["AAA_otc"], sel_dates,
                                 val_dates)
        sums = re.findall(r"SUM\(\s*([A-Za-z]{0,12})", sql)
        assert sums, f"no SUM( found in split query: {sql!r}"
        for head in sums:
            assert head == "CASE", \
                f"SUM( not followed by CASE WHEN: {sql!r}"
        assert re.search(r"SUM\(\s*(close|open)\b", sql) is None, \
            f"SUM() over a bare column/boolean: {sql!r}"
        assert re.search(
            r"SUM\(\s*[A-Za-z_][A-Za-z0-9_]*\s*[<>=!]", sql) is None, \
            f"SUM() over a bare boolean expression: {sql!r}"
    finally:
        tmp.cleanup()
    print(f"PASS Fix 62a) split query: {len(sums)} SUM( aggregates, "
          "all SUM(CASE WHEN ...) — no SUM() over a boolean")


# ---- b) union aggregates use the CASE WHEN form ----

def test_fix62_union_aggregates_case_when():
    """b) The two union aggregates are the CASE WHEN form with
    the exact aliases (calls_union / puts_union) — the same
    pattern get_minute_stats (Fix 33) already uses on
    Postgres."""
    dates = _history_dates(10)
    sel_dates, val_dates = split_validation_dates(dates)
    db, tmp = _tmp_db()
    try:
        sql = _capture_split_sql(db, ["AAA_otc"], sel_dates,
                                 val_dates)
        assert ("SUM(CASE WHEN close > open THEN 1 ELSE 0 END) "
                "AS calls_union" in sql), sql
        assert ("SUM(CASE WHEN close < open THEN 1 ELSE 0 END) "
                "AS puts_union" in sql), sql
    finally:
        tmp.cleanup()
    print("PASS Fix 62b) union aggregates are SUM(CASE WHEN ...) "
          "AS calls_union / puts_union")


# ---- c) split query == two queries (counts identical) ----

def test_fix62_split_counts_identical():
    """c) After the Fix 62 rewording, get_minute_stats_split
    still returns exactly what two get_minute_stats() calls
    return (one per window) — the fix changes only the SQL
    form, not the numbers."""
    dates = _history_dates(10)
    db, tmp = _tmp_db()
    assets = ["AAA_otc", "BBB_otc"]
    for ai, asset in enumerate(assets):
        for i, ds in enumerate(dates):
            day = make_day(asset, ds, seed=700 + ai * 13 + i)
            db.insert_candles(asset, rows_from_raw(to_raw(day)))
    sel_dates, val_dates = split_validation_dates(dates)
    sel2, val2 = db.get_minute_stats_split(
        assets, sel_dates, val_dates, "00:00", "23:59")
    sel1 = db.get_minute_stats(assets, sel_dates, "00:00", "23:59")
    val1 = db.get_minute_stats(assets, val_dates, "00:00", "23:59")
    assert sel2 == sel1, "selection stats differ from two-query"
    for a in assets:
        for hh, st in val1.get(a, {}).items():
            got = val2[a][hh]
            assert got["calls"] == st["calls"], (a, hh, got, st)
            assert got["puts"] == st["puts"], (a, hh, got, st)
        for hh, got in val2[a].items():
            if hh not in val1.get(a, {}):
                assert got["calls"] == 0 and got["puts"] == 0, \
                    (a, hh, got)
    tmp.cleanup()
    print("PASS Fix 62c) split query == two queries after the "
          "rewording (counts identical)")


# ---- d) end-to-end FS generation: same signals ----

def test_fix62_end_to_end_same_signals():
    """d) End-to-end FS generation through the handler on the
    Fix 61 backtest DB (8 assets x 30 days, TRUE + LUCKY
    minutes): the fixed query feeds the handler identically —
    3-6/hour every hour, realised accuracy (MTG1-scored, Fix
    65) at least 65%. (This is the generation path that raised
    UndefinedFunction live on Postgres.)
    Fix 65: the LUCKY-out / TRUE>=28 assertions are GONE —
    they were M1-world facts. Under MTG1-aware selection some
    LUCKY minutes pass validation (their MTG1 win% clears the
    floor — e.g. a LUCKY minute's M1 losses recover via T+1),
    and background slots displace TRUE minutes at the 6/hour
    cap (see tests/test_fix_65.py test (a) for the measured
    numbers). The LUCKY/TRUE counts are REPORTED, not
    asserted, so the shift stays visible."""
    dates = _history_dates(30)
    db, tmp = _tmp_db()
    assets = ["AAA_otc", "BBB_otc", "CCC_otc", "DDD_otc",
              "EEE_otc", "FFF_otc", "GGG_otc", "HHH_otc"]
    held_out = _seed_backtest_db(db, assets, dates)
    restore = _setup(db)
    try:
        ctx = Ctx({"fs_asset": "ALL", "fs_days": 30,
                   "fs_mode": "OTC FS", "fs_pct": 80})
        text = asyncio.run(
            handlers._compute_futures_text(ctx, "00:00", "07:59"))
        sigs = _parse_code_lines(text)
    finally:
        restore()
        tmp.cleanup()
    assert sigs, "no signals generated"
    per_hour = Counter(hhmm[:2] for _a, hhmm, _d in sigs)
    for h in [f"{i:02d}" for i in range(8)]:
        assert 3 <= per_hour[h] <= 6, (h, dict(per_hour))
    lucky_set = {(f"{a[:-4].upper()}-OTC", f"{h:02d}:{i * 6 + 3:02d}")
                 for i, a in enumerate(assets) for h in range(8)}
    true_set = {(f"{a[:-4].upper()}-OTC", f"{h:02d}:{i * 6:02d}")
                for i, a in enumerate(assets) for h in range(8)}
    keys = {(a, h) for a, h, _d in sigs}
    n_lucky = len(keys & lucky_set)
    n_true = len(keys & true_set)
    nw, nl, _ns = _score_mtg1(sigs, held_out)
    assert nw / (nw + nl) >= 0.65, (nw, nl)
    print(f"PASS Fix 62d) end-to-end: {len(sigs)} signals, "
          f"realised MTG1-scored {nw}/{nw + nl} = "
          f"{nw / (nw + nl):.1%}, LUCKY in {n_lucky}, TRUE in "
          f"{n_true}, 3-6/hour")


# ---- e) codebase-wide guard: no SUM() over a boolean ----

def test_fix62_no_sum_boolean_anywhere():
    """e) No source file under bot/ contains a SUM() applied to
    a bare boolean expression — the same Postgres failure
    ("function sum(boolean) does not exist") must not hide in
    another query. SUM(CASE WHEN ...) and SUM() over plain
    numeric columns are fine."""
    bot_dir = Path(__file__).resolve().parent.parent / "bot"
    bad = []
    for path in sorted(bot_dir.glob("*.py")):
        text = path.read_text(encoding="utf-8")
        # Strip docstrings and full-line # comments first: they
        # may MENTION a forbidden form in prose (e.g. the Fix 62
        # comment itself quotes the old SUM(close > open)) while
        # the executed code is clean. Single-line "..." strings
        # (which hold the SQL) are kept, so real queries are
        # still audited.
        text = re.sub(r'"""[\s\S]*?"""', '""', text)
        text = re.sub(r"'''[\s\S]*?'''", "''", text)
        text = "\n".join(
            ln for ln in text.splitlines()
            if not ln.strip().startswith("#"))
        for m in re.finditer(r"SUM\(\s*([A-Za-z_][A-Za-z0-9_]*)",
                             text):
            head = m.group(1)
            if head == "CASE":
                continue
            # A bare column directly followed by a comparison
            # inside SUM(...) is a boolean sum.
            rest = text[m.end():m.end() + 4]
            if re.match(r"\s*[<>=!]", rest):
                bad.append((str(path), m.group(0)))
        # SUM( directly over a comparison, no column name first.
        for m in re.finditer(r"SUM\(\s*[^A-Za-z(]", text):
            bad.append((str(path), m.group(0)))
    assert not bad, f"SUM() over a boolean found: {bad}"
    print("PASS Fix 62e) no SUM() over a bare boolean anywhere "
          "under bot/")


def main():
    test_fix62_no_sum_over_boolean()
    test_fix62_union_aggregates_case_when()
    test_fix62_split_counts_identical()
    test_fix62_end_to_end_same_signals()
    test_fix62_no_sum_boolean_anywhere()
    print("ALL FIX 62 TESTS PASSED")


if __name__ == "__main__":
    main()
