"""Fix 67 (the owner, 2026-12-03 00:40): MTG1-aware Backtest Lab
+ live FS loading %.

Part A — Backtest Lab is MTG1-aware now, like FS Fix 65/66: a
pasted signal that fails M1 is kept when it wins on MTG1 (the
NEXT minute's candle went the same direction). Win% = (M1 wins
+ MTG1 wins) / voting days (DOJI / NO DATA excluded, as before).
No MTG / Non-MTG button — every line is checked by the MTG
method. The T+1 candle comes from the DB with the same
get_candle call as T (one indexed lookup per voting day); 23:59's
T+1 is the next day's 00:00; a missing / DOJI T+1 recovers
nothing — the loss stands. The pattern and trend gates are
UNTOUCHED (only the win% gate moved to MTG1); the BW win% and
dominance use the MTG1-aware counts. No new SQL at all (the T+1
is a get_candle lookup), so the Fix 61/62 Postgres lesson does
not apply — there is no SQL text to audit here.

Part B — the FS loading % is LIVE now. Root cause (Fix 65):
the bar echoed the raw stage pct and there are only 5 stages
(10/40/70/90/100); in db mode the wall-clock cost is ONE SQL
query (get_minute_stats_split, 10-30 s) sitting between the 10%
and the 40% stage, so the number sat at 10% for the whole
generation, while the 40/70/90/100 stages fired within ~1 s of
each other — faster than Telegram's ~1 edit/sec — so those
edits were flood-swallowed (the except: pass hid it) and the
user only ever saw 10%. Fix: the shown % creeps toward the
next milestone at 1%/s while a stage runs (fs_display_pct),
and edits are throttled to at most one per second. Bar style
UNCHANGED (Fix 65's ▰/▱, not Backtest Lab's █/░).

Run: .venv-test/bin/python tests/test_fix_67.py
"""
import asyncio
import os
import re
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from test_fixes_13_21 import _tmp_db
from test_fixes_29_30 import _doji_day, _seed_otc_days, DATES
from synthetic_data import to_raw
from bot.collector import rows_from_raw
from bot.filters import (
    _today_str, _win_rate_and_pattern, filter_one_line, parse_line,
)
from bot.handlers import (
    _compute_futures_with_progress, fs_display_pct, fs_progress_bar,
    fs_progress_text,
)
from bot import handlers


def _seed_mtg1_lab(db, recover):
    """4 days, BTCUSD_otc, signal 09:02 CALL. T: CALL on days
    1-2, PUT on days 3-4 (M1 win% 2/4 = 50% < 70%). T-1
    (09:01): CALL days 1-2, PUT days 3-4 — Whiteout 4/4, t1
    tie 2/2 -> majority CALL, so the WHITEOUT pattern predicts
    CALL and the pattern gate passes. T+1 (09:03): CALL on all
    4 days when recover=True (days 3-4 recover -> MTG1 win%
    4/4 = 100%); PUT on days 3-4 when recover=False (no
    recovery -> 50%). Everything else DOJI."""
    for i, d in enumerate(DATES):
        forced = {
            "09:01": "CALL" if i < 2 else "PUT",
            "09:02": "CALL" if i < 2 else "PUT",
            "09:03": "CALL" if (recover or i < 2) else "PUT",
        }
        day = _doji_day("BTCUSD_otc", d, seed=71 + i, forced=forced)
        db.insert_candles("BTCUSD_otc", rows_from_raw(to_raw(day)))


def test_a_mtg1_recovery_kept():
    """(a) A pasted signal that FAILS M1 (2/4 = 50% < 70%) but
    PASSES on MTG1 (4/4 = 100%) is KEPT, with the MTG1-aware
    win% in the detail. The M1-only number is 50% by
    construction (2 CALL T-days out of 4) — the 70% keep is
    the proof MTG1, not M1, decided it."""
    db, tmp = _tmp_db()
    try:
        _seed_mtg1_lab(db, recover=True)
        today = _today_str()
        line = parse_line("BTCUSD-OTC,09:02 M1 CALL")
        ok, detail = filter_one_line(db, line, 4, 70, today, "OTC")
        assert ok, detail
        assert detail[1] == 1.0, detail
        # The raw win% helper agrees: 4/4 MTG1-aware.
        wr, votes, _pat = _win_rate_and_pattern(
            db, "BTCUSD_otc", "09:02", "CALL", 4, today)
        assert (wr, votes) == (1.0, 4), (wr, votes)
        print("  M1 2/4 = 50% < 70%, MTG1 4/4 = 100% -> kept")
        print("  (a) PASS")
    finally:
        tmp.cleanup()


def test_b_direct_winner_kept():
    """(b) A direct M1 winner is kept exactly as before (no
    regression): the shared OTC fixture — 09:02 CALL 4/4 kept
    at 70% with win% 1.0; 09:12 CALL 3/4 kept at 70% with
    win% 0.75 (its T+1 minutes are DOJI, so MTG1 adds
    nothing — the number is NOT inflated) and dropped at 90%
    with the same reason as before."""
    db, tmp = _tmp_db()
    try:
        _seed_otc_days(db)
        today = _today_str()
        line = parse_line("BTCUSD-OTC,09:02 M1 CALL")
        ok, detail = filter_one_line(db, line, 4, 70, today, "OTC")
        assert ok and detail[1] == 1.0, detail
        line = parse_line("BTCUSD-OTC,09:12 M1 CALL")
        ok, detail = filter_one_line(db, line, 4, 70, today, "OTC")
        assert ok and detail[1] == 0.75, detail
        ok, detail = filter_one_line(db, line, 4, 90, today, "OTC")
        assert not ok and detail[4] == "win 75% < 90%", detail
        print("  4/4 kept (1.0), 3/4 kept at 70% (0.75), "
              "dropped at 90% — as before")
        print("  (b) PASS")
    finally:
        tmp.cleanup()


def test_c_both_fail_dropped():
    """(c) A signal that fails BOTH M1 and MTG1 is DROPPED:
    same shape as (a) — M1 2/4 = 50% — but the T+1 candles
    on the loss days are PUT, so nothing recovers and the
    MTG1-aware win% stays 50% < 70%. The drop reason is the
    win% (the pattern gate passes, as in (a))."""
    db, tmp = _tmp_db()
    try:
        _seed_mtg1_lab(db, recover=False)
        today = _today_str()
        line = parse_line("BTCUSD-OTC,09:02 M1 CALL")
        ok, detail = filter_one_line(db, line, 4, 70, today, "OTC")
        assert not ok, detail
        assert detail[1] == 0.50, detail
        assert detail[4] == "win 50% < 70%", detail
        print("  M1 50%, MTG1 50% -> dropped (win 50% < 70%)")
        print("  (c) PASS")
    finally:
        tmp.cleanup()


def test_d_progress_live():
    """(d) The loading % RISES during generation — never static.
    Unit: fs_display_pct creeps 10 -> 39 inside the long stage
    (capped one below the next milestone, never backwards,
    100 stays 100). Live: a fake compute that sits at 10% for
    3 s (the SQL query) then races 40/70/90/100 must produce
    edits whose % values rise through the long stage (at least
    two distinct values below 40%), never go backwards, and
    end at 100%."""
    # Unit: the creep itself.
    assert fs_display_pct(10, 0) == 10
    assert fs_display_pct(10, 5) == 15
    assert fs_display_pct(10, 29) == 39
    assert fs_display_pct(10, 300) == 39, "must cap below 40"
    assert fs_display_pct(40, 29) == 69
    assert fs_display_pct(70, 30) == 89
    assert fs_display_pct(90, 9) == 99
    assert fs_display_pct(90, 300) == 99
    assert fs_display_pct(100, 5) == 100
    assert fs_display_pct(0, 9) == 9
    print("  fs_display_pct: 10->15->39 (cap), 40->69, 70->89, "
          "90->99, 100->100")

    seen = []

    async def _fake_edit(text, parse_mode=None):
        m = re.search(r"(\d+)%", text)
        seen.append(int(m.group(1)) if m else -1)
        # The bar must stay the Fix 65 ▰/▱ style, never the
        # Backtest Lab █/░ style.
        assert "▰" in text and "█" not in text, text

    async def _fake_compute(context, start, end, progress=None):
        progress["pct"] = 10
        progress["stage"] = "Reading database…"
        await asyncio.sleep(3.0)  # the long SQL query
        progress["pct"] = 40
        progress["stage"] = "Candles loaded"
        await asyncio.sleep(0.05)
        progress["pct"] = 70
        progress["stage"] = "Validation done"
        await asyncio.sleep(0.05)
        progress["pct"] = 90
        progress["stage"] = "Ranking done"
        await asyncio.sleep(0.05)
        progress["pct"] = 100
        progress["stage"] = "Sending…"
        return "RESULT"

    real = handlers._compute_futures_text
    handlers._compute_futures_text = _fake_compute
    try:
        text = asyncio.run(_compute_futures_with_progress(
            None, "00:00", "07:59", _fake_edit, "USDMXN-OTC", 30))
    finally:
        handlers._compute_futures_text = real
    assert text == "RESULT", text
    print(f"  edits seen: {seen}")
    assert len(seen) >= 3, f"only {len(seen)} progress edits: {seen}"
    assert seen == sorted(seen), f"% went backwards: {seen}"
    assert len(set(seen)) >= 3, f"% stayed static: {seen}"
    early = [p for p in seen if p < 40]
    assert len(set(early)) >= 2, (
        f"no live rise in the long 10% stage: {seen}")
    assert seen[-1] == 100, f"did not end at 100%: {seen}"
    print("  (d) PASS")


def _seed_2359(db, next_day_recovery):
    """23:59 edge: 11-20 + 11-21, signal 23:59 CALL. T: CALL
    on 11-20, PUT on 11-21 (M1 1/2 = 50%). T-1 (23:58): CALL
    on 11-20, PUT on 11-21 — Whiteout 2/2, t1 tie 1/1 ->
    majority CALL, so the pattern gate passes. T+1 is the
    NEXT day's 00:00: 11-21 00:00 CALL (already a win day,
    irrelevant) and 11-22 00:00 CALL when next_day_recovery
    is True (11-21's loss recovers -> 2/2 = 100%), DOJI when
    False (loss stands -> 1/2 = 50%)."""
    for i, d in enumerate(["2026-11-20", "2026-11-21"]):
        forced = {
            "23:58": "CALL" if i == 0 else "PUT",
            "23:59": "CALL" if i == 0 else "PUT",
            "00:00": "CALL",
        }
        day = _doji_day("BTCUSD_otc", d, seed=81 + i, forced=forced)
        db.insert_candles("BTCUSD_otc", rows_from_raw(to_raw(day)))
    forced22 = {"00:00": "CALL"} if next_day_recovery else {}
    day22 = _doji_day("BTCUSD_otc", "2026-11-22", seed=83,
                      forced=forced22)
    db.insert_candles("BTCUSD_otc", rows_from_raw(to_raw(day22)))


def test_e_2359_edge():
    """(e) 23:59's T+1 is the next day's 00:00: with the next
    day present the loss recovers (2/2 = 100% -> kept); with
    it missing/DOJI the loss stands (1/2 = 50% < 70% ->
    dropped). No invented data."""
    for recovery, want_ok, want_wr in (
            (True, True, 1.0), (False, False, 0.50)):
        db, tmp = _tmp_db()
        try:
            _seed_2359(db, recovery)
            line = parse_line("BTCUSD-OTC,23:59 M1 CALL")
            ok, detail = filter_one_line(db, line, 3, 70,
                                         "2026-11-23", "OTC")
            assert ok == want_ok, (recovery, detail)
            assert detail[1] == want_wr, (recovery, detail)
            print(f"  next-day 00:00 {'CALL' if recovery else 'DOJI'}: "
                  f"win% {want_wr:.0%}, kept={want_ok}")
        finally:
            tmp.cleanup()
    print("  (e) PASS")


def main():
    tests = [
        ("(a) MTG1 recovery kept", test_a_mtg1_recovery_kept),
        ("(b) direct winner kept", test_b_direct_winner_kept),
        ("(c) both fail dropped", test_c_both_fail_dropped),
        ("(d) progress % live", test_d_progress_live),
        ("(e) 23:59 edge", test_e_2359_edge),
    ]
    failed = 0
    for name, fn in tests:
        print(f"Fix 67 {name} ...")
        try:
            fn()
        except AssertionError as exc:
            failed += 1
            print(f"  FAIL: {exc}")
    print(f"\nFix 67: {len(tests) - failed}/{len(tests)} passed")
    return 1 if failed else 0


if __name__ == "__main__":
    raise SystemExit(main())
