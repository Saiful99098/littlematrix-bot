"""Fix 34 + Fix 35 batch (the owner, 2026-11-30).

Run: python tests/test_fix_34.py

Fix 34 — Backtest Lab mode picker: tapping "Backtest Lab" now
asks WHICH signal type first (OTC, Blackout, Whiteout, Real
Market) before the paste prompt. OTC / Real Market lines carry
CALL/PUT (unchanged logic); Blackout / Whiteout lines carry NO
direction — the direction is derived from the T-1 candle
(Blackout = opposite T-1, Whiteout = same as T-1) and the win%
is how often T went that way over the selected days. A BW line
WITH a direction is still accepted (fixed-direction logic).
Fix 37: kept BW lines are shown exactly as pasted — no derived
direction, no mode marker ("BTCUSD-OTC,10:02 M1"); the derived
direction is used only inside the filter and is no longer
written back onto the line.

Fix 35 — the /start welcome no longer shows the DISCLAIMER
("No signal guarantees profit..."); the message ends at the
Contact Owner line. The DISCLAIMER constant is kept (so the
no-owner-name check in test_member_release.py still passes).

Covered here:
a) parse_line accepts lines with and without CALL/PUT.
b) OTC lines filter exactly as before (win% + pattern + trend).
c) A Blackout line without a direction is kept when T went
   opposite T-1 on enough days; the derived direction is used
   only inside the filter (Fix 37: not written back, and the
   formatted result shows the line exactly as pasted, no
   direction, no marker).
d) A Whiteout line without a direction is kept when T went the
   same as T-1 on enough days.
e) A Blackout line is dropped when Whiteout dominates (and a
   tie drops it too); a Whiteout line is kept in the same data.
f) A BW line WITH a direction is accepted (kept when it agrees,
   dropped when the pattern says the other way).
g) Handler: OTC mode rejects a direction-less list; the mode
   picker shows all 4 modes with per-mode prompts.
h) Handler end to end (Blackout): paste -> days -> % -> results
   show the line exactly as pasted (Fix 37: no derived
   direction, no marker, no "Backtest Lab Results" title) and
   the 1/1 summary.
i) Trend check for BW lines: today's T-1 gives the direction
   for the trend check; a missing/DOJI T-1 skips it.
j) Fix 35: the /start welcome has no DISCLAIMER line.
"""
from __future__ import annotations

import asyncio
import sys
from datetime import datetime, timedelta
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
sys.path.insert(0, str(Path(__file__).resolve().parent))

from tests.synthetic_data import to_raw  # noqa: E402
from tests.test_fixes_29_30 import (  # noqa: E402
    _doji_day, _seed_bw_days, _seed_otc_days, DATES)
from tests.test_limits_premium import (  # noqa: E402
    _setup_candles, _setup_users)
from tests.test_multiselect import (  # noqa: E402
    FakeContext, FakeQuery, FakeTextUpdate, _drive, _send_text,
    _setup, _tmp_db)

from bot import config, database, handlers  # noqa: E402
from bot.candles_db import DHAKA  # noqa: E402
from bot.collector import rows_from_raw  # noqa: E402
from bot.filters import (  # noqa: E402
    _today_str, filter_one_line, filter_signals_by_db,
    format_filter_result, parse_line)

DATES5 = ["2026-11-20", "2026-11-21", "2026-11-22",
          "2026-11-23", "2026-11-24"]


def _seed_mixed_bw_days(db, asset="BTCUSD_otc"):
    """5 days for the dominance tests. 12:02: Blackout wins 2/5
    (days 20-21), Whiteout wins 3/5 (days 22-24) — T-1 is CALL
    on all 5 days. 13:02: day 20 is DOJI (no vote), days 21-22
    Blackout, days 23-24 Whiteout — a 2-2 tie over the 4 votes."""
    for i, d in enumerate(DATES5):
        if i < 2:
            forced12 = {"12:01": "CALL", "12:02": "PUT"}
        else:
            forced12 = {"12:01": "CALL", "12:02": "CALL"}
        if i == 0:
            forced13 = {}
        elif i < 3:
            forced13 = {"13:01": "CALL", "13:02": "PUT"}
        else:
            forced13 = {"13:01": "CALL", "13:02": "CALL"}
        day = _doji_day(asset, d, seed=51 + i,
                        forced={**forced12, **forced13})
        db.insert_candles(asset, rows_from_raw(to_raw(day)))


def _load_today_bw(db, asset, drift, forced):
    """Today 09:00-10:30, steady price drift (drift > 0 rising,
    drift < 0 falling), with forced {hhmm: direction} minutes
    (CALL / PUT / DOJI) — the T-1 candle for a 10:02 signal is
    10:01. The drift fixes the EMA trend; the forced candle is
    a one-minute blip that cannot flip it."""
    today = handlers._today_date_str()
    d = datetime.strptime(today, "%Y-%m-%d").replace(tzinfo=DHAKA)
    rows = []
    price = 100.0
    for m in range(91):  # 09:00-10:30
        hhmm = f"{9 + m // 60:02d}:{m % 60:02d}"
        o, c = price, price + drift
        if hhmm in forced:
            if forced[hhmm] == "CALL":
                o, c = 100.0, 101.0
            elif forced[hhmm] == "PUT":
                o, c = 101.0, 100.0
            else:  # DOJI
                o, c = 100.0, 100.0
        rows.append({"ts": d + timedelta(hours=9, minutes=m),
                     "open": o, "high": max(o, c) + 0.01,
                     "low": min(o, c) - 0.01, "close": c})
        price += drift
    return db.insert_candles(asset, rows)


def _today():
    return _today_str()


# ---- a) parser ----

def test_parse_line_direction_optional():
    """a) A line WITH CALL/PUT parses as before; a line WITHOUT
    it parses with direction None; garbage still parses to None;
    a trailing extra word is rejected."""
    p = parse_line("BTCUSD-OTC,09:02 M1 CALL")
    assert p == {"asset": "BTCUSD-OTC", "hhmm": "09:02",
                 "direction": "CALL"}, p
    p = parse_line("BTCUSD-OTC,09:02 M1 PUT")
    assert p["direction"] == "PUT", p
    p = parse_line("BTCUSD-OTC,09:02 M1")
    assert p == {"asset": "BTCUSD-OTC", "hhmm": "09:02",
                 "direction": None}, p
    p = parse_line("USDARS-OTC,09:07 M1")
    assert p["direction"] is None, p
    p = parse_line("BTCUSD-OTC,9:02 M1")
    assert p["hhmm"] == "09:02" and p["direction"] is None, p
    assert parse_line("hello world") is None
    assert parse_line("BTCUSD-OTC,09:02 M1 CALL PUT") is None
    assert parse_line("BTCUSD-OTC,09:02 M1 — BLACKOUT") is None
    print("PASS a) parse_line: CALL/PUT lines as before, "
          "direction-less lines parse with direction None, "
          "garbage rejected")


# ---- b) OTC unchanged ----

def test_otc_line_filters_as_before():
    """b) OTC mode, fixed direction: 09:02 CALL (4/4) kept at
    70%; 09:12 CALL (3/4 = 75%) kept at 70% and dropped at 90%;
    REAL mode behaves identically on the same lines."""
    db, tmp = _tmp_db()
    _seed_otc_days(db)
    try:
        today = _today()
        line = parse_line("BTCUSD-OTC,09:02 M1 CALL")
        ok, detail = filter_one_line(db, line, 4, 70, today, "OTC")
        assert ok and detail[1] == 1.0, detail
        line = parse_line("BTCUSD-OTC,09:12 M1 CALL")
        ok, detail = filter_one_line(db, line, 4, 70, today, "OTC")
        assert ok and detail[1] == 0.75, detail
        ok, detail = filter_one_line(db, line, 4, 90, today, "OTC")
        assert not ok and detail[4] == "win 75% < 90%", detail
        # REAL mode: same logic, same verdicts.
        line = parse_line("BTCUSD-OTC,09:02 M1 CALL")
        ok, _d = filter_one_line(db, line, 4, 70, today, "REAL")
        assert ok, _d
        # filter_signals_by_db with a mode keeps both at 70%.
        lines = [parse_line("BTCUSD-OTC,09:02 M1 CALL"),
                 parse_line("BTCUSD-OTC,09:12 M1 CALL")]
        kept, stats = filter_signals_by_db(db, lines, 4, 70, today,
                                           "OTC")
        assert stats["kept"] == 2, stats
        assert len(kept) == 2, kept
    finally:
        tmp.cleanup()
    print("PASS b) OTC/REAL: 4/4 kept, 3/4 kept at 70% / dropped "
          "at 90%; filter_signals_by_db keeps both at 70%")


# ---- c) Blackout, no direction ----

def test_blackout_line_no_direction_kept():
    """c) Blackout, line without a direction: 10:02 went opposite
    T-1 on 4/4 days (T PUT, T-1 CALL) -> kept at 70%, win 100%,
    derived direction PUT (opposite the T-1 majority), and the
    formatted result shows the derived direction + marker."""
    db, tmp = _tmp_db()
    _seed_bw_days(db)
    try:
        today = _today()
        line = parse_line("BTCUSD-OTC,10:02 M1")
        assert line["direction"] is None, line
        ok, detail = filter_one_line(db, line, 4, 70, today,
                                     "BLACKOUT")
        assert ok, detail
        assert detail[1] == 1.0 and detail[2] == "BLACKOUT", detail
        # Fix 37: the derived direction is not written back.
        assert line["direction"] is None, line
        body = format_filter_result(
            [line], {"total": 1, "kept": 1, "dropped": 0, "no_data": 0,
                     "details": [detail]}, 4, 70, "BLACKOUT")
        assert "BTCUSD-OTC,10:02 M1\n" in body, body
        assert "PUT" not in body, body
        assert "— BLACKOUT" not in body, body
        assert "(Blackout, 4 days, win >= 70%)" in body, body
    finally:
        tmp.cleanup()
    print("PASS c) BLACKOUT no-direction line kept (4/4 opposite "
          "T-1); shown exactly as pasted, no direction, no marker")


# ---- d) Whiteout, no direction ----

def test_whiteout_line_no_direction_kept():
    """d) Whiteout, line without a direction: 11:02 went the same
    as T-1 on 4/4 days (T PUT, T-1 PUT) -> kept at 70%, win
    100%, derived direction PUT (same as the T-1 majority)."""
    db, tmp = _tmp_db()
    _seed_bw_days(db)
    try:
        today = _today()
        line = parse_line("BTCUSD-OTC,11:02 M1")
        ok, detail = filter_one_line(db, line, 4, 70, today,
                                     "WHITEOUT")
        assert ok, detail
        assert detail[1] == 1.0 and detail[2] == "WHITEOUT", detail
        assert line["direction"] is None, line  # Fix 37
        body = format_filter_result(
            [line], {"total": 1, "kept": 1, "dropped": 0, "no_data": 0,
                     "details": [detail]}, 4, 70, "WHITEOUT")
        assert "BTCUSD-OTC,11:02 M1\n" in body, body
        assert "PUT" not in body, body
        assert "— WHITEOUT" not in body, body
    finally:
        tmp.cleanup()
    print("PASS d) WHITEOUT no-direction line kept (4/4 same as "
          "T-1); shown exactly as pasted, no direction, no marker")


# ---- e) dominance ----

def test_blackout_dropped_when_whiteout_dominates():
    """e) Mixed 5 days at 12:02: Blackout 2/5, Whiteout 3/5.
    Blackout at pct 30 (win 40% passes) is dropped because
    WHITEOUT dominates; Whiteout at pct 30 is kept (win 60%).
    Blackout at pct 70 is dropped by win% (40% < 70%). At 13:02
    the 2-2 tie drops a Blackout line as 'no dominant pattern
    (tie)'."""
    db, tmp = _tmp_db()
    _seed_mixed_bw_days(db)
    try:
        today = _today()
        line = parse_line("BTCUSD-OTC,12:02 M1")
        ok, detail = filter_one_line(db, line, 5, 30, today,
                                     "BLACKOUT")
        assert not ok, detail
        assert detail[1] == 0.40, detail
        assert detail[4] == "WHITEOUT dominates, not BLACKOUT", detail
        line = parse_line("BTCUSD-OTC,12:02 M1")
        ok, detail = filter_one_line(db, line, 5, 30, today,
                                     "WHITEOUT")
        assert ok, detail
        assert detail[1] == 0.60, detail
        assert line["direction"] is None, line  # Fix 37
        line = parse_line("BTCUSD-OTC,12:02 M1")
        ok, detail = filter_one_line(db, line, 5, 70, today,
                                     "BLACKOUT")
        assert not ok and detail[4] == "win 40% < 70%", detail
        line = parse_line("BTCUSD-OTC,13:02 M1")
        ok, detail = filter_one_line(db, line, 5, 30, today,
                                     "BLACKOUT")
        assert not ok, detail
        assert detail[4] == "no dominant pattern (tie)", detail
    finally:
        tmp.cleanup()
    print("PASS e) dominance: Blackout dropped when Whiteout "
          "dominates (2-3), Whiteout kept (3/5), "
          "2-2 tie drops as 'no dominant pattern'")


# ---- f) BW line WITH a direction ----

def test_bw_line_with_direction_accepted():
    """f) A Blackout/Whiteout line that DOES carry a direction is
    accepted and checked with the fixed-direction logic — the
    mode does not override a given direction. 10:02 PUT (win
    100%, Blackout pattern) is kept in Blackout mode; 10:12 CALL
    (win 100%, Whiteout predicts CALL there) is kept in BOTH
    Blackout and Whiteout mode; 10:02 CALL (win 0%) is accepted
    as a line but dropped on win%."""
    db, tmp = _tmp_db()
    _seed_bw_days(db)
    try:
        today = _today()
        line = parse_line("BTCUSD-OTC,10:02 M1 PUT")
        ok, detail = filter_one_line(db, line, 4, 70, today,
                                     "BLACKOUT")
        assert ok, detail
        line = parse_line("BTCUSD-OTC,10:12 M1 CALL")
        ok, detail = filter_one_line(db, line, 4, 70, today,
                                     "BLACKOUT")
        assert ok, detail
        line = parse_line("BTCUSD-OTC,10:12 M1 CALL")
        ok, detail = filter_one_line(db, line, 4, 70, today,
                                     "WHITEOUT")
        assert ok, detail
        line = parse_line("BTCUSD-OTC,10:02 M1 CALL")
        ok, detail = filter_one_line(db, line, 4, 70, today,
                                     "BLACKOUT")
        assert not ok, detail
        assert detail[4] == "win 0% < 70%", detail
    finally:
        tmp.cleanup()
    print("PASS f) BW line WITH a direction: accepted, checked "
          "with the fixed-direction logic (kept when it agrees, "
          "dropped on win% when it doesn't)")


# ---- g) handler: mode picker + OTC rejection ----

def test_mode_picker_and_otc_rejects_no_direction():
    """g) menu_backtest shows the 4-mode picker (OTC / Blackout /
    Whiteout / Real Market + Back). Each mode's paste prompt
    matches: OTC/Real show the CALL example, Blackout/Whiteout
    show the no-direction example + the 'No CALL/PUT needed'
    hint. In OTC mode a direction-less list is rejected with
    'could not read any signal lines' and the flow stays; a
    proper list reaches the days picker."""
    db, tmp = _tmp_db()
    restore = _setup(db)
    try:
        ctx = FakeContext()
        q = FakeQuery("menu_backtest")
        _drive(ctx, q, "menu_backtest")
        assert "Which signal type" in q.texts[-1], q.texts[-1]
        rows = [[b.callback_data for b in row]
                for row in q.markups[-1].inline_keyboard]
        assert rows == [["backtest_mode_OTC", "backtest_mode_BLACKOUT"],
                        ["backtest_mode_WHITEOUT", "backtest_mode_REAL"],
                        ["menu_main"]], rows
        labels = [b.text for row in q.markups[-1].inline_keyboard
                  for b in row]
        assert labels == ["OTC", "Blackout", "Whiteout",
                          "Real Market", "Back"], labels
        _drive(ctx, q, "backtest_mode_BLACKOUT")
        assert ctx.user_data["backtest_mode"] == "BLACKOUT"
        assert ctx.user_data["flow"] == "backtest_list"
        assert "USDARS-OTC,09:07 M1" in q.texts[-1], q.texts[-1]
        assert "No CALL/PUT needed" in q.texts[-1], q.texts[-1]
        _drive(ctx, q, "backtest_mode_WHITEOUT")
        assert "USDARS-OTC,09:07 M1" in q.texts[-1], q.texts[-1]
        assert "No CALL/PUT needed" in q.texts[-1], q.texts[-1]
        _drive(ctx, q, "backtest_mode_REAL")
        assert "BTCUSD-OTC,09:02 M1 CALL" in q.texts[-1], q.texts[-1]
        # OTC mode: a direction-less list is rejected.
        _drive(ctx, q, "backtest_mode_OTC")
        upd = _send_text(ctx, "BTCUSD-OTC,09:02 M1\n"
                              "BTCUSD-OTC,09:12 M1")
        assert "could not read any signal lines" in \
            upd.message.texts[-1], upd.message.texts[-1]
        assert "BTCUSD-OTC,09:02 M1 CALL" in upd.message.texts[-1]
        assert ctx.user_data["flow"] == "backtest_list"
        upd = _send_text(ctx, "BTCUSD-OTC,09:02 M1 CALL")
        assert ctx.user_data["flow"] == "backtest_days", \
            ctx.user_data
        assert len(ctx.user_data["backtest_lines"]) == 1
    finally:
        restore()
    print("PASS g) mode picker (4 modes + Back) with per-mode "
          "prompts; OTC mode rejects a direction-less list, "
          "accepts a CALL list")


# ---- h) handler end to end, Blackout ----

def test_blackout_end_to_end_handler():
    """h) Full Blackout flow through the handler: mode picker ->
    Blackout -> paste 'BTCUSD-OTC,10:02 M1' -> 4 days -> 70% ->
    results show the line exactly as pasted (Fix 37: no derived
    direction, no marker, no "Backtest Lab Results" title) and
    the 1/1 summary."""
    db, tmp = _tmp_db()
    _seed_bw_days(db)
    restore = _setup_candles(db)
    restore_users = _setup_users()
    old_admins = config.ADMIN_USER_IDS
    try:
        config.ADMIN_USER_IDS = {12345}  # FakeUser 999 is NOT admin
        ctx = FakeContext()
        q = FakeQuery("menu_backtest")
        _drive(ctx, q, "menu_backtest")
        _drive(ctx, q, "backtest_mode_BLACKOUT")
        upd = _send_text(ctx, "BTCUSD-OTC,10:02 M1")
        assert ctx.user_data["flow"] == "backtest_days", ctx.user_data
        _drive(ctx, q, "backtest_days_4")
        assert ctx.user_data["flow"] == "backtest_pct", ctx.user_data
        upd = _send_text(ctx, "70")
        result = upd.message.working.texts[-1]
        # Fix 37: no title, no derived direction, no marker.
        assert "Backtest Lab Results" not in result, result
        assert "BTCUSD-OTC,10:02 M1 PUT" not in result, result
        assert "— BLACKOUT" not in result, result
        assert "BTCUSD-OTC,10:02 M1" in result, result
        assert "Filtered: 1/1 kept" in result, result
        assert "(Blackout, 4 days, win >= 70%)" in result, result
    finally:
        config.ADMIN_USER_IDS = old_admins
        restore_users()
        restore()
    print("PASS h) Blackout end to end: paste -> 4 days -> 70% -> "
          "'BTCUSD-OTC,10:02 M1' as pasted, 1/1 kept, no title")


# ---- i) trend check ----

def test_bw_trend_check_uses_today_t1():
    """i) Trend check for a BW line: today's T-1 gives the
    direction the trend is checked against. Rising today +
    T-1 CALL -> Blackout derived PUT, trend UP disagrees ->
    dropped 'trend disagrees'. Falling today + T-1 CALL ->
    derived PUT, trend DOWN agrees -> kept. Rising today +
    T-1 DOJI -> no T-1 direction, trend skipped -> kept with
    the T-1-majority derived PUT."""
    db, tmp = _tmp_db()
    _seed_bw_days(db)
    try:
        today = _today()
        # Rising today, T-1 CALL: trend disagrees.
        _load_today_bw(db, "BTCUSD_otc", 0.05, {"10:01": "CALL"})
        line = parse_line("BTCUSD-OTC,10:02 M1")
        ok, detail = filter_one_line(db, line, 4, 70, today,
                                     "BLACKOUT")
        assert not ok and detail[4] == "trend disagrees", detail
    finally:
        tmp.cleanup()
    db, tmp = _tmp_db()
    _seed_bw_days(db)
    try:
        today = _today()
        # Falling today, T-1 CALL: trend agrees, kept.
        _load_today_bw(db, "BTCUSD_otc", -0.05, {"10:01": "CALL"})
        line = parse_line("BTCUSD-OTC,10:02 M1")
        ok, detail = filter_one_line(db, line, 4, 70, today,
                                     "BLACKOUT")
        assert ok, detail
        assert line["direction"] is None, line  # Fix 37
    finally:
        tmp.cleanup()
    db, tmp = _tmp_db()
    _seed_bw_days(db)
    try:
        today = _today()
        # Rising today, T-1 DOJI: trend skipped, kept.
        _load_today_bw(db, "BTCUSD_otc", 0.05, {"10:01": "DOJI"})
        line = parse_line("BTCUSD-OTC,10:02 M1")
        ok, detail = filter_one_line(db, line, 4, 70, today,
                                     "BLACKOUT")
        assert ok, detail
        assert line["direction"] is None, line  # Fix 37
    finally:
        tmp.cleanup()
    print("PASS i) BW trend check: rising + T-1 CALL drops "
          "'trend disagrees', falling keeps, DOJI T-1 skips the "
          "trend check")


# ---- j) Fix 35: /start welcome ----

def test_fix35_start_welcome_has_no_disclaimer():
    """j) Fix 35: the /start welcome ends at the Contact Owner
    line — 'No signal guarantees profit' is gone — while the
    terminal header and the contact line are still there. The
    DISCLAIMER constant itself is kept (the no-owner-name check
    in test_member_release.py still asserts on it)."""
    db, tmp = _tmp_db()
    restore = _setup_candles(db)
    restore_users = _setup_users()
    old_admins = config.ADMIN_USER_IDS
    try:
        config.ADMIN_USER_IDS = {12345}  # FakeUser 999 is NOT admin
        ctx = FakeContext()
        upd = FakeTextUpdate("/start")
        asyncio.run(handlers.start(upd, ctx))
        welcome = upd.message.texts[-1]
        assert "BLUE FISH PRIME" in welcome, welcome
        assert "Contact for more" in welcome, welcome
        assert "No signal guarantees" not in welcome, welcome
        assert "based on past patterns" not in welcome, welcome
        # The constant is still defined (kept for the name check).
        assert "No signal guarantees" in handlers.DISCLAIMER
    finally:
        config.ADMIN_USER_IDS = old_admins
        restore_users()
        restore()
    print("PASS j) Fix 35: /start welcome has no DISCLAIMER line "
          "(ends at the contact line); constant kept")


def main():
    test_parse_line_direction_optional()
    test_otc_line_filters_as_before()
    test_blackout_line_no_direction_kept()
    test_whiteout_line_no_direction_kept()
    test_blackout_dropped_when_whiteout_dominates()
    test_bw_line_with_direction_accepted()
    test_mode_picker_and_otc_rejects_no_direction()
    test_blackout_end_to_end_handler()
    test_bw_trend_check_uses_today_t1()
    test_fix35_start_welcome_has_no_disclaimer()
    print("ALL FIX 34 + FIX 35 TESTS PASSED")


if __name__ == "__main__":
    main()
