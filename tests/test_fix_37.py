"""Fix 37 (the owner, 2026-11-30).

Run: python tests/test_fix_37.py

Fix 37 — the Backtest Lab result shows each kept line EXACTLY
as it was pasted, and the pasted header (date included) is kept:
- A Blackout/Whiteout line pasted WITHOUT a direction comes back
  without one and without a "— WHITEOUT"/"— BLACKOUT" marker
  ("BRLUSD-OTC,05:40 M1" stays "BRLUSD-OTC,05:40 M1"). The
  derived direction is used only inside the filter (trend check)
  and is no longer written back onto the line (Fix 34 behaviour
  reversed for the DISPLAY only — the verdicts are unchanged).
- A line pasted WITH a direction keeps it
  ("BTCUSD-OTC,09:02 M1 CALL" stays that way).
- The leading non-signal lines of the paste (the FS header,
  date included) are shown verbatim at the top of the result.
- The "Backtest Lab Results — {Mode}:" title is gone; with no
  header the result starts directly with the signal lines.

Covered here:
a) Whiteout paste WITH a header, end to end: the result starts
   with the exact header lines, the kept line has no direction
   and no marker, the dropped line is gone, the Filtered summary
   names the mode.
b) Blackout paste WITHOUT a header, end to end: kept line as
   pasted, no title, no marker.
c) OTC paste with CALL/PUT: kept lines keep CALL/PUT, no title.
d) Verdicts unchanged: an OTC line is still dropped on win%,
   a Blackout line is still dropped when Whiteout dominates;
   the formatter shows a BW line with/without a direction
   exactly as pasted.
e) Nothing kept: header (if any) + "No signals passed the
   filter." + "Filtered: 0/N kept", no crash, with and without
   a header.
"""
from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
sys.path.insert(0, str(Path(__file__).resolve().parent))

from tests.test_fix_34 import _seed_mixed_bw_days  # noqa: E402
from tests.test_fixes_29_30 import (  # noqa: E402
    _seed_bw_days, _seed_otc_days)
from tests.test_limits_premium import (  # noqa: E402
    _setup_candles, _setup_users)
from tests.test_multiselect import (  # noqa: E402
    FakeContext, FakeQuery, _drive, _send_text, _tmp_db)

from bot import config, handlers  # noqa: E402
from bot.filters import (  # noqa: E402
    _today_str, filter_one_line, format_filter_result, parse_line)

HEADER = "BLUE FISH PRIME\nWhiteout FS\nDATE: 30.11.2026"


def _drive_backtest(ctx, q, mode, paste, days, pct):
    """menu -> mode -> paste -> days -> %; returns the result
    text on the working message."""
    _drive(ctx, q, "menu_backtest")
    _drive(ctx, q, f"backtest_mode_{mode}")
    upd = _send_text(ctx, paste)
    assert ctx.user_data["flow"] == "backtest_days", ctx.user_data
    _drive(ctx, q, f"backtest_days_{days}")
    assert ctx.user_data["flow"] == "backtest_pct", ctx.user_data
    upd = _send_text(ctx, str(pct))
    return upd.message.working.texts[-1]


def _setup_flow(db):
    """Patch the DB + users; returns (restore, restore_users,
    old_admins) for the caller's finally block."""
    restore = _setup_candles(db)
    restore_users = _setup_users()
    old_admins = config.ADMIN_USER_IDS
    config.ADMIN_USER_IDS = {12345}  # FakeUser 999 is NOT admin
    return restore, restore_users, old_admins


def _teardown_flow(restore, restore_users, old_admins):
    config.ADMIN_USER_IDS = old_admins
    restore_users()
    restore()


# ---- a) Whiteout paste WITH a header, end to end ----

def test_whiteout_paste_with_header_end_to_end():
    """a) Whiteout, 4 days, 70%: paste the header + 11:02 (kept,
    4/4 same as T-1) + 11:12 (dropped, 0/4). The result starts
    with the exact header lines, the kept line is
    'BTCUSD-OTC,11:02 M1' — no CALL/PUT, no marker — the dropped
    line is gone, and the Filtered summary names Whiteout."""
    db, tmp = _tmp_db()
    _seed_bw_days(db)
    restore, restore_users, old_admins = _setup_flow(db)
    try:
        ctx = FakeContext()
        q = FakeQuery("menu_backtest")
        paste = (HEADER + "\nBTCUSD-OTC,11:02 M1\n"
                 "BTCUSD-OTC,11:12 M1")
        result = _drive_backtest(ctx, q, "WHITEOUT", paste, 4, 70)
        assert ctx.user_data["backtest_header"] == HEADER, \
            ctx.user_data.get("backtest_header")
        assert result.startswith(HEADER), result
        assert "BTCUSD-OTC,11:02 M1" in result, result
        assert "BTCUSD-OTC,11:12 M1" not in result, result
        assert "CALL" not in result, result
        assert "PUT" not in result, result
        assert "— WHITEOUT" not in result, result
        assert "Backtest Lab Results" not in result, result
        assert "Filtered: 1/2 kept" in result, result
        assert "(Whiteout, 4 days, win >= 70%)" in result, result
    finally:
        _teardown_flow(restore, restore_users, old_admins)
        tmp.cleanup()
    print("PASS a) Whiteout + header end to end: exact header on "
          "top, kept 'BTCUSD-OTC,11:02 M1' as pasted, 1/2 kept")


# ---- b) Blackout paste WITHOUT a header, end to end ----

def test_blackout_paste_no_header_end_to_end():
    """b) Blackout, 4 days, 70%: paste 'BTCUSD-OTC,10:02 M1'
    (kept, 4/4 opposite T-1) + 'BTCUSD-OTC,10:12 M1' (dropped,
    0/4), no header. The result starts directly with the kept
    line as pasted — no title, no direction, no marker."""
    db, tmp = _tmp_db()
    _seed_bw_days(db)
    restore, restore_users, old_admins = _setup_flow(db)
    try:
        ctx = FakeContext()
        q = FakeQuery("menu_backtest")
        paste = "BTCUSD-OTC,10:02 M1\nBTCUSD-OTC,10:12 M1"
        result = _drive_backtest(ctx, q, "BLACKOUT", paste, 4, 70)
        assert ctx.user_data["backtest_header"] == "", \
            ctx.user_data.get("backtest_header")
        assert result.startswith("<code>BTCUSD-OTC,10:02 M1"), result
        assert "BTCUSD-OTC,10:12 M1" not in result, result
        assert "PUT" not in result, result
        assert "— BLACKOUT" not in result, result
        assert "Backtest Lab Results" not in result, result
        assert "Filtered: 1/2 kept" in result, result
        assert "(Blackout, 4 days, win >= 70%)" in result, result
    finally:
        _teardown_flow(restore, restore_users, old_admins)
        tmp.cleanup()
    print("PASS b) Blackout, no header: result starts with the "
          "kept line as pasted, 1/2 kept, no title/marker")


# ---- c) OTC paste keeps CALL/PUT ----

def test_otc_kept_lines_keep_call_put():
    """c) OTC, 4 days, 70%: 'BTCUSD-OTC,09:02 M1 CALL' (4/4) and
    'BTCUSD-OTC,09:12 M1 CALL' (3/4) are both kept, each with
    its CALL, and there is no title."""
    db, tmp = _tmp_db()
    _seed_otc_days(db)
    restore, restore_users, old_admins = _setup_flow(db)
    try:
        ctx = FakeContext()
        q = FakeQuery("menu_backtest")
        paste = ("BTCUSD-OTC,09:02 M1 CALL\n"
                 "BTCUSD-OTC,09:12 M1 CALL")
        result = _drive_backtest(ctx, q, "OTC", paste, 4, 70)
        assert "Backtest Lab Results" not in result, result
        assert "BTCUSD-OTC,09:02 M1 CALL" in result, result
        assert "BTCUSD-OTC,09:12 M1 CALL" in result, result
        assert "Filtered: 2/2 kept" in result, result
    finally:
        _teardown_flow(restore, restore_users, old_admins)
        tmp.cleanup()
    print("PASS c) OTC: kept lines keep CALL/PUT, 2/2 kept, "
          "no title")


# ---- d) verdicts unchanged, formatter pasted-exact ----

def test_verdicts_unchanged_and_format_pasted_exact():
    """d) The filter verdicts are the same as in Fix 34: an OTC
    line is still dropped on win% (09:12 CALL, 75% < 90%), a
    Blackout line is still dropped when Whiteout dominates
    (12:02, 5 days), a Whiteout line is still kept there (60%).
    And the formatter shows a BW line exactly as pasted: without
    a direction it shows none and no marker; with a direction it
    keeps the direction, still with no marker."""
    db, tmp = _tmp_db()
    _seed_otc_days(db)
    try:
        today = _today_str()
        line = parse_line("BTCUSD-OTC,09:12 M1 CALL")
        ok, detail = filter_one_line(db, line, 4, 90, today, "OTC")
        assert not ok and detail[4] == "win 75% < 90%", detail
    finally:
        tmp.cleanup()
    db, tmp = _tmp_db()
    _seed_mixed_bw_days(db)
    try:
        today = _today_str()
        line = parse_line("BTCUSD-OTC,12:02 M1")
        ok, detail = filter_one_line(db, line, 5, 30, today,
                                     "BLACKOUT")
        assert not ok, detail
        assert detail[4] == "WHITEOUT dominates, not BLACKOUT", \
            detail
        line = parse_line("BTCUSD-OTC,12:02 M1")
        ok, detail = filter_one_line(db, line, 5, 30, today,
                                     "WHITEOUT")
        assert ok and detail[1] == 0.60, detail
    finally:
        tmp.cleanup()
    # Formatter: exactly as pasted, both ways.
    stats = {"total": 1, "kept": 1, "dropped": 0, "no_data": 0,
             "details": []}
    body = format_filter_result([parse_line("BTCUSD-OTC,10:02 M1")],
                                stats, 4, 70, "BLACKOUT")
    assert body.split("\n")[0] == "BTCUSD-OTC,10:02 M1", body
    assert "— BLACKOUT" not in body, body
    body = format_filter_result(
        [parse_line("BTCUSD-OTC,10:02 M1 PUT")], stats, 4, 70,
        "BLACKOUT")
    assert body.split("\n")[0] == "BTCUSD-OTC,10:02 M1 PUT", body
    assert "— BLACKOUT" not in body, body
    print("PASS d) verdicts unchanged (OTC win% drop, Blackout "
          "dominance drop, Whiteout keep); formatter pasted-exact "
          "with and without a direction")


# ---- e) nothing kept ----

def test_nothing_kept_shows_header_and_summary():
    """e) Whiteout, 4 days, 70%: only 'BTCUSD-OTC,11:12 M1'
    (0/4, dropped). With a header the result shows the header +
    'No signals passed the filter.' + 'Filtered: 0/1 kept'; with
    no header it starts directly with 'No signals passed the
    filter.' — no crash either way."""
    db, tmp = _tmp_db()
    _seed_bw_days(db)
    restore, restore_users, old_admins = _setup_flow(db)
    try:
        ctx = FakeContext()
        q = FakeQuery("menu_backtest")
        paste = HEADER + "\nBTCUSD-OTC,11:12 M1"
        result = _drive_backtest(ctx, q, "WHITEOUT", paste, 4, 70)
        assert result.startswith(HEADER), result
        assert "No signals passed the filter." in result, result
        assert "Filtered: 0/1 kept" in result, result
        assert "Backtest Lab Results" not in result, result
        # Second run, same DB, no header.
        ctx2 = FakeContext()
        q2 = FakeQuery("menu_backtest")
        result2 = _drive_backtest(ctx2, q2, "WHITEOUT",
                                  "BTCUSD-OTC,11:12 M1", 4, 70)
        assert result2.startswith(
            "<code>No signals passed the filter."), result2
        assert "Filtered: 0/1 kept" in result2, result2
    finally:
        _teardown_flow(restore, restore_users, old_admins)
        tmp.cleanup()
    print("PASS e) nothing kept: header + 'No signals passed the "
          "filter.' + 'Filtered: 0/1 kept', with and without a "
          "header, no crash")


def main():
    test_whiteout_paste_with_header_end_to_end()
    test_blackout_paste_no_header_end_to_end()
    test_otc_kept_lines_keep_call_put()
    test_verdicts_unchanged_and_format_pasted_exact()
    test_nothing_kept_shows_header_and_summary()
    print("ALL FIX 37 TESTS PASSED")


if __name__ == "__main__":
    main()
