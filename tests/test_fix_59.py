"""Fix 59 (the owner, 2026-12-02).

Run: python tests/test_fix_59.py

Fix 59 — two small Backtest Lab / Signal Generator updates:
A) Backtest Lab result has NO premium emojis. The Filtered summary
   line now sits OUTSIDE the monospace block with a premium emoji
   (a <tg-emoji> tag does not render inside <code>): check emoji
   when lines are kept, warning emoji when nothing is kept. The
   pasted header (if any) stays verbatim at the top and the kept
   lines stay verbatim inside <code> (Fix 37 untouched).
B) Days pickers show EVERY day 1-30 as its own button (was 1-10
   then a 15/20/25/30 row — days 11-14, 16-19, 21-24, 26-29 had
   no button). Both the Futures Signal picker and the Backtest Lab
   picker use the same rows of 5. The handlers already accepted
   any int N; the 30-day max and all signal logic are unchanged.

Covered here:
a) FS days picker (db mode): a button for every day 1-30 (rows of
   5, Back last); tapping 13 / 27 stores the days and moves on to
   the win-% prompt.
b) Backtest Lab days picker: a button for every day 1-30 (rows of
   5, Back last); tapping 13 / 27 stores the days and asks for
   the win-%.
c) format_filter_result output is unchanged (kept lines verbatim +
   'Filtered: X/Y kept' summary); the new body/summary helpers
   split it without changing a byte.
d) End to end (Whiteout + header): the composed result has a
   premium-emoji tag in the summary, the tag sits OUTSIDE the
   <code> block, the kept line is verbatim INSIDE <code>, the
   header is verbatim at the top, no 'Backtest Lab Results' title.
e) End to end, nothing kept: 'No signals passed the filter.' is
   inside <code>, the summary still carries a premium emoji
   (warning) outside <code>, no crash, with and without a header.
"""
from __future__ import annotations

import asyncio
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
sys.path.insert(0, str(Path(__file__).resolve().parent))

from tests.test_fix_37 import (  # noqa: E402
    HEADER, _drive_backtest, _setup_flow, _teardown_flow)
from tests.test_fixes_13_21 import (  # noqa: E402
    FakeContext, FakeQuery, _drive, _last_buttons, _setup,
    _setup_users, _tmp_db)
from tests.test_fixes_29_30 import _seed_bw_days  # noqa: E402
from tests.test_multiselect import _send_text  # noqa: E402

from bot import handlers  # noqa: E402
from bot.filters import (  # noqa: E402
    format_filter_body, format_filter_result, format_filter_summary,
    parse_line)
from bot.premium_emoji import pe  # noqa: E402


# ---- a) FS days picker: every day 1-30 ----

def test_fix59_fs_picker_all_days():
    """a) Db-mode FS picker: buttons fs_days_1..fs_days_30, five
    per row (1-5, 6-10, 11-15, 16-20, 21-25, 26-30), Back on row
    7. No 15/20/25/30-only row. Tapping 13 / 27 stores the days
    and moves on to the win-% prompt."""
    db, tmp = _tmp_db()
    restore = _setup(db)
    restore_users = _setup_users()
    try:
        ctx = FakeContext()
        q = FakeQuery("menu_futures")
        asyncio.run(handlers._show_futures_days_question(q, ctx))
        by_cb = {b.callback_data: b for b in _last_buttons(q)}
        for n in range(1, 31):
            assert f"fs_days_{n}" in by_cb, by_cb
        assert "fs_days_0" not in by_cb and "fs_days_31" not in by_cb
        rows = [[b.callback_data for b in row]
                for row in q.markups[-1].inline_keyboard]
        assert len(rows) == 7, rows
        for i, start in enumerate(range(1, 31, 5)):
            assert rows[i] == [f"fs_days_{n}" for n in
                               range(start, start + 5)], rows
        assert rows[6] == ["menu_main"], rows
        labels = [b.text for row in q.markups[-1].inline_keyboard
                  for b in row]
        assert labels[0] == "1 Day" and labels[1] == "2 Days", labels
        assert labels[29] == "30 Days", labels
        for n in (13, 27):
            asyncio.run(handlers._show_futures_days_question(q, ctx))
            _drive(ctx, q, f"fs_days_{n}")
            assert ctx.user_data["fs_days"] == n, ctx.user_data
            assert "Win rate filter" in q.texts[-1], q.texts[-1]
            assert ctx.user_data["flow"] == "futures_pct", ctx.user_data
    finally:
        restore_users()
        restore()
    print("PASS Fix 59a) FS picker: every day 1-30 (rows of 5); "
          "tapping 13/27 stores it")


# ---- b) Backtest Lab days picker: every day 1-30 ----

def test_fix59_backtest_picker_all_days():
    """b) Backtest Lab picker after pasting a list: buttons
    backtest_days_1..backtest_days_30, five per row, Back on row
    7. No 15/20/25/30-only row. Tapping 13 / 27 stores the days
    and asks for the win-%."""
    db, tmp = _tmp_db()
    restore = _setup(db)
    restore_users = _setup_users()
    try:
        ctx = FakeContext()
        q = FakeQuery("menu_backtest")
        _drive(ctx, q, "menu_backtest")
        _drive(ctx, q, "backtest_mode_OTC")
        upd = _send_text(ctx, "BTCUSD-OTC,09:02 M1 CALL\n"
                              "BTCUSD-OTC,09:12 M1 CALL")
        kb = upd.message.markups[-1]
        by_cb = {b.callback_data: b for row in kb.inline_keyboard
                 for b in row}
        for n in range(1, 31):
            assert f"backtest_days_{n}" in by_cb, by_cb
        rows = [[b.callback_data for b in row]
                for row in kb.inline_keyboard]
        assert len(rows) == 7, rows
        for i, start in enumerate(range(1, 31, 5)):
            assert rows[i] == [f"backtest_days_{n}" for n in
                               range(start, start + 5)], rows
        assert rows[6] == ["menu_main"], rows
        for n in (13, 27):
            ctx2 = FakeContext()
            ctx2.user_data.update(
                {"backtest_lines": [{"asset": "BTCUSD-OTC",
                                     "hhmm": "09:02",
                                     "direction": "CALL"}],
                 "flow": "backtest_days"})
            q2 = FakeQuery(f"backtest_days_{n}")
            _drive(ctx2, q2, f"backtest_days_{n}")
            assert ctx2.user_data["backtest_days"] == n, n
            assert ctx2.user_data["flow"] == "backtest_pct", n
            assert "minimum win rate" in q2.texts[-1], q2.texts[-1]
            assert f"{n} day(s)" in q2.texts[-1], q2.texts[-1]
    finally:
        restore_users()
        restore()
    print("PASS Fix 59b) Backtest Lab picker: every day 1-30 "
          "(rows of 5); tapping 13/27 stores it")


# ---- c) format_filter_result output unchanged ----

def test_fix59_filter_result_unchanged():
    """c) format_filter_result returns byte-identical output to
    before the split (kept lines verbatim + summary), and the new
    helpers return exactly its two halves."""
    kept = [parse_line("BTCUSD-OTC,09:02 M1 CALL"),
            parse_line("BTCUSD-OTC,10:02 M1")]
    stats = {"total": 2, "kept": 2, "dropped": 0, "no_data": 0,
             "details": []}
    got = format_filter_result(kept, stats, 3, 80, "OTC")
    assert got == ("BTCUSD-OTC,09:02 M1 CALL\nBTCUSD-OTC,10:02 M1\n\n"
                   "Filtered: 2/2 kept (3 days, win >= 80%)"), got
    assert format_filter_body(kept) == (
        "BTCUSD-OTC,09:02 M1 CALL\nBTCUSD-OTC,10:02 M1"), got
    assert format_filter_summary(stats, 3, 80, "OTC") == (
        "Filtered: 2/2 kept (3 days, win >= 80%)"), got
    assert format_filter_result(
        kept, stats, 3, 80, "OTC") == (
        format_filter_body(kept) + "\n\n"
        + format_filter_summary(stats, 3, 80, "OTC"))
    empty = format_filter_result(
        [], {"total": 1, "kept": 0, "dropped": 1, "no_data": 0,
             "details": []}, 5, 70, "BLACKOUT")
    assert empty == ("No signals passed the filter.\n\n"
                     "Filtered: 0/1 kept "
                     "(Blackout, 5 days, win >= 70%)"), empty
    assert format_filter_body([]) == "No signals passed the filter."
    print("PASS Fix 59c) format_filter_result byte-identical; "
          "body/summary helpers split it exactly")


# ---- d) end to end: kept lines + premium emoji summary ----

def test_fix59_result_has_premium_emoji():
    """d) Whiteout, 4 days, 70%, header + 11:02 (kept) + 11:12
    (dropped): the composed result has a premium-emoji tag in
    the summary, the tag sits OUTSIDE the <code> block, the kept
    line is verbatim INSIDE <code>, the header is verbatim at
    the top, no 'Backtest Lab Results' title."""
    db, tmp = _tmp_db()
    _seed_bw_days(db)
    restore, restore_users, old_admins = _setup_flow(db)
    try:
        ctx = FakeContext()
        q = FakeQuery("menu_backtest")
        paste = (HEADER + "\nBTCUSD-OTC,11:02 M1\n"
                 "BTCUSD-OTC,11:12 M1")
        result = _drive_backtest(ctx, q, "WHITEOUT", paste, 4, 70)
        assert result.startswith(HEADER), result
        assert "Backtest Lab Results" not in result, result
        assert pe("check") in result, result
        assert "<tg-emoji" in result, result
        code_start = result.index("<code>")
        code_end = result.index("</code>")
        code_body = result[code_start:code_end]
        assert "BTCUSD-OTC,11:02 M1" in code_body, result
        assert "BTCUSD-OTC,11:12 M1" not in result, result
        assert "<tg-emoji" not in code_body, result
        emoji_at = result.index("<tg-emoji")
        assert emoji_at > code_end, result
        assert "Filtered: 1/2 kept" in result, result
        assert "(Whiteout, 4 days, win >= 70%)" in result, result
    finally:
        _teardown_flow(restore, restore_users, old_admins)
        tmp.cleanup()
    print("PASS Fix 59d) result: premium emoji in the summary "
          "OUTSIDE <code>, kept line verbatim INSIDE <code>")


# ---- e) end to end: nothing kept still has the emoji ----

def test_fix59_empty_result_has_premium_emoji():
    """e) Whiteout, 4 days, 70%: only 'BTCUSD-OTC,11:12 M1'
    (0/4, dropped). With a header the result shows the header +
    'No signals passed the filter.' (inside <code>) +
    'Filtered: 0/1 kept' with the warning premium emoji OUTSIDE
    <code>; with no header it starts directly with the code
    block — no crash either way."""
    db, tmp = _tmp_db()
    _seed_bw_days(db)
    restore, restore_users, old_admins = _setup_flow(db)
    try:
        ctx = FakeContext()
        q = FakeQuery("menu_backtest")
        paste = HEADER + "\nBTCUSD-OTC,11:12 M1"
        result = _drive_backtest(ctx, q, "WHITEOUT", paste, 4, 70)
        assert result.startswith(HEADER), result
        assert pe("warning") in result, result
        code_start = result.index("<code>")
        code_end = result.index("</code>")
        code_body = result[code_start:code_end]
        assert "No signals passed the filter." in code_body, result
        assert "<tg-emoji" not in code_body, result
        assert result.index("<tg-emoji") > code_end, result
        assert "Filtered: 0/1 kept" in result, result
        # Second run, same DB, no header.
        ctx2 = FakeContext()
        q2 = FakeQuery("menu_backtest")
        result2 = _drive_backtest(ctx2, q2, "WHITEOUT",
                                  "BTCUSD-OTC,11:12 M1", 4, 70)
        assert result2.startswith(
            "<code>No signals passed the filter."), result2
        assert pe("warning") in result2, result2
        assert "Filtered: 0/1 kept" in result2, result2
    finally:
        _teardown_flow(restore, restore_users, old_admins)
        tmp.cleanup()
    print("PASS Fix 59e) empty result: warning premium emoji in "
          "the summary OUTSIDE <code>, no crash")


def main():
    test_fix59_fs_picker_all_days()
    test_fix59_backtest_picker_all_days()
    test_fix59_filter_result_unchanged()
    test_fix59_result_has_premium_emoji()
    test_fix59_empty_result_has_premium_emoji()
    print("ALL FIX 59 TESTS PASSED")


if __name__ == "__main__":
    main()
