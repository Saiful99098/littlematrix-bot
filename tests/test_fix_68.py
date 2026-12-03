"""Fix 68 (the owner, 2026-12-03 00:47): My Status table redesign
with premium emojis — the Brazilian Quotex AI bot's MY PROFILE
screenshot as reference.

Telegram has no real HTML table, so My Status is a monospace
box-drawing table (┌─┬─┐ │ │) inside <pre>: the account table on
top (User ID, Status, Plan, All-time W/L, Win rate % + progress
squares, MATRIX coins, Referrals) and TODAY'S USAGE below it
(each feature used/limit). No 'Official Website' row — there is
no website; Contact is @LittleMatrix instead.

Premium emoji vs <pre>: a <tg-emoji> tag does NOT render inside
a <pre>/code block (Fix 59 lesson) — so the premium pe() tags
live on the lines OUTSIDE the tables (header, TODAY'S USAGE
header, Contact line), where they render; the row labels inside
the tables use the SAME glyphs as pe() fallbacks, which DO render
inside <pre>. A pe() tag inside <pre> would show a blank cell.

All-time W/L: the bot stored NO all-time W/L (Auto Live history
is only a 0-4 rolling buffer for the 5-signal summary), so Fix 68
adds LIGHT counting — two users columns (al_wins/al_losses,
same tolerant migration pattern as matrix_coins), counted from
now on in the Auto Live result flow (WIN/WIN_MTG1 = win, LOSS =
loss, DOJI not counted, like the Checker accuracy). Old signals
show 0. No new table, no big schema.

Run: .venv-test/bin/python tests/test_fix_68.py
"""
import re
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
sys.path.insert(0, str(Path(__file__).resolve().parent))

from test_limits_premium import _setup_users
from bot import config as config_mod
from bot import database
from bot import handlers
from bot.premium_emoji import PREMIUM_EMOJI


def _pre_blocks(text):
    """The <pre>...</pre> blocks of a message text."""
    return re.findall(r"<pre>(.*?)</pre>", text, re.DOTALL)


def _row_for(block, label):
    """The table row (line) containing `label`, or None."""
    for line in block.split("\n"):
        if label in line:
            return line
    return None


def test_a_free_usage_table():
    """(a) Free user's usage table is correct: fresh user sees
    0/3 on every limited feature, 0/30 min Auto Live, 0/∞ on
    Futures Signal OTC and Checker; after uses the numbers move."""
    restore = _setup_users()
    try:
        today = handlers._today_date_str()
        text = handlers._my_status_text(123, "freeuser")
        assert "TODAY'S USAGE" in text, text
        blocks = _pre_blocks(text)
        assert len(blocks) == 2, text
        usage = blocks[1]
        for label, want in (
                ("AI Signal", "0 / 3"), ("Market Live", "0 / 3"),
                ("Payouts", "0 / 3"), ("Candle Scan", "0 / 3"),
                ("Trend Scan", "0 / 3"), ("Backtest Lab", "0 / 3"),
                ("Signal Formatter", "0 / 3"),
                ("Auto Live", "0 / 30 min"),
                ("Futures Signal OTC", "0 / ∞"),
                ("Checker", "0 / ∞")):
            row = _row_for(usage, label)
            assert row is not None and want in row, (label, want, usage)
        # After uses the numbers move.
        handlers._free_feature_use(123, "ai_signal")
        handlers._free_feature_use(123, "ai_signal")
        database.increment_usage(123, "auto_live", today, 5)
        text = handlers._my_status_text(123, "freeuser")
        usage = _pre_blocks(text)[1]
        assert "2 / 3" in _row_for(usage, "AI Signal"), usage
        assert "5 / 30 min" in _row_for(usage, "Auto Live"), usage
        print("  free: 0/3 + 0/30 min + 0/∞ fresh; 2/3 + 5/30 min after uses")
        print("  (a) PASS")
    finally:
        restore()


def test_b_premium_unlimited():
    """(b) Premium user is unlimited: every usage row shows ∞,
    and the top table says PREMIUM with the plan + until date."""
    restore = _setup_users()
    try:
        database.grant_premium(124, days=30)
        assert database.is_premium(124) is True
        text = handlers._my_status_text(124, "premuser")
        assert "PREMIUM" in text, text
        assert "Premium — until" in text, text
        assert "TODAY'S USAGE" in text, text
        usage = _pre_blocks(text)[1]
        for label in ("AI Signal", "Market Live", "Payouts",
                      "Candle Scan", "Trend Scan", "Backtest Lab",
                      "Signal Formatter", "Auto Live",
                      "Futures Signal OTC", "Checker"):
            row = _row_for(usage, label)
            assert row is not None and "∞" in row, (label, row)
            assert "/ 3" not in row and "/ 30 min" not in row, (label, row)
        print("  premium: every row ∞, Status PREMIUM, Plan with until date")
        print("  (b) PASS")
    finally:
        restore()


def test_c_admin_no_limits_block():
    """(c) Admin exemption: the owner is NOT premium in the DB,
    yet My Status shows NO usage section at all (no TODAY'S
    USAGE, no used/limit rows) — and uses are never counted."""
    restore = _setup_users()
    old_admins = config_mod.ADMIN_USER_IDS
    try:
        config_mod.ADMIN_USER_IDS = {999}
        assert database.is_premium(999) is False
        for _ in range(5):
            handlers._free_feature_use(999, "ai_signal")
        assert database.get_usage(
            999, "ai_signal", handlers._today_date_str()) == 0
        text = handlers._my_status_text(999, "owner")
        assert "TODAY'S USAGE" not in text, text
        assert "0 / 3" not in text and "0 / ∞" not in text, text
        assert len(_pre_blocks(text)) == 1, text  # only the account table
        print("  admin: no usage section, uses never counted")
        print("  (c) PASS")
    finally:
        config_mod.ADMIN_USER_IDS = old_admins
        restore()


def test_d_table_format():
    """(d) Table format is correct: box-drawing borders on both
    tables, a Feature/Used header row + separator on the usage
    table, every <pre> line the same display width (the grid
    aligns), all 7 top labels present, no 'Official Website'."""
    restore = _setup_users()
    try:
        text = handlers._my_status_text(123, "freeuser")
        blocks = _pre_blocks(text)
        assert len(blocks) == 2, text
        for block in blocks:
            for ch in ("┌", "┐", "└", "┘", "│", "─"):
                assert ch in block, (ch, block)
            widths = {handlers._disp_width(line)
                      for line in block.split("\n") if line}
            assert len(widths) == 1, (
                f"ragged table rows, widths {widths}:\n{block}")
        top = blocks[0]
        for label in ("User ID", "Status", "Plan", "All-time W/L",
                      "Win rate", "MATRIX coins", "Referrals"):
            assert label in top, (label, top)
        assert "123" in _row_for(top, "User ID"), top
        assert "FREE" in _row_for(top, "Status"), top
        usage = blocks[1]
        assert "Feature" in usage and "Used" in usage, usage
        assert "├" in usage and "┼" in usage and "┤" in usage, usage
        assert "Official Website" not in text, text
        assert "Contact: @LittleMatrix" in text, text
        print("  both tables boxed, rows equal width, headers + labels OK")
        print("  (d) PASS")
    finally:
        restore()


def test_e_emoji_tags():
    """(e) Emoji tags are correct: pe() <tg-emoji> tags exist
    OUTSIDE the <pre> blocks (header, usage header, contact)
    with REAL emoji IDs from PREMIUM_EMOJI; NO <tg-emoji> tag
    sits inside any <pre> block (it would render blank); every
    table row label carries its fallback glyph inside the table."""
    restore = _setup_users()
    try:
        text = handlers._my_status_text(123, "freeuser")
        outside = re.sub(r"<pre>.*?</pre>", "", text, flags=re.DOTALL)
        tags = re.findall(r'<tg-emoji emoji-id="(\d+)">(.?)</tg-emoji>',
                          outside)
        assert tags, "no premium emoji tags outside the tables"
        real_ids = {v[0] for v in PREMIUM_EMOJI.values()}
        for emoji_id, _fb in tags:
            assert emoji_id in real_ids, f"unknown emoji id {emoji_id}"
        for block in _pre_blocks(text):
            assert "<tg-emoji" not in block, block
        # Every row label's fallback glyph is inside the tables.
        top, usage = _pre_blocks(text)
        for name, label in (("info", "User ID"), ("crown", "Status"),
                            ("star", "Plan"), ("chart", "All-time W/L"),
                            ("up", "Win rate"), ("money", "MATRIX coins"),
                            ("party", "Referrals")):
            row = _row_for(top, label)
            assert row is not None and PREMIUM_EMOJI[name][1] in row, \
                (name, label, row)
        for name, label in (("sparkle", "AI Signal"),
                            ("green", "Market Live"),
                            ("money", "Payouts"),
                            ("search", "Candle Scan"),
                            ("up", "Trend Scan"),
                            ("chart", "Backtest Lab"),
                            ("refresh", "Signal Formatter"),
                            ("bell", "Auto Live"),
                            ("lightning", "Futures Signal OTC"),
                            ("check", "Checker")):
            row = _row_for(usage, label)
            assert row is not None and PREMIUM_EMOJI[name][1] in row, \
                (name, label, row)
        # The fallback glyphs really are 2 cells wide each (the
        # grid math depends on it) — including the VS16 pairs.
        for glyph in ("ℹ️", "✨", "✅", "❌", "👑", "📊", "🔔", "⚡"):
            assert handlers._disp_width(glyph) == 2, glyph
        print(f"  {len(tags)} premium tags outside <pre>, all real IDs; "
              "no tag inside <pre>; every row has its glyph")
        print("  (e) PASS")
    finally:
        restore()


def test_f_all_time_wl():
    """(f) All-time W/L counting (light, from now on): WIN +
    WIN_MTG1 count as wins, LOSS as loss, DOJI is NOT counted;
    a fresh user shows 0/0 with win rate '—'. The My Status
    row shows the counts and the win% + progress squares."""
    restore = _setup_users()
    try:
        assert database.get_al_wl(123) == (0, 0)
        text = handlers._my_status_text(123, "freeuser")
        row = _row_for(_pre_blocks(text)[0], "All-time W/L")
        assert "✅ 0 · ❌ 0" in row, row
        wr = _row_for(_pre_blocks(text)[0], "Win rate")
        assert "—" in wr and "▱▱▱▱▱▱▱▱▱▱" in wr, wr
        database.record_al_result(123, "WIN")
        database.record_al_result(123, "WIN_MTG1")
        database.record_al_result(123, "LOSS")
        database.record_al_result(123, "DOJI")
        database.record_al_result(123, "BOGUS")
        assert database.get_al_wl(123) == (2, 1), database.get_al_wl(123)
        text = handlers._my_status_text(123, "freeuser")
        top = _pre_blocks(text)[0]
        row = _row_for(top, "All-time W/L")
        assert "✅ 2 · ❌ 1" in row, row
        wr = _row_for(top, "Win rate")
        # 2/3 = 66% -> 7 filled squares.
        assert "66%" in wr and "▰▰▰▰▰▰▰▱▱▱" in wr, wr
        print("  fresh 0/0 '—'; after WIN+WIN_MTG1+LOSS+DOJI: 2/1, 66%, 7 squares")
        print("  (f) PASS")
    finally:
        restore()


def main():
    tests = [
        ("(a) free usage table", test_a_free_usage_table),
        ("(b) premium unlimited", test_b_premium_unlimited),
        ("(c) admin no limits block", test_c_admin_no_limits_block),
        ("(d) table format", test_d_table_format),
        ("(e) emoji tags", test_e_emoji_tags),
        ("(f) all-time W/L", test_f_all_time_wl),
    ]
    failed = 0
    for name, fn in tests:
        print(f"Fix 68 {name} ...")
        try:
            fn()
        except AssertionError as exc:
            failed += 1
            print(f"  FAIL: {exc}")
    print(f"\nFix 68: {len(tests) - failed}/{len(tests)} passed")
    return 1 if failed else 0


if __name__ == "__main__":
    raise SystemExit(main())
