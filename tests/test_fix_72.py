"""Fix 72 (the owner, 2026-12-03 12:17, confirmed after the
preview mockup "hea boss thik amon e hobe"): My Status as TWO
section quotes — quote 1 = MY PROFILE section (header + 8
rows), quote 2 = TODAY'S USAGE section (header + 10 rows),
each section in its OWN single <blockquote>, rows separated
by divider lines inside the quote.

Why: Fix 70's per-row blockquotes (20 quotes) FAILED LIVE
2026-12-03 12:11 — Telegram (Desktop, iOS AND Nicegram)
renders every <blockquote> with a closing quote mark (”),
so 20 marks looked terrible, nothing like the Brazilian
reference. Two quotes = 2 closing marks, accepted by the
owner. NOT one quote wrapping the whole message, NOT one
quote per row.

Premium emoji (non-negotiable): EVERY row's premium emoji is
a REAL pe() <tg-emoji> tag INSIDE its section quote — not
one missed (<tg-emoji> does NOT render inside <pre> — the
Fix 68 lesson — but DOES render inside <blockquote>, proven
by the Fix 70 live screenshots).

Refinement (owner 2026-12-03 12:18/12:20): each row is
`label │ value` with ONE shared vertical │ column down BOTH
boxes — the label padded inside an inline <code> segment
(monospace, so the │ aligns; plain proportional text would
zigzag), the shared width from the longest label across
BOTH sections ("Futures Signal OTC", 19) so both quotes —
and the admin's single quote — share the same x. Labels
are not bold (<b> is not parsed inside <code>); the premium
emoji sits OUTSIDE the <code> segment (it does not render
inside <code>).

Content = the Fix 69 rows, UNCHANGED. This file replaces
tests/test_fix_70.py (deleted — same precedent as Fix 69
deleting test_fix_68.py); the Fix 70 behaviour coverage
(real counts, premium ∞, admin no usage, all-time draws)
moved here.

Run: .venv-test/bin/python tests/test_fix_72.py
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

# Box-drawing Unicode block U+2500–U+257F — forbidden (no table
# borders, no monospace grid — the rows live in blockquotes),
# EXCEPT U+2502 │ itself: it IS the shared vertical divider
# (Fix 72 refinement).
_BOX_RE = re.compile(r"[\u2500-\u2501\u2503-\u257f]")
_TAG_RE = re.compile(r'<tg-emoji emoji-id="(\d+)">(.+?)</tg-emoji>')
_BLOCK_RE = re.compile(r"<blockquote>(.*?)</blockquote>", re.DOTALL)
_CODE_RE = re.compile(r"<code>(.*?)</code>", re.DOTALL)
_DIVIDER = "————————————————"


def _row_for(text, label):
    """The output line containing `label`, or None."""
    for line in text.split("\n"):
        if label in line:
            return line
    return None


def _quote_rows(inner):
    """The content lines of one section quote: header + rows,
    with the divider lines filtered out."""
    return [ln for ln in inner.split("\n") if ln and ln != _DIVIDER]


def test_a_two_blockquotes_free_one_admin():
    """(a) EXACTLY TWO blockquotes for a free user (profile +
    usage), ONE for the admin (profile only)."""
    restore = _setup_users()
    try:
        text = handlers._my_status_text(123, "Saiful")
        assert text.count("<blockquote>") == 2, text
        assert text.count("</blockquote>") == 2, text
        blocks = _BLOCK_RE.findall(text)
        assert len(blocks) == 2, (len(blocks), text)
        assert "MY PROFILE — SAIFUL" in blocks[0], blocks[0]
        assert "TODAY'S USAGE" in blocks[1], blocks[1]
        print("  free user: 2 quotes (profile + usage)")
        print("  (a) PASS")
    finally:
        restore()


def test_b_no_per_row_blockquotes():
    """(b) NO per-row blockquotes: every blockquote holds a
    WHOLE section (header + several rows) — each inner spans
    newlines and carries at least 8 <code> row segments (8
    profile rows / 10 usage rows). No blockquote contains only
    one row."""
    restore = _setup_users()
    try:
        text = handlers._my_status_text(123, "Saiful")
        blocks = _BLOCK_RE.findall(text)
        assert len(blocks) == 2, (len(blocks), text)
        for inner in blocks:
            assert "\n" in inner, f"single-line blockquote: {inner!r}"
            assert inner.count("<code>") >= 8, (
                f"blockquote holds too few rows: {inner.count('<code>')}")
        profile_rows = _quote_rows(blocks[0])
        usage_rows = _quote_rows(blocks[1])
        assert len(profile_rows) == 9, (len(profile_rows), profile_rows)
        assert len(usage_rows) == 11, (len(usage_rows), usage_rows)
        print("  each quote holds a whole section (9 / 11 lines)")
        print("  (b) PASS")
    finally:
        restore()


def test_c_premium_emoji_inside_quotes():
    """(c) EVERY row's premium emoji is a REAL <tg-emoji> tag
    with a valid ID from PREMIUM_EMOJI, INSIDE its section
    quote — not one missed. Headers carry their tags too.
    Also: no <pre>, no box-drawing chars anywhere."""
    restore = _setup_users()
    try:
        text = handlers._my_status_text(123, "Saiful")
        assert "<pre>" not in text and "</pre>" not in text, text
        assert not _BOX_RE.search(text), _BOX_RE.search(text).group(0)
        real_ids = {v[0] for v in PREMIUM_EMOJI.values()}
        blocks = _BLOCK_RE.findall(text)
        assert len(blocks) == 2, (len(blocks), text)
        for inner in blocks:
            lines = _quote_rows(inner)
            # Header (first line) carries premium tags, no <code>.
            assert _TAG_RE.search(lines[0]), f"header without tag: {lines[0]!r}"
            for line in lines[1:]:
                tags = _TAG_RE.findall(line)
                assert tags, f"row without a premium emoji tag: {line!r}"
                for emoji_id, _fb in tags:
                    assert emoji_id in real_ids, f"unknown emoji id {emoji_id}"
                # Every row line carries its label/value in ONE
                # inline <code> segment with the │ divider.
                codes = _CODE_RE.findall(line)
                assert len(codes) == 1, f"row without one <code>: {line!r}"
                assert "│" in codes[0], f"row without │ divider: {line!r}"
        print("  all 18 rows + 2 headers carry real premium tags inside quotes")
        print("  (c) PASS")
    finally:
        restore()


def test_d_divider_between_rows():
    """(d) A divider line sits between consecutive rows inside
    each quote: 8 dividers in the profile quote (9 lines),
    10 in the usage quote (11 lines). The divider is between
    User ID and Account Status, and between AI Signal and
    Market Live — not just somewhere in the text."""
    restore = _setup_users()
    try:
        text = handlers._my_status_text(123, "Saiful")
        blocks = _BLOCK_RE.findall(text)
        assert len(blocks) == 2, (len(blocks), text)
        assert blocks[0].count(_DIVIDER) == 8, blocks[0].count(_DIVIDER)
        assert blocks[1].count(_DIVIDER) == 10, blocks[1].count(_DIVIDER)
        prof = blocks[0]
        h = prof.index("MY PROFILE")
        d0 = prof.index(_DIVIDER, h)
        u = prof.index("User ID")
        assert h < d0 < u, prof
        d1 = prof.index(_DIVIDER, u)
        a = prof.index("Account Status")
        assert u < d1 < a, prof
        use = blocks[1]
        s = use.index("AI Signal")
        d2 = use.index(_DIVIDER, s)
        m = use.index("Market Live")
        assert s < d2 < m, use
        print("  8 dividers in profile quote, 10 in usage quote, in order")
        print("  (d) PASS")
    finally:
        restore()


def test_e_all_rows_and_all_time_draws():
    """(e) All 8 profile + 10 usage rows present with correct
    labels; no 'Official Website' row. All-time shows THREE
    numbers incl. draws: WIN + WIN_MTG1 count as wins, LOSS
    as loss, DOJI as draw (Fix 69); BOGUS is not counted.
    Fresh user 0/0/0 with win rate '—'; after the results the
    row shows ✅ 2 · ❌ 1 · ➖ 1, 66%, 7 squares."""
    restore = _setup_users()
    try:
        text = handlers._my_status_text(123, "Saiful")
        for label in ("User ID", "Account Status", "Plan", "All-time",
                      "Win rate", "Bonus credits", "Referrals", "Contact"):
            assert _row_for(text, label) is not None, (label, text)
        for label in ("AI Signal", "Market Live", "Payouts",
                      "Candle Scan", "Trend Scan", "Backtest Lab",
                      "Signal Formatter", "Auto Live",
                      "Futures Signal OTC", "Checker"):
            assert _row_for(text, label) is not None, (label, text)
        assert "Official Website" not in text, text
        assert database.get_al_wl(123) == (0, 0, 0)
        row = _row_for(text, "All-time")
        assert "✅ 0 · ❌ 0 · ➖ 0" in row, row
        wr = _row_for(text, "Win rate")
        assert "—" in wr and "▱▱▱▱▱▱▱▱▱▱" in wr, wr
        database.record_al_result(123, "WIN")
        database.record_al_result(123, "WIN_MTG1")
        database.record_al_result(123, "LOSS")
        database.record_al_result(123, "DOJI")
        database.record_al_result(123, "BOGUS")
        assert database.get_al_wl(123) == (2, 1, 1), database.get_al_wl(123)
        text = handlers._my_status_text(123, "Saiful")
        row = _row_for(text, "All-time")
        assert "✅ 2 · ❌ 1 · ➖ 1" in row, row
        wr = _row_for(text, "Win rate")
        # 2/3 = 66% -> 7 filled squares.
        assert "66%" in wr and "▰▰▰▰▰▰▰▱▱▱" in wr, wr
        print("  all 18 rows; fresh 0/0/0 '—'; after results 2/1/1, 66%, 7 squares")
        print("  (e) PASS")
    finally:
        restore()


def test_f_admin_one_quote_no_usage():
    """(f) Admin exemption: the owner is NOT premium in the DB,
    yet My Status shows ONE quote only (My Profile) and NO
    usage section at all (no TODAY'S USAGE, no used/limit
    rows) — and uses are never counted."""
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
        assert text.count("<blockquote>") == 1, text
        assert text.count("</blockquote>") == 1, text
        blocks = _BLOCK_RE.findall(text)
        assert len(blocks) == 1, (len(blocks), text)
        assert "MY PROFILE — OWNER" in blocks[0], blocks[0]
        assert len(_quote_rows(blocks[0])) == 9, _quote_rows(blocks[0])
        print("  admin: 1 quote, no usage section, uses never counted")
        print("  (f) PASS")
    finally:
        config_mod.ADMIN_USER_IDS = old_admins
        restore()


def test_g_real_usage_counts_and_premium():
    """(g) Usage counts are REAL (owner clarification 2026-12-03
    07:09): fresh user 0/3 + 0/30 min + 0/∞; after 2 recorded
    AI Signal uses the row shows 2/3 (not 0/3), after 5 Auto
    Live minutes 5/30 min. Premium user is unlimited: every
    usage row shows ∞, header rows say PREMIUM with the plan
    + until date."""
    restore = _setup_users()
    try:
        text = handlers._my_status_text(123, "freeuser")
        for label, want in (
                ("AI Signal", "0 / 3"), ("Market Live", "0 / 3"),
                ("Payouts", "0 / 3"), ("Candle Scan", "0 / 3"),
                ("Trend Scan", "0 / 3"), ("Backtest Lab", "0 / 3"),
                ("Signal Formatter", "0 / 3"),
                ("Auto Live", "0 / 30 min"),
                ("Futures Signal OTC", "0 / ∞"),
                ("Checker", "0 / ∞")):
            row = _row_for(text, label)
            assert row is not None and want in row, (label, want, row)
        handlers._free_feature_use(123, "ai_signal")
        handlers._free_feature_use(123, "ai_signal")
        database.increment_usage(123, "auto_live",
                                 handlers._today_date_str(), 5)
        text = handlers._my_status_text(123, "freeuser")
        assert "2 / 3" in _row_for(text, "AI Signal"), text
        assert "5 / 30 min" in _row_for(text, "Auto Live"), text
        database.grant_premium(124, days=30)
        assert database.is_premium(124) is True
        text = handlers._my_status_text(124, "premuser")
        assert "PREMIUM" in _row_for(text, "Account Status"), text
        assert "Premium — until" in _row_for(text, "Plan"), text
        for label in ("AI Signal", "Market Live", "Payouts",
                      "Candle Scan", "Trend Scan", "Backtest Lab",
                      "Signal Formatter", "Auto Live",
                      "Futures Signal OTC", "Checker"):
            row = _row_for(text, label)
            assert row is not None and "∞" in row, (label, row)
            assert "/ 3" not in row and "/ 30 min" not in row, (label, row)
        print("  fresh 0/3 + 0/30 min + 0/∞; after uses 2/3 + 5/30 min; premium all ∞")
        print("  (g) PASS")
    finally:
        restore()


def test_h_shared_vertical_column():
    """(h) The vertical │ divider sits at the SAME character
    column in BOTH sections (owner refinement 2026-12-03
    12:20): one straight line, not two lines at different x.
    The column is set by the longest label across BOTH
    sections ("Futures Signal OTC", 18) — label padded to 18
    + one space, so │ is at index 19 of every <code> segment.
    Every row: label LEFT of │ (no leading space — labels
    pushed left), value RIGHT of │. The admin's single quote
    uses the same column, so it matches the free view."""
    restore = _setup_users()
    try:
        text = handlers._my_status_text(123, "Saiful")
        blocks = _BLOCK_RE.findall(text)
        assert len(blocks) == 2, (len(blocks), text)
        want = len("Futures Signal OTC") + 1
        seen = []
        for inner in blocks:
            for line in _quote_rows(inner)[1:]:
                codes = _CODE_RE.findall(line)
                assert len(codes) == 1, f"row without one <code>: {line!r}"
                content = codes[0]
                assert "│" in content, f"row without │: {line!r}"
                col = content.index("│")
                assert col == want, (f"│ at {col}, want {want}: {line!r}")
                label, value = content.split("│", 1)
                assert label and label[0] != " ", f"label not left: {line!r}"
                assert label.rstrip() == label.strip(), line
                assert value.strip(), f"no value right of │: {line!r}"
                seen.append(col)
        assert len(seen) == 18, (len(seen), text)
        assert len(set(seen)) == 1, f"│ columns differ: {set(seen)}"
        # Admin (one quote only) shares the same column.
        old_admins = config_mod.ADMIN_USER_IDS
        try:
            config_mod.ADMIN_USER_IDS = {999}
            atext = handlers._my_status_text(999, "owner")
            ablocks = _BLOCK_RE.findall(atext)
            assert len(ablocks) == 1, (len(ablocks), atext)
            for line in _quote_rows(ablocks[0])[1:]:
                content = _CODE_RE.findall(line)[0]
                assert content.index("│") == want, line
        finally:
            config_mod.ADMIN_USER_IDS = old_admins
        print(f"  │ at column {want} in all 18 rows + admin quote; labels left, values right")
        print("  (h) PASS")
    finally:
        restore()


def main():
    tests = [
        ("(a) two quotes free / one admin", test_a_two_blockquotes_free_one_admin),
        ("(b) no per-row blockquotes", test_b_no_per_row_blockquotes),
        ("(c) premium emoji inside quotes", test_c_premium_emoji_inside_quotes),
        ("(d) divider between rows", test_d_divider_between_rows),
        ("(e) all rows + all-time draws", test_e_all_rows_and_all_time_draws),
        ("(f) admin one quote no usage", test_f_admin_one_quote_no_usage),
        ("(g) real counts + premium ∞", test_g_real_usage_counts_and_premium),
        ("(h) shared vertical column", test_h_shared_vertical_column),
    ]
    failed = 0
    for name, fn in tests:
        print(f"Fix 72 {name} ...")
        try:
            fn()
        except AssertionError as exc:
            failed += 1
            print(f"  FAIL: {exc}")
    print(f"\nFix 72: {len(tests) - failed}/{len(tests)} passed")
    return 1 if failed else 0


if __name__ == "__main__":
    raise SystemExit(main())
