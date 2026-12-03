"""Fix 70 (the owner, 2026-12-03 09:00, confirmed 10:10, PRIORITY
#1): My Status as a BOXED table — EACH row in its OWN separate
bordered box/bar, Brazilian screenshot style. Implementation:
EACH row in its OWN <blockquote>...</blockquote> (one bordered
bar per row: 8 profile rows + 10 usage rows); section headings
("MY PROFILE — NAME", "TODAY'S USAGE") stay plain lines OUTSIDE
the blocks. A single blockquote wrapping the whole message is
BAD — rejected by the owner 09:02, never build it.

Premium emoji (list item #2, non-negotiable): ALL premium
emojis inside the boxes MUST be there — not one missed. Every
row's premium emoji is a REAL pe() <tg-emoji> tag INSIDE its
blockquote (<tg-emoji> does NOT render inside <pre> — the Fix
68 lesson — but DOES render inside <blockquote>, which is why
this layout is used).

Content = the Fix 69 text rows, UNCHANGED. This file replaces
tests/test_fix_69.py (deleted — same precedent as Fix 69
deleting test_fix_68.py); the Fix 69 behaviour coverage (real
counts, premium ∞, admin no usage, all-time draws) moved here.

Run: .venv-test/bin/python tests/test_fix_70.py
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
# borders, no monospace grid — the rows are blockquotes now).
_BOX_RE = re.compile(r"[\u2500-\u257f]")
_TAG_RE = re.compile(r'<tg-emoji emoji-id="(\d+)">(.+?)</tg-emoji>')
_BLOCK_RE = re.compile(r"<blockquote>(.*?)</blockquote>", re.DOTALL)


def _row_for(text, label):
    """The output line containing `label`, or None."""
    for line in text.split("\n"):
        if label in line:
            return line
    return None


def test_a_one_blockquote_per_row():
    """(a) ONE <blockquote> per row: 18 open/close pairs for a
    free user (8 profile + 10 usage). NO single blockquote
    wrapping the whole message — the text does not start with
    <blockquote>, no blockquote spans a newline (each row is
    its own one-line bar), and the two section headings sit
    OUTSIDE any blockquote."""
    restore = _setup_users()
    try:
        text = handlers._my_status_text(123, "Saiful")
        assert text.count("<blockquote>") == 18, text
        assert text.count("</blockquote>") == 18, text
        assert not text.lstrip().startswith("<blockquote>"), text
        # (The message legitimately ENDS with a blockquote — the
        # last usage row is a box. The wrapping-card proof is the
        # start check + the 18 separate one-line pairs below.)
        blocks = _BLOCK_RE.findall(text)
        assert len(blocks) == 18, (len(blocks), text)
        for inner in blocks:
            assert "\n" not in inner, f"blockquote spans lines: {inner!r}"
        assert "MY PROFILE — SAIFUL" in text, text
        assert "MY PROFILE" not in "".join(blocks), "header inside a box"
        assert "TODAY'S USAGE" in text, text
        assert "TODAY'S USAGE" not in "".join(blocks), \
            "usage heading inside a box"
        print("  18 one-line blockquotes; headings outside; no wrapping card")
        print("  (a) PASS")
    finally:
        restore()


def test_b_premium_emoji_inside_boxes():
    """(b) EVERY row's premium emoji is a REAL <tg-emoji> tag
    with a valid ID from PREMIUM_EMOJI, INSIDE its blockquote —
    not one missed. The header and the TODAY'S USAGE heading
    also still carry their tags (outside the boxes, as headings)."""
    restore = _setup_users()
    try:
        text = handlers._my_status_text(123, "Saiful")
        real_ids = {v[0] for v in PREMIUM_EMOJI.values()}
        blocks = _BLOCK_RE.findall(text)
        assert len(blocks) == 18, (len(blocks), text)
        for inner in blocks:
            tags = _TAG_RE.findall(inner)
            assert tags, f"row without a premium emoji tag: {inner!r}"
            for emoji_id, _fb in tags:
                assert emoji_id in real_ids, f"unknown emoji id {emoji_id}"
        header = text.split("\n")[0]
        assert _TAG_RE.search(header), header
        usage_head = _row_for(text, "TODAY'S USAGE")
        assert usage_head is not None and _TAG_RE.search(usage_head), \
            usage_head
        print("  all 18 rows carry real premium tags inside their boxes")
        print("  (b) PASS")
    finally:
        restore()


def test_c_no_pre_no_box_all_rows():
    """(c) No <pre>, no box-drawing chars; header + divider +
    all 8 profile rows + usage heading + 10 usage rows present;
    no 'Official Website' row."""
    restore = _setup_users()
    try:
        text = handlers._my_status_text(123, "Saiful")
        assert "<pre>" not in text, text
        assert "</pre>" not in text, text
        assert not _BOX_RE.search(text), _BOX_RE.search(text).group(0)
        assert "MY PROFILE — SAIFUL" in text, text
        assert "————————————————" in text, text
        for label in ("User ID", "Account Status", "Plan", "All-time",
                      "Win rate", "Bonus credits", "Referrals", "Contact"):
            assert _row_for(text, label) is not None, (label, text)
        assert "TODAY'S USAGE" in text, text
        assert "Official Website" not in text, text
        print("  no <pre>, no box chars; header + divider + all rows")
        print("  (c) PASS")
    finally:
        restore()


def test_d_real_usage_counts():
    """(d) Usage counts are REAL (owner clarification 2026-12-03
    07:09): fresh user 0/3 + 0/30 min + 0/∞; after 2 recorded
    AI Signal uses the row shows 2/3 (not 0/3), after 5 Auto
    Live minutes 5/30 min."""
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
        print("  fresh 0/3 + 0/30 min + 0/∞; after uses 2/3 + 5/30 min")
        print("  (d) PASS")
    finally:
        restore()


def test_e_premium_unlimited():
    """(e) Premium user is unlimited: every usage row shows ∞,
    and the header rows say PREMIUM with the plan + until date."""
    restore = _setup_users()
    try:
        database.grant_premium(124, days=30)
        assert database.is_premium(124) is True
        text = handlers._my_status_text(124, "premuser")
        assert "PREMIUM" in _row_for(text, "Account Status"), text
        assert "Premium — until" in _row_for(text, "Plan"), text
        assert "TODAY'S USAGE" in text, text
        for label in ("AI Signal", "Market Live", "Payouts",
                      "Candle Scan", "Trend Scan", "Backtest Lab",
                      "Signal Formatter", "Auto Live",
                      "Futures Signal OTC", "Checker"):
            row = _row_for(text, label)
            assert row is not None and "∞" in row, (label, row)
            assert "/ 3" not in row and "/ 30 min" not in row, (label, row)
        print("  premium: every row ∞, Status PREMIUM, Plan with until date")
        print("  (e) PASS")
    finally:
        restore()


def test_f_admin_no_usage_section():
    """(f) Admin exemption: the owner is NOT premium in the DB,
    yet My Status shows NO usage section at all (no TODAY'S
    USAGE, no used/limit rows) — and uses are never counted.
    Admin text has only the 8 profile blockquotes."""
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
        assert text.count("<blockquote>") == 8, text
        print("  admin: no usage section, uses never counted, 8 boxes")
        print("  (f) PASS")
    finally:
        config_mod.ADMIN_USER_IDS = old_admins
        restore()


def test_g_all_time_draws():
    """(g) All-time shows THREE numbers incl. draws: WIN +
    WIN_MTG1 count as wins, LOSS as loss, DOJI as draw (Fix 69
    — the reference shows wins · losses · draws); BOGUS is not
    counted. Fresh user 0/0/0 with win rate '—'; after the
    results the row shows ✅ 2 · ❌ 1 · ➖ 1, 66%, 7 squares."""
    restore = _setup_users()
    try:
        assert database.get_al_wl(123) == (0, 0, 0)
        text = handlers._my_status_text(123, "freeuser")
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
        text = handlers._my_status_text(123, "freeuser")
        row = _row_for(text, "All-time")
        assert "✅ 2 · ❌ 1 · ➖ 1" in row, row
        wr = _row_for(text, "Win rate")
        # 2/3 = 66% -> 7 filled squares.
        assert "66%" in wr and "▰▰▰▰▰▰▰▱▱▱" in wr, wr
        print("  fresh 0/0/0 '—'; after WIN+WIN_MTG1+LOSS+DOJI: 2/1/1, 66%, 7 squares")
        print("  (g) PASS")
    finally:
        restore()


def main():
    tests = [
        ("(a) one blockquote per row", test_a_one_blockquote_per_row),
        ("(b) premium emoji inside boxes", test_b_premium_emoji_inside_boxes),
        ("(c) no <pre>, no box chars, all rows", test_c_no_pre_no_box_all_rows),
        ("(d) real usage counts", test_d_real_usage_counts),
        ("(e) premium unlimited", test_e_premium_unlimited),
        ("(f) admin no usage section", test_f_admin_no_usage_section),
        ("(g) all-time draws", test_g_all_time_draws),
    ]
    failed = 0
    for name, fn in tests:
        print(f"Fix 70 {name} ...")
        try:
            fn()
        except AssertionError as exc:
            failed += 1
            print(f"  FAIL: {exc}")
    print(f"\nFix 70: {len(tests) - failed}/{len(tests)} passed")
    return 1 if failed else 0


if __name__ == "__main__":
    raise SystemExit(main())
