"""Fix 69 (the owner, 2026-12-03 07:11): My Status as TEXT with
animated premium emojis — NO table, NO monospace, NO <pre>.

The owner first picked the image route (07:03), then CANCELLED
it: premium emoji only ANIMATE (move) in a real Telegram text
message — in a static image they would be frozen. He wants the
movement more than the table borders ("Text চাই (emoji move
করবে, table border থাকবে না)"). This file replaces the image
version of tests/test_fix_69.py (and the deleted
tests/test_fix_68.py, whose behaviour coverage moved here).

Layout: a clean list, one row per line —
{premium emoji} <b>Label</b>: value. Header "MY PROFILE —
NAME", an em-dash divider, then User ID, Account Status, Plan,
All-time wins · losses · draws (THREE numbers), Win rate % +
▰/▱ squares, Bonus credits (MATRIX coins), Referrals, Contact
@LittleMatrix; then a TODAY'S USAGE section with one line per
feature and REAL used/limit counts. Admin sees NO usage
section. Premium users see ∞ limits.

The ▰/▱ win-rate squares are text chars, not emoji. The ✅ ❌ ➖
inside the All-time value stay plain Unicode (the Checker
convention) — each row's own pe() icon is what animates.

Run: .venv-test/bin/python tests/test_fix_69.py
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

# Box-drawing Unicode block U+2500–U+257F — forbidden in the
# Fix 69 text output (no table borders, no monospace grid).
_BOX_RE = re.compile(r"[\u2500-\u257f]")
_TAG_RE = re.compile(r'<tg-emoji emoji-id="(\d+)">(.+?)</tg-emoji>')


def _row_for(text, label):
    """The output line containing `label`, or None."""
    for line in text.split("\n"):
        if label in line:
            return line
    return None


def test_a_no_pre_no_box():
    """(a) The output has NO <pre> and NO box-drawing chars
    (U+2500–U+257F) — no table, no monospace grid. The header
    names the user and the em-dash divider is present."""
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
        print("  (a) PASS")
    finally:
        restore()


def test_b_every_row_premium_emoji():
    """(b) EVERY row carries a REAL <tg-emoji> tag with a valid
    ID from PREMIUM_EMOJI — header, all 8 profile rows, the
    TODAY'S USAGE heading and all 10 usage rows. Only the
    divider line (no row) has no tag."""
    restore = _setup_users()
    try:
        text = handlers._my_status_text(123, "Saiful")
        real_ids = {v[0] for v in PREMIUM_EMOJI.values()}
        lines = [ln for ln in text.split("\n") if ln.strip()]
        assert len(lines) == 21, (len(lines), text)  # header + divider + 8 profile rows + heading + 10 usage rows (blank line filtered)
        for line in lines:
            if line.startswith("—"):
                continue  # the divider line is not a row
            tags = _TAG_RE.findall(line)
            assert tags, f"row without a premium emoji tag: {line!r}"
            for emoji_id, _fb in tags:
                assert emoji_id in real_ids, f"unknown emoji id {emoji_id}"
        print(f"  all {len(lines) - 1} rows carry real premium tags")
        print("  (b) PASS")
    finally:
        restore()


def test_c_real_usage_counts():
    """(c) Usage counts are REAL (owner clarification 2026-12-03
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
        print("  (c) PASS")
    finally:
        restore()


def test_d_premium_unlimited():
    """(d) Premium user is unlimited: every usage row shows ∞,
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
        print("  (d) PASS")
    finally:
        restore()


def test_e_admin_no_usage_section():
    """(e) Admin exemption: the owner is NOT premium in the DB,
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
        print("  admin: no usage section, uses never counted")
        print("  (e) PASS")
    finally:
        config_mod.ADMIN_USER_IDS = old_admins
        restore()


def test_f_all_time_draws():
    """(f) All-time shows THREE numbers incl. draws: WIN +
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
        print("  (f) PASS")
    finally:
        restore()


def main():
    tests = [
        ("(a) no <pre>, no box chars", test_a_no_pre_no_box),
        ("(b) every row premium emoji", test_b_every_row_premium_emoji),
        ("(c) real usage counts", test_c_real_usage_counts),
        ("(d) premium unlimited", test_d_premium_unlimited),
        ("(e) admin no usage section", test_e_admin_no_usage_section),
        ("(f) all-time draws", test_f_all_time_draws),
    ]
    failed = 0
    for name, fn in tests:
        print(f"Fix 69 {name} ...")
        try:
            fn()
        except AssertionError as exc:
            failed += 1
            print(f"  FAIL: {exc}")
    print(f"\nFix 69: {len(tests) - failed}/{len(tests)} passed")
    return 1 if failed else 0


if __name__ == "__main__":
    raise SystemExit(main())
