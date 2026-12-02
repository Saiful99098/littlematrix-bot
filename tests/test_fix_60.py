"""Fix 60 (the owner, 2026-12-02).

Run: python tests/test_fix_60.py

Fix 60 — Backtest Lab pasted header shows plain Unicode emojis.
When the owner copies an FS result from Telegram and pastes it
into Backtest Lab, Telegram's copy turns the custom premium
emojis into their Unicode fallback chars (💎⚡🔥...). The bot
echoes the pasted header verbatim (Fix 37), so the header showed
plain Unicode while only the bot-generated Filtered summary
(Fix 59, pe('check')) showed premium. The header's known
fallback chars are now restored to their pe() tags before
echoing (bot/premium_emoji.py restore_premium_emojis, called in
handlers._compose_backtest_result AFTER html.escape, so the tags
survive as HTML). The header already sits OUTSIDE the <code>
block (Fix 59) and the message is sent with parse_mode HTML, so
the tags render. Only the 10 keys the FS header uses
(_futures_template_head, plus 'check'); emojis with no premium
match (🇧🇩 🤪 ➕ 👇 🖥 ...) are left exactly as pasted. Kept
lines stay byte-identical inside <code> (Fix 37) and the
Filtered summary is untouched (Fix 59).

Covered here:
a) End to end (Whiteout + full-emoji header): every header emoji
   becomes its pe() tag; no raw fallback char is left in the
   header outside the tags; kept line byte-identical inside
   <code>; Filtered summary unchanged (pe('check')).
b) Variation-selector forms convert end to end (⚡️ ⭐️ ⚠️ ➡️)
   and in the unit check (bare ⚠ ➡ too).
c) No-premium-match emojis (🇧🇩 🤪 ➕ 👇 🖥) are left untouched.
d) Unit check: restore_premium_emojis maps every one of the 10
   keys (bare + FE0F forms) to exactly pe(key); plain text and
   empty input pass through unchanged.
e) Header NOT inside any <code> block; no <tg-emoji> inside
   the code body.
f) A header with no emojis passes through unchanged.
"""
from __future__ import annotations

import re
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
sys.path.insert(0, str(Path(__file__).resolve().parent))

from tests.test_fix_37 import (  # noqa: E402
    HEADER, _drive_backtest, _setup_flow, _teardown_flow)
from tests.test_fixes_13_21 import FakeContext, FakeQuery  # noqa: E402
from tests.test_fixes_29_30 import _seed_bw_days  # noqa: E402
from tests.test_multiselect import _tmp_db  # noqa: E402

from bot.premium_emoji import (  # noqa: E402
    PREMIUM_EMOJI, pe, restore_premium_emojis)

# A pasted FS header exactly as Telegram's copy leaves it: the
# custom emojis are their Unicode fallback chars.
HEADER_EMOJI = (
    "💎⚡• FUTURE SIGNALS — WHITEOUT FS 🔥\n\n"
    "━━━━━━━━━━━━━━━\n\n"
    "✨02.12.2026⭐\n\n"
    "⏳TIMEZONE: UTC/GMT +6:00 [DHAKA, BANGLADESH]\n\n"
    "⚠️Filtered OTC Pairs — Avoid Below 80% & Doji Candles\n\n"
    "🔴 MTG 1 STEP\n\n"
    "➡️1 MINUTES:\n\n"
    " 🔥 BLUE FISH PRIME 🔥"
)

HEADER_KEYS = ("diamond", "lightning", "fire", "sparkle", "star",
               "hourglass", "warning", "red", "next", "check")
_VS16 = "\ufe0f"
_TAG_RE = re.compile(r'<tg-emoji emoji-id="\d+">.*?</tg-emoji>',
                     re.DOTALL)


def _header_part(result):
    """The part of the result before the <code> block."""
    assert "<code>" in result, result
    return result.split("<code>")[0]


def _code_part(result):
    code_start = result.index("<code>")
    code_end = result.index("</code>")
    return result[code_start:code_end]


def _no_raw_fallbacks(header_html):
    """No fallback char left outside the <tg-emoji> tags."""
    stripped = _TAG_RE.sub("", header_html)
    for key in HEADER_KEYS:
        fb = PREMIUM_EMOJI[key][1]
        assert fb not in stripped, (key, stripped)
        assert fb + _VS16 not in stripped, (key, stripped)
        assert fb.rstrip(_VS16) not in stripped, (key, stripped)


# ---- a) end to end: full-emoji header converts ----

def test_fix60_header_emojis_restored():
    """a) Whiteout, 4 days, 70%, full-emoji header + 11:02 (kept)
    + 11:12 (dropped): every header emoji becomes its pe() tag,
    no raw fallback char left in the header outside the tags,
    the kept line is byte-identical inside <code>, the Filtered
    summary is unchanged with pe('check')."""
    db, tmp = _tmp_db()
    _seed_bw_days(db)
    restore, restore_users, old_admins = _setup_flow(db)
    try:
        ctx = FakeContext()
        q = FakeQuery("menu_backtest")
        paste = (HEADER_EMOJI + "\nBTCUSD-OTC,11:02 M1\n"
                 "BTCUSD-OTC,11:12 M1")
        result = _drive_backtest(ctx, q, "WHITEOUT", paste, 4, 70)
        head = _header_part(result)
        for key in HEADER_KEYS:
            if key != "check":
                assert pe(key) in head, (key, result)
        _no_raw_fallbacks(head)
        code = _code_part(result)
        assert code == "<code>BTCUSD-OTC,11:02 M1", result
        assert "BTCUSD-OTC,11:12 M1" not in result, result
        assert "<tg-emoji" not in code, result
        assert pe("check") in result, result
        assert "Filtered: 1/2 kept" in result, result
        assert "(Whiteout, 4 days, win >= 70%)" in result, result
    finally:
        _teardown_flow(restore, restore_users, old_admins)
        tmp.cleanup()
    print("PASS Fix 60a) header emojis restored to pe() tags; "
          "kept line byte-identical; summary unchanged")


# ---- b) variation-selector forms convert ----

def test_fix60_variation_selectors():
    """b) Header with the FE0F forms Telegram's copy produces
    (⚡️ ⭐️ ⚠️ ➡️) converts end to end; the unit check also
    covers the bare ⚠ / ➡ forms."""
    db, tmp = _tmp_db()
    _seed_bw_days(db)
    restore, restore_users, old_admins = _setup_flow(db)
    try:
        ctx = FakeContext()
        q = FakeQuery("menu_backtest")
        header_vs = (
            "💎⚡️• FUTURE SIGNALS — WHITEOUT FS 🔥\n\n"
            "✨02.12.2026⭐️\n\n"
            "⏳TIMEZONE: UTC/GMT +6:00 [DHAKA, BANGLADESH]\n\n"
            "⚠️Filtered OTC Pairs — Avoid Below 80% & Doji Candles\n\n"
            "🔴 MTG 1 STEP\n\n"
            "➡️1 MINUTES:\n\n"
            " 🔥 BLUE FISH PRIME 🔥"
        )
        paste = header_vs + "\nBTCUSD-OTC,11:02 M1"
        result = _drive_backtest(ctx, q, "WHITEOUT", paste, 4, 70)
        head = _header_part(result)
        for key in ("diamond", "lightning", "fire", "sparkle",
                    "star", "hourglass", "warning", "red", "next"):
            assert pe(key) in head, (key, result)
        _no_raw_fallbacks(head)
        assert _VS16 not in head.replace(
            pe("warning"), "").replace(pe("next"), ""), result
    finally:
        _teardown_flow(restore, restore_users, old_admins)
        tmp.cleanup()
    print("PASS Fix 60b) FE0F variation-selector forms convert")


# ---- c) no-premium-match emojis untouched ----

def test_fix60_no_premium_match_untouched():
    """c) Emojis with no premium match (🇧🇩 🤪 ➕ 👇 🖥) stay
    exactly as pasted in the echoed header."""
    db, tmp = _tmp_db()
    _seed_bw_days(db)
    restore, restore_users, old_admins = _setup_flow(db)
    try:
        ctx = FakeContext()
        q = FakeQuery("menu_backtest")
        header_mixed = (
            "💎⚡• FUTURE SIGNALS — WHITEOUT FS 🔥 🇧🇩\n\n"
            "✨02.12.2026⭐ 🤪\n\n"
            "➕ MTG 1 STEP 👇 🖥"
        )
        paste = header_mixed + "\nBTCUSD-OTC,11:02 M1"
        result = _drive_backtest(ctx, q, "WHITEOUT", paste, 4, 70)
        head = _header_part(result)
        for ch in ("🇧🇩", "🤪", "➕", "👇", "🖥"):
            assert ch in head, (ch, result)
        assert pe("diamond") in head and pe("fire") in head, result
    finally:
        _teardown_flow(restore, restore_users, old_admins)
        tmp.cleanup()
    print("PASS Fix 60c) no-premium-match emojis left untouched")


# ---- d) unit check on restore_premium_emojis ----

def test_fix60_restore_unit():
    """d) restore_premium_emojis maps every one of the 10 keys
    (bare + FE0F forms) to exactly pe(key); plain text, text
    with no-match emojis, and empty input pass through
    unchanged."""
    for key in HEADER_KEYS:
        fb = PREMIUM_EMOJI[key][1]
        for form in {fb, fb + _VS16, fb.rstrip(_VS16)}:
            assert restore_premium_emojis(form) == pe(key), (key, form)
    assert restore_premium_emojis("plain text, no emojis") == (
        "plain text, no emojis")
    assert restore_premium_emojis("🇧🇩 🤪 ➕ 👇 🖥") == "🇧🇩 🤪 ➕ 👇 🖥"
    assert restore_premium_emojis("") == ""
    assert restore_premium_emojis("BTCUSD-OTC,09:02 M1 CALL") == (
        "BTCUSD-OTC,09:02 M1 CALL")
    mixed = restore_premium_emojis("💎 and ⚡️ and ⭐️ end")
    assert mixed == (f"{pe('diamond')} and {pe('lightning')} and "
                     f"{pe('star')} end"), mixed
    print("PASS Fix 60d) restore_premium_emojis: all 10 keys, "
          "both forms; no-match text unchanged")


# ---- e) header NOT inside <code> ----

def test_fix60_header_outside_code():
    """e) The restored header (with its <tg-emoji> tags) sits
    BEFORE the <code> block; no <tg-emoji> tag is inside the
    code body — a tag inside <code> would render literally."""
    db, tmp = _tmp_db()
    _seed_bw_days(db)
    restore, restore_users, old_admins = _setup_flow(db)
    try:
        ctx = FakeContext()
        q = FakeQuery("menu_backtest")
        paste = (HEADER_EMOJI + "\nBTCUSD-OTC,11:02 M1\n"
                 "BTCUSD-OTC,11:12 M1")
        result = _drive_backtest(ctx, q, "WHITEOUT", paste, 4, 70)
        code_start = result.index("<code>")
        first_tag = result.index("<tg-emoji")
        assert first_tag < code_start, result
        assert "<tg-emoji" not in _code_part(result), result
        assert result.index(pe("check")) > result.index("</code>"), \
            result
    finally:
        _teardown_flow(restore, restore_users, old_admins)
        tmp.cleanup()
    print("PASS Fix 60e) header (with tags) outside <code>; "
          "no tag inside the code body")


# ---- f) header with no emojis unchanged ----

def test_fix60_plain_header_unchanged():
    """f) A header with no emojis passes through unchanged
    (the Fix 37 verbatim rule still holds for plain text)."""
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
        assert pe("check") in result, result
        assert "Filtered: 1/2 kept" in result, result
    finally:
        _teardown_flow(restore, restore_users, old_admins)
        tmp.cleanup()
    print("PASS Fix 60f) plain header passes through unchanged")


def main():
    test_fix60_header_emojis_restored()
    test_fix60_variation_selectors()
    test_fix60_no_premium_match_untouched()
    test_fix60_restore_unit()
    test_fix60_header_outside_code()
    test_fix60_plain_header_unchanged()
    print("ALL FIX 60 TESTS PASSED")


if __name__ == "__main__":
    main()
