"""Fix 51 — Auto Live SIGNAL caption: ONE blank line after the
header, before the Pair line (the owner, 2026-11-30, after seeing
the live 17:29 USDDZD-OTC signal: the header and the fields were
stuck together with no gap) — PLUS one premium emoji after every
field line (the owner, 2026-11-30 17:32: beside the field texts
there were no premium emojis).

Run: python tests/test_fix_51.py

The caption must be:
  <b>{premium diamond} — AUTO LIVE SIGNAL • QUOTEX — {premium diamond}</b>
  (blank line)
  Pair: {asset} {chart}
  Direction: {direction} {up for CALL / down for PUT}
  Time: {hhmm} (UTC+6 Dhaka) {hourglass}
  Timeframe: M1 {lightning}
  Martingale: MTG1 (or "—") {refresh}

These tests FAIL on the old captions — the Fix 50 one (no blank
line, no per-line emoji) — and PASS on the new one. The header
(bold, premium diamond), the Time line (UTC+6 Dhaka) and all
other lines are unchanged; the result caption and the 5-signal
summary are untouched.
"""
from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
sys.path.insert(0, str(Path(__file__).resolve().parent))

from bot.auto_live import format_signal_caption  # noqa: E402
from bot.premium_emoji import pe  # noqa: E402
from tests.test_fix_50 import _EMOJI_RANGES, _strip_premium_tags  # noqa: E402


def test_blank_line_after_header():
    """a) Exactly one blank line sits between the header and Pair."""
    cap = format_signal_caption("USDDZD_otc", "17:29", "CALL", mtg1=True)
    # The gap is a double newline right after the header line.
    assert "</b>\n\nPair:" in cap, cap
    lines = cap.split("\n")
    assert len(lines) == 7, lines
    assert lines[0].endswith("</b>"), lines[0]
    assert lines[1] == "", lines
    assert lines[2].startswith("Pair: USDDZD-OTC "), lines[2]
    assert lines[3].startswith("Direction: CALL "), lines[3]
    assert lines[4].startswith("Time: 17:29 (UTC+6 Dhaka) "), lines[4]
    assert lines[5].startswith("Timeframe: M1 "), lines[5]
    assert lines[6].startswith("Martingale: MTG1 "), lines[6]
    # No other blank lines: the gap is ONLY after the header.
    assert lines.count("") == 1, lines
    print("PASS a) blank line after header, fields unchanged")


def test_blank_line_non_mtg1_too():
    """The blank line is there for the non-MTG1 branch as well."""
    cap = format_signal_caption("EURUSD_otc", "10:05", "PUT", mtg1=False)
    assert "</b>\n\nPair:" in cap, cap
    lines = cap.split("\n")
    assert lines[1] == "" and lines[6].startswith("Martingale: — "), lines
    print("PASS b) blank line after header (non-MTG1 branch too)")


def test_every_field_line_ends_with_premium_emoji():
    """c) Every field line ends with ONE <tg-emoji> tag — the
    right premium emoji for that field."""
    cap = format_signal_caption("USDDZD_otc", "17:29", "CALL", mtg1=True)
    lines = cap.split("\n")
    assert lines[2].endswith(pe("chart")), lines[2]       # Pair
    assert lines[3].endswith(pe("up")), lines[3]          # CALL -> up
    assert lines[4].endswith(pe("hourglass")), lines[4]   # Time
    assert lines[5].endswith(pe("lightning")), lines[5]   # Timeframe
    assert lines[6].endswith(pe("refresh")), lines[6]     # Martingale
    for ln in lines[2:]:
        assert ln.endswith("</tg-emoji>"), ln
        assert ln.count("<tg-emoji") == 1, ln  # exactly one per line
    # PUT gets the down arrow instead of up.
    cap2 = format_signal_caption("EURUSD_otc", "10:05", "PUT", mtg1=False)
    lines2 = cap2.split("\n")
    assert lines2[3].endswith(pe("down")), lines2[3]
    assert lines2[6].endswith(pe("refresh")), lines2[6]
    print("PASS c) every field line ends with its premium emoji")


def test_no_unicode_emoji_after_stripping_tags():
    """d) After stripping the premium-emoji tags, only ASCII plus
    "•" and "—" remain — no Unicode emoji characters."""
    cap = format_signal_caption("USDDZD_otc", "17:29", "CALL", mtg1=True)
    plain = _strip_premium_tags(cap)
    for ch in plain:
        o = ord(ch)
        assert o < 128 or ch in ("•", "—"), f"non-ASCII {ch!r} U+{o:04X}"
        for lo, hi in _EMOJI_RANGES:
            assert not (lo <= o <= hi), f"emoji char {ch!r} U+{o:04X}"
    print("PASS d) no Unicode emoji outside the premium tags")


if __name__ == "__main__":
    test_blank_line_after_header()
    test_blank_line_non_mtg1_too()
    test_every_field_line_ends_with_premium_emoji()
    test_no_unicode_emoji_after_stripping_tags()
    print("ALL FIX 51 TESTS PASSED")
