"""Fix 51 — Auto Live SIGNAL caption: ONE blank line after the
header, before the Pair line (the owner, 2026-11-30, after seeing
the live 17:29 USDDZD-OTC signal: the header and the fields were
stuck together with no gap) — PLUS one premium emoji after every
field line (the owner, 2026-11-30 17:32: beside the field texts
there were no premium emojis).

Run: python tests/test_fix_51.py

The caption must be (Fix 89, 2026-12-05, supersedes Fix 51's
"blank line ONLY after the header" rule — now there is ONE
blank line between EVERY line, plus a Confidence line and a
final @LittleMatrix line):
  <b>{premium diamond} — AUTO LIVE SIGNAL • QUOTEX — {premium diamond}</b>
  (blank line)
  Pair: {asset} {chart}
  (blank line)
  Direction: {direction} {up for CALL / down for PUT}
  (blank line)
  Time: {hhmm} (UTC+6 Dhaka) {hourglass}
  (blank line)
  Timeframe: M1 {lightning}
  (blank line)
  Martingale: MTG1 (or "—") {refresh}
  (blank line)
  Confidence : {whole percent}% {star}   (only when confidence given)
  (blank line)
  @LittleMatrix {crown}

These tests FAIL on the old captions — the Fix 50 one (no blank
line, no per-line emoji) and the Fix 51 one (blank line only
after the header, no Confidence / @LittleMatrix lines) — and
PASS on the new one. The header (bold, premium diamond), the
Time line (UTC+6 Dhaka) and all other lines are unchanged; the
result caption and the 5-signal summary are untouched.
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
    """a) Fix 89: exactly one blank line between EVERY line —
    header/Pair, Pair/Direction, ..., Martingale/@LittleMatrix
    (the Fix 51 rule — blank line ONLY after the header — is
    superseded)."""
    cap = format_signal_caption("USDDZD_otc", "17:29", "CALL", mtg1=True)
    # The gap is a double newline right after the header line.
    assert "</b>\n\nPair:" in cap, cap
    lines = cap.split("\n")
    assert len(lines) == 13, lines  # no confidence passed
    assert lines[0].endswith("</b>"), lines[0]
    assert lines[1] == "", lines
    assert lines[2].startswith("Pair: USDDZD-OTC "), lines[2]
    assert lines[3] == "", lines
    assert lines[4].startswith("Direction: CALL "), lines[4]
    assert lines[5] == "", lines
    assert lines[6].startswith("Time: 17:29 (UTC+6 Dhaka) "), lines[6]
    assert lines[7] == "", lines
    assert lines[8].startswith("Timeframe: M1 "), lines[8]
    assert lines[9] == "", lines
    assert lines[10].startswith("Martingale: MTG1 "), lines[10]
    assert lines[11] == "", lines
    assert lines[12].startswith("@LittleMatrix "), lines[12]
    # Blank lines sit between every line now (Fix 89), not only
    # after the header.
    assert lines.count("") == 6, lines
    print("PASS a) blank line between every line, fields unchanged")


def test_blank_line_non_mtg1_too():
    """The blank lines are there for the non-MTG1 branch as well."""
    cap = format_signal_caption("EURUSD_otc", "10:05", "PUT", mtg1=False)
    assert "</b>\n\nPair:" in cap, cap
    lines = cap.split("\n")
    assert lines[1] == "" and lines[10].startswith("Martingale: — "), lines
    assert lines.count("") == 6, lines
    print("PASS b) blank lines between every line (non-MTG1 branch too)")


def test_every_field_line_ends_with_premium_emoji():
    """c) Every non-blank line after the header ends with ONE
    <tg-emoji> tag — the right premium emoji for that field.
    Confidence gets the star; @LittleMatrix gets the crown."""
    cap = format_signal_caption("USDDZD_otc", "17:29", "CALL", mtg1=True,
                                confidence=0.88)
    lines = cap.split("\n")
    assert len(lines) == 15, lines
    assert lines[2].endswith(pe("chart")), lines[2]       # Pair
    assert lines[4].endswith(pe("up")), lines[4]          # CALL -> up
    assert lines[6].endswith(pe("hourglass")), lines[6]   # Time
    assert lines[8].endswith(pe("lightning")), lines[8]   # Timeframe
    assert lines[10].endswith(pe("refresh")), lines[10]   # Martingale
    assert lines[12].endswith(pe("star")), lines[12]      # Confidence
    assert lines[14].endswith(pe("crown")), lines[14]     # @LittleMatrix
    for ln in lines:
        if ln == "" or ln.startswith("<b>"):
            continue
        assert ln.endswith("</tg-emoji>"), ln
        assert ln.count("<tg-emoji") == 1, ln  # exactly one per line
    # PUT gets the down arrow instead of up.
    cap2 = format_signal_caption("EURUSD_otc", "10:05", "PUT", mtg1=False)
    lines2 = cap2.split("\n")
    assert lines2[4].endswith(pe("down")), lines2[4]
    assert lines2[10].endswith(pe("refresh")), lines2[10]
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
