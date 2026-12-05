"""Fix 50 — Auto Live SIGNAL caption, formatted: bold header with
premium diamonds, Pair / Direction / Time (UTC+6 Dhaka) /
Timeframe / Martingale (the owner, 2026-11-30).

Run: python tests/test_fix_50.py

a) format_signal_caption() returns the header, ONE blank line
   between EVERY line (Fix 89, 2026-12-05 — supersedes the
   Fix 50/51 7-line layout), then Pair / Direction / Time /
   Timeframe / Martingale: MTG1 when mtg1, "—" otherwise — plus
   a Confidence line when confidence is passed and a final
   @LittleMatrix line: thirteen lines without confidence,
   fifteen with, when split on "\n", in order, real values
   substituted.
b) The header line is bold (<b>...</b>) and holds the premium
   diamond emoji tag on both sides — no literal ◆ character.
c) The Time line ends with "(UTC+6 Dhaka)" and the caption has
   no "GMT" anywhere.
d) No Unicode emoji characters in the caption: after stripping the
   <tg-emoji> tags, only ASCII plus "•" and "—" remain.
e) The result caption and the 5-signal summary are UNCHANGED:
   _send_result still sends the old "{asset} — {hhmm} M1 {dir}
   {sticker}" caption (no header, no "AUTO LIVE SIGNAL" line),
   and _summary_text still has the old "Auto Live Signal" header.
"""
from __future__ import annotations

import asyncio
import re
import sys
from datetime import datetime
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
sys.path.insert(0, str(Path(__file__).resolve().parent))

from tests.test_auto_live import FakeBot, _tmp_candle_db  # noqa: E402
from bot import auto_live  # noqa: E402
from bot.auto_live import _send_result, _summary_text, format_signal_caption  # noqa: E402
from bot.candles_db import DHAKA  # noqa: E402
from bot.premium_emoji import pe  # noqa: E402

PNG_MAGIC = b"\x89PNG\r\n\x1a\n"

_EMOJI_RANGES = [
    (0x1F000, 0x1FAFF),  # emoticons, symbols, pictographs
    (0x2600, 0x27BF),    # misc symbols, dingbats
    (0x2B00, 0x2BFF),    # misc symbols and arrows
    (0x2190, 0x21FF),    # arrows
    (0x1F1E6, 0x1F1FF),  # regional indicators (flags)
    (0xFE0F, 0xFE0F),    # variation selector
    (0x200D, 0x200D),    # zero-width joiner
]


def _strip_premium_tags(text):
    """Remove <tg-emoji ...>...</tg-emoji> tags (premium emoji
    placeholders) so the remainder can be scanned for stray
    Unicode emojis."""
    return re.sub(r"<tg-emoji[^>]*>.*?</tg-emoji>", "", text)


def test_signal_caption_new_layout():
    """a) Fix 89 (2026-12-05) supersedes the Fix 50/51 7-line
    layout: ONE blank line between EVERY line, a Confidence line
    (label + whole percent + star) when confidence is given,
    and a final @LittleMatrix line with the premium crown.
    Without confidence: 13 lines; with confidence=0.88: 15."""
    cap = format_signal_caption("NZDCHF_otc", "16:37", "CALL", mtg1=True)
    lines = cap.split("\n")
    assert len(lines) == 13, lines
    assert lines[0].startswith("<b>") and lines[0].endswith("</b>"), lines[0]
    assert "AUTO LIVE SIGNAL" in lines[0] and "QUOTEX" in lines[0], lines[0]
    assert lines[1] == "", lines  # blank line after the header
    assert lines[2] == f"Pair: NZDCHF-OTC {pe('chart')}", lines[2]
    assert lines[3] == "", lines
    assert lines[4] == f"Direction: CALL {pe('up')}", lines[4]
    assert lines[5] == "", lines
    assert lines[6] == f"Time: 16:37 (UTC+6 Dhaka) {pe('hourglass')}", lines[6]
    assert lines[7] == "", lines
    assert lines[8] == f"Timeframe: M1 {pe('lightning')}", lines[8]
    assert lines[9] == "", lines
    assert lines[10] == f"Martingale: MTG1 {pe('refresh')}", lines[10]
    assert lines[11] == "", lines
    assert lines[12] == f"@LittleMatrix {pe('crown')}", lines[12]
    # With confidence: the Confidence line sits between
    # Martingale and @LittleMatrix, blank lines around it.
    cap_c = format_signal_caption("NZDCHF_otc", "16:37", "CALL", mtg1=True,
                                  confidence=0.88)
    lines_c = cap_c.split("\n")
    assert len(lines_c) == 15, lines_c
    assert lines_c[10] == f"Martingale: MTG1 {pe('refresh')}", lines_c[10]
    assert lines_c[11] == "", lines_c
    assert lines_c[12] == f"Confidence : 88% {pe('star')}", lines_c[12]
    assert lines_c[13] == "", lines_c
    assert lines_c[14] == f"@LittleMatrix {pe('crown')}", lines_c[14]
    # Non-MTG1 signal: no invented "MTG1"; PUT gets the down arrow.
    cap2 = format_signal_caption("BTCUSD_otc", "09:02", "PUT", mtg1=False)
    assert cap2.split("\n")[10] == f"Martingale: — {pe('refresh')}", cap2
    assert cap2.split("\n")[4] == f"Direction: PUT {pe('down')}", cap2
    assert cap2.split("\n")[2] == f"Pair: BTCUSD-OTC {pe('chart')}", cap2
    assert cap2.split("\n")[1] == "", cap2
    print("PASS a) signal caption is header + blank lines + fields + Confidence + @LittleMatrix, in order")


def test_header_bold_premium_diamond():
    """b) Bold header, premium diamond on both sides, no literal ◆."""
    cap = format_signal_caption("NZDCHF_otc", "16:37", "CALL", mtg1=True)
    header = cap.split("\n")[0]
    assert header.startswith("<b>") and header.endswith("</b>"), header
    assert header.count(pe("diamond")) == 2, header
    assert "◆" not in cap, cap  # U+25C6 must never appear literally
    assert "○" not in cap, cap  # not the Quotex Vip Bot design
    print("PASS b) header bold, premium diamond both sides, no literal ◆")


def test_time_utc6_no_gmt():
    """c) Time line holds "(UTC+6 Dhaka)" before its premium
    emoji; no "GMT" anywhere."""
    cap = format_signal_caption("NZDCHF_otc", "16:37", "CALL", mtg1=True)
    time_line = [ln for ln in cap.split("\n") if ln.startswith("Time:")][0]
    assert "(UTC+6 Dhaka)" in time_line, time_line
    assert time_line.endswith(pe("hourglass")), time_line
    assert "GMT" not in cap, cap
    print("PASS c) Time line is '(UTC+6 Dhaka)', no GMT")


def test_no_unicode_emoji():
    """d) After stripping the premium-emoji tags, only ASCII plus
    "•" and "—" remain — no Unicode emoji characters."""
    cap = format_signal_caption("NZDCHF_otc", "16:37", "CALL", mtg1=True)
    plain = _strip_premium_tags(cap)
    for ch in plain:
        o = ord(ch)
        assert o < 128 or ch in ("•", "—"), f"non-ASCII {ch!r} U+{o:04X}"
        for lo, hi in _EMOJI_RANGES:
            assert not (lo <= o <= hi), f"emoji char {ch!r} U+{o:04X}"
    assert "🔔" not in plain and "💎" not in plain, plain
    print("PASS d) no Unicode emoji outside the premium tags")


def test_result_and_summary_unchanged():
    """e) Result caption + 5-signal summary keep the old format."""
    # 5-signal summary: old header, old layout.
    entries = [{"asset": "BTCUSD_otc", "hhmm": f"12:0{m}", "direction": "CALL",
                "outcome": "WIN", "date": "2026-11-28"} for m in range(1, 6)]
    summary = _summary_text(entries)
    lines = summary.split("\n")
    assert "Auto Live Signal" in lines[2], lines
    assert lines[2].startswith("<tg-emoji"), lines
    assert "Accuracy: 5/5" in summary, summary
    assert "AUTO LIVE SIGNAL • QUOTEX" not in summary, summary
    # Result caption via _send_result with a FakeBot: old format,
    # no new header, no "AUTO LIVE SIGNAL" line.
    db = _tmp_candle_db()
    day = datetime(2026, 11, 28, 9, 0, tzinfo=DHAKA)
    from datetime import timedelta
    db.insert_candles("BTCUSD_otc", [{
        "ts": day + timedelta(minutes=i), "open": 100.0, "high": 100.3,
        "low": 99.9, "close": 100.2} for i in range(30)])
    bot = FakeBot()
    sig = {"uid": 123, "asset": "BTCUSD_otc",
           "minute": "2026-11-28 09:05", "direction": "CALL", "mtg1": False}
    asyncio.run(_send_result(
        bot, db, sig, "WIN", None,
        datetime(2026, 11, 28, 9, 6, 5, tzinfo=DHAKA)))
    assert len(bot.photos) == 1, bot.photos
    caption = bot.photos[0][2]
    assert caption.startswith("BTCUSD-OTC — 09:05 M1 CALL "), caption
    assert "AUTO LIVE SIGNAL" not in caption, caption
    assert "Pair:" not in caption and "Martingale:" not in caption, caption
    assert bot.photos[0][1][:8] == PNG_MAGIC, "result photo is not a PNG"
    print("PASS e) result caption + 5-signal summary unchanged")


if __name__ == "__main__":
    test_signal_caption_new_layout()
    test_header_bold_premium_diamond()
    test_time_utc6_no_gmt()
    test_no_unicode_emoji()
    test_result_and_summary_unchanged()
    print("ALL FIX 50 TESTS PASSED")
