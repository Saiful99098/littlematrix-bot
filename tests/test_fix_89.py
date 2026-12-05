"""Fix 89 (the owner, 2026-12-05): Auto Live SHADOW MODE for the
learned-score gate + the new signal caption format.

PART 1 — shadow mode (log only, NEVER block a signal):
(a) would_block True when a stored score < min_wr;
(b) False when score >= min_wr (best resolved setting first);
(c) False + score NULL when no learned row exists;
(d) NO record + no error when learning is not ready / toggle off;
(e) the helper never raises (DB error) and the tick still sends
    the signal in all cases.
PART 2 — caption (format_signal_caption ONLY; the RESULT caption
and the 5-signal summary are unchanged):
(f) ONE blank line between EVERY line;
(g) Confidence line present with a whole percent — exactly
    "Confidence : 88%" + pe("star") (the owner, 2026-12-05:
    the TEXT is label + percent only, no day breakdown; the
    star is the line's premium emoji like every other field);
(h) the username line is the last line, with a premium emoji;
(i) every field line ends with a premium emoji, no plain Unicode
    emoji anywhere; MTG1 and non-MTG1 variants;
(j) confidence omitted cleanly when None;
(k) history_win_rate mirrors the 4th AI check (and ai_next_signal
    still returns its 3-tuple, AI Signal behaviour unchanged).

Run: .venv-test/bin/python tests/test_fix_89.py
"""
from __future__ import annotations

import asyncio
import sys
from datetime import datetime, timedelta
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
sys.path.insert(0, str(Path(__file__).resolve().parent))

from test_auto_live import (  # noqa: E402
    FakeBot, _now_fn, _seed_bullish, _setup_users, _tmp_candle_db,
)
from test_fix_50 import _EMOJI_RANGES, _strip_premium_tags  # noqa: E402

from bot import auto_live, database, learning  # noqa: E402
from bot.auto_live import format_signal_caption  # noqa: E402
from bot.candles_db import DHAKA  # noqa: E402
from bot.premium_emoji import pe  # noqa: E402
from bot.signal_engine import ai_next_signal, history_win_rate  # noqa: E402


def _shadow_rows(db):
    """All auto_live_shadow rows as (sent_date, asset, minute,
    direction, score, min_wr, would_block)."""
    cur = db._execute(
        "SELECT sent_date, asset, minute, direction, score, min_wr, "
        "would_block FROM auto_live_shadow")
    return list(cur.fetchall())


def _store_score(db, asset, minute, direction, setting, score):
    db.upsert_learned_scores([{
        "asset": asset, "minute": minute, "direction": direction,
        "setting": setting, "m1_wr": score, "mtg1_wr": score,
        "score": score, "sample_days": 10,
        "live_wins": 0, "live_votes": 0,
        "updated_at": "2026-12-05 00:00:00"}])


def _set_learning(db, ready=True, enabled=True):
    db.set_state(learning.KEY_READY, "true" if ready else "false")
    db.set_state(learning.KEY_ENABLED, "true" if enabled else "false")


# ---- PART 2: caption ----------------------------------------------

def test_caption_blank_line_between_every_line():
    """f) ONE blank line between EVERY line (header, 5 fields,
    Confidence, username) — 8 text lines, 7 blank lines."""
    cap = format_signal_caption("BTCUSD_otc", "18:04", "CALL",
                                mtg1=True, confidence=0.88)
    lines = cap.split("\n")
    assert len(lines) == 15, lines
    text_lines = lines[0::2]
    assert text_lines[0].startswith("<b>") and text_lines[0].endswith("</b>"), lines
    assert text_lines[1].startswith("Pair: BTCUSD-OTC "), lines
    assert text_lines[2].startswith("Direction: CALL "), lines
    assert text_lines[3].startswith("Time: 18:04 (UTC+6 Dhaka) "), lines
    assert text_lines[4].startswith("Timeframe: M1 "), lines
    assert text_lines[5].startswith("Martingale: MTG1 "), lines
    assert text_lines[6] == f"Confidence : 88% {pe('star')}", lines
    assert text_lines[7].startswith("@LittleMatrix "), lines
    assert all(lines[i] == "" for i in range(1, 15, 2)), lines
    print("PASS f) caption: one blank line between every line")


def test_caption_confidence_whole_percent_and_username_last():
    """g+h) Confidence is a WHOLE percent (88%, not 88.0%), exactly
    "Confidence : 88%" + pe("star"); the username line is the
    last line, with a premium emoji."""
    cap = format_signal_caption("BTCUSD_otc", "18:04", "CALL",
                                mtg1=True, confidence=0.88)
    assert "Confidence : 88% " in cap, cap
    assert "88.0%" not in cap and "0.88" not in cap, cap
    # The Confidence line carries the star and NO day breakdown
    # (no "7/8 days", "last 8 days", or any day count).
    lines = cap.split("\n")
    assert lines[-1] == f"@LittleMatrix {pe('crown')}", lines
    conf_lines = [ln for ln in lines if ln.startswith("Confidence")]
    assert conf_lines == [f"Confidence : 88% {pe('star')}"], conf_lines
    # 0.875 rounds to a whole 88%.
    cap2 = format_signal_caption("BTCUSD_otc", "18:04", "PUT",
                                 mtg1=False, confidence=0.875)
    assert "Confidence : 88% " in cap2, cap2
    print("PASS g+h) caption: Confidence whole percent, @LittleMatrix last")


def test_caption_every_line_ends_with_premium_emoji():
    """i) Every field line ends with a premium emoji (tg-emoji tag)
    — Confidence too ("Confidence : 75%" + star). After stripping
    the tags only ASCII plus "•" and "—" remain — no plain
    Unicode emoji. MTG1 and non-MTG1 variants."""
    for mtg1, direction, dir_emoji in ((True, "CALL", "up"),
                                       (False, "PUT", "down")):
        cap = format_signal_caption("EURUSD_otc", "10:05", direction,
                                    mtg1=mtg1, confidence=0.75)
        lines = [ln for ln in cap.split("\n") if ln]
        assert len(lines) == 8, lines
        assert lines[1].endswith(pe("chart")), lines[1]
        assert lines[2].endswith(pe(dir_emoji)), lines[2]
        assert lines[3].endswith(pe("hourglass")), lines[3]
        assert lines[4].endswith(pe("lightning")), lines[4]
        assert lines[5].endswith(pe("refresh")), lines[5]
        assert lines[6].endswith(pe("star")), lines[6]
        assert lines[7].endswith(pe("crown")), lines[7]
        for ln in lines[1:]:
            assert ln.endswith("</tg-emoji>"), ln
            assert ln.count("<tg-emoji") == 1, ln
        assert ("Martingale: MTG1 " in cap) if mtg1 else \
            ("Martingale: — " in cap), cap
        plain = _strip_premium_tags(cap)
        for ch in plain:
            o = ord(ch)
            assert o < 128 or ch in ("•", "—"), f"non-ASCII {ch!r} U+{o:04X}"
            for lo, hi in _EMOJI_RANGES:
                assert not (lo <= o <= hi), f"emoji char {ch!r} U+{o:04X}"
    print("PASS i) caption: every field line ends with a premium "
          "emoji (MTG1 + non-MTG1)")


def test_caption_confidence_omitted_when_none():
    """j) confidence=None omits the Confidence line cleanly — the
    layout stays blank-separated, no fake number, username last."""
    cap = format_signal_caption("BTCUSD_otc", "18:04", "CALL", mtg1=False)
    assert "Confidence" not in cap, cap
    lines = cap.split("\n")
    assert len(lines) == 13, lines  # 7 text lines + 6 blanks
    assert all(lines[i] == "" for i in range(1, 13, 2)), lines
    assert lines[-1] == f"@LittleMatrix {pe('crown')}", lines
    assert lines[-3].startswith("Martingale: — "), lines
    print("PASS j) caption: Confidence omitted cleanly when None")


# ---- history_win_rate ---------------------------------------------

def test_history_win_rate_mirrors_fourth_check():
    """k) history_win_rate returns the 4th check's win rate (5-0
    CALL over 5 days = 1.0); None when there is no history; and
    ai_next_signal still returns its unchanged 3-tuple."""
    db = _tmp_candle_db()
    start = datetime(2026, 12, 5, 12, 0, tzinfo=DHAKA)
    _seed_bullish(db, "BTCUSD_otc", start)
    assert history_win_rate(db, "BTCUSD_otc", "12:01", 8, now=start) == 1.0
    assert history_win_rate(db, "BTCUSD_otc", "03:00", 8, now=start) is None
    assert history_win_rate(db, "NOSUCH_otc", "12:01", 8, now=start) is None
    direction, checks, n = ai_next_signal(db, "BTCUSD_otc", now=start,
                                          history_days=8, min_history_wr=0.85)
    assert (direction, checks, n)[0] == "CALL" and n >= 21, (direction, n)
    assert set(checks) == {"trend", "rsi", "last3", "history"}, checks
    print("PASS k) history_win_rate mirrors the 4th check; "
          "ai_next_signal tuple unchanged")


# ---- PART 1: shadow mode ------------------------------------------

def test_shadow_would_block_when_score_below_min_wr():
    """a) A stored score (0.80) below min_wr (0.85) -> would_block
    True, and the row is recorded with the score."""
    db = _tmp_candle_db()
    _set_learning(db, ready=True, enabled=True)
    _store_score(db, "BTCUSD_otc", "12:01", "CALL", "10d_80p", 0.80)
    score, would_block = auto_live._shadow_check(
        db, "BTCUSD_otc", "2026-12-05 12:01", "CALL", 0.85)
    assert score == 0.80 and would_block is True, (score, would_block)
    rows = _shadow_rows(db)
    assert rows == [("2026-12-05", "BTCUSD_otc", "12:01", "CALL",
                     0.80, 0.85, 1)], rows
    print("PASS a) shadow: score 0.80 < min_wr 0.85 -> would_block True")


def test_shadow_no_block_when_score_at_or_above_min_wr():
    """b) Score >= min_wr -> would_block False; the BEST resolved
    setting wins (10d_85p at 0.95 beats 10d_80p at 0.80)."""
    db = _tmp_candle_db()
    _set_learning(db, ready=True, enabled=True)
    _store_score(db, "BTCUSD_otc", "12:01", "CALL", "10d_80p", 0.80)
    _store_score(db, "BTCUSD_otc", "12:01", "CALL", "10d_85p", 0.95)
    score, would_block = auto_live._shadow_check(
        db, "BTCUSD_otc", "2026-12-05 12:01", "CALL", 0.85)
    assert score == 0.95 and would_block is False, (score, would_block)
    rows = _shadow_rows(db)
    assert rows == [("2026-12-05", "BTCUSD_otc", "12:01", "CALL",
                     0.95, 0.85, 0)], rows
    print("PASS b) shadow: best setting first, score >= min_wr -> "
          "would_block False")


def test_shadow_no_row_is_fail_open_with_null_score():
    """c) No learned row -> (None, False), and the check IS still
    recorded with score NULL (fail-open, for the analysis)."""
    db = _tmp_candle_db()
    _set_learning(db, ready=True, enabled=True)
    score, would_block = auto_live._shadow_check(
        db, "BTCUSD_otc", "2026-12-05 12:01", "CALL", 0.85)
    assert score is None and would_block is False, (score, would_block)
    rows = _shadow_rows(db)
    assert rows == [("2026-12-05", "BTCUSD_otc", "12:01", "CALL",
                     None, 0.85, 0)], rows
    print("PASS c) shadow: no row -> score NULL, would_block False, "
          "still recorded")


def test_shadow_no_record_when_learning_not_active():
    """d) Learning not ready, or the admin toggle OFF -> no record
    at all, and no error."""
    db = _tmp_candle_db()
    _store_score(db, "BTCUSD_otc", "12:01", "CALL", "10d_80p", 0.50)
    _set_learning(db, ready=False, enabled=True)
    assert auto_live._shadow_check(
        db, "BTCUSD_otc", "2026-12-05 12:01", "CALL", 0.85) == (None, False)
    assert _shadow_rows(db) == []
    _set_learning(db, ready=True, enabled=False)
    assert auto_live._shadow_check(
        db, "BTCUSD_otc", "2026-12-05 12:01", "CALL", 0.85) == (None, False)
    assert _shadow_rows(db) == []
    print("PASS d) shadow: no record when learning not ready / toggle off")


def test_shadow_never_raises_on_db_error():
    """e, part 1) A DB that raises inside the lookup/record still
    returns (None, False) — the helper never raises."""
    class _BrokenDB:
        def get_state(self, key, default=""):
            return "true"  # learning ready + enabled

        def get_learned_scores(self, keys, settings):
            raise RuntimeError("boom")

        def record_auto_live_shadow(self, *args):
            raise RuntimeError("boom")

    assert auto_live._shadow_check(
        _BrokenDB(), "BTCUSD_otc", "2026-12-05 12:01", "CALL", 0.85) \
        == (None, False)
    print("PASS e1) shadow: DB error -> (None, False), never raises")


def test_shadow_tick_still_sends_signal():
    """e, part 2) End to end: learning ready with a would-block
    score (0.80 < 0.85) — the tick STILL sends the signal (shadow
    mode never blocks), the caption carries Confidence + the
    username line, and the shadow row records would_block=1."""
    db = _tmp_candle_db()
    restore = _setup_users()
    try:
        start = datetime(2026, 12, 5, 12, 0, tzinfo=DHAKA)
        _seed_bullish(db, "BTCUSD_otc", start)
        _set_learning(db, ready=True, enabled=True)
        _store_score(db, "BTCUSD_otc", "12:01", "CALL", "10d_80p", 0.80)
        database.set_auto_asset(123, "BTCUSD_otc")
        database.set_auto_signals(123, True)
        bot = FakeBot()
        asyncio.run(auto_live._auto_live_tick(
            bot, db, now_fn=lambda: start))
        assert len(bot.photos) == 1, bot.photos  # sent, not blocked
        cap = bot.photos[0][2]
        assert "Confidence : 100% " in cap, cap
        assert cap.split("\n")[-1] == f"@LittleMatrix {pe('crown')}", cap
        rows = _shadow_rows(db)
        assert rows == [("2026-12-05", "BTCUSD_otc", "12:01", "CALL",
                         0.80, 0.85, 1)], rows
    finally:
        restore()
    print("PASS e2) shadow tick: would-block score still sends the "
          "signal; shadow row would_block=1")


def test_shadow_tick_still_sends_when_lookup_raises():
    """e, part 3) The lookup itself raises mid-tick (monkeypatched
    onto the real DB) — the tick still sends the signal."""
    db = _tmp_candle_db()
    restore = _setup_users()
    try:
        start = datetime(2026, 12, 5, 12, 0, tzinfo=DHAKA)
        _seed_bullish(db, "BTCUSD_otc", start)
        _set_learning(db, ready=True, enabled=True)
        database.set_auto_asset(123, "BTCUSD_otc")
        database.set_auto_signals(123, True)

        def _boom(keys, settings):
            raise RuntimeError("boom")

        db.get_learned_scores = _boom
        bot = FakeBot()
        asyncio.run(auto_live._auto_live_tick(
            bot, db, now_fn=lambda: start))
        assert len(bot.photos) == 1, bot.photos
        assert _shadow_rows(db) == []  # nothing recorded, signal sent
    finally:
        restore()
    print("PASS e3) shadow tick: lookup raising still sends the signal")


if __name__ == "__main__":
    test_caption_blank_line_between_every_line()
    test_caption_confidence_whole_percent_and_username_last()
    test_caption_every_line_ends_with_premium_emoji()
    test_caption_confidence_omitted_when_none()
    test_history_win_rate_mirrors_fourth_check()
    test_shadow_would_block_when_score_below_min_wr()
    test_shadow_no_block_when_score_at_or_above_min_wr()
    test_shadow_no_row_is_fail_open_with_null_score()
    test_shadow_no_record_when_learning_not_active()
    test_shadow_never_raises_on_db_error()
    test_shadow_tick_still_sends_signal()
    test_shadow_tick_still_sends_when_lookup_raises()
    print("ALL FIX 89 TESTS PASSED")
