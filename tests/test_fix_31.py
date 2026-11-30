"""Fix 31 — Auto Live: past 8 days of data + % button (75/85/95)
(the owner, 2026-11-30).

Run: python tests/test_fix_31.py

a) Engine: ai_next_signal defaults are unchanged (5 days, 60%) —
   the AI Signal button keeps its behaviour — while
   history_days=8 sees a signal that only appears with 8 days of
   data, and min_history_wr gates check 4 on the win rate.
b) Tick: _auto_live_tick uses 8 days and the user's stored % —
   a signal whose 8-day win rate (87.5%) clears the default 85%
   (the 5-day win rate, 80%, would not) is sent, and setting 95%
   blocks it.
c) Storage: get/set_auto_min_wr round-trips 75/85/95, defaults
   to 85 when nothing is stored, and falls back to 85 for invalid
   values.
d) Dashboard: the Auto Live menu shows a "Min Win: 85%" button;
   tapping it shows 75 / 85 / 95 with the current one marked;
   picking one stores it and the dashboard shows the new %.
"""
from __future__ import annotations

import asyncio
import sys
import tempfile
from datetime import datetime, timedelta
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
sys.path.insert(0, str(Path(__file__).resolve().parent))

from tests.test_auto_live import (  # noqa: E402
    FakeBot, _FakeClock, _now_fn, _setup_users, _tmp_candle_db)
from tests.test_multiselect import (  # noqa: E402
    FakeContext, FakeQuery, _button, _drive, _load_today)

from bot import auto_live, config, database  # noqa: E402
from bot.candles_db import DHAKA  # noqa: E402
from bot.premium_emoji import BUTTON_ICONS  # noqa: E402
from bot.signal_engine import ai_next_signal  # noqa: E402

ASSET = "BTCUSD_otc"


def _seed_today_bullish(db, now):
    """Today: 60 rising candles (up 0.10 twice, down 0.10 once per
    3 min — EMA up, RSI ~67, last 3 majority CALL), as in
    _seed_bullish in test_auto_live.py."""
    today = now.strftime("%Y-%m-%d")
    d = datetime.strptime(today, "%Y-%m-%d").replace(tzinfo=DHAKA)
    rows = []
    price = 100.0
    for i in range(60):
        up = i % 3 != 2
        price += 0.10 if up else -0.10
        open_p = price - 0.05 if up else price + 0.05
        rows.append({"ts": d + timedelta(hours=9, minutes=i),
                     "open": open_p, "high": max(open_p, price) + 0.02,
                     "low": min(open_p, price) - 0.02, "close": price})
    db.insert_candles(ASSET, rows)


def _seed_history(db, now, dirs_by_back):
    """One candle at the NEXT minute's HH:MM (12:01) on each past
    day: dirs_by_back maps days-back -> 'CALL'/'PUT'. Only the
    12:01 candle matters — check 4 votes that HH:MM per day."""
    next_min = (now.replace(second=0, microsecond=0)
                + timedelta(minutes=1))
    for back, direction in dirs_by_back.items():
        ts = next_min - timedelta(days=back)
        if direction == "CALL":
            candle = {"ts": ts, "open": 100.0, "high": 100.3,
                      "low": 99.9, "close": 100.2}
        else:
            candle = {"ts": ts, "open": 100.2, "high": 100.3,
                      "low": 99.9, "close": 100.0}
        db.insert_candles(ASSET, [candle])


def test_engine_eight_day_window_and_threshold():
    """a) With 5 days the history votes PUT (2 CALL vs 3 PUT, win
    rate 60%) so the 4-of-4 signal is blocked; with 8 days the
    extra 3 CALL days flip it to CALL (5 vs 3, 62.5%) and the
    signal fires. min_history_wr gates check 4: 85% blocks the
    62.5% history, 60% lets it through. Defaults keep the AI
    Signal button unchanged (5 days, 60%, 3-of-4 still fires)."""
    db = _tmp_candle_db()
    now = datetime(2026, 11, 28, 12, 0, tzinfo=DHAKA)
    _seed_today_bullish(db, now)
    # Most recent 5 days: 2 CALL, 3 PUT. Days 6-8: CALL, CALL, CALL.
    _seed_history(db, now, {1: "CALL", 2: "CALL", 3: "PUT", 4: "PUT",
                            5: "PUT", 6: "CALL", 7: "CALL", 8: "CALL"})
    # Default (5 days, 60%): history votes PUT — trend/RSI/last3
    # vote CALL, so 4-of-4 fails and there is no signal.
    direction, checks, _n = ai_next_signal(db, ASSET, now=now)
    assert direction is None, (direction, checks)
    assert checks["history"] == "PUT", checks
    assert checks["trend"] == "CALL" and checks["rsi"] == "CALL", checks
    assert checks["last3"] == "CALL", checks
    # 8 days: history flips to CALL (5 vs 3) — all four agree.
    direction, checks, _n = ai_next_signal(db, ASSET, now=now,
                                            history_days=8)
    assert direction == "CALL", (direction, checks)
    assert checks["history"] == "CALL", checks
    # The 8-day win rate is 5/8 = 62.5%: an 85% threshold blocks
    # check 4, so no signal; the 60% default lets it through.
    direction, _c, _n = ai_next_signal(db, ASSET, now=now,
                                        history_days=8,
                                        min_history_wr=0.85)
    assert direction is None, direction
    direction, _c, _n = ai_next_signal(db, ASSET, now=now,
                                        history_days=8,
                                        min_history_wr=0.60)
    assert direction == "CALL", direction
    # AI Signal button (min_agree=3, defaults): unchanged — the 3
    # CALL checks fire the signal even though history votes PUT.
    direction, checks, _n = ai_next_signal(db, ASSET, now=now,
                                            min_agree=3)
    assert direction == "CALL", (direction, checks)
    print("PASS a) engine: 8-day window flips the signal, % gates check 4, defaults unchanged")


def _tick_scenario(pct):
    """One tick at 12:00 with 8-day history 7 CALL vs 1 PUT
    (87.5%) and 5-day history 4 CALL vs 1 PUT (80%). Returns the
    FakeBot. pct None = never picked (default 85)."""
    db = _tmp_candle_db()
    restore = _setup_users()
    try:
        now = datetime(2026, 11, 28, 12, 0, tzinfo=DHAKA)
        clock = _FakeClock(now.timestamp())
        _seed_today_bullish(db, now)
        _seed_history(db, now, {1: "CALL", 2: "CALL", 3: "CALL",
                                4: "CALL", 5: "PUT", 6: "CALL",
                                7: "CALL", 8: "CALL"})
        database.set_auto_asset(123, ASSET)
        database.set_auto_signals(123, True)
        if pct is not None:
            database.set_auto_min_wr(123, pct)
        bot = FakeBot()
        asyncio.run(auto_live._auto_live_tick(bot, db,
                                              now_fn=_now_fn(clock)))
        return bot
    finally:
        restore()


def test_tick_uses_eight_days_and_stored_pct():
    """b) Default 85%: the 8-day win rate 87.5% clears it, so the
    signal is sent — the 5-day win rate (80%) would NOT have
    cleared 85%, so sending proves the tick uses 8 days. With
    95% picked, 87.5% does not clear it and nothing is sent."""
    bot = _tick_scenario(None)
    assert len(bot.photos) == 1, bot.photos
    assert "12:01" in bot.photos[0][2] and "CALL" in bot.photos[0][2], bot.photos[0][2]
    bot = _tick_scenario(95)
    assert bot.photos == [] and bot.messages == [], (bot.photos, bot.messages)
    bot = _tick_scenario(75)
    assert len(bot.photos) == 1, bot.photos
    print("PASS b) tick: 8 days + stored % (85 default sends, 95 blocks, 75 sends)")


def test_storage_defaults_and_validation():
    """c) Nothing stored -> 85. Round-trip 75/85/95. Invalid
    values (60, 0, 'x', None) fall back to 85."""
    restore = _setup_users()
    try:
        assert database.get_auto_min_wr(4242) == 85
        for pct in (75, 85, 95):
            database.set_auto_min_wr(4242, pct)
            assert database.get_auto_min_wr(4242) == pct, pct
        for bad in (60, 0, 100, "x", None):
            database.set_auto_min_wr(4242, bad)
            assert database.get_auto_min_wr(4242) == 85, bad
        # A string that parses to a valid option stores fine.
        database.set_auto_min_wr(4242, "75")
        assert database.get_auto_min_wr(4242) == 75
    finally:
        restore()
    print("PASS c) storage: default 85, 75/85/95 round-trip, invalid -> 85")


def _setup_candles(db):
    """Patch handlers to use the temp candle DB in db mode."""
    from bot import candles_db as candles_db_mod
    from bot import config as config_mod
    real_get_db = candles_db_mod.get_candle_db
    real_mode = config_mod.DATA_MODE
    candles_db_mod.get_candle_db = lambda: db
    config_mod.DATA_MODE = "db"

    def restore():
        candles_db_mod.get_candle_db = real_get_db
        config_mod.DATA_MODE = real_mode

    return restore


def test_dashboard_pct_button_and_picker():
    """d) The dashboard shows a "Min Win: 85%" button (default).
    Tapping it shows 75 / 85 / 95 with 85 marked (premium check
    icon); picking 75 stores it and the dashboard shows
    "Min Win: 75%"; picking 95 shows "Min Win: 95%"."""
    from bot import handlers
    db = _tmp_candle_db()
    _load_today(db, ASSET)
    restore = _setup_candles(db)
    restore_users = _setup_users()
    try:
        ctx = FakeContext()
        q = FakeQuery("menu_autolive")
        _drive(ctx, q, "menu_autolive")
        btn = _button(q, "autolive_pct")
        assert btn is not None, [b.callback_data for b in
                                 [x for row in q.markups[-1].inline_keyboard
                                  for x in row]]
        assert btn.text == "Min Win: 85%", btn.text
        assert database.get_auto_min_wr(999) == 85
        # The picker: 3 options, 85 marked with the check icon.
        _drive(ctx, q, "autolive_pct")
        assert "Min Win %" in q.texts[-1], q.texts[-1]
        for pct in (75, 85, 95):
            assert _button(q, f"autolive_pct_{pct}") is not None, q.texts[-1]
            assert _button(q, f"autolive_pct_{pct}").text == f"{pct}%"
        assert (_button(q, "autolive_pct_85").icon_custom_emoji_id
                == BUTTON_ICONS["check"])
        assert _button(q, "autolive_pct_75").icon_custom_emoji_id is None
        assert _button(q, "autolive_pct_95").icon_custom_emoji_id is None
        assert _button(q, "menu_autolive") is not None  # Back
        # Pick 75: stored, dashboard shows it, picker marks it.
        _drive(ctx, q, "autolive_pct_75")
        assert database.get_auto_min_wr(999) == 75
        assert _button(q, "autolive_pct").text == "Min Win: 75%", q.texts[-1]
        _drive(ctx, q, "autolive_pct")
        assert (_button(q, "autolive_pct_75").icon_custom_emoji_id
                == BUTTON_ICONS["check"])
        assert _button(q, "autolive_pct_85").icon_custom_emoji_id is None
        # Pick 95: stored, dashboard shows it.
        _drive(ctx, q, "autolive_pct_95")
        assert database.get_auto_min_wr(999) == 95
        assert _button(q, "autolive_pct").text == "Min Win: 95%", q.texts[-1]
    finally:
        restore()
        restore_users()
    print("PASS d) dashboard: % button, 75/85/95 picker with check mark, pick stores + shows")


if __name__ == "__main__":
    test_engine_eight_day_window_and_threshold()
    test_tick_uses_eight_days_and_stored_pct()
    test_storage_defaults_and_validation()
    test_dashboard_pct_button_and_picker()
    print("ALL FIX 31 TESTS PASSED")
