"""Fixes 13-21 batch (the owner, 2026-11-29).

Run: python tests/test_fixes_13_21.py

Fix 13 — Future Signal time window: the max_total cap is per
  2-hour segment, so a long window (00:00-23:59) gives signals
  across the whole day, not just the first 12.
Fix 14 — Checker custom date: has_date() is a fast LIMIT 1 probe
  (the old get_dates() scanned the whole candle table); the date
  flow advances immediately.
Fix 15 — OTC Board (Live Payouts): buttons show live price +
  payout %, auto-refreshes every 10s, stops on navigation away.
Fix 16 — Candle Scan: chart PNG of the last 10 candles with tick
  marks; Refresh re-sends only when a new candle closed.
Fix 17 — Trend Scan: chart PNG with EMA 9/21 overlay + RSI panel.
Fix 18 — AI Signal: 3-of-4 checks agree (Auto Live keeps 4-of-4),
  cleaned display labels, chart PNG, 15s auto-refresh.
Fix 19 — Backtest Lab: MTG1 / Non-MTG choice before the run.
Fix 20 — About: High Confidence text, two disclaimer lines removed.
Fix 21 — Auto Live 5-signal summary ALSO goes to the channel(s),
  tracked per channel independently.
Fix 9 — Premium prices: $2/1d, $3/5d, $15/15d, $20/1mo.
"""
from __future__ import annotations

import asyncio
import json
import sys
import tempfile
from datetime import datetime, timedelta
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
sys.path.insert(0, str(Path(__file__).resolve().parent))

from tests.synthetic_data import force_candle, make_day, to_raw  # noqa: E402

from bot import auto_live, config, database, handlers  # noqa: E402
from bot.candles_db import CandleDB, DHAKA  # noqa: E402
from bot.chart import draw_candles_png, draw_trend_png  # noqa: E402
from bot.collector import rows_from_raw  # noqa: E402
from bot.premium_emoji import pe  # noqa: E402
from bot.signal_engine import (  # noqa: E402
    ai_next_signal, cross_asset_filter,
    generate_futures_signals_from_db, normalize_candle)

PNG_MAGIC = b"\x89PNG\r\n\x1a\n"
CH1 = "-100123"
CH2 = "-100456"


def _tmp_db():
    tmp = tempfile.TemporaryDirectory()
    db = CandleDB(database_url="", sqlite_path=Path(tmp.name) / "candles.db").init()
    db._tmpdir = tmp  # keep the temp dir alive with the db
    return db, tmp


def _setup_users():
    old_url, old_path = config.DATABASE_URL, config.DB_PATH
    config.DATABASE_URL = ""
    config.DB_PATH = Path(tempfile.mkdtemp()) / "users.db"
    database._CONN = None

    def restore():
        config.DATABASE_URL, config.DB_PATH = old_url, old_path
        database._CONN = None

    return restore


def _setup(db):
    """Patch handlers to use the temp DB in db mode; returns a
    restore function."""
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


def _load_today(db, asset, n=60):
    """n 1-min candles today (09:00-09:59 Dhaka) for one asset."""
    today = handlers._today_date_str()
    d = datetime.strptime(today, "%Y-%m-%d").replace(tzinfo=DHAKA)
    rows = []
    price = 100.0
    for i in range(n):
        price += 0.1 if i % 2 == 0 else -0.05
        rows.append({"ts": d + timedelta(hours=9, minutes=i),
                     "open": price - 0.05, "high": price + 0.1,
                     "low": price - 0.1, "close": price})
    return db.insert_candles(asset, rows)


class FakeMessage:
    def __init__(self, message_id=123, chat_id=999):
        self.message_id = message_id
        self.chat_id = chat_id


class FakeQuery:
    def __init__(self, data, message_id=123, chat_id=999):
        self.data = data
        self.message = FakeMessage(message_id, chat_id)
        self.texts = []
        self.markups = []

    async def answer(self):
        return None

    async def edit_message_text(self, text, reply_markup=None, parse_mode=None):
        self.texts.append(text)
        self.markups.append(reply_markup)
        return None


class FakeUser:
    id = 999
    username = "tester"


class FakeChat:
    id = 999


class FakeUpdate:
    def __init__(self, query):
        self.callback_query = query
        self.effective_user = FakeUser()
        self.effective_chat = FakeChat()


class FakeMember:
    status = "member"


class FakeBot:
    def __init__(self):
        self.photos = []  # (chat_id, png_bytes, caption)
        self.messages = []  # (chat_id, text)
        self.edits = []  # (chat_id, message_id, text)

    async def get_chat_member(self, chat_id, user_id):
        return FakeMember()

    async def send_photo(self, chat_id, photo, caption=None, **kwargs):
        self.photos.append((chat_id, photo, caption))
        return None

    async def send_message(self, chat_id, text, **kwargs):
        self.messages.append((chat_id, text))
        return None

    async def edit_message_text(self, chat_id, message_id, text,
                                reply_markup=None, parse_mode=None):
        self.edits.append((chat_id, message_id, text))
        return None


class FakeContext:
    def __init__(self):
        self.user_data = {}
        self.bot = FakeBot()


class FakeWorkingMessage:
    """The 'Working...' message text_message edits in place."""
    def __init__(self, message_id=456, chat_id=999):
        self.message_id = message_id
        self.chat_id = chat_id
        self.texts = []
        self.markups = []

    async def edit_text(self, text, reply_markup=None, parse_mode=None):
        self.texts.append(text)
        self.markups.append(reply_markup)
        return None


class FakeTextMessage:
    def __init__(self, text):
        self.text = text
        self.texts = []  # reply_text calls on this message
        self.markups = []
        self.working = FakeWorkingMessage()

    async def reply_text(self, text, reply_markup=None, parse_mode=None):
        self.texts.append(text)
        self.markups.append(reply_markup)
        return self.working


class FakeTextUpdate:
    def __init__(self, text):
        self.message = FakeTextMessage(text)
        self.effective_user = FakeUser()


def _drive(ctx, query, data):
    """Send one callback tap through menu_callback on the same
    message (same message_id) and return the query."""
    query.data = data
    asyncio.run(handlers.menu_callback(FakeUpdate(query), ctx))
    return query


def _send_text(ctx, text):
    """Send one typed message through text_message and return the
    (fake) update, so the reply / edited texts can be asserted."""
    upd = FakeTextUpdate(text)
    asyncio.run(handlers.text_message(upd, ctx))
    return upd


def _last_buttons(query):
    kb = query.markups[-1]
    return [b for row in kb.inline_keyboard for b in row]


def _button(query, callback_data):
    for b in _last_buttons(query):
        if b.callback_data == callback_data:
            return b
    return None


class _FakeClock:
    def __init__(self, start):
        self.now = start  # unix seconds

    def time(self):
        return float(self.now)


def _now_fn(clock):
    def _fn():
        return datetime.fromtimestamp(clock.now, tz=DHAKA)
    return _fn


def _seed_ai(db, asset, now, last3_dir="CALL", history_dir="CALL"):
    """AI Signal test data (see the probe that verified it): today
    60 rising candles (EMA up, RSI ~64, last 3 = last3_dir) and the
    past 5 days' next-minute candles = history_dir. last3_dir CALL
    + history_dir PUT -> exactly 3 agree; last3 PUT + history PUT
    -> exactly 2 agree (tie, no signal)."""
    today = now.strftime("%Y-%m-%d")
    d = datetime.strptime(today, "%Y-%m-%d").replace(tzinfo=DHAKA)
    rows = []
    price = 100.0
    for i in range(60):
        if i < 57:
            up = i % 3 != 2
            step = 0.10
        else:
            up = (last3_dir == "CALL")
            step = 0.05
        price += step if up else -step
        open_p = price - step / 2 if up else price + step / 2
        rows.append({"ts": d + timedelta(hours=9, minutes=i),
                     "open": open_p, "high": max(open_p, price) + 0.02,
                     "low": min(open_p, price) - 0.02, "close": price})
    db.insert_candles(asset, rows)
    base = now.replace(second=0, microsecond=0)
    for back in range(1, 6):
        day_rows = []
        for off in range(-60, 61):
            ts = base - timedelta(days=back) + timedelta(minutes=off)
            if history_dir == "CALL":
                day_rows.append({"ts": ts, "open": 100.0, "high": 100.3,
                                 "low": 99.9, "close": 100.2})
            else:
                day_rows.append({"ts": ts, "open": 100.2, "high": 100.3,
                                 "low": 99.9, "close": 100.0})
        db.insert_candles(asset, day_rows)


# ---- Fix 13: Future Signal time window (per-2h cap) ----

def test_fix13_long_window_spans_day():
    """One signal every 5 minutes across 00:00-23:59 (288 signals,
    all win_rate 0.9): the old global cap stopped after the first
    12; now the cap is per 2-hour segment, so signals span the whole
    day, with at most max_total per 2h segment and at most
    max_per_hour per hour."""
    signals = []
    for minute in range(0, 1440, 5):
        hh, mm = divmod(minute, 60)
        signals.append({"asset": "BTCUSD_otc",
                        "hhmm": f"{hh:02d}:{mm:02d}",
                        "direction": "CALL",
                        "win_rate": 0.9, "strength": 0.5})
    kept = cross_asset_filter(signals, max_per_hour=6, max_total=12,
                              apply_gap=False)
    assert len(kept) > 12, kept  # the global cap is gone
    hhmm = [s["hhmm"] for s in kept]
    assert min(hhmm) <= "01:00", hhmm  # early morning covered
    assert max(hhmm) >= "22:00", hhmm  # late evening covered
    per_2h = {}
    per_hour = {}
    for s in kept:
        mins = int(s["hhmm"][:2]) * 60 + int(s["hhmm"][3:])
        per_2h[mins // 120] = per_2h.get(mins // 120, 0) + 1
        per_hour[s["hhmm"][:2]] = per_hour.get(s["hhmm"][:2], 0) + 1
    assert all(v <= 12 for v in per_2h.values()), per_2h
    assert all(v <= 6 for v in per_hour.values()), per_hour
    assert len(per_2h) == 12, per_2h  # every 2h segment filled
    print("PASS Fix 13) long window spans the day: "
          f"{len(kept)} signals, {min(hhmm)}-{max(hhmm)}, "
          "max 12 per 2h, max 6 per hour")


def test_fix13_long_window_via_engine():
    """End to end through the engine: 3 assets, one training day,
    strong candles forced at spread-out times — the 00:00-23:59
    window returns signals across the whole day, including late
    evening (the old bug stopped at 01:42 / 07:28). The cross-asset
    filter ranks by strength, so the exact forced minutes need not
    survive — the span is the property that matters."""
    db, tmp = _tmp_db()
    restore = _setup(db)
    try:
        spread = ["00:30", "06:30", "12:30", "18:30", "22:30"]
        for asset, seed in (("BTCUSD_otc", 7), ("ETHUSD_otc", 17),
                            ("USDMXN_otc", 27)):
            day = make_day(asset, "2026-11-21", seed=seed)
            for hhmm in spread:
                force_candle(day, hhmm, "CALL")
            db.insert_candles(asset, rows_from_raw(to_raw(day)))
        all_signals = []
        for asset in ("BTCUSD_otc", "ETHUSD_otc", "USDMXN_otc"):
            all_signals.extend(generate_futures_signals_from_db(
                db, asset, ["2026-11-21"], "00:00", "23:59",
                min_win_rate=0.70, apply_gap=False))
        kept = cross_asset_filter(all_signals, min_win_rate=0.70,
                                  apply_gap=False)
        got = {s["hhmm"] for s in kept}
        assert len(kept) > 12, kept  # the global cap is gone
        assert min(got) <= "01:00", got  # early morning covered
        assert max(got) >= "22:00", got  # late evening covered
        hours = {h[:2] for h in got}
        assert len(hours) >= 20, hours  # nearly every hour covered
    finally:
        restore()
    print("PASS Fix 13) engine: 00:00-23:59 window returns signals "
          "across the whole day (span 00:xx-23:xx, >=20 hours)")


# ---- Fix 14: Checker custom date is fast (has_date probe) ----

def test_fix14_has_date_probe():
    """has_date() is a fast LIMIT 1 range probe: True for a date
    with candles, False for a date without — no full-table scan."""
    db, tmp = _tmp_db()
    try:
        day = make_day("BTCUSD_otc", "2026-11-21", seed=7)
        db.insert_candles("BTCUSD_otc", rows_from_raw(to_raw(day)))
        assert db.has_date("2026-11-21") is True
        assert db.has_date("2026-11-20") is False
        assert db.has_date("2026-11-22") is False
    finally:
        pass
    print("PASS Fix 14) has_date: True for a date with candles, "
          "False without — a LIMIT 1 probe, not a full scan")


def test_fix14_checker_date_flow():
    """The checker date flow (shared by all 4 modes): a valid date
    advances to the list prompt, an invalid date warns, a future
    date is rejected."""
    db, tmp = _tmp_db()
    day = make_day("USDARS_otc", "2026-11-25", seed=11)
    force_candle(day, "09:01", "CALL")
    force_candle(day, "09:02", "PUT")
    db.insert_candles("USDARS_otc", rows_from_raw(to_raw(day)))
    restore = _setup(db)
    try:
        ctx = FakeContext()
        q = FakeQuery("menu_checker")
        _drive(ctx, q, "menu_checker")
        _drive(ctx, q, "checker_mode_OTC")
        _drive(ctx, q, "checker_mtg_0")
        assert "Which date" in q.texts[-1], q.texts[-1]
        # Invalid date -> warning, stays on the date step.
        upd = _send_text(ctx, "not-a-date")
        assert "does not look right" in upd.message.texts[-1], upd.message.texts[-1]
        # Future date -> rejected.
        upd = _send_text(ctx, "2099-01-01")
        assert "in the future" in upd.message.texts[-1], upd.message.texts[-1]
        # Valid date with candles -> the list prompt at once.
        upd = _send_text(ctx, "2026-11-25")
        assert "Paste your signal list" in upd.message.texts[-1], upd.message.texts[-1]
        assert "Date: 2026-11-25" in upd.message.texts[-1], upd.message.texts[-1]
    finally:
        restore()
    print("PASS Fix 14) checker date flow: valid -> list prompt, "
          "invalid -> warning, future -> rejected")


# ---- Fix 15: OTC Board shows live price + payout % ----

def test_fix15_payouts_board_price():
    """The board's buttons carry the live price and the payout %;
    the text carries the live clock + the 10-second auto-refresh
    note; the refresh loop is registered while the user is on the
    board and stops when they navigate away."""
    db, tmp = _tmp_db()
    _load_today(db, "BTCUSD_otc")
    _load_today(db, "ETHUSD_otc")
    db.set_payouts([("BTCUSD_otc", 95.0, True, "2026-11-26 11:48:34"),
                    ("ETHUSD_otc", 93.0, True, "2026-11-26 11:48:34")])
    # A live forming candle for BTCUSD_otc (the stream's live_ticks).
    db.set_state("live_ticks", json.dumps({
        "BTCUSD_otc": {"minute": "2026-11-29 10:12", "open": 105.0,
                       "high": 105.2, "low": 104.9, "close": 105.12345,
                       "ts": 1730000000}}))
    restore = _setup(db)
    restore_users = _setup_users()
    try:
        async def _flow():
            ctx = FakeContext()
            q = FakeQuery("menu_payouts")
            q.data = "menu_payouts"
            await handlers.menu_callback(FakeUpdate(q), ctx)
            board_text = q.texts[-1]
            board_buttons = _last_buttons(q)
            registered = 999 in handlers._PAYOUTS_LOOP
            # Navigating away (menu_main) cancels the loop.
            q.data = "menu_main"
            await handlers.menu_callback(FakeUpdate(q), ctx)
            cancelled = 999 not in handlers._PAYOUTS_LOOP
            return board_text, board_buttons, registered, cancelled

        board_text, board_buttons, registered, cancelled = asyncio.run(_flow())
        assert "Updated:" in board_text, board_text
        assert "auto-refreshes every 10 seconds" in board_text, board_text
        by_cb = {b.callback_data: b for b in board_buttons}
        btc = by_cb.get("payout_BTCUSD_otc")
        eth = by_cb.get("payout_ETHUSD_otc")
        assert btc is not None and eth is not None, board_buttons
        # Live price (105.123) + payout % on the button.
        assert "105.123" in btc.text and "95%" in btc.text, btc.text
        assert "BTCUSD-OTC" in btc.text, btc.text
        assert "93%" in eth.text, eth.text
        assert registered, "payouts 10s loop was not registered"
        assert cancelled, "payouts loop was not cancelled on navigation away"
    finally:
        handlers._PAYOUTS_LOOP.pop(999, None)
        restore_users()
        restore()
    print("PASS Fix 15) OTC board: buttons show live price + payout %, "
          "10s loop registered, cancelled on navigation away")


# ---- Fix 16: Candle Scan sends a chart PNG ----

def test_fix16_candle_scan_chart():
    """Candle Scan sends a chart PNG of the last 10 candles (with a
    tick on up candles and a cross on down candles); Refresh sends
    a fresh screenshot only when a new candle closed."""
    db, tmp = _tmp_db()
    _load_today(db, "BTCUSD_otc", n=10)
    restore = _setup(db)
    try:
        ctx = FakeContext()
        q = FakeQuery("menu_counter")
        asyncio.run(handlers._run_counter(q, ["BTCUSD_otc"], ctx))
        assert len(ctx.bot.photos) == 1, ctx.bot.photos
        chat_id, png, caption = ctx.bot.photos[0]
        assert png[:8] == PNG_MAGIC, "scan photo is not a PNG"
        assert "BTCUSD-OTC" in caption and "last 10 candles" in caption, caption
        assert "Green:" in q.texts[-1] and "Red:" in q.texts[-1], q.texts[-1]
        # Refresh with NO new candle -> no fresh screenshot.
        asyncio.run(handlers._run_counter(q, ["BTCUSD_otc"], ctx))
        assert len(ctx.bot.photos) == 1, ctx.bot.photos
        # One new candle closes -> Refresh sends a fresh screenshot.
        today = handlers._today_date_str()
        d = datetime.strptime(today, "%Y-%m-%d").replace(tzinfo=DHAKA)
        db.insert_candles("BTCUSD_otc", [{
            "ts": d + timedelta(hours=9, minutes=10),
            "open": 100.0, "high": 100.2, "low": 99.9, "close": 100.15}])
        asyncio.run(handlers._run_counter(q, ["BTCUSD_otc"], ctx))
        assert len(ctx.bot.photos) == 2, ctx.bot.photos
        assert ctx.bot.photos[1][1][:8] == PNG_MAGIC
    finally:
        restore()
    print("PASS Fix 16) Candle Scan: chart PNG of the last 10 candles; "
          "Refresh re-sends only on a new candle")


# ---- Fix 17: Trend Scan sends an EMA + RSI chart PNG ----

def test_fix17_trend_scan_chart():
    """Trend Scan sends a chart PNG with the EMA 9/21 overlay and
    an RSI panel (a different image from the plain candles chart);
    the text result still carries Trend + EMA + RSI."""
    db, tmp = _tmp_db()
    _load_today(db, "BTCUSD_otc", n=60)
    restore = _setup(db)
    try:
        # The trend PNG differs from a plain candles PNG.
        recent = [normalize_candle(c)
                  for c in db.get_candles("BTCUSD_otc",
                                          handlers._today_date_str())][-60:]
        plain = draw_candles_png(recent, title="BTCUSD-OTC")
        trend = draw_trend_png(recent, title="BTCUSD-OTC — trend")
        assert plain[:8] == PNG_MAGIC and trend[:8] == PNG_MAGIC
        assert plain != trend, "trend chart is identical to the plain chart"
        ctx = FakeContext()
        q = FakeQuery("menu_trend")
        asyncio.run(handlers._run_trend(q, ["BTCUSD_otc"], ctx))
        assert len(ctx.bot.photos) == 1, ctx.bot.photos
        chat_id, png, caption = ctx.bot.photos[0]
        assert png[:8] == PNG_MAGIC, "trend photo is not a PNG"
        assert "BTCUSD-OTC" in caption, caption
        assert "EMA9/21" in caption and "RSI" in caption, caption
        assert "Trend" in q.texts[-1], q.texts[-1]
        assert "EMA" in q.texts[-1], q.texts[-1]
        # Refresh with NO new candle -> no fresh chart.
        asyncio.run(handlers._run_trend(q, ["BTCUSD_otc"], ctx))
        assert len(ctx.bot.photos) == 1, ctx.bot.photos
    finally:
        restore()
    print("PASS Fix 17) Trend Scan: chart PNG with EMA 9/21 + RSI; "
          "text keeps Trend + EMA + RSI")


# ---- Fix 18: AI Signal 3-of-4, clean display, chart, 15s refresh ----

def test_fix18_ai_signal_3_of_4():
    """3 of 4 checks agreeing on CALL gives a signal with
    min_agree=3 but none with min_agree=4 (Auto Live's rule); 2
    agreeing gives no signal even with min_agree=3 (a tie)."""
    now = datetime(2026, 11, 28, 12, 0, tzinfo=DHAKA)
    # A: trend + RSI + last3 = CALL, history = PUT -> 3 agree.
    db, tmp = _tmp_db()
    _seed_ai(db, "BTCUSD_otc", now, last3_dir="CALL", history_dir="PUT")
    direction, checks, n = ai_next_signal(db, "BTCUSD_otc", now=now,
                                          min_agree=3)
    assert direction == "CALL", (direction, checks)
    assert checks == {"trend": "CALL", "rsi": "CALL", "last3": "CALL",
                      "history": "PUT"}, checks
    assert n >= 21, n
    direction4, _, _ = ai_next_signal(db, "BTCUSD_otc", now=now,
                                      min_agree=4)
    assert direction4 is None, direction4  # Auto Live keeps 4-of-4
    # B: trend + RSI = CALL, last3 + history = PUT -> 2 agree, tie.
    db2, tmp2 = _tmp_db()
    _seed_ai(db2, "BTCUSD_otc", now, last3_dir="PUT", history_dir="PUT")
    direction, checks, n = ai_next_signal(db2, "BTCUSD_otc", now=now,
                                          min_agree=3)
    assert direction is None, (direction, checks)
    # C: all 4 agree -> a signal under both rules.
    db3, tmp3 = _tmp_db()
    _seed_ai(db3, "BTCUSD_otc", now, last3_dir="CALL", history_dir="CALL")
    direction, checks, n = ai_next_signal(db3, "BTCUSD_otc", now=now,
                                          min_agree=3)
    assert direction == "CALL", (direction, checks)
    direction4, _, _ = ai_next_signal(db3, "BTCUSD_otc", now=now,
                                      min_agree=4)
    assert direction4 == "CALL", direction4
    print("PASS Fix 18) AI Signal 3-of-4: 3 agree -> signal, "
          "2 agree -> none, Auto Live 4-of-4 unchanged")


def test_fix18_ai_signal_display_and_chart():
    """The AI Signal result has the cleaned labels (Trend, RSI
    zone, Last 5 day — no EMA9/21, no (14), no 5-day same-time),
    shows the CALL, and sends a chart PNG; the 15s loop is
    registered while the user is on the screen."""
    db, tmp = _tmp_db()
    now = __import__("bot.collector", fromlist=["dhaka_now"]).dhaka_now()
    _seed_ai(db, "BTCUSD_otc", now, last3_dir="CALL", history_dir="PUT")
    restore = _setup(db)
    try:
        async def _flow():
            ctx = FakeContext()
            q = FakeQuery("menu_ai")
            await handlers._run_ai_signal(q, ctx, ["BTCUSD_otc"],
                                         animate=False, user_id=999)
            registered = 999 in handlers._AI_SIGNAL_LOOP
            handlers._cancel_ai_signal_loop(999)
            cancelled = 999 not in handlers._AI_SIGNAL_LOOP
            return ctx, q, registered, cancelled

        ctx, q, registered, cancelled = asyncio.run(_flow())
        text = q.texts[-1]
        assert "Trend (EMA9/21)" not in text, text
        assert "RSI(14)" not in text, text
        assert "5-day same-time" not in text, text
        assert "Trend" in text, text
        assert "RSI zone" in text, text
        assert "Last 5 day" in text, text
        assert "CALL" in text, text
        assert len(ctx.bot.photos) == 1, ctx.bot.photos
        assert ctx.bot.photos[0][1][:8] == PNG_MAGIC, "AI chart is not a PNG"
        assert "BTCUSD-OTC" in ctx.bot.photos[0][2], ctx.bot.photos[0][2]
        assert registered, "AI signal 15s loop was not registered"
        assert cancelled, "AI signal loop was not cancelled"
    finally:
        handlers._AI_SIGNAL_LOOP.pop(999, None)
        restore()
    print("PASS Fix 18) AI Signal display: clean labels + chart PNG + "
          "15s loop registered and cancellable")


# ---- Fix 19: Backtest Lab MTG1 / Non-MTG ----

def _flat_day(asset, date_str, strong):
    """A full day of flat (DOJI) candles at 100.0, except the hhmm
    in `strong` ({hhmm: direction}) which are strong candles. Used
    for the backtest test so the training day yields exactly the
    forced signals (no random-walk noise, no 7-min gap drops)."""
    day = []
    for minute in range(1440):
        hh, mm = divmod(minute, 60)
        hhmm = f"{hh:02d}:{mm:02d}"
        if hhmm in strong:
            direction = strong[hhmm]
            if direction == "CALL":
                o, c = 100.0, 100.2
            else:
                o, c = 100.2, 100.0
            day.append({"datetime": f"{date_str} {hhmm}:00", "hhmm": hhmm,
                        "open": o, "high": 100.21, "low": 99.99, "close": c})
        else:
            day.append({"datetime": f"{date_str} {hhmm}:00", "hhmm": hhmm,
                        "open": 100.0, "high": 100.05, "low": 99.95,
                        "close": 100.0})
    return day


def test_fix19_backtest_mtg_choice():
    """Backtest Lab asks MTG1 or Non-MTG after the days step; the
    header shows the mode; MTG1 flips a signal that loses M1 but
    wins the next minute from LOSS to WIN (the dot)."""
    db, tmp = _tmp_db()
    # Training day 2026-11-20: only 09:02 is a strong CALL -> the
    # backtest generates exactly one signal (09:02 CALL). Test day
    # 2026-11-21: 09:02 is PUT (M1 loss) and 09:03 is CALL (the
    # MTG1 candle wins in the same direction).
    d20 = _flat_day("BTCUSD_otc", "2026-11-20", {"09:02": "CALL"})
    d21 = _flat_day("BTCUSD_otc", "2026-11-21",
                    {"09:02": "PUT", "09:03": "CALL"})
    db.insert_candles("BTCUSD_otc",
                      rows_from_raw(to_raw(d20) + to_raw(d21)))
    restore = _setup(db)
    restore_users = _setup_users()
    try:
        # Non-MTG run.
        ctx = FakeContext()
        q = FakeQuery("menu_backtest")
        _drive(ctx, q, "menu_backtest")
        _send_text(ctx, "BTCUSD-OTC")
        _send_text(ctx, "2026-11-21")
        _send_text(ctx, "09:00 10:59")
        _drive(ctx, q, "backtest_days_1")
        assert "MTG1 or Non-MTG" in q.texts[-1], q.texts[-1]
        assert _button(q, "backtest_mtg1") is not None, q.texts[-1]
        assert _button(q, "backtest_nonmtg") is not None, q.texts[-1]
        q2 = FakeQuery("backtest_nonmtg")
        _drive(ctx, q2, "backtest_nonmtg")
        nonmtg = q2.texts[-1]
        assert "BACKTEST LAB" in nonmtg, nonmtg
        assert "(Non-MTG)" in nonmtg, nonmtg
        assert "BTCUSD-OTC,09:02" in nonmtg, nonmtg
        line_nonmtg = [ln for ln in nonmtg.splitlines()
                       if "BTCUSD-OTC,09:02" in ln][0]
        assert line_nonmtg.endswith(pe("cross")), line_nonmtg
        # MTG1 run (a fresh flow on the same context).
        ctx2 = FakeContext()
        q3 = FakeQuery("menu_backtest")
        _drive(ctx2, q3, "menu_backtest")
        _send_text(ctx2, "BTCUSD-OTC")
        _send_text(ctx2, "2026-11-21")
        _send_text(ctx2, "09:00 10:59")
        _drive(ctx2, q3, "backtest_days_1")
        q4 = FakeQuery("backtest_mtg1")
        _drive(ctx2, q4, "backtest_mtg1")
        mtg = q4.texts[-1]
        assert "BACKTEST LAB" in mtg, mtg
        assert "(MTG1)" in mtg, mtg
        line_mtg = [ln for ln in mtg.splitlines()
                    if "BTCUSD-OTC,09:02" in ln][0]
        assert line_mtg.endswith(pe("check") + "."), line_mtg
    finally:
        restore_users()
        restore()
    print("PASS Fix 19) Backtest Lab: MTG1/Non-MTG choice, mode in "
          "header, MTG1 flips an M1 loss to a win")


# ---- Fix 20: About — High Confidence text, disclaimers removed ----

def test_fix20_about_high_confidence():
    """About carries the High Confidence text and neither of the
    two removed disclaimer lines."""
    db, tmp = _tmp_db()
    restore = _setup(db)
    try:
        ctx = FakeContext()
        q = FakeQuery("menu_about")
        _drive(ctx, q, "menu_about")
        text = q.texts[-1]
        assert "High-confidence signals only" in text, text
        assert "filtered by multi-day history" in text, text
        assert "strict accuracy checks" in text, text
        assert "Signals are based on past patterns, not guarantees" not in text, text
        assert "No signal guarantees profit" not in text, text
    finally:
        restore()
    print("PASS Fix 20) About: High Confidence text in, both "
          "disclaimer lines out")


# ---- Fix 21: Auto Live 5-signal summary ALSO to the channel(s) ----

def test_fix21_channel_five_signal_summary():
    """5 completed signals to a channel -> that channel gets its own
    5-signal summary; a channel at 3 gets nothing yet (per-channel
    counts are independent); the user's DM summary still works."""
    db, tmp = _tmp_db()
    restore_users = _setup_users()
    old_admins = config.ADMIN_USER_IDS
    old_ch1, old_ch2 = config.REQUIRED_CHANNEL, config.REQUIRED_CHANNEL_2
    old_inv1, old_inv2 = config.CHANNEL_INVITE_LINK, config.CHANNEL_INVITE_LINK_2
    try:
        config.ADMIN_USER_IDS = {123}
        config.REQUIRED_CHANNEL = CH1
        config.REQUIRED_CHANNEL_2 = CH2
        config.CHANNEL_INVITE_LINK = "https://t.me/+first1"
        config.CHANNEL_INVITE_LINK_2 = "https://t.me/+second2"
        start = datetime(2026, 11, 28, 12, 0, tzinfo=DHAKA)
        clock = _FakeClock(start.timestamp())
        database.set_auto_asset(123, "BTCUSD_otc")
        database.set_auto_asset(123, "ETHUSD_otc")
        database.set_auto_signals(123, True)
        auto_live.set_signal_channel(db, CH1, True, ["BTCUSD_otc"])
        auto_live.set_signal_channel(db, CH2, True, ["ETHUSD_otc"])
        pending = []
        for m in range(1, 6):  # 5 BTCUSD signals -> CH1 (and the DM)
            db.insert_candles("BTCUSD_otc", [{
                "ts": datetime(2026, 11, 28, 12, m, tzinfo=DHAKA),
                "open": 100.0, "high": 100.3, "low": 99.9, "close": 100.2}])
            pending.append({"uid": 123, "asset": "BTCUSD_otc",
                            "minute": f"2026-11-28 12:{m:02d}",
                            "direction": "CALL", "mtg1": False})
        for m in range(1, 4):  # 3 ETHUSD signals -> CH2 only (so far)
            db.insert_candles("ETHUSD_otc", [{
                "ts": datetime(2026, 11, 28, 12, m, tzinfo=DHAKA),
                "open": 100.0, "high": 100.3, "low": 99.9, "close": 100.2}])
            pending.append({"uid": 123, "asset": "ETHUSD_otc",
                            "minute": f"2026-11-28 12:{m:02d}",
                            "direction": "CALL", "mtg1": False})
        auto_live._save_pending(db, pending)
        bot = FakeBot()
        clock.now += 6 * 60 + 5  # 12:06:05 — all 8 minutes decided
        asyncio.run(auto_live._auto_live_tick(bot, db, now_fn=_now_fn(clock)))
        # Results: 5 BTCUSD (DM + CH1) + 3 ETHUSD (DM + CH2).
        dm_photos = [p for p in bot.photos if p[0] == 123]
        ch1_photos = [p for p in bot.photos if p[0] == CH1]
        ch2_photos = [p for p in bot.photos if p[0] == CH2]
        assert len(dm_photos) == 8, dm_photos
        assert len(ch1_photos) == 5, ch1_photos
        assert len(ch2_photos) == 3, ch2_photos
        # Summaries: DM (5 banked, then 3 more) + CH1 (5) — CH2 (3)
        # gets none yet.
        by_chat = {}
        for chat_id, text in bot.messages:
            by_chat.setdefault(chat_id, []).append(text)
        assert len(by_chat.get(123, [])) == 1, by_chat
        assert "Accuracy: 5/5" in by_chat[123][0], by_chat[123][0]
        assert len(by_chat.get(CH1, [])) == 1, by_chat
        assert "Accuracy: 5/5" in by_chat[CH1][0], by_chat[CH1][0]
        assert CH1 in by_chat[CH1][0] or "BTCUSD-OTC" in by_chat[CH1][0], by_chat
        assert by_chat.get(CH2, []) == [], by_chat
        # Counters: DM reset to 3 (5 + 3), CH1 reset to 0, CH2 at 3.
        assert auto_live.history_count(db, 123) == 3
        assert auto_live.channel_history_count(db, CH1) == 0
        assert auto_live.channel_history_count(db, CH2) == 3
        assert auto_live._load_pending(db) == []
    finally:
        config.ADMIN_USER_IDS = old_admins
        config.REQUIRED_CHANNEL, config.REQUIRED_CHANNEL_2 = old_ch1, old_ch2
        config.CHANNEL_INVITE_LINK = old_inv1
        config.CHANNEL_INVITE_LINK_2 = old_inv2
        restore_users()
    print("PASS Fix 21) channel 5-signal summary: CH1 gets one at 5, "
          "CH2 at 3 gets none, DM summary still works")


# ---- Fix 9: Premium prices $15 / $20 ----

def test_fix9_premium_prices():
    """PREMIUM_PLANS is $2/1d, $3/5d, $15/15d, $20/1mo; the plan
    buttons carry the new prices and callback data."""
    assert handlers.PREMIUM_PLANS == [(2, 1), (3, 5), (15, 15), (20, 30)], \
        handlers.PREMIUM_PLANS
    assert dict(handlers.PREMIUM_PLANS).get(15) == 15
    assert dict(handlers.PREMIUM_PLANS).get(20) == 30
    assert dict(handlers.PREMIUM_PLANS).get(5) is None
    assert dict(handlers.PREMIUM_PLANS).get(8) is None
    db, tmp = _tmp_db()
    restore = _setup(db)
    try:
        ctx = FakeContext()
        q = FakeQuery("menu_premium")
        _drive(ctx, q, "menu_premium")
        by_cb = {b.callback_data: b for b in _last_buttons(q)}
        assert "premium_plan_15" in by_cb, by_cb
        assert "premium_plan_20" in by_cb, by_cb
        assert "premium_plan_5" not in by_cb, by_cb
        assert "premium_plan_8" not in by_cb, by_cb
        assert "$15" in by_cb["premium_plan_15"].text, by_cb
        assert "$20" in by_cb["premium_plan_20"].text, by_cb
        assert "15 days" in by_cb["premium_plan_15"].text, by_cb
        assert "1 month" in by_cb["premium_plan_20"].text, by_cb
    finally:
        restore()
    print("PASS Fix 9) Premium prices: $15/15d and $20/1mo in plans "
          "and buttons; $5/$8 gone")


def main():
    test_fix13_long_window_spans_day()
    test_fix13_long_window_via_engine()
    test_fix14_has_date_probe()
    test_fix14_checker_date_flow()
    test_fix15_payouts_board_price()
    test_fix16_candle_scan_chart()
    test_fix17_trend_scan_chart()
    test_fix18_ai_signal_3_of_4()
    test_fix18_ai_signal_display_and_chart()
    test_fix19_backtest_mtg_choice()
    test_fix20_about_high_confidence()
    test_fix21_channel_five_signal_summary()
    test_fix9_premium_prices()
    print("ALL FIXES 13-21 TESTS PASSED")


if __name__ == "__main__":
    main()
