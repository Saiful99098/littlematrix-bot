"""Load / concurrency test for BLUE FISH PRIME (LOCAL simulation only).

Run:  .venv-test/bin/python tests/load_test.py [--stage 50|100|500|1000|all]
       .venv-test/bin/python tests/load_test.py --stage 50 --seed-only

What it does: spins up N fake users (distinct ids, admin + free +
premium) and drives each one through a realistic session — /start,
then a mix of every menu function, each used several times — all
CONCURRENTLY with asyncio. A heavy subset (~10%) runs max-case FS
generation (ALL assets + 9 days + 92%). For every call it records
success / failure / latency, watches event-loop health with a
heartbeat, and probes a lightweight /start while a max-case FS is
running (Fix 33's bar: ~0.20s locally).

Safety: LOCAL ONLY. No Telegram, no Quotex, no Render, no
production Postgres. Everything runs in-process against a temp
SQLite candle DB (synthetic candles) and a temp SQLite users DB.
The harness asserts the candle DB backend is sqlite before it
starts, and patches config in-process (the same pattern the
existing tests use).

Stages: 50 -> 100 -> 500 -> 1000. If a stage shows failures,
timeouts or a frozen loop, the run stops scaling and reports the
breaking point honestly.
"""
from __future__ import annotations

import argparse
import asyncio
import random
import re
import sys
import tempfile
import time
import traceback
from datetime import datetime, timedelta, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
sys.path.insert(0, str(Path(__file__).resolve().parent))

from tests.test_fixes_13_21 import FakeBot, _setup, _tmp_db, _setup_users  # noqa: E402
from tests.test_fix_33 import _seed_fast  # noqa: E402

from bot import auto_live, config, database, handlers  # noqa: E402
from bot.candles_db import CandleDB, DHAKA  # noqa: E402

ADMIN_ID = 5618029321
CH1 = "-1001882328221"
CH2 = "-1002430590776"
INVITE1 = "https://t.me/+HDiWRJothc5hNTQ9"
INVITE2 = "https://t.me/+ZazuKd4-_GY3NWU1"

# --- assets: 92 OTC + 6 real-market, deterministic -----------------
_CURRENCIES = [
    "BTC", "ETH", "XRP", "SOL", "LTC", "BNB", "ADA", "DOGE", "DOT",
    "LINK", "AVAX", "MATIC", "ATOM", "NEAR", "EUR", "GBP", "JPY",
    "AUD", "CAD", "CHF", "NZD", "BRL", "MXN", "ZAR", "TRY", "INR",
    "PKR", "PHP", "SGD", "HKD", "SEK", "NOK", "DKK", "PLN", "CZK",
    "HUF", "ILS", "KRW", "THB", "MYR", "IDR", "VND", "EGP", "NGN",
    "KES", "MAD", "QAR", "SAR", "AED", "KWD", "BHD",
]


def _asset_names():
    otc = []
    for c in _CURRENCIES:
        otc.append(f"{c}USD_otc")
    for c in _CURRENCIES:
        if c != "EUR":
            otc.append(f"{c}EUR_otc")
    seen = set()
    out = []
    for a in otc:
        if a not in seen:
            seen.add(a)
            out.append(a)
    return out[:92], ["EURUSD", "GBPUSD", "USDJPY", "AUDUSD", "USDCAD",
                      "XAUUSD"]


OTC_ASSETS, REAL_ASSETS = _asset_names()
ALL_ASSETS = OTC_ASSETS + REAL_ASSETS
assert len(OTC_ASSETS) == 92, len(OTC_ASSETS)
assert len(REAL_ASSETS) == 6

# --- per-user fakes (mirror tests/test_fixes_13_21, per user) ------


class LoadUser:
    def __init__(self, uid, username=""):
        self.id = uid
        self.username = username or f"user{uid}"


class LoadWorkingMessage:
    """The 'Working...' message text_message edits in place."""

    def __init__(self, message_id, chat_id):
        self.message_id = message_id
        self.chat_id = chat_id
        self.texts = []
        self.markups = []

    async def edit_text(self, text, reply_markup=None, parse_mode=None):
        self.texts.append(text)
        self.markups.append(reply_markup)
        return None


class LoadMessage:
    def __init__(self, message_id, chat_id, text=None):
        self.message_id = message_id
        self.chat_id = chat_id
        self.text = text
        # A real Telegram message carries a date; the stale-button
        # guard reads it. Set to "now" so a fresh /start's menu is
        # never stale (the 2s tolerance covers sub-second skew).
        self.date = datetime.now(timezone.utc)
        self.texts = []  # reply_text calls on this message
        self.markups = []
        self.working = LoadWorkingMessage(message_id + 1000, chat_id)

    async def reply_text(self, text, reply_markup=None, parse_mode=None):
        self.texts.append(text)
        self.markups.append(reply_markup)
        return self.working


class LoadQuery:
    def __init__(self, data, uid, message_id=123):
        self.data = data
        self.message = LoadMessage(message_id, uid)
        self.texts = []
        self.markups = []

    async def answer(self, text=None, show_alert=False):
        return None

    async def edit_message_text(self, text, reply_markup=None,
                                parse_mode=None):
        self.texts.append(text)
        self.markups.append(reply_markup)
        return None

    async def edit_message_reply_markup(self, reply_markup=None):
        self.markups.append(reply_markup)
        return None


class LoadChat:
    def __init__(self, uid):
        self.id = uid


class LoadCallbackUpdate:
    def __init__(self, query, uid):
        self.callback_query = query
        self.message = None
        self.effective_user = LoadUser(uid)
        self.effective_chat = LoadChat(uid)


class LoadStartUpdate:
    def __init__(self, message, uid):
        self.message = message
        self.callback_query = None
        self.effective_user = LoadUser(uid)
        self.effective_chat = LoadChat(uid)


class LoadTextUpdate:
    def __init__(self, text, uid):
        self.message = LoadMessage(2, uid, text=text)
        self.callback_query = None
        self.effective_user = LoadUser(uid)
        self.effective_chat = LoadChat(uid)


class LoadBot(FakeBot):
    """FakeBot + the one API the referral flow needs."""

    def __init__(self, uid):
        super().__init__()
        self.uid = uid

    async def create_chat_invite_link(self, chat_id, name=None):
        class _Link:
            invite_link = f"https://t.me/+loadtest{self.uid}"
        return _Link()


class LoadContext:
    def __init__(self, bot):
        self.user_data = {}
        self.bot = bot


# --- recording -------------------------------------------------------


class Recorder:
    """Per-action results: (action, ok, latency_s, detail)."""

    def __init__(self):
        self.rows = []
        self.lock = asyncio.Lock()

    async def record(self, action, ok, latency, detail=""):
        async with self.lock:
            self.rows.append((action, bool(ok), float(latency),
                              str(detail)[:300]))

    def summary(self):
        by = {}
        for action, ok, lat, _ in self.rows:
            d = by.setdefault(action, {"n": 0, "ok": 0, "lat": []})
            d["n"] += 1
            d["ok"] += 1 if ok else 0
            d["lat"].append(lat)
        return by

    def failures(self):
        return [(a, d) for a, ok, _, d in self.rows if not ok]


# --- setup / seeding -------------------------------------------------

class Env:
    """Holds the temp DBs + config patches for one load-test run."""

    def __init__(self):
        self.candle_db = None
        self.candle_tmp = None
        self.restore_users = None
        self.restore_db = None
        self._old = {}

    def setup(self):
        # Temp users DB (same pattern as tests/test_fixes_13_21).
        self.restore_users = _setup_users()
        # Temp candle DB.
        self.candle_db, self.candle_tmp = _tmp_db()
        self.restore_db = _setup(self.candle_db)
        # Patch config in-process (tests do the same): admin id,
        # both gated channels (so the gate + member cache are
        # exercised), db mode, and force SQLite.
        for key, val in (
                ("ADMIN_USER_IDS", {ADMIN_ID}),
                ("REQUIRED_CHANNEL", CH1),
                ("REQUIRED_CHANNEL_2", CH2),
                ("CHANNEL_INVITE_LINK", INVITE1),
                ("CHANNEL_INVITE_LINK_2", INVITE2),
                ("DATABASE_URL", "")):
            self._old[key] = getattr(config, key)
            setattr(config, key, val)
        database._CONN = None
        # Safety: never touch production Postgres / Quotex.
        assert self.candle_db.backend == "sqlite", self.candle_db.backend
        assert config.DATABASE_URL == "", config.DATABASE_URL
        assert config.DATA_MODE == "db", config.DATA_MODE

    def seed(self, days=10):
        """Seed `days` full Dhaka days (ending today) for all assets.
        Returns (n_candles, seconds)."""
        today = handlers._today_date_str()
        today_d = datetime.strptime(today, "%Y-%m-%d").date()
        dates = [(today_d - timedelta(days=i)).strftime("%Y-%m-%d")
                 for i in range(days - 1, -1, -1)]
        t0 = time.monotonic()
        n = _seed_fast(self.candle_db, ALL_ASSETS, dates)
        dt = time.monotonic() - t0
        return n, dt, dates

    def teardown(self):
        for key, val in self._old.items():
            setattr(config, key, val)
        database._CONN = None
        if self.restore_db:
            self.restore_db()
        if self.restore_users:
            self.restore_users()
        if self.candle_tmp:
            self.candle_tmp.cleanup()


def _buttons_from_markup(markup):
    """All callback_data values in the last keyboard markup."""
    if markup is None:
        return []
    out = []
    for row in markup.inline_keyboard:
        for b in row:
            if getattr(b, "callback_data", None):
                out.append(b.callback_data)
    return out


def _last_text(obj):
    """Last text the bot showed this user (query edit or message)."""
    texts = getattr(obj, "texts", []) or []
    return texts[-1] if texts else ""


def _all_texts(obj):
    return list(getattr(obj, "texts", []) or [])


# --- drive helpers (one handler call each) ---------------------------


async def tap(ctx, uid, data):
    q = LoadQuery(data, uid)
    await handlers.menu_callback(LoadCallbackUpdate(q, uid), ctx)
    return q


async def send_text(ctx, uid, text):
    upd = LoadTextUpdate(text, uid)
    await handlers.text_message(upd, ctx)
    return upd


async def do_start(ctx, uid):
    msg = LoadMessage(1, uid)
    await handlers.start(LoadStartUpdate(msg, uid), ctx)
    return msg


def cancel_loops(uid):
    """Stop every refresh loop for this user (payouts/OTC/AI/admin)."""
    handlers._cancel_payouts_loop(uid)
    handlers._cancel_otc_loop(uid)
    handlers._cancel_ai_signal_loop(uid)
    handlers._cancel_admin_dash(uid)


def cancel_all_loops():
    for d in (handlers._PAYOUTS_LOOP, handlers._OTC_LOOP,
              handlers._AI_SIGNAL_LOOP, handlers._ADMIN_DASH):
        for uid in list(d):
            try:
                entry = d.pop(uid, None)
                if entry and entry.get("task"):
                    entry["task"].cancel()
            except Exception:
                pass


# --- one action: call, time, record ----------------------------------


async def _call(rec, name, coro, timeout=120.0):
    t0 = time.monotonic()
    try:
        result = await asyncio.wait_for(coro, timeout=timeout)
        await rec.record(name, True, time.monotonic() - t0, result or "")
        return result
    except asyncio.TimeoutError:
        await rec.record(name, False, time.monotonic() - t0,
                         "TIMEOUT after %.0fs" % timeout)
        return None
    except Exception:
        await rec.record(name, False, time.monotonic() - t0,
                         traceback.format_exc(limit=4))
        return None


def _ok_text(q, *needles):
    """Success when the last shown text contains any needle."""
    t = _last_text(q)
    return any(n in t for n in needles)


# --- the actions -------------------------------------------------------
# Each returns a short detail string ("" = plain success). A raised
# exception is a failure; a limit message is a SUCCESS (expected
# behaviour) and is reported as detail "limit".

async def act_start(ctx, uid):
    msg = await do_start(ctx, uid)
    t = _last_text(msg)
    if "BLUE FISH PRIME" not in t:
        raise AssertionError("no menu text: %.120s" % t)
    return "menu"


async def act_menu(ctx, uid, data, *needles):
    q = await tap(ctx, uid, data)
    t = _last_text(q)
    if needles and not any(n in t for n in needles):
        raise AssertionError("%s: no %s in %.120s" % (data, needles, t))
    if "Your limit is reached" in t:
        return "limit"
    return ""


async def act_text(ctx, uid, text, *needles):
    upd = await send_text(ctx, uid, text)
    t = _last_text(upd.message)
    if needles and not any(n in t for n in needles):
        raise AssertionError("text %r: no %s in %.120s"
                             % (text, needles, t))
    if "Your limit is reached" in t:
        return "limit"
    return ""


async def act_fs(ctx, uid, mode, market, days, pct, window,
                 timeout=180.0, asset="ALL"):
    """One full FS run: mode -> (BW market) -> asset -> days -> pct
    -> time window. Returns the result text (or raises). Only
    messages produced DURING this run are inspected (the per-user
    bot accumulates across the whole session)."""
    n0 = len(ctx.bot.messages)
    await tap(ctx, uid, "menu_futures")
    await tap(ctx, uid, f"fs_mode_{mode}")
    if mode in ("BLACKOUT FS", "WHITEOUT FS"):
        await tap(ctx, uid, f"fs_bw_market_{market}")
    if asset == "ALL":
        await tap(ctx, uid, "fs_asset_ALL")
    else:
        await tap(ctx, uid, f"fs_asset_{asset}")
    await tap(ctx, uid, "fs_next")
    await tap(ctx, uid, f"fs_days_{days}")
    await send_text(ctx, uid, str(pct))
    if window == "preset":
        q = await tap(ctx, uid, "fs_time_09:00-10:59")
        got = "\n".join(_all_texts(q) +
                        [t for _, t in ctx.bot.messages[n0:]])
    else:
        await tap(ctx, uid, "fs_time_custom")
        upd = await send_text(ctx, uid, window)
        got = "\n".join(_all_texts(upd.message.working) +
                        [t for _, t in ctx.bot.messages[n0:]])
    if "No signals found" in got:
        return "no-signals"
    if "BLUE FISH PRIME" not in got and "M1" not in got:
        raise AssertionError("no FS result: %.200s" % got)
    return "fs:%d lines" % got.count("M1")


async def act_checker(ctx, uid, mode, mtg1, lines, timeout=120.0):
    """Checker: mode -> MTG -> Today -> paste list. Returns result."""
    await tap(ctx, uid, "menu_checker")
    await tap(ctx, uid, f"checker_mode_{mode}")
    await tap(ctx, uid, "checker_mtg_1" if mtg1 else "checker_mtg_0")
    await tap(ctx, uid, "checker_date_today")
    upd = await send_text(ctx, uid, "\n".join(lines))
    got = "\n".join(_all_texts(upd.message.working) +
                    [t for _, t in ctx.bot.messages])
    if "Accuracy" not in got and "❓" not in got and "✅" not in got \
            and "❌" not in got:
        raise AssertionError("no checker result: %.200s" % got)
    return "checker"


async def act_analysis(ctx, uid, tool, n_pick=2, timeout=120.0):
    """Analysis picker: menu -> tap n_pick assets on page 0 -> Next."""
    menu = {"market": "menu_market", "counter": "menu_counter",
            "trend": "menu_trend"}[tool]
    q = await tap(ctx, uid, menu)
    btns = [b for b in _buttons_from_markup(
        q.markups[-1] if q.markups else None)
        if b.startswith(f"an_asset_{tool}_")]
    if not btns:
        raise AssertionError("no %s picker buttons" % tool)
    for b in btns[:n_pick]:
        await tap(ctx, uid, b)
    q = await tap(ctx, uid, f"an_next_{tool}")
    got = "\n".join(_all_texts(q) + [t for _, t in ctx.bot.messages])
    if "Your limit is reached" in got:
        return "limit"
    if not got.strip():
        raise AssertionError("no %s result" % tool)
    return tool


async def act_ai(ctx, uid, asset, timeout=120.0):
    await tap(ctx, uid, "menu_ai")
    upd = await send_text(ctx, uid, asset)
    got = "\n".join(_all_texts(upd.message.working) +
                    _all_texts(upd.message) +
                    [t for _, t in ctx.bot.messages])
    if "Your limit is reached" in got:
        return "limit"
    if "AI Signal" not in got and "Not enough candles" not in got \
            and "no signal" not in got.lower():
        raise AssertionError("no AI result: %.200s" % got)
    return "ai"


async def act_backtest(ctx, uid, mode, lines, days, pct, timeout=120.0):
    await tap(ctx, uid, "menu_backtest")
    await tap(ctx, uid, f"backtest_mode_{mode}")
    await send_text(ctx, uid, "\n".join(lines))
    await tap(ctx, uid, f"backtest_days_{days}")
    upd = await send_text(ctx, uid, str(pct))
    # The filter runs synchronously in text_message and edits the
    # "Filtering..." working message in place with the result; the
    # extra chunks (if any) are reply_text calls on the user's
    # message. Read the working message, not the user's message.
    got = "\n".join(_all_texts(upd.message.working) +
                    _all_texts(upd.message) +
                    [t for _, t in ctx.bot.messages])
    if "Filtered:" not in got and "could not read" not in got:
        raise AssertionError("no backtest result: %.200s" % got)
    return "backtest"


async def act_autolive(ctx, uid, toggle=True, timeout=120.0):
    """Auto Live: menu -> pick 2 markets -> Next -> toggle ON."""
    await tap(ctx, uid, "menu_autolive")
    q = await tap(ctx, uid, "autolive_pick")
    btns = [b for b in _buttons_from_markup(
        q.markups[-1] if q.markups else None)
        if b.startswith("autolive_asset_")]
    if not btns:
        raise AssertionError("no autolive picker buttons")
    for b in btns[:2]:
        await tap(ctx, uid, b)
    await tap(ctx, uid, "autolive_next")
    if toggle:
        q = await tap(ctx, uid, "autolive_toggle")
        t = _last_text(q)
        # "Turn OFF" is a BUTTON label, not message text — the menu
        # text carries "Status: ON" when the toggle worked.
        if "Status: ON" not in t and "Your limit is reached" not in t:
            raise AssertionError("autolive did not turn ON: %.120s" % t)
        return "on" if "Status: ON" in t else "limit"
    return "picked"


# --- heartbeat (event-loop health) ------------------------------------


class Heartbeat:
    """Records the largest gap between loop iterations. A healthy
    loop ticks every ~5ms; a frozen loop shows a big max gap."""

    def __init__(self, interval=0.005):
        self.interval = interval
        self.max_gap = 0.0
        self._last = None
        self._running = False
        self._task = None

    async def _run(self):
        self._last = time.monotonic()
        while self._running:
            await asyncio.sleep(self.interval)
            now = time.monotonic()
            gap = now - self._last
            if gap > self.max_gap:
                self.max_gap = gap
            self._last = now

    def start(self):
        self._running = True
        self._task = asyncio.create_task(self._run())

    async def stop(self):
        self._running = False
        if self._task is not None:
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
            self._task = None


# --- session: one user's realistic run --------------------------------

CHECKER_OTC_LIST = [
    "BTCUSD-OTC,09:02 M1 CALL",
    "BTCUSD-OTC,09:11 M1 PUT",
    "ETHUSD-OTC,10:05 M1 CALL",
    "USDMXN-OTC,11:20 M1 PUT",
    "NZDCHF-OTC,12:33 M1 CALL",
]
CHECKER_BW_LIST = [
    "BTCUSD-OTC,09:02 M1",
    "ETHUSD-OTC,10:05 M1",
    "USDMXN-OTC,11:20 M1",
    "NZDCHF-OTC,12:33 M1",
]
BACKTEST_OTC_LIST = [
    "BTCUSD-OTC,09:02 M1 CALL",
    "ETHUSD-OTC,10:05 M1 PUT",
    "USDMXN-OTC,11:20 M1 CALL",
    "NZDCHF-OTC,12:33 M1 PUT",
    "BRLUSD-OTC,13:45 M1 CALL",
]
BACKTEST_BW_LIST = [
    "BTCUSD-OTC,09:02 M1",
    "ETHUSD-OTC,10:05 M1",
    "USDMXN-OTC,11:20 M1",
    "NZDCHF-OTC,12:33 M1",
    "BRLUSD-OTC,13:45 M1",
]
FORMATTER_LIST = "BTCUSD-OTC,09:02 M1 CALL\nUSDMXN_otc,09:11 M1 CALL"


def _grant_premium(uid):
    """Give a user premium until next year (test-only direct write)."""
    future = (datetime.now() + timedelta(days=365)).isoformat()
    database._execute(
        "UPDATE users SET premium_until=? WHERE telegram_id=?",
        (future, uid))


async def run_session(uid, is_admin, is_premium, rng, rec, heavy,
                      heavy_mode):
    """One user's full session. Returns the (ctx, bot) for checks."""
    bot = LoadBot(uid)
    ctx = LoadContext(bot)
    # Small random stagger so users arrive over a short window,
    # not all in the exact same millisecond.
    await asyncio.sleep(rng.uniform(0, 0.15))
    try:
        await _call(rec, "start", act_start(ctx, uid))
        if is_premium:
            _grant_premium(uid)
        await _call(rec, "status",
                    act_menu(ctx, uid, "menu_status", "My Status"))
        await _call(rec, "about",
                    act_menu(ctx, uid, "menu_about", "Blue Fish Prime"))
        await _call(rec, "timezone",
                    act_menu(ctx, uid, "menu_timezone", "Timezone"))
        await _call(rec, "timezone_type",
                    act_text(ctx, uid, "14:30", "UTC"))
        await _call(rec, "formatter",
                    act_menu(ctx, uid, "menu_formatter", "Formatter"))
        await _call(rec, "formatter_type",
                    act_text(ctx, uid, FORMATTER_LIST, "USDMXN-OTC"))
        await _call(rec, "checker_otc",
                    act_checker(ctx, uid, "OTC", True, CHECKER_OTC_LIST))
        await _call(rec, "checker_blackout",
                    act_checker(ctx, uid, "BLACKOUT", False,
                                CHECKER_BW_LIST))
        await _call(rec, "ai",
                    act_ai(ctx, uid, "BTCUSD-OTC"))
        await _call(rec, "market",
                    act_analysis(ctx, uid, "market", n_pick=2))
        await _call(rec, "counter",
                    act_analysis(ctx, uid, "counter", n_pick=2))
        await _call(rec, "trend",
                    act_analysis(ctx, uid, "trend", n_pick=2))
        await _call(rec, "payouts",
                    act_menu(ctx, uid, "menu_payouts", "Payout"))
        await _call(rec, "otc_board",
                    act_menu(ctx, uid, "menu_otc", "OTC"))
        await _call(rec, "backtest_otc",
                    act_backtest(ctx, uid, "OTC", BACKTEST_OTC_LIST, 4, 70))
        await _call(rec, "backtest_blackout",
                    act_backtest(ctx, uid, "BLACKOUT", BACKTEST_BW_LIST,
                                 4, 70))
        await _call(rec, "fs_single",
                    act_fs(ctx, uid, "OTC FS", "OTC", 1, 70, "preset",
                           asset="BTCUSD_otc"))
        await _call(rec, "fs_all_1d",
                    act_fs(ctx, uid, "OTC FS", "OTC", 1, 70, "preset"))
        await _call(rec, "referral",
                    act_menu(ctx, uid, "menu_referral", "MATRIX"))
        await _call(rec, "premium",
                    act_menu(ctx, uid, "menu_premium", "Premium"))
        # Auto Live for a small subset only (keeps the tick light).
        if rng.random() < 0.06:
            await _call(rec, "autolive",
                        act_autolive(ctx, uid, toggle=True))
        if is_admin:
            await _call(rec, "admin_dash",
                        act_menu(ctx, uid, "menu_admin",
                                 "ADMIN DASHBOARD"))
            await _call(rec, "bot_status",
                        act_menu(ctx, uid, "menu_botstatus",
                                 "BOT STATUS"))
        if heavy:
            await _call(rec, "fs_max",
                        act_fs(ctx, uid, heavy_mode[0], heavy_mode[1],
                               9, 92, "00:00 23:00"),
                        timeout=300.0)
    finally:
        cancel_loops(uid)
    return ctx, bot


# --- /start while a max-case FS runs -----------------------------------


async def probe_start_during_heavy(rec, probe_uid_base):
    """Start one max-case FS in the background, then /start 3 fresh
    users while it runs. Returns (fs_seconds, [start_latencies])."""
    bot = LoadBot(probe_uid_base)
    ctx = LoadContext(bot)
    await do_start(ctx, probe_uid_base)

    async def _heavy():
        t0 = time.monotonic()
        await act_fs(ctx, probe_uid_base, "OTC FS", "OTC", 9, 92,
                     "00:00 23:00")
        return time.monotonic() - t0

    task = asyncio.create_task(_heavy())
    await asyncio.sleep(0.2)  # let the generation get going
    lat = []
    for i in range(3):
        uid = probe_uid_base + 1 + i
        b = LoadBot(uid)
        c = LoadContext(b)
        t0 = time.monotonic()
        try:
            await asyncio.wait_for(do_start(c, uid), timeout=30.0)
            lat.append(time.monotonic() - t0)
        except Exception:
            lat.append(-1.0)
        cancel_loops(uid)
    fs_s = await task
    for i, l in enumerate(lat):
        await rec.record("start_during_heavy", l >= 0, l,
                         "start#%d" % i if l >= 0 else "start failed")
    await rec.record("fs_max_probe", True, fs_s, "probe max-case")
    cancel_loops(probe_uid_base)
    return fs_s, lat


# --- correctness spot-checks -------------------------------------------

FS_LINE_OTC = re.compile(
    r"^([A-Za-z0-9]+(?:[-_][A-Za-z]+)?),(\d{2}:\d{2}) M1 (CALL|PUT)$")
FS_LINE_BW = re.compile(
    r"^([A-Za-z0-9]+(?:[-_][A-Za-z]+)?),(\d{2}:\d{2}) M1$")


def _strip_code(text):
    return re.sub(r"</?code>", "", text)


async def fs_format_check(rec, mode, market, days, pct, window,
                          uid):
    """One FS run + format validation of EVERY signal line (all
    chunks: the first chunk is an edit on the tapped message, the
    rest are bot.send_message calls)."""
    bot = LoadBot(uid)
    ctx = LoadContext(bot)
    await do_start(ctx, uid)
    try:
        n0 = len(bot.messages)
        await tap(ctx, uid, "menu_futures")
        await tap(ctx, uid, f"fs_mode_{mode}")
        if mode in ("BLACKOUT FS", "WHITEOUT FS"):
            await tap(ctx, uid, f"fs_bw_market_{market}")
        await tap(ctx, uid, "fs_asset_ALL")
        await tap(ctx, uid, "fs_next")
        await tap(ctx, uid, f"fs_days_{days}")
        await send_text(ctx, uid, str(pct))
        if window == "preset":
            q = await tap(ctx, uid, "fs_time_09:00-10:59")
            first = _all_texts(q)
        else:
            await tap(ctx, uid, "fs_time_custom")
            upd = await send_text(ctx, uid, window)
            first = _all_texts(upd.message.working)
        rest = [t for _, t in bot.messages[n0:]]
        got = "\n".join(first + rest)
    finally:
        cancel_loops(uid)
    lines = []
    for ln in _strip_code(got).splitlines():
        ln = ln.strip()
        if re.match(r"^[A-Za-z0-9]+(?:[-_][A-Za-z]+)?,\d{2}:\d{2} M1",
                    ln):
            lines.append(ln)
    is_bw = mode in ("BLACKOUT FS", "WHITEOUT FS")
    bad = []
    for ln in lines:
        if is_bw:
            if not FS_LINE_BW.match(ln):
                bad.append(ln)
        else:
            if not FS_LINE_OTC.match(ln):
                bad.append(ln)
    ok = not bad and len(lines) > 0
    await rec.record("fs_format_%s" % mode.replace(" ", "_").lower(),
                     ok, 0.0,
                     "lines=%d bad=%d %s" % (len(lines), len(bad),
                                             bad[:3]))
    return ok, len(lines), bad[:3]


async def checker_correctness(rec, env, uid):
    """Checker vs DB: build a list from real candles (3 true-WIN +
    3 true-LOSS lines) and verify the symbols match the DB."""
    db = env.candle_db
    today = handlers._today_date_str()
    d = datetime.strptime(today, "%Y-%m-%d").date()
    check_date = (d - timedelta(days=1)).strftime("%Y-%m-%d")
    asset = "BTCUSD_otc"
    # Pick 6 minutes with non-DOJI candles.
    picked = []
    for hhmm in ["09:02", "09:11", "10:05", "11:20", "12:33", "13:45"]:
        c = db.get_candle(asset, check_date, hhmm)
        if not c:
            continue
        from bot.signal_engine import candle_direction, normalize_candle
        direction = candle_direction(normalize_candle(c))
        if direction is None:
            continue
        picked.append((hhmm, direction))
        if len(picked) == 6:
            break
    if len(picked) < 6:
        await rec.record("checker_correctness", False, 0.0,
                         "only %d usable minutes" % len(picked))
        return False
    lines = []
    expect_win = 0
    expect_loss = 0
    for i, (hhmm, direction) in enumerate(picked):
        if i < 3:
            lines.append(f"BTCUSD-OTC,{hhmm} M1 {direction}")
            expect_win += 1
        else:
            opposite = "PUT" if direction == "CALL" else "CALL"
            lines.append(f"BTCUSD-OTC,{hhmm} M1 {opposite}")
            expect_loss += 1
    bot = LoadBot(uid)
    ctx = LoadContext(bot)
    await do_start(ctx, uid)
    try:
        # OTC, Non-MTG, typed date (yesterday).
        await tap(ctx, uid, "menu_checker")
        await tap(ctx, uid, "checker_mode_OTC")
        await tap(ctx, uid, "checker_mtg_0")
        await send_text(ctx, uid, check_date)
        upd = await send_text(ctx, uid, "\n".join(lines))
    finally:
        cancel_loops(uid)
    got = "\n".join(_all_texts(upd.message.working) +
                    [t for _, t in bot.messages])
    # Count symbols ONLY on signal lines (they contain "M1") — the
    # summary/footer also carries ✅/❌ and would inflate the count.
    wins = sum(1 for ln in got.splitlines()
               if "M1" in ln and "✅" in ln)
    losses = sum(1 for ln in got.splitlines()
                 if "M1" in ln and "❌" in ln)
    ok = (wins == expect_win and losses == expect_loss)
    await rec.record("checker_correctness", ok, 0.0,
                     "win=%d/%d loss=%d/%d" % (wins, expect_win,
                                               losses, expect_loss))
    return ok


async def isolation_check(rec):
    """Two users, distinct FS params, concurrently: each bot must
    only hold its own user's result, and the results must differ."""
    async def _one(uid, mode, market, days, pct, window):
        bot = LoadBot(uid)
        ctx = LoadContext(bot)
        await do_start(ctx, uid)
        try:
            detail = await act_fs(ctx, uid, mode, market, days, pct,
                                  window)
        finally:
            cancel_loops(uid)
        texts = [t for _, t in bot.messages]
        return uid, bot, texts, detail

    (uid_a, bot_a, texts_a, det_a), (uid_b, bot_b, texts_b, det_b) = \
        await asyncio.gather(
            _one(2000001, "BLACKOUT FS", "OTC", 9, 92, "00:00 23:00"),
            _one(2000002, "OTC FS", "OTC", 1, 70, "preset"))
    ok = True
    detail = []
    # Each bot only got its own chat_id.
    for uid, bot in ((uid_a, bot_a), (uid_b, bot_b)):
        bad = [cid for cid, _ in bot.messages if cid != uid]
        if bad:
            ok = False
            detail.append("bot %s got chat %s" % (uid, bad[:3]))
    # Results differ and are in the right format.
    joined_a = "\n".join(texts_a)
    joined_b = "\n".join(texts_b)
    if joined_a == joined_b:
        ok = False
        detail.append("identical results")
    # A is Blackout: its lines must have no direction.
    a_lines = [ln for ln in _strip_code(joined_a).splitlines()
               if re.match(r"^[A-Za-z0-9]+(?:[-_][A-Za-z]+)?,\d{2}:\d{2} M1",
                           ln.strip())]
    if a_lines and any("CALL" in ln or "PUT" in ln for ln in a_lines):
        ok = False
        detail.append("blackout lines carry direction: %s" % a_lines[:2])
    # B is OTC: its lines must have CALL/PUT.
    b_lines = [ln for ln in _strip_code(joined_b).splitlines()
               if re.match(r"^[A-Za-z0-9]+(?:[-_][A-Za-z]+)?,\d{2}:\d{2} M1",
                           ln.strip())]
    if b_lines and not all("CALL" in ln or "PUT" in ln for ln in b_lines):
        ok = False
        detail.append("otc lines lack direction: %s" % b_lines[:2])
    await rec.record("isolation", ok, 0.0,
                     "A=%s B=%s %s" % (det_a, det_b, "; ".join(detail)))
    return ok


# --- stage runner ------------------------------------------------------


def _print_stage(label, rec, wall_s, hb_max_gap, fs_probe_s, start_lat):
    by = rec.summary()
    total = sum(d["n"] for d in by.values())
    ok = sum(d["ok"] for d in by.values())
    print(f"\n===== STAGE {label} =====")
    print(f"wall={wall_s:.1f}s actions={total} ok={ok} "
          f"fail={total - ok} success={100.0 * ok / max(total, 1):.1f}%")
    print(f"event-loop max gap={hb_max_gap:.2f}s | "
          f"max-case FS={fs_probe_s:.1f}s | "
          f"/start during heavy={[('%.2f' % l) if l >= 0 else 'FAIL' for l in start_lat]}")
    for name in sorted(by):
        d = by[name]
        lats = sorted(d["lat"])
        p95 = lats[int(0.95 * len(lats)) - 1] if lats else 0.0
        print(f"  {name:22s} n={d['n']:5d} ok={d['ok']:5d} "
              f"fail={d['n'] - d['ok']:3d} max={max(lats):6.2f}s "
              f"p95={p95:6.2f}s")
    fails = rec.failures()
    if fails:
        print(f"  FAILURES ({len(fails)}):")
        seen = set()
        for action, detail in fails:
            key = (action, detail[:120])
            if key in seen:
                continue
            seen.add(key)
            print(f"    [{action}] {detail[:400]}")


async def run_stage(env, rec, n, label):
    """One stage: probe + N concurrent sessions + correctness
    checks. Returns a dict of stage numbers."""
    # Fresh user ids per stage (limits reset for new users).
    base = 1000000 + n * 100000
    # /start-during-heavy probe first (loop is otherwise idle).
    fs_probe_s, start_lat = await probe_start_during_heavy(
        rec, 3000000 + n * 10)
    hb = Heartbeat()
    hb.start()
    t0 = time.monotonic()
    heavy_modes = [("OTC FS", "OTC"), ("BLACKOUT FS", "OTC"),
                   ("WHITEOUT FS", "OTC"), ("REAL", "OTC")]
    tasks = []
    for i in range(n):
        if i == 0:
            uid = ADMIN_ID
            is_admin, is_premium = True, False
        else:
            uid = base + i
            is_admin = False
            is_premium = (i % 10 == 0)
        heavy = (i % 10 == 0 and i > 0)
        heavy_mode = heavy_modes[(i // 10) % len(heavy_modes)]
        rng = random.Random(1000 + n * 1000 + i)
        tasks.append(run_session(uid, is_admin, is_premium, rng, rec,
                                 heavy, heavy_mode))
    results = await asyncio.gather(*tasks, return_exceptions=True)
    wall = time.monotonic() - t0
    await hb.stop()
    n_exc = sum(1 for r in results if isinstance(r, BaseException))
    if n_exc:
        await rec.record("session_exception", False, 0.0,
                         "%d sessions raised" % n_exc)
    # Correctness spot-checks (light, once per stage).
    uid0 = 4000000 + n * 10
    for j, (mode, market) in enumerate(
            [("OTC FS", "OTC"), ("BLACKOUT FS", "OTC"),
             ("WHITEOUT FS", "OTC"), ("REAL", "OTC")]):
        await fs_format_check(rec, mode, market, 1, 70, "preset",
                              uid0 + j)
    await checker_correctness(rec, env, uid0 + 10)
    await isolation_check(rec)
    _print_stage(label, rec, wall, hb.max_gap, fs_probe_s, start_lat)
    return {"label": label, "n": n, "wall": wall,
            "max_gap": hb.max_gap, "fs_probe_s": fs_probe_s,
            "start_lat": start_lat}


async def autolive_tick_check(rec, env):
    """One Auto Live tick over whoever toggled ON. Returns detail."""
    bot = LoadBot(9999999)
    t0 = time.monotonic()
    try:
        sent_before = len(bot.messages)
        await auto_live._auto_live_tick(bot, env.candle_db)
        dt = time.monotonic() - t0
        await rec.record("autolive_tick", True, dt,
                         "sent=%d" % (len(bot.messages) - sent_before))
        return True, dt, len(bot.messages) - sent_before
    except Exception:
        await rec.record("autolive_tick", False, time.monotonic() - t0,
                         traceback.format_exc(limit=4))
        return False, time.monotonic() - t0, 0


# --- main --------------------------------------------------------------


def _parse_args():
    p = argparse.ArgumentParser(description="BLUE FISH PRIME load test")
    p.add_argument("--stage", choices=["50", "100", "500", "1000", "all"],
                   default="all")
    p.add_argument("--seed-only", action="store_true",
                   help="only seed the DB and exit (timing check)")
    p.add_argument("--days", type=int, default=10,
                   help="days of candles to seed (default 10)")
    return p.parse_args()


async def _amain(args):
    env = Env()
    env.setup()
    try:
        n_candles, seed_s, dates = env.seed(days=args.days)
        print(f"seeded {n_candles} candles "
              f"({len(ALL_ASSETS)} assets x {len(dates)} days) "
              f"in {seed_s:.1f}s; dates {dates[0]}..{dates[-1]}")
        if args.seed_only:
            return {}
        rec = Recorder()
        stages = {"50": 50, "100": 100, "500": 500, "1000": 1000}
        todo = [50, 100, 500, 1000] if args.stage == "all" \
            else [int(args.stage)]
        summary = {}
        for n in todo:
            # A fresh recorder per stage keeps the numbers clean.
            stage_rec = Recorder()
            out = await run_stage(env, stage_rec, n, str(n))
            summary[n] = out
            # Merge into the global recorder for the final tally.
            for row in stage_rec.rows:
                rec.rows.append(row)
            # Auto Live tick once (after the first stage, when some
            # users have toggled ON).
            if n == todo[0]:
                ok, dt, sent = await autolive_tick_check(rec, env)
                print(f"autolive tick: ok={ok} {dt:.1f}s sent={sent}")
            # Stop scaling on a bad stage: >5% failures or a loop
            # gap over 10s means something is really wrong.
            by = stage_rec.summary()
            total = sum(d["n"] for d in by.values())
            ok_n = sum(d["ok"] for d in by.values())
            if total and (total - ok_n) / total > 0.05:
                print(f"STOPPING: stage {n} failure rate "
                      f"{100.0 * (total - ok_n) / total:.1f}% > 5%")
                break
            if out["max_gap"] > 10.0:
                print(f"STOPPING: stage {n} event-loop max gap "
                      f"{out['max_gap']:.1f}s > 10s")
                break
        cancel_all_loops()
        # Final tally.
        by = rec.summary()
        total = sum(d["n"] for d in by.values())
        ok_n = sum(d["ok"] for d in by.values())
        print(f"\n===== FINAL: actions={total} ok={ok_n} "
              f"fail={total - ok_n} "
              f"success={100.0 * ok_n / max(total, 1):.1f}% =====")
        return summary
    finally:
        cancel_all_loops()
        env.teardown()


def main():
    args = _parse_args()
    asyncio.run(_amain(args))


if __name__ == "__main__":
    main()
