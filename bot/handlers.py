"""Telegram handlers — Blue Fish Prime (Render / db mode for members).

All flows are state machines stored in context.user_data.
Data source:
- DATA_MODE=db (Render): signals + CHECKER + every analysis tool read
  ONLY from the candle database (Postgres on Render, SQLite locally).
  A background collector fills the DB every 30 minutes; the past
  30 days are filled by a separate backfill collector (Fix 58).
  No Quotex login happens for signals, CHECKER
  or any menu button — that is the anti-429 design, and what lets
  many members use the bot at once.
- DATA_MODE=live + Quotex login in .env: fetch yesterday's 1-day
  candles live from Quotex with get_historical_candles() for ANY
  asset the user picks (3-at-a-time for SELECT ALL), cached to
  data/candles_<asset>_<date>.json so a second request does not
  log in again. See bot/quotex_client.py.
- Channel gate: when REQUIRED_CHANNEL is set, /start and every menu
  tap first check the user is a member of that channel (the bot must
  be an admin there); non-members get a Join button instead.
"""
from __future__ import annotations

import asyncio
import html
import inspect
import json
import logging
import re
import time
from datetime import datetime, timedelta, timezone

logger = logging.getLogger("littlematrix.handlers")

from telegram import InlineKeyboardButton, InlineKeyboardMarkup, Update
from telegram.ext import ContextTypes

from . import (auto_live, binance_pay, candles_db, collector, config,
               database, learning, live_stream, quotex_client, referral)
from .chart import draw_candles_png, draw_trend_png
from .checker import (build_lookup, check_signals, dot_date,
                      final_checker_result, format_check_results,
                      parse_checker_date, parse_signal_line,
                      split_message)
from .filters import (
    _today_t1_direction,
    filter_signals_by_db,
    format_filter_body,
    format_filter_summary,
    parse_line,
    progress_bar,
)
from .premium_emoji import BUTTON_ICONS, PREMIUM_EMOJI, pe, restore_premium_emojis
from .signal_engine import (
    ai_next_signal,
    annotate_validation,
    available_signal_dates,
    candle_direction,
    cross_asset_filter,
    diagnose_window,
    display_asset,
    ema,
    format_signals_list,
    generate_futures_signals,
    generate_futures_signals_from_stats,
    generate_prev_minute_signals,
    generate_prev_minute_signals_from_stats,
    hhmm_to_minutes,
    load_days_from_db,
    load_json_candles,
    majority_vote,
    MIN_GAP_MINUTES,
    _next_hhmm,
    normalize_candle,
    rsi,
    split_validation_dates,
    trend_direction,
    validation_floor,
)
from .text_tools import convert_timezone, format_signal_list

# Premium animated warning (CARDERS pack) — a <tg-emoji> tag, so every
# send site that includes DISCLAIMER must pass parse_mode="HTML"
# (menu_market, menu_about, _run_futures x2 via _html_mode,
# _run_ai_signal). Fix 35 (2026-11-30): the /start welcome no longer
# shows DISCLAIMER — the constant is kept only so the no-owner-name
# check in tests/test_member_release.py still has something to assert
# on; nothing sends it on /start any more.
DISCLAIMER = f"{pe('warning')} No signal guarantees profit. Signals are based on past patterns."
CONTACT_LINE = f"{pe('message')} Contact for more: <a href=\"https://t.me/LittleMatrix\">@LittleMatrix</a>"

# Feature detection for Bot API 9.4+ button fields (python-telegram-bot
# 22.7+). If a slightly older 22.x is installed, icon/style kwargs are
# simply not passed and the buttons fall back to plain text — the bot
# must never crash on a button it cannot render.
_BTN_PARAMS = inspect.signature(InlineKeyboardButton.__init__).parameters
_BTN_SUPPORTS_ICON = "icon_custom_emoji_id" in _BTN_PARAMS
_BTN_SUPPORTS_STYLE = "style" in _BTN_PARAMS


def _btn(text, callback_data, icon=None, style=None):
    """Build an InlineKeyboardButton, with a premium icon when available.

    icon: key into BUTTON_ICONS. The icon renders BEFORE the text.
    Button text is plain (no Unicode emoji): the owner wants premium-only
    buttons, so the premium icon is the button's only emoji.
    style: 'primary' only for the Premium button, 'success' only for
    SELECT ALL; every other button uses no style (clean look)."""
    kwargs = {}
    if icon and _BTN_SUPPORTS_ICON:
        kwargs["icon_custom_emoji_id"] = BUTTON_ICONS[icon]
    if style and _BTN_SUPPORTS_STYLE:
        kwargs["style"] = style
    return InlineKeyboardButton(text, callback_data=callback_data, **kwargs)


def _url_btn(text, url, icon=None):
    """Build a URL InlineKeyboardButton, with a premium icon when
    available. Same icon rule as _btn: the icon is the button's only
    emoji, the text stays plain."""
    kwargs = {}
    if icon and _BTN_SUPPORTS_ICON:
        kwargs["icon_custom_emoji_id"] = BUTTON_ICONS[icon]
    return InlineKeyboardButton(text, url=url, **kwargs)


# Premium plans (the owner, 2026-11-28): (price in USD, days).
# $2 = 1 day, $3 = 5 days, $5 = 15 days, $8 = 1 month (30 days).
PREMIUM_PLANS = [(2, 1), (3, 5), (15, 15), (20, 30)]


# Main menu: all 17 buttons carry a premium icon; their text is
# plain (premium-only, per the owner). If an icon does not render
# (old client / old library), the button still shows its text.
MAIN_MENU = [
    [_btn("Check Signals", "menu_checker", icon="checker"),
     _btn("AI Signal", "menu_ai", icon="ai")],
    [_btn("Future Signals", "menu_futures", icon="futures"),
     _btn("Market Live", "menu_market", icon="market")],
    [_btn("OTC Board", "menu_otc", icon="otc"),
     _btn("Payouts", "menu_payouts", icon="payouts")],
    [_btn("Candle Scan", "menu_counter", icon="counter"),
     _btn("Backtest Lab", "menu_backtest", icon="backtest")],
    [_btn("Trend Scan", "menu_trend", icon="trend"),
     _btn("Signal Formatter", "menu_formatter", icon="formatter")],
    [_btn("Timezone", "menu_timezone", icon="timezone"),
     _btn("My Status", "menu_status", icon="status")],
    [_btn("About", "menu_about", icon="about"),
     _btn("Auto Signals", "menu_autolive", icon="autolive")],
    [_btn("Referral — Earn Coins", "menu_referral", icon="premium")],
    [_btn("Get Premium", "menu_premium", icon="premium", style="primary")],
    [_url_btn("Contact Owner", "https://t.me/LittleMatrix", icon="contact")],
]


def main_keyboard(admin=False):
    """The main menu. The Admin Dashboard and Bot Status rows are
    appended ONLY for the owner (the owner, 2026-11-27) — no other
    user, premium or free, ever sees those options. `admin` is the
    caller's check (user.id in config.ADMIN_USER_IDS). The owner
    never sees the user-only buttons either (the owner, 2026-11-27):
    Referral and Premium are for earning/buying premium, and
    Contact Owner points at himself — those stay for the users."""
    rows = [list(r) for r in MAIN_MENU]
    if admin:
        rows = [r for r in rows
                if not any(_is_user_only_button(b) for b in r)]
        rows.append([_btn("Admin Dashboard", "menu_admin", icon="admin")])
        rows.append([_btn("Bot Status", "menu_botstatus", icon="bot_status")])
    return InlineKeyboardMarkup(rows)


# Buttons that exist for the users, not the owner: Referral and
# Premium (callback buttons) and Contact Owner (a URL button to the
# owner's own Telegram — it has no callback_data, so it is matched
# by its URL).
_USER_ONLY_CALLBACKS = {"menu_referral", "menu_premium"}
_USER_ONLY_URLS = {"https://t.me/LittleMatrix"}


def _is_user_only_button(button):
    return (getattr(button, "callback_data", None) in _USER_ONLY_CALLBACKS
            or getattr(button, "url", None) in _USER_ONLY_URLS)


def _is_admin(user_id):
    return user_id in config.ADMIN_USER_IDS


# ---------------------------------------------------------------------------
# Bot ON/OFF per tier (the owner, 2026-11-28)
# ---------------------------------------------------------------------------
# Two switches in the candle DB state (default "1" = ON): the owner
# flips them from the Admin Dashboard. When a tier is OFF, that
# tier's users get the off text instead of any tool.
_BOT_ON_FREE_KEY = "bot_on_free"
_BOT_ON_PREMIUM_KEY = "bot_on_premium"


def _bot_on_for(user_id):
    """True when the bot is ON for this user. The owner is always
    on; everyone else follows their tier's switch. A DB error never
    turns the bot off — it fails open."""
    if _is_admin(user_id):
        return True
    try:
        premium = database.is_premium(user_id)
    except Exception:
        premium = False
    key = _BOT_ON_PREMIUM_KEY if premium else _BOT_ON_FREE_KEY
    try:
        return _db().get_state(key, "1") != "0"
    except Exception:
        return True


def _bot_on_for_sync(user_id, database_url, sqlite_path):
    """Thread-safe Bot ON/OFF check (Fix 81): runs inside
    asyncio.to_thread, so a slow users/candle DB can never block
    the event loop on /start or on any tap / typed message (the
    owner, 2026-12-04 06:47: /start took ~1 min). database.
    is_premium uses this thread's own users-DB connection
    (thread-local) and the tier switch is read on a fresh
    CandleDB connection (Fix 27 pattern) — never the shared
    singletons from a thread. Same fail-open rules as
    _bot_on_for."""
    if _is_admin(user_id):
        return True
    try:
        premium = database.is_premium(user_id)
    except Exception:
        premium = False
    key = _BOT_ON_PREMIUM_KEY if premium else _BOT_ON_FREE_KEY
    db = candles_db.CandleDB(database_url=database_url,
                             sqlite_path=sqlite_path)
    try:
        return db.get_state(key, "1") != "0"
    except Exception:
        return True
    finally:
        db.close()


async def _bot_on_for_async(user_id):
    """Awaitable Bot ON/OFF check: the DB work runs off-loop."""
    base = _db()
    return await asyncio.to_thread(
        _bot_on_for_sync, user_id, base.database_url, base.sqlite_path)


def _bot_off_text(user_id):
    """The off message for this user's tier (exact wording)."""
    try:
        premium = database.is_premium(user_id)
    except Exception:
        premium = False
    if premium:
        return "The Blue Fish Prime was currently off for premium user."
    return "The Blue Fish Prime was currently off for free user."


def _bot_off_keyboard():
    """Keyboard under the off message: a switched-off user can still
    buy Premium (the purchase flow is gate-exempt), which makes them
    a premium user — so the off text always offers a way back in,
    even when they have no live menu left."""
    return InlineKeyboardMarkup([
        [_btn("Get Premium", "menu_premium", icon="premium",
              style="primary")]])


# ---------------------------------------------------------------------------
# Free-user daily limits (the owner, 2026-11-28)
# ---------------------------------------------------------------------------
# Premium users are unlimited everywhere. Free users get
# FREE_DAILY_LIMIT uses a day of each limited feature; Futures
# Signal OTC and CHECKER are unlimited for everyone (no gate).
# Auto Live has its own 30-minutes-a-day budget, enforced in the
# auto-live loop (bot/auto_live.py), not here.
_LIMITED_FEATURES = {"ai_signal", "market_live", "payouts",
                     "candle_scan", "trend_scan", "backtest", "formatter"}

# Display order + labels for the My Status "Today's limits" block
# (the owner, 2026-11-28).
_LIMIT_LABELS = [("ai_signal", "AI Signal"),
                 ("market_live", "Market Live"),
                 ("payouts", "Payouts"),
                 ("candle_scan", "Candle Scan"),
                 ("trend_scan", "Trend Scan"),
                 ("backtest", "Backtest Lab"),
                 ("formatter", "Signal Formatter")]


def _today_limits_text(user_id):
    """The 'Today's limits' block for My Status (the owner,
    2026-11-28): free users see each limited feature's uses
    today (used/3) plus Auto Live minutes (used/30). The owner
    and premium users get an empty string — they are unlimited.
    Never raises; a DB error hides the block rather than breaking
    My Status."""
    if _is_admin(user_id):
        return ""
    try:
        if database.is_premium(user_id):
            return ""
    except Exception:
        return ""
    try:
        today = _today_date_str()
        lines = ["Today's limits:"]
        for key, label in _LIMIT_LABELS:
            used = database.get_usage(user_id, key, today)
            lines.append(f"{label}: {used}/{config.FREE_DAILY_LIMIT} used")
        auto_used = database.get_usage(user_id, "auto_live", today)
        lines.append(
            f"Auto Live: {auto_used}/{config.AUTO_LIVE_FREE_MINUTES} min used")
        return "\n".join(lines)
    except Exception:
        return ""


# ---------------------------------------------------------------------------
# My Status as TEXT with animated premium emojis (Fix 69, the owner,
# 2026-12-03) — NO table, NO monospace, NO <pre>.
# ---------------------------------------------------------------------------
# Fix 68 rendered My Status as a monospace <pre> box-drawing table.
# The owner rejected it: on his Telegram Desktop client it looks
# like a code block. He first picked the image route (dev chat
# 2026-12-03 07:03), then CANCELLED it (07:11): premium emoji only
# ANIMATE (move) in a real Telegram text message — in a static
# image they would be frozen. He wants the movement more than the
# table borders, so My Status is a regular HTML message again.
#
# EVERY row carries a REAL premium emoji via pe() (<tg-emoji>
# tags with real IDs — they animate natively in Telegram). The
# ✅ ❌ ➖ inside the All-time value stay plain Unicode (the
# Checker convention, and the reference shows them that way) —
# the row's own pe() icon is what animates. The ▰/▱ win-rate
# squares are text chars, not emoji. The divider under the header
# is a line of em dashes — NOT a box-drawing char, NOT a table
# border. No <pre> anywhere in this output.
_USAGE_TABLE_ROWS = [
    ("sparkle", "ai_signal", "AI Signal"),
    ("green", "market_live", "Market Live"),
    ("money", "payouts", "Payouts"),
    ("search", "candle_scan", "Candle Scan"),
    ("up", "trend_scan", "Trend Scan"),
    ("chart", "backtest", "Backtest Lab"),
    ("refresh", "formatter", "Signal Formatter"),
    ("bell", "auto_live", "Auto Live"),
    ("lightning", "futures_otc", "Futures Signal OTC"),
    ("check", "checker", "Checker"),
]


def _win_rate_squares(pct):
    """10 progress squares for a win% (Fix 68, kept by Fix 69):
    ▰ filled = round(pct/10) — the same ▰/▱ blocks as the FS
    loading bar. Text chars, not emoji."""
    filled = max(0, min(10, int(pct / 10 + 0.5)))
    return "▰" * filled + "▱" * (10 - filled)


def _status_usage_rows(user_id):
    """(premium-emoji key, label, value) rows for the My Status
    TODAY'S USAGE section (Fix 69), or None for the admin — the
    owner has NO limits block (existing rule). Premium users are
    unlimited: every limit is ∞. Free users see REAL used/limit
    per feature from the usage table (owner clarification
    2026-12-03 07:09 — never hardcoded 0s). Returns [] (no
    section) when the DB cannot be read — a DB error hides the
    section rather than breaking My Status."""
    if _is_admin(user_id):
        return None
    try:
        unlimited = database.is_premium(user_id)
    except Exception:
        unlimited = False
    try:
        today = _today_date_str()
        rows = []
        for emoji_key, key, label in _USAGE_TABLE_ROWS:
            if key == "futures_otc" or key == "checker":
                # Unlimited for everyone and never counted.
                rows.append((emoji_key, label, "0 / ∞"))
                continue
            used = 0 if unlimited else database.get_usage(
                user_id, key, today)
            if key == "auto_live":
                limit = "∞" if unlimited else (
                    f"{config.AUTO_LIVE_FREE_MINUTES} min")
            else:
                limit = "∞" if unlimited else str(config.FREE_DAILY_LIMIT)
            rows.append((emoji_key, label, f"{used} / {limit}"))
        return rows
    except Exception:
        return []


def _status_quote(lines):
    """One My Status SECTION as a single quote (Fix 72): the
    given lines (header + rows) joined with a divider line
    between consecutive lines, all inside ONE <blockquote>.
    Premium emoji DO render inside <blockquote> (unlike <pre>,
    the Fix 68 lesson), so every row's real pe() tag sits
    inside its section quote. The quote still shows ONE closing
    quote mark (”) at its end — 2 per message, accepted by the
    owner (Fix 70's 20 per-row quotes showed 20 marks and
    failed live on Desktop, iOS AND Nicegram)."""
    divider = "————————————————"
    inner = f"\n{divider}\n".join(lines)
    return f"<blockquote>{inner}</blockquote>"


def _my_status_text(user_id, first_name=""):
    """My Status as TWO section quotes (Fix 72, owner-confirmed
    2026-12-03 12:17 after the preview mockup): quote 1 = the MY
    PROFILE section (header + 8 rows), quote 2 = the TODAY'S
    USAGE section (header + 10 rows) — each section in its OWN
    single <blockquote>, rows separated by divider lines inside
    the quote. NOT one quote wrapping the whole message, NOT
    one quote per row (Fix 70's per-row quotes failed live:
    20 closing quote marks). Every row's premium emoji is a
    REAL pe() <tg-emoji> tag INSIDE its section quote — not
    one missed (the owner, 2026-12-03 09:05, re-confirmed
    12:17). Content = the Fix 69 rows, unchanged. The header
    names the user (Telegram first name, upper-cased like the
    reference; the User ID when there is no name). All-time
    shows THREE numbers (wins · losses · draws — Fix 69 adds
    the al_draws column, DOJI counted in the Auto Live hook).
    The admin sees ONE quote only (My Profile) — no usage
    section (existing rule). No 'Official Website' row — there
    is no website; Contact is @LittleMatrix instead. Never
    raises; on a DB error the affected numbers fall back to
    0 / '—'.

    Fix 75 (owner 2026-12-03 18:31): rows are PLAIN TEXT —
    `{pe} <b>Label</b>: value` (the Fix 69 style), NO
    <code> anywhere. The Fix 72 vertical │ column is DROPPED
    with it: the │ could only align inside a monospace
    <code> segment, and the owner disliked the monospace look
    (live screenshot 2026-12-03 17:26). Do NOT try to fake the
    alignment with spaces — proportional text zigzags. Labels
    are bold again now that they are outside <code>."""
    try:
        u = database.get_or_create_user(user_id, "")
    except Exception:
        u = {}
    try:
        premium = database.is_premium(user_id)
    except Exception:
        premium = False
    until = (u.get("premium_until") or "—") if isinstance(u, dict) else "—"
    if until != "—":
        # The stored value is a full ISO timestamp
        # ("2027-01-01T18:54:35") — the list only needs the date.
        until = until[:10]
    try:
        coins = database.get_coin_balance(user_id)
    except Exception:
        coins = 0
    try:
        wins, losses, draws = database.get_al_wl(user_id)
    except Exception:
        wins, losses, draws = 0, 0, 0
    total = wins + losses
    pct = (wins * 100 // total) if total else None
    wr_text = f"{pct}%" if pct is not None else "—"
    try:
        joins = database.get_referral_stats(user_id).get("joins", 0)
    except Exception:
        joins = 0
    name = (first_name or "").strip().upper() or str(user_id)
    profile_rows = [
        ("info", "User ID", str(user_id)),
        ("crown", "Account Status", "PREMIUM" if premium else "FREE"),
        ("star", "Plan",
         "Premium — until " + until if premium else "Free"),
        ("chart", "All-time", f"✅ {wins} · ❌ {losses} · ➖ {draws}"),
        ("up", "Win rate", f"{wr_text} {_win_rate_squares(pct or 0)}"),
        ("money", "Bonus credits", str(coins)),
        ("party", "Referrals", str(joins)),
        ("message", "Contact", "@LittleMatrix"),
    ]
    usage_rows = _status_usage_rows(user_id)
    lines = [
        _status_quote(
            [f"{pe('crown')}{pe('diamond')} MY PROFILE — {name}"]
            + [f"{pe(k)} <b>{lbl}</b>: {val}"
               for k, lbl, val in profile_rows]
        ),
    ]
    if usage_rows:
        lines.append("")
        lines.append(_status_quote(
            [f"{pe('chart')} <b>TODAY'S USAGE</b>"]
            + [f"{pe(k)} <b>{lbl}</b>: {val}"
               for k, lbl, val in usage_rows]
        ))
    return "\n".join(lines)


def _free_feature_allowed(user_id, feature):
    """True when the user may run `feature` now: the owner (admin)
    and premium users always, free users while under today's limit.
    A DB error never blocks a user — it fails open."""
    if _is_admin(user_id):
        return True
    try:
        if database.is_premium(user_id):
            return True
    except Exception:
        return True
    try:
        return (database.get_usage(user_id, feature, _today_date_str())
                < config.FREE_DAILY_LIMIT)
    except Exception:
        return True


def _free_feature_use(user_id, feature):
    """Count one use of `feature` for a free user (the owner and
    premium users are never counted). Never raises."""
    if _is_admin(user_id):
        return
    try:
        if database.is_premium(user_id):
            return
    except Exception:
        return
    try:
        database.increment_usage(user_id, feature, _today_date_str())
    except Exception:
        pass


def _limit_text():
    """The limit message (the phrase 'Your limit is reached' is
    exact — the owner, 2026-11-28)."""
    return (f"{pe('warning')} Your limit is reached for today.\n\n"
            "Get Premium for unlimited use.")


def _limit_keyboard():
    """Get Premium + Back, under a limit message."""
    return InlineKeyboardMarkup([
        [_btn("Get Premium", "menu_premium", icon="premium", style="primary")],
        [_btn("Back to Menu", "menu_main", icon="back")]])


# ---------------------------------------------------------------------------
# Admin Dashboard (the owner, 2026-11-27)
# ---------------------------------------------------------------------------
# user_id -> {"task": asyncio.Task} for the live dashboard refresh.
# The refresh loop edits the dashboard message every 10 seconds with
# fresh counts; it stops after ~30 min, when the dashboard is closed
# (Back), or when the message can no longer be edited.
_ADMIN_DASH = {}
_ADMIN_DASH_MAX_RUNS = 180  # 10s x 180 = ~30 min
_ADMIN_DASH_INTERVAL_SECONDS = 10  # patched to ~0.05 in tests

# Fix 81 — Admin Dashboard payload cache (the owner, 2026-12-04
# 06:47): the 10-second loop ran get_user_stats (a full users
# scan) SYNCHRONOUSLY on the event loop, plus three get_state
# reads for the toggle buttons — every cycle. The payload (user
# counts + the three toggle states) is now fetched OFF-loop on
# its own connections and cached 60 s, so each loop cycle is an
# in-memory edit. The toggle taps invalidate the cache, so the
# re-render after a flip always shows the new state.
_ADMIN_STATS_CACHE = {"at": 0.0, "payload": None, "refreshing": False}
_ADMIN_STATS_CACHE_TTL = 60.0
_ADMIN_DASHBOARD_DEFAULT = {
    "stats": {"total": 0, "premium": 0, "free": 0, "online": 0},
    "free_on": True, "premium_on": True, "learn_on": True}


def _fetch_admin_dashboard(database_url, sqlite_path):
    """Sync dashboard payload: user counts (full users-table
    scan — database.get_user_stats runs on this thread's own
    users-DB connection, thread-local) + the three toggle states
    on a fresh CandleDB connection (Fix 27 pattern). Runs inside
    asyncio.to_thread."""
    stats = database.get_user_stats()
    db = candles_db.CandleDB(database_url=database_url,
                             sqlite_path=sqlite_path)
    try:
        free_on = db.get_state(_BOT_ON_FREE_KEY, "1") != "0"
        premium_on = db.get_state(_BOT_ON_PREMIUM_KEY, "1") != "0"
        learn_on = learning.is_learning_enabled(db)
    finally:
        db.close()
    return {"stats": stats, "free_on": free_on,
            "premium_on": premium_on, "learn_on": learn_on}


async def _refresh_admin_dashboard_cache():
    """Background refill of the dashboard cache. Never raises —
    a failed refresh leaves the stale payload in place."""
    if _ADMIN_STATS_CACHE["refreshing"]:
        return
    _ADMIN_STATS_CACHE["refreshing"] = True
    try:
        base = _db()
        payload = await asyncio.to_thread(
            _fetch_admin_dashboard, base.database_url, base.sqlite_path)
        _ADMIN_STATS_CACHE["payload"] = payload
        _ADMIN_STATS_CACHE["at"] = time.monotonic()
    except Exception as exc:
        logger.info("admin dashboard cache refresh failed: %s", exc)
    finally:
        _ADMIN_STATS_CACHE["refreshing"] = False


async def _get_admin_dashboard_cached():
    """Dashboard payload: a fresh cache returns at once; a stale
    cache ALSO returns at once and refills in the background;
    only an empty cache waits for one off-loop fetch. Never
    raises — a failed fetch falls back to the stale payload,
    else the zero/default payload (same fail-open as the old
    inline reads). Same pattern as _get_cached_assets."""
    cached = _ADMIN_STATS_CACHE["payload"]
    fresh = (cached is not None
             and time.monotonic() - _ADMIN_STATS_CACHE["at"]
             < _ADMIN_STATS_CACHE_TTL)
    if cached is None:
        try:
            base = _db()
            cached = await asyncio.to_thread(
                _fetch_admin_dashboard, base.database_url,
                base.sqlite_path)
        except Exception as exc:
            logger.info("admin dashboard fetch failed: %s", exc)
            cached = _ADMIN_DASHBOARD_DEFAULT
        _ADMIN_STATS_CACHE["payload"] = cached
        _ADMIN_STATS_CACHE["at"] = time.monotonic()
    elif not fresh:
        asyncio.create_task(_refresh_admin_dashboard_cache())
    return cached


def _invalidate_admin_dashboard_cache():
    """Drop the dashboard payload (toggle taps): the next render
    waits for one fresh off-loop fetch, so it shows the new
    state instead of the cached one."""
    _ADMIN_STATS_CACHE["payload"] = None
    _ADMIN_STATS_CACHE["at"] = 0.0
    _ADMIN_STATS_CACHE["refreshing"] = False


def _reset_admin_dashboard_cache(payload=None, age=0.0):
    """Tests only: pre-warm (or clear) the dashboard cache."""
    _ADMIN_STATS_CACHE["payload"] = payload
    _ADMIN_STATS_CACHE["at"] = time.monotonic() - age
    _ADMIN_STATS_CACHE["refreshing"] = False

# user_id -> {"task": asyncio.Task} for a running admin gap-fill.
# Only one gap-fill runs per owner at a time (a second tap is
# refused) so the bot never logs into Quotex twice for one job.
_FILL_GAPS_TASK = {}

# user_id -> {"task": asyncio.Task} for a running Catch-Up Mode job
# (Fix 56): same pattern as _FILL_GAPS_TASK — one tap starts the
# job in the background, a second tap while it runs is refused.
_CATCH_UP_TASK = {}


def _admin_dashboard_text(stats):
    now = datetime.now(candles_db.DHAKA).strftime("%H:%M:%S")
    return (f"{pe('diamond')}{pe('crown')} BLUE FISH PRIME • ADMIN DASHBOARD\n{DIVIDER}\n"
            "User counts — auto-refreshes every 10 seconds.\n"
            f"Updated: {now} (Dhaka)")


def _admin_dashboard_keyboard(stats, free_on=True, premium_on=True,
                              learn_on=True):
    """The counts themselves are display-only buttons (like the
    payouts grid): tapping one does nothing (admin_stat_noop).
    The Bot ON/OFF rows (the owner, 2026-11-28) flip the per-tier
    switches in the candle DB state; a tier that is OFF shows OFF
    and its users get the off text instead of any tool.
    Fix 81: the toggle states come from the cached dashboard
    payload — this function does NO DB reads, so the 10-second
    loop's every cycle is an in-memory edit. The defaults keep
    the old fail-open behaviour (ON) for direct callers."""
    # Fix 71: the Learning toggle — OFF makes FS ignore the
    # learned scores and run the old logic (the admin's revert
    # switch). Default ON.
    return InlineKeyboardMarkup([
        [_btn(f"Total Users: {stats['total']}", "admin_stat_noop", icon="info"),
         _btn(f"Online Now: {stats['online']}", "admin_stat_noop", icon="green")],
        [_btn(f"Premium: {stats['premium']}", "admin_stat_noop", icon="premium"),
         _btn(f"Free: {stats['free']}", "admin_stat_noop", icon="status")],
        [_btn("Fill Gaps", "admin_fill_gaps", icon="refresh")],
        [_btn("Catch-Up Mode", "admin_catch_up", icon="trend")],
        [_btn(f"Bot ON for Free Users: {'ON' if free_on else 'OFF'}",
              "admin_bot_free", icon="toggle_on" if free_on else "toggle_off")],
        [_btn(f"Bot ON for Premium Users: {'ON' if premium_on else 'OFF'}",
              "admin_bot_premium",
              icon="toggle_on" if premium_on else "toggle_off")],
        [_btn(f"Learning: {'ON' if learn_on else 'OFF'}",
              "admin_learning", icon="toggle_on" if learn_on else "toggle_off")],
        [_btn("Back to Menu", "menu_main", icon="back")]])


async def _admin_dash_loop(bot, chat_id, message_id, user_id):
    """Re-read the user counts every 10s and edit the dashboard
    message in place. The Updated clock changes on every edit, so
    Telegram never answers 'Message is not modified'.
    Fix 81: each cycle renders from the cached dashboard payload
    (60 s TTL, fetched off-loop) — the loop itself does NO DB
    work, so a slow users/candle DB can never block the loop."""
    try:
        for _ in range(_ADMIN_DASH_MAX_RUNS):
            await asyncio.sleep(_ADMIN_DASH_INTERVAL_SECONDS)
            entry = _ADMIN_DASH.get(user_id)
            if not entry or entry.get("task") is not asyncio.current_task():
                return
            payload = await _get_admin_dashboard_cached()
            try:
                await bot.edit_message_text(
                    chat_id=chat_id, message_id=message_id,
                    text=_admin_dashboard_text(payload["stats"]),
                    reply_markup=_admin_dashboard_keyboard(
                        payload["stats"], payload["free_on"],
                        payload["premium_on"], payload["learn_on"]),
                    parse_mode="HTML")
            except Exception as exc:
                logger.info("admin dashboard refresh stopped: %s", exc)
                return
    except asyncio.CancelledError:
        pass
    finally:
        entry = _ADMIN_DASH.get(user_id)
        if entry and entry.get("task") is asyncio.current_task():
            _ADMIN_DASH.pop(user_id, None)


def _cancel_admin_dash(user_id):
    entry = _ADMIN_DASH.pop(user_id, None)
    if entry and entry.get("task"):
        entry["task"].cancel()


# user_id -> {"task": asyncio.Task} for the Live Payouts board's
# 10-second auto-refresh (the owner, 2026-11-29) and the AI Signal
# result's 15-second auto-refresh. Same pattern as the Admin
# Dashboard loop: the loop edits its message in place, and it MUST
# stop the moment the user navigates away (any other tap, any typed
# message, /start) — the cancel helpers run next to
# _cancel_admin_dash at every navigation site.
_PAYOUTS_LOOP = {}
_PAYOUTS_MAX_RUNS = 180  # 10s x 180 = ~30 min
_PAYOUTS_INTERVAL_SECONDS = 10  # patched to ~0.05 in tests
_AI_SIGNAL_LOOP = {}
_AI_SIGNAL_MAX_RUNS = 120  # 15s x 120 = ~30 min
_AI_SIGNAL_INTERVAL_SECONDS = 15  # patched to ~0.05 in tests


def _cancel_payouts_loop(user_id):
    entry = _PAYOUTS_LOOP.pop(user_id, None)
    if entry and entry.get("task"):
        entry["task"].cancel()


# user_id -> {"task": asyncio.Task, "assets": list | None} for the
# OTC Board's 10-second auto-refresh (the owner, 2026-11-29 — same
# pattern as the Live Payouts board). "assets" is None in db mode
# (re-read from the DB on every refresh, so the board grows as the
# backfill adds assets) or the fixed open-asset list in live mode.
_OTC_LOOP = {}
_OTC_MAX_RUNS = 180  # 10s x 180 = ~30 min
_OTC_INTERVAL_SECONDS = 10  # patched to ~0.05 in tests


def _cancel_otc_loop(user_id):
    entry = _OTC_LOOP.pop(user_id, None)
    if entry and entry.get("task"):
        entry["task"].cancel()


def _cancel_ai_signal_loop(user_id):
    entry = _AI_SIGNAL_LOOP.pop(user_id, None)
    if entry and entry.get("task"):
        entry["task"].cancel()


def _fmt_price(v):
    """Live price format (same as the candle viewer / chart):
    >=1000 -> 2 decimals, >=100 -> 3 decimals, else 5 decimals."""
    try:
        v = float(v)
    except (TypeError, ValueError):
        return "—"
    if abs(v) >= 1000:
        return f"{v:,.2f}"
    if abs(v) >= 100:
        return f"{v:.3f}"
    return f"{v:.5f}"


async def _run_admin_dashboard(query, context, user_id):
    """Show the dashboard and start its 10-second refresh loop.
    Fix 81: the first render reads the cached dashboard payload
    (one off-loop fetch when the cache is empty)."""
    _cancel_admin_dash(user_id)
    payload = await _get_admin_dashboard_cached()
    await query.edit_message_text(
        _admin_dashboard_text(payload["stats"]),
        reply_markup=_admin_dashboard_keyboard(
            payload["stats"], payload["free_on"],
            payload["premium_on"], payload["learn_on"]),
        parse_mode="HTML")
    task = asyncio.create_task(_admin_dash_loop(
        context.bot, query.message.chat_id, query.message.message_id,
        user_id))
    _ADMIN_DASH[user_id] = {"task": task}


async def _gap_fill_once(db, date_str, session_factory, assets=None,
                         now=None):
    """One gap-fill pass. Returns the fill_gaps() tuple,
    "rate_limited" on a Quotex 429, or None on any other failure."""
    session = session_factory()
    try:
        await session.connect()
        return await collector.fill_gaps(db, session, date_str=date_str,
                                         assets=assets, now=now)
    except quotex_client.QuotexRateLimited as exc:
        logger.warning("admin gap-fill: 429 — %s", exc)
        # Fix 84: record the throttle so Catch-Up defers instead of
        # firing its 3 logins into the block.
        collector.note_login_throttle(config.COLLECTOR_429_RETRY_MINUTES * 60)
        return "rate_limited"
    except quotex_client.QuotexLoginThrottled as exc:
        # Fix 87: the throttle activated between _gap_fill_job's
        # pre-check and this connect() — defer, do not report a
        # failure. No HTTP request was made.
        logger.warning("admin gap-fill: login throttled — %s", exc)
        return "throttled"
    except Exception as exc:
        logger.warning("admin gap-fill: run failed: %s", exc)
        # Fix 84: a login refusal (403) also records the throttle.
        if collector.is_login_blocked(exc) or collector.is_rate_limited(exc):
            collector.note_login_throttle(600)
        return None
    finally:
        try:
            await session.close()
        except Exception:
            pass


async def _gap_fill_job(bot, chat_id, db=None, session_factory=None,
                        sleep=None, now=None):
    """Fill today's middle-of-day candle holes, in the background.

    Same login pattern as a collector run: one SharedQuotexSession
    login, fill_gaps() (3 assets at a time), logout. On 429 it waits
    10 minutes and retries once, like every other run. First it
    scans the DB (no login) — if there are no gaps it says so
    without logging in at all. Sends a progress message, then edits
    it with the result, so the owner taps Fill Gaps on the dashboard
    and gets the answer here without leaving Telegram. The result
    message carries a Back button (the owner, 2026-11-27) — tapping
    it turns that message back into the main menu. Returns the
    fill_gaps() tuple, or None when the run failed. Never raises.
    """
    db = db or _db()
    session_factory = session_factory or collector.SharedQuotexSession
    sleep = sleep or asyncio.sleep
    now = now or collector.dhaka_now()
    date_str = now.strftime("%Y-%m-%d")
    msg = None
    try:
        msg = await bot.send_message(
            chat_id=chat_id,
            text=f"{pe('refresh')} Gap-fill started for {date_str} — "
                 "scanning for missing candles…",
            parse_mode="HTML")
    except Exception:
        pass
    # Scan first (DB reads only, no Quotex login): if nothing is
    # missing there is no reason to log in.
    try:
        wanted = [asset for asset in db.get_assets()
                  if collector.find_gaps(db, asset, date_str, now=now)]
    except Exception as exc:
        logger.warning("admin gap-fill: scan failed: %s", exc)
        wanted = None
    if wanted == []:
        text = (f"{pe('check')} Gap-fill for {date_str}: no gaps found — "
                "all candles are already complete.")
        result = (0, 0, 0)
    elif collector.login_throttle_active():
        # Fix 84: do not fire a login into an active throttle — the
        # stream or the collector already recorded one. The owner
        # retries once it clears; the 30-min collector keeps the DB
        # fed meanwhile. No login is started at all.
        result = "throttled"
        text = (f"{pe('warning')} Gap-fill skipped — Quotex login is "
                "throttled right now, please try again later.")
    else:
        result = await _gap_fill_once(db, date_str, session_factory,
                                      assets=wanted, now=now)
        if result == "rate_limited":
            if msg is not None:
                try:
                    await bot.edit_message_text(
                        chat_id=chat_id, message_id=msg.message_id,
                        text=f"{pe('warning')} Gap-fill hit a Quotex 429 — "
                             f"retrying once in "
                             f"{config.COLLECTOR_429_RETRY_MINUTES} minutes…",
                        parse_mode="HTML")
                except Exception:
                    pass
            await sleep(config.COLLECTOR_429_RETRY_MINUTES * 60)
            result = await _gap_fill_once(db, date_str, session_factory,
                                          assets=wanted, now=now)
        if result is None or result == "rate_limited":
            text = (f"{pe('cross')} Gap-fill for {date_str} failed — "
                    "please try again later.")
        elif result == "throttled":
            # Fix 87: the throttle activated mid-run — same
            # message as the pre-check defer above.
            text = (f"{pe('warning')} Gap-fill skipped — Quotex login is "
                    "throttled right now, please try again later.")
        elif result == (0, 0, 0):
            # Gaps were found by the scan but the fetches stored
            # nothing — say so honestly instead of "no gaps".
            n_gaps = sum(len(collector.find_gaps(db, a, date_str, now=now))
                         for a in wanted)
            text = (f"{pe('warning')} Gap-fill for {date_str} found "
                    f"{n_gaps} missing minute(s) but could not fetch "
                    "them — please try again later.")
        else:
            assets, gaps, candles = result
            text = (f"{pe('check')} Gap-fill for {date_str} done: "
                    f"{assets} asset(s), {gaps} gap(s), "
                    f"{candles} new candles.")
    # The result carries a Back button (the owner, 2026-11-27): the
    # result text would otherwise sit in the chat below the menu
    # forever. Tapping Back edits THIS message into the main menu,
    # so the result goes away and the menu comes back.
    if msg is not None:
        try:
            await bot.edit_message_text(chat_id=chat_id,
                                        message_id=msg.message_id,
                                        text=text, parse_mode="HTML",
                                        reply_markup=back_keyboard())
        except Exception:
            try:
                await bot.send_message(chat_id=chat_id, text=text,
                                       parse_mode="HTML",
                                       reply_markup=back_keyboard())
            except Exception:
                pass
    else:
        try:
            await bot.send_message(chat_id=chat_id, text=text,
                                   parse_mode="HTML",
                                   reply_markup=back_keyboard())
        except Exception:
            pass
    return result if isinstance(result, tuple) else None


async def _catch_up_job(bot, chat_id, db=None, session_factory=None,
                        now=None):
    """3-session catch-up mode (Fix 56), in the background.

    The owner taps Catch-Up Mode on the admin dashboard when a lot
    of data is missing. collector.run_catch_up() does the work:
    three dedicated sessions (live / backfill / incremental),
    logged in sequentially, collecting the missing data in
    parallel, verifying completeness, then closing all three
    sessions and returning to 1-session normal mode. Sends a
    progress message, then edits it with the result, so the owner
    gets the answer here without leaving Telegram. The result
    message carries a Back button, like the gap-fill result.
    Never raises.
    """
    db = db or _db()
    session_factory = session_factory or collector.SharedQuotexSession
    now = now or collector.dhaka_now()
    msg = None
    try:
        msg = await bot.send_message(
            chat_id=chat_id,
            text=f"{pe('lightning')} Catch-Up Mode started — 3 sessions "
                 "(live / backfill / incremental) collecting the missing "
                 "data…",
            parse_mode="HTML")
    except Exception:
        pass
    try:
        result = await collector.run_catch_up(
            db, session_factory=session_factory, now=now)
    except Exception as exc:  # noqa: BLE001 - never raise out of a job
        logger.warning("admin catch-up: run crashed: %s", exc)
        result = {"started": False, "complete": False,
                  "reason": f"crashed: {exc}"}
    if result.get("reason") == "already running":
        text = (f"{pe('warning')} Catch-Up Mode is already running — "
                "please wait for it to finish.")
    elif not result.get("needed"):
        text = (f"{pe('check')} Catch-Up Mode: no significant gaps — "
                "nothing to collect.")
    elif not result.get("started"):
        text = (f"{pe('cross')} Catch-Up Mode failed to start: "
                f"{result.get('reason', 'unknown')}.")
    elif result.get("complete"):
        text = (f"{pe('check')} Catch-Up Mode done: "
                f"{result.get('passes', 0)} pass(es), "
                f"{result.get('candles_inserted', 0)} new candles — "
                "all data filled, back to 1 session (normal mode).")
    else:
        failures = result.get("session_failures") or {}
        fail_note = (" Sessions failed: " + ", ".join(
            f"{k} ({v})" for k, v in failures.items())
            if failures else "")
        text = (f"{pe('warning')} Catch-Up Mode finished with gaps "
                f"remaining: {result.get('missing_minutes_after', 0)} "
                "missing minute(s) today, "
                f"{result.get('incomplete_days_after', 0)} incomplete "
                f"day(s) — {result.get('candles_inserted', 0)} new "
                f"candles collected.{fail_note} The separate backfill "
                "collector will retry what is left.")
    if msg is not None:
        try:
            await bot.edit_message_text(chat_id=chat_id,
                                        message_id=msg.message_id,
                                        text=text, parse_mode="HTML",
                                        reply_markup=back_keyboard())
        except Exception:
            try:
                await bot.send_message(chat_id=chat_id, text=text,
                                       parse_mode="HTML",
                                       reply_markup=back_keyboard())
            except Exception:
                pass
    else:
        try:
            await bot.send_message(chat_id=chat_id, text=text,
                                   parse_mode="HTML",
                                   reply_markup=back_keyboard())
        except Exception:
            pass
    return result


def back_keyboard():
    """Single Back button only — result messages must NOT carry the
    full main menu below a long list (the user had to scroll past
    everything to find the menu). The main menu stays as its own
    message above the results in chat history."""
    return InlineKeyboardMarkup(
        [[_btn("Back to Menu", "menu_main", icon="back")]])


def _checker_result_keyboard(has_losses):
    """The keyboard under a checker result: a SHOW LOSS CANDLE
    button (only when the list has final losses — the owner,
    2026-11-28) and, below it, a SHOW PAYOUT button (Fix 77,
    same condition — the payout list shows only the losses)
    above the Back button."""
    rows = []
    if has_losses:
        rows.append([_btn("SHOW LOSS CANDLE", "checker_loss_candles",
                          icon="asset")])
        rows.append([_btn("SHOW PAYOUT", "checker_show_payout",
                          icon="money")])
    rows.append([_btn("Back to Menu", "menu_main", icon="back")])
    return InlineKeyboardMarkup(rows)


def _final_result(r):
    """Fix 78: the COUNTED result of one checker entry — the
    shared final_checker_result, so the summary (computed in
    check_signals), the loss lists below and the Fix 76 store
    hook can never disagree again (the 7-vs-6 bug: the summary
    counted MTG1-DOJI lines as LOSS while the list excluded
    them). Entries built by check_signals carry "final";
    anything older falls back to recomputing from result +
    mtg1 — an entry carries "mtg1" only when MTG mode was on
    for that LOSS entry, so its presence IS the mode flag."""
    if r.get("final"):
        return r["final"]
    return final_checker_result(r["result"], r.get("mtg1"),
                                "mtg1" in r)


def _checker_losses(results):
    """The final LOSS entries of a checker run (the owner,
    2026-11-28): the COUNTED losses (Fix 78) — M1 losses in
    non-MTG mode; in MTG mode ONLY M1 LOSS + MTG1 LOSS (an
    MTG1 WIN is a counted WIN, an MTG1 DOJI a counted DOJI).
    DOJI and NO DATA are never losses. Returns a list of
    {asset, hhmm, direction} (direction is the expected direction
    for directionless Blackout/Whiteout lines)."""
    losses = []
    for r in results:
        if _final_result(r) != "LOSS":
            continue
        losses.append({
            "asset": r["asset"],
            "hhmm": r["hhmm"],
            "direction": r.get("direction") or r.get("_expected") or "—",
        })
    return losses


def _checker_payout_losses(results):
    """Fix 77: the final LOSS entries for the SHOW PAYOUT list —
    the SAME counted-loss rule as _checker_losses (Fix 78:
    M1 losses in non-MTG mode; in MTG mode only M1 LOSS +
    MTG1 LOSS — an MTG1 WIN is a counted WIN, an MTG1 DOJI a
    counted DOJI). Returns {asset, hhmm, direction, expected}:
    `direction` is the PRINTED direction (None for
    directionless Blackout/Whiteout lines — they print with NO
    CALL/PUT, the mode's existing line shape); `expected` is the
    derived direction used as the DB lookup key for the payout
    stored at check time (None when no direction is derivable —
    that line then shows '—', never a made-up number)."""
    losses = []
    for r in results:
        if _final_result(r) != "LOSS":
            continue
        losses.append({
            "asset": r["asset"],
            "hhmm": r["hhmm"],
            "direction": r.get("direction"),
            "expected": r.get("direction") or r.get("_expected"),
        })
    return losses


def _payout_map_for_losses(db, losses, loss_date):
    """Fix 79: {(asset, hhmm, expected): payout} for a SHOW
    PAYOUT list — each payout is the snapshot NEAREST the
    loss's OWN HH:MM on loss_date (get_payout_at, +/-30 min),
    NEVER the payout live at check time (the Fix 77 bug: a
    morning 00:18 loss showed the 9 PM payout). This is the
    SINGLE source of truth for the displayed payout: the
    stored `payout` column on checker rows is NULL from this
    fix on (see _store_checker_results), so the two can never
    disagree again. Missing snapshot -> None, which
    _format_payout_list prints as '—' in the same column."""
    payouts = {}
    for loss in losses:
        key = (candles_db.normalize_asset_name(loss["asset"]),
               loss["hhmm"], loss.get("expected"))
        try:
            payouts[key] = db.get_payout_at(loss["asset"], loss_date,
                                            loss["hhmm"])
        except Exception:
            payouts[key] = None
    return payouts


def _format_payout_list(losses, payouts):
    """Fix 77: the SHOW PAYOUT text (mockup layout). Title +
    one monospace line per loss: red premium ❌ OUTSIDE the
    <code> (tg-emoji does not render inside <code>), signal
    left, payout right. The payout token is right-aligned in a
    4-char field (' 75%', '100%', '   —') and the signal prefix
    is padded to the LONGEST prefix in this list + 2 spaces, so
    every % sits at ONE shared character index and no line
    wraps (lines are ~31 chars max). BW lines print with NO
    direction. Missing payout -> '—' in the same column, NEVER
    a made-up number. `payouts` maps (asset, hhmm, direction)
    -> payout % (Fix 79: built by _payout_map_for_losses from
    the timestamped snapshots nearest each loss's own HH:MM)."""
    prefixes = []
    for loss in losses:
        prefix = f"{loss['asset']},{loss['hhmm']} M1"
        if loss.get("direction"):
            prefix += f" {loss['direction']}"
        prefixes.append(prefix)
    width = max((len(p) for p in prefixes), default=0) + 2
    lines = ["<b>LOSS SIGNALS — PAYOUT</b>"]
    for loss, prefix in zip(losses, prefixes):
        payout = payouts.get((
            candles_db.normalize_asset_name(loss["asset"]),
            loss["hhmm"],
            loss.get("expected"),
        ))
        token = f"{payout}%" if payout is not None else "—"
        lines.append(
            f"{pe('cross')} <code>{prefix:<{width}}{token:>4}</code>")
    return "\n".join(lines)


def _generated_line():
    """When this result was built (Dhaka time). A Telegram message is
    frozen once sent — a 12:52 AI Signal is still 12:52 at 12:57 —
    so every result carries its build time and is never mistaken
    for live data."""
    return f"Generated: {datetime.now(candles_db.DHAKA).strftime('%H:%M:%S')} (Dhaka)"


def _candle_age_text(last):
    """How old the last candle is ('2 min ago'), from its Dhaka
    datetime string. '' when it cannot be parsed."""
    try:
        dt = datetime.strptime(last["datetime"], "%Y-%m-%d %H:%M:%S").replace(
            tzinfo=candles_db.DHAKA)
        mins = max(0, int((datetime.now(candles_db.DHAKA) - dt).total_seconds() // 60))
    except Exception:
        return ""
    return "just now" if mins == 0 else f"{mins} min ago"


def _refresh_keyboard():
    """Refresh + Back, for result messages. Refresh re-runs exactly
    the result shown in that message (see _store_result_spec)."""
    return InlineKeyboardMarkup([
        [_btn("Refresh", "refresh", icon="refresh")],
        [_btn("Back to Menu", "menu_main", icon="back")]])


def _store_result_spec(context, query_or_mid, spec):
    """Remember what a result message shows, keyed by its message id,
    so its Refresh button re-runs exactly that result — not whatever
    the user picked afterwards. `query_or_mid` is a CallbackQuery (its
    message id is used) or a raw message id (the custom-time text
    flow's working message). Keeps the last 10 results."""
    if isinstance(query_or_mid, int):
        mid = query_or_mid
    else:
        try:
            mid = query_or_mid.message.message_id if query_or_mid.message else None
        except Exception:
            mid = None
    if mid is None:
        return
    store = context.user_data.setdefault("result_specs", {})
    store[mid] = spec
    while len(store) > 10:
        store.pop(next(iter(store)))


class _MessageQuery:
    """Adapter so a sent Message can be used where a CallbackQuery is
    expected (edit_message_text + .message.message_id) — the text
    flows (AI Signal asset input) run their tool on a working
    message instead of a tapped button."""

    def __init__(self, message):
        self.message = message

    async def edit_message_text(self, text, reply_markup=None, parse_mode=None):
        await self.message.edit_text(text, reply_markup=reply_markup,
                                     parse_mode=parse_mode)


def _fs_asset_label(asset):
    """Label for the futures progress lines: 'SELECT ALL', one asset,
    or 'N assets' for a multi-asset selection."""
    if asset == "ALL":
        return "SELECT ALL"
    if isinstance(asset, list):
        if len(asset) == 1:
            return display_asset(asset[0])
        return f"{len(asset)} assets"
    return display_asset(asset)


DIVIDER = "━━━━━━━━━━━━━━━"


def _html_mode(text):
    """parse_mode for a message: 'HTML' if it carries a premium-emoji
    tag, else None (plain). Used for results built dynamically
    (futures), so error texts without any tag are sent plain and can
    never break HTML parsing."""
    return "HTML" if "<tg-emoji" in (text or "") else None


ASSETS_PER_PAGE = 12


def _is_otc(asset):
    return asset.lower().endswith("_otc")


def _filter_assets_by_mode(assets, mode, bw_market=None):
    """OTC FS / BLACKOUT FS / WHITEOUT FS -> only _otc assets.
    REAL MARKET FS -> only non-_otc assets.
    Fix 39: for Blackout/Whiteout, bw_market="REAL" picks the
    real-market assets instead (the user chose it on the
    sub-picker); bw_market="OTC" or None keeps the OTC default."""
    if mode == "REAL":
        return [a for a in assets if not _is_otc(a)]
    if mode in ("BLACKOUT FS", "WHITEOUT FS") and bw_market == "REAL":
        return [a for a in assets if not _is_otc(a)]
    return [a for a in assets if _is_otc(a)]


def _asset_picker_keyboard(assets, page, mode, selected=None):
    """Paginated MULTI-SELECT asset picker: tap an asset to toggle it
    (a premium check appears on selected buttons), SELECT ALL toggles
    everything, Next continues with the selection. The picker stays
    on the same page — it is re-rendered in place on every tap."""
    selected = selected or set()
    kb = [[_btn("SELECT ALL", "fs_asset_ALL", icon="select_all", style="success")]]
    total_pages = max(1, (len(assets) + ASSETS_PER_PAGE - 1) // ASSETS_PER_PAGE)
    page = max(0, min(page, total_pages - 1))
    chunk = assets[page * ASSETS_PER_PAGE:(page + 1) * ASSETS_PER_PAGE]
    for i in range(0, len(chunk), 2):
        row = [_btn(display_asset(a), f"fs_asset_{a}",
                    icon="check" if a in selected else "asset")
               for a in chunk[i:i + 2]]
        kb.append(row)
    nav = []
    if page > 0:
        nav.append(_btn("Prev Page", f"fs_assets_page_{page - 1}", icon="back"))
    if page < total_pages - 1:
        nav.append(_btn("Next Page", f"fs_assets_page_{page + 1}", icon="next"))
    if nav:
        kb.append(nav)
    kb.append([_btn("Next", "fs_next", icon="next")])
    kb.append([_btn("Back", "menu_main", icon="back")])
    return InlineKeyboardMarkup(kb), page, total_pages


def _asset_picker_text(assets, page, total_pages, mode, live, selected=None):
    if config.DATA_MODE == "db":
        src = f"{pe('diamond')} Database assets ({len(assets)} for {mode})"
    elif live:
        src = f"{pe('diamond')} Live open assets ({len(assets)} for {mode})"
    else:
        src = (f"{pe('diamond')} Local test — only these 6 assets here.\n"
               "Live mode shows every open asset from Quotex.")
    return (f"{pe('diamond')} BLUE FISH PRIME • CHOOSE ASSET\n{DIVIDER}\n"
            f"{src}\nPage {page + 1}/{total_pages}\n"
            f"Selected: {len(selected or [])} — tap an asset to toggle it, then tap Next.")


# Analysis tools (AI Signal, Candle Scan, Trend Scan, Market Live) ask
# the user which market to look at first, instead of silently using
# the default asset. Same picker shape as the futures picker, but
# single-asset (no SELECT ALL) and keyed by tool.
_ANALYSIS_TOOLS = {"ai": "AI Signal", "counter": "Candle Scan",
                   "trend": "Trend Scan", "market": "Market Live"}


async def _analysis_assets():
    """DB assets for the analysis picker: OTC first (sorted), then
    real-market assets (sorted). Empty when the DB has no candles yet.

    Fix 73: reads the shared in-memory asset cache (Fix 71) instead
    of the sync _db().get_assets() on the event loop. The old code
    paid the full DISTINCT scan on EVERY picker tap (open, page,
    toggle, SELECT ALL — analysis, Auto Live and channel pickers
    alike), because the live stream's inserts invalidate the
    DB-level 60 s cache (Fix 45) constantly. Same list as before,
    just served from the cache."""
    try:
        assets = await _get_cached_assets()
    except Exception:
        return []
    otc = sorted(a for a in assets if _is_otc(a))
    real = sorted(a for a in assets if not _is_otc(a))
    return otc + real


def _analysis_picker_keyboard(assets, page, tool, selected=None):
    """Paginated MULTI-SELECT asset picker for one analysis tool:
    tap a market to toggle it (a premium check appears on selected
    buttons), SELECT ALL toggles everything, Next runs the tool for
    the selection. The picker stays on the same page — it is
    re-rendered in place on every tap."""
    selected = selected or set()
    kb = [[_btn("SELECT ALL", f"an_all_{tool}", icon="select_all", style="success")]]
    total_pages = max(1, (len(assets) + ASSETS_PER_PAGE - 1) // ASSETS_PER_PAGE)
    page = max(0, min(page, total_pages - 1))
    chunk = assets[page * ASSETS_PER_PAGE:(page + 1) * ASSETS_PER_PAGE]
    for i in range(0, len(chunk), 2):
        kb.append([_btn(display_asset(a), f"an_asset_{tool}_{a}",
                        icon="check" if a in selected else "asset")
                   for a in chunk[i:i + 2]])
    nav = []
    if page > 0:
        nav.append(_btn("Prev Page", f"an_page_{tool}_{page - 1}", icon="back"))
    if page < total_pages - 1:
        nav.append(_btn("Next Page", f"an_page_{tool}_{page + 1}", icon="next"))
    if nav:
        kb.append(nav)
    kb.append([_btn("Next", f"an_next_{tool}", icon="next")])
    kb.append([_btn("Back", "menu_main", icon="back")])
    return InlineKeyboardMarkup(kb), page, total_pages


def _analysis_picker_text(tool, page, total_pages, selected=None):
    return (f"{pe('diamond')} {_ANALYSIS_TOOLS[tool]} — pick markets {pe('chart')}\n"
            f"{DIVIDER}\nPage {page + 1}/{total_pages}\n"
            f"Selected: {len(selected or [])} — tap a market to toggle it, then tap Next.")


async def _rerender_an_picker(query, context, tool, warn=False):
    """Re-render the analysis picker in place (same page, updated
    check marks). Used on every toggle tap."""
    assets = await _analysis_assets()
    selected = context.user_data.get("an_selected") or set()
    page = context.user_data.get("an_page", 0)
    kb, page, total_pages = _analysis_picker_keyboard(assets, page, tool, selected)
    text = _analysis_picker_text(tool, page, total_pages, selected)
    if warn:
        text += f"\n\n{pe('warning')} Select at least 1 market first."
    await query.edit_message_text(text, reply_markup=kb, parse_mode="HTML")


async def _show_analysis_picker(query, context, tool):
    """Show the asset picker for one analysis tool, or the empty-DB
    message when no candles have been collected yet. Starts a fresh
    (empty) selection."""
    context.user_data["an_tool"] = tool
    context.user_data["an_selected"] = set()
    context.user_data["an_page"] = 0
    assets = await _analysis_assets()
    if not assets:
        await query.edit_message_text(
            f"{pe('cross')} No candles in the database yet.\n"
            "The separate backfill collector collects the last 30 days first.",
            reply_markup=back_keyboard(), parse_mode="HTML")
        return
    kb, page, total_pages = _analysis_picker_keyboard(assets, 0, tool)
    await query.edit_message_text(
        _analysis_picker_text(tool, page, total_pages),
        reply_markup=kb, parse_mode="HTML")


async def _show_auto_picker(query, context, page):
    """Paginated MULTI-SELECT market picker for Live Auto Signal
    (the owner, 2026-11-28): tap a market to toggle it (a premium
    check appears on selected buttons), SELECT ALL toggles
    everything, Next saves the selection. The picker stays on the
    same page — it is re-rendered in place on every tap. The
    selection lives in user_data["autolive_picked"], seeded from the
    saved markets when the picker opens."""
    assets = await _analysis_assets()
    if not assets:
        await query.edit_message_text(
            f"{pe('cross')} No candles in the database yet.\n"
            "The separate backfill collector collects the last 30 days first.",
            reply_markup=back_keyboard(), parse_mode="HTML")
        return
    picked = context.user_data.get("autolive_picked") or set()
    total_pages = max(1, (len(assets) + ASSETS_PER_PAGE - 1) // ASSETS_PER_PAGE)
    page = max(0, min(page, total_pages - 1))
    context.user_data["autolive_page"] = page
    chunk = assets[page * ASSETS_PER_PAGE:(page + 1) * ASSETS_PER_PAGE]
    kb = [[_btn("SELECT ALL", "autolive_all", icon="select_all",
               style="success")]]
    for i in range(0, len(chunk), 2):
        kb.append([_btn(display_asset(a), f"autolive_asset_{a}",
                        icon="check" if a in picked else "asset")
                   for a in chunk[i:i + 2]])
    nav = []
    if page > 0:
        nav.append(_btn("Prev Page", f"autolive_page_{page - 1}", icon="back"))
    if page < total_pages - 1:
        nav.append(_btn("Next Page", f"autolive_page_{page + 1}", icon="next"))
    if nav:
        kb.append(nav)
    kb.append([_btn("Next", "autolive_next", icon="next")])
    kb.append([_btn("Back", "menu_autolive", icon="back")])
    await query.edit_message_text(
        f"{pe('bell')} Auto Live Signal — pick markets {pe('chart')}\n"
        f"{DIVIDER}\nPage {page + 1}/{total_pages}\n"
        f"Selected: {len(picked)} — tap a market to toggle it, then tap Next.",
        reply_markup=InlineKeyboardMarkup(kb), parse_mode="HTML")


async def _show_autolive_menu(query, context, uid):
    """Render the Live Auto Signal dashboard (the owner,
    2026-11-28): the Status and Markets lines carry premium emojis,
    the explainer paragraph is gone, MTG1/Non-MTG and (owner only)
    Send to Channel are toggle buttons, and Back cancels any pending
    results. The Signals line shows progress toward the automatic
    5-signal summary. Fix 31 (2026-11-30): a Min Win % button shows
    the picked minimum history win% (75/85/95, default 85) and
    opens the % picker."""
    on = database.is_auto_subscriber(uid)
    assets = database.get_auto_assets(uid)
    mtg1 = database.get_auto_mtg1(uid)
    min_wr = database.get_auto_min_wr(uid)
    try:
        db = _db()
    except Exception:
        db = None
    done = auto_live.history_count(db, uid)
    status_icon = pe("green") if on else pe("red")
    market_line = (f"{pe('chart')} Markets: "
                   f"{', '.join(display_asset(a) for a in assets)}"
                   if assets else
                   f"{pe('chart')} Markets: not picked yet — pick markets first.")
    kb = []
    if assets:
        kb.append([_btn(f"Markets: {len(assets)} picked", "autolive_pick",
                        icon="asset")])
    else:
        kb.append([_btn("Pick markets", "autolive_pick", icon="asset")])
    kb.append([_btn(f"Mode: {'MTG1' if mtg1 else 'Non-MTG'}",
                    "autolive_mtg", icon="mtg")])
    kb.append([_btn(f"Min Win: {min_wr}%", "autolive_pct",
                    icon="filter")])
    if _is_admin(uid):
        try:
            n_on, _n_total = auto_live.signal_channels_summary(db)
        except Exception:
            n_on = 0
        label = (f"Send to Channel: {n_on} ON" if n_on
                 else "Send to Channel: OFF")
        kb.append([_btn(label, "autolive_channels", icon="admin")])
    kb.append([_btn("Turn OFF" if on else "Turn ON", "autolive_toggle",
                   icon="toggle_off" if on else "toggle_on")])
    kb.append([_btn("Back", "autolive_back", icon="back")])
    await query.edit_message_text(
        f"{pe('bell')} Auto Live Signal\n{DIVIDER}\n"
        f"{status_icon} Status: {'ON' if on else 'OFF'}\n"
        f"{market_line}\n"
        f"{pe('diamond')} Signals: {done}/5",
        reply_markup=InlineKeyboardMarkup(kb), parse_mode="HTML")


async def _show_autolive_pct_menu(query, context, uid):
    """Min Win % picker for Live Auto Signal (Fix 31, 2026-11-30):
    the history win rate a signal needs, on top of the 4-of-4
    checks — 75 / 85 / 95, default 85. The currently selected
    option carries the premium check icon (the same selected-mark
    the market picker uses); tapping an option stores it and
    returns to the dashboard."""
    current = database.get_auto_min_wr(uid)
    kb = [[_btn(f"{pct}%", f"autolive_pct_{pct}",
                icon="check" if pct == current else None)
           for pct in database.AUTO_MIN_WR_OPTIONS]]
    kb.append([_btn("Back", "menu_autolive", icon="back")])
    await query.edit_message_text(
        f"{pe('bell')} Auto Live Signal — Min Win %\n{DIVIDER}\n"
        "Signals need at least this history win rate "
        "(past 8 days, same time).\n"
        f"Current: {current}%",
        reply_markup=InlineKeyboardMarkup(kb), parse_mode="HTML")


async def _show_channel_picker(query, context, uid):
    """Pick which channel(s) get Auto Live signals (the owner,
    2026-11-28): one button per configured channel with its ON/OFF
    state and asset count; tap one to edit which assets it gets.
    A channel that is ON receives signals for its assets; both can
    be ON at once and the signal goes to both."""
    try:
        db = _db()
    except Exception:
        db = None
    try:
        cfg = auto_live.get_signal_channels(db) if db is not None else {}
    except Exception:
        cfg = {}
    kb = []
    for ch_id, _link in config.required_channels():
        ch_cfg = cfg.get(str(ch_id)) or {}
        on = bool(ch_cfg.get("on"))
        n = len(ch_cfg.get("assets") or [])
        label = _signal_channel_label(ch_id)
        text = f"{label}: {'ON' if on else 'OFF'}" + (f" ({n} assets)" if on else "")
        kb.append([_btn(text, f"sigch_pick_{ch_id}",
                        icon="toggle_on" if on else "toggle_off")])
    kb.append([_btn("Back", "menu_autolive", icon="back")])
    await query.edit_message_text(
        f"{pe('bell')} Auto Live Signal — Send to Channel {pe('crown')}\n"
        f"{DIVIDER}\n"
        "Tap a channel to pick which assets it gets.\n"
        "A channel that is ON receives signals for its assets.",
        reply_markup=InlineKeyboardMarkup(kb), parse_mode="HTML")


async def _show_sigch_picker(query, context):
    """Multi-select asset picker for one signal channel (the owner,
    2026-11-28): tap assets to toggle them, Next saves the selection
    and turns the channel ON; Back leaves it unchanged; Turn OFF
    (when the channel is ON) stops sending to it but keeps the
    saved assets. Signals only exist for markets picked in Auto
    Live, so only those are ever sent."""
    channel_id = context.user_data.get("sigch_channel")
    assets = await _analysis_assets()
    if not assets:
        await query.edit_message_text(
            f"{pe('cross')} No candles in the database yet.\n"
            "The separate backfill collector collects the last 30 days first.",
            reply_markup=back_keyboard(), parse_mode="HTML")
        return
    picked = context.user_data.get("sigch_picked") or set()
    total_pages = max(1, (len(assets) + ASSETS_PER_PAGE - 1) // ASSETS_PER_PAGE)
    page = max(0, min(context.user_data.get("sigch_page", 0), total_pages - 1))
    context.user_data["sigch_page"] = page
    chunk = assets[page * ASSETS_PER_PAGE:(page + 1) * ASSETS_PER_PAGE]
    kb = [[_btn("SELECT ALL", "sigch_all", icon="select_all",
               style="success")]]
    for i in range(0, len(chunk), 2):
        kb.append([_btn(display_asset(a), f"sigch_asset_{a}",
                        icon="check" if a in picked else "asset")
                   for a in chunk[i:i + 2]])
    nav = []
    if page > 0:
        nav.append(_btn("Prev Page", f"sigch_page_{page - 1}", icon="back"))
    if page < total_pages - 1:
        nav.append(_btn("Next Page", f"sigch_page_{page + 1}", icon="next"))
    if nav:
        kb.append(nav)
    try:
        db = _db()
        cfg = auto_live.get_signal_channels(db) if db is not None else {}
    except Exception:
        cfg = {}
    ch_on = bool((cfg.get(str(channel_id)) or {}).get("on")) if channel_id else False
    if ch_on:
        kb.append([_btn("Turn OFF this channel", "sigch_off",
                        icon="toggle_off")])
    kb.append([_btn("Next", "sigch_next", icon="next")])
    kb.append([_btn("Back", "sigch_back", icon="back")])
    label = _signal_channel_label(channel_id) if channel_id else "Channel"
    await query.edit_message_text(
        f"{pe('bell')} Send to Channel — {label} {pe('chart')}\n"
        f"{DIVIDER}\nPage {page + 1}/{total_pages}\n"
        f"Selected: {len(picked)} — tap an asset to toggle it, then tap Next.\n"
        "Signals only exist for markets picked in Auto Live, so only those are sent.",
        reply_markup=InlineKeyboardMarkup(kb), parse_mode="HTML")


def parse_custom_time(text):
    """Parse '09:00 10:59' / '09:00-10:59' / '9:00-10:59' / '09:00,10:59'.

    Returns ("HH:MM", "HH:MM") normalised, or None if invalid
    (bad hour/minute, or end <= start)."""
    found = re.findall(r"(\d{1,2}):(\d{1,2})", text or "")
    if len(found) != 2:
        return None
    times = []
    for h, m in found:
        h, m = int(h), int(m)
        if not (0 <= h <= 23 and 0 <= m <= 59):
            return None
        times.append(f"{h:02d}:{m:02d}")
    if times[1] <= times[0]:
        return None
    return times[0], times[1]


def _yesterday_date_str():
    try:
        from zoneinfo import ZoneInfo
        tz = ZoneInfo("Asia/Dhaka")
    except Exception:
        tz = timezone(timedelta(hours=6))
    now = datetime.now(tz)
    return (now - timedelta(days=1)).strftime("%Y-%m-%d")


def _today_date_str():
    """Today's date in Asia/Dhaka (UTC+6)."""
    try:
        from zoneinfo import ZoneInfo
        tz = ZoneInfo("Asia/Dhaka")
    except Exception:
        tz = timezone(timedelta(hours=6))
    return datetime.now(tz).strftime("%Y-%m-%d")


def _db():
    """The candle DB (Postgres on Render, SQLite locally)."""
    return candles_db.get_candle_db()


def _effective_date():
    """Live mode: yesterday (real date). db mode: today (DB covers it)."""
    if config.DATA_MODE == "db":
        return _today_date_str()
    return _yesterday_date_str()


async def get_candles_for(asset, date_str):
    """Fetch candles for ANY asset (async — must be awaited).

    Order: candle DB first (DATA_MODE=db — no Quotex login) ->
    live Quotex (DATA_MODE=live + login, yesterday only) ->
    data/candles_<asset>_<date>.json if collected before.
    Returns (candles list, source_str). Candles are raw dicts with
    datetime + O/H/L/C (or open/high/low/close + time).
    Login/fetch failures return (None, 'error: ...') with the reason,
    instead of silent 'no-data', so the user can see what failed.
    """
    asset = asset.replace("-", "_")
    # 0) Candle database (db mode): signals + CHECKER read from here,
    #    never from Quotex. Covers today 00:00-now too.
    if config.DATA_MODE == "db":
        try:
            db_candles = _db().get_candles(asset, date_str)
        except Exception as exc:
            return None, f"error: database read failed: {exc}"
        if db_candles:
            return db_candles, "db"
    # 1) Live fetch (also checks memory + data/ cache inside).
    if config.DATA_MODE == "live":
        try:
            live = await quotex_client.fetch_yesterday_candles(asset, date_str)
        except quotex_client.QuotexRateLimited as exc:
            return None, str(exc)
        except Exception as exc:
            return None, f"error: {exc}"
        if live:
            return live, "live"
    # 2) Collected JSON file in data/ (e.g. from collect_yesterday.py).
    try:
        from pathlib import Path
        path = Path(config.BASE_DIR) / "data" / f"candles_{asset}_{date_str}.json"
        if path.exists():
            _, candles = load_json_candles(path)
            # load_json_candles returns normalized candles; convert back
            # to raw-like dicts the engine also accepts (it normalizes).
            raw = [{"datetime": c["datetime"], "O": c["open"], "H": c["high"],
                    "L": c["low"], "C": c["close"]} for c in candles]
            if raw:
                return raw, "file"
    except Exception:
        pass
    return None, "no-data"


# ---------------------------------------------------------------------------
# Channel membership gate
# ---------------------------------------------------------------------------
_member_cache = {}  # (user_id, channels_tuple) -> (unix_ts, is_member); 10-min TTL
_member_channel_cache = {}  # (user_id, channel_id) -> (unix_ts, is_member); 10-min TTL


def _signal_channel_label(channel_id):
    """Display name for a signal channel: Blue Fish first, Channel 2
    second (the owner, 2026-11-28)."""
    cid = str(channel_id)
    if cid == (config.REQUIRED_CHANNEL or "").strip():
        return "Blue Fish"
    if cid == (config.REQUIRED_CHANNEL_2 or "").strip():
        return "Channel 2"
    return "Channel"


def _channel_join_url_for(channel_id, invite_link):
    """Join URL for one channel: its invite link wins, else
    t.me/<channel> (for @usernames and numeric ids)."""
    invite = (invite_link or "").strip()
    if invite:
        return invite
    ch = (channel_id or "").strip()
    if not ch:
        return None
    if ch.startswith("https://"):
        return ch
    if ch.startswith("@"):
        return "https://t.me/" + ch[1:]
    return "https://t.me/" + ch


def _channel_join_url():
    """Join URL for the first (Blue Fish) channel — kept for the
    existing single-channel callers/tests."""
    chs = config.enforced_channels()
    if not chs:
        return None
    ch_id, link = chs[0]
    return _channel_join_url_for(ch_id, link)


def _clear_member_cache(user_id):
    """Drop every cached gate result for one user (the "I Joined —
    Check Again" re-check must hit Telegram, not the cache)."""
    for key in [k for k in _member_cache if k[0] == user_id]:
        _member_cache.pop(key, None)
    for key in [k for k in _member_channel_cache if k[0] == user_id]:
        _member_channel_cache.pop(key, None)


async def _check_one_channel(bot, user_id, channel_id, use_cache=True):
    """True when the user is a member of one channel, False when
    definitely not, None when the check itself fails (fail open —
    treat as member, never cached)."""
    import time as _time
    if use_cache:
        hit = _member_channel_cache.get((user_id, channel_id))
        if hit and _time.time() - hit[0] < 600:
            return hit[1]
    try:
        member = await bot.get_chat_member(chat_id=channel_id, user_id=user_id)
        ok = member.status in ("member", "administrator", "creator", "restricted")
    except Exception as exc:
        logger.warning("channel gate check failed (%s): %s — letting user through",
                       channel_id, exc)
        return None
    _member_channel_cache[(user_id, channel_id)] = (_time.time(), ok)
    return ok


async def _is_channel_member(bot, user_id, use_cache=True):
    """True when the user may use the bot: no gate configured, or the
    user is a member/admin/creator of EVERY enforced channel (the
    owner, 2026-11-28: members must join BOTH channels). A check that
    itself fails (bot not admin in the channel, wrong id) fails OPEN
    with a loud log — a config mistake must never lock out members."""
    channels = config.enforced_channels()
    if not channels:
        return True
    import time as _time
    key = (user_id, tuple(c[0] for c in channels))
    if use_cache:
        hit = _member_cache.get(key)
        if hit and _time.time() - hit[0] < 600:
            return hit[1]
    ok = True
    for ch_id, _link in channels:
        res = await _check_one_channel(bot, user_id, ch_id, use_cache=use_cache)
        if res is False:
            ok = False
            break
        # res None (check error) -> fail open for that channel.
    _member_cache[key] = (_time.time(), ok)
    return ok


async def _missing_channels(bot, user_id):
    """Enforced channels the user has NOT joined (for the Join
    buttons). A channel whose check errors is treated as joined
    (fail open). Uses the per-channel cache, so it adds no Telegram
    calls when the gate just ran."""
    missing = []
    for ch_id, link in config.enforced_channels():
        res = await _check_one_channel(bot, user_id, ch_id, use_cache=True)
        if res is False:
            missing.append((ch_id, link))
    return missing


def _join_keyboard(missing=None):
    """One Join button per channel the user still has to join
    (default = all enforced channels), plus "I Joined — Check
    Again" and Back."""
    if missing is None:
        missing = config.enforced_channels()
    rows = []
    multi = len(config.enforced_channels()) > 1
    for ch_id, link in missing:
        url = _channel_join_url_for(ch_id, link)
        if url:
            label = (f"Join {_signal_channel_label(ch_id)}"
                     if multi else "Join Now")
            rows.append([_url_btn(label, url, icon="join")])
    rows.append([_btn("I Joined — Check Again", "check_member", icon="joined")])
    rows.append([_btn("Back", "menu_main", icon="back")])
    return InlineKeyboardMarkup(rows)


def _join_gate_text():
    chs = config.enforced_channels()
    if len(chs) >= 2:
        return (f"{pe('diamond')} Join both channels to use this bot {pe('fire')}\n{DIVIDER}\n\n"
                "BLUE FISH PRIME is free for members of the Blue Fish trading community.\n"
                "Join both channels first, then tap \"I Joined\" — the bot will welcome you "
                "and unlock the tools.")
    return (f"{pe('diamond')} Join the channel to use this bot {pe('fire')}\n{DIVIDER}\n\n"
            "BLUE FISH PRIME is free for members of the Blue Fish trading community.\n"
            "Join the channel first, then tap \"I Joined\" — the bot will welcome you "
            "and unlock the tools.")


# ---------------------------------------------------------------------------
# DB-backed analysis tools (AI Signal / Candle Scan / Trend Scan)
# ---------------------------------------------------------------------------
def _default_analysis_asset():
    """Asset for the one-tap analysis tools: BTCUSD-OTC first (most
    members watch it), else the OTC asset with the most candles today,
    else any asset with the most candles today. None when the DB is empty."""
    db = _db()
    try:
        today = _today_date_str()
        counts = {}
        for a in db.get_assets():
            n = db.count_candles(a, today)
            if n:
                counts[a] = n
        if not counts:
            return None
        for pref in ("BTCUSD_otc", "ETHUSD_otc", "EURUSD_otc"):
            if counts.get(pref, 0) >= 60:
                return pref
        otc = {a: n for a, n in counts.items() if a.endswith("_otc")}
        pool = otc or counts
        return max(pool, key=pool.get)
    except Exception:
        return None


def _db_recent_candles(asset, n):
    """Last `n` normalized candles of today for one asset, or [].
    Fix 46: get_recent_candles() fetches at most `n` rows instead
    of the full day (1440) that get_candles() + [-n:] loaded."""
    try:
        candles = _db().get_recent_candles(asset, n, _today_date_str())
    except Exception:
        return []
    return [normalize_candle(c) for c in candles]


def _is_stale_menu_button(query, context, uid):
    """True when a tapped button lives on a message sent before the
    user's last fresh /start (the owner, 2026-11-28): after /start
    starts the menu anew, the old buttons above no longer work. The
    2-second tolerance covers Telegram's 1-second message-date
    resolution, so the fresh menu itself is never stale. Returns
    False when no /start is recorded or the message has no date."""
    started = context.user_data.get("menu_started_at")
    if started is None:
        started = database.get_menu_started_at(uid)
        if started:
            context.user_data["menu_started_at"] = started
    if not started:
        return False
    msg = query.message
    if msg is None or getattr(msg, "date", None) is None:
        return False
    try:
        return msg.date.timestamp() < float(started) - 2
    except Exception:
        return False


async def start(update: Update, context: ContextTypes.DEFAULT_TYPE):
    user = update.effective_user
    # A fresh /start (a real message, not an edit of an old one)
    # retires every button above it: record the moment now, before
    # the new menu is sent, so the fresh menu itself stays live.
    if update.message is not None:
        started = datetime.now(timezone.utc).timestamp()
        context.user_data["menu_started_at"] = started
        try:
            # Fix 81: users-DB write off-loop (thread-local
            # connection) — a slow DB must never block /start.
            await asyncio.to_thread(
                database.set_menu_started_at, user.id, started)
        except Exception:
            pass
    _cancel_admin_dash(user.id)
    _cancel_payouts_loop(user.id)
    _cancel_otc_loop(user.id)
    _cancel_ai_signal_loop(user.id)
    # Fix 81: get_or_create_user off-loop (same reason).
    await asyncio.to_thread(
        database.get_or_create_user, user.id, user.username or "")
    # Bot ON/OFF per tier (the owner, 2026-11-28): when the owner
    # switched the bot off for this user's tier, /start answers
    # with the off text instead of the menu.
    if not await _bot_on_for_async(user.id):
        off = await asyncio.to_thread(_bot_off_text, user.id)
        if update.message:
            await update.message.reply_text(
                off, reply_markup=_bot_off_keyboard(), parse_mode="HTML")
        elif update.callback_query:
            await update.callback_query.edit_message_text(
                off, reply_markup=_bot_off_keyboard(), parse_mode="HTML")
        return
    if not await _is_channel_member(context.bot, user.id):
        text = _join_gate_text()
        missing = await _missing_channels(context.bot, user.id)
        if update.message:
            await update.message.reply_text(text, reply_markup=_join_keyboard(missing),
                                            parse_mode="HTML")
        elif update.callback_query:
            await update.callback_query.edit_message_text(
                text, reply_markup=_join_keyboard(missing), parse_mode="HTML")
        return
    text = (f"{pe('diamond')}{pe('lightning')} BLUE FISH PRIME — Trading Terminal {pe('sparkle')}\n"
            f"Created by LITTLE MATRIX {pe('crown')}\n"
            f"Pick a tool below to start. {pe('fire')}\n"
            f"{CONTACT_LINE}")
    if update.message:
        await update.message.reply_text(text, reply_markup=main_keyboard(admin=_is_admin(user.id)),
                                        parse_mode="HTML")
    elif update.callback_query:
        await update.callback_query.edit_message_text(
            text, reply_markup=main_keyboard(admin=_is_admin(user.id)), parse_mode="HTML")


async def _rerender_fs_picker(query, context, warn=False):
    """Re-render the futures asset picker in place (same page, updated
    check marks). Used on every toggle tap."""
    assets = context.user_data.get("fs_assets") or config.SAMPLE_ASSETS
    mode = context.user_data.get("fs_mode", "OTC FS")
    live = config.DATA_MODE == "live" and config.has_quotex_login()
    page = context.user_data.get("fs_assets_page", 0)
    selected = context.user_data.get("fs_selected") or set()
    kb, page, total_pages = _asset_picker_keyboard(assets, page, mode, selected)
    text = _asset_picker_text(assets, page, total_pages, mode, live, selected)
    if warn:
        text += f"\n\n{pe('warning')} Select at least 1 asset first."
    await query.edit_message_text(text, reply_markup=kb, parse_mode="HTML")


# Fix 71 (the owner, 2026-12-03): the 4 FS mode buttons (OTC /
# BLACKOUT / WHITEOUT / REAL MARKET FS) felt slow. NOT because
# the callback was unanswered — menu_callback answers FIRST —
# but because _show_fs_asset_picker ran the sync
# _db().get_assets() (a full DISTINCT scan, plus a possible
# reconnect) directly on the event loop before the picker could
# render, and the live stream / collector inserts invalidate the
# 60 s get_assets cache constantly, so mode clicks paid the full
# scan almost every time. The picker now renders from this small
# in-memory asset-list cache: a fresh cache renders instantly; a
# stale cache ALSO renders instantly and a background refresh
# (own DB connection, the Fix 27 pattern — never the shared
# singleton from a thread) refills it, so the next click sees
# fresh assets. Only the very first click after startup (empty
# cache) waits for one fetch — there is no list to render
# without it. Asset / days / % / Generate buttons are NOT
# touched (the owner, 2026-12-03 10:05 — 4 mode buttons only).
_FS_ASSETS_CACHE = {"at": 0.0, "assets": None, "refreshing": False}
_FS_ASSETS_CACHE_TTL = 60.0


def _fetch_fs_assets(database_url, sqlite_path):
    """Sync asset-list fetch on its OWN CandleDB connection
    (Fix 27 pattern — psycopg2 / sqlite3 connections must not
    be shared across threads). Runs inside asyncio.to_thread."""
    db = candles_db.CandleDB(database_url=database_url,
                             sqlite_path=sqlite_path)
    try:
        return db.get_assets()
    finally:
        db.close()


async def _refresh_fs_assets_cache():
    """Background refill of the FS asset-list cache. Never
    raises — a failed refresh leaves the stale list in place
    and the next click retries it."""
    if _FS_ASSETS_CACHE["refreshing"]:
        return
    _FS_ASSETS_CACHE["refreshing"] = True
    try:
        base = _db()
        assets = await asyncio.to_thread(
            _fetch_fs_assets, base.database_url, base.sqlite_path)
        _FS_ASSETS_CACHE["assets"] = assets
        _FS_ASSETS_CACHE["at"] = time.monotonic()
    except Exception as exc:
        logger.info("fs asset cache refresh failed: %s", exc)
    finally:
        _FS_ASSETS_CACHE["refreshing"] = False


async def _get_cached_assets():
    """The SHARED asset list for every picker (Fix 73): the same
    60 s in-memory cache the FS picker got in Fix 71, now also
    behind the analysis / Auto Live / channel pickers and the OTC
    Board. A fresh cache returns at once; a stale cache ALSO
    returns at once and refills in the background; only an empty
    cache (the first click after startup) waits for one off-loop
    fetch. This is the Fix 71 fix generalised: the DB-level
    get_assets() cache (Fix 45) is invalidated on every candle
    insert, and the live stream inserts constantly — so WITHOUT
    this cache every picker tap paid the full DISTINCT scan on
    the event loop. Returns a fresh list copy."""
    cached = _FS_ASSETS_CACHE["assets"]
    fresh = (cached is not None
             and time.monotonic() - _FS_ASSETS_CACHE["at"]
             < _FS_ASSETS_CACHE_TTL)
    if cached is None:
        base = _db()
        cached = await asyncio.to_thread(
            _fetch_fs_assets, base.database_url, base.sqlite_path)
        _FS_ASSETS_CACHE["assets"] = cached
        _FS_ASSETS_CACHE["at"] = time.monotonic()
    elif not fresh:
        asyncio.create_task(_refresh_fs_assets_cache())
    return list(cached)


async def _show_fs_asset_picker(query, context, mode):
    """Show the futures asset picker for `mode` (db or live).

    Fix 39: for Blackout/Whiteout the asset pool follows the
    user's market choice (user_data["fs_bw_market"]: "OTC" or
    "REAL"); every other mode is unchanged."""
    bw_market = context.user_data.get("fs_bw_market")
    # db mode: assets come from the candle database — no Quotex
    # login here. If the backfill has not finished yet, the DB
    # may be empty; the picker then shows a message instead.
    if config.DATA_MODE == "db":
        # Fix 71: render from the shared asset-list cache — the
        # picker appears immediately after the mode click, with NO
        # heavy work on the event loop at click time (see
        # _get_cached_assets).
        db_assets = await _get_cached_assets()
        assets = _filter_assets_by_mode(db_assets, mode, bw_market)
        if assets:
            live = False
            context.user_data["open_assets"] = db_assets
            context.user_data["fs_assets"] = assets
            context.user_data["fs_assets_page"] = 0
            kb, page, total_pages = _asset_picker_keyboard(assets, 0, mode)
            await query.edit_message_text(
                _asset_picker_text(assets, page, total_pages, mode, live),
                reply_markup=kb, parse_mode="HTML")
            return
        await query.edit_message_text(
            f"{pe('hourglass')} The database is still collecting — no candles yet. {pe('diamond')}\n"
            "The separate backfill collector collects the last 30 days first. "
            "Please try again in a bit.",
            reply_markup=back_keyboard(), parse_mode="HTML")
        return
    # Live mode: show EVERY open asset from Quotex (get_all_assets).
    # No login / fetch failure: fall back to the 6 known assets.
    assets = None
    live = False
    if config.DATA_MODE == "live" and config.has_quotex_login():
        try:
            await query.edit_message_text(
                f"{pe('hourglass')} Connecting to Quotex... {pe('diamond')}",
                parse_mode="HTML")
            await asyncio.sleep(0.4)
            open_assets = await quotex_client.get_open_assets()
        except quotex_client.QuotexRateLimited as exc:
            await query.edit_message_text(f"{pe('warning')} {html.escape(str(exc))}",
                                          reply_markup=back_keyboard(), parse_mode="HTML")
            return
        except Exception:
            open_assets = None
        if open_assets:
            context.user_data["open_assets"] = open_assets
            assets = _filter_assets_by_mode(open_assets, mode, bw_market)
            if assets:
                live = True
    if not assets:
        assets = _filter_assets_by_mode(config.SAMPLE_ASSETS, mode,
                                        bw_market)
        if not assets:
            # No real-market assets; show the 6 known assets
            # instead of an empty picker.
            assets = list(config.SAMPLE_ASSETS)
        context.user_data["open_assets"] = list(config.SAMPLE_ASSETS)
    context.user_data["fs_assets"] = assets
    context.user_data["fs_assets_page"] = 0
    kb, page, total_pages = _asset_picker_keyboard(assets, 0, mode)
    await query.edit_message_text(
        _asset_picker_text(assets, page, total_pages, mode, live),
        reply_markup=kb, parse_mode="HTML")


def _days_keyboard(prefix):
    """Day picker rows: EVERY day 1-30 as its own button, five per
    row, Back on the last row (Fix 59 — the old 15/20/25/30 row
    skipped 11-14, 16-19, 21-24, 26-29). `prefix` is the callback
    prefix, e.g. 'fs_days' or 'backtest_days'. Both handlers
    already accept any int N, so no handler change is needed."""
    rows = []
    for start in range(1, 31, 5):
        rows.append([
            _btn(f"{d} Day" if d == 1 else f"{d} Days",
                 f"{prefix}_{d}", icon="days")
            for d in range(start, min(start + 5, 31))])
    rows.append([_btn("Back", "menu_main", icon="back")])
    return rows


def _compose_backtest_result(header, kept, stats, days, pct, mode):
    """Fix 59: the Backtest Lab result message. The pasted header
    (if any) sits at the top verbatim (Fix 37 — HTML-escaped, plain
    text, outside the code block); the kept lines stay verbatim
    inside a monospace block; the Filtered summary sits OUTSIDE
    the code block with a premium emoji — a <tg-emoji> tag does
    not render inside <code>. Empty result (0 kept) gets the
    warning emoji instead of the check.
    Fix 60: the pasted header's Unicode emojis are restored to
    premium tags (Telegram's copy turned them into fallback
    chars). The conversion runs AFTER html.escape so the tags
    survive as HTML; the header is already OUTSIDE <code> and
    the message is sent with parse_mode HTML, so the tags render.
    Kept lines are untouched (Fix 37)."""
    body = format_filter_body(kept)
    summary = format_filter_summary(stats, days, pct, mode)
    icon = "check" if kept else "warning"
    summary_html = f"{pe(icon)} {summary}"
    if header:
        return (f"{restore_premium_emojis(html.escape(header))}\n\n"
                f"<code>{body}</code>\n\n{summary_html}")
    return f"<code>{body}</code>\n\n{summary_html}"


async def _show_futures_days_question(query, context):
    """Days question — shown after the asset selection (Next)."""
    context.user_data["flow"] = "futures_days"
    if config.DATA_MODE == "db":
        kb = _days_keyboard("fs_days")
        await query.edit_message_text(
            f"{pe('diamond')} How many days of history should shape the signals? {pe('chart')}\n"
            "The database holds up to the last 30 full days (00:00-23:59 each day). "
            "Signals are built from those days at the same HH:MM.",
            reply_markup=InlineKeyboardMarkup(kb), parse_mode="HTML")
        return
    kb = [[_btn("1 Day", "fs_days_1", icon="days"),
           _btn("2 Days", "fs_days_2", icon="days"),
           _btn("3 Days", "fs_days_3", icon="days"),
           _btn("10 Days", "fs_days_10", icon="days")],
          [_btn("Back", "menu_main", icon="back")]]
    await query.edit_message_text(
        f"{pe('diamond')} How many days of history should shape the signals? {pe('chart')}\n"
        "Local test uses 1 day of sample data. Picking 2/3/10 days "
        "shows the 1-day result for now — multi-day voting needs "
        "the 20-day database (Render step).",
        reply_markup=InlineKeyboardMarkup(kb), parse_mode="HTML")


def _parse_fs_pct(text):
    """User-typed win-rate % (70-100) for the FUTURES SIGNAL filter.
    Returns the int, or None when it is not a whole number in range
    (a trailing % sign is allowed: '80%')."""
    s = (text or "").strip().rstrip("%").strip()
    try:
        n = int(s)
    except ValueError:
        return None
    if 70 <= n <= 100:
        return n
    return None


def _futures_time_keyboard():
    return InlineKeyboardMarkup([
        [_btn("09:00-10:59", "fs_time_09:00-10:59", icon="time"),
         _btn("00:00-01:59", "fs_time_00:00-01:59", icon="time")],
        [_btn("Custom Time", "fs_time_custom", icon="custom_time")],
        [_btn("Back", "menu_main", icon="back")]])


def _futures_time_text():
    return f"{pe('pin')} Choose a time window (UTC+6) — or set your own:"


def _backtest_mode_label(mode):
    """Display label for a Backtest Lab mode (Fix 34)."""
    return {"OTC": "OTC", "BLACKOUT": "Blackout",
            "WHITEOUT": "Whiteout", "REAL": "Real Market"}.get(
                (mode or "OTC").upper(), "OTC")


async def menu_callback(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    data = query.data
    user = update.effective_user
    # Stale-button guard (the owner, 2026-11-28): a button on a
    # message sent before the user's last fresh /start does nothing
    # — its keyboard is stripped so it visibly dies. The channel-gate
    # re-check and admin premium decisions are exempt: they are not
    # menu buttons and must always work. This runs before the normal
    # query.answer(), because a callback can only be answered once.
    if (data != "check_member"
            and not data.startswith("premium_approve_")
            and not data.startswith("premium_reject_")
            and _is_stale_menu_button(query, context, user.id)):
        try:
            await query.answer(
                "This menu is old — send /start for a fresh menu.",
                show_alert=True)
        except Exception:
            pass
        try:
            await query.edit_message_reply_markup(reply_markup=None)
        except Exception:
            pass
        return
    try:
        await query.answer()
    except Exception:
        # "Query is too old" / timeout (slow instance under backfill
        # load): the tap still works — the menu is edited below.
        pass
    # The dashboard refresh runs ONLY while the owner is looking at
    # the dashboard (the owner, 2026-11-27): any other tap means he
    # navigated away, so stop the loop here — otherwise it keeps
    # editing that message back into the dashboard every 10 seconds.
    # The dashboard's own buttons are exempt: a stat tap
    # (admin_stat_noop) means he is still on the dashboard,
    # admin_fill_gaps reports in a separate message (the dashboard
    # stays open), and menu_admin re-opens it (which restarts the
    # loop itself). This runs before the channel gate, so even a
    # gate-blocked tap stops the loop.
    if data not in ("menu_admin", "admin_stat_noop", "admin_fill_gaps",
                    "admin_catch_up",
                    "admin_bot_free", "admin_bot_premium", "admin_learning"):
        _cancel_admin_dash(user.id)
    # The Live Payouts and AI Signal refresh loops stop on ANY other
    # tap (they have no exempt buttons of their own — their Refresh
    # re-runs the tool, which restarts the loop itself).
    _cancel_payouts_loop(user.id)
    _cancel_otc_loop(user.id)
    _cancel_ai_signal_loop(user.id)
    database.get_or_create_user(user.id, user.username or "")

    # Channel gate: members only (except the re-check itself and
    # admin premium decisions, which must always work).
    if (data != "check_member"
            and not data.startswith("premium_approve_")
            and not data.startswith("premium_reject_")):
        if not await _is_channel_member(context.bot, user.id):
            missing = await _missing_channels(context.bot, user.id)
            await query.edit_message_text(
                _join_gate_text(), reply_markup=_join_keyboard(missing),
                parse_mode="HTML")
            return

    # Bot ON/OFF per tier (the owner, 2026-11-28): when the owner
    # switched the bot off for this user's tier, every tap answers
    # with the off text — except the channel re-check, premium
    # decisions, and buying Premium itself (a switched-off user
    # can still buy Premium).
    if (data != "check_member"
            and not data.startswith("premium_approve_")
            and not data.startswith("premium_reject_")
            and data != "menu_premium"
            and not data.startswith("premium_plan_")
            # Fix 81: the tier check runs off-loop.
            and not await _bot_on_for_async(user.id)):
        await query.edit_message_text(
            await asyncio.to_thread(_bot_off_text, user.id),
            reply_markup=_bot_off_keyboard(),
            parse_mode="HTML")
        return

    if data == "refresh":
        # Re-run exactly the result shown in THIS message (stored by
        # _store_result_spec under its message id) — so a 12:52 result
        # never silently becomes "current" data at 12:57.
        mid = query.message.message_id if query.message else None
        spec = (context.user_data.get("result_specs") or {}).get(mid)
        if not spec:
            await query.edit_message_text(
                f"{pe('warning')} This result is too old to refresh — "
                "open it again from the menu.",
                reply_markup=back_keyboard(), parse_mode="HTML")
            return
        if spec[0] == "an":
            _, tool, assets = spec
            if tool == "ai":
                await _run_ai_signal(query, context, assets, animate=False,
                                     user_id=user.id)
            elif tool == "counter":
                await _run_counter(query, assets, context)
            elif tool == "trend":
                await _run_trend(query, assets, context)
            elif tool == "market":
                await _run_market(query, assets, context)
        elif spec[0] == "fs":
            if len(spec) == 7:
                _, assets, days, mode, pct, start, end = spec
            else:  # pre-% specs (cannot survive a restart, defensive)
                _, assets, days, mode, start, end = spec
                pct = 70
            context.user_data["fs_asset"] = assets
            context.user_data["fs_days"] = days
            context.user_data["fs_mode"] = mode
            context.user_data["fs_pct"] = pct
            await _run_futures(query, context, start, end, animate=False)
        elif spec[0] == "botstatus":
            # Bot Status is owner-only (the owner, 2026-11-27) — a
            # crafted callback from anyone else gets nothing.
            if not _is_admin(user.id):
                return
            await _run_bot_status(query, context)
        elif spec[0] == "payouts":
            await _run_payouts(query, context, user_id=user.id)
        elif spec[0] == "otc_board":
            await _run_otc_board(query, context, user_id=user.id)
        return

    if data == "check_member":
        _clear_member_cache(user.id)
        if await _is_channel_member(context.bot, user.id, use_cache=False):
            await query.edit_message_text(
                f"{pe('diamond')}{pe('lightning')} Welcome to BLUE FISH PRIME! {pe('fire')}\n"
                "You joined the Blue Fish trading community — the tools are now unlocked.\n"
                "Pick a tool below to start.",
                reply_markup=main_keyboard(admin=_is_admin(user.id)), parse_mode="HTML")
        else:
            missing = await _missing_channels(context.bot, user.id)
            await query.edit_message_text(
                _join_gate_text() + "\n\nStill not a member — join the channel first, "
                "then tap \"I Joined\" again.",
                reply_markup=_join_keyboard(missing), parse_mode="HTML")
        return

    if data.startswith("premium_approve_") or data.startswith("premium_reject_"):
        if user.id not in config.ADMIN_USER_IDS:
            await query.edit_message_text(
                "Only the owner can approve premium requests.",
                reply_markup=back_keyboard(), parse_mode="HTML")
            return
        approve = data.startswith("premium_approve_")
        try:
            req_id = int(data.rsplit("_", 1)[1])
        except ValueError:
            return
        req = database.get_premium_request(req_id)
        if not req:
            await query.edit_message_text("Request not found.",
                                          reply_markup=back_keyboard(), parse_mode="HTML")
            return
        if approve:
            # The plan length the user picked (the owner,
            # 2026-11-28: $2/1 day, $3/5, $15/15, $20/30) — never a
            # hardcoded 30 days.
            days = req.get("days", 30) or 30
            until = database.grant_premium(req["telegram_id"], days=days)
            database.set_premium_request_status(req_id, "approved")
            verdict = f"Approved — {days} day(s) premium until {until}."
            try:
                await context.bot.send_message(
                    chat_id=req["telegram_id"],
                    text=f"{pe('crown')}{pe('diamond')} Your BLUE FISH PRIME Premium is active for {days} day(s)! "
                         f"Valid until {until}. {pe('fire')}",
                    parse_mode="HTML")
            except Exception:
                pass
        else:
            database.set_premium_request_status(req_id, "rejected")
            verdict = "Rejected."
            try:
                await context.bot.send_message(
                    chat_id=req["telegram_id"],
                    text=f"{pe('cross')} Your premium request was not approved. "
                         "Contact @LittleMatrix if you think this is a mistake.",
                    parse_mode="HTML")
            except Exception:
                pass
        await query.edit_message_text(
            f"Premium request #{req_id} ({html.escape(str(req['txn_hash']))}): {verdict}",
            reply_markup=back_keyboard(), parse_mode="HTML")
        return

    if data == "menu_main":
        # Back to the menu abandons any half-finished text flow
        # (%, date, list, ...) and stops the dashboard refresh —
        # otherwise the next typed message would be read as that
        # flow's input, or the refresh would overwrite the menu.
        _cancel_admin_dash(user.id)
        context.user_data.pop("flow", None)
        await query.edit_message_text(
            f"{pe('diamond')}{pe('lightning')} BLUE FISH PRIME — Trading Terminal {pe('sparkle')}\n"
            f"Pick a tool below. {pe('fire')}",
            reply_markup=main_keyboard(admin=_is_admin(user.id)), parse_mode="HTML")
        return

    if data == "menu_admin":
        # The button is hidden from everyone else, but a crafted
        # callback could still reach this — check again here.
        if not _is_admin(user.id):
            await query.edit_message_text(
                "Only the owner can open the Admin Dashboard.",
                reply_markup=back_keyboard(), parse_mode="HTML")
            return
        await _run_admin_dashboard(query, context, user.id)
        return

    if data == "admin_stat_noop":
        # Display-only stat button: tapping does nothing (the tap
        # itself was already answered at the top of menu_callback).
        return

    if data == "admin_fill_gaps":
        # The button lives on the owner-only dashboard, but a
        # crafted callback could still reach this — check again here.
        if not _is_admin(user.id):
            await query.edit_message_text(
                "Only the owner can run a gap-fill.",
                reply_markup=back_keyboard(), parse_mode="HTML")
            return
        if user.id in _FILL_GAPS_TASK:
            # The tap was already answered at the top of
            # menu_callback, so a second answer() is not safe — the
            # job's own message is the feedback channel.
            await context.bot.send_message(
                chat_id=query.message.chat_id,
                text=f"{pe('warning')} A gap-fill is already running — "
                     "please wait for it to finish.",
                parse_mode="HTML")
            return
        task = asyncio.create_task(_gap_fill_job(
            context.bot, query.message.chat_id))
        _FILL_GAPS_TASK[user.id] = {"task": task}
        task.add_done_callback(
            lambda _t: _FILL_GAPS_TASK.pop(user.id, None))
        return

    if data == "admin_catch_up":
        # 3-session catch-up mode (Fix 56). Same guards as Fill
        # Gaps: owner-only (a crafted callback could still reach
        # this), one run at a time. The collector itself also
        # refuses a second concurrent run (its _CATCH_UP_RUNNING
        # flag covers a catch-up auto-started by the loop).
        if not _is_admin(user.id):
            await query.edit_message_text(
                "Only the owner can run Catch-Up Mode.",
                reply_markup=back_keyboard(), parse_mode="HTML")
            return
        if (user.id in _CATCH_UP_TASK
                or collector.catch_up_running()):
            await context.bot.send_message(
                chat_id=query.message.chat_id,
                text=f"{pe('warning')} Catch-Up Mode is already running — "
                     "please wait for it to finish.",
                parse_mode="HTML")
            return
        task = asyncio.create_task(_catch_up_job(
            context.bot, query.message.chat_id))
        _CATCH_UP_TASK[user.id] = {"task": task}
        task.add_done_callback(
            lambda _t: _CATCH_UP_TASK.pop(user.id, None))
        return

    if data in ("admin_bot_free", "admin_bot_premium", "admin_learning"):
        # Bot ON/OFF per tier (the owner, 2026-11-28) and the
        # Fix 71 Learning toggle (the owner, 2026-12-03): flip
        # the switch in the candle DB state, then re-render the
        # dashboard so the toggle shows the new state. Learning
        # OFF = FS ignores the learned scores and runs the old
        # Fix 61/65/66 logic (the admin's revert switch).
        if not _is_admin(user.id):
            await query.edit_message_text(
                "Only the owner can change this.",
                reply_markup=back_keyboard(), parse_mode="HTML")
            return
        if data == "admin_learning":
            try:
                current = _db().get_state(learning.KEY_ENABLED, "true")
                _db().set_state(
                    learning.KEY_ENABLED,
                    "false" if current != "false" else "true")
            except Exception:
                pass
            # Fix 81: drop the cached payload so the re-render
            # shows the flipped toggle, not the cached one.
            _invalidate_admin_dashboard_cache()
            await _run_admin_dashboard(query, context, user.id)
            return
        key = (_BOT_ON_FREE_KEY if data == "admin_bot_free"
               else _BOT_ON_PREMIUM_KEY)
        try:
            current = _db().get_state(key, "1")
            _db().set_state(key, "0" if current != "0" else "1")
        except Exception:
            pass
        # Fix 81: drop the cached payload so the re-render shows
        # the flipped toggle, not the cached one.
        _invalidate_admin_dashboard_cache()
        await _run_admin_dashboard(query, context, user.id)
        return

    if data == "menu_futures":
        context.user_data["flow"] = "futures_mode"
        kb = [[_btn("OTC FS", "fs_mode_OTC FS", icon="mode_otc"),
               _btn("BLACKOUT FS", "fs_mode_BLACKOUT FS", icon="mode_blackout")],
              [_btn("WHITEOUT FS", "fs_mode_WHITEOUT FS", icon="mode_whiteout"),
               _btn("REAL MARKET FS", "fs_mode_REAL", icon="mode_real")],
              [_btn("Back", "menu_main", icon="back")]]
        await query.edit_message_text(
            f"{pe('diamond')}{pe('lightning')} BLUE FISH PRIME • FUTURE SIGNALS {pe('fire')}\n"
            "Choose a signal mode:",
            reply_markup=InlineKeyboardMarkup(kb), parse_mode="HTML")
        return

    if data.startswith("fs_mode_"):
        context.user_data["fs_mode"] = data[len("fs_mode_"):]
        context.user_data["flow"] = "futures_asset"
        context.user_data["fs_selected"] = set()
        mode = context.user_data["fs_mode"]
        # Fix 39: Blackout/Whiteout ask which market first — OTC
        # or Real Market — before the asset picker.
        if mode in ("BLACKOUT FS", "WHITEOUT FS"):
            kb = [[_btn("OTC Market", "fs_bw_market_OTC", icon="mode_otc"),
                   _btn("Real Market", "fs_bw_market_REAL", icon="mode_real")],
                  [_btn("Back", "menu_futures", icon="back")]]
            await query.edit_message_text(
                f"{pe('diamond')}{pe('lightning')} {_fs_mode_title(mode)} {pe('fire')}\n"
                "Which market's signals do you want?",
                reply_markup=InlineKeyboardMarkup(kb), parse_mode="HTML")
            return
        await _show_fs_asset_picker(query, context, mode)
        return

    if data.startswith("fs_bw_market_"):
        # Fix 39: the BW market choice, then the asset picker.
        choice = data[len("fs_bw_market_"):]
        if choice not in ("OTC", "REAL"):
            choice = "OTC"
        context.user_data["fs_bw_market"] = choice
        context.user_data["flow"] = "futures_asset"
        mode = context.user_data.get("fs_mode", "OTC FS")
        await _show_fs_asset_picker(query, context, mode)
        return

    if data.startswith("fs_assets_page_"):
        page = int(data[len("fs_assets_page_"):])
        assets = context.user_data.get("fs_assets") or config.SAMPLE_ASSETS
        mode = context.user_data.get("fs_mode", "OTC FS")
        live = config.DATA_MODE == "live" and config.has_quotex_login()
        context.user_data["fs_assets_page"] = page
        selected = context.user_data.get("fs_selected") or set()
        kb, page, total_pages = _asset_picker_keyboard(assets, page, mode, selected)
        await query.edit_message_text(
            _asset_picker_text(assets, page, total_pages, mode, live, selected),
            reply_markup=kb, parse_mode="HTML")
        return

    if data == "fs_asset_ALL":
        # SELECT ALL toggles everything (on, or off when all selected).
        assets = context.user_data.get("fs_assets") or config.SAMPLE_ASSETS
        selected = set(context.user_data.get("fs_selected") or set())
        if set(assets) <= selected:
            selected = set()
        else:
            selected = set(assets)
        context.user_data["fs_selected"] = selected
        await _rerender_fs_picker(query, context)
        return

    if data.startswith("fs_asset_"):
        # Toggle one asset — the picker stays on the same page and
        # shows a premium check on selected buttons.
        asset = data[len("fs_asset_"):]
        selected = set(context.user_data.get("fs_selected") or set())
        if asset in selected:
            selected.discard(asset)
        else:
            selected.add(asset)
        context.user_data["fs_selected"] = selected
        await _rerender_fs_picker(query, context)
        return

    if data == "fs_next":
        assets = context.user_data.get("fs_assets") or config.SAMPLE_ASSETS
        selected = set(context.user_data.get("fs_selected") or set())
        if not selected:
            await _rerender_fs_picker(query, context, warn=True)
            return
        if set(assets) <= selected:
            context.user_data["fs_asset"] = "ALL"
        else:
            # Keep the picker's order (OTC first, sorted).
            context.user_data["fs_asset"] = [a for a in assets if a in selected]
        await _show_futures_days_question(query, context)
        return

    if data.startswith("fs_days_"):
        context.user_data["fs_days"] = int(data[len("fs_days_"):])
        # Next step: the user TYPES the win-rate % (70-100) — the
        # owner, 2026-11-27. The % replaces the 7-min gap filter.
        context.user_data["flow"] = "futures_pct"
        await query.edit_message_text(
            f"{pe('diamond')} Win rate filter {pe('chart')}\n{DIVIDER}\n\n"
            "Type the minimum win rate a signal must have — a whole number from 70 to 100.",
            reply_markup=InlineKeyboardMarkup(
                [[_btn("Back", "menu_main", icon="back")]]),
            parse_mode="HTML")
        return

    if data == "fs_time_custom":
        context.user_data["flow"] = "futures_custom_time"
        await query.edit_message_text(
            f"{pe('sparkle')} Custom Time {pe('pin')}\n\n"
            "Send the start and end time, e.g.:\n"
            "09:00 10:59\nor 09:00-10:59",
            reply_markup=back_keyboard(), parse_mode="HTML")
        return

    if data.startswith("fs_time_"):
        start_end = data[len("fs_time_"):]
        start, end = start_end.split("-")
        await _run_futures(query, context, start, end)
        return

    if data == "menu_botstatus":
        # Bot Status is owner-only (the owner, 2026-11-27). The
        # button is hidden from everyone else, but a crafted
        # callback could still reach this — check again here.
        if not _is_admin(user.id):
            await query.edit_message_text(
                "Only the owner can see Bot Status.",
                reply_markup=back_keyboard(), parse_mode="HTML")
            return
        await _run_bot_status(query, context)
        return
    if data == "menu_ai":
        # AI Signal takes the asset typed by hand (the owner,
        # 2026-11-28) — no picker for this tool any more.
        context.user_data["flow"] = "ai_asset"
        await query.edit_message_text(
            f"{pe('diamond')} AI Signal — type the asset {pe('chart')}\n"
            f"{DIVIDER}\n\n"
            "Send the asset name, like BTCUSD-OTC or EURUSD-OTC.",
            reply_markup=back_keyboard(), parse_mode="HTML")
        return
    if data == "menu_checker":
        # First: which checker? OTC / Real / Blackout / Whiteout
        # (the owner, 2026-11-27). The MTG question comes next.
        kb = [[_btn("OTC Checker", "checker_mode_OTC", icon="mode_otc"),
               _btn("Real Market Checker", "checker_mode_REAL", icon="mode_real")],
              [_btn("Blackout Checker", "checker_mode_BLACKOUT", icon="mode_blackout"),
               _btn("Whiteout Checker", "checker_mode_WHITEOUT", icon="mode_whiteout")],
              [_btn("Back", "menu_main", icon="back")]]
        await query.edit_message_text(
            f"{pe('search')}{pe('diamond')} Blue Fish Prime Check\n{DIVIDER}\n\n"
            "Which checker do you want?",
            reply_markup=InlineKeyboardMarkup(kb), parse_mode="HTML")
        return
    if data.startswith("checker_mode_"):
        context.user_data["checker_mode"] = data[len("checker_mode_"):]
        # Ask: MTG1 results or non-MTG (M1 only)? The choice is
        # stored and used when the pasted list is checked — exactly
        # as selected, in every checker mode (the owner, 2026-11-27).
        kb = [[_btn("MTG1", "checker_mtg_1", icon="mtg"),
               _btn("Non-MTG", "checker_mtg_0", icon="nomtg")],
              [_btn("Back", "menu_main", icon="back")]]
        await query.edit_message_text(
            f"{pe('search')}{pe('diamond')} Blue Fish Prime Check\n{DIVIDER}\n\n"
            "Do you want MTG1 results or non-MTG (M1 only)?",
            reply_markup=InlineKeyboardMarkup(kb), parse_mode="HTML")
        return
    if data in ("checker_mtg_1", "checker_mtg_0"):
        context.user_data["checker_mtg1"] = (data == "checker_mtg_1")
        if config.DATA_MODE == "db":
            # Ask for the date: the user types it, or taps Today.
            context.user_data["flow"] = "checker_date"
            kb = [[_btn("Today", "checker_date_today", icon="days")],
                  [_btn("Back", "menu_main", icon="back")]]
            await query.edit_message_text(
                _checker_date_prompt(),
                reply_markup=InlineKeyboardMarkup(kb), parse_mode="HTML")
        else:
            context.user_data["checker_date"] = _yesterday_date_str()
            context.user_data["flow"] = "checker_list"
            await query.edit_message_text(
                _checker_list_prompt(_yesterday_date_str(),
                                     context.user_data.get("checker_mode", "OTC")),
                reply_markup=back_keyboard(), parse_mode="HTML")
        return
    if data == "checker_date_today":
        today = _today_date_str()
        context.user_data["checker_date"] = today
        context.user_data["flow"] = "checker_list"
        await query.edit_message_text(
            _checker_list_prompt(today,
                                 context.user_data.get("checker_mode", "OTC")),
            reply_markup=back_keyboard(), parse_mode="HTML")
        return
    if data == "checker_loss_candles":
        # Loss Candle report (the owner, 2026-11-28): the SHOW LOSS
        # CANDLE button sends this list's LOSS candles one by one
        # as chart images built locally from the DB candles — no
        # extra cost, no paid API. Only on tap, never automatically.
        losses = context.user_data.get("checker_losses", [])
        loss_date = context.user_data.get("checker_loss_date")
        if not losses or not loss_date:
            await query.answer("No loss candles to show for this list.")
            return
        await query.answer()
        chat_id = update.effective_chat.id
        total = len(losses)
        for i, loss in enumerate(losses, start=1):
            asset = loss["asset"]
            hhmm = loss["hhmm"]
            direction = loss.get("direction") or "—"
            try:
                day = [normalize_candle(c)
                       for c in _db().get_candles(asset, loss_date)]
            except Exception:
                day = []
            idx = next((j for j, c in enumerate(day)
                        if c["hhmm"] == hhmm), None)
            caption = (f"{display_asset(asset)} — {hhmm} M1 {direction} — "
                       f"LOSS CANDLE {i}/{total}")
            if idx is None or not day:
                await context.bot.send_message(
                    chat_id=chat_id,
                    text=f"{caption}\nNo candles in the database for "
                         f"that minute.")
                continue
            window = day[max(0, idx - 29):idx + 1]
            try:
                png = draw_candles_png(
                    window, highlight_idx=len(window) - 1, mark="loss",
                    title=f"{display_asset(asset)} {hhmm} M1 {direction}")
            except Exception as exc:
                await context.bot.send_message(
                    chat_id=chat_id,
                    text=f"{caption}\nCould not draw the chart: {exc}")
                continue
            await context.bot.send_photo(
                chat_id=chat_id, photo=png, caption=caption)
        return
    if data == "checker_show_payout":
        # Fix 79: SHOW PAYOUT — only this list's LOSS signals,
        # each with the payout of ITS OWN time: the snapshot
        # nearest the loss's HH:MM on that date (see
        # _payout_map_for_losses — +/-30 min window). A loss
        # with no snapshot that close shows '—' in the same
        # column, never a made-up number. Sent as new
        # message(s) — the result message stays untouched;
        # split_message cuts at line boundaries so no <code>
        # line is ever broken.
        losses = context.user_data.get("checker_payout_losses", [])
        loss_date = context.user_data.get("checker_loss_date")
        if not losses or not loss_date:
            await query.answer("No loss signals to show payout for.")
            return
        await query.answer()
        try:
            payouts = _payout_map_for_losses(_db(), losses, loss_date)
        except Exception:
            payouts = {}
        for part in split_message(
                _format_payout_list(losses, payouts)):
            await context.bot.send_message(
                chat_id=update.effective_chat.id,
                text=part, parse_mode="HTML")
        return
    if data == "menu_market":
        await _show_analysis_picker(query, context, "market")
        return
    if data == "menu_otc":
        await _run_otc_board(query, context, user_id=user.id)
        return
    if data == "menu_payouts":
        if not _free_feature_allowed(user.id, "payouts"):
            await query.edit_message_text(
                _limit_text(), reply_markup=_limit_keyboard(),
                parse_mode="HTML")
            return
        _free_feature_use(user.id, "payouts")
        await _run_payouts(query, context, user_id=user.id)
        return
    if data.startswith("payout_"):
        # A payout button opens that market's Market Live detail.
        if not _free_feature_allowed(user.id, "market_live"):
            await query.edit_message_text(
                _limit_text(), reply_markup=_limit_keyboard(),
                parse_mode="HTML")
            return
        _free_feature_use(user.id, "market_live")
        await _run_market(query, data[len("payout_"):], context)
        return
    if data.startswith("otc_"):
        # An OTC Board button opens that market's Market Live detail.
        if not _free_feature_allowed(user.id, "market_live"):
            await query.edit_message_text(
                _limit_text(), reply_markup=_limit_keyboard(),
                parse_mode="HTML")
            return
        _free_feature_use(user.id, "market_live")
        await _run_market(query, data[len("otc_"):], context)
        return
    if data == "menu_counter":
        await _show_analysis_picker(query, context, "counter")
        return
    if data == "menu_trend":
        await _show_analysis_picker(query, context, "trend")
        return
    if data.startswith("an_page_"):
        # an_page_<tool>_<page> — re-render the analysis picker page.
        _, _, tool, page = data.split("_")
        context.user_data["an_page"] = int(page)
        assets = await _analysis_assets()
        selected = context.user_data.get("an_selected") or set()
        kb, page, total_pages = _analysis_picker_keyboard(
            assets, int(page), tool, selected)
        await query.edit_message_text(
            _analysis_picker_text(tool, page, total_pages, selected),
            reply_markup=kb, parse_mode="HTML")
        return
    if data.startswith("an_all_"):
        # SELECT ALL toggles every market (on, or off when all selected).
        tool = data[len("an_all_"):]
        assets = await _analysis_assets()
        selected = set(context.user_data.get("an_selected") or set())
        if set(assets) <= selected:
            selected = set()
        else:
            selected = set(assets)
        context.user_data["an_selected"] = selected
        await _rerender_an_picker(query, context, tool)
        return
    if data.startswith("an_asset_"):
        # an_asset_<tool>_<asset> — toggle the market. The picker stays
        # on the same page and shows a premium check on selected buttons.
        rest = data[len("an_asset_"):]
        tool, asset = rest.split("_", 1)
        selected = set(context.user_data.get("an_selected") or set())
        if asset in selected:
            selected.discard(asset)
        else:
            selected.add(asset)
        context.user_data["an_selected"] = selected
        await _rerender_an_picker(query, context, tool)
        return
    if data.startswith("an_next_"):
        # Run the tool for the selected markets (1..N). A use is
        # counted only here — when the tool actually runs, not when
        # the picker opens (the owner, 2026-11-28).
        tool = data[len("an_next_"):]
        selected = set(context.user_data.get("an_selected") or set())
        if not selected:
            await _rerender_an_picker(query, context, tool, warn=True)
            return
        assets = [a for a in await _analysis_assets() if a in selected]
        feature = {"ai": "ai_signal", "counter": "candle_scan",
                   "trend": "trend_scan", "market": "market_live"}.get(tool)
        if feature and not _free_feature_allowed(user.id, feature):
            await query.edit_message_text(
                _limit_text(), reply_markup=_limit_keyboard(),
                parse_mode="HTML")
            return
        if feature:
            _free_feature_use(user.id, feature)
        if tool == "ai":
            await _run_ai_signal(query, context, assets, user_id=user.id)
        elif tool == "counter":
            await _run_counter(query, assets, context)
        elif tool == "trend":
            await _run_trend(query, assets, context)
        elif tool == "market":
            await _run_market(query, assets, context)
        return
    if data == "menu_backtest":
        # Backtest Lab (Fix 32, 2026-11-30): this IS the old Signal
        # Filter, renamed — the old hand-typed Backtest Lab is gone.
        # Fix 34 (2026-11-30): pick the signal type FIRST — OTC,
        # Blackout, Whiteout or Real Market — then paste the list.
        # The list's assets are analysed from the DB (win % + trend
        # + Blackout/Whiteout), days and % are asked, and only the
        # signals that pass are kept.
        kb = [[_btn("OTC", "backtest_mode_OTC", icon="mode_otc"),
               _btn("Blackout", "backtest_mode_BLACKOUT",
                    icon="mode_blackout")],
              [_btn("Whiteout", "backtest_mode_WHITEOUT",
                    icon="mode_whiteout"),
               _btn("Real Market", "backtest_mode_REAL", icon="mode_real")],
              [_btn("Back", "menu_main", icon="back")]]
        await query.edit_message_text(
            f"{pe('chart')}{pe('diamond')} Backtest Lab {pe('search')}\n\n"
            "Which signal type do you want to backtest?",
            reply_markup=InlineKeyboardMarkup(kb), parse_mode="HTML")
        return
    if data.startswith("backtest_mode_"):
        # Fix 34: the signal type is chosen — now ask for the list.
        # Blackout/Whiteout lines carry no CALL/PUT (the direction
        # comes from the previous minute's candle), OTC / Real
        # Market lines do.
        mode = data.rsplit("_", 1)[1].upper()
        if mode not in ("OTC", "BLACKOUT", "WHITEOUT", "REAL"):
            mode = "OTC"
        context.user_data["backtest_mode"] = mode
        context.user_data["flow"] = "backtest_list"
        label = _backtest_mode_label(mode)
        if mode in ("BLACKOUT", "WHITEOUT"):
            prompt = ("Send the signal list to filter. Each line looks like:\n"
                      "USDARS-OTC,09:07 M1\n\n"
                      "No CALL/PUT needed — the direction comes from the "
                      "previous minute's candle.")
        else:
            prompt = ("Send the signal list to filter. Each line looks like:\n"
                      "BTCUSD-OTC,09:02 M1 CALL")
        await query.edit_message_text(
            f"{pe('chart')}{pe('diamond')} Backtest Lab — {label} {pe('search')}\n\n"
            + prompt,
            reply_markup=back_keyboard(), parse_mode="HTML")
        return
    if data.startswith("backtest_days_"):
        # Days chosen: now ask for the win-% threshold.
        try:
            days = int(data.rsplit("_", 1)[1])
        except ValueError:
            days = 3
        context.user_data["backtest_days"] = days
        context.user_data["flow"] = "backtest_pct"
        await query.edit_message_text(
            f"{pe('chart')}{pe('diamond')} Backtest Lab — {days} day(s) {pe('search')}\n\n"
            "Now send the minimum win rate % to keep (70-100).\n"
            "Example: 70 means only signals that won 70% or more "
            "of the past days are kept.",
            reply_markup=back_keyboard(), parse_mode="HTML")
        return
    if data == "menu_formatter":
        context.user_data["flow"] = "formatter"
        await query.edit_message_text(
            f"{pe('sparkle')}{pe('diamond')} Signal Formatter — send a signal list.\n"
            "I will flip its format:\n"
            "USDMXN-OTC,09:02 M1 CALL -> USDMXN_otc,09:02 M1 CALL\n"
            "USDMXN_otc,09:02 M1 CALL -> USDMXN-OTC,09:02 M1 CALL",
            reply_markup=back_keyboard(), parse_mode="HTML")
        return
    if data == "menu_timezone":
        context.user_data["flow"] = "timezone"
        await query.edit_message_text(
            f"{pe('pin')} Timezone — send a time (HH:MM). I will convert it from UTC+6 to UTC+0.",
            reply_markup=back_keyboard(), parse_mode="HTML")
        return
    if data == "menu_status":
        # Fix 69: My Status is plain HTML text with animated
        # premium emojis — no table, no monospace. The admin sees
        # no usage section, premium users see ∞ limits.
        user = update.effective_user
        text = _my_status_text(
            user.id, getattr(user, "first_name", "") or "")
        await query.edit_message_text(
            text, reply_markup=back_keyboard(), parse_mode="HTML")
        return
    if data == "menu_referral" or data.startswith("referral_spend_"):
        # MATRIX referral (Option B, the owner, 2026-11-27):
        # 1 join = 5 coins; 10 coins = 1 day Premium, 50 = 30 days.
        if data.startswith("referral_spend_"):
            try:
                coins = int(data.rsplit("_", 1)[1])
            except ValueError:
                coins = 0
            ok, days, result = referral.spend_reward(user.id, coins)
            if ok:
                await query.edit_message_text(
                    f"{pe('diamond')}{pe('crown')} Premium activated for {days} day(s)! "
                    f"Valid until {result}.",
                    reply_markup=back_keyboard(), parse_mode="HTML")
            else:
                await query.edit_message_text(
                    f"{pe('warning')} Not enough MATRIX coins — you have {result}, "
                    f"and this costs {coins}. Invite more members to earn coins.",
                    reply_markup=back_keyboard(), parse_mode="HTML")
            return
        link, err = await referral.get_my_invite_link(context.bot, user.id)
        if link is None:
            await query.edit_message_text(
                f"{pe('warning')} {err}",
                reply_markup=back_keyboard(), parse_mode="HTML")
            return
        stats = database.get_referral_stats(user.id)
        kb = [[_btn("10 coins — 1 day Premium", "referral_spend_10", icon="premium"),
               _btn("50 coins — 30 days Premium", "referral_spend_50", icon="premium")],
              [_btn("Back", "menu_main", icon="back")]]
        await query.edit_message_text(
            referral.referral_text(stats, link),
            reply_markup=InlineKeyboardMarkup(kb), parse_mode="HTML")
        return
    if data == "menu_about":
        await query.edit_message_text(
            f"{pe('diamond')}{pe('lightning')} Blue Fish Prime — Trading Terminal {pe('sparkle')}\n"
            f"Created by LITTLE MATRIX.\n"
            f"{CONTACT_LINE}\n\n"
            f"{pe('diamond')} High-confidence signals only. Every signal is filtered by multi-day history and strict accuracy checks, so only the strongest signals reach you.",
            reply_markup=back_keyboard(), parse_mode="HTML")
        return
    if data == "menu_autolive":
        # Live Auto Signal dashboard (the owner, 2026-11-28): pick
        # one or more markets, choose MTG1 or Non-MTG, turn it ON —
        # the bot watches those markets live and sends a signal only
        # when the analysis is strong. ON stays on until OFF.
        await _show_autolive_menu(query, context, user.id)
        return
    if data == "autolive_pick":
        # Seed the multi-select from the saved markets, then open
        # the picker on page 0.
        context.user_data["autolive_picked"] = set(
            database.get_auto_assets(user.id))
        await _show_auto_picker(query, context, 0)
        return
    if data.startswith("autolive_page_"):
        try:
            page = int(data[len("autolive_page_"):])
        except ValueError:
            return
        await _show_auto_picker(query, context, page)
        return
    if data.startswith("autolive_asset_"):
        # Toggle one market in the picker selection (no save yet —
        # Next saves). Re-render the same page in place.
        asset = data[len("autolive_asset_"):]
        picked = context.user_data.get("autolive_picked") or set()
        if asset in picked:
            picked.discard(asset)
        else:
            picked.add(asset)
        context.user_data["autolive_picked"] = picked
        await _show_auto_picker(
            query, context, context.user_data.get("autolive_page", 0))
        return
    if data == "autolive_all":
        # SELECT ALL toggles everything (all pages), like the
        # analysis pickers.
        picked = context.user_data.get("autolive_picked") or set()
        assets = await _analysis_assets()
        if len(picked) >= len(assets):
            picked = set()
        else:
            picked = set(assets)
        context.user_data["autolive_picked"] = picked
        await _show_auto_picker(
            query, context, context.user_data.get("autolive_page", 0))
        return
    if data == "autolive_next":
        # Save the multi-select, then show the dashboard.
        picked = context.user_data.get("autolive_picked") or set()
        database.set_auto_assets(user.id, sorted(picked))
        await _show_autolive_menu(query, context, user.id)
        return
    if data == "autolive_mtg":
        # MTG1 / Non-MTG toggle (the owner, 2026-11-28): the mode
        # is stored per user and stamped onto each signal, so the
        # result logic uses the mode that was chosen when the signal
        # was sent.
        database.set_auto_mtg1(user.id, not database.get_auto_mtg1(user.id))
        await _show_autolive_menu(query, context, user.id)
        return
    if data == "autolive_pct":
        # Min Win % picker (Fix 31, 2026-11-30): 75 / 85 / 95.
        await _show_autolive_pct_menu(query, context, user.id)
        return
    if data.startswith("autolive_pct_"):
        # A % was picked: store it (invalid values fall back to
        # 85 in set_auto_min_wr) and return to the dashboard,
        # which now shows the selected %.
        try:
            pct = int(data[len("autolive_pct_"):])
        except ValueError:
            return
        database.set_auto_min_wr(user.id, pct)
        await _show_autolive_menu(query, context, user.id)
        return
    if data == "autolive_channels":
        # Send-to-Channel picker — owner only (the owner, 2026-11-28):
        # lists the configured channels with their ON/OFF state and
        # asset counts; tap one to edit which assets it gets.
        if not _is_admin(user.id):
            await query.answer("Only the owner can use this.")
            return
        await _show_channel_picker(query, context, user.id)
        return
    if data.startswith("sigch_pick_"):
        # Open one channel's asset picker, preselected with its
        # saved assets (owner only).
        if not _is_admin(user.id):
            await query.answer("Only the owner can use this.")
            return
        channel_id = data[len("sigch_pick_"):]
        if channel_id not in [c[0] for c in config.required_channels()]:
            await query.answer("That channel is not configured.")
            return
        try:
            db = _db()
            cfg = auto_live.get_signal_channels(db) if db is not None else {}
        except Exception:
            cfg = {}
        saved = (cfg.get(str(channel_id)) or {}).get("assets") or []
        context.user_data["sigch_channel"] = channel_id
        context.user_data["sigch_picked"] = set(saved)
        context.user_data["sigch_page"] = 0
        await _show_sigch_picker(query, context)
        return
    if data.startswith("sigch_asset_"):
        # Toggle one asset in the channel's picker selection (no
        # save yet — Next saves). Re-render the same page in place.
        if not _is_admin(user.id):
            await query.answer("Only the owner can use this.")
            return
        asset = data[len("sigch_asset_"):]
        picked = context.user_data.get("sigch_picked") or set()
        if asset in picked:
            picked.discard(asset)
        else:
            picked.add(asset)
        context.user_data["sigch_picked"] = picked
        await _show_sigch_picker(query, context)
        return
    if data.startswith("sigch_page_"):
        if not _is_admin(user.id):
            await query.answer("Only the owner can use this.")
            return
        try:
            page = int(data[len("sigch_page_"):])
        except ValueError:
            return
        context.user_data["sigch_page"] = page
        await _show_sigch_picker(query, context)
        return
    if data == "sigch_all":
        # SELECT ALL toggles everything (all pages).
        if not _is_admin(user.id):
            await query.answer("Only the owner can use this.")
            return
        picked = context.user_data.get("sigch_picked") or set()
        assets = await _analysis_assets()
        if len(picked) >= len(assets):
            picked = set()
        else:
            picked = set(assets)
        context.user_data["sigch_picked"] = picked
        await _show_sigch_picker(query, context)
        return
    if data == "sigch_next":
        # Save the channel's assets and turn the channel ON, then
        # back to the channel picker.
        if not _is_admin(user.id):
            await query.answer("Only the owner can use this.")
            return
        channel_id = context.user_data.get("sigch_channel")
        if not channel_id:
            await _show_channel_picker(query, context, user.id)
            return
        picked = context.user_data.get("sigch_picked") or set()
        try:
            db = _db()
        except Exception:
            db = None
        auto_live.set_signal_channel(db, channel_id, True, sorted(picked))
        await _show_channel_picker(query, context, user.id)
        return
    if data == "sigch_back":
        # Back to the channel picker without saving.
        if not _is_admin(user.id):
            await query.answer("Only the owner can use this.")
            return
        await _show_channel_picker(query, context, user.id)
        return
    if data == "sigch_off":
        # Turn the channel OFF, keeping its saved assets, then back
        # to the channel picker.
        if not _is_admin(user.id):
            await query.answer("Only the owner can use this.")
            return
        channel_id = context.user_data.get("sigch_channel")
        if not channel_id:
            await _show_channel_picker(query, context, user.id)
            return
        try:
            db = _db()
            cfg = auto_live.get_signal_channels(db) if db is not None else {}
        except Exception:
            cfg = {}
        saved = (cfg.get(str(channel_id)) or {}).get("assets") or []
        auto_live.set_signal_channel(db, channel_id, False, list(saved))
        await _show_channel_picker(query, context, user.id)
        return
    if data == "autolive_back":
        # Back to the menu from the dashboard (the owner,
        # 2026-11-28): any pending Auto Live results for this user
        # are cancelled — the bot stops sending them.
        try:
            auto_live.cancel_pending_for_user(_db(), user.id)
        except Exception:
            pass
        _cancel_admin_dash(user.id)
        context.user_data.pop("flow", None)
        await query.edit_message_text(
            f"{pe('diamond')}{pe('lightning')} BLUE FISH PRIME — Trading Terminal {pe('sparkle')}\n"
            f"Pick a tool below. {pe('fire')}",
            reply_markup=main_keyboard(admin=_is_admin(user.id)), parse_mode="HTML")
        return
    if data == "autolive_toggle":
        assets = database.get_auto_assets(user.id)
        if not assets:
            await query.edit_message_text(
                f"{pe('warning')} Pick markets first — tap Pick markets.",
                reply_markup=InlineKeyboardMarkup(
                    [[_btn("Pick markets", "autolive_pick", icon="asset")],
                     [_btn("Back", "autolive_back", icon="back")]]),
                parse_mode="HTML")
            return
        on = not database.is_auto_subscriber(user.id)
        if on:
            # Free Auto Live is 30 minutes a day (the owner,
            # 2026-11-28): a free user who already used them cannot
            # turn it back ON today — the owner (admin) is never
            # limited. A DB error never blocks.
            try:
                _prem = _is_admin(user.id) or database.is_premium(user.id)
            except Exception:
                _prem = True
            if not _prem:
                try:
                    _used = database.get_usage(
                        user.id, "auto_live", _today_date_str())
                except Exception:
                    _used = 0
                if _used >= config.AUTO_LIVE_FREE_MINUTES:
                    await query.edit_message_text(
                        _limit_text(), reply_markup=_limit_keyboard(),
                        parse_mode="HTML")
                    return
        database.set_auto_signals(user.id, on)
        if not on:
            # Turning OFF cancels pending results too (the owner,
            # 2026-11-28) — OFF means no more results at all, just
            # like Back from the dashboard.
            try:
                auto_live.cancel_pending_for_user(_db(), user.id)
            except Exception:
                pass
        await _show_autolive_menu(query, context, user.id)
        return
    if data.startswith("premium_plan_"):
        # A plan was picked (the owner, 2026-11-28): remember its
        # price + days, then ask for the Binance Pay transaction ID.
        try:
            price = int(data[len("premium_plan_"):])
        except ValueError:
            return
        days = dict(PREMIUM_PLANS).get(price)
        if days is None:
            return
        context.user_data["premium_plan_price"] = price
        context.user_data["premium_plan_days"] = days
        context.user_data["flow"] = "premium_txn"
        pay_id = config.BINANCE_PAY_ID
        if pay_id:
            pay_text = (f"Pay ${price} in USDT via Binance Pay ID:\n"
                        f"{html.escape(pay_id)}\n\n")
        else:
            pay_text = "Ask the owner (@LittleMatrix) for the Binance Pay ID.\n\n"
        days_label = "1 day" if days == 1 else f"{days} days"
        # Fix 74: with Binance auto-verify on, the bot checks the
        # Order ID itself — no admin wait. Without keys the manual
        # wording stays exactly as before.
        if binance_pay.auto_verify_configured():
            after_text = (f"After paying ${price} in USDT, paste the Order ID "
                          f"Binance shows you here — the bot verifies it and "
                          f"your {days_label} Premium starts automatically.")
        else:
            after_text = (f"After paying ${price}, paste the transaction ID here. The owner will check and "
                          f"approve it, then your {days_label} Premium starts.")
        await query.edit_message_text(
            f"{pe('diamond')}{pe('crown')} Blue Fish Prime Premium — ${price} for {days_label} {pe('fire')}\n\n"
            + pay_text + after_text,
            reply_markup=back_keyboard(), parse_mode="HTML")
        return
    if data == "menu_premium":
        # Get Premium (the owner, 2026-11-28): 4 plans — $2/1 day,
        # $3/5 days, $15/15 days, $20/1 month (prices updated by the
        # owner, 2026-11-29). The plan is picked first; the payment
        # + transaction ID step follows.
        kb = [[_btn("$2 — 1 day Premium", "premium_plan_2", icon="money"),
               _btn("$3 — 5 days Premium", "premium_plan_3", icon="money")],
              [_btn("$15 — 15 days Premium", "premium_plan_15", icon="money"),
               _btn("$20 — 1 month Premium", "premium_plan_20", icon="money")],
              [_btn("Back", "menu_main", icon="back")]]
        # Fix 74: the how-to line follows the verify mode — auto
        # when the Binance keys are set, manual approval otherwise.
        if binance_pay.auto_verify_configured():
            how_text = ("Choose a plan below. Pay the amount in USDT via Binance Pay ID, "
                        "then paste the Order ID Binance shows you — the bot verifies it "
                        "and your Premium starts automatically.")
        else:
            how_text = ("Choose a plan below. Pay the amount via Binance Pay ID, "
                        "then paste the transaction ID here — the owner will check "
                        "and approve it, and your Premium starts.")
        await query.edit_message_text(
            f"{pe('diamond')}{pe('crown')} Get Premium {pe('fire')}\n\n"
            + how_text,
            reply_markup=InlineKeyboardMarkup(kb), parse_mode="HTML")
        return


def _fs_mode_title(mode, bw_market=None):
    """Display title for a futures mode. Fix 39: a Real Market
    Blackout/Whiteout says so (e.g. "BLACKOUT FS — REAL MARKET")."""
    title = {"OTC FS": "OTC FS", "BLACKOUT FS": "BLACKOUT FS",
             "WHITEOUT FS": "WHITEOUT FS",
             "REAL": "REAL MARKET FS"}.get(mode, mode)
    if mode in ("BLACKOUT FS", "WHITEOUT FS") and bw_market == "REAL":
        title += " — REAL MARKET"
    return title


def _fs_pairs_label(mode, bw_market=None):
    if mode == "REAL":
        return "Real Market Pairs"
    if mode in ("BLACKOUT FS", "WHITEOUT FS") and bw_market == "REAL":
        return "Real Market Pairs"
    return "OTC Pairs"


def _futures_template_head(mode, date_dot, pct, bw_market=None):
    """The owner's FUTURE SIGNALS template header (2026-11-27) —
    premium emojis, no extra lines, a blank line between the header
    lines (the owner, 2026-11-27: the packed header looked cramped).
    The date is the day the signals are FOR (today), in DD.MM.YYYY.
    The 'Avoid Below' % is ALWAYS 80% (the owner, 2026-11-29) —
    no matter what % the user typed (70%, 95%, anything). The
    pct argument is kept for call-site compatibility, but only the
    DISPLAYED header is fixed: the actual signal filtering still
    uses the user's typed % exactly as before. The MARTINGALE
    line is replaced by 'MTG 1 STEP' (the owner, 2026-11-27). Where
    the owner's template has a Unicode emoji with no premium match
    in the packs, it is dropped, not kept as Unicode (premium-only
    rule): 🇧🇩 (no premium flag), 🤪 (no zany face), ➕ (no plus sign).
    Signal lines stay packed under the header (the owner, 2026-11-27)
    — see _join_futures_text."""
    return (f"{pe('diamond')}{pe('lightning')}• FUTURE SIGNALS — {_fs_mode_title(mode, bw_market)} {pe('fire')}\n\n"
            f"{DIVIDER}\n\n"
            f"{pe('sparkle')}{date_dot}{pe('star')}\n\n"
            f"{pe('hourglass')}TIMEZONE: UTC/GMT +6:00 [DHAKA, BANGLADESH]\n\n"
            f"{pe('warning')}Filtered {_fs_pairs_label(mode, bw_market)} — Avoid Below 80% &amp; Doji Candles\n\n"
            f"{pe('red')} MTG 1 STEP\n\n"
            f"{pe('next')}1 MINUTES:\n\n"
            f" {pe('fire')} BLUE FISH PRIME {pe('fire')}")


def _rules_footer(mode):
    """Bengali 'Rules Of Signal' footer — blackout/whiteout lists
    only (the owner, 2026-11-27). The owner's 👇 (point down) and
    🖥 (computer) have no premium match in the packs, so they are
    dropped, not kept as Unicode (premium-only rule)."""
    if mode == "BLACKOUT FS":
        return (f"\n\n{pe('bell')}Rules Of Signal\n"
                f"আগের কেন্ডেল যেটা হবে তার Opposite Direction এ Entry নিবেন{pe('sparkle')}\n\n"
                f"{pe('chart')}যেমন :- 14:50 এর ক্যান্ডেল যা হবে 14:51 এ তার বিপরীত DIRECTION এ Entry নিতে হবে {pe('check')}")
    if mode == "WHITEOUT FS":
        return (f"\n\n{pe('bell')}Rules Of Signal\n"
                f"আগের কেন্ডেল যেটা হবে তার Same Direction এ Entry নিবেন{pe('sparkle')}\n\n"
                f"{pe('chart')}যেমন :- 14:50 এর ক্যান্ডেল যা হবে 14:51 এ তার একই DIRECTION এ Entry নিতে হবে {pe('check')}")
    return ""


def _join_futures_text(header, lines, footer):
    """Join header + signal lines + footer (the owner, 2026-11-29):
    the FULL list is always shown — no line is ever dropped and
    there is no '+N more' marker. The caller splits the result
    into Telegram-sized chunks with split_message() (see
    _run_futures / the custom-time text flow). One blank line sits
    between BLUE FISH PRIME and the first signal (the owner,
    2026-11-27); signals stay packed after that, one per line. The
    gaps live between the HEADER lines, not between signals (see
    _futures_template_head)."""
    body = header
    for i, ln in enumerate(lines):
        body += ("\n\n" if i == 0 else "\n") + ln
    return body + footer


def _fs_chunk_mode(text):
    """parse_mode for an FS result chunk: 'HTML' when it carries any
    tag (<tg-emoji> or <code>), else plain. Middle chunks are only
    <code> lines, so _html_mode (tg-emoji only) would send them
    plain and the tags would show as literal text."""
    return "HTML" if "<" in (text or "") else None


async def _send_futures_chunks(editor, chat_id, context, texts, first_markup):
    """Send an FS result's chunks: edit the tapped / working message
    with the first chunk, then send the remaining chunks as their
    own messages (each carries only packed signal lines, the last
    one the footer). Fix 36 (the owner, 2026-11-30): the keyboard
    (Refresh + Back to Menu) goes on the LAST chunk, not the first
    — before this it sat on the first message in the MIDDLE of the
    list, with more signals arriving after it. `editor` is the bound
    edit method of the first message (query.edit_message_text /
    working.edit_text). Returns the message id of the message that
    ends up carrying the keyboard, or None when the keyboard is on
    the edited first message (single chunk) or the last send failed
    (callers fall back to the original message id); never raises (a
    failed extra chunk must not hide the first one)."""
    first = texts[0] if texts else ""
    single = len(texts) <= 1
    # If no follow-up message can be sent (no chat id) the keyboard
    # has nowhere else to go, so it stays on the first edit.
    kb_on_first = single or chat_id is None
    try:
        await editor(first, reply_markup=first_markup if kb_on_first else None,
                     parse_mode=_fs_chunk_mode(first))
    except Exception:
        return None
    if chat_id is None or single:
        return None
    last_mid = None
    for i, part in enumerate(texts[1:]):
        is_last = i == len(texts) - 2
        try:
            msg = await context.bot.send_message(
                chat_id=chat_id, text=part,
                reply_markup=first_markup if is_last else None,
                parse_mode=_fs_chunk_mode(part))
            if is_last:
                last_mid = getattr(msg, "message_id", None)
        except Exception:
            if is_last:
                last_mid = None
    return last_mid


def _fix66_passes(sel_mtg, sel_m1, val_mtg, val_m1, min_wr,
                  val_floor):
    """Fix 66: the two-gate MTG1 selection check, in one place
    for all three _filter_win_rate branches.

    Selection (and, when val_floor is given, validation — the
    same two gates in the validation window):
      (a) direct winner — M1 win% >= typed% (selection) /
          M1 validation >= val_floor (validation);
      (b) recovery slot — MTG1 win% >= typed% (selection) /
          MTG1 validation >= val_floor (validation) AND the
          M1 win% >= the recovery floor max(typed% - 20, 60%)
          in that window.
    The M1 floor is the guard: a slot whose MTG1 win% is
    inflated only by a forced/lucky neighbour minute (low M1
    win%) is excluded, while a genuine recovery signal
    (decent on M1, pushed over the line by MTG1) passes.
    A slot passing neither gate is out. When val_floor is
    None (no validation — live/sample mode, < 6 days) only
    the selection gates apply. The recovery floor is rounded
    to 2 decimals: 0.80 - 0.20 is 0.6000000000000001 in binary
    floating point, which would wrongly exclude an exact-60%
    M1 win rate at the boundary."""
    rec_floor = round(max(min_wr - 0.20, 0.60), 2)
    sel_ok = (sel_m1 >= min_wr
              or (sel_mtg >= min_wr and sel_m1 >= rec_floor))
    if not sel_ok:
        return False
    if val_floor is None:
        return True
    return (val_m1 >= val_floor
            or (val_mtg >= val_floor and val_m1 >= rec_floor))


def _filter_win_rate(signals, min_wr, days_data_by_asset=None,
                     is_bw=False, stats_by_asset=None,
                     return_dropped=False, val_floor=None,
                     val_stats_by_asset=None):
    """Fix 30 — Backtest Lab (filter) win% check on FS candidate signals.

    Keeps only signals whose win rate over the SELECTED days is >=
    the TYPED win% (min_wr). Returns (kept, removed_count). Applied
    AFTER the per-hour round-robin (Fix 24), so the hour
    distribution is preserved and only sub-threshold signals are
    removed — sparse-hour fills below the typed % are dropped too
    (the owner accepts fewer signals for higher accuracy).

    Fix 61 (the owner, 2026-12-02) — split-window validation:
    pass `val_floor` (with `_val_wr` annotated on the signals by
    signal_engine.annotate_validation) and a signal must ALSO have
    validation win rate >= val_floor. The validation check reads
    the annotated `_val_wr` (OTC/Real: the validation win rate of
    the signal minute; BW: the validation TRUE win% of the T
    minute — both set by annotate_validation); a signal without
    `_val_wr` is treated as neutral (validation = selection win
    rate). `val_stats_by_asset` is accepted for call-site
    symmetry but the annotated value is authoritative. When
    val_floor is None the behaviour is exactly the old one.

    Fix 66 (the owner, 2026-12-02) — hardened MTG1 selection:
    Fix 65's MTG1-selected list realised only 76.6% because
    the MTG1 win% is noisier (253 slots passed both gates vs
    23 M1-only) and neighbour-inflated background slots
    displaced TRUE minutes. Two gates now (see _fix66_passes):
    (a) direct winner — M1 win% >= typed% AND M1 validation
    >= val_floor; (b) recovery slot — MTG1 win% >= typed%
    AND M1 win% >= max(typed% - 20, 60%), with the same M1
    floor in validation. The M1 rates (`_m1_wr` selection,
    `_val_m1_wr` validation) are annotated by the engines /
    annotate_validation; a dict without them falls back to
    the MTG1-aware rate (pre-Fix-66 behaviour). The BW stats
    branch recomputes both rates from the aggregated counts
    (as it already recomputed `_true_wr`); the BW raw branch
    counts direct wins separately.

    OTC / Real Market: the engine's already-computed win_rate IS
    the Filter's win% — the majority vote over the selected days
    at the same HH:MM (DOJI days excluded) — so the dict value is
    used directly. No filter_one_line call per signal: that does
    per-candle DB queries and would undo Fix 28's speed work.

    Blackout / Whiteout: since Fix 41 the T-1 engine's dict
    win_rate IS the true win% (how often the T candle went in
    the signal direction, for n_days >= 2 with T votes) — so the
    recomputation here agrees with it. It is still recomputed
    (not trusted blindly) because hand-built / legacy dicts and
    1-day dicts still carry the T-1 vote consistency, and this
    is the authoritative definition (the same as
    filters._win_rate_and_pattern: days with a non-DOJI T candle
    whose direction matches the signal direction, divided by the
    voting days). A signal with no voting T day is dropped (no
    evidence, like the Filter's "no data"). The BW direction
    logic itself (against / with the T-1 trend) is untouched —
    this filter is added on top of it.
    When no days data is given (live/sample branch, 1-day data),
    the dict win_rate is used (1.0 there, so mostly a no-op).

    Fix 33: the db-mode path now passes `stats_by_asset` (the
    get_minute_stats() aggregation) instead of days data. The
    recomputation is exactly equivalent: wins = calls if the
    signal direction is CALL else puts, votes = calls + puts —
    the same per-day T-candle direction count the old code did,
    read off the aggregated counts instead of the raw candles.

    Fix 38: `return_dropped=True` returns a third element — the
    dropped signals, each annotated with `_true_wr` (the win%
    this filter actually judged them by: the recomputed BW win%
    for BW modes, the dict win_rate otherwise). The db-mode BW
    path uses it for the minimum-per-hour top-up
    (_top_up_bw_hours); all other callers keep the 2-tuple."""
    if not is_bw or (not days_data_by_asset and stats_by_asset is None):
        # Fix 61: the validation check rides on the annotated
        # `_val_wr` (missing -> neutral, validation = selection).
        # Fix 66: the two-gate selection (see _fix66_passes) —
        # direct winner or recovery slot, in both windows. The
        # M1 rates (`_m1_wr` / `_val_m1_wr`) are annotated by
        # the engines / annotate_validation; a dict without
        # them falls back to the MTG1-aware rate, which is the
        # pre-Fix-66 behaviour (gate (a) then decides alone).
        def _passes(s):
            return _fix66_passes(
                s.get("win_rate", 0.0),
                s.get("_m1_wr", s.get("win_rate", 0.0)),
                s.get("_val_wr", s.get("win_rate", 0.0)),
                s.get("_val_m1_wr",
                      s.get("_val_wr",
                            s.get("_m1_wr", s.get("win_rate", 0.0)))),
                min_wr, val_floor)
        kept = [s for s in signals if _passes(s)]
        if not return_dropped:
            return kept, len(signals) - len(kept)
        dropped = []
        for s in signals:
            if not _passes(s):
                s["_true_wr"] = s.get("win_rate", 0.0)
                dropped.append(s)
        return kept, len(dropped), dropped
    if stats_by_asset is not None:
        # Fix 33: win% from the aggregated T-minute (calls, puts).
        # Fix 65: the TRUE win% is MTG1-aware — M1 wins in the
        # direction PLUS MTG1 recoveries (an M1 loss whose next
        # minute went the signal direction), read off the
        # aggregated mtg_calls / mtg_puts.
        kept = []
        dropped = []
        for s in signals:
            st = stats_by_asset.get(s["asset"], {}).get(s["hhmm"])
            if not st:
                s["_true_wr"] = 0.0
                s["_m1_wr"] = 0.0
                dropped.append(s)
                continue
            m1_wins = (st["calls"] if s["direction"] == "CALL"
                       else st["puts"])
            mtg_wins = (st.get("mtg_calls", 0)
                        if s["direction"] == "CALL"
                        else st.get("mtg_puts", 0))
            wins = m1_wins + mtg_wins
            votes = st["calls"] + st["puts"]
            if votes:
                s["_true_wr"] = wins / votes
                s["_m1_wr"] = m1_wins / votes
            else:
                s["_true_wr"] = 0.0
                s["_m1_wr"] = 0.0
            # Fix 61: validation TRUE win% (annotated `_val_wr`
            # from the validation window's stats); missing means
            # neutral (validation = selection true win%).
            # Fix 66: the two-gate selection (see _fix66_passes)
            # — `_val_m1_wr` is the annotated M1-only validation
            # TRUE win% (missing -> the MTG1-aware `_val_wr`,
            # then the M1 selection rate: the validation window
            # is the better estimate than the selection window).
            val_mtg = s.get("_val_wr", s["_true_wr"])
            val_m1 = s.get("_val_m1_wr",
                           s.get("_val_wr", s.get("_m1_wr", 0.0)))
            if votes and _fix66_passes(s["_true_wr"], s["_m1_wr"],
                                       val_mtg, val_m1,
                                       min_wr, val_floor):
                kept.append(s)
            else:
                dropped.append(s)
        if not return_dropped:
            return kept, len(dropped)
        return kept, len(dropped), dropped
    # BW: per-asset, per-day lookup of the T candle's direction.
    lookups = {}
    for asset, days_data in days_data_by_asset.items():
        per_day = []
        for day in days_data:
            lookup = {}
            for raw in day:
                c = normalize_candle(raw)
                if c["hhmm"]:
                    lookup[c["hhmm"]] = candle_direction(c)
            per_day.append(lookup)
        lookups[asset] = per_day
    kept = []
    dropped = []
    for s in signals:
        wins = votes = m1_wins = 0
        per_day = lookups.get(s["asset"], [])
        # Fix 65: the TRUE win% is MTG1-aware — an M1 loss on a
        # day is a win when that day's NEXT minute went the
        # signal direction (the checker's MTG1 rule). A 23:59
        # T candle's T+1 is the next day's 00:00 when that day
        # is in the data; a missing or DOJI T+1 leaves the loss
        # standing. Fix 66: `m1_wins` counts the direct wins
        # only (no recoveries) — the two-gate selection needs
        # both numbers.
        for di, lookup in enumerate(per_day):
            d = lookup.get(s["hhmm"])
            if d is None or d == "DOJI":
                continue
            votes += 1
            if d == s["direction"]:
                wins += 1
                m1_wins += 1
            else:
                nxt = _next_hhmm(s["hhmm"])
                d1 = lookup.get(nxt) if nxt else None
                if d1 is None and s["hhmm"] == "23:59" \
                        and di + 1 < len(per_day):
                    d1 = per_day[di + 1].get("00:00")
                if d1 == s["direction"]:
                    wins += 1
        s["_true_wr"] = (wins / votes) if votes else 0.0
        s["_m1_wr"] = (m1_wins / votes) if votes else 0.0
        # Fix 66: the two-gate selection (no validation window
        # on this raw path — live/sample mode never validates).
        if votes and _fix66_passes(s["_true_wr"], s["_m1_wr"],
                                   s["_true_wr"], s["_m1_wr"],
                                   min_wr, None):
            kept.append(s)
        else:
            dropped.append(s)
    if not return_dropped:
        return kept, len(dropped)
    return kept, len(dropped), dropped


def _top_up_bw_hours(kept, dropped, floor_wr, min_per_hour=3,
                     max_per_hour=6, max_total=12):
    """Fix 38 — minimum-per-hour guarantee for Blackout/Whiteout FS.

    Fix 63 (the owner, 2026-12-02): this helper is NO LONGER
    CALLED by any FS path — the per-hour top-up is off in all
    four modes, so hours vary naturally (some 1-2, some 3-6,
    some empty) instead of every hour being force-filled to
    exactly 3, which looked artificially made. The helper is
    kept (and its unit tests kept) for reference; the behaviour
    below is what it used to do.

    Fix 30 drops the Fix 24 sparse-hour fills (below the typed %),
    so at max % + max days a BW hour can end up with 0-1 signals
    even though candidates exist just below the typed %. This tops
    sparse hours back up from the DROPPED candidates (the signals
    _filter_win_rate removed), best TRUE win% first, down to the
    floor (max(typed% - 20, 60%) — the same floor as the Fix 24
    sparse fill). The top-up signals are REAL signals (they passed
    the engine, just below the typed %); no marker is added to
    them in the output. The 7-min gap, the per-hour cap and the
    per-2h cap are all re-checked — a candidate that would break
    one is skipped (the next-best in that hour is tried instead).
    An hour is topped up to min_per_hour or until no candidate
    above the floor remains in it. OTC / Real Market never call
    this (Fix 30 drop, no re-fill, unchanged). Returns the
    combined list sorted by (hhmm, asset), like cross_asset_filter.

    Fix 61 (the owner, 2026-12-02): the same helper now tops up
    ALL FOUR modes after the validation drop, in TWO tiers —
    (A) dropped candidates whose validation win rate is >= 60%,
    best-validation-first, then (B) the rest, best selection
    win% first (the old rule). Without validation no dropped
    signal carries `_val_wr`, so tier A is empty and tier B is
    exactly the old behaviour."""
    if not dropped or min_per_hour <= 0:
        return list(kept)
    kept_minutes = [hhmm_to_minutes(s["hhmm"]) for s in kept]
    per_hour = {}
    per_2h = {}
    for s in kept:
        mins = hhmm_to_minutes(s["hhmm"])
        hour = s["hhmm"][:2]
        per_hour[hour] = per_hour.get(hour, 0) + 1
        seg = mins // 120
        per_2h[seg] = per_2h.get(seg, 0) + 1
    # Candidates above the floor, best true win% first (then
    # strength, then time — the same ranking as the round-robin).
    # Fix 61: two tiers — (A) validation >= 60%, best-validation
    # first, then (B) the rest by selection win% (the old rule).
    # `_true_wr` is the selection win% here (set by
    # _filter_win_rate for every dropped signal, BW or not).
    pool = [s for s in dropped if s.get("_true_wr", 0.0) >= floor_wr]

    def _sel_wr(s):
        return s.get("_true_wr", s.get("win_rate", 0.0))

    tier_a_ids = {id(s) for s in pool
                  if s.get("_val_wr") is not None and s["_val_wr"] >= 0.60}
    tier_a = [s for s in pool if id(s) in tier_a_ids]
    tier_a.sort(key=lambda s: (-s["_val_wr"], -_sel_wr(s),
                               -s.get("strength", 0.0),
                               s["hhmm"], s["asset"]))
    tier_b = [s for s in pool if id(s) not in tier_a_ids]
    tier_b.sort(key=lambda s: (-_sel_wr(s), -s.get("strength", 0.0),
                               s["hhmm"], s["asset"]))
    by_hour = {}
    for s in tier_a + tier_b:
        by_hour.setdefault(s["hhmm"][:2], []).append(s)
    added = []
    for hour in sorted(by_hour):
        while per_hour.get(hour, 0) < min_per_hour:
            cand = None
            for s in by_hour[hour]:
                mins = hhmm_to_minutes(s["hhmm"])
                if any(abs(mins - k) < MIN_GAP_MINUTES
                       for k in kept_minutes):
                    continue
                if per_hour.get(hour, 0) >= max_per_hour:
                    break
                if per_2h.get(mins // 120, 0) >= max_total:
                    continue
                cand = s
                break
            if cand is None:
                break
            by_hour[hour].remove(cand)
            added.append(cand)
            mins = hhmm_to_minutes(cand["hhmm"])
            kept_minutes.append(mins)
            per_hour[hour] = per_hour.get(hour, 0) + 1
            seg = mins // 120
            per_2h[seg] = per_2h.get(seg, 0) + 1
    out = list(kept) + added
    out.sort(key=lambda s: (s["hhmm"], s["asset"]))
    return out


# Fix 44 (load test, 2026-11-30): cap concurrent FS generations.
# One generation is CPU-heavy (SQL aggregation over ~1.4M rows +
# ~135k aggregated rows materialised into Python dicts) and the
# worker threads share the process's ~1.5 CPUs with the event
# loop; with no cap, 50 concurrent users starved the loop for
# 66-131 s (buttons unanswered, AI/FS calls timing out at 120 s).
# Two at a time leaves CPU for the loop and for light functions;
# further FS requests queue (slower FS, responsive bot). The cap
# is on the db-mode compute only (the heavy path); live/sample
# mode is untouched.
_FS_SEMAPHORE = asyncio.Semaphore(2)


def _relax_single_asset_validation(kept, dropped):
    """Fix 61: single-asset validation relax. There is no
    per-hour structure on the single-asset path, so the relax is
    global: strict first; if the strict result is EMPTY, keep
    the dropped candidates with validation >= 60%; if that is
    empty too, keep the whole (unvalidated) dropped list — the
    single-asset path never returns empty while candidates
    exist. A non-empty strict result is returned untouched."""
    if kept or not dropped:
        return kept
    relaxed = [s for s in dropped if s.get("_val_wr", 0.0) >= 0.60]
    return relaxed or list(dropped)


def _learn_annotate(signals, db, days, pct):
    """Fix 71: stamp learned-score boost keys onto FS signals so
    cross_asset_filter ranks learned slots first. `_learn_boost`
    1 = the nightly worker stored a score for this (asset,
    minute, direction) at the resolved setting; 0 = unlearned
    (ranks exactly as before). `_learn_score` is the stored
    score (tiebreak inside the learned group). One indexed query
    via learning.learned_scores_for; a no-op (no keys stamped)
    when learning is not active or nothing matches — so flag OFF
    runs the OLD logic with zero change. Never raises. The
    single-asset path has no ranking step (its list is
    time-ordered), so it is NOT annotated — the boost applies
    to the multi-asset path only."""
    if not signals:
        return
    try:
        scores = learning.learned_scores_for(db, signals, days, pct)
    except Exception:
        return
    for s in signals:
        key = (s.get("asset"), s.get("hhmm"), s.get("direction"))
        score = scores.get(key)
        s["_learn_boost"] = 1 if score is not None else 0
        s["_learn_score"] = score if score is not None else 0.0


def _live_payouts(db):
    """Fix 77: {normalized asset: payout %} from the payouts
    table (the collector's live snapshot, one tiny SELECT).
    Empty / error -> {} — payouts stay unknown, never fake.
    Used by the Fix 71/76 store helpers so every stored
    signal carries the payout live at its own time."""
    try:
        return {candles_db.normalize_asset_name(a):
                (int(round(p)) if p is not None else None)
                for a, p, _o, _u in db.get_payouts()}
    except Exception:
        return {}


def _store_fs_generated_list(db, signals, gen_date, days, pct):
    """Fix 71: record a generated FS list for the morning
    verifier (fs_generated table). Best-effort — never raises,
    so a storage failure can never break the signal reply. BW
    signals carry their derived T-1 direction in the dict even
    though the printed line hides it, so they verify like any
    other signal. The live/sample path (not db mode) does NOT
    store — production runs db mode; the verifier covers the
    db path."""
    if not signals:
        return
    try:
        payouts = _live_payouts(db)
        rows = []
        for s in signals:
            if not (s.get("asset") and s.get("hhmm") and s.get("direction")):
                continue
            # Fix 77: payout live at generation time, 6th element.
            rows.append((s["asset"], s["hhmm"], s["direction"], days, pct,
                         payouts.get(candles_db.normalize_asset_name(
                             s["asset"]))))
        if rows:
            db.store_fs_generated(gen_date, rows)
    except Exception as exc:
        logger.info("fs_generated store failed (ignored): %s", exc)


def _store_checker_results(db, results, check_date):
    """Fix 76: record Checker outcomes for the morning verifier
    (checker_backtest_checked table, source 'checker').
    Best-effort — never raises, so a storage failure can never
    break the check reply (same fails-open pattern as
    _store_fs_generated_list). The outcome stored is the FINAL
    MTG1-aware result (Fix 78): a line that COUNTS as a win
    (direct M1 win, or M1 loss recovered by MTG1) stores a win;
    a line that COUNTS as a loss stores a loss; a line that
    COUNTS as DOJI — an M1 DOJI, or an M1 loss whose MTG1
    minute was a DOJI — is NOT stored at all (excluded like
    the Checker excludes it), so learning never learns it as
    a loss. The (m1_win, mtg1_win) pair keeps the M1/MTG1
    breakdown; the worker reads the outcome as m1_win OR
    mtg1_win, which is exactly the final result. DOJI / NO
    DATA lines are NOT stored. Directionless Blackout/Whiteout
    lines store their derived direction (the checker's
    `_expected`, from that date's T-1 candle); a line with no
    derivable direction is skipped."""
    if not results:
        return
    try:
        rows = []
        for r in results:
            direction = r.get("direction") or r.get("_expected")
            if not direction or direction not in ("CALL", "PUT"):
                continue
            # Fix 78: the COUNTED result decides — a final DOJI
            # (M1 DOJI, or M1 LOSS + MTG1 DOJI) is never stored.
            if _final_result(r) not in ("WIN", "LOSS"):
                continue
            if r.get("result") == "WIN":
                m1_win, mtg1_win = 1, None
            else:  # M1 LOSS with a counted WIN (MTG1 recovery)
                   # or a counted LOSS (MTG1 LOSS / NO DATA / off)
                m1_win = 0
                mtg1 = r.get("mtg1")
                mtg1_win = (1 if mtg1 == "WIN"
                            else (0 if mtg1 is not None else None))
            # Fix 79: payout is NOT stored here — the payout
            # live at check time is the WRONG payout for a
            # morning signal (the Fix 77 bug: a 00:18 loss
            # showed the 9 PM payout). The stored `payout`
            # column stays (do not drop it) but Checker rows
            # carry NULL; the display looks the loss-TIME
            # payout up from payout_snapshots — the single
            # source of truth — so the two can never disagree.
            rows.append((r["asset"], r["hhmm"], direction, "checker",
                         m1_win, mtg1_win, None))
        if rows:
            db.store_checker_backtest_checked(check_date, rows)
    except Exception as exc:
        logger.info("checker feedback store failed (ignored): %s", exc)


def _store_backtest_lines(db, lines, today, mode):
    """Fix 76: record every Backtest Lab line checked — kept AND
    dropped — as a PENDING feedback row for today
    (checker_backtest_checked table, source 'backtest').
    Best-effort — never raises, so a storage failure can never
    break the filter reply. The lines are FUTURE signals for
    today, so the outcome is not known yet (m1_win / mtg1_win
    NULL); the nightly worker verifies them against today's
    candles on the next morning run, exactly like an
    fs_generated row. Lines WITH a direction store it as-is;
    directionless Blackout/Whiteout lines store the direction
    derived from TODAY's T-1 candle (the same derivation the
    filter uses for its trend check); a line whose direction
    cannot be derived (today's T-1 missing or DOJI) is
    skipped — it contributes no feedback either way."""
    if not lines:
        return
    try:
        mode = (mode or "OTC").upper()
        rows = []
        for line in lines:
            direction = line.get("direction")
            if not direction and mode in ("BLACKOUT", "WHITEOUT"):
                t1 = _today_t1_direction(
                    db, line["asset"], line["hhmm"], today)
                if t1 is None:
                    continue
                if mode == "BLACKOUT":
                    direction = "PUT" if t1 == "CALL" else "CALL"
                else:
                    direction = t1
            if not direction or direction not in ("CALL", "PUT"):
                continue
            # Fix 79: payout is NOT stored here either — a
            # backtest line is a FUTURE signal, so its own-time
            # payout is not known at check time; storing the
            # check-time payout would be the same Fix 77 bug.
            # The payout column stays; these rows carry NULL.
            rows.append((line["asset"], line["hhmm"], direction,
                         "backtest", None, None, None))
        if rows:
            db.store_checker_backtest_checked(today, rows)
    except Exception as exc:
        logger.info("backtest feedback store failed (ignored): %s", exc)


def _compute_futures_text_db_in_thread(user_data, start, end,
                                       database_url, sqlite_path,
                                       progress=None):
    """Thread worker for the db-mode FS compute (Fix 27).

    Runs on a worker thread via asyncio.to_thread: it opens its OWN
    CandleDB connection (never the shared singleton — psycopg2 and
    sqlite3 connections must not be shared across threads) and
    closes it when done. `database_url` / `sqlite_path` are copied
    from the singleton on the event loop, so this connects to the
    exact same database. `progress` (Fix 65) is the shared stage
    dict the sync body writes into as stages complete."""
    db = candles_db.CandleDB(database_url=database_url,
                             sqlite_path=sqlite_path)
    try:
        return _compute_futures_text_db_sync(user_data, start, end, db,
                                             progress=progress)
    finally:
        db.close()


async def _compute_futures_text_db(context, start, end, progress=None):
    """FUTURES SIGNALS from the candle database (Render / db mode).

    Fix 27: the compute is synchronous DB + CPU work that used to
    run directly on the event loop, freezing every other user while
    one generation ran. It now runs in a worker thread
    (asyncio.to_thread) on its own DB connection, so the event loop
    stays free for other users' buttons. Fix 33: the heavy
    aggregation itself moved into SQL (get_minute_stats), so the
    worker thread's Python work is small and the GIL is mostly
    free — the thread that used to starve the loop no longer has
    ~1M candles of Python loops to run. Only a snapshot of this
    user's user_data crosses into the thread (lists copied, so the
    live dict can never be mutated under the compute); the
    progress bar edits stay on the event loop in the caller, and
    the worker thread only writes stage numbers into the shared
    `progress` dict (Fix 65)."""
    snapshot = {k: (list(v) if isinstance(v, list) else v)
                for k, v in context.user_data.items()}
    base = _db()
    # Fix 44: backpressure — at most 2 generations at once (see
    # _FS_SEMAPHORE). The wait queues here, on the loop, so the
    # loop stays free to answer other users while FS waits.
    async with _FS_SEMAPHORE:
        return await asyncio.to_thread(
            _compute_futures_text_db_in_thread, snapshot, start, end,
            base.database_url, base.sqlite_path, progress)


def _compute_futures_text_db_sync(user_data, start, end, db,
                                  progress=None):
    """Synchronous db-mode FS compute (worker-thread body).

    `user_data` is a per-user snapshot (never the live dict),
    `db` is a connection owned by this thread. No Telegram I/O
    here, no shared mutable state — safe to run off the loop.
    `progress` (Fix 65) is the shared stage dict the caller
    polls: this body writes 10% (start), 40% (query done), 70%
    (validation done), 90% (ranking done), 100% (sending) into
    it as stages complete.

    No Quotex login anywhere in this function — every candle comes
    from the DB (backfill + batch collector). Single asset:
    majority vote over the last N completed days with data.
    SELECT ALL: the same for every asset in the DB for this mode,
    then the cross-asset filter — Fix 24 (the owner, 2026-11-29):
    tiered ranking (90%+ first), max 6/hour. Fix 64 (the owner,
    2026-12-02): the fixed 7-min gap is GONE — gaps emerge
    naturally from the data; only same-move dedupe remains
    (same asset + same direction within 3 minutes).
    Fix 63 (the owner, 2026-12-02): the per-hour round-robin and
    sparse-hour fill are OFF — hours vary naturally (some 1-2,
    some 3-6, some empty) instead of every hour being force-filled
    to exactly 3. Blackout/whiteout use the T-1 engine
    (see signal_engine.generate_prev_minute_signals_from_stats) and print
    WITHOUT a direction. Fix 33: the candles are NO LONGER loaded
    into Python at all — CandleDB.get_minute_stats() aggregates
    per-(asset, HH:MM) calls/puts + representative candle in ONE
    SQL query, and the stats engines mirror the old raw-candle
    engines exactly on that aggregation. The result follows the
    owner's template exactly: no Assets/Dates/Days line, no
    Time/Source line, no Signals-count line, no disclaimer, no
    Generated line."""
    asset = user_data.get("fs_asset", "USDMXN_otc")
    if isinstance(asset, list) and len(asset) == 1:
        # One picked asset behaves exactly like the old single pick
        # (no cross-asset filter — there is nothing to rank across).
        asset = asset[0]
    days = user_data.get("fs_days", 1)
    mode = user_data.get("fs_mode", "OTC FS")
    pct = user_data.get("fs_pct", 70)
    min_wr = pct / 100.0
    today = _today_date_str()
    date_dot = dot_date(today)
    is_bw = mode in ("BLACKOUT FS", "WHITEOUT FS")
    bw_mode = {"BLACKOUT FS": "BLACKOUT",
               "WHITEOUT FS": "WHITEOUT"}.get(mode)
    # Fix 39: the BW market choice ("OTC" or "REAL"); None means
    # the OTC default (the pre-Fix-39 behaviour).
    bw_market = user_data.get("fs_bw_market")
    _set_progress(progress, 10, "Reading database…")

    # Fix 24 (the owner, 2026-11-29): the multi-asset path
    # generates down to a floor (typed% - 20, at least 60%) so the
    # cross-asset filter can fill a sparse hour with slightly
    # lower-% signals; the single-asset path keeps the typed %
    # (wr defaults to min_wr).
    floor_wr = max(pct - 20, 60) / 100.0

    def _gen(a, dates, wr=None, stats=None):
        """Generate for one asset from its SQL-aggregated minute
        stats (Fix 33: {hhmm: {calls, puts, rep, rep_voting}}).
        The stats engines mirror the old raw-candle engines
        exactly, so the signals are identical to the old
        load-days + generate path."""
        if wr is None:
            wr = min_wr
        if stats is None:
            stats = {}
        if is_bw:
            return generate_prev_minute_signals_from_stats(
                stats, a, start, end, mode=bw_mode, min_win_rate=wr,
                n_days=len(dates))
        return generate_futures_signals_from_stats(
            stats, a, start, end, min_win_rate=wr, apply_gap=False,
            n_days=len(dates))

    # Multi-asset selection: a list of assets, or "ALL" for every asset
    # in this mode. Both go through the cross-asset filter (Fix 24:
    # per-hour round-robin, tiered ranking, sparse-hour fill down
    # to the floor; Fix 64: no fixed gap — same-move dedupe only).
    if isinstance(asset, list) or asset == "ALL":
        if asset == "ALL":
            db_assets = _filter_assets_by_mode(db.get_assets(), mode,
                                               bw_market)
        else:
            # Only the picked assets, in the user's pick order.
            all_mode = _filter_assets_by_mode(db.get_assets(), mode,
                                              bw_market)
            order = {a: i for i, a in enumerate(asset)}
            db_assets = [a for a in all_mode if a in order]
            db_assets.sort(key=lambda a: order.get(a, 999))
        if not db_assets:
            return (f"{pe('cross')} No candles for the selected assets in the database yet.\n"
                    "The separate backfill collector collects the last 30 days first. "
                    "Please try again in a bit.")
        # Fix 43 (load test, 2026-11-30): the old code called
        # db.get_dates() (no asset) here — a full-table DISTINCT
        # scan (~0.94 s on 1.4M rows) on EVERY FS generation.
        # recent_completed_dates() probes backwards with has_date()
        # (indexed LIMIT 1) for the same last-N completed dates.
        dates = db.recent_completed_dates(days, today)
        if not dates:
            dates = [today]
        # Fix 33: ONE SQL aggregation for every asset+date (no raw
        # candles cross into Python at all) instead of Fix 28's
        # one batched raw-candle load.
        # Fix 61: split-window validation (N >= 6 days only) —
        # selection = older days, validation = most recent days.
        # ONE SQL query for BOTH windows
        # (get_minute_stats_split: conditional aggregation — the
        # validation adds ~zero extra query cost, same rows scanned
        # once; the 10-15 s generation budget). The engines still
        # never see a raw candle. With < 6 dates there is no split
        # and the old single-aggregation path runs exactly as before.
        sel_dates, val_dates = split_validation_dates(dates)
        validation_on = bool(val_dates)
        val_floor = (validation_floor(len(dates))
                     if validation_on else None)
        if validation_on:
            sel_stats, val_stats = db.get_minute_stats_split(
                db_assets, sel_dates, val_dates, start, end)
            all_stats = sel_stats
        else:
            all_stats = db.get_minute_stats(db_assets, dates, start, end)
            val_stats = None
        _set_progress(progress, 40, "Candles loaded")
        all_signals = []
        for a in db_assets:
            all_signals.extend(_gen(a, sel_dates if validation_on else dates,
                                    floor_wr,
                                    stats=all_stats.get(a, {})))
        if validation_on:
            # Fix 61: annotate the validation win rate before the
            # round-robin, so the ranking is validation-first.
            annotate_validation(all_signals, val_stats)
            _set_progress(progress, 70, "Validation done")
        if not all_signals:
            return (f"{pe('cross')} No signals found after the filter.\n"
                    "Try another window, or wait for the next collection run.")
        # Fix 24 (the owner, 2026-11-29): tiered ranking (90%+
        # first), max 6/hour, per-2h cap. Fix 64 (the owner,
        # 2026-12-02): the fixed 7-min gap is GONE — gaps emerge
        # naturally from the data; only the same-move dedupe
        # (same asset + same direction within 3 min) applies.
        # Fix 63 (the owner, 2026-12-02): the per-hour round-robin
        # and sparse-hour fill are OFF — min_per_hour=0, so hours
        # vary naturally (some 1-2, some 3-6, some empty) instead
        # of every hour being force-filled to exactly 3, which
        # looked artificially made. Validation (Fix 61) still
        # applies to every kept signal.
        # Fix 30: Backtest Lab filter win% check on top.
        # Fix 66 (the owner, 2026-12-02): the two gates run
        # BEFORE the ranking / dedupe / caps — a gate-failing
        # signal must not win a dedupe slot (or a 6/hour cap
        # slot) over a gate-passing one. Before Fix 66 the
        # filter ran after cross_asset_filter, which was safe
        # when the only gate was the MTG1-aware win% (every
        # dedupe winner passed it); with the M1 floor a dedupe
        # winner can fail the gates — on the BW fixture the
        # T-1 neighbour minute (M1 validation 100%) won the
        # dedupe over the TRUE T minute, then failed the M1
        # floor, and the whole move vanished from the list.
        # Fix 33: the BW recomputation reads the aggregated
        # T-minute (calls, puts) instead of the raw days data.
        # Fix 63 (the owner, 2026-12-02): the Fix 38 / Fix 61
        # per-hour top-up is OFF in all four modes — no hour is
        # force-filled from the dropped candidates anymore.
        # Fix 61: validation is enforced here too (selection >=
        # typed% AND validation >= val_floor).
        if is_bw:
            gated, _removed = _filter_win_rate(
                all_signals, min_wr, None, is_bw,
                stats_by_asset=all_stats,
                val_floor=val_floor, val_stats_by_asset=val_stats)
        elif validation_on:
            gated, _removed = _filter_win_rate(
                all_signals, min_wr, None, is_bw, stats_by_asset=None,
                val_floor=val_floor)
        else:
            gated, _removed = _filter_win_rate(
                all_signals, min_wr, None, is_bw, stats_by_asset=None)
        # Fix 71: learned-score boost — when learning is active,
        # slots the worker stored rank first (boost 1, stored
        # score as the tiebreak); unlearned slots keep boost 0
        # and rank exactly as before. One indexed query, never
        # per-signal; flag OFF is a no-op (old logic untouched).
        _learn_annotate(gated, db, days, pct)
        kept = cross_asset_filter(gated, min_win_rate=min_wr,
                                  apply_dedupe=True, min_per_hour=0,
                                  floor_win_rate=floor_wr)
        _set_progress(progress, 90, "Ranking done")
        if not kept:
            return (f"{pe('cross')} No signals found after the filter.\n"
                    "Try another window, or wait for the next collection run.")
        # Fix 71: record the generated list for the morning
        # verifier (live feedback) — best-effort, never breaks
        # the reply.
        _store_fs_generated_list(db, kept, today, days, pct)
        lines = [f"<code>{ln}</code>" for ln in
                 format_signals_list(kept, show_direction=not is_bw)]
        _set_progress(progress, 100, "Sending…")
        return _join_futures_text(
            _futures_template_head(mode, date_dot, pct, bw_market), lines,
            _rules_footer(mode))

    dates, _available = available_signal_dates(db, asset, days)
    if not dates:
        return (f"{pe('cross')} No candles for {display_asset(asset)} in the database yet.\n"
                "The separate backfill collector collects the last 30 days first. "
                "Please try again in a bit.")
    # Fix 33: the single-asset path also reads the SQL aggregation
    # (no raw candles into Python); the BW win% recomputation reads
    # the same aggregated stats. The diagnostics path below still
    # loads raw candles (only when 0 signals — unchanged).
    # Fix 61: split-window validation (N >= 6 days only) — the
    # same split as the multi-asset path, ONE SQL query for both
    # windows (get_minute_stats_split, conditional aggregation).
    # There is no per-hour structure on the single-asset path, so
    # the relax is global: strict first; if empty, validation
    # >= 60%; if still empty, the old (unvalidated) list.
    sel_dates, val_dates = split_validation_dates(dates)
    validation_on = bool(val_dates)
    if validation_on:
        val_floor = validation_floor(len(dates))
        sel_stats, val_stats = db.get_minute_stats_split(
            [asset], sel_dates, val_dates, start, end)
        sel_stats = sel_stats.get(asset, {})
        val_stats = val_stats.get(asset, {})
        _set_progress(progress, 40, "Candles loaded")
        signals = _gen(asset, sel_dates, stats=sel_stats)
        annotate_validation(signals, {asset: val_stats})
        _set_progress(progress, 70, "Validation done")
        signals, _removed, dropped = _filter_win_rate(
            signals, min_wr, None, is_bw,
            stats_by_asset={asset: sel_stats} if is_bw else None,
            val_floor=val_floor, return_dropped=True)
        signals = _relax_single_asset_validation(signals, dropped)
    else:
        single_stats = db.get_minute_stats([asset], dates, start, end)
        single_stats = single_stats.get(asset, {})
        _set_progress(progress, 40, "Candles loaded")
        signals = _gen(asset, dates, stats=single_stats)
        signals, _removed = _filter_win_rate(
            signals, min_wr, None, is_bw,
            stats_by_asset={asset: single_stats} if is_bw else None)
    _set_progress(progress, 90, "Ranking done")
    lines = [f"<code>{ln}</code>" for ln in
             format_signals_list(signals, show_direction=not is_bw)]
    if not lines:
        diag_text = ""
        if not is_bw:
            try:
                d = diagnose_window(load_days_from_db(db, asset, dates), asset, start, end)
                diag_text = (f"\n\n{pe('search')} Diagnostics:\n"
                             f"Candles: {d['total']} | Raw: {d['raw']} | {pe('minus')}: {d['doji']}\n"
                             f"Median body: {d['median_body']:.5f} | Median range: {d['median_range']:.5f}\n"
                             f"Median body/range: {d['median_ratio']:.2f} | Price: {d['median_price']:.4f}\n"
                             f"Too few strong candles in this window, so the filter removed them all. "
                             f"Try another window (e.g. 00:00-01:59), or wait for the next collection run.")
            except Exception:
                pass
        return f"{pe('cross')} No signals found after the filter." + diag_text
    # Fix 71: record the generated list for the morning verifier
    # (live feedback) — best-effort, never breaks the reply.
    _store_fs_generated_list(db, signals, today, days, pct)
    _set_progress(progress, 100, "Sending…")
    return _join_futures_text(
        _futures_template_head(mode, date_dot, pct, bw_market), lines,
        _rules_footer(mode))


async def _compute_futures_text(context, start, end, progress=None):
    """Build the FUTURE SIGNALS result text (no Telegram UI here).

    Returns the full result text. Used by both the callback flow
    (_run_futures, which edits the tapped message) and the text flow
    (custom time, which edits a 'Working...' message). The result
    follows the owner's template exactly (see _futures_template_head):
    no Assets/Dates/Days line, no Time/Source line, no Signals-count
    line, no disclaimer, no Generated line."""
    asset = context.user_data.get("fs_asset", "USDMXN_otc")
    if isinstance(asset, list) and len(asset) == 1:
        # One picked asset behaves exactly like the old single pick
        # (no cross-asset filter — there is nothing to rank across).
        asset = asset[0]
    days = context.user_data.get("fs_days", 1)
    mode = context.user_data.get("fs_mode", "OTC FS")
    pct = context.user_data.get("fs_pct", 70)
    min_wr = pct / 100.0
    # Fix 24 (the owner, 2026-11-29): the sparse-hour fill floor —
    # typed% - 20, at least 60%.
    floor_wr = max(pct - 20, 60) / 100.0
    eff_date = _effective_date()
    date_dot = dot_date(_today_date_str())
    is_bw = mode in ("BLACKOUT FS", "WHITEOUT FS")
    bw_mode = {"BLACKOUT FS": "BLACKOUT",
               "WHITEOUT FS": "WHITEOUT"}.get(mode)
    # Fix 39: the BW market choice ("OTC" or "REAL").
    bw_market = context.user_data.get("fs_bw_market")
    # Fix 65: the progress bar's first stage (the db branch
    # re-sets the same 10% inside the worker thread).
    _set_progress(progress, 10, "Reading database…"
                  if config.DATA_MODE == "db"
                  else "Connecting to Quotex…")
    # db mode: everything comes from the candle database (no login).
    if config.DATA_MODE == "db":
        return await _compute_futures_text_db(context, start, end,
                                              progress=progress)

    def _gen_one(a, day_cs, wr=None):
        if wr is None:
            wr = min_wr
        if is_bw:
            return generate_prev_minute_signals(
                [day_cs], a, start, end, mode=bw_mode, min_win_rate=wr)
        return generate_futures_signals(
            [day_cs], a, start, end, min_win_rate=wr, apply_gap=False)

    # SELECT ALL: fetch the open assets for this mode (live), 3-at-a-time,
    # then the cross-asset filter — Fix 24 (the owner, 2026-11-29):
    # per-hour round-robin, tiered ranking, sparse-hour fill down
    # to the floor (Fix 64: no fixed gap — same-move dedupe only). Without a live login only USDMXN is shown.
    # A list (multi-asset selection) takes the same path, restricted
    # to the picked assets.
    if asset == "ALL" or isinstance(asset, list):
        if isinstance(asset, list):
            assets = list(asset)
        else:
            assets = context.user_data.get("fs_assets") or config.SAMPLE_ASSETS
        if config.DATA_MODE != "live" or not config.has_quotex_login():
            # No live login: fall through to the single-asset path
            # with the first picked asset.
            asset = assets[0] if isinstance(asset, list) else "USDMXN_otc"
        else:
            all_signals = []
            failed = []
            async def _one(a):
                try:
                    cs, src = await get_candles_for(a, eff_date)
                except quotex_client.QuotexRateLimited:
                    raise
                except Exception as exc:
                    failed.append(f"{a}: {exc}")
                    return []
                if not cs:
                    failed.append(f"{a}: {src}")
                    return []
                day_cs = [c for c in cs if c.get("datetime", "").startswith(eff_date)]
                # Real strength (body/range) is set inside
                # generate_futures_signals — do NOT overwrite it with
                # win_rate (for 1-day signals win_rate is always 1.0).
                # Fix 24: generate down to the floor so the filter
                # can fill a sparse hour with lower-% signals.
                return _gen_one(a, day_cs, floor_wr)
            try:
                results = await quotex_client.fetch_batch_3_at_a_time_async(assets, _one)
            except quotex_client.QuotexRateLimited as exc:
                return f"{pe('cross')} {html.escape(str(exc))}"
            for a, sigs in results.items():
                all_signals.extend(sigs or [])
            _set_progress(progress, 50, "Candles loaded")
            if not all_signals:
                detail = "; ".join(html.escape(str(f)) for f in failed[:3]) if failed else "No reason reported"
                return (f"{pe('cross')} No data found for any asset.\n{detail}\n"
                        "Check the Quotex login / 429 and try again.")
            # Fix 63 (the owner, 2026-12-02): min-per-hour top-up
            # is OFF here too (min_per_hour=0) — hours vary
            # naturally, like the db path. Fix 64: the fixed 7-min
            # gap is gone here too — same-move dedupe only.
            kept = cross_asset_filter(all_signals, min_win_rate=min_wr,
                                      apply_dedupe=True, min_per_hour=0,
                                      floor_win_rate=floor_wr)
            # Fix 30: Backtest Lab filter win% check on top (after the
            # round-robin). 1-day live data has win_rate 1.0, so
            # this is mostly a no-op here — it keeps behaviour
            # consistent with the db branch.
            kept, _removed = _filter_win_rate(kept, min_wr)
            _set_progress(progress, 90, "Ranking done")
            if not kept:
                return (f"{pe('cross')} No signals found after the filter.\n"
                        "Try another window, or wait for the next collection run.")
            lines = [f"<code>{ln}</code>" for ln in
                     format_signals_list(kept, show_direction=not is_bw)]
            _set_progress(progress, 100, "Sending…")
            return _join_futures_text(
                _futures_template_head(mode, date_dot, pct, bw_market), lines,
                _rules_footer(mode))
    candles, source = await get_candles_for(asset, eff_date)
    if candles is None:
        return (f"{pe('cross')} No data found: {html.escape(str(source))}\n"
                "Check the Quotex login in live mode, or put yesterday's JSON file "
                "for this asset in the data/ folder with collect_yesterday.py.\n"
                "If it says 'login failed', check the email/password in .env.")
    # Filter candles to the requested date + window for the engine input.
    day_candles = [c for c in candles
                   if c.get("datetime", "").startswith(eff_date)]
    signals = _gen_one(asset, day_candles)
    # Fix 30: Backtest Lab filter win% check on top (1-day live data has
    # win_rate 1.0, so mostly a no-op — consistent with db mode).
    signals, _removed = _filter_win_rate(signals, min_wr)
    _set_progress(progress, 90, "Ranking done")
    lines = [f"<code>{ln}</code>" for ln in
             format_signals_list(signals, show_direction=not is_bw)]
    # If still 0, show diagnostics so the user can see WHY (not just "0").
    if not lines:
        diag_text = ""
        if not is_bw:
            try:
                d = diagnose_window([day_candles], asset, start, end)
                diag_text = (f"\n\n{pe('search')} Diagnostics:\n"
                             f"Candles: {d['total']} | Raw: {d['raw']} | {pe('minus')}: {d['doji']}\n"
                             f"Median body: {d['median_body']:.5f} | Median range: {d['median_range']:.5f}\n"
                             f"Median body/range: {d['median_ratio']:.2f} | Price: {d['median_price']:.4f}\n"
                             f"Too few strong candles in this window, so the filter removed them all. "
                             f"Try another window (e.g. 00:00-01:59), or send "
                             f"data/candles_{asset}_{eff_date}.json so I can check it.")
            except Exception:
                pass
        return f"{pe('cross')} No signals found after the filter." + diag_text
    _set_progress(progress, 100, "Sending…")
    return _join_futures_text(
        _futures_template_head(mode, date_dot, pct, bw_market), lines,
        _rules_footer(mode))


def fs_progress_bar(pct):
    """Fix 65 — the FUTURES SIGNAL loading bar: 10 blocks + %.

    Deliberately UNLIKE the Backtest Lab bar
    (filters.progress_bar: one line, "Filtering... " + █/░
    blocks): this one uses ▰/▱ blocks on their own line under
    a FUTURES SIGNAL header, with the stage on a separate line
    — so the two bars can never be confused."""
    filled = max(0, min(10, int(pct / 10)))
    return "▰" * filled + "▱" * (10 - filled) + f" {pct:.0f}%"


_FS_STAGE_MILESTONES = (10, 40, 70, 90, 100)
_FS_LIVE_PCT_RATE = 1.0  # % per second the shown number creeps


def fs_display_pct(stage_pct, elapsed_in_stage):
    """Fix 67 — the LIVE % for the FS progress bar.

    Root cause (Fix 65): the bar echoed the raw stage pct,
    and there are only 5 stages — 10/40/70/90/100. In db mode
    the wall-clock cost is ONE SQL query
    (get_minute_stats_split, 10-30 s) sitting between the 10%
    and the 40% stage, so the number sat at 10% for the whole
    generation; the 40/70/90/100 stages then fired within ~1 s
    of each other, faster than Telegram's ~1 edit/sec, so those
    edits were flood-swallowed (the except: pass hid it) and
    the user only ever saw 10%. This creeps the SHOWN % toward
    the next milestone at 1%/s while a stage is in progress, so
    the number rises live (10 -> 11 -> 12 ...) and never sits
    still; it stops one point below the next milestone and jumps
    to the real stage value when the stage completes, so it
    never over-promises and never goes backwards."""
    nxt = next((m for m in _FS_STAGE_MILESTONES if m > stage_pct),
               100)
    cap = nxt - 1 if nxt > stage_pct else stage_pct
    shown = stage_pct + int(elapsed_in_stage * _FS_LIVE_PCT_RATE)
    return min(cap, shown)


def fs_progress_text(pct, stage, label, days, start, end):
    """Fix 65 — the full FS progress message (one message,
    edited in place as stages complete): header + bar +
    stage line. `stage` is plain text ("Reading database…",
    "Candles loaded", "Validation done", "Ranking done",
    "Sending…")."""
    return (f"{pe('diamond')} FUTURES SIGNAL\n"
            f"{fs_progress_bar(pct)}\n"
            f"{stage} {pe('chart')} {label} | {days} day(s) | "
            f"{start}-{end}")


def _set_progress(progress, pct, stage):
    """Fix 65 — record one FS stage in the shared progress
    dict (the worker thread writes it, the event loop reads
    it — plain dict assignment, safe across the GIL). None
    means no UI is listening (tests, refresh flows)."""
    if progress is not None:
        progress["pct"] = pct
        progress["stage"] = stage


async def _compute_futures_with_progress(context, start, end,
                                         edit_text, label, days):
    """Fix 65 — run _compute_futures_text while editing the SAME
    message with the FS progress bar as stages complete (query
    done 40%, validation done 70%, ranking done 90%, sending
    100%). The compute runs in a worker thread (db mode) and
    reports its stage into a shared `progress` dict; this loop
    polls it on the event loop and edits the message — all
    Telegram I/O stays on the loop, never in the thread.
    `edit_text` is the message-edit callable
    (query.edit_message_text / working.edit_text). Returns the
    result text. Progress edits are cosmetic; a failed edit
    never blocks the result. The old "Fetching candles..."
    line is gone — the owner (2026-12-02) said it looks
    pointless; the bar shows real stages instead.

    Fix 67 — the % is LIVE now, not stage-bound: the shown
    number creeps toward the next milestone at 1%/s while a
    stage runs (fs_display_pct), so it rises through the long
    SQL query instead of sitting at 10%; and edits are
    throttled to at most one per second (Telegram's practical
    edit limit), so the end-burst stages are no longer
    flood-swallowed."""
    progress = {"pct": 0, "stage": "Starting…"}
    task = asyncio.ensure_future(
        _compute_futures_text(context, start, end, progress=progress))
    loop = asyncio.get_running_loop()
    last_shown = -1
    last_edit_at = 0.0
    stage_pct = 0
    stage_since = loop.time()
    while not task.done():
        await asyncio.sleep(0.25)
        real = progress["pct"]
        now = loop.time()
        if real != stage_pct:
            # A real stage completed — show its value at once.
            # Stages only rise, and the creep caps one point
            # below the next milestone, so the shown % never
            # goes backwards here.
            stage_pct = real
            stage_since = now
        shown = fs_display_pct(stage_pct, now - stage_since)
        # Fix 67: edit at most once a second, and only when the
        # shown % actually moved — the Fix 65 loop edited on
        # every stage change, so the 40/70/90/100 burst (all
        # within ~1 s) hit Telegram's ~1 edit/sec limit and was
        # silently swallowed.
        if shown != last_shown and now - last_edit_at >= 1.0:
            last_shown = shown
            last_edit_at = now
            try:
                await edit_text(
                    fs_progress_text(shown, progress["stage"], label,
                                     days, start, end),
                    parse_mode="HTML")
            except Exception:
                pass
    text = await task
    if last_shown != 100:
        try:
            await edit_text(
                fs_progress_text(100, "Sending…", label, days,
                                 start, end),
                parse_mode="HTML")
        except Exception:
            pass
    return text


async def _run_futures(query, context, start, end, animate=True):
    """Callback flow: animated progress, then the final result.
    The result follows the owner's template exactly (no Generated
    line — removed 2026-11-27); a Refresh button re-runs exactly
    this selection."""
    asset = context.user_data.get("fs_asset", "USDMXN_otc")
    days = context.user_data.get("fs_days", 1)
    mode = context.user_data.get("fs_mode", "OTC FS")
    pct = context.user_data.get("fs_pct", 70)
    label = _fs_asset_label(asset)
    if animate:
        # Fix 65: the FS progress bar (unique ▰/▱ style, with %)
        # edits the same message as stages complete — the old
        # fake "Reading / Fetching / Generating" edits are gone.
        text = await _compute_futures_with_progress(
            context, start, end, query.edit_message_text, label, days)
    else:
        text = await _compute_futures_text(context, start, end)
    # Fix 22 (the owner, 2026-11-29): the full list is always
    # shown — split it across as many messages as it takes, never
    # cut with "+N more".
    parts = split_message(text)
    chat_id = (getattr(query.message, "chat_id", None)
               if query.message else None)
    kb_mid = await _send_futures_chunks(query.edit_message_text, chat_id,
                                        context, parts, _refresh_keyboard())
    # Fix 36: the keyboard now sits on the LAST chunk, so the
    # refresh spec is keyed by that message's id when there is
    # one; None means the single-chunk case (keyboard on the
    # edited first message, i.e. query's message id).
    _store_result_spec(context, kb_mid if kb_mid is not None else query,
                       ("fs", asset, days, mode, pct, start, end))


async def _run_market(query, assets=None, context=None):
    """Market Live detail for each picked market (the owner,
    2026-11-28): live price + change, the last 5 candles,
    support/resistance from the last 60 candles, the 1M payout %,
    and a signal hint from the AI analysis. DB only — the live
    stream keeps the last candle at most ~1 minute old, the batch
    collector fills any gap. `assets` comes from the picker (str,
    list or None); None keeps the old default-asset behaviour."""
    assets = _resolve_analysis_assets(assets)
    if not assets:
        await query.edit_message_text(
            f"{pe('diamond')} Market Live {pe('chart')}\n"
            "No candles in the database yet — the separate backfill "
            "collector has not filled them yet.",
            reply_markup=back_keyboard(), parse_mode="HTML")
        return
    try:
        payouts = {a: p for a, p, _o, _u in _db().get_payouts()}
    except Exception:
        payouts = {}
    sections = []
    for asset in assets:
        # Fix 73: the last 60 candles are ALL this screen ever
        # uses (last candle, last 5, 60-candle support/resistance,
        # EMA/RSI closes) — the old code loaded the FULL day (up
        # to 1440 rows) per asset, synchronously on the event loop,
        # for every picked market. Same numbers, ~24x fewer rows.
        candles = _db_recent_candles(asset, 60)
        if not candles:
            sections.append(f"{display_asset(asset)}: No candles today yet. "
                            "Try again after the next collection.")
            continue
        norm = [normalize_candle(c) for c in candles]
        last = norm[-1]
        direction = "CALL" if last["close"] > last["open"] else "PUT"
        # Live price + change vs the previous candle.
        if len(norm) >= 2 and norm[-2]["close"]:
            chg = (last["close"] - norm[-2]["close"]) / norm[-2]["close"] * 100
            chg_text = f" {'▲' if chg >= 0 else '▼'} {abs(chg):.2f}%"
        else:
            chg_text = ""
        # Last 5 candles, compact.
        last5 = norm[-5:]
        c5 = " | ".join(
            f"{c['hhmm']} {'C' if c['close'] > c['open'] else ('P' if c['close'] < c['open'] else 'D')}"
            for c in last5)
        # Support / resistance from the last 60 candles.
        window = norm[-60:]
        res = max(c["high"] for c in window)
        sup = min(c["low"] for c in window)
        near = ""
        if last["close"] and res and (res - last["close"]) / res <= 0.001:
            near = " (near resistance)"
        elif last["close"] and sup and (last["close"] - sup) / sup <= 0.001:
            near = " (near support)"
        payout = payouts.get(asset)
        payout_line = (f"{pe('money')} Payout (1M): {payout:.0f}%"
                       if payout is not None else "")
        # Signal hint from the AI analysis (same four checks).
        try:
            hint_dir, _checks, _n = ai_next_signal(_db(), asset)
        except Exception:
            hint_dir = None
        hint = (f"Signal hint: {hint_dir} for the next minute"
                if hint_dir else "Signal hint: no strong signal right now")
        lines = [
            f"{display_asset(asset)}",
            f"Live price: {last['close']}{chg_text} | {direction} ({_candle_age_text(last)})",
            f"Last 5: {c5}",
            f"Resistance: {res} | Support: {sup}{near}",
        ]
        if payout_line:
            lines.append(payout_line)
        lines.append(hint)
        closes = [c["close"] for c in norm]
        if len(closes) >= 21:
            trend = trend_direction(closes)
            trend_emoji = pe("up") if trend == "UP" else pe("down")
            lines.append(f"{trend_emoji} Trend (EMA9/21): {trend} | "
                         f"{pe('chart')} RSI(14): {rsi(closes):.1f}")
        sections.append("\n".join(lines))
    title = (f" — {display_asset(assets[0])}" if len(assets) == 1
             else f" — {len(assets)} markets")
    text = (f"{pe('diamond')} Market Live{title} {pe('chart')}\n"
            f"{DIVIDER}\n"
            + "\n\n".join(sections)
            + "\n\nData updates every minute via the live stream.\n"
            + _generated_line())
    await query.edit_message_text(text, reply_markup=_refresh_keyboard(), parse_mode="HTML")
    if context is not None:
        _store_result_spec(context, query, ("an", "market", assets))


async def _run_payouts(query, context=None, user_id=None):
    """Payouts from the DB snapshot the collector stores each run.

    Each button shows the asset's LIVE PRICE + its 1M payout %
    (the owner, 2026-11-29), best payout first, top 15. Tapping one
    opens that market's Market Live detail — a high payout is worth
    a look before trading it. The board auto-refreshes every 10
    seconds while the user is on it (like the Admin Dashboard) and
    stops the moment they navigate away.
    """
    text, markup, has_rows = _payouts_board()
    await query.edit_message_text(text, reply_markup=markup, parse_mode="HTML")
    if context is not None:
        _store_result_spec(context, query, ("payouts",))
    if (has_rows and user_id is not None and context is not None
            and query.message is not None):
        chat_id = getattr(query.message, "chat_id", None)
        if chat_id is not None:
            _cancel_payouts_loop(user_id)
            task = asyncio.create_task(_payouts_loop(
                context.bot, chat_id, query.message.message_id,
                user_id))
            _PAYOUTS_LOOP[user_id] = {"task": task}


def _load_live_ticks():
    """The live_ticks state dict (asset -> last tick), parsed ONCE
    per board render (Fix 73). The old code re-read + JSON-parsed
    the whole ticks blob for EVERY asset on the board (~90 parses
    per render, plus the same again on each 10-second refresh).
    Returns {} when there is nothing stored. Never raises."""
    try:
        raw = _db().get_state("live_ticks")
        if raw:
            ticks = json.loads(raw)
            if isinstance(ticks, dict):
                return ticks
    except Exception:
        pass
    return {}


def _live_price(asset, today_only=False, ticks=None):
    """Live price for one asset: the forming candle's close from
    live_ticks when the stream published one, else the last stored
    candle's close. Returns the price or None. Never raises.
    today_only (the OTC Board, the owner, 2026-11-29): the fallback
    is today's last stored candle only — an asset with no candles
    today shows a dash, never a stale price from an older day.
    `ticks` (Fix 73): the already-parsed live_ticks dict from
    _load_live_ticks() — the boards pass it so the blob is parsed
    once per render instead of once per asset; None loads it here
    (standalone callers)."""
    if ticks is None:
        ticks = _load_live_ticks()
    tick = ticks.get(asset) if isinstance(ticks, dict) else None
    if tick and tick.get("close") is not None:
        try:
            return float(tick["close"])
        except Exception:
            pass
    if today_only:
        # Fix 47 (load test, 2026-11-30): the old code loaded the
        # asset's FULL day (1440 rows) via get_candles() just for
        # the last candle's close — and the OTC Board calls this
        # for all 92 assets per render (1380 calls / 14 s in a
        # 15-user run). get_recent_candles(1) fetches one row.
        try:
            candles = _db().get_recent_candles(
                asset, 1, _today_date_str())
            if candles:
                last = normalize_candle(candles[-1])
                if last.get("close") is not None:
                    return float(last["close"])
        except Exception:
            pass
        return None
    try:
        last = _db().last_candle(asset)
        if last and last.get("close") is not None:
            return float(last["close"])
    except Exception:
        pass
    return None


def _payouts_board():
    """(text, markup, has_rows) for the Live Payouts board: top 15
    payouts, each button showing the asset's LIVE PRICE + payout %
    (the owner, 2026-11-29). The text carries an Updated clock so
    the 10-second auto-refresh never hits 'Message is not
    modified'."""
    try:
        rows = _db().get_payouts()
    except Exception:
        rows = []
    if not rows:
        text = (f"{pe('money')} Live Payouts {pe('dollar')}\n"
                "No payout snapshot yet — the collector stores one on every run. "
                "Try again after the next collection.")
        return text, back_keyboard(), False
    shown = rows[:15]
    # Fix 73: parse the live_ticks blob ONCE for this render and
    # hand it to _live_price per asset (see _load_live_ticks).
    ticks = _load_live_ticks()
    now = datetime.now(candles_db.DHAKA).strftime("%H:%M:%S")
    text = (f"{pe('money')} Live Payouts (1M) {pe('dollar')}\n{DIVIDER}\n"
            "Tap a market to see its live detail.\n\n"
            f"Updated: {now} (Dhaka, auto-refreshes every 10 seconds)")
    kb = []
    for i in range(0, len(shown), 2):
        row = []
        for a, p, _o, _u in shown[i:i + 2]:
            price = _live_price(a, ticks=ticks)
            price_txt = _fmt_price(price) if price is not None else "—"
            pct_txt = f"{p:.0f}%" if p is not None else "—"
            label = f"{display_asset(a)} {price_txt} {pct_txt}"
            row.append(_btn(label, f"payout_{a}", icon="money"))
        kb.append(row)
    kb.append([_btn("Refresh", "refresh", icon="refresh")])
    kb.append([_btn("Back to Menu", "menu_main", icon="back")])
    return text, InlineKeyboardMarkup(kb), True


async def _payouts_loop(bot, chat_id, message_id, user_id):
    """Re-render the Live Payouts board every 10s in place (the
    owner, 2026-11-29). Stops on any edit error, when the snapshot
    disappears, or when the user navigates away (the entry is
    cancelled, so the task ends)."""
    try:
        for _ in range(_PAYOUTS_MAX_RUNS):
            await asyncio.sleep(_PAYOUTS_INTERVAL_SECONDS)
            entry = _PAYOUTS_LOOP.get(user_id)
            if not entry or entry.get("task") is not asyncio.current_task():
                return
            try:
                text, markup, has_rows = _payouts_board()
            except Exception:
                return
            if not has_rows:
                return
            try:
                await bot.edit_message_text(
                    chat_id=chat_id, message_id=message_id,
                    text=text, reply_markup=markup, parse_mode="HTML")
            except Exception as exc:
                logger.info("payouts refresh stopped: %s", exc)
                return
    except asyncio.CancelledError:
        pass
    finally:
        entry = _PAYOUTS_LOOP.get(user_id)
        if entry and entry.get("task") is asyncio.current_task():
            _PAYOUTS_LOOP.pop(user_id, None)


def _otc_board(assets=None):
    """(text, markup, has_rows) for the OTC Board: every OTC asset
    as a button showing its LIVE PRICE + 1M payout % (the owner,
    2026-11-29 — same design as the Live Payouts board). `assets`
    is None in db mode (the OTC assets come from the candle
    database) or the open-asset list in live mode. An asset with no
    candles today or no payout shows a dash for the missing value,
    never a crash. The text carries an Updated clock so the
    10-second auto-refresh never hits 'Message is not modified'."""
    if assets is None:
        try:
            assets = [a for a in _db().get_assets() if _is_otc(a)]
        except Exception:
            assets = []
    if not assets:
        return None, None, False
    try:
        payouts = {a: p for a, p, _o, _u in _db().get_payouts()}
    except Exception:
        payouts = {}
    # Fix 73: parse the live_ticks blob ONCE for this render and
    # hand it to _live_price per asset (see _load_live_ticks).
    ticks = _load_live_ticks()
    now = datetime.now(candles_db.DHAKA).strftime("%H:%M:%S")
    text = (f"{pe('chart')}{pe('diamond')} OTC Board — {len(assets)} assets {pe('green')}\n{DIVIDER}\n"
            "Tap a market to see its live detail.\n\n"
            f"Updated: {now} (Dhaka, auto-refreshes every 10 seconds)")
    kb = []
    for i in range(0, len(assets), 2):
        row = []
        for a in assets[i:i + 2]:
            price = _live_price(a, today_only=True, ticks=ticks)
            price_txt = _fmt_price(price) if price is not None else "—"
            p = payouts.get(a)
            pct_txt = f"{p:.0f}%" if p is not None else "—"
            label = f"{display_asset(a)} {price_txt} {pct_txt}"
            row.append(_btn(label, f"otc_{a}", icon="money"))
        kb.append(row)
    kb.append([_btn("Refresh", "refresh", icon="refresh")])
    kb.append([_btn("Back to Menu", "menu_main", icon="back")])
    return text, InlineKeyboardMarkup(kb), True


async def _otc_loop(bot, chat_id, message_id, user_id):
    """Re-render the OTC Board every 10s in place (the owner,
    2026-11-29). Stops on any edit error, when the assets
    disappear, or when the user navigates away (the entry is
    cancelled, so the task ends)."""
    try:
        for _ in range(_OTC_MAX_RUNS):
            await asyncio.sleep(_OTC_INTERVAL_SECONDS)
            entry = _OTC_LOOP.get(user_id)
            if not entry or entry.get("task") is not asyncio.current_task():
                return
            try:
                text, markup, has_rows = _otc_board(entry.get("assets"))
            except Exception:
                return
            if not has_rows:
                return
            try:
                await bot.edit_message_text(
                    chat_id=chat_id, message_id=message_id,
                    text=text, reply_markup=markup, parse_mode="HTML")
            except Exception as exc:
                logger.info("otc board refresh stopped: %s", exc)
                return
    except asyncio.CancelledError:
        pass
    finally:
        entry = _OTC_LOOP.get(user_id)
        if entry and entry.get("task") is asyncio.current_task():
            _OTC_LOOP.pop(user_id, None)


# ---------------------------------------------------------------------------
# Fix 81 — Bot Status aggregation OFF the event loop + 60 s cache
# (the owner, 2026-12-04 06:47: /start took ~1 min — Bot Status
# Refresh ran COUNT(*) + GROUP BY + DISTINCT over ~4M candles
# SYNCHRONOUSLY on the event loop, blocking every handler).
# The aggregation runs in asyncio.to_thread on its OWN CandleDB
# connection (Fix 27 pattern — never the shared singleton from a
# thread) and the result is cached 60 s, so a second Refresh
# within the TTL re-renders from memory and never re-scans the
# table. Stale-while-fresh is fine for a status display.
# ---------------------------------------------------------------------------
_STATUS_CACHE = {"at": 0.0, "summary": None, "refreshing": False}
_STATUS_CACHE_TTL = 60.0


def _fetch_status_summary(database_url, sqlite_path):
    """Sync Bot Status aggregation on its OWN CandleDB connection.
    Runs inside asyncio.to_thread. Returns the
    get_status_summary dict plus the flow-state and learning
    lines the view shows."""
    db = candles_db.CandleDB(database_url=database_url,
                             sqlite_path=sqlite_path)
    try:
        s = collector.get_status_summary(db)
        stopped, resumed = live_stream._load_flow_state(db)
        ready, enabled, last_run, slots = learning.learning_status(db)
        s["flow_stopped"] = stopped
        s["flow_resumed"] = resumed
        s["learn_ready"] = ready
        s["learn_enabled"] = enabled
        s["learn_last_run"] = last_run
        s["learn_slots"] = slots
        return s
    finally:
        db.close()


async def _refresh_status_cache():
    """Background refill of the Bot Status cache. Never raises —
    a failed refresh leaves the stale summary in place."""
    if _STATUS_CACHE["refreshing"]:
        return
    _STATUS_CACHE["refreshing"] = True
    try:
        base = _db()
        summary = await asyncio.to_thread(
            _fetch_status_summary, base.database_url, base.sqlite_path)
        _STATUS_CACHE["summary"] = summary
        _STATUS_CACHE["at"] = time.monotonic()
    except Exception as exc:
        logger.info("bot status cache refresh failed: %s", exc)
    finally:
        _STATUS_CACHE["refreshing"] = False


async def _get_status_summary_cached():
    """Bot Status payload: a fresh cache returns at once; a stale
    cache ALSO returns at once and refills in the background;
    only an empty cache (the first view after startup) waits for
    one off-loop fetch. Same pattern as _get_cached_assets."""
    cached = _STATUS_CACHE["summary"]
    fresh = (cached is not None
             and time.monotonic() - _STATUS_CACHE["at"]
             < _STATUS_CACHE_TTL)
    if cached is None:
        base = _db()
        cached = await asyncio.to_thread(
            _fetch_status_summary, base.database_url, base.sqlite_path)
        _STATUS_CACHE["summary"] = cached
        _STATUS_CACHE["at"] = time.monotonic()
    elif not fresh:
        asyncio.create_task(_refresh_status_cache())
    return cached


def _reset_status_cache(summary=None, age=0.0):
    """Tests only: pre-warm (or clear) the Bot Status cache."""
    _STATUS_CACHE["summary"] = summary
    _STATUS_CACHE["at"] = time.monotonic() - age
    _STATUS_CACHE["refreshing"] = False


async def _run_bot_status(query, context=None):
    """Bot Status view: mode, database, days, per-asset candles,
    last/next collection, Quotex session, live stream, today's
    coverage. DB only — no Quotex login here. The result carries a
    Refresh button that re-reads the database on demand.
    Fix 81: the aggregation runs off-loop and is cached 60 s —
    this function does NO DB work on the event loop."""
    s = await _get_status_summary_cached()
    if config.DATA_MODE == "db":
        mode_text = "Render / Database"
    elif config.DATA_MODE == "live":
        mode_text = "Live (Quotex)"
    else:
        mode_text = "Sample (local)"
    db_text = (f"{'PostgreSQL' if s['backend'] == 'postgres' else 'SQLite'} — "
               f"{s['total_candles']} candles")
    dates_text = ", ".join(s["dates"]) if s["dates"] else "none yet (backfill collector has not run yet)"
    per_asset = "\n".join(
        f"{display_asset(a)}: {n}" for a, n in sorted(s["by_asset"].items())) or "—"
    stream_status = s.get("live_stream_status")
    stream_last = s.get("live_stream_last_seen")
    if stream_status == "connected":
        stream_line = f"connected — last candle {stream_last or '—'} (Dhaka)"
    elif stream_status:
        stream_line = f"{stream_status} — last candle {stream_last or '—'} (Dhaka)"
    else:
        stream_line = "not running (stream off or not started yet)"
    # Disconnect detector (the owner, 2026-11-28): which asset's
    # candles just stopped flowing and which just resumed — the
    # stream stores these transitions in the DB state. Fix 81:
    # read from the cached payload (fetched off-loop), never from
    # the loop thread.
    stopped = s.get("flow_stopped") or {}
    resumed = s.get("flow_resumed") or []
    stopped_line = (", ".join(f"{display_asset(a)} ({t})"
                              for a, t in sorted(stopped.items()))
                    or "none")
    resumed_line = (", ".join(f"{display_asset(a)} ({t})"
                              for a, t in resumed)
                    or "none")
    # Fix 71: last learning run + how many slots learned (or
    # "not run yet" before the first nightly run). Fix 81: read
    # from the cached payload (fetched off-loop).
    _last_run = s.get("learn_last_run")
    _slots = s.get("learn_slots") or 0
    _enabled = s.get("learn_enabled", True)
    if _last_run:
        learn_line = (f"last run {_last_run}, {_slots} slots learned"
                      + ("" if _enabled else " (OFF — admin toggle)"))
    else:
        learn_line = "not run yet"
    text = (f"{pe('green')}{pe('diamond')} BLUE FISH PRIME • BOT STATUS {pe('sparkle')}\n{DIVIDER}\n"
            f"Mode: {mode_text}\n"
            f"Database: {db_text}\n"
            f"Days in DB: {dates_text}\n"
            f"Candles per asset:\n{per_asset}\n"
            f"Learning: {learn_line}\n"
            f"Last collection: {s['last_collection'] or '—'}\n"
            f"Next collection: {s['next_collection'] or '—'}\n"
            f"Quotex session: {html.escape(str(s['quotex_session']))}\n"
            f"Live stream: {stream_line}\n"
            f"Stopped: {stopped_line}\n"
            f"Resumed: {resumed_line}\n"
            f"Last Quotex login: {s['quotex_last_login'] or '—'}\n"
            f"Today ({s['today_date']}) 00:00-now: {s['today_count']} candles\n"
            f"Time now (Dhaka): {s['now_dhaka']}")
    await query.edit_message_text(text, reply_markup=_refresh_keyboard(),
                                  parse_mode="HTML")
    if context is not None:
        _store_result_spec(context, query, ("botstatus",))


async def _run_otc_board(query, context, user_id=None):
    """OTC Board: every OTC asset as a button with live price +
    payout % (the owner, 2026-11-29 — same design as the Live
    Payouts board). DB mode: assets come from the candle database,
    no Quotex login. Live mode: the open assets from Quotex. The
    board auto-refreshes every 10 seconds while the user is on it
    and stops the moment they navigate away."""
    assets = None
    if config.DATA_MODE == "db":
        # Fix 73: the board's asset list comes from the shared
        # cache (Fix 71) — the old code ran _db().get_assets() on
        # the event loop here AND again on every 10-second
        # auto-refresh (the loop entry stored None). The same
        # list is stored in the loop entry so refreshes reuse it.
        cached = await _get_cached_assets()
        assets = [a for a in cached if _is_otc(a)]
        text, markup, has_rows = _otc_board(assets)
        if not has_rows:
            await query.edit_message_text(
                f"{pe('chart')}{pe('diamond')} OTC Board {pe('green')}\n{DIVIDER}\n"
                "No OTC assets in the database yet — the separate "
                "backfill collector has not filled them yet.",
                reply_markup=back_keyboard(), parse_mode="HTML")
            return
        await query.edit_message_text(text, reply_markup=markup, parse_mode="HTML")
        if context is not None:
            _store_result_spec(context, query, ("otc_board",))
        if (user_id is not None and context is not None
                and query.message is not None):
            chat_id = getattr(query.message, "chat_id", None)
            if chat_id is not None:
                _cancel_otc_loop(user_id)
                task = asyncio.create_task(_otc_loop(
                    context.bot, chat_id, query.message.message_id,
                    user_id))
                _OTC_LOOP[user_id] = {"task": task, "assets": assets}
        return
    if config.DATA_MODE == "live" and config.has_quotex_login():
        try:
            await query.edit_message_text(
                f"{pe('hourglass')} Loading OTC board... {pe('diamond')}", parse_mode="HTML")
            await asyncio.sleep(0.4)
            open_assets = await quotex_client.get_open_assets()
            if open_assets:
                assets = [a for a in open_assets if _is_otc(a)]
        except quotex_client.QuotexRateLimited as exc:
            await query.edit_message_text(f"{pe('warning')} {html.escape(str(exc))}",
                                          reply_markup=back_keyboard(), parse_mode="HTML")
            return
        except Exception:
            assets = None
    if assets:
        text, markup, has_rows = _otc_board(assets)
        await query.edit_message_text(text, reply_markup=markup, parse_mode="HTML")
        if context is not None:
            _store_result_spec(context, query, ("otc_board",))
        if (has_rows and user_id is not None and context is not None
                and query.message is not None):
            chat_id = getattr(query.message, "chat_id", None)
            if chat_id is not None:
                _cancel_otc_loop(user_id)
                task = asyncio.create_task(_otc_loop(
                    context.bot, chat_id, query.message.message_id,
                    user_id))
                _OTC_LOOP[user_id] = {"task": task, "assets": assets}
    else:
        text = (f"{pe('chart')}{pe('diamond')} OTC Board\n"
                "OTC assets: USDMXN-OTC, EURUSD-OTC, GBPUSD-OTC, "
                "USDPKR-OTC, AUDCAD-OTC, EURJPY-OTC\n"
                "Live mode shows every open asset from Quotex.")
        await query.edit_message_text(text, reply_markup=back_keyboard(), parse_mode="HTML")


def _normalize_assets_arg(assets):
    """A single asset str, a list of assets, or None -> list (or None)."""
    if assets is None:
        return None
    if isinstance(assets, str):
        return [assets]
    return list(assets)


def _resolve_analysis_assets(assets):
    """Picker selection (str/list/None) -> list of assets. None keeps
    the old default-asset behaviour (BTCUSD first)."""
    assets = _normalize_assets_arg(assets)
    if not assets:
        default = _default_analysis_asset()
        return [default] if default else []
    return assets


def _ai_next_signal(asset, min_agree=4):
    """Thin wrapper: the AI analysis lives in the engine
    (ai_next_signal) so the Live Auto Signal loop can use it too.
    min_agree is 4 by default (all four checks — Live Auto Signal
    keeps this); the AI Signal button passes 3 (the owner,
    2026-11-29)."""
    return ai_next_signal(_db(), asset, min_agree=min_agree)


def _ai_signal_text(asset, direction, checks, hhmm):
    """The AI Signal result text (the owner, 2026-11-29): clean
    labels — "Trend" (no EMA9/21), "RSI" (no (14)), "Last 5 day"
    (no "5-day same-time"). The four check lines still show which
    checks agree (premium check/cross)."""
    check_mark = pe("check")
    cross_mark = pe("cross")

    def _line(label, voted):
        mark = check_mark if voted else cross_mark
        return f"{mark} {label}: {voted or '—'}"

    return "\n".join([
        f"{pe('star')}{pe('diamond')} BLUE FISH PRIME • AI SIGNAL — "
        f"{display_asset(asset)} {pe('sparkle')}\n{DIVIDER}",
        f"Next: {hhmm} M1 " + (f"{direction}" if direction
                               else "No signal — conditions do not agree"),
        _line("Trend", checks["trend"]),
        _line("RSI zone", checks["rsi"]),
        _line("Last 3 candles", checks["last3"]),
        _line("Last 5 day", checks["history"]),
    ])


def _ai_signal_chart(asset):
    """(png, last_hhmm) — a chart PNG of the asset's recent candles
    (last 30, like Auto Live), or (None, last_hhmm) when there is
    nothing to draw. Never raises."""
    try:
        recent = _db_recent_candles(asset, 30)
    except Exception:
        return None, ""
    if not recent:
        return None, ""
    last_hhmm = recent[-1].get("hhmm", "")
    try:
        png = draw_candles_png(
            recent, title=f"{display_asset(asset)} — AI Signal")
    except Exception:
        return None, last_hhmm
    return png, last_hhmm


def _ai_signal_chart_caption(asset, hhmm, direction):
    """Caption for the AI Signal chart photo."""
    if direction:
        return f"{pe('chart')} {display_asset(asset)} — {hhmm} M1 {direction}"
    return f"{pe('chart')} {display_asset(asset)} — AI Signal chart"


async def _ai_signal_loop(bot, chat_id, message_id, user_id, asset,
                          last_text, last_chart_hhmm):
    """Re-run the AI analysis every 15s and update the result in
    place (the owner, 2026-11-29). The text is edited only when it
    changed; a fresh chart photo is sent only when a new candle
    closed since the last chart — so the scan keeps running without
    spamming photos or hitting 'Message is not modified'. Stops on
    any edit error or when the user navigates away (the entry is
    cancelled, so the task ends)."""
    try:
        for _ in range(_AI_SIGNAL_MAX_RUNS):
            await asyncio.sleep(_AI_SIGNAL_INTERVAL_SECONDS)
            entry = _AI_SIGNAL_LOOP.get(user_id)
            if not entry or entry.get("task") is not asyncio.current_task():
                return
            try:
                direction, checks, n = _ai_next_signal(asset, min_agree=3)
            except Exception:
                return
            if n < 21:
                continue  # not enough candles yet — keep waiting
            now = collector.dhaka_now()
            hhmm = (now.replace(second=0, microsecond=0)
                    + timedelta(minutes=1)).strftime("%H:%M")
            text = _ai_signal_text(asset, direction, checks, hhmm)
            if text != last_text:
                try:
                    await bot.edit_message_text(
                        chat_id=chat_id, message_id=message_id,
                        text=text, reply_markup=_refresh_keyboard(),
                        parse_mode="HTML")
                    last_text = text
                except Exception as exc:
                    logger.info("ai signal refresh stopped: %s", exc)
                    return
            png, chart_hhmm = _ai_signal_chart(asset)
            if png is not None and chart_hhmm != last_chart_hhmm:
                try:
                    await bot.send_photo(
                        chat_id=chat_id, photo=png,
                        caption=_ai_signal_chart_caption(asset, hhmm, direction),
                        parse_mode="HTML")
                    last_chart_hhmm = chart_hhmm
                except Exception:
                    pass
    except asyncio.CancelledError:
        pass
    finally:
        entry = _AI_SIGNAL_LOOP.get(user_id)
        if entry and entry.get("task") is asyncio.current_task():
            _AI_SIGNAL_LOOP.pop(user_id, None)


async def _run_ai_signal(query, context, assets=None, animate=True,
                         user_id=None):
    """AI Signal from the DB — the NEXT minute's direction for ONE
    asset, when ANY 3 of the 4 checks agree on the same direction
    (the owner, 2026-11-29: EMA trend, RSI zone, last 3 candles,
    5-day same-time history — 3-of-4, not all four). Live Auto
    Signal keeps the all-four rule. No Quotex login, no Open/Close
    data, no disclaimer, no Generated line. Sends a chart screenshot
    (like Auto Live) and auto-refreshes the result every 15 seconds
    while the user is on this screen (user_id starts the loop; None
    means a one-shot result with no loop). `assets` is a one-element
    list (typed asset) or None (the old default-asset behaviour)."""
    if animate:
        try:
            await query.edit_message_text(
                f"{pe('hourglass')} Analysing candles... {pe('star')}", parse_mode="HTML")
            await asyncio.sleep(0.5)
            await query.edit_message_text(
                f"{pe('lightning')} AI Signal — checking trend &amp; RSI... {pe('chart')}",
                parse_mode="HTML")
            await asyncio.sleep(0.5)
        except Exception:
            pass
    assets = _resolve_analysis_assets(assets)
    if not assets:
        await query.edit_message_text(
            f"{pe('cross')} No candles in the database yet.\n"
            "The separate backfill collector collects the last 30 days first. "
            "Please try again in a bit.",
            reply_markup=back_keyboard(), parse_mode="HTML")
        return
    asset = assets[0]
    direction, checks, n_candles = _ai_next_signal(asset, min_agree=3)
    now = collector.dhaka_now()
    next_min = (now.replace(second=0, microsecond=0)
                + timedelta(minutes=1))
    hhmm = next_min.strftime("%H:%M")
    if n_candles < 21:
        await query.edit_message_text(
            f"{pe('cross')} {display_asset(asset)}: Not enough candles yet "
            f"({n_candles} today). Try again after the next collection.",
            reply_markup=back_keyboard(), parse_mode="HTML")
        return
    text = _ai_signal_text(asset, direction, checks, hhmm)
    await query.edit_message_text(
        text, reply_markup=_refresh_keyboard(), parse_mode="HTML")
    _store_result_spec(context, query, ("an", "ai", [asset]))
    # Chart screenshot (like Auto Live) + the 15-second
    # auto-refresh loop.
    png, last_chart_hhmm = _ai_signal_chart(asset)
    if (png is not None and context is not None
            and getattr(context, "bot", None) is not None):
        chat_id = getattr(query.message, "chat_id", None) if query.message else None
        if chat_id is not None:
            try:
                await context.bot.send_photo(
                    chat_id=chat_id, photo=png,
                    caption=_ai_signal_chart_caption(asset, hhmm, direction),
                    parse_mode="HTML")
            except Exception:
                pass
            if user_id is not None and query.message is not None:
                _cancel_ai_signal_loop(user_id)
                task = asyncio.create_task(_ai_signal_loop(
                    context.bot, chat_id, query.message.message_id,
                    user_id, asset, text, last_chart_hhmm))
                _AI_SIGNAL_LOOP[user_id] = {"task": task}


async def _run_counter(query, assets=None, context=None):
    """Candle Scan from the DB: green/red count of each picked
    market's last 10 candles today, plus a chart screenshot of
    those 10 candles with a tick on every up candle and a cross on
    every down candle (the owner, 2026-11-29). `assets` comes from
    the picker (str, list or None); None keeps the old
    default-asset behaviour. On Refresh a fresh screenshot is sent
    only when a new candle closed since the last chart for that
    market."""
    assets = _resolve_analysis_assets(assets)
    if not assets:
        await query.edit_message_text(
            f"{pe('cross')} No candles in the database yet.\n"
            "The separate backfill collector collects the last 30 days first.",
            reply_markup=back_keyboard(), parse_mode="HTML")
        return
    sections = []
    charts = []  # (asset, recent, marks) to photograph
    for asset in assets:
        recent = _db_recent_candles(asset, 10)
        if not recent:
            sections.append(f"{display_asset(asset)}: No candles today yet.")
            continue
        green = sum(1 for c in recent if c["close"] > c["open"])
        red = sum(1 for c in recent if c["close"] < c["open"])
        sections.append(f"{display_asset(asset)} (last {len(recent)} today)\n"
                        f"{pe('green')} Green: {green} | {pe('red')} Red: {red}")
        marks = {i: ("win" if c["close"] > c["open"] else "loss")
                 for i, c in enumerate(recent)
                 if c["close"] != c["open"]}
        charts.append((asset, recent, marks))
    title = (f" — {display_asset(assets[0])}" if len(assets) == 1
             else f" — {len(assets)} markets")
    await query.edit_message_text(
        f"{pe('chart')}{pe('diamond')} CANDLE SCAN{title}\n{DIVIDER}\n"
        + "\n\n".join(sections)
        + f"\n\n{_generated_line()}",
        reply_markup=_refresh_keyboard(), parse_mode="HTML")
    if context is not None:
        _store_result_spec(context, query, ("an", "counter", assets))
    # Chart screenshots — one per market, only when a new candle
    # closed since the last chart for that market (so Refresh does
    # not re-send the same picture).
    if context is not None and getattr(context, "bot", None) is not None:
        chat_id = getattr(query.message, "chat_id", None) if query.message else None
        if chat_id is not None:
            last_chart = context.user_data.get("counter_chart") or {}
            new_last = dict(last_chart)
            for asset, recent, marks in charts:
                last_hhmm = recent[-1].get("hhmm", "")
                if last_chart.get(asset) == last_hhmm:
                    continue  # no new candle — keep the old chart
                try:
                    png = draw_candles_png(
                        recent, marks=marks,
                        title=f"{display_asset(asset)} — last {len(recent)} candles")
                except Exception:
                    continue
                try:
                    await context.bot.send_photo(
                        chat_id=chat_id, photo=png,
                        caption=f"{pe('chart')} {display_asset(asset)} — last {len(recent)} candles",
                        parse_mode="HTML")
                    new_last[asset] = last_hhmm
                except Exception:
                    pass
            context.user_data["counter_chart"] = new_last


async def _run_trend(query, assets=None, context=None):
    """Trend Scan from the DB: EMA9/21 of each picked market's
    last 60 candles today, plus a chart screenshot with the EMA 9/21
    overlay and an RSI(14) panel (the owner, 2026-11-29 — the
    VIEWER's chart stays clean by his choice, but the BOT's Trend
    Scan chart shows EMA and RSI here). `assets` comes from the
    picker (str, list or None); None keeps the old default-asset
    behaviour. On Refresh a fresh chart is sent only when a new
    candle closed since the last chart for that market."""
    assets = _resolve_analysis_assets(assets)
    if not assets:
        await query.edit_message_text(
            f"{pe('cross')} No candles in the database yet.\n"
            "The separate backfill collector collects the last 30 days first.",
            reply_markup=back_keyboard(), parse_mode="HTML")
        return
    sections = []
    charts = []  # (asset, recent) to photograph
    for asset in assets:
        recent = _db_recent_candles(asset, 60)
        if len(recent) < 21:
            sections.append(f"{display_asset(asset)}: Not enough candles yet "
                            f"({len(recent)} today).")
            continue
        closes = [c["close"] for c in recent]
        trend = trend_direction(closes)
        e9 = ema(closes, 9)[-1]
        e21 = ema(closes, 21)[-1]
        trend_emoji = pe("up") if trend == "UP" else pe("down")
        sections.append(f"{display_asset(asset)}\n"
                        f"{trend_emoji} Trend: {trend}\n"
                        f"EMA9: {e9:.5f} | EMA21: {e21:.5f}")
        charts.append((asset, recent))
    title = (f" — {display_asset(assets[0])}" if len(assets) == 1
             else f" — {len(assets)} markets")
    await query.edit_message_text(
        f"{pe('diamond')} TREND SCAN{title}\n{DIVIDER}\n"
        + "\n\n".join(sections)
        + f"\n\n{_generated_line()}",
        reply_markup=_refresh_keyboard(), parse_mode="HTML")
    if context is not None:
        _store_result_spec(context, query, ("an", "trend", assets))
    # Trend charts — one per market, only when a new candle closed
    # since the last chart for that market (so Refresh does not
    # re-send the same picture).
    if context is not None and getattr(context, "bot", None) is not None:
        chat_id = getattr(query.message, "chat_id", None) if query.message else None
        if chat_id is not None:
            last_chart = context.user_data.get("trend_chart") or {}
            new_last = dict(last_chart)
            for asset, recent in charts:
                last_hhmm = recent[-1].get("hhmm", "")
                if last_chart.get(asset) == last_hhmm:
                    continue  # no new candle — keep the old chart
                try:
                    png = draw_trend_png(
                        recent,
                        title=f"{display_asset(asset)} — trend (EMA9/21 + RSI)")
                except Exception:
                    continue
                try:
                    await context.bot.send_photo(
                        chat_id=chat_id, photo=png,
                        caption=f"{pe('chart')} {display_asset(asset)} — trend (EMA9/21 + RSI)",
                        parse_mode="HTML")
                    new_last[asset] = last_hhmm
                except Exception:
                    pass
            context.user_data["trend_chart"] = new_last


def _checker_list_prompt(date_str, mode="OTC"):
    """Prompt text for pasting the signal list (after mode + MTG +
    date). Blackout/whiteout lines carry no direction — the example
    shows that, and the hint says the checker reads the previous
    minute's candle for the direction."""
    mode_name = {"OTC": "OTC", "REAL": "Real Market",
                 "BLACKOUT": "Blackout", "WHITEOUT": "Whiteout"}.get(mode, "OTC")
    if mode in ("BLACKOUT", "WHITEOUT"):
        example = "USDARS-OTC,09:07 M1\nUSDARS-OTC,09:11 M1"
        hint = ("\nNo CALL/PUT needed — the checker reads the previous "
                "minute's candle for the direction.")
    else:
        example = "USDMXN-OTC,09:02 M1 CALL\nUSDMXN-OTC,09:11 M1 CALL"
        hint = ""
    return (f"{pe('search')}{pe('diamond')} Blue Fish Prime Check — {mode_name} — Date: {date_str}\n{DIVIDER}\n\n"
            "Paste your signal list, e.g.:\n" + example + hint)


def _checker_date_prompt():
    """Prompt text for typing the date to check."""
    return (f"{pe('search')}{pe('diamond')} Blue Fish Prime Check\n{DIVIDER}\n\n"
            "Which date do you want to check?\n"
            "Send it like 2026-11-25, or tap Today.")


async def _build_checker_lookup(lines, date_str):
    """Lookup {(asset, datetime): candle} for every asset in the
    pasted lines. DB first in db mode (today's candles included),
    then data/*.json cache. No Quotex login in db mode —
    get_candles_for() reads the DB there."""
    lookup = {}
    assets = set()
    for line in lines:
        parsed = parse_signal_line(line)
        if parsed:
            assets.add(parsed[0].replace("-", "_"))
    for asset in sorted(assets):
        try:
            candles, _src = await get_candles_for(asset, date_str)
        except Exception:
            candles = None
        if candles:
            lookup.update(build_lookup(candles, asset))
    return lookup


def _build_checker_lookup_sync(lines, date_str, database_url, sqlite_path):
    """Sync checker-lookup builder for the worker thread (Fix 73):
    opens its OWN CandleDB connection (Fix 27 pattern — never the
    shared singleton from a thread) and loads each asset's full
    day, then merges build_lookup() per asset. Same result as
    _build_checker_lookup in db mode (DB first, then the
    data/*.json cache file when the DB has nothing for that
    asset/date); the thread only reads. `lines` is the pasted
    list, parsed here exactly like the caller does."""
    db = candles_db.CandleDB(database_url=database_url,
                             sqlite_path=sqlite_path)
    try:
        lookup = {}
        assets = set()
        for line in lines:
            parsed = parse_signal_line(line)
            if parsed:
                assets.add(parsed[0].replace("-", "_"))
        for asset in sorted(assets):
            candles = None
            try:
                candles = db.get_candles(asset, date_str)
            except Exception:
                candles = None
            if not candles:
                try:
                    from pathlib import Path
                    path = (Path(config.BASE_DIR) / "data"
                            / f"candles_{asset}_{date_str}.json")
                    if path.exists():
                        _, file_candles = load_json_candles(path)
                        raw = [{"datetime": c["datetime"], "O": c["open"],
                                "H": c["high"], "L": c["low"],
                                "C": c["close"]} for c in file_candles]
                        if raw:
                            candles = raw
                except Exception:
                    candles = None
            if candles:
                lookup.update(build_lookup(candles, asset))
        return lookup
    finally:
        db.close()


def _filter_backtest_in_thread(lines, days, pct, today, mode,
                               database_url, sqlite_path, progress):
    """Sync Backtest Lab filter for the worker thread (Fix 73):
    opens its OWN CandleDB connection (Fix 27 pattern — never the
    shared singleton from a thread) and runs filter_signals_by_db
    on it. Same (kept, stats) as the old inline loop — the filter
    reports progress into the shared dict, which the loop-side
    poller turns into bar edits (same 10% steps as before)."""
    db = candles_db.CandleDB(database_url=database_url,
                             sqlite_path=sqlite_path)
    try:
        return filter_signals_by_db(db, lines, days, pct, today, mode,
                                    progress=progress)
    finally:
        db.close()


async def _premium_auto_verify(update, context, user, order_id,
                              plan_days, plan_price, days_label):
    """Fix 74: auto-verify a pasted Binance Order ID against the
    owner's Pay history, then grant premium for exactly the plan
    days. Rejections keep the flow open so the user can paste
    again; only a grant closes it. The Order ID is marked spent
    BEFORE the grant (the UNIQUE constraint is the backstop), so
    one payment can never buy premium twice."""
    if not binance_pay.looks_like_order_id(order_id):
        await update.message.reply_text(
            f"{pe('warning')} That does not look like a Binance Order ID — "
            "it is the 18-digit number Binance shows you after paying. "
            "Copy it again and paste it here.",
            reply_markup=back_keyboard(), parse_mode="HTML")
        return
    if database.is_binance_order_used(order_id):
        await update.message.reply_text(
            f"{pe('cross')} This Order ID was already used for a Premium grant — "
            "one payment buys Premium once. If you paid again, paste the NEW Order ID.",
            reply_markup=back_keyboard(), parse_mode="HTML")
        return
    working = await update.message.reply_text(
        f"{pe('hourglass')} Checking your payment with Binance… {pe('diamond')}",
        parse_mode="HTML")
    try:
        result = await asyncio.to_thread(
            binance_pay.verify_payment, order_id, plan_price,
            pay_id=config.BINANCE_PAY_ID)
    except Exception as exc:
        result = {"ok": False, "reason": "check_failed",
                  "detail": f"Check failed: {exc}", "tx": None}
    if result["reason"] == "check_failed":
        await working.edit_text(
            f"{pe('warning')} Binance did not answer just now — nothing was charged or granted. "
            "Wait a minute and paste the Order ID again.",
            reply_markup=back_keyboard(), parse_mode="HTML")
        return
    if not result["ok"]:
        hint = ""
        if result["reason"] == "wrong_amount":
            hint = (" If you paid a different plan's amount, pick that plan "
                    "and paste this same Order ID again.")
        await working.edit_text(
            f"{pe('cross')} Payment not verified: {result['detail']}{hint} "
            "Check the Order ID and amount, paste it again, or contact @LittleMatrix.",
            reply_markup=back_keyboard(), parse_mode="HTML")
        return
    tx = result.get("tx") or {}
    # Fix 74 (research update): the same payment must never grant
    # twice under a different pasted ID — a direct grant's
    # transactionId, or a fallback grant's row, is spent for every
    # future paste, whichever ID the next paste carries.
    tx_id = str(tx.get("transactionId") or "").strip()
    if tx_id and database.is_binance_tx_used(tx_id):
        await working.edit_text(
            f"{pe('cross')} This payment was already used for a Premium grant — "
            "one payment buys Premium once. If you paid again, paste the NEW Order ID.",
            reply_markup=back_keyboard(), parse_mode="HTML")
        return
    marked = database.mark_binance_order_used(
        order_id, user.id, plan_price, plan_days,
        amount=str(tx.get("amount") or ""),
        currency=str(tx.get("currency") or ""),
        transaction_id=str(tx.get("transactionId") or ""))
    if not marked:
        await working.edit_text(
            f"{pe('cross')} This Order ID was already used for a Premium grant — "
            "one payment buys Premium once. If you paid again, paste the NEW Order ID.",
            reply_markup=back_keyboard(), parse_mode="HTML")
        return
    until = database.grant_premium(user.id, days=plan_days)
    context.user_data["flow"] = None
    await working.edit_text(
        f"{pe('crown')}{pe('diamond')} Payment verified — your BLUE FISH PRIME Premium is active for {days_label}! "
        f"Valid until {until}. {pe('fire')}",
        reply_markup=back_keyboard(), parse_mode="HTML")
    for admin_id in config.ADMIN_USER_IDS:
        try:
            await context.bot.send_message(
                chat_id=admin_id,
                text=(f"Auto-verified Premium: @{user.username or user.id} (id {user.id}) — "
                      f"${plan_price}, {days_label}, Order ID {html.escape(order_id)}, until {until}."),
                parse_mode="HTML")
        except Exception:
            pass


async def text_message(update: Update, context: ContextTypes.DEFAULT_TYPE):
    # Channel posts (the bot is an admin in the channel) carry no
    # user — context.user_data is None and update.message is None —
    # and they are not a user typing to the bot. Ignore them, or the
    # handler crashes on every channel post (the owner, 2026-11-27:
    # AttributeError 'NoneType' object has no attribute 'get', again
    # and again in the Render log).
    if update.effective_user is None or update.message is None:
        return
    # Bot ON/OFF per tier (the owner, 2026-11-28): a switched-off
    # user gets the off text instead of any tool — except sending
    # their premium transaction ID, which is how they buy Premium.
    if ((context.user_data or {}).get("flow") != "premium_txn"
            # Fix 81: the tier check runs off-loop.
            and not await _bot_on_for_async(update.effective_user.id)):
        await update.message.reply_text(
            await asyncio.to_thread(
                _bot_off_text, update.effective_user.id),
            reply_markup=_bot_off_keyboard(), parse_mode="HTML")
        return
    flow = (context.user_data or {}).get("flow")
    text = update.message.text or ""
    user = update.effective_user
    # A typed message means the owner is not looking at the dashboard
    # any more — stop its refresh (the owner, 2026-11-27). The same
    # goes for the Live Payouts and AI Signal refresh loops.
    _cancel_admin_dash(user.id)
    _cancel_payouts_loop(user.id)
    _cancel_otc_loop(user.id)
    _cancel_ai_signal_loop(user.id)

    # Channel gate: members only (same as /start and the menu).
    if not await _is_channel_member(context.bot, user.id):
        missing = await _missing_channels(context.bot, user.id)
        await update.message.reply_text(
            _join_gate_text(), reply_markup=_join_keyboard(missing), parse_mode="HTML")
        return
    # Every text message counts as activity for the Admin Dashboard's
    # 'Online' count (last_seen is touched inside get_or_create_user).
    database.get_or_create_user(user.id, user.username or "")

    if flow == "ai_asset":
        # AI Signal takes the asset typed by hand (the owner,
        # 2026-11-28). Normalise the name, then run the signal on a
        # working message; a bad name asks again, keeping the flow.
        asset = candles_db.normalize_asset_name(text)
        known = []
        try:
            known = await _analysis_assets()
        except Exception:
            known = []
        if not asset or (known and asset not in known):
            await update.message.reply_text(
                f"{pe('warning')} I do not have that asset. "
                "Send a name like BTCUSD-OTC or EURUSD-OTC.",
                reply_markup=back_keyboard(), parse_mode="HTML")
            return  # keep the flow so the user can retry
        # Free users get 3 AI Signals a day (the owner,
        # 2026-11-28) — counted only when the signal actually runs.
        if not _free_feature_allowed(user.id, "ai_signal"):
            context.user_data["flow"] = None
            await update.message.reply_text(
                _limit_text(), reply_markup=_limit_keyboard(),
                parse_mode="HTML")
            return
        _free_feature_use(user.id, "ai_signal")
        context.user_data["flow"] = None
        working = await update.message.reply_text(
            f"{pe('hourglass')} Analysing {display_asset(asset)}... {pe('chart')}",
            parse_mode="HTML")
        await _run_ai_signal(_MessageQuery(working), context, [asset],
                             user_id=user.id)
        return

    if flow == "futures_pct":
        # The user typed the win-rate % (70-100) for the FUTURES
        # SIGNAL filter. Invalid input asks again, keeping the flow.
        pct = _parse_fs_pct(text)
        if pct is None:
            await update.message.reply_text(
                f"{pe('warning')} That is not a win rate from 70 to 100. "
                "Send a whole number like 80.",
                reply_markup=back_keyboard(), parse_mode="HTML")
            return  # keep the flow so the user can retry
        context.user_data["fs_pct"] = pct
        context.user_data["flow"] = "futures_time"
        await update.message.reply_text(
            _futures_time_text(),
            reply_markup=_futures_time_keyboard(), parse_mode="HTML")
        return

    if flow == "futures_custom_time":
        parsed = parse_custom_time(text)
        if parsed is None:
            await update.message.reply_text(
                f"{pe('warning')} That time is not valid. Please send start and end time like this:\n"
                "09:00 10:59\nor 09:00-10:59\n\nEnd time must be after start time.",
                reply_markup=back_keyboard(), parse_mode="HTML")
            return  # keep the flow so the user can retry
        start, end = parsed
        context.user_data["flow"] = None
        # Fix 65: the working message starts as the FS progress
        # bar (unique ▰/▱ style, with %) and the helper edits it
        # as stages complete — the old fake "Reading / Fetching /
        # Generating" edits are gone.
        _ct_asset = context.user_data.get("fs_asset", "USDMXN_otc")
        _ct_label = _fs_asset_label(_ct_asset)
        _ct_days = context.user_data.get("fs_days", 1)
        working = await update.message.reply_text(
            fs_progress_text(0, "Starting…", _ct_label, _ct_days,
                             start, end),
            parse_mode="HTML")
        result = await _compute_futures_with_progress(
            context, start, end, working.edit_text, _ct_label,
            _ct_days)
        # Fix 22 (the owner, 2026-11-29): the full list is always
        # shown — split it across as many messages as it takes.
        parts = split_message(result)
        kb_mid = await _send_futures_chunks(working.edit_text, working.chat_id,
                                            context, parts, _refresh_keyboard())
        # Fix 36: keyboard sits on the LAST chunk — key the refresh
        # spec by that message's id when there is one; None means
        # the single-chunk case (keyboard on the working message).
        _store_result_spec(context, kb_mid if kb_mid is not None else working.message_id,
                           ("fs", context.user_data.get("fs_asset", "USDMXN_otc"),
                            context.user_data.get("fs_days", 1),
                            context.user_data.get("fs_mode", "OTC FS"),
                            context.user_data.get("fs_pct", 70),
                            start, end))
        return

    if flow == "checker_date":
        # The user typed the date to check (db mode only).
        date_str = parse_checker_date(text)
        if not date_str:
            await update.message.reply_text(
                "That date does not look right — send it like 2026-11-25.",
                reply_markup=back_keyboard(), parse_mode="HTML")
            return
        if date_str > _today_date_str():
            await update.message.reply_text(
                "That date is in the future — send today or an earlier date.",
                reply_markup=back_keyboard(), parse_mode="HTML")
            return
        # Fast existence probe (the owner, 2026-11-29): has_date()
        # is one LIMIT 1 range query. The old code called
        # get_dates() (no asset), which fetched EVERY candle's
        # timestamp (~1M rows) just to answer this — that is why the
        # next prompt took so long to appear after typing a date.
        # On a DB error, fail open (do not block the user).
        try:
            has = candles_db.get_candle_db().has_date(date_str)
        except Exception:
            has = True
        if not has:
            await update.message.reply_text(
                f"No candles for {date_str} in the database — "
                "send another date.",
                reply_markup=back_keyboard(), parse_mode="HTML")
            return
        context.user_data["checker_date"] = date_str
        context.user_data["flow"] = "checker_list"
        await update.message.reply_text(
            _checker_list_prompt(date_str,
                                 context.user_data.get("checker_mode", "OTC")),
            reply_markup=back_keyboard(), parse_mode="HTML")
        return

    if flow == "checker_list":
        working = await update.message.reply_text(
            f"{pe('hourglass')} Checking signals... {pe('search')}", parse_mode="HTML")
        try:
            await asyncio.sleep(0.6)
        except Exception:
            pass
        lines = [x for x in text.splitlines() if x.strip()]
        check_date = context.user_data.get("checker_date") or _today_date_str()
        with_mtg1 = context.user_data.get("checker_mtg1", False)
        mode = context.user_data.get("checker_mode", "OTC")
        # Fix 73: the lookup build loads a FULL day per asset —
        # seconds of sync DB work that used to run on the event
        # loop, freezing every other user's buttons while one
        # list was checked. In db mode it now runs in a worker
        # thread on its own connection; the pure-Python check
        # itself stays on the loop (it only reads the lookup).
        # Non-db modes keep the old async path (unchanged).
        if config.DATA_MODE == "db":
            _base = _db()
            lookup = await asyncio.to_thread(
                _build_checker_lookup_sync, lines, check_date,
                _base.database_url, _base.sqlite_path)
        else:
            lookup = await _build_checker_lookup(lines, check_date)
        results, summary = check_signals(lines, lookup, check_date,
                                         with_mtg1=with_mtg1, mode=mode)
        # Fix 76: record the checked outcomes for the morning
        # verifier (db mode only — production runs db mode; the
        # live/sample path does not store, like fs_generated).
        if config.DATA_MODE == "db":
            _store_checker_results(_base, results, check_date)
        # Loss Candle report (the owner, 2026-11-28): remember the
        # final LOSS entries so the SHOW LOSS CANDLE button below
        # the result can chart them one by one. Only on tap — the
        # charts are never sent automatically.
        losses = _checker_losses(results)
        context.user_data["checker_losses"] = losses
        # Fix 77: the same losses, with the printed direction kept
        # separate from the derived one, for the SHOW PAYOUT list.
        context.user_data["checker_payout_losses"] = \
            _checker_payout_losses(results)
        context.user_data["checker_loss_date"] = check_date
        result_kb = _checker_result_keyboard(bool(losses))
        # The full list is always shown (the owner, 2026-11-27) — a
        # list longer than one Telegram message is sent as several
        # messages, never cut. The Back button sits on the last part.
        parts = split_message(
            format_check_results(results, summary, date_str=check_date,
                                 mode=mode))
        await working.edit_text(
            parts[0],
            reply_markup=result_kb if len(parts) == 1 else None,
            parse_mode="HTML")
        for i, part in enumerate(parts[1:], start=1):
            await update.message.reply_text(
                part,
                reply_markup=(result_kb
                              if i == len(parts) - 1 else None),
                parse_mode="HTML")
        context.user_data["flow"] = None
        return

    if flow == "backtest_list":
        # The pasted signal list: parse each line, then ask how many
        # days of history to analyse. Fix 34: OTC / Real Market
        # lines need a direction — a direction-less line in those
        # modes is not a signal line. Blackout / Whiteout lines
        # carry no direction (it comes from T-1).
        mode = context.user_data.get("backtest_mode", "OTC")
        lines = []
        # Fix 37: the leading non-signal lines are the pasted
        # list's header (the FS header, date included) — kept
        # verbatim and shown at the top of the result, so the
        # output looks like the list the user pasted. Only the
        # lines BEFORE the first parsable signal line count;
        # non-signal lines after the signals are ignored.
        header_lines = []
        seen_signal = False
        for x in text.splitlines():
            p = parse_line(x)
            if not p:
                if not seen_signal:
                    header_lines.append(x)
                continue
            seen_signal = True
            if mode in ("OTC", "REAL") and not p.get("direction"):
                continue
            lines.append(p)
        while header_lines and not header_lines[-1].strip():
            header_lines.pop()
        while header_lines and not header_lines[0].strip():
            header_lines.pop(0)
        header = "\n".join(header_lines)
        if not lines:
            example = ("BTCUSD-OTC,09:02 M1 CALL"
                       if mode in ("OTC", "REAL")
                       else "USDARS-OTC,09:07 M1")
            await update.message.reply_text(
                f"{pe('warning')} I could not read any signal lines. "
                "Send the list again — each line like "
                f"{example}.", parse_mode="HTML")
            return
        context.user_data["backtest_lines"] = lines
        context.user_data["backtest_header"] = header
        context.user_data["flow"] = "backtest_days"
        # Fix 59: every day 1-30 as its own button (was 1-10 +
        # 15/20/25/30 — the in-between days had no button).
        kb = _days_keyboard("backtest_days")
        await update.message.reply_text(
            f"{pe('chart')}{pe('diamond')} Backtest Lab — {len(lines)} line(s) {pe('search')}\n\n"
            "How many days of history should I analyse for each line?",
            reply_markup=InlineKeyboardMarkup(kb), parse_mode="HTML")
        return

    if flow == "backtest_pct":
        # The minimum win-% threshold, then run the filter with a
        # download-style progress bar.
        pct = _parse_fs_pct(text)
        if pct is None:
            await update.message.reply_text(
                f"{pe('warning')} That % is not valid. Send a whole "
                "number from 70 to 100.", parse_mode="HTML")
            return
        lines = context.user_data.get("backtest_lines", [])
        days = context.user_data.get("backtest_days", 3)
        mode = context.user_data.get("backtest_mode", "OTC")
        context.user_data["flow"] = None
        if not lines:
            await update.message.reply_text(
                f"{pe('warning')} The list is gone — open Backtest Lab "
                "again and send the list.", parse_mode="HTML")
            return
        # Free users get 3 Backtest Lab uses a day (the owner,
        # 2026-11-28) — counted only when the filter actually runs.
        if not _free_feature_allowed(user.id, "backtest"):
            await update.message.reply_text(
                _limit_text(), reply_markup=_limit_keyboard(),
                parse_mode="HTML")
            return
        _free_feature_use(user.id, "backtest")
        working = await update.message.reply_text(
            f"{pe('search')} Filtering... {progress_bar(0)}",
            parse_mode="HTML")
        from .filters import _today_str
        today = _today_str()
        # Fix 73: the per-line filter does sync DB work for EVERY
        # line — on the event loop it froze every other user's
        # buttons for the whole list. It now runs in a worker
        # thread on its own connection (same filter, same result);
        # this loop only polls the shared progress dict and edits
        # the bar (same 10% steps as before).
        _base = _db()
        _progress = {"done": 0, "total": len(lines)}
        _task = asyncio.create_task(asyncio.to_thread(
            _filter_backtest_in_thread, lines, days, pct, today, mode,
            _base.database_url, _base.sqlite_path, _progress))
        _last_shown = -1
        while not _task.done():
            await asyncio.sleep(0.25)
            _shown = (int(_progress["done"]
                          / max(1, _progress["total"]) * 100)
                      if _progress["total"] else 0)
            if _shown - _last_shown >= 10:
                _last_shown = _shown
                try:
                    await working.edit_text(
                        f"{pe('search')} Filtering... {progress_bar(_shown)}",
                        parse_mode="HTML")
                except Exception:
                    pass
        kept, stats = await _task
        # Fix 76: record every checked line (kept AND dropped) as
        # a pending feedback row for today (db mode only — the
        # live/sample path does not store, like fs_generated).
        if config.DATA_MODE == "db":
            _store_backtest_lines(_base, lines, today, mode)
        if _last_shown != 100:
            try:
                await working.edit_text(
                    f"{pe('search')} Filtering... {progress_bar(100)}",
                    parse_mode="HTML")
            except Exception:
                pass
        # Fix 37: no "Backtest Lab Results" title — the pasted
        # header (if any) sits at the top verbatim, then the kept
        # lines in exactly their pasted format, then the summary.
        # With no header the result starts directly with the
        # signal lines. The header is HTML-escaped (it is pasted
        # plain text, outside the code block, like the FS header).
        # Fix 59: the summary sits OUTSIDE the code block with a
        # premium emoji (see _compose_backtest_result).
        full = _compose_backtest_result(
            context.user_data.get("backtest_header", ""), kept, stats,
            days, pct, mode)
        parts = split_message(full)
        await working.edit_text(parts[0], reply_markup=back_keyboard(),
                                parse_mode="HTML")
        for part in parts[1:]:
            await update.message.reply_text(part, parse_mode="HTML")
        return

    if flow == "formatter":
        if not _free_feature_allowed(user.id, "formatter"):
            context.user_data["flow"] = None
            await update.message.reply_text(
                _limit_text(), reply_markup=_limit_keyboard(),
                parse_mode="HTML")
            return
        _free_feature_use(user.id, "formatter")
        formatted = format_signal_list(text)
        await update.message.reply_text(
            f"{pe('sparkle')}{pe('diamond')} Formatter — standard format:\n"
            f"{html.escape(formatted)}",
            reply_markup=back_keyboard(), parse_mode="HTML")
        context.user_data["flow"] = None
        return

    if flow == "timezone":
        hhmm = text.strip()[:5]
        await update.message.reply_text(
            f"{pe('pin')} {html.escape(hhmm)} UTC+6 → UTC+0: "
            f"{html.escape(convert_timezone(hhmm, 6, 0))}",
            reply_markup=back_keyboard(), parse_mode="HTML")
        context.user_data["flow"] = None
        return

    if flow == "premium_txn":
        # The plan the user picked (the owner, 2026-11-28) — the
        # request stores its days, so the admin approves exactly
        # that plan. An old flow without a plan defaults to 30.
        plan_days = context.user_data.get("premium_plan_days", 30) or 30
        plan_price = context.user_data.get("premium_plan_price")
        order_id = text.strip()
        days_label = "1 day" if plan_days == 1 else f"{plan_days} days"
        # Fix 74: with the Binance keys set AND a plan picked, the
        # Order ID is verified automatically (no admin wait). Without
        # keys (or without a plan) the manual flow below runs
        # EXACTLY as before — save the request, tell the admin.
        if binance_pay.auto_verify_configured() and plan_price is not None:
            await _premium_auto_verify(update, context, user, order_id,
                                      plan_days, plan_price, days_label)
            return
        req_id = database.save_premium_request(
            user.id, order_id, days=plan_days)
        await update.message.reply_text(
            f"{pe('check')}{pe('diamond')} Transaction ID saved. The owner will check and approve it, "
            f"then your {days_label} Premium starts. {pe('crown')}",
            reply_markup=back_keyboard(), parse_mode="HTML")
        for admin_id in config.ADMIN_USER_IDS:
            try:
                kb = InlineKeyboardMarkup([[
                    _btn("Approve", f"premium_approve_{req_id}",
                         icon="approve"),
                    _btn("Reject", f"premium_reject_{req_id}",
                         icon="reject")]])
                plan_line = (f"Plan: ${plan_price} — {days_label} Premium\n"
                             if plan_price is not None else "")
                await context.bot.send_message(
                    chat_id=admin_id,
                    text=(f"Premium request #{req_id} from "
                          f"@{user.username or user.id} (id {user.id}):\n"
                          f"{plan_line}"
                          f"{html.escape(order_id)}"),
                    reply_markup=kb, parse_mode="HTML")
            except Exception:
                pass
        context.user_data["flow"] = None
        return

    # No active flow: show menu.
    await update.message.reply_text(
        f"Tap a button in the menu. {pe('diamond')}",
        reply_markup=main_keyboard(admin=_is_admin(user.id)), parse_mode="HTML")
