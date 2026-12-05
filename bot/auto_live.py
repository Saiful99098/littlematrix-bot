"""Live Auto Signal loop (the owner, 2026-11-28).

The user picks one or more markets and turns it ON; the bot watches
those markets live and sends a signal only when the analysis is
strong (multi-day analysis + win-% threshold — the same four checks
as AI Signal: EMA trend, RSI zone, last 3 candles, 8-day same-time
history at the user's picked win% — Fix 31, 2026-11-30), NOT a signal every minute. Each signal carries a chart
screenshot; the result follows within 5 seconds of the deciding
candle's close (the loop wakes 5s past each minute), with a tick on
the winning candle (profit) or a cross (loss). In MTG1 mode a
direct M1 win is sent at once; only a lost M1 waits for the next
minute, and a MTG1 win carries the dot (check + dot), exactly like
the CHECKER. Every 5 completed signals the bot sends the user a
5-signal summary — and every 5 completed signals sent to a channel,
that channel gets its own 5-signal summary too (the owner,
2026-11-29), tracked per channel independently. When the user presses Back from the dashboard to
the menu, pending results are cancelled (they are no longer sent).
Turning Auto Live OFF cancels pending results too. The owner can
also post his own signals to his channel from the dashboard.

Pending signals (sent, result not yet delivered) live in the candle
DB state, so a restart neither loses them nor double-sends them.
Fix 73 (2026-12-03): each pending signal records WHERE it was sent
("dm" + "chats") at send time; its result and its place in a
5-signal summary go to exactly those destinations — a channel edited
between the signal and its result can no longer steal or lose one.
"""
from __future__ import annotations

import asyncio
import json
import logging
from datetime import timedelta

from . import candles_db, config
from .chart import draw_candles_png
from .collector import _safe_set_state, dhaka_now
from .premium_emoji import pe
from .signal_engine import (
    ai_next_signal,
    candle_direction,
    display_asset,
    history_win_rate,
    normalize_candle,
)

logger = logging.getLogger("littlematrix.auto_live")

_AUTO_PENDING_KEY = "auto_live_pending"
_AUTO_HISTORY_KEY = "auto_live_history"
_AUTO_CHANNEL_HISTORY_KEY = "auto_live_channel_history"
_AUTO_CHANNEL_KEY = "auto_live_channel"
_AUTO_SIGNAL_CHANNELS_KEY = "auto_live_signal_channels"
_CHART_CANDLES = 30
_RESULT_WAIT_MINUTES = 3  # non-MTG: drop a pending signal this old
_RESULT_WAIT_MTG1_MINUTES = 4  # MTG1 decides a minute later
_SUMMARY_SIGNALS = 5  # send a summary after this many completed signals
# Fix 31 (2026-11-30): Auto Live checks the past 8 days of data
# (not 5) and requires the history win rate to clear the user's
# picked % (default 85) — in addition to the 4-of-4 checks.
AUTO_LIVE_HISTORY_DAYS = 8
AUTO_LIVE_DEFAULT_MIN_WR = 0.85


def _load_pending(db):
    try:
        raw = db.get_state(_AUTO_PENDING_KEY)
    except Exception:
        return []
    if not raw:
        return []
    try:
        items = json.loads(raw)
    except Exception:
        return []
    return [s for s in items if isinstance(s, dict)
            and s.get("uid") and s.get("asset") and s.get("minute")]


def _save_pending(db, pending):
    try:
        _safe_set_state(db, _AUTO_PENDING_KEY, json.dumps(pending))
    except Exception as exc:
        logger.warning("auto live: could not save pending signals: %s", exc)


def cancel_pending_for_user(db, uid):
    """Drop a user's pending Auto Live signals (the owner,
    2026-11-28): when he presses Back from the dashboard to the
    menu, the bot stops sending those signals' results. Returns the
    number dropped."""
    pending = _load_pending(db)
    kept = [s for s in pending if s.get("uid") != uid]
    dropped = len(pending) - len(kept)
    if dropped:
        _save_pending(db, kept)
        logger.info("auto live: cancelled %d pending signal(s) for %s",
                    dropped, uid)
    return dropped


def _load_history(db):
    """Completed-signal history as {str(uid): [entries]}; each entry
    is {asset, hhmm, direction, outcome}."""
    try:
        raw = db.get_state(_AUTO_HISTORY_KEY)
    except Exception:
        return {}
    if not raw:
        return {}
    try:
        data = json.loads(raw)
    except Exception:
        return {}
    return data if isinstance(data, dict) else {}


def _save_history(db, history):
    try:
        _safe_set_state(db, _AUTO_HISTORY_KEY, json.dumps(history))
    except Exception as exc:
        logger.warning("auto live: could not save signal history: %s", exc)


def history_count(db, uid):
    """Completed signals a user has banked toward their next
    5-signal summary (0-4)."""
    entries = _load_history(db).get(str(uid)) or []
    return len(entries) if isinstance(entries, list) else 0


def _load_channel_history(db):
    """Completed-signal history per channel as {channel_id:
    [entries]} — the same entry shape as the per-user history.
    A channel's own 5-signal summary fires at 5 (the owner,
    2026-11-29)."""
    try:
        raw = db.get_state(_AUTO_CHANNEL_HISTORY_KEY)
    except Exception:
        return {}
    if not raw:
        return {}
    try:
        data = json.loads(raw)
    except Exception:
        return {}
    return data if isinstance(data, dict) else {}


def _save_channel_history(db, history):
    try:
        _safe_set_state(db, _AUTO_CHANNEL_HISTORY_KEY, json.dumps(history))
    except Exception as exc:
        logger.warning("auto live: could not save channel history: %s", exc)


def channel_history_count(db, channel_id):
    """Completed signals a channel has banked toward its next
    5-signal summary (0-4)."""
    entries = _load_channel_history(db).get(str(channel_id)) or []
    return len(entries) if isinstance(entries, list) else 0


def _admin_picked_assets():
    """The owner's currently picked Auto Live markets (for the
    migration and for the legacy toggle's default). Never raises."""
    try:
        from . import database as users_db
    except Exception:
        return []
    try:
        for aid in sorted(config.ADMIN_USER_IDS):
            assets = users_db.get_auto_assets(aid)
            if assets:
                return list(assets)
    except Exception:
        pass
    return []


def get_signal_channels(db):
    """Per-channel Auto Live send config as
    {channel_id: {"on": bool, "assets": [asset, ...]}}.
    Never raises. Migration (the owner, 2026-11-28): the old
    single-channel flag "1" means channel 1 was ON — on first read
    it is carried over, ON with the owner's currently picked Auto
    Live markets; otherwise both channels start OFF."""
    data = {}
    try:
        raw = db.get_state(_AUTO_SIGNAL_CHANNELS_KEY) if db is not None else None
    except Exception:
        raw = None
    if raw:
        try:
            parsed = json.loads(raw)
        except Exception:
            parsed = {}
        if isinstance(parsed, dict):
            data = {str(k): v for k, v in parsed.items()
                    if isinstance(v, dict)}
    ch1 = (config.REQUIRED_CHANNEL or "").strip()
    if ch1 and ch1 not in data:
        try:
            old_on = db.get_state(_AUTO_CHANNEL_KEY) == "1" if db is not None else False
        except Exception:
            old_on = False
        if old_on:
            data[ch1] = {"on": True, "assets": _admin_picked_assets()}
            try:
                _safe_set_state(db, _AUTO_SIGNAL_CHANNELS_KEY, json.dumps(data))
            except Exception:
                pass
    return data


def set_signal_channel(db, channel_id, on, assets):
    """Save one channel's config (on/off + asset list). Never raises."""
    try:
        cfg = get_signal_channels(db)
    except Exception:
        cfg = {}
    cfg[str(channel_id)] = {"on": bool(on),
                            "assets": [str(a) for a in (assets or [])]}
    try:
        _safe_set_state(db, _AUTO_SIGNAL_CHANNELS_KEY, json.dumps(cfg))
    except Exception as exc:
        logger.warning("auto live: could not save signal channel %s: %s",
                       channel_id, exc)


def signal_channels_for_asset(db, uid, asset):
    """Channel ids that should receive one asset's signal/result:
    configured channels that are ON and have this asset selected.
    Admin-only (the owner's signals go to channels, never other
    users'). Never raises — [] on any error."""
    try:
        if uid not in config.ADMIN_USER_IDS:
            return []
        cfg = get_signal_channels(db)
        out = []
        for ch_id, _link in config.required_channels():
            ch_cfg = cfg.get(str(ch_id))
            if not isinstance(ch_cfg, dict):
                continue
            if not ch_cfg.get("on"):
                continue
            if asset in (ch_cfg.get("assets") or []):
                out.append(str(ch_id))
        return out
    except Exception:
        return []


def signal_channels_summary(db):
    """(n_on, n_configured) for the owner's signal channels —
    the dashboard's "Send to Channel: N ON / OFF" line."""
    try:
        cfg = get_signal_channels(db)
    except Exception:
        cfg = {}
    chs = config.required_channels()
    n_on = sum(1 for ch_id, _link in chs
               if (cfg.get(str(ch_id)) or {}).get("on"))
    return n_on, len(chs)


def channel_send_on(db):
    """Legacy single-channel toggle (channel 1): True when channel 1
    is ON in the per-channel config (migrated from the old flag)."""
    try:
        cfg = get_signal_channels(db)
    except Exception:
        return False
    ch1 = (config.REQUIRED_CHANNEL or "").strip()
    if not ch1:
        return False
    return bool((cfg.get(ch1) or {}).get("on"))


def set_channel_send(db, on):
    """Legacy single-channel toggle (channel 1): delegate to the
    per-channel config. Turning ON keeps any saved assets, or
    defaults to the owner's currently picked Auto Live markets.
    The legacy flag is kept in sync."""
    try:
        cfg = get_signal_channels(db)
    except Exception:
        cfg = {}
    ch1 = (config.REQUIRED_CHANNEL or "").strip()
    if not ch1:
        return
    cur = cfg.get(ch1) or {}
    assets = cur.get("assets")
    if on and not assets:
        assets = _admin_picked_assets()
    set_signal_channel(db, ch1, bool(on), list(assets or []))
    try:
        _safe_set_state(db, _AUTO_CHANNEL_KEY, "1" if on else "0")
    except Exception:
        pass


def _tick_delay(now):
    """Seconds until 5s past the next minute boundary — the
    just-closed candle is stored by the stream by then."""
    nxt = (now.replace(second=0, microsecond=0) + timedelta(minutes=1))
    return max(1.0, (nxt - now).total_seconds() + 5)


def _signal_result(db, sig, now):
    """(outcome, candle) for a pending signal, or None when the
    deciding candle has not closed yet / is not stored. outcome is
    'WIN', 'WIN_MTG1' (MTG1 win — carries the dot), 'LOSS' or
    'DOJI'. Non-MTG decides on the signal minute itself. MTG1: a
    direct M1 win is returned at once, 5s after the signal candle
    closes (the owner, 2026-11-28: waiting for the MTG1 candle
    made every direct win 1 minute late); only when the signal
    minute lost does the next minute (MTG1) decide. The result is
    ready 5s after the deciding candle closes — the loop wakes 5s
    past each minute."""
    from datetime import datetime as _dt
    try:
        minute_dt = _dt.strptime(sig["minute"], "%Y-%m-%d %H:%M")
    except (KeyError, ValueError):
        return ("LOSS", None)  # a broken record — drop it, do not retry
    mtg1 = bool(sig.get("mtg1"))
    # The signal-minute candle closes one minute after its minute
    # starts; the MTG1 candle closes a minute after that.
    m1_close = minute_dt + timedelta(minutes=1)
    if now.replace(tzinfo=None) < m1_close:
        return None
    date_str, hhmm = sig["minute"][:10], sig["minute"][11:16]
    try:
        candle = db.get_candle(sig["asset"], date_str, hhmm)
    except Exception:
        candle = None
    if candle is None:
        return None
    direction = candle_direction(candle)
    if direction == "DOJI":
        return ("DOJI", candle)
    if direction == sig.get("direction"):
        # M1 win — return at once, even in MTG1 mode. Do NOT wait
        # for the MTG1 candle (Fix 4, 2026-11-28).
        return ("WIN", candle)
    if not mtg1:
        return ("LOSS", candle)
    # MTG1: the signal minute lost — the next minute decides, so
    # wait for its candle to close.
    mtg1_dt = minute_dt + timedelta(minutes=1)
    if now.replace(tzinfo=None) < mtg1_dt + timedelta(minutes=1):
        return None
    mtg1_date, mtg1_hhmm = (mtg1_dt.strftime("%Y-%m-%d"),
                            mtg1_dt.strftime("%H:%M"))
    try:
        mtg1_candle = db.get_candle(sig["asset"], mtg1_date, mtg1_hhmm)
    except Exception:
        mtg1_candle = None
    if mtg1_candle is None:
        return None
    mtg1_dir = candle_direction(mtg1_candle)
    if mtg1_dir == "DOJI":
        return ("DOJI", mtg1_candle)
    if mtg1_dir == sig.get("direction"):
        return ("WIN_MTG1", mtg1_candle)
    return ("LOSS", mtg1_candle)


def _recent_chart_candles(db, asset, now, n=_CHART_CANDLES):
    """Last `n` normalized candles of today for one asset."""
    try:
        rows = db.get_candles(asset, now.strftime("%Y-%m-%d"))
    except Exception:
        return []
    return [normalize_candle(c) for c in rows[-n:]]


async def _send_photo_or_text(bot, chat_id, png, caption, what):
    """Send a chart photo with a premium caption to one chat; fall
    back to the caption as a plain message when the photo fails.
    Returns True when something was delivered."""
    if png is not None:
        try:
            await bot.send_photo(chat_id=chat_id, photo=png,
                                 caption=caption, parse_mode="HTML")
            return True
        except Exception as exc:
            logger.warning("auto live: %s photo to %s failed: %s",
                           what, chat_id, exc)
    try:
        await bot.send_message(chat_id=chat_id, text=caption,
                               parse_mode="HTML")
        return True
    except Exception as exc:
        logger.warning("auto live: %s to %s failed: %s", what, chat_id, exc)
        return False


def format_signal_caption(asset, hhmm, direction, mtg1=False,
                            confidence=None):
    """Auto Live SIGNAL caption (Fix 50, the owner 2026-11-30):
    a bold header with the premium diamond on both sides, then
    ONE blank line between EVERY line (Fix 89, the owner
    2026-12-05 — before Fix 89 the gap was only after the
    header): Pair / Direction / Time (Dhaka, UTC+6) / Timeframe /
    Martingale — each field line ends with ONE premium emoji
    (Fix 51 addition, the owner 2026-11-30): Pair chart,
    Direction up (CALL) / down (PUT), Time hourglass, Timeframe
    lightning, Martingale refresh. Fix 89 adds a Confidence line
    — the 8-day history win rate from the 4th AI check as a
    whole percent, with a space before the colon and the premium
    star (the owner, 2026-12-05: the TEXT is just the label +
    the percent, no day breakdown — the star is the line's
    premium emoji like every other field line) — and a final
    @LittleMatrix line with the premium crown (pe("contact")
    does not exist — that ID lives under pe("message") — so the
    crown is the username line's emoji).
    `confidence` is the 0.0-1.0 rate and None OMITS the line
    (never a fake number). `hhmm` is the signal's Dhaka time.
    The RESULT caption and the 5-signal summary are unchanged."""
    martingale = "MTG1" if mtg1 else "—"
    direction_emoji = pe("up") if direction == "CALL" else pe("down")
    lines = [
        f"<b>{pe('diamond')} — AUTO LIVE SIGNAL • QUOTEX — {pe('diamond')}</b>",
        f"Pair: {display_asset(asset)} {pe('chart')}",
        f"Direction: {direction} {direction_emoji}",
        f"Time: {hhmm} (UTC+6 Dhaka) {pe('hourglass')}",
        f"Timeframe: M1 {pe('lightning')}",
        f"Martingale: {martingale} {pe('refresh')}",
    ]
    if confidence is not None:
        lines.append(f"Confidence : {int(round(confidence * 100))}% "
                     f"{pe('star')}")
    lines.append(f"@LittleMatrix {pe('crown')}")
    return "\n\n".join(lines)


def _shadow_check(db, asset, minute_key, direction, min_wr):
    """Fix 89 (2026-12-05): SHADOW MODE for the learned-score gate
    — log only, NEVER block a signal. Called after the 4 checks
    passed and before the signal is sent. When learning is not
    active (not ready, or the admin toggle is OFF) it returns at
    once with no record. Otherwise it resolves the closest usable
    learned setting (10 days — the closest usable window to Auto
    Live's 8, since the 5-day setting stores nothing), takes the
    first resolved setting that has a stored row (best-first),
    and records the check in auto_live_shadow (score NULL when
    no row exists — fail-open). would_block is True ONLY when a
    row exists AND its score is below min_wr. Returns
    (score, would_block). Never raises: any error returns
    (None, False) and the caller still sends the signal. One
    indexed DB query + one insert, no login, no network."""
    try:
        from . import learning
        if not learning.is_learning_active(db):
            return None, False
        sent_date = minute_key[:10]
        hhmm = minute_key[11:16]
        pct = int(round(min_wr * 100))
        settings = learning.resolve_setting(10, pct)
        key = (candles_db.normalize_asset_name(asset), hhmm, direction)
        rows = (db.get_learned_scores([key], settings)
                if settings else {})
        score = None
        for setting in settings:
            row = rows.get(key + (setting,))
            if row is not None:
                score = row[0]
                break
        would_block = bool(score is not None and score < min_wr)
        try:
            db.record_auto_live_shadow(sent_date, asset, hhmm, direction,
                                       score, min_wr, would_block)
        except Exception as exc:
            logger.warning("auto live: shadow record failed (ignored): %s",
                           exc)
        logger.info("auto live: shadow %s %s %s score=%s min_wr=%.2f "
                    "would_block=%s",
                    asset, hhmm, direction,
                    f"{score:.2f}" if score is not None else "no score",
                    min_wr, would_block)
        return score, would_block
    except Exception as exc:
        logger.warning("auto live: shadow check failed (ignored): %s", exc)
        return None, False


async def _send_signal(bot, db, uid, asset, minute_key, direction, now,
                       mtg1=False, extra_chats=()):
    candles = _recent_chart_candles(db, asset, now)
    hhmm = minute_key[11:16]
    # Fix 89 (2026-12-05): Confidence = the 8-day history win rate
    # from the 4th AI check (history_win_rate mirrors that check;
    # ai_next_signal's return tuple is unchanged). None — too
    # little history — omits the line, never a fake number.
    try:
        confidence = history_win_rate(db, asset, hhmm,
                                      AUTO_LIVE_HISTORY_DAYS, now)
    except Exception:
        confidence = None
    caption = format_signal_caption(asset, hhmm, direction, mtg1=mtg1,
                                    confidence=confidence)
    try:
        png = draw_candles_png(
            candles, title=f"{display_asset(asset)} {hhmm} M1 {direction}")
    except Exception:
        png = None
    await _send_photo_or_text(bot, uid, png, caption, "signal")
    for chat_id in extra_chats:
        await _send_photo_or_text(bot, chat_id, png, caption, "signal")
    # Fix 71: record the sent signal for the morning verifier
    # (auto_live_sent) — best-effort, never breaks the send.
    # Duplicates (same signal to many users / channels) are
    # ignored by the store — one row per signal.
    # Fix 77: the payout live at send time rides along (None
    # when the payouts table has no row for this asset).
    try:
        payout = None
        try:
            for a, p, _o, _u in db.get_payouts():
                if candles_db.normalize_asset_name(a) == \
                        candles_db.normalize_asset_name(asset):
                    payout = int(round(p)) if p is not None else None
                    break
        except Exception:
            payout = None
        db.record_auto_live_sent(minute_key[:10], asset, hhmm, direction,
                                 payout=payout)
    except Exception as exc:
        logger.info("auto live: record sent failed (ignored): %s", exc)
    logger.info("auto live: signal %s %s %s to %s",
                asset, minute_key, direction, uid)


async def _send_result(bot, db, sig, outcome, candle, now, extra_chats=(),
                     to_dm=True):
    uid, asset = sig["uid"], sig["asset"]
    hhmm = sig["minute"][11:16]
    candles = _recent_chart_candles(db, asset, now)
    # Highlight the deciding candle (the MTG1 candle in MTG1 mode).
    decide_hhmm = hhmm
    if candle is not None:
        try:
            decide_hhmm = normalize_candle(candle).get("hhmm") or hhmm
        except Exception:
            pass
    idx = None
    for i, c in enumerate(candles):
        if c.get("hhmm") == decide_hhmm:
            idx = i
            break
    # The result caption carries NO "WIN"/"LOSS" text — only the
    # premium sticker (the owner, 2026-11-28): a win shows the
    # check sticker, a loss the cross, a DOJI the minus; a MTG1
    # win carries the dot, exactly like the CHECKER. The sticker
    # sits BESIDE the direction (after CALL/PUT), NOT before the
    # asset — the owner, 2026-11-28 16:10.
    if outcome == "WIN":
        mark, sticker = "win", pe("check")
    elif outcome == "WIN_MTG1":
        mark, sticker = "win", pe("check") + "."
    elif outcome == "LOSS":
        mark, sticker = "loss", pe("cross")
    else:
        mark, sticker = None, pe("minus")
    caption = (f"{display_asset(asset)} — {hhmm} M1 "
               f"{sig.get('direction')} {sticker}")
    try:
        png = draw_candles_png(
            candles, highlight_idx=idx, mark=mark,
            title=f"{display_asset(asset)} {hhmm} M1 {sig.get('direction')}")
    except Exception:
        png = None
    if to_dm:
        await _send_photo_or_text(bot, uid, png, caption, "result")
    for chat_id in extra_chats:
        await _send_photo_or_text(bot, chat_id, png, caption, "result")
    logger.info("auto live: result %s %s %s to %s",
                asset, sig["minute"], outcome, uid)


def _summary_text(entries):
    """The 5-signal summary in the CHECKER format (the owner,
    2026-11-28): the signal date at the top, a gap below the
    header, the signals packed in monospace with the stickers in
    one straight column (padded like the checker), a gap above the
    Accuracy line. Accuracy excludes DOJI, like the CHECKER."""
    date_str = ((entries[0].get("date") if entries else None)
                or dhaka_now().strftime("%Y-%m-%d"))
    y, m, d = date_str.split("-")
    sigs = [f"{i}. {display_asset(e['asset'])}, {e['hhmm']} M1 "
            f"{e['direction']}"
            for i, e in enumerate(entries, 1)]
    width = max((len(s) for s in sigs), default=0)
    lines = []
    wins = losses = 0
    for i, e in enumerate(entries, 1):
        out = e.get("outcome")
        if out in ("WIN", "WIN_MTG1"):
            wins += 1
            mark = pe("check") + ("." if out == "WIN_MTG1" else "")
        elif out == "LOSS":
            losses += 1
            mark = pe("cross")
        else:
            mark = pe("minus")
        lines.append(f"<code>{sigs[i - 1].ljust(width)}</code> {mark}")
    total = wins + losses
    acc = f"{wins}/{total} = {wins * 100 // total}%" if total else "—"
    return (
        f"DATE: {pe('sparkle')}{d}.{m}.{y}{pe('star')}\n"
        f"\n"
        f"{pe('bell')} Auto Live Signal {pe('diamond')}\n"
        f"\n"
        + "\n".join(lines)
        + f"\n\n{pe('crown')} Accuracy: {acc}")


async def _send_summary(bot, chat_id, entries):
    """Send a 5-signal summary to one chat — the user's DM or one
    of the owner's channels (the owner, 2026-11-29: a channel gets
    its own summary at 5, in the same CHECKER format)."""
    try:
        await bot.send_message(chat_id=chat_id, text=_summary_text(entries),
                               parse_mode="HTML")
    except Exception as exc:
        logger.warning("auto live: summary to %s failed: %s", chat_id, exc)
    logger.info("auto live: %d-signal summary to %s", len(entries), chat_id)


async def _auto_live_tick(bot, db, now_fn=None):
    """One minute of work: results first, then new signals."""
    now = now_fn() if now_fn else dhaka_now()
    pending = _load_pending(db)
    still_pending = []
    history = _load_history(db)
    channel_history = _load_channel_history(db)
    try:
        from . import database as users_db
    except Exception:
        users_db = None
    for sig in pending:
        got = _signal_result(db, sig, now)
        if got is None:
            # Give up on a signal whose candle never arrives. MTG1
            # decides a minute later, so it gets a minute more.
            from datetime import datetime as _dt
            try:
                age = (now.replace(tzinfo=None)
                       - _dt.strptime(sig["minute"], "%Y-%m-%d %H:%M"))
            except (KeyError, ValueError):
                age = timedelta(minutes=99)
            limit = timedelta(
                minutes=_RESULT_WAIT_MTG1_MINUTES if sig.get("mtg1")
                else _RESULT_WAIT_MINUTES)
            if age > limit:
                logger.info("auto live: dropping stale pending signal %s %s",
                            sig["asset"], sig["minute"])
                continue
            still_pending.append(sig)
            continue
        outcome, candle = got
        # OFF means no more results: if the user turned Auto Live
        # OFF after the signal was sent, drop the result instead of
        # sending it (Fix 2, 2026-11-28). The toggle already cancels
        # pending signals; this covers the race where OFF lands
        # mid-tick.
        try:
            subscribed = (users_db.is_auto_subscriber(sig["uid"])
                          if users_db else True)
        except Exception:
            subscribed = True
        if not subscribed:
            logger.info("auto live: dropping result for %s — user turned OFF",
                        sig["uid"])
            continue
        # Fix 73 (2026-12-03): destinations are the ones RECORDED
        # when the signal was sent (pending["chats"] / ["dm"]) —
        # never recomputed here. Recomputing from the live channel
        # config mixed destinations: a channel edited between the
        # signal and its result (1-2 min later) would receive a
        # result for a signal it never got, or miss the result of
        # one it did — and its summary would bank the same wrong
        # set. Pending records written before this fix have no
        # "chats" key; those fall back to the old recompute.
        recorded = sig.get("chats")
        if isinstance(recorded, list):
            extra = [str(c) for c in recorded]
        else:
            extra = _extra_chats_for_asset(db, sig["uid"], sig["asset"])
        to_dm = sig.get("dm", True)
        try:
            await _send_result(bot, db, sig, outcome, candle, now,
                               extra_chats=extra, to_dm=to_dm)
        except Exception as exc:
            logger.warning("auto live: result to %s failed: %s",
                           sig["uid"], exc)
            still_pending.append(sig)
            continue
        # Bank the completed signal; every 5th one sends a summary.
        # Each destination banks ONLY its own signals: the DM banks
        # it only when the signal went to the DM, each channel only
        # when the signal went to that channel (Fix 73).
        entry = {"asset": sig["asset"],
                 "hhmm": sig["minute"][11:16],
                 "date": sig["minute"][:10],
                 "direction": sig.get("direction"),
                 "outcome": outcome}
        if to_dm:
            key = str(sig["uid"])
            entries = history.get(key) or []
            if not isinstance(entries, list):
                entries = []
            entries.append(entry)
            if len(entries) >= _SUMMARY_SIGNALS:
                await _send_summary(bot, sig["uid"], entries)
                history[key] = []
            else:
                history[key] = entries
            # Fix 68: light all-time W/L counting for My Status —
            # counts from now on (old signals show 0). Only the
            # USER's own result counts (sig["uid"]); the channel
            # copies banked below never count toward anyone's W/L.
            # Fix 69: DOJI counts as a draw (the reference profile
            # shows wins · losses · draws); the Checker accuracy
            # still excludes DOJI.
            try:
                if users_db is not None:
                    users_db.record_al_result(sig["uid"], outcome)
            except Exception:
                pass
        # Bank it in each channel this result was sent to (the owner,
        # 2026-11-29): a channel's own 5-signal summary fires at 5,
        # independently per channel — channel A hitting 5 sends a
        # summary while channel B at 3 sends nothing yet.
        for ch in extra:
            ch_entries = channel_history.get(str(ch)) or []
            if not isinstance(ch_entries, list):
                ch_entries = []
            ch_entries.append(entry)
            if len(ch_entries) >= _SUMMARY_SIGNALS:
                await _send_summary(bot, ch, ch_entries)
                channel_history[str(ch)] = []
            else:
                channel_history[str(ch)] = ch_entries
    _save_pending(db, still_pending)
    _save_history(db, history)
    _save_channel_history(db, channel_history)
    try:
        subs = users_db.get_auto_subscribers() if users_db else []
    except Exception:
        subs = []
    # Free Auto Live is 30 minutes a day (the owner, 2026-11-28):
    # one tick = one minute of being ON. A free user who hits the
    # limit is turned OFF (pending results cancelled) and told to
    # get Premium. Premium users and the owner (admin) are
    # unlimited. A DB error never turns anyone off — on error the
    # user is treated as premium.
    try:
        if users_db is not None:
            today_str = now.strftime("%Y-%m-%d")
            for _uid in sorted({uid for uid, _a in (subs or [])}):
                try:
                    _is_prem = (_uid in config.ADMIN_USER_IDS
                                or users_db.is_premium(_uid))
                except Exception:
                    _is_prem = True
                if _is_prem:
                    continue
                try:
                    _count = users_db.increment_usage(
                        _uid, "auto_live", today_str)
                except Exception:
                    continue
                if _count >= config.AUTO_LIVE_FREE_MINUTES:
                    try:
                        users_db.set_auto_signals(_uid, False)
                    except Exception:
                        pass
                    cancel_pending_for_user(db, _uid)
                    try:
                        from .handlers import _limit_text as _handlers_limit_text
                        _limit_msg = _handlers_limit_text()
                    except Exception:
                        _limit_msg = ("Your limit is reached for today. "
                                      "Get Premium for unlimited use.")
                    try:
                        await bot.send_message(chat_id=_uid, text=_limit_msg,
                                               parse_mode="HTML")
                    except Exception:
                        pass
                    logger.info("auto live: free user %s hit the %d-minute "
                                "daily limit", _uid,
                                config.AUTO_LIVE_FREE_MINUTES)
    except Exception as exc:
        logger.warning("auto live: daily-minutes check failed: %s", exc)
    for uid, asset in subs or []:
        if not asset:
            continue
        next_min = (now.replace(second=0, microsecond=0)
                    + timedelta(minutes=1))
        minute_key = next_min.strftime("%Y-%m-%d %H:%M")
        if any(s["uid"] == uid and s["asset"] == asset
               for s in still_pending):
            # One live signal at a time per market: the previous one
            # is still awaiting its result — do not stack signals.
            # (This also dedupes the same minute after a restart.)
            continue
        try:
            # Fix 31 (2026-11-30): 8 days of history, and the
            # history win rate must clear the user's picked %
            # (default 85) — on top of the 4-of-4 checks.
            try:
                min_wr = users_db.get_auto_min_wr(uid) / 100.0
            except Exception:
                min_wr = AUTO_LIVE_DEFAULT_MIN_WR
            direction, checks, n = ai_next_signal(
                db, asset, now=now, history_days=AUTO_LIVE_HISTORY_DAYS,
                min_history_wr=min_wr)
        except Exception as exc:
            logger.warning("auto live: analysis for %s failed: %s", asset, exc)
            continue
        if not direction:
            continue  # no signal this minute — the point of the filter
        # Fix 89 (2026-12-05): SHADOW MODE for the learned-score
        # gate — log only, NEVER block. _shadow_check never raises
        # (fail-open inside too); the extra try/except is belt and
        # braces so a shadow failure can never stop _send_signal.
        try:
            _shadow_check(db, asset, minute_key, direction, min_wr)
        except Exception as exc:
            logger.warning("auto live: shadow check failed (ignored): %s",
                           exc)
        try:
            mtg1 = users_db.get_auto_mtg1(uid)
        except Exception:
            mtg1 = False
        # Fix 73 (2026-12-03): record WHERE this signal went in the
        # pending record, so its result and summary go to exactly
        # those destinations — the DM (always) plus the channels
        # that had this asset selected at send time.
        extra = _extra_chats_for_asset(db, uid, asset)
        try:
            await _send_signal(bot, db, uid, asset, minute_key, direction,
                               now, mtg1=mtg1, extra_chats=extra)
        except Exception as exc:
            logger.warning("auto live: signal to %s failed: %s", uid, exc)
            continue
        still_pending.append({"uid": uid, "asset": asset,
                              "minute": minute_key, "direction": direction,
                              "mtg1": bool(mtg1), "dm": True,
                              "chats": list(extra)})
    _save_pending(db, still_pending)


def _extra_chats_for_asset(db, uid, asset):
    """Extra chats for one subscriber's signal/result for one asset:
    the owner's channels that are ON and have this asset selected
    (the owner, 2026-11-28). Admin-only — other users' signals never
    go to a channel. A channel that receives a result also banks it
    toward its own 5-signal summary (the owner, 2026-11-29)."""
    return signal_channels_for_asset(db, uid, asset)


async def auto_live_loop(bot, db, sleep=asyncio.sleep, now_fn=None,
                         max_ticks=None):
    """Background task, started from main.py post_init. Wakes just
    after each minute turns. `max_ticks` bounds the loop for tests
    (None = run forever)."""
    ticks = 0
    while max_ticks is None or ticks < max_ticks:
        ticks += 1
        try:
            await _auto_live_tick(bot, db, now_fn=now_fn)
        except Exception as exc:
            logger.warning("auto live: tick failed: %s", exc)
        now = now_fn() if now_fn else dhaka_now()
        await sleep(_tick_delay(now))
