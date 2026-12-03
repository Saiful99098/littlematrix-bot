"""Self-learning support (Fix 71, the owner, 2026-12-03).

The bot learns by itself which asset's which signal (HH:MM +
direction) wins how often on past data — statistics only
(counting + scoring), NO ML model, NO PC training. The nightly
worker (bot/learning_worker.py) computes the scores into the
`learned_scores` table; the FS generator only READS that table
when signalling.

Shared by the worker, the FS handler and the collector loop so
the setting names, state keys and the score-lookup rule live in
exactly one place.

Settings: the worker learns one score row per (asset, minute,
direction, setting) where setting = the (days, threshold) combo
the score was computed for, e.g. "30d_80p". FS looks up the row
matching the user's chosen days/% — exact match first, else the
largest stored days <= chosen days with the largest stored
threshold <= chosen %.
"""
from __future__ import annotations

import logging

logger = logging.getLogger("littlematrix.learning")

# Learning settings (the owner, 2026-12-03): the worker learns
# these day windows x win% thresholds. A slot is stored only
# when it passes the gates for that setting (see
# learning_worker.learn_setting).
LEARNING_DAYS = (5, 10, 15, 25, 30)
LEARNING_THRESHOLDS = (70, 80, 85, 90)

# Minimum voting days for a slot to be trusted/stored. A slot
# with fewer voting days is not stored. Consequence, stated
# plainly: the 5-day setting can never reach 10 voting days, so
# it stores nothing by design — FS lookups for days=5 fall back
# to the old logic (see resolve_setting / learned_scores_for).
MIN_SAMPLE_DAYS = 10

# Recency weighting inside one setting window: the validation
# window (the most recent days, Fix 61 split) counts 70%, the
# older selection window 30%. For the 30-day setting the
# validation window IS the last 10 days, so this is exactly
# "last 10 days 70%, prior 20 days 30%".
RECENCY_RECENT_WEIGHT = 0.7
RECENCY_PRIOR_WEIGHT = 0.3

# Live feedback (morning auto-verify of yesterday's generated
# lists) is more trustworthy than backtest: combined score =
# 60% live + 40% backtest.
LIVE_WEIGHT = 0.6
BACKTEST_WEIGHT = 0.4

# The candle DB keeps only the recent 60 days (the worker
# deletes older candles every run).
RETENTION_DAYS = 60

# DB state keys (collector_state, the bot's existing state-key
# pattern, e.g. live_stream_flow / bot_on_free).
KEY_READY = "learning_ready"          # "true" once the first run stored scores
KEY_ENABLED = "learning_enabled"      # "true" (default) / "false" — admin toggle
KEY_LAST_RUN = "learning_last_run"    # ISO timestamp of the last run
KEY_SLOTS = "learning_slots"          # how many score rows are stored
KEY_NOTIFIED = "learning_notified_at"  # last_run value the admin was told about
KEY_CHECKPOINT = "learning_checkpoint"  # {"setting_idx": i, "asset_idx": j}


def setting_str(days, pct):
    """Setting key for one (days, threshold) combo, e.g. "30d_80p"."""
    return f"{int(days)}d_{int(pct)}p"


def parse_setting(setting):
    """(days, threshold) from a setting key, or (None, None)."""
    try:
        d, p = setting.split("d_", 1)
        return int(d), int(p.rstrip("p"))
    except (ValueError, AttributeError):
        return None, None


def resolve_setting(days, pct):
    """Candidate setting keys for a user's (days, pct), best
    first: largest stored days <= chosen days, then largest
    stored threshold <= chosen %. The FS lookup tries them in
    this order and takes the first row it finds."""
    out = []
    for d in sorted((x for x in LEARNING_DAYS if x <= days), reverse=True):
        for p in sorted((x for x in LEARNING_THRESHOLDS if x <= pct),
                        reverse=True):
            out.append(setting_str(d, p))
    return out


def is_learning_ready(db):
    """True once a learning run has stored scores."""
    try:
        return db.get_state(KEY_READY, "") == "true"
    except Exception:
        return False


def is_learning_enabled(db):
    """Admin toggle (default ON). When OFF, FS ignores scores
    even when learning is ready — the admin's revert switch."""
    try:
        return db.get_state(KEY_ENABLED, "true") != "false"
    except Exception:
        return True


def is_learning_active(db):
    """Scores are used only when learning is ready AND enabled."""
    return is_learning_ready(db) and is_learning_enabled(db)


def learning_status(db):
    """(ready, enabled, last_run, slots) for Bot Status / the
    admin dashboard. Never raises — a DB error reports
    not-ready."""
    try:
        ready = db.get_state(KEY_READY, "") == "true"
        enabled = db.get_state(KEY_ENABLED, "true") != "false"
        last_run = db.get_state(KEY_LAST_RUN, "") or ""
        try:
            slots = int(db.get_state(KEY_SLOTS, "0") or 0)
        except ValueError:
            slots = 0
        return ready, enabled, last_run, slots
    except Exception:
        return False, True, "", 0


def learned_scores_for(db, signals, days, pct):
    """Learned scores for FS signals: {(asset, hhmm, direction):
    score} for the signals that have a stored row, best resolved
    setting first (see resolve_setting). One indexed query —
    the FS generation budget (10-20 s) must not grow, so this
    never runs per-signal queries. Returns {} when learning is
    not active or nothing matches (the caller then ranks exactly
    as before). Never raises — a lookup failure falls back to
    the old logic."""
    if not signals or not is_learning_active(db):
        return {}
    try:
        keys = {(s["asset"], s["hhmm"], s["direction"])
                for s in signals
                if s.get("asset") and s.get("hhmm") and s.get("direction")}
        if not keys:
            return {}
        settings = resolve_setting(days, pct)
        if not settings:
            return {}
        rows = db.get_learned_scores(sorted(keys), settings)
        # rows: {(asset, minute, direction, setting): (score, ...)}
        # Pick, per signal, the best resolved setting that has a
        # row (settings are already best-first).
        rank = {s: i for i, s in enumerate(settings)}
        out = {}
        for (asset, minute, direction, setting), vals in rows.items():
            key = (asset, minute, direction)
            cur = out.get(key)
            if cur is None or rank[setting] < rank[cur[1]]:
                out[key] = (vals[0], setting)
        return {k: v[0] for k, v in out.items()}
    except Exception as exc:
        logger.warning("learning: score lookup failed, old logic: %s", exc)
        return {}


async def check_and_notify_learning_complete(bot, db):
    """Send the admin the "Learning complete" message EXACTLY
    ONCE per completed run. Cheap: two state reads; sends only
    when learning_last_run changed since learning_notified_at.
    Called from the collector loop (every 30 min) — never from
    a per-message path. Never raises (a send failure must not
    break the collector loop); a failed send leaves the marker
    unset so the next cycle retries it."""
    if bot is None:
        return False
    try:
        ready, _enabled, last_run, slots = learning_status(db)
        if not ready or not last_run:
            return False
        notified = db.get_state(KEY_NOTIFIED, "") or ""
        if notified == last_run:
            return False
        try:
            avg = db.average_learned_score()
        except Exception:
            avg = None
        avg_txt = f"{avg:.1%}" if avg is not None else "—"
        text = (f"Learning complete — {slots} slots learned, "
                f"overall win rate {avg_txt}.\n"
                f"Last run: {last_run}.\n"
                "Futures Signals now use the learned scores "
                "together with the past-data analysis.")
        from bot import config
        sent = False
        for admin_id in sorted(config.ADMIN_USER_IDS):
            try:
                await bot.send_message(chat_id=admin_id, text=text)
                sent = True
            except Exception as exc:
                logger.warning("learning: admin notify failed: %s", exc)
        if sent:
            db.set_state(KEY_NOTIFIED, last_run)
        return sent
    except Exception as exc:
        logger.warning("learning: notify check failed: %s", exc)
        return False
