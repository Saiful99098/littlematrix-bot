"""Standalone self-learning worker (Fix 71) — separate service.

Why this exists (2026-12-03): the bot learns by itself which
asset's which signal (HH:MM + direction) wins how often on past
data, and FS signals then use those learned scores together with
the past-data analysis. NO ML model, NO PC training — only
statistics (counting + scoring), running on Render.

- Runs as a Render Cron Job, ONCE daily after midnight Dhaka
  (schedule `0 18 * * *` = 18:00 UTC = 00:00 Dhaka), one pass
  then exits — see LEARNING_DEPLOY_STEPS.md in the project root.
  Memory 2 GB (the backfill worker proved 512 MB OOMs).
- NEVER logs into Quotex — it only reads candles from
  littlematrix-db and writes scores into it. Zero 429 risk.
  Needs only DATABASE_URL (no Telegram token, no Quotex creds).
- One pass, in order:
  1. 60-day rolling cleanup — delete candles older than 60 days
     (Dhaka dates). Win AND loss candles alike when old; NOTHING
     inside 60 days is touched, so win% can never be faked by
     deleting losses. Old fs_generated / auto_live_sent rows go
     too (their candles are gone, they can never be verified).
  2. Morning feedback — verify YESTERDAY'S generated FS lists
     and sent Auto Live signals against DB candles (M1 win, else
     MTG1 win on the T+1 candle, same direction — the checker's
     rule), and fold the live outcomes into the scores (60%
     live + 40% backtest). Fix 76 adds the third feedback
     source: Checker / Backtest Lab checked signals
     (checker_backtest_checked table). Checker rows carry their
     outcome already (judged at check time); Backtest Lab rows
     are pending future signals for a date, verified here
     against that date's candles once the day is complete —
     exactly like an fs_generated row. All three sources fold
     through the SAME accumulation and the SAME 60% live +
     40% backtest weighting. A slot whose combined score falls
     below its setting threshold is DELETED from scores (never
     its candles).
  3. Learn — for each setting (days 5/10/15/25/30 x thresholds
     70/80/85/90): per asset x minute x direction, the
     MTG1-aware win% over the window (Fix 65/66 logic, T+1 via
     LEAD in the same SQL query), recency-weighted (validation
     window = most recent days counts 70%, older selection
     window 30% — for 30 days that IS last-10-days 70% /
     prior-20-days 30%), validation-split like Fix 61 (learn on
     older days, verify on the most recent days — a slot failing
     validation is NOT stored), minimum 10 voting days (slots
     below that are not trusted, not stored — so the 5-day
     setting stores nothing by design: its window cannot reach
     10 voting days). Only passing slots are stored, one row
     per passing threshold.
  4. When scores exist, set the `learning_ready` DB flag — the
     main bot then uses the scores in FS, and the collector loop
     sends the admin the "Learning complete" message exactly
     once (see bot/learning.py).
- Fail -> resume (the owner, 2026-12-03): a progress checkpoint
  (DB state key `learning_checkpoint`) is saved after EACH
  (setting, asset) finishes. A transient failure retries that
  unit once after a short wait; if it fails again the run stops
  (exit 1) and the NEXT invocation resumes FROM the checkpoint
  — never from scratch. A day with NO data for an asset is NOT
  a failure — the asset was off then (e.g. real-market assets
  closed on weekends); that asset/setting is skipped and
  learning continues.

Usage:
    python -m bot.learning_worker      # one pass, then exits

Exit codes: 0 = pass done; 1 = run failed (checkpoint kept, the
next run resumes); 2 = config error (no DATABASE_URL).
"""
from __future__ import annotations

import argparse
import json
import logging
import sys
import time
from datetime import datetime, timedelta
from pathlib import Path

BASE_DIR = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(BASE_DIR))  # so `bot` imports work from any cwd

from bot import candles_db, learning  # noqa: E402
from bot.candles_db import DHAKA, dhaka_date_range_utc, utc_iso  # noqa: E402
from bot.signal_engine import (  # noqa: E402
    m1_win_rate_from_stats, split_validation_dates, validation_floor,
    win_rate_from_stats)
from collect_to_db import build_db  # noqa: E402

logging.basicConfig(
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
    level=logging.INFO,
)
logger = logging.getLogger("littlematrix.learning_worker")

# A transient per-unit failure retries once after this wait, so a
# resume happens well within the owner's 2-minute rule.
RETRY_WAIT_SECONDS = 30


def _next_minute(date_str, hhmm):
    """(date, hhmm) of the minute after (date_str, hhmm).
    23:59 rolls to the next day's 00:00."""
    hh, mm = int(hhmm[:2]), int(hhmm[3:5])
    base = datetime.strptime(date_str, "%Y-%m-%d") + timedelta(
        hours=hh, minutes=mm + 1)
    return base.strftime("%Y-%m-%d"), base.strftime("%H:%M")


def _verify_outcome(db, asset, date_str, hhmm, direction):
    """Morning-verify one generated/sent signal against DB
    candles. True = win, False = loss, None = skip (no candle
    for that minute, or a DOJI — neither a win nor a loss).
    M1 win = the T candle went the signal direction; M1 loss =
    check the T+1 candle, same direction = MTG1 win (the
    checker's rule); a missing or DOJI T+1 leaves the loss
    standing."""
    t = db.get_candle(asset, date_str, hhmm)
    if t is None:
        return None
    o, c = float(t["O"]), float(t["C"])
    if c == o:
        return None
    m1_win = (c > o) if direction == "CALL" else (c < o)
    if m1_win:
        return True
    n_date, n_hhmm = _next_minute(date_str, hhmm)
    t1 = db.get_candle(asset, n_date, n_hhmm)
    if t1 is None:
        return False
    o1, c1 = float(t1["O"]), float(t1["C"])
    if c1 == o1:
        return False
    return (c1 > o1) if direction == "CALL" else (c1 < o1)


def _load_checkpoint(db):
    """(setting_idx, asset_idx) to resume from, or (0, 0)."""
    try:
        raw = db.get_state(learning.KEY_CHECKPOINT, "") or ""
        data = json.loads(raw) if raw else {}
        return int(data.get("setting_idx", 0)), int(data.get("asset_idx", 0))
    except Exception:
        return 0, 0


def _save_checkpoint(db, setting_idx, asset_idx):
    try:
        db.set_state(learning.KEY_CHECKPOINT, json.dumps(
            {"setting_idx": setting_idx, "asset_idx": asset_idx}))
    except Exception as exc:
        logger.warning("learning-worker: checkpoint save failed: %s", exc)


def _clear_checkpoint(db):
    try:
        db.set_state(learning.KEY_CHECKPOINT, "")
    except Exception:
        pass


def _cleanup(db, today):
    """60-day rolling cleanup. Returns (candles_deleted, rows_pruned)."""
    cutoff = (datetime.strptime(today, "%Y-%m-%d").date()
              - timedelta(days=learning.RETENTION_DAYS)).isoformat()
    start_utc, _ = dhaka_date_range_utc(cutoff)
    deleted = db.delete_old_candles(utc_iso(start_utc))
    pruned = db.prune_old_generated(cutoff)
    # Fix 79: payout snapshots share the 60-day retention —
    # pruned here with the candles, same cutoff.
    snaps = db.prune_old_payout_snapshots(cutoff)
    logger.info("learning-worker: 60-day cleanup — %d candles older than "
                "%s deleted, %d old generated/sent rows pruned, "
                "%d old payout snapshots pruned",
                deleted, cutoff, pruned, snaps)
    return deleted, pruned


def _apply_feedback_to_slot(db, asset, minute, direction, wins, votes,
                            now_iso):
    """Fold verified live outcomes (wins of votes) for one slot
    into every stored score row of that slot: live_wins /
    live_votes accumulate, score = 60% live + 40% backtest
    (the row's mtg1_wr). A row whose combined score falls below
    its setting threshold is DELETED from scores (its candles
    are never touched). Returns (updated, deleted)."""
    rows = db.get_scores_for_slot(asset, minute, direction)
    if not rows:
        return 0, 0
    upserts, deleted = [], 0
    for setting, vals in rows.items():
        _score, _m1, mtg1_wr, sample_days, live_wins, live_votes = vals
        live_wins += wins
        live_votes += votes
        live_wr = live_wins / live_votes if live_votes else 0.0
        score = (learning.LIVE_WEIGHT * live_wr
                 + learning.BACKTEST_WEIGHT * mtg1_wr)
        _days, pct = learning.parse_setting(setting)
        if pct is not None and score < pct / 100.0:
            db.delete_learned_score(asset, minute, direction, setting)
            deleted += 1
            continue
        upserts.append({"asset": asset, "minute": minute,
                        "direction": direction, "setting": setting,
                        "m1_wr": vals[1], "mtg1_wr": mtg1_wr,
                        "score": score, "sample_days": sample_days,
                        "live_wins": live_wins, "live_votes": live_votes,
                        "updated_at": now_iso})
    if upserts:
        db.upsert_learned_scores(upserts)
    return len(upserts), deleted


def _verify_yesterday(db, yesterday, now_iso):
    """Morning feedback: verify yesterday's unverified FS lists
    and Auto Live signals, PLUS the Fix 76 Checker / Backtest
    Lab feedback rows. Returns {fs_checked, fs_wins,
    fs_losses, al_checked, al_wins, al_losses, cb_checked,
    cb_wins, cb_losses, slots_updated, slots_deleted}. Rows
    with no candle (asset off that day, or a gap the backfill
    has not filled yet) stay unverified — they are retried
    tomorrow, never counted as losses.

    Checker rows carry their outcome already (m1_win /
    mtg1_win stored at check time) — they fold straight in,
    whatever date they were checked on. Backtest Lab rows are
    pending (both NULL): the outcome is verified here against
    the candles of their check_date, but only once that day is
    complete (check_date < today — today is yesterday + 1);
    a row for a day still in progress stays unverified for
    the next run. All three sources accumulate into the SAME
    per-slot (wins, votes) and fold through the same
    _apply_feedback_to_slot (60% live + 40% backtest)."""
    stats = {"fs_checked": 0, "fs_wins": 0, "fs_losses": 0,
             "al_checked": 0, "al_wins": 0, "al_losses": 0,
             "cb_checked": 0, "cb_wins": 0, "cb_losses": 0,
             "slots_updated": 0, "slots_deleted": 0}
    today = (datetime.strptime(yesterday, "%Y-%m-%d").date()
             + timedelta(days=1)).isoformat()
    # Per-slot accumulation: {(asset, minute, direction): [wins, votes]}
    acc = {}

    def _accumulate(asset, minute, direction, outcome):
        if outcome is None:
            return False
        key = (asset, minute, direction)
        wins, votes = acc.get(key, (0, 0))
        acc[key] = (wins + (1 if outcome else 0), votes + 1)
        return True

    fs_rows = db.get_unverified_fs(yesterday)
    verified_fs = []
    for asset, minute, direction, _days, _pct in fs_rows:
        outcome = _verify_outcome(db, asset, yesterday, minute, direction)
        if _accumulate(asset, minute, direction, outcome):
            verified_fs.append((asset, minute, direction, _days, _pct))
            stats["fs_checked"] += 1
            if outcome:
                stats["fs_wins"] += 1
            else:
                stats["fs_losses"] += 1
    al_rows = db.get_unverified_auto_live(yesterday)
    verified_al = []
    for asset, minute, direction in al_rows:
        outcome = _verify_outcome(db, asset, yesterday, minute, direction)
        if _accumulate(asset, minute, direction, outcome):
            verified_al.append((asset, minute, direction))
            stats["al_checked"] += 1
            if outcome:
                stats["al_wins"] += 1
            else:
                stats["al_losses"] += 1
    # Fix 76: Checker / Backtest Lab feedback rows. Checker
    # rows already know their outcome (stored at check time);
    # backtest rows are pending and get verified here against
    # their check_date's candles (complete days only).
    cb_rows = db.get_unverified_checker_backtest()
    verified_cb = []
    for check_date, asset, minute, direction, source, m1_win, mtg1_win \
            in cb_rows:
        if m1_win is None:
            if check_date >= today:
                continue  # day still in progress — retry tomorrow
            outcome = _verify_outcome(
                db, asset, check_date, minute, direction)
        else:
            outcome = bool(m1_win == 1 or mtg1_win == 1)
        if _accumulate(asset, minute, direction, outcome):
            verified_cb.append(
                (check_date, asset, minute, direction, source))
            stats["cb_checked"] += 1
            if outcome:
                stats["cb_wins"] += 1
            else:
                stats["cb_losses"] += 1
    for (asset, minute, direction), (wins, votes) in acc.items():
        updated, deleted = _apply_feedback_to_slot(
            db, asset, minute, direction, wins, votes, now_iso)
        stats["slots_updated"] += updated
        stats["slots_deleted"] += deleted
    if verified_fs:
        db.mark_fs_verified(yesterday, verified_fs)
    if verified_al:
        db.mark_auto_live_verified(yesterday, verified_al)
    if verified_cb:
        db.mark_checker_backtest_verified(verified_cb)
    logger.info("learning-worker: feedback for %s — FS %d checked "
                "(%d win / %d loss), Auto Live %d checked (%d win / "
                "%d loss), Checker/Backtest %d checked (%d win / "
                "%d loss), %d slots updated, %d dropped",
                yesterday, stats["fs_checked"], stats["fs_wins"],
                stats["fs_losses"], stats["al_checked"], stats["al_wins"],
                stats["al_losses"], stats["cb_checked"], stats["cb_wins"],
                stats["cb_losses"], stats["slots_updated"],
                stats["slots_deleted"])
    return stats


def _learn_asset(db, asset, days, sel_stats, val_stats, val_floor,
                 validation_on, live_by_setting, now_iso):
    """Learn one asset for one day-window setting. Returns the
    rows upserted (list of dicts, for the caller to count).
    sel_stats / val_stats are the get_minute_stats_split outputs
    for this setting (validation = most recent days)."""
    sel = sel_stats.get(asset, {}) if sel_stats else {}
    val = val_stats.get(asset, {}) if val_stats else {}
    minutes = set(sel) | set(val)
    rows, keep = [], {}
    for hhmm in sorted(minutes):
        sel_st = sel.get(hhmm) or {}
        val_st = val.get(hhmm) or {}
        for direction in ("CALL", "PUT"):
            wr_sel, votes_sel = win_rate_from_stats(sel_st, direction)
            m1_sel, _ = m1_win_rate_from_stats(sel_st, direction)
            if validation_on:
                wr_val, votes_val = win_rate_from_stats(val_st, direction)
                m1_val, _ = m1_win_rate_from_stats(val_st, direction)
            else:
                wr_val, votes_val = wr_sel, 0
                m1_val = m1_sel
            if wr_sel is None or m1_sel is None:
                continue
            sample = votes_sel + votes_val
            if sample < learning.MIN_SAMPLE_DAYS:
                continue
            if validation_on:
                # No validation evidence (all DOJI/missing in the
                # recent window) is NOT a pass — the slot is not
                # trusted without recent proof.
                if votes_val < 1 or wr_val is None or m1_val is None:
                    continue
            # Recency weighting: the validation (most recent)
            # window counts 70%, the older selection window 30%.
            if validation_on:
                mtg1_wr = (learning.RECENCY_RECENT_WEIGHT * wr_val
                           + learning.RECENCY_PRIOR_WEIGHT * wr_sel)
                m1_wr = (learning.RECENCY_RECENT_WEIGHT * m1_val
                         + learning.RECENCY_PRIOR_WEIGHT * m1_sel)
            else:
                mtg1_wr, m1_wr = wr_sel, m1_sel
            # Fix 66 two gates, per threshold: direct = M1 sel
            # >= typed% AND M1 val >= the validation floor;
            # recovery = MTG1 sel >= typed% AND M1 sel >=
            # max(typed%-20, 60%) AND MTG1 val >= floor AND M1
            # val >= the same recovery floor. An MTG1-only pass
            # WITHOUT the M1 floors is the Fix 65 noise flood
            # (253 slots pass both gates vs 23 M1-only) — NOT
            # stored. Without validation (< 6 days) the val
            # numbers ARE the sel numbers, so the same code
            # applies with the floor checks folded in.
            for pct in learning.LEARNING_THRESHOLDS:
                thr = pct / 100.0
                rec_floor = max(pct - 20, 60) / 100.0
                if validation_on:
                    direct = (m1_sel >= thr and m1_val >= val_floor)
                    recovery = (wr_sel >= thr and m1_sel >= rec_floor
                                and wr_val >= val_floor
                                and m1_val >= rec_floor)
                else:
                    direct = (m1_sel >= thr)
                    recovery = (wr_sel >= thr and m1_sel >= rec_floor)
                if not (direct or recovery):
                    continue
                setting = learning.setting_str(days, pct)
                live_wins, live_votes = live_by_setting.get(
                    (asset, hhmm, direction, setting), (0, 0))
                if live_votes:
                    live_wr = live_wins / live_votes
                    score = (learning.LIVE_WEIGHT * live_wr
                             + learning.BACKTEST_WEIGHT * mtg1_wr)
                else:
                    score = mtg1_wr
                rows.append({"asset": asset, "minute": hhmm,
                             "direction": direction, "setting": setting,
                             "m1_wr": m1_wr, "mtg1_wr": mtg1_wr,
                             "score": score, "sample_days": sample,
                             "live_wins": live_wins,
                             "live_votes": live_votes,
                             "updated_at": now_iso})
                keep.setdefault(setting, set()).add((hhmm, direction))
    if rows:
        db.upsert_learned_scores(rows)
    # Slots that stopped passing the gates leave the score
    # table (scores only — their candles are never deleted).
    for pct in learning.LEARNING_THRESHOLDS:
        setting = learning.setting_str(days, pct)
        db.delete_learned_scores(asset, setting,
                                 keep_keys=keep.get(setting, set()))
    return rows


def _learn_setting(db, days, setting_idx, today, assets, start_idx, on_unit,
                   fault, attempts, sleep, now_iso):
    """Learn one day-window setting over all assets (one
    get_minute_stats_split query for both windows, all assets).
    Assets before start_idx are already done (checkpoint resume)
    and are skipped — never reworked. The checkpoint is saved
    after EACH asset finishes, so a failure resumes from the
    failed asset, never from scratch. Returns (assets_done,
    rows_upserted). A per-asset failure retries once after
    RETRY_WAIT_SECONDS; a second failure aborts the run (the
    checkpoint still points at the failed asset, so the next
    invocation resumes there)."""
    dates = db.recent_completed_dates(days, today)
    if len(dates) < 2:
        logger.info("learning-worker: setting %dd — only %d completed "
                    "date(s), skipping (not a failure)", days, len(dates))
        return 0, 0
    sel_dates, val_dates = split_validation_dates(dates)
    validation_on = bool(val_dates)
    val_floor = (validation_floor(len(dates)) if validation_on else None)
    if validation_on:
        sel_stats, val_stats = db.get_minute_stats_split(
            assets, sel_dates, val_dates)
    else:
        sel_stats = db.get_minute_stats(assets, dates)
        val_stats = None
    settings = [learning.setting_str(days, p)
                for p in learning.LEARNING_THRESHOLDS]
    live_by_setting = db.get_learned_live(settings)
    done, rows_upserted = 0, 0
    for ai in range(start_idx, len(assets)):
        asset = assets[ai]
        try:
            n_rows = _attempt_unit(db, asset, days, sel_stats, val_stats,
                                   val_floor, validation_on, live_by_setting,
                                   now_iso, fault, attempts)
        except Exception as exc:
            logger.warning("learning-worker: %dd %s failed: %s — "
                           "retrying once in %ds", days, asset, exc,
                           RETRY_WAIT_SECONDS)
            sleep(RETRY_WAIT_SECONDS)
            try:
                n_rows = _attempt_unit(db, asset, days, sel_stats,
                                       val_stats, val_floor, validation_on,
                                       live_by_setting, now_iso, fault,
                                       attempts)
            except Exception as exc2:
                logger.warning("learning-worker: %dd %s failed again: "
                               "%s — stopping, checkpoint kept",
                               days, asset, exc2)
                raise
        done += 1
        rows_upserted += n_rows
        # Checkpoint AFTER this asset finishes (fail -> resume).
        _save_checkpoint(db, setting_idx, ai + 1)
        if on_unit is not None:
            on_unit(days, ai, asset)
    return done, rows_upserted


def _attempt_unit(db, asset, days, sel_stats, val_stats, val_floor,
                  validation_on, live_by_setting, now_iso, fault, attempts):
    """One (setting, asset) learn unit. Returns the rows stored.
    `fault` is a TEST hook: a set of (days, asset) keys that raise
    once on their first attempt (then succeed) — production
    passes None."""
    key = (days, asset)
    if fault is not None and key in fault and attempts.get(key, 0) == 0:
        attempts[key] = 1
        raise RuntimeError("injected fault (test hook)")
    return len(_learn_asset(db, asset, days, sel_stats, val_stats,
                            val_floor, validation_on, live_by_setting,
                            now_iso))


def run(db, now=None, sleep=None, fault=None, on_unit=None):
    """One learning pass. Returns a stats dict. Raises on an
    unrecoverable per-asset failure (the checkpoint is kept, so
    the next invocation resumes from the failed unit)."""
    now = now or datetime.now(DHAKA)
    today = now.strftime("%Y-%m-%d")
    now_iso = now.strftime("%Y-%m-%d %H:%M:%S")
    sleep = sleep or time.sleep
    fault = fault if fault is not None else set()
    attempts = {}
    db.ensure_learning_tables()
    logger.info("learning-worker: starting — backend=%s, today=%s",
                db.backend, today)

    deleted, pruned = _cleanup(db, today)

    yesterday = (datetime.strptime(today, "%Y-%m-%d").date()
                 - timedelta(days=1)).isoformat()
    feedback = _verify_yesterday(db, yesterday, now_iso)

    assets = db.get_assets()
    ck_setting, ck_asset = _load_checkpoint(db)
    total_rows = 0
    assets_done = 0
    for si, days in enumerate(learning.LEARNING_DAYS):
        if si < ck_setting:
            continue
        start_idx = ck_asset if si == ck_setting else 0
        n, rows = _learn_setting(db, days, si, today, assets, start_idx,
                                 on_unit, fault, attempts, sleep, now_iso)
        assets_done += n
        total_rows += rows
        _save_checkpoint(db, si + 1, 0)
    slots = db.count_learned_slots()
    db.set_state(learning.KEY_LAST_RUN, now_iso)
    db.set_state(learning.KEY_SLOTS, str(slots))
    if slots > 0:
        db.set_state(learning.KEY_READY, "true")
        logger.info("learning-worker: done — %d slots learned, "
                    "%d assets processed, %d candles deleted, "
                    "feedback %s",
                    slots, assets_done, deleted, feedback)
    else:
        logger.warning("learning-worker: done but 0 slots learned — "
                       "learning_ready NOT set (FS keeps the old logic)")
    _clear_checkpoint(db)
    return {"slots": slots, "assets_done": assets_done,
            "candles_deleted": deleted, "rows_pruned": pruned,
            "feedback": feedback, "total_rows": total_rows}


def main(argv=None):
    parser = argparse.ArgumentParser(
        description="Standalone self-learning worker — learns which "
                    "asset/minute/direction wins on past data and "
                    "writes scores into the DB (one pass, then exits).")
    args = parser.parse_args(argv)
    try:
        db = build_db()
    except RuntimeError as exc:
        print(f"ERROR: {exc}")
        return 2
    except Exception as exc:
        print("ERROR: Could not connect to the database.")
        print("Check the DATABASE_URL (Render Dashboard -> "
              "littlematrix-db -> Info -> External Database URL).")
        print(f"Database error: {exc}")
        return 2
    logger.info("learning-worker: starting — backend=%s", db.backend)
    try:
        stats = run(db)
    except Exception as exc:
        logger.warning("learning-worker: run failed: %s", exc)
        return 1
    finally:
        try:
            db.close()
        except Exception:
            pass
    logger.info("learning-worker: done — %d slots", stats["slots"])
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
