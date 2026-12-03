"""Fix 71 (the owner, 2026-12-03 10:02, URGENT): SELF-LEARNING
SYSTEM — the bot learns by itself which asset's which signal
(HH:MM + direction) wins how often on past data. NO ML model,
NO PC training — only statistics (counting + scoring), in a
separate nightly worker on Render.

(a) learned score correct (M1+MTG1 win%, recency weighting,
    validation split) — verified against an INDEPENDENT
    recomputation from raw candles, not the worker's own SQL;
(b) min-sample rule (under 10 voting days: not stored);
(c) 60-day cleanup (61-day-old candles deleted, within-60-days
    kept; win AND loss candles both kept — a losing candle
    inside 60 days survives);
(d) fail-resume checkpoint (fail mid-way -> resumes from the
    checkpoint, no rework of finished assets; plus the
    once-only retry);
(e) missing data = skip, not fail (gapped asset still learns
    its good slots);
(f) flag OFF -> FS runs the OLD logic (no score read);
(g) flag ON -> score-based signals appear (a boosted slot
    ranks first in the real handler path; the generated list
    is stored for the morning verifier);
(h) admin learning-complete message sent exactly once.
Plus the Postgres-vs-SQLite SQL audit (no bare SUM(boolean))
and the 4-mode-button tests (the owner, 2026-12-03 10:05 —
ONLY the 4 FS mode buttons: OTC / BLACKOUT / WHITEOUT /
REAL MARKET FS; asset / days / % / Generate are untouched):
(i) each mode-button callback is answered immediately (before
    any edit);
(ii) the asset/days picker appears immediately after the click
    (before any heavy work runs — a fresh cache renders with
    the DB method raising; a stale cache renders first and
    refills in the background; the empty-cache first click
    fetches once off-loop).

Run: .venv-test/bin/python tests/test_fix_71.py
"""
import asyncio
import inspect
import json
import re
import sys
import time
from datetime import datetime, timedelta
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
sys.path.insert(0, str(Path(__file__).resolve().parent))

from test_fixes_13_21 import _tmp_db
from test_fix_61 import (
    _history_dates, _insert_window_days, _otc_force, _parse_code_lines,
    _run_mode, _seed_backtest_db,
)
from test_fix_65 import _ASSETS, _UD_OTC_30
from test_limits_premium import _setup_users
from test_multiselect import (
    FakeBot, FakeContext, FakeQuery, FakeUpdate, _drive, _setup,
)
from tests.synthetic_data import force_candle, make_day, to_raw

from bot import config as config_mod
from bot import database
from bot import handlers
from bot import learning
from bot import learning_worker
from bot.candles_db import DHAKA
from bot.collector import rows_from_raw
from bot.signal_engine import (
    cross_asset_filter, split_validation_dates, validation_floor,
)

_TODAY = datetime.now(DHAKA).date()


def _next_minute(date_str, hhmm):
    """(date, hhmm) of the minute after (date_str, hhmm)."""
    return learning_worker._next_minute(date_str, hhmm)


def _slot_rates(db, asset, hhmm, direction, dates):
    """(m1_wr, mtg1_wr, votes) for one slot over `dates`,
    computed from RAW candles — INDEPENDENT of the worker's
    SQL aggregation. M1 win = the T candle goes the direction;
    M1 loss -> the T+1 candle, same direction = MTG1 win.
    DOJI / missing T = no vote. T+1 must be EXACTLY the next
    minute (a gap day's next existing candle never counts —
    the same rule as the SQL LEAD's n_ts = ts + 60 s)."""
    m1_wins = mtg_wins = votes = 0
    for ds in dates:
        t = db.get_candle(asset, ds, hhmm)
        if t is None or t["C"] == t["O"]:
            continue
        votes += 1
        m1_win = ((t["C"] > t["O"]) if direction == "CALL"
                  else (t["C"] < t["O"]))
        if m1_win:
            m1_wins += 1
            mtg_wins += 1
        else:
            n_date, n_hhmm = _next_minute(ds, hhmm)
            t1 = db.get_candle(asset, n_date, n_hhmm)
            if t1 is not None and t1["C"] != t1["O"]:
                if ((t1["C"] > t1["O"]) if direction == "CALL"
                        else (t1["C"] < t1["O"])):
                    mtg_wins += 1
    if votes == 0:
        return None, None, 0
    return m1_wins / votes, mtg_wins / votes, votes


def _fixture_db():
    """8 assets x 30 days (Fix 61 backtest DB, TRUE + LUCKY
    minutes) + a 5-day-only asset (min-sample) + a 20-of-30-day
    gapped asset (missing data) + old/recent candles for the
    cleanup test. Returns (db, tmp, dates, assets)."""
    dates = _history_dates(30)
    db, tmp = _tmp_db()
    _seed_backtest_db(db, _ASSETS, dates)
    # SHORT: only the last 5 days, forced CALL at 00:00 every
    # day — 5 voting days < MIN_SAMPLE_DAYS 10, never stored.
    _insert_window_days(db, "SHORT_otc", dates[-5:],
                        _otc_force(0, range(8)), seed_base=5000,
                        end="07:59")
    # GAPPED: 20 of 30 days (di 10..19 missing — like a
    # real-market asset closed on weekends), forced CALL at
    # 00:00 on every present day — 20 voting days, learnable.
    gapped_dates = dates[:10] + dates[20:]
    _insert_window_days(db, "GAPPED_otc", gapped_dates,
                        _otc_force(0, range(8)), seed_base=6000,
                        end="07:59")
    # Cleanup: 61 days ago (one WIN candle, one LOSS candle)
    # and a losing candle 5 days ago + one exactly 60 days ago
    # (boundary: kept).
    old_date = (_TODAY - timedelta(days=61)).isoformat()
    day = make_day("AAA0_otc", old_date, seed=7000)
    force_candle(day, "00:00", "CALL")
    force_candle(day, "00:01", "PUT")
    db.insert_candles("AAA0_otc", rows_from_raw(to_raw(day)))
    recent_loss = (_TODAY - timedelta(days=5)).isoformat()
    day = make_day("AAA0_otc", recent_loss, seed=7001)
    force_candle(day, "03:33", "PUT")
    db.insert_candles("AAA0_otc", rows_from_raw(to_raw(day)))
    boundary = (_TODAY - timedelta(days=60)).isoformat()
    day = make_day("AAA0_otc", boundary, seed=7002)
    force_candle(day, "04:44", "CALL")
    db.insert_candles("AAA0_otc", rows_from_raw(to_raw(day)))
    return db, tmp, dates, list(_ASSETS) + ["SHORT_otc", "GAPPED_otc"]


def _run_worker(db, **kwargs):
    """One worker pass with no waiting (sleep is a no-op)."""
    kwargs.setdefault("sleep", lambda s: None)
    return learning_worker.run(db, **kwargs)


def test_a_learned_score_correct():
    """(a) Every stored 30d_80p row matches the independent
    raw-candle recomputation (M1 + MTG1 win%, recency-weighted
    70% validation / 30% selection, score = MTG1 win% with no
    live votes yet) AND passes the two gates (direct or
    recovery) with >= 10 voting days. The weighted value is
    checked against the PLAIN 30-day average too — they must
    differ on at least one TRUE slot, proving the weighting
    is really applied."""
    db, tmp, dates, assets = _fixture_db()
    try:
        stats = _run_worker(db)
        assert stats["slots"] > 0, stats
        sel_dates, val_dates = split_validation_dates(dates)
        floor = validation_floor(len(dates))
        assert floor == 0.70, floor  # 20-30 days -> 70%
        # All stored 30d_80p rows: get_learned_live gives the
        # keys of every stored row for the setting (one cheap
        # query), then the indexed lookup fetches the values.
        live_80 = db.get_learned_live(["30d_80p"])
        assert live_80, "no 30d_80p rows stored"
        keys_80 = sorted((a, m, d) for (a, m, d, _s) in live_80)
        got = db.get_learned_scores(keys_80, ["30d_80p"])
        assert got, "no 30d_80p rows stored"
        checked = 0
        weighted_differs = False
        for (asset, minute, direction, _s), vals in got.items():
            score, m1_wr, mtg1_wr, sample_days, lw, lv = vals
            m1_sel, mtg_sel, v_sel = _slot_rates(
                db, asset, minute, direction, sel_dates)
            m1_val, mtg_val, v_val = _slot_rates(
                db, asset, minute, direction, val_dates)
            assert m1_sel is not None and m1_val is not None, \
                (asset, minute, direction)
            exp_m1 = (learning.RECENCY_RECENT_WEIGHT * m1_val
                      + learning.RECENCY_PRIOR_WEIGHT * m1_sel)
            exp_mtg = (learning.RECENCY_RECENT_WEIGHT * mtg_val
                       + learning.RECENCY_PRIOR_WEIGHT * mtg_sel)
            assert abs(m1_wr - exp_m1) < 1e-9, \
                (asset, minute, direction, m1_wr, exp_m1)
            assert abs(mtg1_wr - exp_mtg) < 1e-9, \
                (asset, minute, direction, mtg1_wr, exp_mtg)
            assert abs(score - exp_mtg) < 1e-9, \
                (asset, minute, direction, score, exp_mtg)
            assert sample_days == v_sel + v_val, \
                (asset, minute, direction, sample_days, v_sel, v_val)
            assert sample_days >= learning.MIN_SAMPLE_DAYS, \
                (asset, minute, direction, sample_days)
            assert (lw, lv) == (0, 0), (asset, minute, direction, lw, lv)
            # The gates (Fix 66): direct OR recovery.
            direct = (m1_sel >= 0.80 and m1_val >= floor)
            recovery = (mtg_sel >= 0.80 and m1_sel >= 0.60
                        and mtg_val >= floor and m1_val >= 0.60)
            assert direct or recovery, \
                (asset, minute, direction, m1_sel, m1_val,
                 mtg_sel, mtg_val)
            # Recency weighting really applied: weighted != plain.
            m1_all, mtg_all, _v = _slot_rates(
                db, asset, minute, direction, dates)
            if abs(exp_mtg - mtg_all) > 1e-9:
                weighted_differs = True
            checked += 1
        assert checked == len(got), (checked, len(got))
        assert weighted_differs, \
            "no stored row differs from the plain 30-day average"
        # A known TRUE slot is stored: AAA0 00:00 CALL (M1 sel
        # 16/20 = 80%, M1 val 9/10 = 90% -> direct gate).
        key = ("AAA0_otc", "00:00", "CALL", "30d_80p")
        assert key in got, f"TRUE slot not stored: {key}"
        print(f"  {checked} stored 30d_80p rows verified vs raw candles; "
              f"TRUE slot stored; weighting differs from plain avg")
        print("  (a) PASS")
    finally:
        db.close()
        tmp.cleanup()


def test_b_min_sample_rule():
    """(b) SHORT_otc (5 voting days < 10) stores NOTHING, and
    the 5-day setting stores nothing at all by design (its
    window cannot reach 10 voting days)."""
    db, tmp, dates, assets = _fixture_db()
    try:
        _run_worker(db)
        assert db.get_scores_for_slot("SHORT_otc", "00:00", "CALL") == {}, \
            "SHORT slot stored despite 5 < 10 voting days"
        assert db.get_learned_live(
            [learning.setting_str(5, p)
             for p in learning.LEARNING_THRESHOLDS]) == {}, \
            "5-day setting stored rows despite < 10 voting days"
        print("  SHORT 5-day slot not stored; 5d setting empty by design")
        print("  (b) PASS")
    finally:
        db.close()
        tmp.cleanup()


def test_c_60_day_cleanup():
    """(c) 61-day-old candles (one WIN, one LOSS) are deleted;
    the losing candle 5 days ago SURVIVES (win AND loss candles
    both stay inside 60 days) and the exactly-60-day-old candle
    survives (boundary: kept)."""
    db, tmp, dates, assets = _fixture_db()
    try:
        old_date = (_TODAY - timedelta(days=61)).isoformat()
        recent_loss = (_TODAY - timedelta(days=5)).isoformat()
        boundary = (_TODAY - timedelta(days=60)).isoformat()
        assert db.get_candle("AAA0_otc", old_date, "00:00") is not None
        assert db.get_candle("AAA0_otc", old_date, "00:01") is not None
        stats = _run_worker(db)
        assert stats["candles_deleted"] >= 2, stats
        assert db.get_candle("AAA0_otc", old_date, "00:00") is None, \
            "61-day-old WIN candle survived"
        assert db.get_candle("AAA0_otc", old_date, "00:01") is None, \
            "61-day-old LOSS candle survived"
        loser = db.get_candle("AAA0_otc", recent_loss, "03:33")
        assert loser is not None and loser["C"] < loser["O"], \
            "losing candle inside 60 days was deleted"
        assert db.get_candle("AAA0_otc", boundary, "04:44") is not None, \
            "exactly-60-day-old candle deleted (boundary must be kept)"
        print(f"  {stats['candles_deleted']} old candles deleted; "
              "recent loss + 60-day boundary kept")
        print("  (c) PASS")
    finally:
        db.close()
        tmp.cleanup()


def test_d_fail_resume_checkpoint():
    """(d) Fail mid-way -> the run stops with the checkpoint
    pointing AT the failed unit; the next run resumes FROM
    there — settings 0-3 and asset 0 of setting 4 are NOT
    reworked. Plus the once-only retry: a fault that fires
    once is retried and the run completes."""
    db, tmp, dates, assets = _fixture_db()
    real_learn = None
    try:
        # Retry path first: a fault that fires ONCE on (30d,
        # AAA0) is retried and the run completes.
        stats = _run_worker(db, fault={(30, "AAA0_otc")})
        assert stats["slots"] > 0, stats
        assert ("AAA0_otc", "00:00", "CALL", "30d_80p") in \
            db.get_learned_scores(
                [("AAA0_otc", "00:00", "CALL")], ["30d_80p"]), \
            "retried asset did not learn"
        print("  once-only fault retried, run completed")
        # Persistent failure inside setting 4 (30d), asset 1.
        real_learn = learning_worker._learn_asset

        def _fail(db_, asset, days, *a, **k):
            if days == 30 and asset == assets[1]:
                raise RuntimeError("injected persistent failure")
            return real_learn(db_, asset, days, *a, **k)

        learning_worker._learn_asset = _fail
        try:
            _run_worker(db)
            raise AssertionError("run should have failed")
        except RuntimeError as exc:
            assert "persistent failure" in str(exc), exc
        ck = json.loads(db.get_state(learning.KEY_CHECKPOINT, "") or "{}")
        assert ck == {"setting_idx": 4, "asset_idx": 1}, ck
        # Restore the real learn BEFORE resuming — otherwise the
        # resume run would hit the same injected failure.
        learning_worker._learn_asset = real_learn
        # Resume: only setting 4 from asset 1 is reworked.
        seen = []
        stats2 = _run_worker(
            db, on_unit=lambda days, ai, asset: seen.append((days, ai)))
        assert stats2["slots"] > 0, stats2
        assert all(d == 30 for d, _ai in seen), seen
        assert all(ai >= 1 for _d, ai in seen), seen
        assert (30, 0) not in seen, seen
        assert db.get_state(learning.KEY_CHECKPOINT, "") in ("", "{}"), \
            db.get_state(learning.KEY_CHECKPOINT, "")
        assert learning.is_learning_ready(db) is True
        print(f"  checkpoint (4,1) resumed; {len(seen)} units reworked, "
              "none before the failure; checkpoint cleared")
        print("  (d) PASS")
    finally:
        if real_learn is not None:
            learning_worker._learn_asset = real_learn
        db.close()
        tmp.cleanup()


def test_e_missing_data_skip_not_fail():
    """(e) A day with NO data for an asset is NOT a failure:
    GAPPED_otc (20 of 30 days present) learns its good slots,
    and the whole run completes. Its 00:00 CALL slot (CALL on
    every present day) is stored at 30d_80p."""
    db, tmp, dates, assets = _fixture_db()
    try:
        stats = _run_worker(db)
        assert stats["slots"] > 0, stats
        got = db.get_learned_scores(
            [("GAPPED_otc", "00:00", "CALL")], ["30d_80p"])
        assert ("GAPPED_otc", "00:00", "CALL", "30d_80p") in got, got
        print("  gapped asset learned its 00:00 CALL slot; run completed")
        print("  (e) PASS")
    finally:
        db.close()
        tmp.cleanup()


def test_f_flag_off_old_logic():
    """(f) Flag OFF -> FS runs the OLD logic: with learning
    ready but the admin toggle OFF, _learn_annotate stamps
    NOTHING, and cross_asset_filter orders exactly as without
    scores. Same with learning not ready at all."""
    db, tmp, dates, assets = _fixture_db()
    try:
        sigs = [
            {"asset": "AAA0_otc", "hhmm": "00:00", "direction": "CALL",
             "win_rate": 0.82, "strength": 0.9},
            {"asset": "AAA1_otc", "hhmm": "00:06", "direction": "CALL",
             "win_rate": 0.91, "strength": 0.9},
        ]
        # A score exists for the LOWER win-rate slot — it must
        # NOT move when the flag is OFF.
        db.upsert_learned_scores([{
            "asset": "AAA0_otc", "minute": "00:00", "direction": "CALL",
            "setting": "30d_80p", "m1_wr": 0.85, "mtg1_wr": 0.95,
            "score": 0.95, "sample_days": 30, "live_wins": 0,
            "live_votes": 0, "updated_at": "2026-12-03 00:00:00"}])
        db.set_state(learning.KEY_READY, "true")
        db.set_state(learning.KEY_ENABLED, "false")
        import copy
        # The filter's final list is time-sorted (hhmm, asset),
        # so the flag-OFF proof is: no slot gets a boost AND the
        # kept list is IDENTICAL to the plain (no-score) run.
        plain = [copy.deepcopy(s) for s in sigs]
        plain_kept = cross_asset_filter(
            plain, min_win_rate=0.80, apply_dedupe=False, min_per_hour=0)
        assert [(s["asset"], s["hhmm"]) for s in plain_kept] == [
            ("AAA0_otc", "00:00"), ("AAA1_otc", "00:06")], plain_kept
        flagged = [copy.deepcopy(s) for s in sigs]
        handlers._learn_annotate(flagged, db, 30, 80)
        assert all(s.get("_learn_boost", 0) == 0 for s in flagged), flagged
        kept = cross_asset_filter(
            flagged, min_win_rate=0.80, apply_dedupe=False, min_per_hour=0)
        assert [(s["asset"], s["hhmm"]) for s in kept] == [
            (s["asset"], s["hhmm"]) for s in plain_kept], kept
        # Not ready at all -> same no-op.
        db.set_state(learning.KEY_READY, "")
        db.set_state(learning.KEY_ENABLED, "true")
        flagged2 = [copy.deepcopy(s) for s in sigs]
        handlers._learn_annotate(flagged2, db, 30, 80)
        assert all(s.get("_learn_boost", 0) == 0 for s in flagged2), flagged2
        print("  flag OFF / not ready: no boost, kept list identical")
        print("  (f) PASS")
    finally:
        db.close()
        tmp.cleanup()


def test_g_flag_on_score_signals():
    """(g) Flag ON -> score-based signals appear. The boost
    changes WHICH signals survive the ranking/dedupe/caps (the
    final list itself is time-sorted, so the proof is the KEPT
    SET, not the first line):
    - filter level: two same-move signals (same asset + dir,
      2 min apart) — base keeps only the higher win-rate one;
      boosting the LOWER one keeps it instead;
    - real handler path: a TRUE minute the base run dropped
      (6/hour cap) appears in the boosted run, displacing
      another signal (the hour still holds 6).
    The generated list is also stored in fs_generated for the
    morning verifier."""
    db, tmp, dates, assets = _fixture_db()
    try:
        import copy
        # Filter level: same-move dedupe, boosted lower wins.
        sigs = [
            {"asset": "AAA0_otc", "hhmm": "00:00", "direction": "CALL",
             "win_rate": 0.91, "strength": 0.9},
            {"asset": "AAA0_otc", "hhmm": "00:02", "direction": "CALL",
             "win_rate": 0.82, "strength": 0.9},
        ]
        base_kept = cross_asset_filter(
            [copy.deepcopy(s) for s in sigs], min_win_rate=0.80,
            apply_dedupe=True, min_per_hour=0)
        assert [s["hhmm"] for s in base_kept] == ["00:00"], base_kept
        db.upsert_learned_scores([{
            "asset": "AAA0_otc", "minute": "00:02", "direction": "CALL",
            "setting": "30d_80p", "m1_wr": 0.85, "mtg1_wr": 0.95,
            "score": 0.95, "sample_days": 30, "live_wins": 0,
            "live_votes": 0, "updated_at": "2026-12-03 00:00:00"}])
        db.set_state(learning.KEY_READY, "true")
        db.set_state(learning.KEY_ENABLED, "true")
        flagged = [copy.deepcopy(s) for s in sigs]
        handlers._learn_annotate(flagged, db, 30, 80)
        assert flagged[1]["_learn_boost"] == 1, flagged
        assert flagged[1]["_learn_score"] == 0.95, flagged
        assert flagged[0]["_learn_boost"] == 0, flagged
        kept = cross_asset_filter(
            flagged, min_win_rate=0.80, apply_dedupe=True, min_per_hour=0)
        assert [s["hhmm"] for s in kept] == ["00:02"], kept
        print("  filter: boosted lower same-move slot displaces the higher")
        # Real handler path: base list, then boost a DROPPED
        # TRUE minute (TRUE = H:(i*6) CALL for asset AAAi).
        db.set_state(learning.KEY_READY, "")
        base_lines, _ = _run_mode(db, dict(_UD_OTC_30), "00:00", "07:59")
        assert base_lines, "base FS list empty"
        base_set = {(a, h, d) for a, h, d in base_lines}
        dropped = None
        for i in range(8):
            for h in range(8):
                slot = (f"AAA{i}-OTC", f"{h:02d}:{i * 6:02d}", "CALL")
                if slot not in base_set:
                    dropped = slot
                    break
            if dropped:
                break
        assert dropped is not None, \
            f"no TRUE minute dropped by the base run: {base_lines}"
        d_asset = dropped[0].replace("-OTC", "_otc")
        db.upsert_learned_scores([{
            "asset": d_asset, "minute": dropped[1],
            "direction": dropped[2], "setting": "30d_80p",
            "m1_wr": 0.85, "mtg1_wr": 0.95, "score": 0.95,
            "sample_days": 30, "live_wins": 0, "live_votes": 0,
            "updated_at": "2026-12-03 00:00:00"}])
        db.set_state(learning.KEY_READY, "true")
        db.set_state(learning.KEY_ENABLED, "true")
        new_lines, _ = _run_mode(db, dict(_UD_OTC_30), "00:00", "07:59")
        assert new_lines, "boosted FS list empty"
        assert dropped in new_lines, (dropped, new_lines)
        hour = dropped[1][:2]
        assert sum(1 for _a, h, _d in new_lines if h[:2] == hour) <= 6, \
            new_lines
        # The generated list is stored for the morning verifier.
        today = handlers._today_date_str()
        stored = db.get_unverified_fs(today)
        assert stored, "fs_generated empty after FS generation"
        assert (d_asset, dropped[1], dropped[2], 30, 80) in stored, stored
        print(f"  real FS path: dropped TRUE {dropped} appears when "
              f"boosted (hour still <= 6); {len(stored)} rows stored")
        print("  (g) PASS")
    finally:
        db.close()
        tmp.cleanup()


def test_h_admin_message_exactly_once():
    """(h) The admin 'Learning complete' message is sent
    EXACTLY ONCE per completed run: a second check with the
    same last_run sends nothing; a NEW last_run sends one
    more. Not ready -> nothing."""
    db, tmp = _tmp_db()
    restore_users = _setup_users()
    old_admins = config_mod.ADMIN_USER_IDS
    try:
        config_mod.ADMIN_USER_IDS = {999}
        bot = FakeBot()
        # Not ready -> nothing.
        assert asyncio.run(
            learning.check_and_notify_learning_complete(bot, db)) is False
        assert bot.messages == [], bot.messages
        # Ready, first run -> one message.
        db.upsert_learned_scores([{
            "asset": "AAA0_otc", "minute": "00:00", "direction": "CALL",
            "setting": "30d_80p", "m1_wr": 0.85, "mtg1_wr": 0.95,
            "score": 0.95, "sample_days": 30, "live_wins": 0,
            "live_votes": 0, "updated_at": "2026-12-03 00:00:00"}])
        db.set_state(learning.KEY_READY, "true")
        db.set_state(learning.KEY_LAST_RUN, "2026-12-03 00:05:00")
        db.set_state(learning.KEY_SLOTS, "42")
        assert asyncio.run(
            learning.check_and_notify_learning_complete(bot, db)) is True
        assert len(bot.messages) == 1, bot.messages
        chat_id, text = bot.messages[0]
        assert chat_id == 999, bot.messages
        assert "Learning complete" in text, text
        assert "42" in text, text
        assert "95.0%" in text, text
        # Same run again -> nothing more.
        assert asyncio.run(
            learning.check_and_notify_learning_complete(bot, db)) is False
        assert len(bot.messages) == 1, bot.messages
        # A NEW run -> exactly one more.
        db.set_state(learning.KEY_LAST_RUN, "2026-12-04 00:05:00")
        assert asyncio.run(
            learning.check_and_notify_learning_complete(bot, db)) is True
        assert len(bot.messages) == 2, bot.messages
        print("  0 when not ready; 1 per run; 2 after two runs")
        print("  (h) PASS")
    finally:
        config_mod.ADMIN_USER_IDS = old_admins
        restore_users()
        db.close()
        tmp.cleanup()


def test_i_sql_audit_no_bare_sum_boolean():
    """Postgres-vs-SQLite lesson (Fix 61 broke live because
    SUM(boolean) passes SQLite but Postgres rejects it): audit
    the NEW learning SQL text — every SUM( must be
    SUM(CASE WHEN ...). The learning methods use no SUM at all
    except AVG(score)/COUNT(*); the worker reuses the audited
    get_minute_stats_split. Also the learned_scores indexes
    exist in the schema. (Scoped to the learning code only —
    other modules' docstrings legitimately mention SUM in
    prose, e.g. the Fix 61 history note.)"""
    from bot import candles_db
    from bot.candles_db import CandleDB
    learn_src = candles_db.SCHEMA_LEARNING
    for name in ("upsert_learned_scores", "get_learned_scores",
                 "get_learned_live", "get_scores_for_slot",
                 "delete_learned_scores", "delete_learned_score",
                 "count_learned_slots", "average_learned_score",
                 "store_fs_generated", "get_unverified_fs",
                 "mark_fs_verified", "record_auto_live_sent",
                 "get_unverified_auto_live", "mark_auto_live_verified",
                 "delete_old_candles", "prune_old_generated",
                 "ensure_learning_tables"):
        learn_src += inspect.getsource(getattr(CandleDB, name))
    for m in re.finditer(r"SUM\s*\(", learn_src):
        window = learn_src[m.start():m.start() + 30]
        assert window.startswith("SUM(CASE WHEN"), \
            f"bare SUM in learning SQL: {window!r}"
    assert "idx_learned_scores_slot" in candles_db.SCHEMA_LEARNING, \
        "score index missing"
    assert ("PRIMARY KEY (asset, minute, direction, setting)"
            in candles_db.SCHEMA_LEARNING), "learned_scores PK missing"
    worker_src = inspect.getsource(learning_worker)
    for m in re.finditer(r"SUM\s*\(", worker_src):
        window = worker_src[m.start():m.start() + 30]
        assert window.startswith("SUM(CASE WHEN"), \
            f"bare SUM in worker: {window!r}"
    print("  no bare SUM(boolean) in learning SQL; PK + slot index present")
    print("  (i) PASS")


# ---- 4-mode-button tests (Fix 71 scope correction, 10:05) ----

class _OrderQuery(FakeQuery):
    """FakeQuery that records whether answer() ran before the
    first edit — the (i) proof that the callback is answered
    immediately."""
    def __init__(self, data, message_id=123):
        super().__init__(data, message_id)
        self.order = []

    async def answer(self, *a, **k):
        self.order.append("answer")
        return None

    async def edit_message_text(self, text, reply_markup=None,
                                parse_mode=None):
        self.order.append("edit")
        return await super().edit_message_text(
            text, reply_markup=reply_markup, parse_mode=parse_mode)


def _reset_fs_cache(assets=None, age=0.0):
    """Pre-warm (or clear) the handler's FS asset-list cache."""
    handlers._FS_ASSETS_CACHE["assets"] = assets
    handlers._FS_ASSETS_CACHE["at"] = time.monotonic() - age
    handlers._FS_ASSETS_CACHE["refreshing"] = False


def _picker_assets(db):
    """OTC asset list the picker would show, for seeding."""
    return [a for a in db.get_assets() if a.endswith("_otc")]


async def _drive_pump(ctx, query, data):
    """Drive one callback, then let background tasks run."""
    query.data = data
    await handlers.menu_callback(FakeUpdate(query), ctx)
    await asyncio.sleep(0.3)


def test_j_mode_buttons_answered_immediately():
    """(i) EACH of the 4 FS mode buttons is answered IMMEDIATELY
    — answer() runs before the first edit, and the next screen
    appears: the asset picker for OTC / REAL MARKET, the market
    question for BLACKOUT / WHITEOUT (which needs no DB work
    at all). The picker renders from a pre-warmed cache, so no
    heavy work runs at click time."""
    db, tmp = _tmp_db()
    restore_users = _setup_users()
    restore = _setup(db)
    try:
        for asset in ("BTCUSD_otc", "ETHUSD_otc", "EURUSD"):
            day = make_day(asset, "2026-11-20", seed=42)
            db.insert_candles(asset, rows_from_raw(to_raw(day)))
        assets = db.get_assets()
        assert len(assets) == 3, assets
        _reset_fs_cache(list(assets), age=0.0)  # fresh cache
        cases = [
            ("fs_mode_OTC FS", "CHOOSE ASSET"),
            ("fs_mode_REAL", "CHOOSE ASSET"),
            ("fs_mode_BLACKOUT FS", "Which market's signals do you want?"),
            ("fs_mode_WHITEOUT FS", "Which market's signals do you want?"),
        ]
        for data, want in cases:
            ctx = FakeContext()
            q = _OrderQuery(data)
            _drive(ctx, q, data)
            assert q.order and q.order[0] == "answer", (data, q.order)
            assert "edit" in q.order, (data, q.order)
            assert q.texts and want in q.texts[-1], (data, q.texts)
        print("  all 4 mode buttons: answer first, next screen shown")
        print("  (i) PASS")
    finally:
        _reset_fs_cache(None)
        restore()
        restore_users()
        db.close()
        tmp.cleanup()


def _markup_has(markup, substr):
    """True when any picker button's text contains `substr`
    (the picker TEXT carries no asset names — the assets live
    on the buttons)."""
    if markup is None:
        return False
    return any(substr in b.text
               for row in markup.inline_keyboard for b in row)


def test_k_picker_immediate_no_heavy_work():
    """(ii) The asset/days picker appears IMMEDIATELY after the
    click, before any heavy work runs:
    - fresh cache + get_assets RAISING -> picker still renders
      (no DB call at click time);
    - stale cache + get_assets RAISING -> picker renders from
      the stale list at once (the failed refresh is swallowed);
    - empty cache -> ONE off-loop fetch renders the picker
      (the real to_thread path on the file DB);
    - stale cache + a new asset in the DB -> picker renders
      the stale list at once, and the background refresh then
      updates the cache to the fresh list."""
    from bot.candles_db import CandleDB
    db, tmp = _tmp_db()
    restore_users = _setup_users()
    restore = _setup(db)
    try:
        for asset in ("BTCUSD_otc", "ETHUSD_otc"):
            day = make_day(asset, "2026-11-20", seed=42)
            db.insert_candles(asset, rows_from_raw(to_raw(day)))
        assets = _picker_assets(db)

        # Fresh cache + get_assets raising -> picker renders.
        _reset_fs_cache(list(assets), age=0.0)
        real_get_assets = CandleDB.get_assets

        def _raising(self):
            raise AssertionError("heavy get_assets called at click time")

        CandleDB.get_assets = _raising
        try:
            ctx = FakeContext()
            q = _OrderQuery("fs_mode_OTC FS")
            _drive(ctx, q, "fs_mode_OTC FS")
            assert q.texts and "CHOOSE ASSET" in q.texts[-1], q.texts
            assert _markup_has(q.markups[-1], "BTCUSD"), q.markups
        finally:
            CandleDB.get_assets = real_get_assets
        print("  fresh cache: picker renders with get_assets raising")

        # Stale cache + get_assets raising -> stale list renders.
        _reset_fs_cache(list(assets), age=120.0)
        CandleDB.get_assets = _raising
        try:
            ctx = FakeContext()
            q = _OrderQuery("fs_mode_OTC FS")
            asyncio.run(_drive_pump(ctx, q, "fs_mode_OTC FS"))
            assert q.texts and "CHOOSE ASSET" in q.texts[-1], q.texts
            assert _markup_has(q.markups[-1], "BTCUSD"), q.markups
            assert handlers._FS_ASSETS_CACHE["assets"] == assets, \
                "failed refresh must leave the stale list in place"
        finally:
            CandleDB.get_assets = real_get_assets
        print("  stale cache: picker renders at once, failed refresh kept")

        # Empty cache -> one off-loop fetch renders the picker.
        _reset_fs_cache(None)
        ctx = FakeContext()
        q = _OrderQuery("fs_mode_OTC FS")
        _drive(ctx, q, "fs_mode_OTC FS")
        assert q.texts and "CHOOSE ASSET" in q.texts[-1], q.texts
        assert _markup_has(q.markups[-1], "BTCUSD"), q.markups
        assert _markup_has(q.markups[-1], "ETHUSD"), q.markups
        print("  empty cache: one off-loop fetch renders the picker")

        # Stale cache + new asset in DB -> stale renders first,
        # background refresh updates the cache.
        day = make_day("SOLUSD_otc", "2026-11-20", seed=43)
        db.insert_candles("SOLUSD_otc", rows_from_raw(to_raw(day)))
        _reset_fs_cache(list(assets), age=120.0)
        ctx = FakeContext()
        q = _OrderQuery("fs_mode_OTC FS")
        asyncio.run(_drive_pump(ctx, q, "fs_mode_OTC FS"))
        assert q.texts and "CHOOSE ASSET" in q.texts[-1], q.texts
        assert _markup_has(q.markups[-1], "BTCUSD"), q.markups
        assert not _markup_has(q.markups[-1], "SOLUSD"), \
            "stale list must render first, not the fresh one"
        assert "SOLUSD_otc" in handlers._FS_ASSETS_CACHE["assets"], \
            handlers._FS_ASSETS_CACHE["assets"]
        print("  stale renders first; background refresh updates cache")
        print("  (ii) PASS")
    finally:
        _reset_fs_cache(None)
        restore()
        restore_users()
        db.close()
        tmp.cleanup()


def main():
    tests = [
        ("(a) learned score correct", test_a_learned_score_correct),
        ("(b) min-sample rule", test_b_min_sample_rule),
        ("(c) 60-day cleanup", test_c_60_day_cleanup),
        ("(d) fail-resume checkpoint", test_d_fail_resume_checkpoint),
        ("(e) missing data = skip", test_e_missing_data_skip_not_fail),
        ("(f) flag OFF -> old logic", test_f_flag_off_old_logic),
        ("(g) flag ON -> score signals", test_g_flag_on_score_signals),
        ("(h) admin message exactly once", test_h_admin_message_exactly_once),
        ("(i) SQL audit no bare SUM", test_i_sql_audit_no_bare_sum_boolean),
        ("(j) mode buttons answered immediately",
         test_j_mode_buttons_answered_immediately),
        ("(k) picker immediate, no heavy work",
         test_k_picker_immediate_no_heavy_work),
    ]
    failed = 0
    for name, fn in tests:
        print(f"Fix 71 {name} ...")
        try:
            fn()
        except AssertionError as exc:
            failed += 1
            print(f"  FAIL: {exc}")
        except Exception as exc:
            failed += 1
            print(f"  ERROR: {type(exc).__name__}: {exc}")
    print(f"\nFix 71: {len(tests) - failed}/{len(tests)} passed")
    return 1 if failed else 0


if __name__ == "__main__":
    raise SystemExit(main())
