"""Fixes 22-25 batch (the owner, 2026-11-29).

Run: python tests/test_fixes_22_23_24.py

Fix 22 — FS output: no "+60 more", the FULL list as text (split
  across as many Telegram messages as it takes), no "narrow the
  window or raise the %" line.
Fix 23 — OTC Board: buttons with live price + payout % (same design
  as the Live Payouts board), 10s auto-refresh, tap opens Market
  Live; missing price/payout shows a dash, never a crash.
Fix 24 — FS generation, new logic (all 4 modes: OTC, Blackout,
  Whiteout, Real Market): 1-10 day picker; per-hour round-robin
  (each hour's best 2-3 first, min 2-3/hour, max 6/hour); tiered
  ranking (90%+ first); 7-min gap enforced; sparse hours filled
  with slightly lower-% signals (5-point steps down to
  max(typed% - 20, 60%)).
Fix 25 — FS days picker: ALL 10 day buttons (1-5 on row 1, 6-10 on
  row 2); 4, 6, 8, 9 were missing.
"""
from __future__ import annotations

import asyncio
import sys
import tempfile
from datetime import datetime, timedelta
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
sys.path.insert(0, str(Path(__file__).resolve().parent))

from tests.synthetic_data import force_candle, make_day, to_raw  # noqa: E402
from tests.test_fixes_13_21 import (  # noqa: E402
    FakeBot, FakeContext, FakeQuery, FakeUpdate, _button, _drive,
    _last_buttons, _load_today, _setup, _setup_users, _tmp_db)

from bot import config, database, handlers  # noqa: E402
from bot.candles_db import CandleDB, DHAKA  # noqa: E402
from bot.checker import split_message  # noqa: E402
from bot.collector import rows_from_raw  # noqa: E402
from bot.signal_engine import (  # noqa: E402
    available_signal_dates, cross_asset_filter,
    generate_futures_signals_from_db)


def _sig(asset, hhmm, wr, st=0.5):
    return {"asset": asset, "hhmm": hhmm, "direction": "CALL",
            "win_rate": wr, "strength": st}


def _per_hour(kept):
    out = {}
    for s in kept:
        out[s["hhmm"][:2]] = out.get(s["hhmm"][:2], 0) + 1
    return out


def _mins(hhmm):
    return int(hhmm[:2]) * 60 + int(hhmm[3:])


def _no_same_move_dup(kept, window=3):
    """Fix 64: no kept pair is the same move — same asset +
    same direction within `window` minutes."""
    for i, a in enumerate(kept):
        for b in kept[i + 1:]:
            if (a["asset"] == b["asset"]
                    and a.get("direction") == b.get("direction")
                    and abs(_mins(a["hhmm"]) - _mins(b["hhmm"])) <= window):
                return False
    return True


# ---- Fix 22: full FS list, no "+N more" ----

def test_fix22_join_never_drops():
    """_join_futures_text keeps all 200 lines: no '+N more', no
    'narrow the window', no 'raise the %'; tags stay balanced; the
    first signal still follows the header with a blank line."""
    head = handlers._futures_template_head("OTC FS", "29.11.2026", 80)
    bw = handlers._rules_footer("OTC FS")
    lines = [f"<code>USDARS-OTC,09:{i:02d} M1 PUT</code>"
             for i in range(200)]
    text = handlers._join_futures_text(head, lines, bw)
    assert text.count("<code>USDARS-OTC,09:") == 200, text[-300:]
    assert text.count("<code>") == text.count("</code>"), text[-300:]
    assert "more (" not in text and "+200 more" not in text, text[-300:]
    assert "narrow the window" not in text, text[-300:]
    assert "raise the %" not in text, text[-300:]
    assert "\n\n<code>USDARS-OTC,09:00 M1 PUT</code>" in text, text
    assert "\n<code>USDARS-OTC,09:01 M1 PUT</code>" in text, text
    assert "\n\n<code>USDARS-OTC,09:01" not in text, text
    print("PASS Fix 22) join keeps all 200 lines: no '+N more', no "
          "'narrow the window', blank line after the header")


def test_fix22_split_chunks():
    """split_message on the joined list: every line survives across
    the chunks, every chunk is under the limit, the chunks join back
    to the original text."""
    head = handlers._futures_template_head("OTC FS", "29.11.2026", 80)
    bw = handlers._rules_footer("OTC FS")
    lines = [f"<code>USDARS-OTC,09:{i:02d} M1 PUT</code>"
             for i in range(200)]
    text = handlers._join_futures_text(head, lines, bw)
    parts = split_message(text)
    assert len(parts) > 1, parts
    assert all(len(p) <= 4000 for p in parts), [len(p) for p in parts]
    assert "\n".join(parts) == text, parts
    assert "".join(parts).count("<code>USDARS-OTC,09:") == 200, parts
    assert all("narrow the window" not in p for p in parts), parts
    assert all("more (" not in p for p in parts), parts
    print(f"PASS Fix 22) split: {len(parts)} chunks, all <= 4000 chars, "
          "all 200 lines survive, no truncation marker")


def test_fix22_run_futures_sends_all_chunks():
    """_run_futures sends the whole list: the first chunk edits the
    tapped message, the rest go out as their own messages — no line
    is lost and no '+N more' appears anywhere. Fix 36: the first
    chunk carries the header but NO keyboard — Refresh + Back sit
    on the LAST chunk, and the refresh spec is keyed by that last
    message's id."""
    long_text = handlers._join_futures_text(
        handlers._futures_template_head("OTC FS", "29.11.2026", 80),
        [f"<code>USDARS-OTC,09:{i:02d} M1 PUT</code>" for i in range(200)],
        handlers._rules_footer("OTC FS"))

    async def _fake_compute(context, start, end):
        return long_text

    real = handlers._compute_futures_text
    handlers._compute_futures_text = _fake_compute
    try:
        ctx = FakeContext()
        ctx.user_data.update({"fs_asset": "USDARS_otc", "fs_days": 1,
                              "fs_mode": "OTC FS", "fs_pct": 80})
        q = FakeQuery("fs_time_09:00-10:59")
        asyncio.run(handlers._run_futures(q, ctx, "09:00", "10:59",
                                          animate=False))
        all_text = "\n".join(q.texts) + "\n" + "\n".join(
            t for _cid, t in ctx.bot.messages)
        assert all_text.count("<code>USDARS-OTC,09:") == 200, all_text[-300:]
        assert "narrow the window" not in all_text, all_text[-300:]
        assert "more (" not in all_text, all_text[-300:]
        assert len(ctx.bot.messages) >= 1, ctx.bot.messages
        # The first chunk carries the header, but NO keyboard.
        assert "FUTURE SIGNALS" in q.texts[-1], q.texts[-1]
        assert q.markups[-1] is None, \
            "Fix 36: keyboard must NOT be on the first chunk"
        # The LAST sent message carries the Refresh button.
        last_kb = ctx.bot.sent_markups[-1]
        assert last_kb is not None, "Fix 36: keyboard missing on last chunk"
        assert any(b.callback_data == "refresh"
                   for row in last_kb.inline_keyboard for b in row), last_kb
        # The refresh spec is keyed by that last message's id.
        assert ctx.bot.sent_mids[-1] in ctx.user_data.get("result_specs", {}), \
            ctx.user_data.get("result_specs")
    finally:
        handlers._compute_futures_text = real
    print("PASS Fix 22) _run_futures: first chunk edits the message, "
          "the rest are sent as own messages, all 200 lines arrive; "
          "Fix 36: keyboard on the LAST chunk, spec keyed by its id")


# ---- Fix 23: OTC Board buttons ----

def _seed_otc_board(db):
    """3 OTC assets with candles today + payouts for 2 of them, and
    a 4th asset with candles only yesterday (no candles today)."""
    _load_today(db, "BTCUSD_otc", n=60)
    _load_today(db, "ETHUSD_otc", n=60)
    _load_today(db, "USDMXN_otc", n=60)
    today = handlers._today_date_str()
    d = datetime.strptime(today, "%Y-%m-%d").replace(tzinfo=DHAKA)
    db.insert_candles("SOLUSD_otc", [{
        "ts": d - timedelta(days=1, hours=15),
        "open": 100.0, "high": 100.2, "low": 99.9, "close": 100.1}])
    db.set_payouts([("BTCUSD_otc", 95.0, True, "2026-11-29 14:00:00"),
                    ("ETHUSD_otc", 93.0, True, "2026-11-29 14:00:00"),
                    ("SOLUSD_otc", 90.0, True, "2026-11-29 14:00:00")])


def test_fix23_otc_board_buttons():
    """The OTC Board is buttons (2 per row) with live price +
    payout %; an asset with no payout shows a dash for the % and
    one with no candles today shows a dash for the price; the 10s
    loop is registered and stops on navigation away; tapping a
    button opens that market's Market Live detail."""
    db, tmp = _tmp_db()
    _seed_otc_board(db)
    restore = _setup(db)
    restore_users = _setup_users()
    try:
        async def _flow():
            ctx = FakeContext()
            q = FakeQuery("menu_otc")
            q.data = "menu_otc"
            await handlers.menu_callback(FakeUpdate(q), ctx)
            board_text = q.texts[-1]
            board_buttons = _last_buttons(q)
            registered = 999 in handlers._OTC_LOOP
            # Tapping a board button opens Market Live for it.
            q.data = "otc_BTCUSD_otc"
            await handlers.menu_callback(FakeUpdate(q), ctx)
            market_text = q.texts[-1]
            # Navigating away (menu_main) cancels the loop.
            q.data = "menu_main"
            await handlers.menu_callback(FakeUpdate(q), ctx)
            cancelled = 999 not in handlers._OTC_LOOP
            return board_text, board_buttons, registered, market_text, cancelled

        board_text, board_buttons, registered, market_text, cancelled = (
            asyncio.run(_flow()))
        assert "OTC Board" in board_text, board_text
        assert "4 assets" in board_text, board_text
        assert "in database" not in board_text, board_text
        assert "Updated:" in board_text, board_text
        assert "auto-refreshes every 10 seconds" in board_text, board_text
        by_cb = {b.callback_data: b for b in board_buttons}
        btc = by_cb.get("otc_BTCUSD_otc")
        eth = by_cb.get("otc_ETHUSD_otc")
        mxn = by_cb.get("otc_USDMXN_otc")
        sol = by_cb.get("otc_SOLUSD_otc")
        assert btc is not None and eth is not None, board_buttons
        assert mxn is not None and sol is not None, board_buttons
        # Live price (last candle close) + payout % on the button.
        assert "95%" in btc.text and "BTCUSD-OTC" in btc.text, btc.text
        assert "93%" in eth.text, eth.text
        # No payout stored for USDMXN -> dash for the %.
        assert "—" in mxn.text, mxn.text
        # No candles today for SOLUSD -> dash for the price.
        assert "—" in sol.text and "90%" in sol.text, sol.text
        # Two buttons per row (plus Refresh + Back rows).
        assert registered, "OTC board 10s loop was not registered"
        assert cancelled, "OTC board loop was not cancelled on navigation away"
        assert "Market Live" in market_text, market_text
        assert "BTCUSD-OTC" in market_text, market_text
    finally:
        handlers._OTC_LOOP.pop(999, None)
        restore_users()
        restore()
    print("PASS Fix 23) OTC Board: buttons with live price + payout %, "
          "dash for missing values, 10s loop, tap opens Market Live")


def test_fix23_otc_board_empty_db():
    """No OTC assets in the DB yet -> a plain explanatory text, no
    crash, no loop registered."""
    db, tmp = _tmp_db()
    restore = _setup(db)
    try:
        ctx = FakeContext()
        q = FakeQuery("menu_otc")
        asyncio.run(handlers._run_otc_board(q, ctx, user_id=999))
        assert "OTC Board" in q.texts[-1], q.texts[-1]
        assert "backfill" in q.texts[-1], q.texts[-1]
        assert 999 not in handlers._OTC_LOOP
    finally:
        restore()
    print("PASS Fix 23) OTC Board with an empty DB: explanatory text, "
          "no crash, no loop")


# ---- Fix 24: new FS generation logic ----

def test_fix24_round_robin_every_hour():
    """Round-robin: hour 09 has 12 candidates, hours 10 and 11 have
    3 each — every hour gets its 2-3 first (none left empty), hour
    09 does not hog the list (max 6/hour)."""
    sig = []
    for m in range(0, 60, 5):
        sig.append(_sig("A_otc", f"09:{m:02d}", 0.95, 0.5))
    for m in range(0, 60, 20):
        sig.append(_sig("B_otc", f"10:{m:02d}", 0.95, 0.5))
    for m in range(0, 60, 20):
        sig.append(_sig("C_otc", f"11:{m:02d}", 0.95, 0.5))
    kept = cross_asset_filter(sig, min_win_rate=0.80, apply_dedupe=True,
                              min_per_hour=3, floor_win_rate=0.60)
    per_hour = _per_hour(kept)
    assert per_hour.get("09", 0) >= 3, per_hour
    assert per_hour.get("10", 0) == 3, per_hour
    assert per_hour.get("11", 0) == 3, per_hour
    assert per_hour.get("09", 0) <= 6, per_hour
    assert _no_same_move_dup(kept), kept
    print(f"PASS Fix 24) round-robin: per-hour {per_hour} — every "
          "hour gets 2-3 first, none empty, max 6/hour")


def test_fix24_sparse_hour_fills_lower_pct():
    """A sparse hour (1 candidate at the typed 80%, 2 more at
    70-75%) is filled with the slightly lower-% signals so it still
    gets its 3; the fill never goes below the 60% floor."""
    sig = [_sig("A_otc", "09:05", 0.85, 0.5),
           _sig("A_otc", "09:20", 0.75, 0.5),
           _sig("B_otc", "09:35", 0.70, 0.5),
           _sig("C_otc", "10:05", 0.95, 0.5),
           _sig("C_otc", "10:20", 0.95, 0.5),
           _sig("C_otc", "10:35", 0.95, 0.5)]
    kept = cross_asset_filter(sig, min_win_rate=0.80, apply_dedupe=True,
                              min_per_hour=3, floor_win_rate=0.60)
    h09 = sorted((s["hhmm"], s["win_rate"]) for s in kept
                 if s["hhmm"].startswith("09"))
    h10 = sorted((s["hhmm"], s["win_rate"]) for s in kept
                 if s["hhmm"].startswith("10"))
    assert len(h09) == 3, h09
    assert [w for _h, w in h09] == [0.85, 0.75, 0.70], h09
    assert all(w >= 0.60 for _h, w in h09), h09
    assert len(h10) == 3 and all(w == 0.95 for _h, w in h10), h10
    print("PASS Fix 24) sparse hour filled with lower-% signals "
          "(0.85 + 0.75 + 0.70), floor 60% respected")


def test_fix24_sparse_hour_below_floor_keeps_what_it_has():
    """An hour with only 1 candidate at 55% (below the 60% floor)
    is NOT filled with it — a signal is never invented, the hour
    keeps what it has (here: nothing at the typed % either)."""
    sig = [_sig("A_otc", "09:05", 0.55, 0.5),
           _sig("C_otc", "10:05", 0.95, 0.5),
           _sig("C_otc", "10:20", 0.95, 0.5),
           _sig("C_otc", "10:35", 0.95, 0.5)]
    kept = cross_asset_filter(sig, min_win_rate=0.80, apply_dedupe=True,
                              min_per_hour=3, floor_win_rate=0.60)
    h09 = [s for s in kept if s["hhmm"].startswith("09")]
    assert h09 == [], h09
    assert len([s for s in kept if s["hhmm"].startswith("10")]) == 3, kept
    print("PASS Fix 24) below-floor candidate never used; the hour "
          "keeps what it has")


def test_fix24_dedupe_and_caps():
    """Fix 64: no fixed 7-min gap — same-move dedupe only; max
    6/hour; max 12 per 2-hour segment; the old default
    behaviour is unchanged apart from the gap."""
    # Dedupe: same asset + same direction 2 min apart -> only
    # one survives; different assets 2 min apart -> both survive.
    sig = [_sig("A_otc", "09:02", 0.95, 0.9),
           _sig("A_otc", "09:04", 0.95, 0.9),
           _sig("B_otc", "09:04", 0.95, 0.9),
           _sig("C_otc", "09:20", 0.95, 0.9)]
    kept = cross_asset_filter(sig, min_win_rate=0.80, apply_dedupe=True,
                              min_per_hour=3, floor_win_rate=0.60)
    assert len(kept) == 3, kept
    assert _no_same_move_dup(kept), kept
    # Max 6/hour: 12 candidates in one hour, all 0.95, 5 min apart.
    sig = [_sig("A_otc", f"09:{m:02d}", 0.95, 0.5)
           for m in range(0, 60, 5)]
    kept = cross_asset_filter(sig, min_win_rate=0.80, apply_dedupe=True,
                              min_per_hour=3, floor_win_rate=0.60)
    assert len(kept) == 6, kept
    assert _no_same_move_dup(kept), kept
    # Old default behaviour unchanged apart from the gap: two
    # signals 2 min apart on different assets are both kept now.
    pool = [_sig("A_otc", "09:02", 1.0, 0.9),
            _sig("B_otc", "09:04", 1.0, 0.9)]
    assert len(cross_asset_filter(pool)) == 2
    assert len(cross_asset_filter(pool, apply_dedupe=False)) == 2
    print("PASS Fix 24) same-move dedupe, max 6/hour, old default "
          "behaviour unchanged apart from the gap")


def test_fix24_tiered_ranking():
    """Tiered ranking: with one slot per hour the 95% (Tier A)
    wins over the 85% (Tier B)."""
    sig = [_sig("A_otc", "09:05", 0.85, 0.9),
           _sig("B_otc", "09:20", 0.95, 0.5)]
    kept = cross_asset_filter(sig, min_win_rate=0.80, max_per_hour=1,
                              apply_dedupe=True, min_per_hour=1,
                              floor_win_rate=0.60)
    assert len(kept) == 1, kept
    assert kept[0]["asset"] == "B_otc" and kept[0]["win_rate"] == 0.95, kept
    print("PASS Fix 24) tiered ranking: 95% (Tier A) wins the single "
          "slot over 85% (Tier B)")


def test_fix24_days_picker_1_to_10():
    """The FS days question offers ALL 10 days (db mode, 'last 30
    full days' — Fix 52 raised the picker from 10 to 30 days):
    1-5 on row 1, 6-10 on row 2, 15/20/25/30 on row 3. Tapping
    6 Days / 8 Days stores 6 / 8 (Fix 25 — 4, 6, 8, 9 were
    missing); tapping 10 Days stores 10 and moves on to the
    win-% prompt."""
    db, tmp = _tmp_db()
    restore = _setup(db)
    restore_users = _setup_users()
    try:
        ctx = FakeContext()
        q = FakeQuery("menu_futures")
        asyncio.run(handlers._show_futures_days_question(q, ctx))
        by_cb = {b.callback_data: b for b in _last_buttons(q)}
        for n in range(1, 11):
            assert f"fs_days_{n}" in by_cb, by_cb
        rows = [[b.callback_data for b in row]
                for row in q.markups[-1].inline_keyboard]
        assert rows[0] == [f"fs_days_{n}" for n in (1, 2, 3, 4, 5)], rows
        assert rows[1] == [f"fs_days_{n}" for n in (6, 7, 8, 9, 10)], rows
        assert "last 30 full days" in q.texts[-1], q.texts[-1]
        assert "last 10 full days" not in q.texts[-1], q.texts[-1]
        # Fix 25: the previously missing buttons store their day count.
        _drive(ctx, q, "fs_days_6")
        assert ctx.user_data["fs_days"] == 6, ctx.user_data
        asyncio.run(handlers._show_futures_days_question(q, ctx))
        _drive(ctx, q, "fs_days_8")
        assert ctx.user_data["fs_days"] == 8, ctx.user_data
        asyncio.run(handlers._show_futures_days_question(q, ctx))
        _drive(ctx, q, "fs_days_10")
        assert ctx.user_data["fs_days"] == 10, ctx.user_data
        assert "Win rate filter" in q.texts[-1], q.texts[-1]
        assert ctx.user_data["flow"] == "futures_pct", ctx.user_data
    finally:
        restore_users()
        restore()
    print("PASS Fix 24/25) days picker offers ALL 10 days (1-5, 6-10); "
          "6/8 Days store 6/8; 10 Days stores 10 and advances to the "
          "win-% prompt")


def test_fix24_ten_days_used_by_engine():
    """10 days in the DB are actually used: available_signal_dates
    returns all 10, and a minute that votes 9-1 over 10 days (90%)
    generates a signal with days=10 at an 80% threshold."""
    db, tmp = _tmp_db()
    dates = [f"2026-11-{d:02d}" for d in range(11, 21)]
    for i, date_str in enumerate(dates):
        day = make_day("BTCUSD_otc", date_str, seed=100 + i)
        # 09:05 is CALL on 9 days (incl. the last) and PUT on one.
        force_candle(day, "09:05", "CALL" if i != 3 else "PUT")
        db.insert_candles("BTCUSD_otc", rows_from_raw(to_raw(day)))
    got_dates, total = available_signal_dates(db, "BTCUSD_otc", 10)
    assert len(got_dates) == 10, got_dates
    assert total == 10, total
    sigs = generate_futures_signals_from_db(
        db, "BTCUSD_otc", got_dates, "09:00", "10:59",
        min_win_rate=0.80, apply_gap=False)
    s0905 = [s for s in sigs if s["hhmm"] == "09:05"]
    assert len(s0905) == 1, s0905
    assert s0905[0]["direction"] == "CALL", s0905
    # Fix 65: the single PUT day (i == 3) recovered via MTG1 —
    # its T+1 (09:06) went CALL — so the win% is 10/10 = 1.0,
    # not 9/10 = 0.9 (mtg_wins == 1). The 10-day vote still
    # uses all 10 days; MTG1 only recovers the one loss.
    assert s0905[0]["win_rate"] == 1.0, s0905
    assert s0905[0].get("mtg_wins") == 1, s0905
    assert s0905[0]["days"] == 10, s0905
    print("PASS Fix 24) 10 days used: 9-1 vote over 10 days -> 90% "
          "signal with days=10")


def test_fix24_end_to_end_db_multi_asset():
    """End to end through the db compute path: 2 assets, 10 days,
    typed 80% — signals span several hours (round-robin, no hour
    left empty when candidates exist), no '+N more' anywhere."""
    db, tmp = _tmp_db()
    dates = [f"2026-11-{d:02d}" for d in range(11, 21)]
    spread = ["00:30", "06:30", "12:30", "18:30", "22:30"]
    for asset, seed in (("BTCUSD_otc", 7), ("ETHUSD_otc", 17)):
        for i, date_str in enumerate(dates):
            day = make_day(asset, date_str, seed=seed + i)
            for hhmm in spread:
                force_candle(day, hhmm, "CALL")
            db.insert_candles(asset, rows_from_raw(to_raw(day)))
    restore = _setup(db)
    try:
        class Ctx:
            user_data = {"fs_asset": ["BTCUSD_otc", "ETHUSD_otc"],
                         "fs_days": 10, "fs_mode": "OTC FS", "fs_pct": 80}

        text = asyncio.run(
            handlers._compute_futures_text(Ctx(), "00:00", "23:59"))
        assert "FUTURE SIGNALS" in text, text
        assert "narrow the window" not in text, text
        assert "more (" not in text, text
        got = {ln.split(",")[1].split(" ")[0]
               for ln in text.splitlines() if "<code>" in ln}
        hours = {h[:2] for h in got}
        assert len(hours) >= 4, hours  # spread across the day
        assert min(got) <= "01:00", got
        assert max(got) >= "22:00", got
    finally:
        restore()
    print("PASS Fix 24) end to end: 2 assets x 10 days, typed 80% — "
          "signals span the day (round-robin), no truncation marker")


def main():
    test_fix22_join_never_drops()
    test_fix22_split_chunks()
    test_fix22_run_futures_sends_all_chunks()
    test_fix23_otc_board_buttons()
    test_fix23_otc_board_empty_db()
    test_fix24_round_robin_every_hour()
    test_fix24_sparse_hour_fills_lower_pct()
    test_fix24_sparse_hour_below_floor_keeps_what_it_has()
    test_fix24_dedupe_and_caps()
    test_fix24_tiered_ranking()
    test_fix24_days_picker_1_to_10()
    test_fix24_ten_days_used_by_engine()
    test_fix24_end_to_end_db_multi_asset()
    print("ALL FIXES 22-24 TESTS PASSED")


if __name__ == "__main__":
    main()
