"""Fix 39 — Blackout/Whiteout also need Real Market assets (the
owner, 2026-11-30).

Problem: Blackout/Whiteout FS only used OTC assets; there was no
way to generate BW signals for Real Market assets.

Fix: after the user picks the Blackout (or Whiteout) FS mode, a
sub-picker asks OTC Market vs Real Market (stored in
user_data["fs_bw_market"]). The asset filtering for BW modes
respects the choice; the BW generation logic itself (T-1
pattern, win%, round-robin, Fix 38 top-up) is unchanged. The
result header reflects the choice ("BLACKOUT FS — REAL MARKET",
"Real Market Pairs"). OTC / Real Market FS modes are untouched
(no sub-picker).

Run: python tests/test_fix_39.py
"""
from __future__ import annotations

import re
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
sys.path.insert(0, str(Path(__file__).resolve().parent))

from tests.synthetic_data import make_day, to_raw  # noqa: E402
from tests.test_fix_38 import _seed_bw, _signal_lines, DATES_9  # noqa: E402
from tests.test_multiselect import (  # noqa: E402
    FakeContext, FakeQuery, _drive, _setup, _tmp_db)

from bot import handlers  # noqa: E402
from bot.collector import rows_from_raw  # noqa: E402


def _seed_mixed(db):
    """Both OTC and real-market assets in the temp DB (one day
    each — enough for get_assets() and the picker)."""
    for asset in ("AAA_otc", "BBB_otc", "EURUSD", "GBPUSD"):
        day = make_day(asset, "2026-11-29", seed=42)
        db.insert_candles(asset, rows_from_raw(to_raw(day)))


def _buttons(query):
    kb = query.markups[-1]
    return [b.callback_data for row in kb.inline_keyboard for b in row]


def test_filter_assets_by_mode_bw_market():
    """_filter_assets_by_mode: BW + REAL -> real assets only;
    BW + OTC/None -> OTC only; REAL -> real only (unchanged)."""
    assets = ["AAA_otc", "BBB_otc", "EURUSD", "GBPUSD"]
    assert handlers._filter_assets_by_mode(
        assets, "BLACKOUT FS", "REAL") == ["EURUSD", "GBPUSD"]
    assert handlers._filter_assets_by_mode(
        assets, "WHITEOUT FS", "REAL") == ["EURUSD", "GBPUSD"]
    assert handlers._filter_assets_by_mode(
        assets, "BLACKOUT FS", "OTC") == ["AAA_otc", "BBB_otc"]
    assert handlers._filter_assets_by_mode(
        assets, "BLACKOUT FS") == ["AAA_otc", "BBB_otc"]
    assert handlers._filter_assets_by_mode(
        assets, "WHITEOUT FS") == ["AAA_otc", "BBB_otc"]
    assert handlers._filter_assets_by_mode(
        assets, "REAL") == ["EURUSD", "GBPUSD"]
    assert handlers._filter_assets_by_mode(
        assets, "OTC FS") == ["AAA_otc", "BBB_otc"]


def _pick_bw(ctx, q, mode, market):
    """Drive: menu_futures -> mode -> sub-picker -> market choice.
    Returns the query after the market choice (asset picker)."""
    _drive(ctx, q, "menu_futures")
    _drive(ctx, q, f"fs_mode_{mode}")
    # Sub-picker (not the asset picker yet).
    assert "Which market" in q.texts[-1], q.texts[-1]
    btns = _buttons(q)
    assert "fs_bw_market_OTC" in btns and "fs_bw_market_REAL" in btns, btns
    assert "menu_futures" in btns  # Back to the mode picker
    _drive(ctx, q, f"fs_bw_market_{market}")
    return q


def test_blackout_real_market_uses_real_assets():
    """(a) Blackout -> Real Market stores the choice and the
    asset picker lists real-market assets only."""
    db, tmp = _tmp_db()
    _seed_mixed(db)
    restore = _setup(db)
    try:
        ctx = FakeContext()
        q = FakeQuery("menu_futures")
        _pick_bw(ctx, q, "BLACKOUT FS", "REAL")
        assert ctx.user_data["fs_bw_market"] == "REAL"
        assert ctx.user_data["fs_mode"] == "BLACKOUT FS"
        assert "CHOOSE ASSET" in q.texts[-1], q.texts[-1]
        assert set(ctx.user_data["fs_assets"]) == {"EURUSD", "GBPUSD"}
    finally:
        restore()
        tmp.cleanup()


def test_blackout_otc_market_uses_otc_assets():
    """(b) Blackout -> OTC Market uses OTC assets (unchanged)."""
    db, tmp = _tmp_db()
    _seed_mixed(db)
    restore = _setup(db)
    try:
        ctx = FakeContext()
        q = FakeQuery("menu_futures")
        _pick_bw(ctx, q, "BLACKOUT FS", "OTC")
        assert ctx.user_data["fs_bw_market"] == "OTC"
        assert set(ctx.user_data["fs_assets"]) == {"AAA_otc", "BBB_otc"}
    finally:
        restore()
        tmp.cleanup()


def test_whiteout_real_and_otc_markets():
    """(c) Whiteout: Real Market -> real assets; OTC -> OTC."""
    db, tmp = _tmp_db()
    _seed_mixed(db)
    restore = _setup(db)
    try:
        ctx = FakeContext()
        q = FakeQuery("menu_futures")
        _pick_bw(ctx, q, "WHITEOUT FS", "REAL")
        assert ctx.user_data["fs_bw_market"] == "REAL"
        assert set(ctx.user_data["fs_assets"]) == {"EURUSD", "GBPUSD"}
        ctx2 = FakeContext()
        q2 = FakeQuery("menu_futures")
        _pick_bw(ctx2, q2, "WHITEOUT FS", "OTC")
        assert ctx2.user_data["fs_bw_market"] == "OTC"
        assert set(ctx2.user_data["fs_assets"]) == {"AAA_otc", "BBB_otc"}
    finally:
        restore()
        tmp.cleanup()


def test_otc_and_real_fs_have_no_subpicker():
    """(d) OTC FS and Real Market FS go straight to the asset
    picker — no BW sub-picker appears."""
    db, tmp = _tmp_db()
    _seed_mixed(db)
    restore = _setup(db)
    try:
        for mode, expected in (("OTC FS", {"AAA_otc", "BBB_otc"}),
                               ("REAL", {"EURUSD", "GBPUSD"})):
            ctx = FakeContext()
            q = FakeQuery("menu_futures")
            _drive(ctx, q, "menu_futures")
            _drive(ctx, q, f"fs_mode_{mode}")
            assert "CHOOSE ASSET" in q.texts[-1], (mode, q.texts[-1])
            assert "fs_bw_market_OTC" not in _buttons(q), _buttons(q)
            assert "fs_bw_market" not in ctx.user_data
            assert set(ctx.user_data["fs_assets"]) == expected
    finally:
        restore()
        tmp.cleanup()


def _signal_lines_real(text):
    """Signal lines for real-market assets too (no -OTC suffix)."""
    return re.findall(r"([A-Z0-9]+(?:-OTC)?),(\d{2}:\d{2}) M1(?: (CALL|PUT))?",
                      text)


def test_real_market_blackout_e2e():
    """(e) Real Market Blackout end-to-end: Blackout-format lines
    (no direction) for real-market assets only, and the header
    says so."""
    db, tmp = _tmp_db()
    _seed_bw(db, ["EURUSD", "GBPUSD"], DATES_9, "BLACKOUT")
    # Also seed an OTC asset so a leak would be visible.
    for i, date_str in enumerate(DATES_9):
        day = make_day("AAA_otc", date_str, seed=700 + i)
        db.insert_candles("AAA_otc", rows_from_raw(to_raw(day)))
    user_data = {"fs_asset": "ALL", "fs_days": 9,
                 "fs_mode": "BLACKOUT FS", "fs_pct": 92,
                 "fs_bw_market": "REAL"}
    text = handlers._compute_futures_text_db_sync(
        user_data, "00:00", "02:59", db)
    lines = _signal_lines_real(text)
    assert lines, text[:600]
    assert all(a in ("EURUSD", "GBPUSD") for a, _, _ in lines), lines
    assert all(d == "" for _, _, d in lines), lines  # BW: no direction
    assert "BLACKOUT FS — REAL MARKET" in text, text[:600]
    assert "Real Market Pairs" in text, text[:600]


def test_real_market_blackout_header_otc_unchanged():
    """The header for an OTC Blackout still says OTC (no REAL
    MARKET label) and the pairs label stays OTC Pairs."""
    db, tmp = _tmp_db()
    _seed_bw(db, ["AAA_otc", "BBB_otc"], DATES_9, "BLACKOUT")
    user_data = {"fs_asset": "ALL", "fs_days": 9,
                 "fs_mode": "BLACKOUT FS", "fs_pct": 92,
                 "fs_bw_market": "OTC"}
    text = handlers._compute_futures_text_db_sync(
        user_data, "00:00", "02:59", db)
    assert "BLACKOUT FS — REAL MARKET" not in text
    assert "Real Market Pairs" not in text
    assert "OTC Pairs" in text


if __name__ == "__main__":
    test_filter_assets_by_mode_bw_market()
    test_blackout_real_market_uses_real_assets()
    test_blackout_otc_market_uses_otc_assets()
    test_whiteout_real_and_otc_markets()
    test_otc_and_real_fs_have_no_subpicker()
    test_real_market_blackout_e2e()
    test_real_market_blackout_header_otc_unchanged()
    print("ALL FIX 39 TESTS PASSED")
