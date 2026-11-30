"""Fix 40 — remove "from the candle database, no Quotex login"
from the asset pickers (the owner, 2026-11-30).

Problem: in db mode the asset picker showed "Database assets
(64 for OTC FS) — from the candle database, no Quotex login."
The clause is removed from _asset_picker_text's db-mode branch
only; the live-mode and local-test branches are untouched, and
the phrase stays in code comments/docstrings (invisible to
users, documenting the design).

Run: python tests/test_fix_40.py
"""
from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
sys.path.insert(0, str(Path(__file__).resolve().parent))

from bot import config, handlers  # noqa: E402


def test_asset_picker_db_mode_no_quotex_clause():
    """db mode: "Database assets (N for MODE)" with NO
    "no Quotex login" / "candle database" substring — for both
    an OTC and a Real Market mode label."""
    real_mode = config.DATA_MODE
    config.DATA_MODE = "db"
    try:
        for mode, assets in (("OTC FS", ["AAA_otc", "BBB_otc"]),
                             ("REAL", ["EURUSD", "GBPUSD"]),
                             ("BLACKOUT FS", ["AAA_otc"])):
            text = handlers._asset_picker_text(assets, 0, 1, mode, False)
            assert f"Database assets ({len(assets)} for {mode})" in text, text
            assert "no Quotex login" not in text, text
            assert "candle database" not in text, text
            assert "from the candle" not in text, text
    finally:
        config.DATA_MODE = real_mode


def test_asset_picker_other_branches_untouched():
    """The live-mode and local-test branches are unchanged."""
    real_mode = config.DATA_MODE
    try:
        config.DATA_MODE = "live"
        text = handlers._asset_picker_text(["AAA_otc"], 0, 1, "OTC FS", True)
        assert "Live open assets (1 for OTC FS)" in text, text
        config.DATA_MODE = "db"
        text = handlers._asset_picker_text(["AAA_otc"], 0, 1, "OTC FS", False)
        assert "Local test" not in text
    finally:
        config.DATA_MODE = real_mode


if __name__ == "__main__":
    test_asset_picker_db_mode_no_quotex_clause()
    test_asset_picker_other_branches_untouched()
    print("ALL FIX 40 TESTS PASSED")
