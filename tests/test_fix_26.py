"""Fix 26 — FS header "Avoid Below" always shows 80% (the owner,
2026-11-29).

Run: python tests/test_fix_26.py

The FS header line reads "Filtered OTC Pairs — Avoid Below 80% &
Doji Candles" no matter what % the user typed (70%, 80%, 95%,
anything). Only the DISPLAYED header text is fixed — the actual
signal filtering still uses the user's typed % exactly as before
(the typed % controls which signals pass, the round-robin, the
sparse-hour fill, everything). The template is shared by all 4 FS
modes (OTC, Blackout, Whiteout, Real Market), so one change covers
all of them.
"""
from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
sys.path.insert(0, str(Path(__file__).resolve().parent))

from bot import handlers  # noqa: E402


def test_fix26_header_pct_95_shows_80():
    """Header built with pct=95 shows "Avoid Below 80%" and never
    "Avoid Below 95%" (the case Saiful screenshotted: Blackout FS
    with 95% typed)."""
    head = handlers._futures_template_head("BLACKOUT FS", "29.11.2026", 95)
    assert "Avoid Below 80%" in head, head
    assert "Avoid Below 95%" not in head, head
    assert "95%" not in head, head
    # Rest of the header is unchanged.
    assert "FUTURE SIGNALS — BLACKOUT FS" in head, head
    assert "MTG 1 STEP" in head, head
    assert "29.11.2026" in head, head
    print("PASS Fix 26) header with pct=95 shows 'Avoid Below 80%', "
          "never 95%")


def test_fix26_header_pct_70_shows_80():
    """Header built with pct=70 shows "Avoid Below 80%" and never
    "Avoid Below 70%"."""
    head = handlers._futures_template_head("OTC FS", "29.11.2026", 70)
    assert "Avoid Below 80%" in head, head
    assert "Avoid Below 70%" not in head, head
    assert "70%" not in head, head
    print("PASS Fix 26) header with pct=70 shows 'Avoid Below 80%', "
          "never 70%")


def test_fix26_header_pct_100_shows_80():
    """Header built with pct=100 shows "Avoid Below 80%" and never
    "Avoid Below 100%"."""
    head = handlers._futures_template_head("OTC FS", "29.11.2026", 100)
    assert "Avoid Below 80%" in head, head
    assert "Avoid Below 100%" not in head, head
    print("PASS Fix 26) header with pct=100 shows 'Avoid Below 80%', "
          "never 100%")


def test_fix26_header_all_modes():
    """All 4 FS modes show "Avoid Below 80%" with pct=95 typed —
    the template is shared, so one change covers every mode."""
    for mode in ("OTC FS", "BLACKOUT FS", "WHITEOUT FS", "REAL"):
        head = handlers._futures_template_head(mode, "29.11.2026", 95)
        assert "Avoid Below 80%" in head, (mode, head)
        assert "Avoid Below 95%" not in head, (mode, head)
    print("PASS Fix 26) all 4 FS modes show 'Avoid Below 80%' with "
          "pct=95 typed")


def main():
    test_fix26_header_pct_95_shows_80()
    test_fix26_header_pct_70_shows_80()
    test_fix26_header_pct_100_shows_80()
    test_fix26_header_all_modes()
    print("ALL FIX 26 TESTS PASSED")


if __name__ == "__main__":
    main()
