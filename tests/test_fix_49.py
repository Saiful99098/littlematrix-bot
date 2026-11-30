"""Fix 49 — every chart carries a straight, very light
"LITTLE MATRIX" watermark, and every chart title ends with
" QUOTEX" (the owner, 2026-11-30).

Run: python tests/test_fix_49.py

a) chart_title() appends " QUOTEX" to a signal line
   ("CADCHF-OTC 16:24 M1 PUT" -> "... PUT QUOTEX"), is idempotent,
   and leaves None/empty titles alone. All six call-site title
   shapes (Auto Live signal/result, Checker loss candle, AI Signal,
   Candle Scan, Trend Scan) get the suffix.
b) _draw_watermark() draws a straight, horizontal, VERY LIGHT
   watermark: on a blank dark chart background the strokes are
   present (centre band) but no pixel is brighter than 80 — barely
   visible, never distracting.
c) draw_candles_png() and draw_trend_png() both call the watermark
   (spy) and still render a valid PNG end-to-end (single candle,
   60 candles, win/loss marks, highlight) — nothing else changed.
"""
from __future__ import annotations

import io
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
sys.path.insert(0, str(Path(__file__).resolve().parent))

from PIL import Image  # noqa: E402

from bot import chart  # noqa: E402
from bot.chart import (  # noqa: E402
    BG, WATERMARK_ALPHA, WATERMARK_TEXT, _draw_watermark, chart_title,
    draw_candles_png, draw_trend_png)

PNG_MAGIC = b"\x89PNG\r\n\x1a\n"

# The six title shapes used by the chart call sites.
TITLES = [
    "CADCHF-OTC 16:24 M1 PUT",          # Auto Live signal
    "CADCHF-OTC 16:24 M1 PUT",          # Auto Live result
    "BTCUSD-OTC 09:02 M1 CALL",         # Checker loss candle
    "EURUSD-OTC — AI Signal",           # AI Signal chart
    "NZDCHF-OTC — last 30 candles",     # Candle Scan chart
    "EURUSD-OTC — trend (EMA9/21 + RSI)",  # Trend Scan chart
]


def _candles(n=30, start=100.0):
    """n normalized candles, gently rising then falling."""
    rows = []
    price = start
    for i in range(n):
        price += 0.05 if i % 2 == 0 else -0.03
        rows.append({"datetime": None, "hhmm": f"{9 + i // 60:02d}:{i % 60:02d}",
                     "open": price - 0.02, "high": price + 0.05,
                     "low": price - 0.05, "close": price})
    return rows


def test_chart_title_quotex():
    """a) Every chart title ends with " QUOTEX"."""
    assert chart_title("CADCHF-OTC 16:24 M1 PUT") == \
        "CADCHF-OTC 16:24 M1 PUT QUOTEX"
    # Idempotent — never "QUOTEX QUOTEX".
    assert chart_title("CADCHF-OTC 16:24 M1 PUT QUOTEX") == \
        "CADCHF-OTC 16:24 M1 PUT QUOTEX"
    assert chart_title(None) is None
    assert chart_title("") == ""
    for t in TITLES:
        out = chart_title(t)
        assert out.endswith(" QUOTEX"), out
        assert out.count("QUOTEX") == 1, out
    print("PASS a) chart_title appends ' QUOTEX' (idempotent, None/'' safe)")


def test_watermark_very_light():
    """b) Straight, horizontal, VERY LIGHT watermark on a blank
    background: strokes present in the centre band, but nothing
    brighter than 80 — barely visible."""
    img = Image.new("RGB", (720, 420), BG)
    out = _draw_watermark(img)
    assert out.size == (720, 420)
    assert out.mode == "RGB"
    px = out.load()
    strokes = 0
    brightest = 0
    # Centre band where the watermark sits (middle third).
    for y in range(140, 280):
        for x in range(60, 660):
            r, g, b = px[x, y]
            brightest = max(brightest, r, g, b)
            # A watermark stroke: clearly above the dark background
            # and near-grey (white text at low alpha), not a colour.
            if r > BG[0] + 8 and abs(r - g) <= 10 and abs(g - b) <= 12:
                strokes += 1
    assert strokes >= 30, f"watermark strokes not found: {strokes}"
    assert brightest < 80, f"watermark too bright: {brightest}"
    assert WATERMARK_TEXT == "LITTLE MATRIX"
    assert WATERMARK_ALPHA <= 30, WATERMARK_ALPHA  # ~0.10 alpha
    print(f"PASS b) watermark present ({strokes} stroke px) and very "
          f"light (brightest {brightest} < 80)")


def test_charts_render_with_watermark():
    """c) Both chart functions call the watermark and still render
    a valid PNG end-to-end."""
    seen = []
    orig = chart._draw_watermark

    def spy(img):
        seen.append(img.size)
        return orig(img)

    chart._draw_watermark = spy
    try:
        png = draw_candles_png(_candles(30), title="CADCHF-OTC 16:24 M1 PUT")
        assert png[:8] == PNG_MAGIC
        assert Image.open(io.BytesIO(png)).size == (720, 420)
        # Single candle, highlight + win/loss marks.
        png1 = draw_candles_png(_candles(1), highlight_idx=0, mark="win",
                                title="BTCUSD-OTC 09:02 M1 CALL")
        assert png1[:8] == PNG_MAGIC
        png2 = draw_candles_png(_candles(60), marks={5: "win", 6: "loss"},
                                title="NZDCHF-OTC — last 30 candles")
        assert png2[:8] == PNG_MAGIC
        # Trend chart (EMA + RSI) with 60 candles.
        png3 = draw_trend_png(_candles(60),
                              title="EURUSD-OTC — trend (EMA9/21 + RSI)")
        assert png3[:8] == PNG_MAGIC
        assert Image.open(io.BytesIO(png3)).size == (720, 520)
        # No title at all still works.
        png4 = draw_candles_png(_candles(10))
        assert png4[:8] == PNG_MAGIC
    finally:
        chart._draw_watermark = orig
    assert seen == [(720, 420), (720, 420), (720, 420), (720, 520),
                    (720, 420)], seen
    print("PASS c) both charts call the watermark and render valid PNGs")


if __name__ == "__main__":
    test_chart_title_quotex()
    test_watermark_very_light()
    test_charts_render_with_watermark()
    print("ALL FIX 49 TESTS PASSED")
