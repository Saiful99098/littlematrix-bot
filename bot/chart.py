"""Candlestick chart screenshots, drawn locally from DB candles.

No paid API, no network — the bot draws the chart itself with
Pillow and sends it as a Telegram photo. Used by Live Auto Signal
(the signal screenshot and the result screenshot, with a tick on a
winning candle and a cross on a losing one) and by the Loss Candle
report. Candles are normalized dicts (see signal_engine.
normalize_candle): {"datetime", "hhmm", "open", "high", "low",
"close"}.
"""
from __future__ import annotations

import io

BG = (22, 22, 26)        # dark ash, like the candle viewer
GRID = (58, 58, 68)
TEXT = (237, 238, 242)
MUTED = (154, 156, 168)
GREEN = (34, 197, 94)
RED = (244, 63, 94)
AMBER = (245, 158, 11)
WICK = (200, 200, 210)

WATERMARK_TEXT = "LITTLE MATRIX"
# Very light — just barely visible (alpha ~0.10), so the watermark
# never distracts from the chart (the owner, 2026-11-30, Fix 49).
WATERMARK_ALPHA = 26


def chart_title(title):
    """Chart title with the QUOTEX brand suffix (Fix 49): every
    chart title ends with " QUOTEX" — the signal line
    "CADCHF-OTC 16:24 M1 PUT" becomes
    "CADCHF-OTC 16:24 M1 PUT QUOTEX". None/empty titles stay as-is,
    and a title that already ends with " QUOTEX" is left alone."""
    if not title:
        return title
    if title.endswith(" QUOTEX"):
        return title
    return f"{title} QUOTEX"


def _draw_watermark(img):
    """Straight (horizontal), very light "LITTLE MATRIX" watermark,
    centred on the chart (Fix 49). Drawn on a separate RGBA overlay
    at ~0.10 alpha and composited, so it stays barely visible and
    never distracts from the candles. Returns a new RGB image."""
    from PIL import Image, ImageDraw, ImageFont
    overlay = Image.new("RGBA", img.size, (0, 0, 0, 0))
    od = ImageDraw.Draw(overlay)
    size = max(28, img.size[0] // 16)
    try:
        font = ImageFont.truetype("DejaVuSans-Bold.ttf", size)
    except Exception:
        try:
            font = ImageFont.truetype("DejaVuSans.ttf", size)
        except Exception:
            font = ImageFont.load_default()
    bbox = od.textbbox((0, 0), WATERMARK_TEXT, font=font)
    tw, th = bbox[2] - bbox[0], bbox[3] - bbox[1]
    x = (img.size[0] - tw) // 2 - bbox[0]
    y = (img.size[1] - th) // 2 - bbox[1]
    od.text((x, y), WATERMARK_TEXT, font=font,
            fill=(255, 255, 255, WATERMARK_ALPHA))
    return Image.alpha_composite(img.convert("RGBA"), overlay).convert("RGB")


def _fmt_price(v):
    """Same price format as the candle viewer: >=1000 -> 2 decimals,
    >=100 -> 3 decimals, else 5 decimals."""
    if abs(v) >= 1000:
        return f"{v:,.2f}"
    if abs(v) >= 100:
        return f"{v:.3f}"
    return f"{v:.5f}"


def _check_mark(draw, cx, y, size, color):
    """A tick (checkmark) drawn with lines, centered at (cx, y)."""
    draw.line([(cx - size, y), (cx - size // 3, y + size),
               (cx + size, y - size)], fill=color, width=4)


def _cross_mark(draw, cx, y, size, color):
    """A cross (X) drawn with lines, centered at (cx, y)."""
    draw.line([(cx - size, y - size), (cx + size, y + size)],
              fill=color, width=4)
    draw.line([(cx - size, y + size), (cx + size, y - size)],
              fill=color, width=4)


def draw_candles_png(candles, highlight_idx=None, mark=None,
                     title=None, width=720, height=420, marks=None):
    """Draw `candles` (a list of normalized candle dicts) as a PNG.

    `highlight_idx` marks one candle (the signal candle); `mark` is
    "win" (a green tick above it) or "loss" (a red cross above it).
    `marks` is an optional {candle_index: "win"/"loss"} map — a
    small tick (win) or cross (loss) above EVERY marked candle
    (Candle Scan marks each candle by its direction, the owner
    2026-11-29). Returns the PNG as bytes. Raises ValueError when
    there are no candles to draw."""
    from PIL import Image, ImageDraw

    rows = list(candles or [])
    if not rows:
        raise ValueError("no candles to draw")
    title = chart_title(title)
    img = Image.new("RGB", (width, height), BG)
    draw = ImageDraw.Draw(img)
    top = 34 if title else 10
    bottom = height - 26
    left = 8
    right = width - 74  # room for price labels
    lo = min(c["low"] for c in rows)
    hi = max(c["high"] for c in rows)
    if hi <= lo:
        hi = lo + 1
    pad = (hi - lo) * 0.08 or 1
    lo -= pad
    hi += pad

    def y_of(price):
        return top + (hi - price) / (hi - lo) * (bottom - top)

    # Horizontal gridlines + price labels.
    for i in range(5):
        price = lo + (hi - lo) * i / 4
        y = int(y_of(price))
        draw.line([(left, y), (right, y)], fill=GRID, width=1)
        draw.text((right + 6, y - 6), _fmt_price(price), fill=MUTED)
    if title:
        draw.text((left, 8), title, fill=TEXT)
    # Candlesticks.
    n = len(rows)
    slot = (right - left) / n
    body_w = max(2, int(slot * 0.7))
    for i, c in enumerate(rows):
        cx = int(left + slot * (i + 0.5))
        o, h, l, cl = c["open"], c["high"], c["low"], c["close"]
        color = GREEN if cl > o else (RED if cl < o else AMBER)
        draw.line([(cx, int(y_of(h))), (cx, int(y_of(l)))],
                  fill=WICK, width=1)
        y_o, y_c = int(y_of(o)), int(y_of(cl))
        if y_o == y_c:
            draw.line([(cx - body_w // 2, y_o), (cx + body_w // 2, y_o)],
                      fill=color, width=2)
        else:
            draw.rectangle([cx - body_w // 2, min(y_o, y_c),
                            cx + body_w // 2, max(y_o, y_c)],
                           fill=color)
        if highlight_idx is not None and i == highlight_idx and mark:
            my = int(y_of(h)) - 22
            if mark == "win":
                _check_mark(draw, cx, my, 9, GREEN)
            elif mark == "loss":
                _cross_mark(draw, cx, my, 9, RED)
        elif marks and i in marks:
            # Per-candle mark (Candle Scan): a small tick for an up
            # candle, a small cross for a down candle.
            my = int(y_of(h)) - 14
            if marks[i] == "win":
                _check_mark(draw, cx, my, 6, GREEN)
            elif marks[i] == "loss":
                _cross_mark(draw, cx, my, 6, RED)
    # Time labels: first, middle, last.
    for i in (0, n // 2, n - 1):
        hhmm = rows[i].get("hhmm", "")
        if not hhmm:
            continue
        cx = int(left + slot * (i + 0.5))
        draw.text((max(left, min(cx - 14, right - 30)), height - 20),
                  hhmm, fill=MUTED)
    # Last close price, bottom-right.
    last = rows[-1]
    draw.text((right + 6, bottom - 6), _fmt_price(last["close"]),
              fill=GREEN if last["close"] >= last["open"] else RED)
    # Fix 49: straight, very light "LITTLE MATRIX" watermark.
    img = _draw_watermark(img)
    out = io.BytesIO()
    img.save(out, format="PNG")
    return out.getvalue()


EMA9_COLOR = (96, 165, 250)    # blue
EMA21_COLOR = (251, 191, 36)   # amber
RSI_COLOR = (192, 132, 252)    # purple


def _rsi_series(closes, period=14):
    """RSI(period) value at each candle (None until enough closes).
    Uses the engine's rsi() helper on the closes so far."""
    from .signal_engine import rsi
    out = []
    for i in range(len(closes)):
        if i + 1 < period + 1:
            out.append(None)
        else:
            out.append(rsi(closes[:i + 1], period))
    return out


def draw_trend_png(candles, title=None, width=720, height=520):
    """Candlestick chart WITH EMA 9/21 overlay and an RSI(14) panel
    (Trend Scan, the owner 2026-11-29 — the VIEWER's chart stays
    clean by his choice, but the BOT's Trend Scan chart shows EMA
    and RSI here). Candles on top, RSI panel at the bottom.
    Returns the PNG as bytes. Raises ValueError when there are no
    candles to draw."""
    from PIL import Image, ImageDraw
    from .signal_engine import ema

    rows = list(candles or [])
    if not rows:
        raise ValueError("no candles to draw")
    title = chart_title(title)
    img = Image.new("RGB", (width, height), BG)
    draw = ImageDraw.Draw(img)
    # Layout: candle area on top, RSI panel at the bottom.
    rsi_top = height - 120
    rsi_bottom = height - 30
    top = 34 if title else 10
    bottom = rsi_top - 12
    left = 8
    right = width - 74  # room for price labels
    lo = min(c["low"] for c in rows)
    hi = max(c["high"] for c in rows)
    if hi <= lo:
        hi = lo + 1
    pad = (hi - lo) * 0.08 or 1
    lo -= pad
    hi += pad

    def y_of(price):
        return top + (hi - price) / (hi - lo) * (bottom - top)

    # Horizontal gridlines + price labels.
    for i in range(5):
        price = lo + (hi - lo) * i / 4
        y = int(y_of(price))
        draw.line([(left, y), (right, y)], fill=GRID, width=1)
        draw.text((right + 6, y - 6), _fmt_price(price), fill=MUTED)
    if title:
        draw.text((left, 8), title, fill=TEXT)
    # Candlesticks.
    n = len(rows)
    slot = (right - left) / n
    body_w = max(2, int(slot * 0.7))
    for i, c in enumerate(rows):
        cx = int(left + slot * (i + 0.5))
        o, h, l, cl = c["open"], c["high"], c["low"], c["close"]
        color = GREEN if cl > o else (RED if cl < o else AMBER)
        draw.line([(cx, int(y_of(h))), (cx, int(y_of(l)))],
                  fill=WICK, width=1)
        y_o, y_c = int(y_of(o)), int(y_of(cl))
        if y_o == y_c:
            draw.line([(cx - body_w // 2, y_o), (cx + body_w // 2, y_o)],
                      fill=color, width=2)
        else:
            draw.rectangle([cx - body_w // 2, min(y_o, y_c),
                            cx + body_w // 2, max(y_o, y_c)],
                           fill=color)
    # EMA 9/21 overlay (drawn once both have converged, from the
    # 21st candle — the seed region before that would mislead).
    closes = [c["close"] for c in rows]
    if n >= 21:
        e9 = ema(closes, 9)
        e21 = ema(closes, 21)
        for series, color in ((e9, EMA9_COLOR), (e21, EMA21_COLOR)):
            pts = []
            for i in range(20, n):
                cx = int(left + slot * (i + 0.5))
                pts.append((cx, int(y_of(series[i]))))
            if len(pts) >= 2:
                draw.line(pts, fill=color, width=2)
        draw.text((right - 118, 8), "EMA9", fill=EMA9_COLOR)
        draw.text((right - 62, 8), "EMA21", fill=EMA21_COLOR)
    # Time labels: first, middle, last.
    for i in (0, n // 2, n - 1):
        hhmm = rows[i].get("hhmm", "")
        if not hhmm:
            continue
        cx = int(left + slot * (i + 0.5))
        draw.text((max(left, min(cx - 14, right - 30)), rsi_top - 22),
                  hhmm, fill=MUTED)
    # Last close price, bottom-right of the candle area.
    last = rows[-1]
    draw.text((right + 6, bottom - 6), _fmt_price(last["close"]),
              fill=GREEN if last["close"] >= last["open"] else RED)
    # RSI(14) panel.
    draw.rectangle([left, rsi_top, right, rsi_bottom], outline=GRID)
    draw.text((left, rsi_top - 12), "RSI(14)", fill=MUTED)

    def rsi_y(v):
        return rsi_top + (100 - v) / 100.0 * (rsi_bottom - rsi_top)

    for level, label in ((70, "70"), (50, "50"), (30, "30")):
        y = int(rsi_y(level))
        draw.line([(left, y), (right, y)], fill=GRID, width=1)
        draw.text((right + 6, y - 6), label, fill=MUTED)
    rsi_vals = _rsi_series(closes)
    pts = []
    for i, v in enumerate(rsi_vals):
        if v is None:
            continue
        cx = int(left + slot * (i + 0.5))
        pts.append((cx, int(rsi_y(v))))
    if len(pts) >= 2:
        draw.line(pts, fill=RSI_COLOR, width=2)
    cur = rsi_vals[-1] if rsi_vals else None
    if cur is not None:
        draw.text((right + 6, rsi_bottom - 6), f"{cur:.1f}",
                  fill=RSI_COLOR)
    # Fix 49: straight, very light "LITTLE MATRIX" watermark.
    img = _draw_watermark(img)
    out = io.BytesIO()
    img.save(out, format="PNG")
    return out.getvalue()
