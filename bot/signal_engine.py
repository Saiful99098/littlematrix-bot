"""LittleMatrix signal engine — pure, unit-testable logic.

Decisions agreed with the owner (see blueprint.md):
- Per candle: C > O = CALL, C < O = PUT, C == O = DOJI.
- FUTURES SIGNAL: same HH:MM across N days, majority vote.
  1 day = 1 vote (copy, weak). 2 days: 2-0 signal, 1-1 tie skip.
  3 days: 3-0 = 100%, 2-1 = 66%.
- Quality filter IN the generator (NOT the personal filter):
  1) Win rate >= 70% for multi-day (skipped for 1 day: 1 vote is
     always 100% on paper, so it proves nothing).
  2) Strength: body >= 0.00025 and body/range >= 0.5.
     NOTE: the 0.00025 body threshold is tuned for USDMXN_otc
     (~19.9 price). It is exact for the verified sample below.
  3) Gap >= 7 minutes per asset.
  4) Trend (EMA 9 vs EMA 21): available as a separate function and
     as an OPT-IN flag. It is OFF by default in
     generate_futures_signals() because a strict EMA check drops
     4 of the 13 verified sample signals (09:18, 10:09, 10:16,
     10:24) to 9. the owner can enable it with apply_trend=True.
- Verified sample: USDMXN_otc 2026-11-21 09:00-10:59, 1 day:
  120 candles -> 118 raw signals (2 DOJI skipped) ->
  strength + gap 7 -> exactly 13 signals (see tests).
- Cross-asset filter: accuracy-first, fewer is better. Rank by
  win rate first, then real strength (body/range). A kept signal
  must be >= 7 minutes from every other kept signal (any asset),
  max 6/hour, max 12 per 2h, below 70% dropped in cross-asset mode.
  (2026-11-27: the FUTURES SIGNAL menu no longer applies the 7-min
  gap — per-asset or cross-asset — and instead filters by a
  user-typed win-rate % (70-100). Auto Live Signal keeps the gap.)
- Fix 24 (the owner, 2026-11-29): the FUTURES SIGNAL menu now
  enforces the 7-min gap again and distributes per hour
  (round-robin: each hour's best 2-3 first, min 2-3/hour, max
  6/hour), ranks in tiers (90%+ first, then 80-90%), and fills a
  sparse hour with slightly lower-% signals (5-point steps down to
  a floor of max(typed% - 20, 60%)). The DB now holds 10 days, so
  the days picker offers 1-10 days.
- Fix 63 (the owner, 2026-12-02): the per-hour top-up is OFF —
  hours vary naturally (some 1-2, some 3-6, some empty) instead
  of every hour being force-filled to exactly 3. Tiered ranking,
  max 6/hour, 7-min gap and the per-2h cap are unchanged.
- Fix 64 (the owner, 2026-12-02): the fixed 7-min gap is GONE
  from FS — gaps now emerge naturally from the data (2 min,
  9 min, 23 min...), like a real analyst's list. The only
  spacing rule left is same-move dedupe: same asset + same
  direction within 3 minutes is one trade, so the stronger
  (higher-ranked) one is kept and the weaker dropped. Different
  assets (independent trades) and opposite directions (a
  reversal) can be 1 minute apart. No randomness anywhere —
  the dedupe is a pure function of (asset, direction, time).
- Fix 65 (the owner, 2026-12-02): ALL FS signals are MTG1
  signals now — the win% is MTG1-aware in every mode. Per
  (asset, HH:MM) and day: an M1 candle win is a win; an M1
  loss is a win too when the NEXT minute's candle went the
  SAME direction (the checker's MTG1 rule — same direction,
  next minute — so the definition is consistent across the
  bot). Win% = (M1 wins + MTG1 wins) / voting days (DOJI /
  NO DATA excluded, as before). The direction is still the
  M1 majority vote; MTG1 only recovers losses, it never
  flips the direction. Fix 61 validation is MTG1-aware the
  same way (selection AND validation use the MTG1-aware
  win%). No MTG / Non-MTG button (unlike CHECKER) and no
  separate backup line — the signal format already says
  MTG1. A missing or DOJI T+1 leaves the M1 loss standing
  (no invented data); a 23:59 T candle's T+1 is the next
  day's 00:00 when that day is in the data.
- Fix 66 (the owner, 2026-12-02): MTG1-aware SELECTION is
  hardened — Fix 65's MTG1-selected list realised only 76.6%
  (MTG1 win% is noisier: 253 slots passed both gates vs 23
  M1-only, and neighbour-inflated background slots displaced
  TRUE minutes). Two gates now: (a) direct winner — M1 win%
  >= typed% AND M1 validation >= floor; (b) recovery slot —
  MTG1 win% >= typed% AND M1 win% >= max(typed% - 20, 60%)
  AND the same M1 floor in validation. Ranking is
  M1-validation-first, then MTG1 validation, then M1
  selection. MTG1 trading still helps (same M1 set scored
  89.6% MTG1-aware vs 81.2% M1-only) — only the selection
  is hardened, not the method.
- BLACKOUT / WHITEOUT (2026-11-27): signal(T) comes from the T-1
  minute's candle on each selected day — BLACKOUT flips it, WHITEOUT
  keeps it — majority vote across days. The printed line carries NO
  direction ("USDMXN-OTC,09:02 M1"); the trader decides it live
  from the T-1 candle. T=00:00 never produces a signal (its T-1
  belongs to the previous day).
- The personal filter (Aston/Newexe) is NOT here. See filters.py.
"""
from __future__ import annotations

import json
from pathlib import Path

MIN_BODY = 0.00025
MIN_BODY_RATIO = 0.5
MIN_GAP_MINUTES = 7
# Fix 64 (the owner, 2026-12-02): the fixed 7-min gap is gone
# from FS — this constant now only serves apply_gap_filter(),
# which the raw per-asset engine still uses (its default path:
# the verified USDMXN sample + diagnostics). FS itself uses
# the same-move dedupe window below instead.
SAME_MOVE_DEDUPE_MINUTES = 3
MIN_WIN_RATE = 0.70
# Relative body threshold for other assets: price * 0.0000125
# USDMXN ~19.9 -> 0.00025 (matches the verified sample),
# EURUSD ~1.08 -> 0.0000135, USDPKR ~280 -> 0.0035.
MIN_BODY_REL = 0.0000125


def _median(values):
    if not values:
        return 0.0
    s = sorted(values)
    n = len(s)
    if n % 2 == 1:
        return s[n // 2]
    return (s[n // 2 - 1] + s[n // 2]) / 2.0


def diagnose_window(days_data, asset, start="00:00", end="23:59"):
    """Return diagnostics for one window, so the bot can explain 0 signals.

    Returns dict: total, raw, doji, median_body, median_range,
    median_ratio, after_strength, after_gap.
    """
    candles = []
    for day in days_data:
        for raw in day:
            c = normalize_candle(raw)
            if not c["hhmm"]:
                continue
            if not (start <= c["hhmm"] <= end):
                continue
            candles.append(c)
    total = len(candles)
    doji = sum(1 for c in candles if c["close"] == c["open"])
    raw = total - doji
    bodies = [abs(c["close"] - c["open"]) for c in candles]
    ranges = [c["high"] - c["low"] for c in candles if c["high"] > c["low"]]
    ratios = [(abs(c["close"] - c["open"]) / (c["high"] - c["low"]))
              for c in candles if c["high"] > c["low"]]
    # Raw signals before strength (1-day: every non-DOJI minute is a signal)
    sigs = generate_futures_signals(days_data, asset, start, end)
    return {
        "total": total,
        "raw": raw,
        "doji": doji,
        "median_body": _median(bodies),
        "median_range": _median(ranges),
        "median_ratio": _median(ratios),
        "median_price": _median([c["close"] for c in candles]) if candles else 0.0,
        "after_filter": len(sigs),
    }


def is_strong(candle, min_body=MIN_BODY, min_ratio=MIN_BODY_RATIO):
    body = abs(candle["close"] - candle["open"])
    rng = candle["high"] - candle["low"]
    if rng <= 0:
        return False
    return body >= min_body and (body / rng) >= min_ratio


def is_strong_adaptive(candle, min_ratio=MIN_BODY_RATIO):
    """Strength with price-scaled body threshold (for non-USDMXN assets)."""
    price = abs(candle["close"]) or 1.0
    min_body = price * MIN_BODY_REL
    return is_strong(candle, min_body=min_body, min_ratio=min_ratio)


def normalize_candle(c):
    """Accept O/H/L/C or open/high/low/close, time/datetime.

    Returns dict with keys: datetime, hhmm, open, high, low, close.
    Live Quotex candles only have unix 'time' (no 'datetime'), so
    convert that to Asia/Dhaka datetime here, otherwise hhmm stays
    empty and the signal engine would skip the candle.
    """
    open_ = c.get("O", c.get("open"))
    high = c.get("H", c.get("high"))
    low = c.get("L", c.get("low"))
    close = c.get("C", c.get("close"))
    dt = c.get("datetime", "")
    if not dt and c.get("time") is not None:
        try:
            from datetime import datetime, timezone
            try:
                from zoneinfo import ZoneInfo
                tz = ZoneInfo("Asia/Dhaka")
            except Exception:
                from datetime import timedelta
                tz = timezone(timedelta(hours=6))
            ts = int(c["time"])
            dt = datetime.fromtimestamp(ts, tz=timezone.utc).astimezone(tz).strftime("%Y-%m-%d %H:%M:%S")
        except Exception:
            dt = ""
    hhmm = ""
    if dt and len(dt) >= 16:
        hhmm = dt[11:16]
    return {
        "datetime": dt,
        "hhmm": hhmm,
        "open": float(open_),
        "high": float(high),
        "low": float(low),
        "close": float(close),
    }


def candle_direction(c):
    """Return 'CALL', 'PUT' or 'DOJI' for one normalized candle."""
    n = c if "open" in c else normalize_candle(c)
    if n["close"] > n["open"]:
        return "CALL"
    if n["close"] < n["open"]:
        return "PUT"
    return "DOJI"


def load_json_candles(path):
    """Load a candles_*.json file. Returns (asset, [normalized candles])."""
    data = json.loads(Path(path).read_text(encoding="utf-8"))
    candles = data.get("candles", data) if isinstance(data, dict) else data
    asset = data.get("asset", "UNKNOWN") if isinstance(data, dict) else "UNKNOWN"
    norm = [normalize_candle(c) for c in candles]
    norm.sort(key=lambda x: x["datetime"])
    return asset, norm


def hhmm_to_minutes(hhmm):
    h, m = hhmm.split(":")
    return int(h) * 60 + int(m)


def majority_vote(directions):
    """Majority vote over one HH:MM across days.

    directions: list of 'CALL'/'PUT'/'DOJI' (DOJI ignored).
    Returns (direction or None, win_rate, call_votes, put_votes).
    Tie (e.g. 1-1) -> direction None.
    """
    calls = sum(1 for d in directions if d == "CALL")
    puts = sum(1 for d in directions if d == "PUT")
    total = calls + puts
    if total == 0:
        return None, 0.0, calls, puts
    if calls > puts:
        return "CALL", calls / total, calls, puts
    if puts > calls:
        return "PUT", puts / total, calls, puts
    return None, 0.5, calls, puts  # tie


def is_strong(candle, min_body=MIN_BODY, min_ratio=MIN_BODY_RATIO):
    body = abs(candle["close"] - candle["open"])
    rng = candle["high"] - candle["low"]
    if rng <= 0:
        return False
    return body >= min_body and (body / rng) >= min_ratio


def apply_gap_filter(signals, min_gap=MIN_GAP_MINUTES):
    """Keep signals at least min_gap minutes apart (time order)."""
    kept = []
    last_min = -10**9
    for s in sorted(signals, key=lambda x: x["hhmm"]):
        mins = hhmm_to_minutes(s["hhmm"])
        if mins - last_min >= min_gap:
            kept.append(s)
            last_min = mins
    return kept


def is_same_move(a, b, window=SAME_MOVE_DEDUPE_MINUTES):
    """Fix 64: True when two signals are the SAME trade — the
    same asset, the same direction, within `window` minutes of
    each other. A same-move pair is one market move listed
    twice, so only the stronger (higher-ranked) one is kept.
    Different assets are independent trades and opposite
    directions are a reversal — neither is a duplicate, however
    close in time. Pure function of (asset, direction, time):
    no randomness, same input always gives the same answer."""
    if a.get("asset") != b.get("asset"):
        return False
    if a.get("direction") != b.get("direction"):
        return False
    return abs(hhmm_to_minutes(a["hhmm"])
               - hhmm_to_minutes(b["hhmm"])) <= window


def ema(values, period):
    out = []
    if not values:
        return out
    k = 2 / (period + 1)
    e = values[0]
    for v in values:
        e = v * k + e * (1 - k)
        out.append(e)
    return out


def trend_direction(closes):
    """'UP' if EMA(9) > EMA(21) on the last close, else 'DOWN'."""
    if len(closes) < 21:
        return "UP"  # not enough data: do not block
    e9 = ema(closes, 9)[-1]
    e21 = ema(closes, 21)[-1]
    return "UP" if e9 > e21 else "DOWN"


def trend_aligned(direction, closes_up_to_time):
    """True if the signal direction matches the EMA trend."""
    trend = trend_direction(closes_up_to_time)
    if direction == "CALL":
        return trend == "UP"
    if direction == "PUT":
        return trend == "DOWN"
    return False


def rsi(closes, period=14):
    """Simple RSI (Wilder smoothing skipped for local test)."""
    if len(closes) < period + 1:
        return 50.0
    gains, losses = [], []
    for i in range(1, period + 1):
        diff = closes[-i] - closes[-i - 1]
        gains.append(max(diff, 0.0))
        losses.append(max(-diff, 0.0))
    avg_gain = sum(gains) / period
    avg_loss = sum(losses) / period
    if avg_loss == 0:
        return 100.0
    rs = avg_gain / avg_loss
    return 100 - (100 / (1 + rs))


def generate_futures_signals(days_data, asset, start="00:00", end="23:59",
                              min_win_rate=MIN_WIN_RATE,
                              apply_trend=False, apply_gap=True):
    """Build FUTURES signals from N days of candles.

    days_data: list of lists of candles (raw dicts, one list per day).
    Each list must already be for one date; candles carry 'datetime'.
    Returns list of signal dicts sorted by hhmm:
    {asset, hhmm, direction, win_rate, calls, puts, days}
    apply_gap: the >= 7 min per-asset gap filter. True keeps the
    original behaviour (verified sample + Auto Live Signal); the
    FUTURES SIGNAL menu passes False — the owner (2026-11-27)
    replaced the gap with a user-typed win-rate % threshold there.
    """
    n_days = len(days_data)
    # Per-day lookup (hhmm -> candle) for the Fix 65 MTG1
    # count below, and the global datetime -> direction map for
    # the T+1 candle (built from ALL minutes, not just the
    # window — a T+1 can sit one minute past `end`).
    by_day = []
    for day in days_data:
        lookup = {}
        for raw in day:
            c = normalize_candle(raw)
            if c["hhmm"]:
                lookup[c["hhmm"]] = c
        by_day.append(lookup)
    next_dir = _next_minute_directions(by_day)
    # Group directions + representative candle (last day) by HH:MM.
    by_minute = {}
    for day in days_data:
        for raw in day:
            c = normalize_candle(raw)
            if not c["hhmm"]:
                continue
            if not (start <= c["hhmm"] <= end):
                continue
            slot = by_minute.setdefault(c["hhmm"], {"dirs": [], "candle": c})
            d = candle_direction(c)
            if d != "DOJI":
                slot["dirs"].append(d)
            # representative candle = latest day's candle for strength
            slot["candle"] = c

    signals = []
    for hhmm in sorted(by_minute):
        slot = by_minute[hhmm]
        direction, _m1_wr, calls, puts = majority_vote(slot["dirs"])
        if direction is None:
            continue  # tie (e.g. 1-1 on 2 days) or only DOJI
        # Fix 65: the MTG1-aware win% — an M1 loss on a day is
        # a win when that day's NEXT minute went the signal
        # direction (the checker's MTG1 rule). The direction
        # stays the M1 majority; MTG1 only recovers losses.
        # A missing or DOJI T+1 leaves the loss standing.
        wins = votes = mtg_wins = 0
        for lookup in by_day:
            c = lookup.get(hhmm)
            if c is None:
                continue
            d = candle_direction(c)
            if d == "DOJI":
                continue
            votes += 1
            if d == direction:
                wins += 1
            else:
                key = _next_minute_key(c["datetime"])
                if key is not None and next_dir.get(key) == direction:
                    wins += 1
                    mtg_wins += 1
        if votes == 0:
            continue
        win_rate = wins / votes
        # Win-rate filter: only for multi-day (1-day vote is always 100%).
        if n_days >= 2 and win_rate < min_win_rate:
            continue
        signals.append({
            "asset": asset,
            "hhmm": hhmm,
            "direction": direction,
            "win_rate": win_rate,
            # Fix 66: the M1-only selection win% (majority_vote
            # already returns it) — the two-gate selection and
            # the M1-first ranking read this.
            "_m1_wr": _m1_wr,
            "calls": calls,
            "puts": puts,
            "mtg_wins": mtg_wins,
            "days": n_days,
            "_candle": slot["candle"],
        })

    signals = _apply_strength_cascade(signals)

    # Optional strict trend filter (off by default, see docstring).
    if apply_trend:
        # Build close series per asset from all days in time order.
        all_closes = []
        # For the local test we use the last day's closes in order.
        last_day = sorted(
            (normalize_candle(c) for c in days_data[-1]),
            key=lambda x: x["datetime"],
        )
        closes_by_hhmm = {}
        running = []
        for c in last_day:
            running.append(c["close"])
            closes_by_hhmm[c["hhmm"]] = list(running)
        kept = []
        for s in signals:
            closes = closes_by_hhmm.get(s["hhmm"], [])
            if closes and trend_aligned(s["direction"], closes):
                kept.append(s)
            elif not closes:
                kept.append(s)
        signals = kept

    # Gap filter (>= 7 min per asset) — only when apply_gap is True.
    if apply_gap:
        signals = apply_gap_filter(signals, MIN_GAP_MINUTES)

    return _annotate_strength(signals)


def _apply_strength_cascade(signals):
    """Strength filter (per-asset) — strict first (preserves the verified
    USDMXN 118 -> 13 result). If strict gives 0 but raw signals exist,
    relax step by step so other assets (different price scale, e.g.
    USDPKR ~280, EURUSD ~1.08) do not return 0 signals:
    1) adaptive body (price-scaled) + ratio 0.5
    2) ratio 0.4 only, no body threshold
    3) ratio 0.3 only, no body threshold
    4) strongest by body/range with gap, up to 10 signals
    Shared by generate_futures_signals() and the blackout/whiteout
    generator — both filter on the representative candle's strength.
    Signals keep their "_candle" key here; _annotate_strength() pops it.
    """
    strict = [s for s in signals if is_strong(s["_candle"])]
    if strict:
        return strict
    adaptive = [s for s in signals if is_strong_adaptive(s["_candle"])]
    if adaptive:
        return adaptive

    def _ratio_only(min_ratio):
        out = []
        for s in signals:
            c = s["_candle"]
            rng = c["high"] - c["low"]
            if rng > 0 and abs(c["close"] - c["open"]) / rng >= min_ratio:
                out.append(s)
        return out
    relaxed = _ratio_only(0.4)
    if relaxed:
        return relaxed
    relaxed = _ratio_only(0.3)
    if relaxed:
        return relaxed
    # Last resort: strongest by ratio (the gap filter, when applied
    # by the caller, re-sorts by hhmm afterwards).
    def _ratio(c):
        rng = c["high"] - c["low"]
        if rng <= 0:
            return 0.0
        return abs(c["close"] - c["open"]) / rng
    return sorted(signals, key=lambda s: -_ratio(s["_candle"]))


def _annotate_strength(signals):
    """Set real strength (body/range ratio of the representative
    candle, 0.0-1.0) and drop the internal "_candle" key.
    (Do NOT use win_rate as strength: for 1-day signals win_rate is
    always 1.0, so it ranks nothing.)"""
    for s in signals:
        c = s.get("_candle")
        if c:
            rng = c["high"] - c["low"]
            s["strength"] = (abs(c["close"] - c["open"]) / rng) if rng > 0 else 0.0
        else:
            s["strength"] = 0.0
        s.pop("_candle", None)
    return signals


def _prev_hhmm(hhmm):
    """One minute earlier, or None for 00:00 (its previous minute
    belongs to the previous day, which is not in the selected days)."""
    h, m = map(int, hhmm.split(":"))
    if h == 0 and m == 0:
        return None
    m -= 1
    if m < 0:
        h -= 1
        m = 59
    return f"{h:02d}:{m:02d}"


def _next_hhmm(hhmm):
    """One minute later, or None for 23:59 (its next minute
    belongs to the next day, which is not in the selected days
    — the caller looks at the next day's 00:00 instead when it
    has it)."""
    h, m = map(int, hhmm.split(":"))
    if h == 23 and m == 59:
        return None
    m += 1
    if m >= 60:
        h += 1
        m -= 60
    return f"{h:02d}:{m:02d}"


def _next_minute_key(dt_str):
    """'YYYY-MM-DD HH:MM:SS' -> the next minute's 'YYYY-MM-DD
    HH:MM' key, or None when the datetime does not parse.
    (Fix 65: the raw engines look the T+1 candle up by its
    datetime, so a 23:59 T candle's T+1 is the next day's
    00:00 when that day is in the data.)"""
    try:
        from datetime import datetime as _dt, timedelta as _td
        dt = _dt.strptime(dt_str[:16], "%Y-%m-%d %H:%M") + _td(minutes=1)
        return dt.strftime("%Y-%m-%d %H:%M")
    except Exception:
        return None


def _next_minute_directions(by_day):
    """{datetime 'YYYY-MM-DD HH:MM': 'CALL'/'PUT'} for every
    non-DOJI candle in the per-day lookups (Fix 65: the raw
    engines' T+1 lookup table — one map across ALL days, so
    the day boundary is crossed exactly like the SQL LEAD)."""
    out = {}
    for lookup in by_day:
        for c in lookup.values():
            d = candle_direction(c)
            if d != "DOJI" and c.get("datetime"):
                out[c["datetime"][:16]] = d
    return out


def ai_next_signal(db, asset, now=None, min_agree=4, history_days=5,
                   min_history_wr=0.60):
    """Decide the NEXT minute's direction for one asset (the owner,
    2026-11-28). Returns (direction, checks, n_candles) where
    direction is 'CALL'/'PUT' or None, and checks maps each of the
    four tests to the direction it voted for (or None). A signal
    needs at least `min_agree` checks to vote the same direction:

    1. EMA trend (EMA9 vs EMA21 over the last 60 closes today).
    2. RSI(14) zone — CALL only when 50 < RSI < 70, PUT only when
       30 < RSI < 50 (extremes and the neutral 50 give no signal).
    3. The last 3 closed candles, majority (DOJI ignored).
    4. The next minute's HH:MM over the past `history_days`
       completed days, majority vote, at least 3 voting days and
       win rate >= `min_history_wr`.

    min_agree defaults to 4 (all four agree — the high-accuracy
    rule Live Auto Signal keeps, the owner 2026-11-29). The AI
    Signal button passes 3 (any 3 of 4 agree). A tie at the top
    (e.g. 2-2) gives no signal.

    history_days defaults to 5 and min_history_wr to 0.60 (the
    behaviour the AI Signal button keeps). Live Auto Signal
    passes 8 days and the user's picked % (Fix 31, 2026-11-30).

    Pure engine logic (takes the candle DB explicitly) so both the
    AI Signal button and the Live Auto Signal loop can use it.
    `now` is a Dhaka datetime (defaults to now in Asia/Dhaka)."""
    from datetime import datetime as _dt
    from datetime import timedelta as _td
    try:
        from zoneinfo import ZoneInfo as _Z
        _tz = _Z("Asia/Dhaka")
    except Exception:
        from datetime import timezone as _tzmod
        _tz = _tzmod(_td(hours=6))
    now = now or _dt.now(_tz)
    today = now.strftime("%Y-%m-%d")
    # Fix 46: last 60 of today via get_recent_candles() (at most 60
    # rows) instead of get_candles(today) (the full 1440) + [-60:].
    recent = [normalize_candle(c)
              for c in db.get_recent_candles(asset, 60, today)]
    checks = {"trend": None, "rsi": None, "last3": None, "history": None}
    if len(recent) < 21:
        return None, checks, len(recent)
    closes = [c["close"] for c in recent]
    # 1. EMA trend.
    trend = trend_direction(closes)
    if trend == "UP":
        checks["trend"] = "CALL"
    elif trend == "DOWN":
        checks["trend"] = "PUT"
    # 2. RSI zone.
    value = rsi(closes)
    if 50 < value < 70:
        checks["rsi"] = "CALL"
    elif 30 < value < 50:
        checks["rsi"] = "PUT"
    # 3. Last 3 closed candles, majority.
    last3 = [candle_direction(c) for c in recent[-3:]]
    votes = [d for d in last3 if d in ("CALL", "PUT")]
    if votes and votes.count("CALL") != votes.count("PUT"):
        checks["last3"] = ("CALL" if votes.count("CALL") > votes.count("PUT")
                           else "PUT")
    # 4. The next minute's HH:MM over the past `history_days`
    # completed days (Fix 31: Live Auto Signal uses 8, the AI
    # Signal button keeps the default 5).
    next_min = (now.replace(second=0, microsecond=0) + _td(minutes=1))
    hhmm = next_min.strftime("%H:%M")
    dates, _ = available_signal_dates(db, asset, history_days, now=now)
    # Fix 48 (load test, 2026-11-30): the old code loaded
    # `history_days` FULL days via load_days_from_db() (7200 rows)
    # and scanned each day for the one candle at hhmm. get_candle()
    # (Fix 42, O(1) indexed lookup) returns that same candle
    # directly — identical directions, ~1440x fewer rows.
    dirs = []
    for date in dates:
        c = db.get_candle(asset, date, hhmm)
        if c is not None:
            dirs.append(candle_direction(c))
    direction, win_rate, calls, puts = majority_vote(dirs)
    if direction and (calls + puts) >= 3 and win_rate >= min_history_wr:
        checks["history"] = direction
    # A signal when at least `min_agree` checks vote the same
    # direction (the owner, 2026-11-29: AI Signal uses 3 of 4;
    # Live Auto Signal keeps 4). A tie at the top gives no signal.
    call_votes = sum(1 for v in checks.values() if v == "CALL")
    put_votes = sum(1 for v in checks.values() if v == "PUT")
    if call_votes >= min_agree and call_votes > put_votes:
        return "CALL", checks, len(recent)
    if put_votes >= min_agree and put_votes > call_votes:
        return "PUT", checks, len(recent)
    return None, checks, len(recent)


def history_win_rate(db, asset, hhmm, history_days, now=None):
    """Fix 89 (2026-12-05): the history win rate behind check 4 of
    ai_next_signal() — the `hhmm` minute over the past
    `history_days` completed days, majority vote. Returns the win
    rate (0.0-1.0) when the vote has a direction with at least 3
    voting days, else None (too little history / tie / only
    DOJI). This mirrors check 4's vote exactly (same dates, same
    get_candle lookups, same majority_vote) WITHOUT changing
    ai_next_signal()'s return tuple, so Auto Live calls it
    separately to show Confidence in its caption; the AI Signal
    button never calls it and its behaviour is unchanged."""
    dates, _ = available_signal_dates(db, asset, history_days, now=now)
    dirs = []
    for date in dates:
        c = db.get_candle(asset, date, hhmm)
        if c is not None:
            dirs.append(candle_direction(c))
    direction, win_rate, calls, puts = majority_vote(dirs)
    if direction and (calls + puts) >= 3:
        return win_rate
    return None


def generate_prev_minute_signals(days_data, asset, start="00:00",
                                 end="23:59", mode="BLACKOUT",
                                 min_win_rate=MIN_WIN_RATE):
    """BLACKOUT / WHITEOUT signals from N days of candles.

    For a signal at time T, look at the T-1 minute's candle on each
    selected day D (the owner, 2026-11-27):
    - BLACKOUT: signal(T) = OPPOSITE of candle(T-1) direction.
    - WHITEOUT: signal(T) = SAME direction as candle(T-1).
    Majority vote across days decides signal(T); a DOJI or missing
    T-1 candle skips that day's vote. T=00:00 has no T-1 inside the
    selected days, so it never produces a signal.
    The returned direction is the voted direction (used for the
    win-rate / % filter); the bot prints these signals WITHOUT a
    direction — the trader decides it live from the T-1 candle.
    No gap filter here (the owner removed it from the FUTURES
    SIGNAL generators, 2026-11-27); the strength cascade and the
    win-rate filter are the same as generate_futures_signals().
    Returns list of signal dicts sorted by hhmm.

    Fix 41 (the owner, 2026-11-30): the dict "win_rate" is the
    TRUE win% — how often the T candle itself went in the signal
    direction over the selected days (the same definition
    _filter_win_rate judges by) — NOT the T-1 vote consistency.
    The T-1 consistency is kept in "t1_win_rate". When there are
    fewer than 2 days, or no day has a non-DOJI T candle, the
    true win% is undefined and win_rate stays the T-1
    consistency (1-day live data keeps win_rate 1.0). The
    direction logic (from the T-1 majority) is unchanged.
    """
    n_days = len(days_data)
    mode = (mode or "BLACKOUT").upper()
    if mode not in ("BLACKOUT", "WHITEOUT"):
        raise ValueError(f"unknown prev-minute mode: {mode!r}")
    # Per-day lookup: hhmm -> normalized candle.
    by_day = []
    for day in days_data:
        lookup = {}
        for raw in day:
            c = normalize_candle(raw)
            if c["hhmm"]:
                lookup[c["hhmm"]] = c
        by_day.append(lookup)

    signals = []
    start_m = hhmm_to_minutes(start)
    end_m = hhmm_to_minutes(end)
    # Fix 65: the T+1 direction map for the MTG1-aware TRUE
    # win% below (same rule as the checker: an M1 loss is a win
    # when the next minute went the signal direction).
    next_dir = _next_minute_directions(by_day)
    for mins in range(start_m, end_m + 1):
        hhmm = f"{mins // 60:02d}:{mins % 60:02d}"
        prev = _prev_hhmm(hhmm)
        if prev is None:
            continue
        votes = []
        rep = None
        for lookup in by_day:
            c = lookup.get(prev)
            if c is None:
                continue
            d = candle_direction(c)
            if d == "DOJI":
                continue
            if mode == "BLACKOUT":
                d = "PUT" if d == "CALL" else "CALL"
            votes.append(d)
            rep = c  # representative candle = last day's T-1 candle
        direction, t1_win_rate, calls, puts = majority_vote(votes)
        if direction is None:
            continue  # tie or only DOJI/missing T-1
        # Fix 41: true win% from the T candles themselves — how
        # often T went in the signal direction over the selected
        # days (non-DOJI T only), exactly as _filter_win_rate
        # recomputes it. Undefined when there is no non-DOJI T
        # candle (or < 2 days): win_rate stays the T-1
        # consistency, so 1-day data and T-less fixtures keep the
        # old behaviour.
        # Fix 65: the TRUE win% is MTG1-aware — an M1 loss on a
        # day is a win when that day's NEXT minute went the
        # signal direction (the checker's MTG1 rule).
        win_rate = t1_win_rate
        mtg_wins = 0
        # Fix 66: the M1-only TRUE win% (direct T wins only, no
        # MTG1 recoveries) — the two-gate selection and the
        # M1-first ranking read it; it falls back to the T-1
        # consistency exactly when win_rate does.
        m1_wr = t1_win_rate
        if n_days >= 2:
            t_wins = t_votes = t_m1_wins = 0
            for lookup in by_day:
                c = lookup.get(hhmm)
                if c is None:
                    continue
                d = candle_direction(c)
                if d == "DOJI":
                    continue
                t_votes += 1
                if d == direction:
                    t_wins += 1
                    t_m1_wins += 1
                else:
                    key = _next_minute_key(c["datetime"])
                    if key is not None and next_dir.get(key) == direction:
                        t_wins += 1
                        mtg_wins += 1
            if t_votes > 0:
                win_rate = t_wins / t_votes
                m1_wr = t_m1_wins / t_votes
        if n_days >= 2 and win_rate < min_win_rate:
            continue
        signals.append({
            "asset": asset,
            "hhmm": hhmm,
            "direction": direction,
            "win_rate": win_rate,
            "_m1_wr": m1_wr,
            "t1_win_rate": t1_win_rate,
            "calls": calls,
            "puts": puts,
            "mtg_wins": mtg_wins,
            "days": n_days,
            "_candle": rep,
        })

    signals = _apply_strength_cascade(signals)
    return _annotate_strength(signals)


def display_asset(asset):
    """Internal 'USDMXN_otc' -> display 'USDMXN-OTC'.

    User wants: USDMXN-OTC,09:02 M1 CALL
    Internal names use lowercase + underscore, so convert here.
    Real-market assets without _otc stay as-is, e.g. 'EURUSD'.
    """
    a = (asset or "").upper().strip()
    # USDMXN_OTC / USDMXN_otc -> USDMXN-OTC
    if a.endswith("_OTC"):
        a = a[:-4] + "-OTC"
    elif a.endswith("OTC") and "-" not in a and "_" not in a and len(a) > 3:
        # USDMXNOTC -> USDMXN-OTC (rare, be safe)
        a = a[:-3] + "-OTC"
    return a


def format_signal(asset, hhmm, direction=None):
    """One signal line. Blackout/whiteout lines carry NO direction
    (the owner, 2026-11-27): "USDMXN-OTC,09:02 M1". Pass
    direction=None for those; OTC/real lines keep CALL/PUT."""
    if direction:
        return f"{display_asset(asset)},{hhmm} M1 {direction}"
    return f"{display_asset(asset)},{hhmm} M1"


def format_signals_list(signals, asset=None, show_direction=True):
    return [format_signal(s["asset"], s["hhmm"],
                          s["direction"] if show_direction else None)
            for s in signals]


def cross_asset_filter(all_signals, max_per_hour=6, max_total=12,
                       min_win_rate=MIN_WIN_RATE, apply_dedupe=True,
                       min_per_hour=0, floor_win_rate=None):
    """Accuracy-first filter across many assets.

    all_signals: list of signal dicts with asset/hhmm/direction/win_rate
    and real 'strength' (body/range 0.0-1.0, set by
    generate_futures_signals).
    Ranking is tiered: win rate desc, then strength desc — so 90%+
    (Tier A) always comes before 80-90% (Tier B).

    Default behaviour (min_per_hour=0, the old path): drop win_rate
    < min_win_rate; max 1 per same HH:MM is NOT enforced anymore —
    Fix 64 (the owner, 2026-12-02) removed the fixed 7-min gap,
    so signals keep whatever spacing the data gives them (2 min,
    9 min, 23 min...). The only spacing rule is the same-move
    dedupe: a candidate is dropped only when an already-kept
    (higher-ranked) signal is the SAME asset + SAME direction
    within 3 minutes — one market move listed twice. Different
    assets and opposite directions are kept however close in
    time. Max max_per_hour per hour; max max_total per 2-HOUR
    segment (00:00-01:59, 02:00-03:59, ..., 22:00-23:59) — so a
    long window (00:00-23:59) gives signals across the whole day
    instead of stopping after the first 12 (the owner,
    2026-11-29). Fewer, high-accuracy signals win.

    Fix 24 (the owner, 2026-11-29) — the FUTURES SIGNAL menu passes
    min_per_hour=3 and floor_win_rate=max(typed% - 20, 60%):
    * Per-hour round-robin: each hour's best signals are taken
      first, one per round, so no hour in the window is left empty
      while candidates exist (the old global ranking clustered
      signals in the best hours).
    * Per-hour quota: min_per_hour (target 3, accept 2) to
      max_per_hour (6) per hour; the same-move dedupe is enforced
      again (Fix 64: it replaced the 7-min gap here too).
    * Sparse-hour fill: an hour still below min_per_hour after the
      primary pass is filled with the next-best signals in that
      hour at a slightly lower win rate — the threshold relaxes in
      5-point steps down to floor_win_rate. Before dropping the %,
      the secondary filters are already relaxed: strength is only a
      ranking key here (never a hard gate — the generator's strength
      cascade already relaxed it step by step), and the trend check
      is off in the FS generators. A signal is never invented: if
      an hour has fewer than min_per_hour even at the floor, it
      keeps what it has.
    Fix 63 (the owner, 2026-12-02): the FS menu now passes
    min_per_hour=0, so the round-robin and sparse-hour fill above
    do NOT run in production — the old path below (global ranking
    with caps) is the live behaviour, and hours vary naturally
    (some 1-2, some 3-6, some empty). The min_per_hour>0 path is
    kept for the unit tests and for any caller that still wants
    the guarantee.
    apply_dedupe: True (default) applies the Fix 64 same-move
    dedupe; False keeps everything that passes the win-rate and
    caps (the old apply_gap=False escape hatch, renamed — the
    7-min gap it used to switch off no longer exists anywhere
    in FS).
    """
    floor = (min_win_rate if floor_win_rate is None
             else min(floor_win_rate, min_win_rate))
    pool = [s for s in all_signals if s.get("win_rate", 0.0) >= floor]
    # Fix 61: rank validation-first when validation ran — `_val_wr`
    # (the recent-window win rate) before the selection win rate,
    # then strength. Signals without `_val_wr` (no validation:
    # < 6 days, live/sample 1-day data, Auto Live) fall back to
    # win_rate as the first key, so the order is exactly as before.
    # Fix 66: rank M1-validation-first — `_val_m1_wr` (the M1-only
    # recent-window win rate) before the MTG1-aware `_val_wr`,
    # then the M1 selection win rate. The M1 rate is the least
    # noisy quality signal: ranking by the MTG1 validation rate
    # (Fix 65) let neighbour-inflated background slots (MTG1
    # validation 100% on a forced neighbour minute) displace
    # TRUE minutes (M1 validation ~95%). Without `_val_m1_wr`
    # the fallback is the M1 selection rate `_m1_wr`, then the
    # MTG1-aware win_rate — so hand-built dicts keep working.
    pool.sort(key=lambda s: (-s.get("_learn_boost", 0),
                             -s.get("_learn_score", 0.0),
                             -s.get("_val_m1_wr",
                                    s.get("_m1_wr",
                                          s.get("win_rate", 0.0))),
                             -s.get("_val_wr", s.get("win_rate", 0.0)),
                             -s.get("_m1_wr", s.get("win_rate", 0.0)),
                             -s.get("strength", 0.0),
                             s["hhmm"], s["asset"]))
    # Fix 71: the two prepended keys are the learned-score
    # boost — slots the nightly worker stored (boost 1) rank
    # before unlearned slots (boost 0), with the stored score
    # as the tiebreak inside the learned group. Signals without
    # the keys (learning OFF, or any caller that never stamps
    # them) get 0 / 0.0, so the order is exactly as before.
    kept = []
    per_hour = {}
    per_2h = {}

    def _try_keep(s):
        """Keep s if it passes the dedupe + caps; record it. A
        rejected signal can never pass later (the kept set only
        grows), so callers drop it from the pool either way.
        Fix 64: the old >= 7-min gap check is gone — the only
        spacing rule is the same-move dedupe (same asset + same
        direction within 3 minutes of an already-kept, i.e.
        higher-ranked, signal). Candidates are tried in rank
        order, so the stronger of a same-move pair is the one
        kept."""
        mins = hhmm_to_minutes(s["hhmm"])
        if apply_dedupe and any(is_same_move(s, k) for k in kept):
            return False
        hour = s["hhmm"][:2]
        if per_hour.get(hour, 0) >= max_per_hour:
            return False
        segment = mins // 120
        if per_2h.get(segment, 0) >= max_total:
            return False
        kept.append(s)
        per_hour[hour] = per_hour.get(hour, 0) + 1
        per_2h[segment] = per_2h.get(segment, 0) + 1
        return True

    def _best_in_hour(hour, min_wr, remaining):
        """Best remaining candidate in one hour at/above min_wr, or
        None. Scans the rank-sorted pool, so Tier A comes first."""
        for s in remaining:
            if s["hhmm"][:2] == hour and s.get("win_rate", 0.0) >= min_wr:
                return s
        return None

    def _drop(s, remaining):
        try:
            remaining.remove(s)
        except ValueError:
            pass

    remaining = list(pool)
    if min_per_hour and min_per_hour > 0:
        min_per_hour = min(min_per_hour, max_per_hour)
        hours = sorted({s["hhmm"][:2] for s in remaining})
        # Phase 1 — round-robin, primary threshold: one signal per
        # hour per round, up to min_per_hour each.
        for _round in range(min_per_hour):
            for hour in hours:
                if per_hour.get(hour, 0) >= min_per_hour:
                    continue
                s = _best_in_hour(hour, min_win_rate, remaining)
                if s is None:
                    continue
                _drop(s, remaining)
                _try_keep(s)
        # Phase 2 — fill to max_per_hour with the next-best primary
        # signals, globally ranked.
        for s in list(remaining):
            if s.get("win_rate", 0.0) < min_win_rate:
                continue
            _drop(s, remaining)
            _try_keep(s)
        # Phase 3 — sparse-hour fill: relax the threshold in
        # 5-point steps down to the floor, per hour, until the hour
        # reaches min_per_hour (or the floor is reached).
        step = 0.05
        k = 1
        while True:
            thr = round(min_win_rate - step * k, 2)
            if thr < floor - 1e-9:
                break
            k += 1
            for hour in hours:
                while per_hour.get(hour, 0) < min_per_hour:
                    s = _best_in_hour(hour, thr, remaining)
                    if s is None:
                        break
                    _drop(s, remaining)
                    if not _try_keep(s):
                        # Gap/cap-blocked: try the next-best in
                        # this hour at the same threshold.
                        continue
        kept.sort(key=lambda s: (s["hhmm"], s["asset"]))
        return kept

    # Old path (min_per_hour=0): global ranking with caps.
    for s in pool:
        if s.get("win_rate", 0.0) < min_win_rate:
            continue
        _try_keep(s)
    kept.sort(key=lambda s: (s["hhmm"], s["asset"]))
    return kept


def load_days_from_db(db, asset, dates):
    """Load one list of candles per date from the candle DB.

    Returns [day1, day2, ...] in the same raw-dict shape
    generate_futures_signals() expects (datetime in Dhaka + O/H/L/C).
    Dates with no candles give an empty list (skipped by the engine).

    Fix 28: one batched range query (get_candles_multi) instead of
    one query per date — same return values, in the same order.
    DBs without the batched helper fall back to the per-date loads.
    """
    if hasattr(db, "get_candles_multi"):
        by_date = db.get_candles_multi(asset, dates)
        return [by_date.get(d, []) for d in dates]
    return [db.get_candles(asset, d) for d in dates]


def load_days_for_assets(db, assets, dates):
    """{asset: [day1, day2, ...]} for several assets at once.

    Fix 28: one query for all assets+dates (get_candles_multi_assets)
    when the DB supports it — the ALL-assets generation used to run
    one query per (asset, date). Same per-asset lists as
    load_days_from_db() would return, in the same order.
    """
    if hasattr(db, "get_candles_multi_assets"):
        by_asset = db.get_candles_multi_assets(assets, dates)
        return {a: [by_asset.get(a, {}).get(d, []) for d in dates]
                for a in assets}
    return {a: load_days_from_db(db, a, dates) for a in assets}


def available_signal_dates(db, asset, n_days, now=None):
    """The most recent `n_days` COMPLETED dates with data for an asset.

    Signals for today are built from past days, so completed days
    (before today) are used. If the DB has no completed day yet
    (e.g. first run before backfill finished), fall back to whatever
    dates exist, including today. Returns (dates, total_available).
    """
    from datetime import datetime as _dt
    try:
        from zoneinfo import ZoneInfo as _Z
        _tz = _Z("Asia/Dhaka")
    except Exception:
        from datetime import timedelta as _td, timezone as _tzmod
        _tz = _tzmod(_td(hours=6))
    today = (now or _dt.now(_tz)).strftime("%Y-%m-%d")
    all_dates = db.get_dates(asset)
    completed = [d for d in all_dates if d < today]
    pool = completed if completed else all_dates
    return pool[-n_days:], len(pool)


def generate_futures_signals_from_db(db, asset, dates, start="00:00",
                                     end="23:59", min_win_rate=MIN_WIN_RATE,
                                     apply_trend=False, apply_gap=True,
                                     days_data=None):
    """FUTURES signals from DB candles — same engine, same 4-layer
    filter, same output format as generate_futures_signals().

    dates: list of 'YYYY-MM-DD' strings (past days).
    days_data: optional preloaded [day1, day2, ...] (see
    load_days_from_db / load_days_for_assets) — when given, no DB
    query runs here; the caller already loaded the candles once
    (Fix 28: the multi-asset path loads all assets in one query)."""
    if days_data is None:
        days_data = load_days_from_db(db, asset, dates)
    return generate_futures_signals(days_data, asset, start, end,
                                    min_win_rate=min_win_rate,
                                    apply_trend=apply_trend,
                                    apply_gap=apply_gap)


def generate_prev_minute_signals_from_db(db, asset, dates, start="00:00",
                                         end="23:59", mode="BLACKOUT",
                                         min_win_rate=MIN_WIN_RATE,
                                         days_data=None):
    """BLACKOUT / WHITEOUT signals from DB candles — the T-1 engine
    (see generate_prev_minute_signals). dates: past days.
    days_data: optional preloaded days (same as above)."""
    if days_data is None:
        days_data = load_days_from_db(db, asset, dates)
    return generate_prev_minute_signals(days_data, asset, start, end,
                                        mode=mode,
                                        min_win_rate=min_win_rate)


# ---- Fix 33: the same generators, fed by SQL aggregation ---------
# CandleDB.get_minute_stats() computes the per-(asset, HH:MM)
# calls/puts + representative candle in SQL and returns only one
# small row per minute. These functions mirror
# generate_futures_signals() / generate_prev_minute_signals()
# exactly on that aggregated input: same majority vote, same
# win-rate filter (n_days = len(dates)), same strength cascade,
# same gap filter, same signal dicts (asset/hhmm/direction/
# win_rate/calls/puts/days/strength). The only thing that cannot
# be mirrored is the optional strict EMA trend check
# (apply_trend=True needs the full per-day close series, which
# the aggregation deliberately drops) — no db-mode caller uses
# it, so passing True raises instead of silently changing the
# result. stats: {hhmm: {"calls", "puts", "rep", "rep_voting"}}
# as returned by CandleDB.get_minute_stats() for one asset.


def generate_futures_signals_from_stats(stats, asset, start="00:00",
                                        end="23:59",
                                        min_win_rate=MIN_WIN_RATE,
                                        apply_trend=False, apply_gap=True,
                                        n_days=1):
    """FUTURES signals from SQL-aggregated minute stats (Fix 33).

    stats maps HH:MM -> {"calls", "puts", "rep"} (see
    CandleDB.get_minute_stats). "rep" is the newest day's candle
    at that minute — the strength cascade runs on it, exactly as
    the raw-candle engine runs on its representative candle."""
    if apply_trend:
        raise ValueError("apply_trend is not supported from aggregated "
                         "stats (the per-day close series is not kept)")
    signals = []
    for hhmm in sorted(stats):
        if not (start <= hhmm <= end):
            continue
        st = stats[hhmm]
        calls, puts = st["calls"], st["puts"]
        total = calls + puts
        if total == 0:
            continue  # only DOJI days (or no days) at this minute
        # Fix 65: the MTG1-aware win% — an M1 loss on a day is
        # a win when that day's NEXT minute went the signal
        # direction (the checker's MTG1 rule, aggregated in SQL
        # as mtg_calls / mtg_puts). The direction stays the M1
        # majority; MTG1 only recovers losses.
        if calls > puts:
            direction = "CALL"
            mtg_wins = st.get("mtg_calls", 0)
            win_rate = (calls + mtg_wins) / total
            m1_wr = calls / total
        elif puts > calls:
            direction = "PUT"
            mtg_wins = st.get("mtg_puts", 0)
            win_rate = (puts + mtg_wins) / total
            m1_wr = puts / total
        else:
            continue  # tie (e.g. 1-1 on 2 days)
        if n_days >= 2 and win_rate < min_win_rate:
            continue
        rep = st.get("rep")
        if rep is None:
            continue
        signals.append({
            "asset": asset,
            "hhmm": hhmm,
            "direction": direction,
            "win_rate": win_rate,
            # Fix 66: the M1-only selection win% — the two-gate
            # selection and the M1-first ranking read this.
            "_m1_wr": m1_wr,
            "calls": calls,
            "puts": puts,
            "mtg_wins": mtg_wins,
            "days": n_days,
            "_candle": rep,
        })

    signals = _apply_strength_cascade(signals)
    if apply_gap:
        signals = apply_gap_filter(signals, MIN_GAP_MINUTES)
    return _annotate_strength(signals)


def generate_prev_minute_signals_from_stats(stats, asset, start="00:00",
                                            end="23:59", mode="BLACKOUT",
                                            min_win_rate=MIN_WIN_RATE,
                                            n_days=1):
    """BLACKOUT / WHITEOUT signals from SQL-aggregated stats (Fix 33).

    A signal at T uses the (T-1) minute's aggregated votes:
    BLACKOUT flips them, WHITEOUT keeps them. T=00:00 never
    produces a signal. The strength cascade runs on the T-1
    minute's "rep_voting" candle (the newest non-DOJI day's T-1
    candle) — the same candle the raw engine uses as its
    representative. calls/puts in the returned dicts are the
    FLIPPED vote counts, exactly as the raw engine reports them.

    Fix 41 (the owner, 2026-11-30): the dict "win_rate" is the
    TRUE win% — how often the T candle itself went in the signal
    direction over the selected days (the same definition
    _filter_win_rate judges by: T-minute calls if the direction
    is CALL else T-minute puts, divided by all non-DOJI T
    votes). Before Fix 41 it was the T-1 vote CONSISTENCY (how
    consistently T-1 pointed one way), which ranks candidates
    that then fail Fix 30 — cross_asset_filter picked high
    T-1-consistency minutes whose T candle rarely followed, so
    at max % + max days almost every BW hour ended empty. The
    T-1 consistency is kept in "t1_win_rate". When there are
    fewer than 2 days, or the T minute has no non-DOJI votes,
    the true win% is undefined and win_rate stays the T-1
    consistency (1-day live data keeps win_rate 1.0, and
    fixtures without T candles keep the old behaviour). The
    direction logic (from the T-1 majority) is unchanged."""
    mode = (mode or "BLACKOUT").upper()
    if mode not in ("BLACKOUT", "WHITEOUT"):
        raise ValueError(f"unknown prev-minute mode: {mode!r}")
    signals = []
    start_m = hhmm_to_minutes(start)
    end_m = hhmm_to_minutes(end)
    for mins in range(start_m, end_m + 1):
        hhmm = f"{mins // 60:02d}:{mins % 60:02d}"
        prev = _prev_hhmm(hhmm)
        if prev is None:
            continue
        st = stats.get(prev)
        if not st:
            continue
        calls, puts = st["calls"], st["puts"]
        if mode == "BLACKOUT":
            calls, puts = puts, calls  # flipped votes
        total = calls + puts
        if total == 0:
            continue  # only DOJI/missing T-1 candles
        if calls > puts:
            direction, t1_win_rate = "CALL", calls / total
        elif puts > calls:
            direction, t1_win_rate = "PUT", puts / total
        else:
            continue  # tie
        # Fix 41: true win% from the T minute's aggregated votes.
        # Fix 65: the TRUE win% is MTG1-aware — win_rate_from_stats
        # counts M1 wins in the direction PLUS MTG1 recoveries
        # (an M1 loss whose next minute went the signal direction).
        # Fix 66: `_m1_wr` is the M1-only TRUE win% (no
        # recoveries) — the two-gate selection and the M1-first
        # ranking read it; it falls back to the T-1 consistency
        # exactly when win_rate does.
        win_rate = t1_win_rate
        mtg_wins = 0
        m1_wr = t1_win_rate
        if n_days >= 2:
            tst = stats.get(hhmm)
            if tst:
                wr, _votes = win_rate_from_stats(tst, direction)
                if wr is not None:
                    win_rate = wr
                    mtg_wins = mtg_wins_from_stats(tst, direction)
                m1w, _v = m1_win_rate_from_stats(tst, direction)
                if m1w is not None:
                    m1_wr = m1w
        if n_days >= 2 and win_rate < min_win_rate:
            continue
        rep = st.get("rep_voting")
        if rep is None:
            continue
        signals.append({
            "asset": asset,
            "hhmm": hhmm,
            "direction": direction,
            "win_rate": win_rate,
            "_m1_wr": m1_wr,
            "t1_win_rate": t1_win_rate,
            "calls": calls,
            "puts": puts,
            "mtg_wins": mtg_wins,
            "days": n_days,
            "_candle": rep,
        })

    signals = _apply_strength_cascade(signals)
    return _annotate_strength(signals)


# ---- Fix 61: split-window validation (the owner, 2026-12-02) ----
# Why: the bot ranked slots by the RAW historical win rate over the
# whole window, so some picked slots were just lucky (winner's
# curse) and regressed the next day — e.g. BRL 10 days at 80%
# realised 55.0% on 2026-12-01. Validation splits the selected
# days into a SELECTION window (older days: pick the signals) and
# a VALIDATION window (most recent days: prove the pick still
# holds). A slot must pass BOTH. Ranking is validation-first.
# Fix 63 (the owner, 2026-12-02): the per-hour top-up is OFF —
# validation is applied strictly and no sparse hour is topped
# up afterwards, so hours vary naturally (some 1-2, some 3-6,
# some empty). Nothing else changes: the majority vote, the
# strength cascade, the per-hour caps all work on the SELECTION
# win rate as before. (Fix 64, 2026-12-02: the 7-min gap that
# used to sit alongside them is gone — same-move dedupe only.)
# Validation needs >= 6 days; fewer days keep the old behaviour
# exactly (there is nothing meaningful to split).


def split_validation_days(n_days):
    """(selection_days, validation_days) for N selected days.

    validation = the most recent max(3, round(N/3)) days,
    selection = the rest. N < 6 -> (N, 0): no validation.
    Agreed table (the owner, 2026-12-02): 6->3+3, 10->7+3,
    12->8+4, 15->10+5, 16->11+5, 20->13+7, 22->15+7, 30->20+10."""
    if n_days < 6:
        return n_days, 0
    val = max(3, round(n_days / 3))
    return n_days - val, val


# Fix 61 refinement (the owner, 2026-12-02): the validation
# floor, per selected-days N. Each N has its own entry.
VALIDATION_FLOOR_PCT = {
    6: 60, 7: 60, 8: 60, 9: 60, 10: 60, 11: 60, 12: 60, 13: 60,
    14: 65, 15: 65, 16: 65, 17: 65, 18: 65, 19: 65,
    20: 70, 21: 70, 22: 70, 23: 70, 24: 70, 25: 70, 26: 70,
    27: 70, 28: 70, 29: 70, 30: 70,
}


def validation_floor(n_days):
    """Validation floor (as a fraction) for N selected days.

    Fix 61 refinement (the owner, 2026-12-02): an explicit
    per-day table — N = 1-5: NO validation (None), N = 6-13:
    60%, N = 14-19: 65%, N = 20-30: 70%. N > 30 (not offered
    by the picker) uses the 20-30 band (70%).

    Rationale: the floor follows the validation window size —
    val 3-4 days -> 60%, val 5-6 -> 65%, val 7-10 -> 70% — so
    the minimum-wins requirement rises with the evidence: val 3
    needs >= 2 wins, val 5 needs >= 4, val 7 needs >= 5, val 10
    needs >= 7. (The bands line up exactly because
    validation_days = max(3, round(N/3)): N 6-13 gives val 3-4,
    N 14-19 gives val 5-6, N 20-30 gives val 7-10.)"""
    if n_days < 6:
        return None
    pct = VALIDATION_FLOOR_PCT.get(n_days, 70)
    return pct / 100.0


def split_validation_dates(dates):
    """(selection_dates, validation_dates) from completed dates
    (oldest first, as recent_completed_dates() returns them).
    Validation = the most recent validation_days; selection = the
    older days. Fewer than 6 dates -> (dates, []): no validation."""
    dates = sorted(dates)
    sel_n, val_n = split_validation_days(len(dates))
    if val_n == 0:
        return dates, []
    return dates[:sel_n], dates[sel_n:]


def mtg_wins_from_stats(st, direction):
    """Fix 65: MTG1 recovery wins for one minute's aggregated
    stats in one direction — days whose M1 candle went the
    OTHER way but whose NEXT minute's candle went this way
    (the checker's MTG1 rule: same direction, next minute).
    0 when the stats carry no mtg counts (M1-only callers,
    e.g. hand-built fixtures or mtg1=False queries)."""
    if not st:
        return 0
    return (st.get("mtg_calls", 0) if direction == "CALL"
            else st.get("mtg_puts", 0))


def m1_win_rate_from_stats(st, direction):
    """Fix 66: the M1-ONLY win rate for one minute's aggregated
    stats in one direction — plain M1 wins / voting days, no
    MTG1 recoveries (the mirror of win_rate_from_stats, which
    is MTG1-aware since Fix 65). (None, 0) when there are no
    voting days. The two-gate selection needs both numbers:
    the M1 rate is the least noisy quality signal (a slot
    whose MTG1 rate is inflated only by a forced/lucky
    neighbour minute has a LOW M1 rate), so it guards the
    MTG1 rate."""
    if not st:
        return None, 0
    calls, puts = st.get("calls", 0), st.get("puts", 0)
    votes = calls + puts
    if votes == 0:
        return None, 0
    wins = calls if direction == "CALL" else puts
    return wins / votes, votes


def win_rate_from_stats(st, direction):
    """(win_rate, votes) for one minute's aggregated stats in one
    direction: wins = calls (CALL) or puts (PUT), votes = all
    non-DOJI days (DOJI excluded, exactly like majority_vote).
    (None, 0) when there are no voting days.

    Fix 65: the win rate is MTG1-aware — wins also include the
    MTG1 recoveries (M1 loss, next minute same direction), so
    a slot's win% can only rise versus the M1-only number, and
    Fix 61 validation (which reads this helper) is MTG1-aware
    the same way, in both windows."""
    if not st:
        return None, 0
    calls, puts = st.get("calls", 0), st.get("puts", 0)
    votes = calls + puts
    if votes == 0:
        return None, 0
    wins = (calls if direction == "CALL" else puts) \
        + mtg_wins_from_stats(st, direction)
    return wins / votes, votes


def annotate_validation(signals, val_stats_by_asset):
    """Fix 61: set `_val_wr` (validation-window win rate) on each
    signal dict, from the validation window's get_minute_stats()
    aggregation. OTC/Real: the validation win rate of the signal's
    own minute in its direction. Blackout/Whiteout: the TRUE win%
    of the T minute in the signal direction (the same definition
    as Fix 41's dict win_rate, but over the validation window) —
    the signal's hhmm IS its T minute in both cases. No voting
    days in the validation window -> `_val_wr` = the selection
    win rate (neutral: no recent evidence against the signal).
    Fix 66: `_val_m1_wr` is the M1-ONLY validation win rate
    (same definition, no MTG1 recoveries), with the same
    neutral fallback to the signal's M1 selection win rate.
    Returns the same list (mutated in place)."""
    for s in signals:
        st = (val_stats_by_asset or {}).get(s["asset"], {}).get(s["hhmm"])
        wr, _votes = win_rate_from_stats(st, s["direction"])
        s["_val_wr"] = s.get("win_rate", 0.0) if wr is None else wr
        m1_wr, _v = m1_win_rate_from_stats(st, s["direction"])
        s["_val_m1_wr"] = (s.get("_m1_wr", s.get("win_rate", 0.0))
                           if m1_wr is None else m1_wr)
    return signals


def generate_futures_signals_from_db_stats(db, asset, dates, start="00:00",
                                           end="23:59",
                                           min_win_rate=MIN_WIN_RATE,
                                           apply_gap=True):
    """FUTURES signals from DB candles via SQL aggregation (Fix 33):
    one get_minute_stats() query, then the stats engine. Same
    output as generate_futures_signals_from_db()."""
    stats = db.get_minute_stats([asset], dates, start, end).get(asset, {})
    return generate_futures_signals_from_stats(
        stats, asset, start, end, min_win_rate=min_win_rate,
        apply_gap=apply_gap, n_days=len(dates))


def generate_prev_minute_signals_from_db_stats(db, asset, dates,
                                               start="00:00", end="23:59",
                                               mode="BLACKOUT",
                                               min_win_rate=MIN_WIN_RATE):
    """BLACKOUT / WHITEOUT signals from DB candles via SQL
    aggregation (Fix 33). Same output as
    generate_prev_minute_signals_from_db()."""
    stats = db.get_minute_stats([asset], dates, start, end).get(asset, {})
    return generate_prev_minute_signals_from_stats(
        stats, asset, start, end, mode=mode, min_win_rate=min_win_rate,
        n_days=len(dates))
