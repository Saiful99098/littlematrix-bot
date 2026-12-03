"""Signal FILTER — rebuilt (the owner, 2026-11-28).

The old Aston/Newexe filter is dropped from the bot. The new filter
works on ANY signal list the user pastes: each line's asset is
analysed from the candle database and the line is kept only when
all three agree:

1) WIN % — over the past N days, how often did the candle at that
   HH:MM go in the line's direction (CALL = green, PUT = red)?
   DOJI days are excluded. Keep when win % >= the typed threshold.
   Fix 67 (the owner, 2026-12-03): the win% is MTG1-aware, like
   FS Fix 65/66 — an M1 loss is a win when the NEXT minute's
   candle went the same direction, so win% = (M1 wins + MTG1
   wins) / voting days. No MTG / Non-MTG button — every line is
   checked by the MTG method.
2) TREND — the asset's EMA9/21 trend (last 60 closes today) must
   agree with the line's direction. When there are not enough
   candles to compute a trend, this check is skipped, not failed.
3) BLACKOUT / WHITEOUT — the T-1 candle theory: over the past N
   days, was the T candle mostly OPPOSITE to the T-1 candle
   (Blackout) or the SAME as the T-1 candle (Whiteout)? The line is
   kept only when its direction matches the direction the dominant
   pattern predicts for T. A tie (no dominant pattern) is neutral
   and passes.

The output keeps the input's lines exactly as pasted (same format),
only the kept ones, with a summary of how many were kept.

Fix 34 (the owner, 2026-11-30) — the lab asks WHICH signal type
first: OTC, Blackout, Whiteout or Real Market. OTC / Real Market
lines carry a CALL/PUT direction (unchanged logic). Blackout /
Whiteout lines carry NO direction — the direction is derived from
the T-1 candle (Blackout = opposite T-1, Whiteout = same as T-1)
and the win% is how often T went that way over the selected days.
Fix 37 (the owner, 2026-11-30) — the result shows each kept line
exactly as it was pasted: a Blackout/Whiteout line without a
direction shows NO direction and NO mode marker
("BTCUSD-OTC,10:02 M1"), a line pasted WITH a direction keeps it.
The derived direction is used only inside the filter (trend
check) and is no longer written back onto the line. The leading
non-signal lines of the paste (the FS header, date included) are
kept as the result's header, so the output looks like the list
the user pasted.
"""
from __future__ import annotations

import re

from .signal_engine import (
    candle_direction,
    normalize_candle,
    trend_direction,
)

LINE_RE = re.compile(
    r"^\s*([A-Za-z0-9]+(?:[-_][A-Za-z]+)?)\s*,\s*(\d{1,2}:\d{2})\s+M1(?:\s+(CALL|PUT))?\s*$",
    re.IGNORECASE,
)


def parse_line(line):
    """Parse one pasted signal line. The trailing CALL/PUT is
    optional (Fix 34): Blackout/Whiteout lines carry no direction
    ("BTCUSD-OTC,09:02 M1") and parse with direction None — the
    caller derives the direction from T-1. OTC / Real Market
    lines still need a direction; the caller rejects a None
    direction in those modes."""
    m = LINE_RE.match(line.strip())
    if not m:
        return None
    asset = m.group(1).upper()
    h, mi = m.group(2).split(":")
    hhmm = f"{int(h):02d}:{int(mi):02d}"
    direction = m.group(3).upper() if m.group(3) else None
    return {"asset": asset, "hhmm": hhmm, "direction": direction}


def _prev_hhmm(hhmm):
    """The minute before HH:MM (T-1), or None for 00:00."""
    h, m = hhmm.split(":")
    total = int(h) * 60 + int(m) - 1
    if total < 0:
        return None
    return f"{total // 60:02d}:{total % 60:02d}"


def _next_minute(date, hhmm):
    """The minute after HH:MM on `date` — (hhmm, date). 23:59
    rolls to the next day's 00:00 (Fix 67: the T+1 for a
    23:59 signal lives on the next calendar day)."""
    from datetime import datetime, timedelta

    h, m = hhmm.split(":")
    total = int(h) * 60 + int(m) + 1
    if total >= 1440:
        d = datetime.strptime(date, "%Y-%m-%d") + timedelta(days=1)
        return "00:00", d.strftime("%Y-%m-%d")
    return f"{total // 60:02d}:{total % 60:02d}", date


def _today_str():
    from datetime import datetime, timedelta, timezone

    return (datetime.now(timezone.utc) + timedelta(hours=6)).strftime("%Y-%m-%d")


def _win_rate_and_pattern(db, asset, hhmm, direction, days, today):
    """(win_rate, votes, pattern_info) for one signal line over
    `days` completed days before `today`.

    Fix 67 — win_rate is MTG1-aware (like FS Fix 65/66): a day
    is a win when the T candle went `direction` (M1 win) OR
    when T went the other way but the NEXT minute's (T+1)
    candle went `direction` (MTG1 recovery). Win% = (M1 wins
    + MTG1 wins) / voting days. The T+1 candle is read from
    the DB with the same get_candle call as T (one indexed
    lookup per voting day); 23:59's T+1 is the next day's
    00:00; a missing / DOJI T+1 recovers nothing — the loss
    stands. DOJI T days still cast no vote, as before.

    votes is how many days voted (non-DOJI T). pattern_info
    is (pattern, t1_calls, t1_puts, blackout, whiteout,
    mtg_blackout, mtg_whiteout) where pattern is "BLACKOUT" /
    "WHITEOUT" / None (M1-based, as before) and blackout /
    whiteout are the raw M1 day counts (days where T went
    opposite / same as that day's T-1). mtg_blackout /
    mtg_whiteout are the MTG1-aware counts: a day counts for
    a mode when T went that mode's way OR when T went the
    other way but T+1 went the mode's way — so one day can
    count for both modes (M1 win one way, MTG1 recovery the
    other), and each mode's win% is its mtg count / the same
    vote base (blackout + whiteout). Fix 34 added the two raw
    counts so the Blackout/Whiteout filter can compute its win%
    from them without re-running the DB loop.
    """
    from .candles_db import normalize_asset_name

    asset = normalize_asset_name(asset)
    dates = db.get_dates(asset) if hasattr(db, "get_dates") else []
    dates = [d for d in dates if d < today][-days:]
    if not dates:
        return None, 0, (None, 0, 0, 0, 0, 0, 0)
    t1 = _prev_hhmm(hhmm)
    wins = 0
    votes = 0
    blackout = 0
    whiteout = 0
    mtg_blackout = 0
    mtg_whiteout = 0
    t1_calls = 0
    t1_puts = 0
    for date in dates:
        c = db.get_candle(asset, date, hhmm)
        if not c:
            continue
        t_dir = candle_direction(normalize_candle(c))
        # candle_direction returns "DOJI" (never None) for a DOJI
        # candle — a DOJI T day casts no vote (Fix 34: the old
        # `is None` guard never fired, so DOJI T days diluted the
        # win% and DOJI T-1 days were all counted as Blackout).
        if t_dir not in ("CALL", "PUT"):
            continue
        votes += 1
        # Fix 67: the T+1 candle (same DB, one indexed lookup).
        # Needed for the fixed-direction recovery below and for
        # the MTG1-aware BW counts — fetched once per voting day.
        n_hhmm, n_date = _next_minute(date, hhmm)
        c_next = db.get_candle(asset, n_date, n_hhmm)
        n_dir = (candle_direction(normalize_candle(c_next))
                 if c_next else None)
        if n_dir not in ("CALL", "PUT"):
            n_dir = None
        if t_dir == direction:
            wins += 1
        elif n_dir == direction:
            # MTG1 recovery — the M1 loss wins on the next minute.
            wins += 1
        if t1:
            c1 = db.get_candle(asset, date, t1)
            if c1:
                t1_dir = candle_direction(normalize_candle(c1))
                if t1_dir == "CALL":
                    t1_calls += 1
                elif t1_dir == "PUT":
                    t1_puts += 1
                # A DOJI T-1 has no direction to be opposite/same
                # to — it votes neither way.
                if t1_dir in ("CALL", "PUT"):
                    if t_dir != t1_dir:
                        blackout += 1
                        # M1 Blackout win already; a T+1 that went
                        # the same way as T-1 also wins Whiteout
                        # via MTG1.
                        mtg_blackout += 1
                        if n_dir == t1_dir:
                            mtg_whiteout += 1
                    else:
                        whiteout += 1
                        # M1 Whiteout win already; a T+1 that went
                        # opposite T-1 also wins Blackout via MTG1.
                        mtg_whiteout += 1
                        if n_dir is not None and n_dir != t1_dir:
                            mtg_blackout += 1
    if votes == 0:
        return None, 0, (None, 0, 0, 0, 0, 0, 0)
    pattern = None
    if blackout > whiteout:
        pattern = "BLACKOUT"
    elif whiteout > blackout:
        pattern = "WHITEOUT"
    return wins / votes, votes, (pattern, t1_calls, t1_puts,
                                 blackout, whiteout,
                                 mtg_blackout, mtg_whiteout)


def _trend_agrees(db, asset, direction, today):
    """True when the EMA9/21 trend agrees with `direction`, False
    when it disagrees, None when there is not enough data."""
    try:
        candles = db.get_candles(asset, today)
    except Exception:
        return None
    closes = [normalize_candle(c)["close"] for c in candles]
    if len(closes) < 21:
        return None
    trend = trend_direction(closes)
    if direction == "CALL":
        return trend == "UP"
    return trend == "DOWN"


def _today_t1_direction(db, asset, hhmm, today):
    """Direction ("CALL" / "PUT") of TODAY's T-1 candle at `hhmm`,
    or None when today's T-1 candle is missing or DOJI (Fix 34).
    Used to derive a Blackout/Whiteout signal's direction for
    today and to check the trend against it."""
    from .candles_db import normalize_asset_name

    t1 = _prev_hhmm(hhmm)
    if not t1:
        return None
    try:
        c = db.get_candle(normalize_asset_name(asset), today, t1)
    except Exception:
        return None
    if not c:
        return None
    direction = candle_direction(normalize_candle(c))
    # A DOJI T-1 has no direction — report it as missing.
    return direction if direction in ("CALL", "PUT") else None


def filter_one_line_bw(db, line, days, pct, today, mode):
    """Check ONE Blackout/Whiteout signal line — a line with NO
    direction on it (Fix 34). Returns (kept, detail) with the
    same 5-tuple detail shape as filter_one_line.

    The win% is the share of usable days where T went the way
    the mode predicts: opposite to that day's T-1 (Blackout) or
    the same as that day's T-1 (Whiteout). Usable days are the
    ones where BOTH T and T-1 are non-DOJI (their count is
    blackout + whiteout) — a day with a DOJI T-1 has no T-1
    direction to be opposite/same to, so it votes neither way,
    just like a DOJI T day is excluded from the OTC win%.

    Fix 67 — the win% is MTG1-aware (like FS Fix 65/66): a day
    where T went the WRONG way still wins when the NEXT
    minute's (T+1) candle went the mode's way, so the win% is
    the MTG1-aware count / the same vote base. Dominance is
    judged on the same MTG1-aware counts.

    The line is kept only when (a) that win% >= the typed %,
    (b) the mode's pattern is strictly dominant (blackout >
    whiteout for Blackout, whiteout > blackout for Whiteout — a
    tie has no dominant pattern and drops the line), and (c) the
    EMA trend agrees with the derived direction for TODAY
    (opposite / same as today's T-1 at that HH:MM). When today's
    T-1 is missing or DOJI the trend check is skipped, not
    failed. A line with no usable days is dropped as "no data".

    Fix 37: the derived direction is used ONLY for the trend
    check — it is NOT written back onto the line. The result
    shows the line exactly as pasted (no direction, no marker),
    so line["direction"] stays None for a direction-less line.
    """
    mode = (mode or "BLACKOUT").upper()
    if mode not in ("BLACKOUT", "WHITEOUT"):
        mode = "BLACKOUT"
    _win_rate, _votes, pat = _win_rate_and_pattern(
        db, line["asset"], line["hhmm"], "CALL", days, today)
    if _win_rate is None:
        return False, (line, None, None, False, "no data")
    pattern, t1_calls, t1_puts, blackout, whiteout, \
        mtg_blackout, mtg_whiteout = pat
    bw_votes = blackout + whiteout
    if bw_votes == 0:
        return False, (line, None, None, False, "no data")
    if mode == "BLACKOUT":
        win_rate = mtg_blackout / bw_votes
        dominant = mtg_blackout > mtg_whiteout
    else:  # WHITEOUT
        win_rate = mtg_whiteout / bw_votes
        dominant = mtg_whiteout > mtg_blackout
    if win_rate * 100 < pct:
        return False, (line, win_rate, mode, False,
                       f"win {win_rate * 100:.0f}% < {pct}%")
    if not dominant:
        if mtg_blackout == mtg_whiteout:
            reason = "no dominant pattern (tie)"
        else:
            other = "WHITEOUT" if mode == "BLACKOUT" else "BLACKOUT"
            reason = f"{other} dominates, not {mode}"
        return False, (line, win_rate, pattern, False, reason)
    # Derived direction for today: today's T-1 when it exists
    # (that is the direction the user would trade today), else
    # the T-1 majority across the selected days — the same
    # derivation the FS engine uses for Blackout/Whiteout.
    t1_today = _today_t1_direction(db, line["asset"], line["hhmm"], today)
    if t1_today is not None:
        if mode == "BLACKOUT":
            derived = "PUT" if t1_today == "CALL" else "CALL"
        else:
            derived = t1_today
        trend = _trend_agrees(db, line["asset"], derived, today)
        if trend is False:
            return False, (line, win_rate, mode, False, "trend disagrees")
    else:
        t1_majority = "CALL" if t1_calls >= t1_puts else "PUT"
        if mode == "BLACKOUT":
            derived = "PUT" if t1_majority == "CALL" else "CALL"
        else:
            derived = t1_majority
    # Fix 37: the derived direction is NOT written back onto the
    # line — the result shows the line exactly as pasted.
    return True, (line, win_rate, mode, True, "")


def filter_one_line(db, line, days, pct, today, mode="OTC"):
    """Check ONE parsed signal line against the DB. Returns
    (kept, detail) where detail is (line, win_rate, pattern, kept,
    reason).

    mode (Fix 34): "OTC" / "REAL" use the fixed-direction logic
    below. "BLACKOUT" / "WHITEOUT" with a line that carries NO
    direction use filter_one_line_bw (direction derived from
    T-1); a BW line WITH a direction is checked with the
    fixed-direction logic below — be lenient, don't reject a
    usable line."""
    mode = (mode or "OTC").upper()
    if mode in ("BLACKOUT", "WHITEOUT") and not line.get("direction"):
        return filter_one_line_bw(db, line, days, pct, today, mode)
    win_rate, votes, pat = _win_rate_and_pattern(
        db, line["asset"], line["hhmm"], line["direction"], days, today)
    if win_rate is None:
        return False, (line, None, None, False, "no data")
    # Fix 67: win_rate is MTG1-aware now (M1 wins + MTG1
    # recoveries) — the pattern check below still uses the
    # M1-based dominant pattern, and the trend check is
    # unchanged; only the win% gate moved to MTG1.
    pattern, t1_calls, t1_puts, _blackout, _whiteout, \
        _mtg_blackout, _mtg_whiteout = pat
    # Pattern check: the line's direction must match the
    # direction the dominant Blackout/Whiteout pattern predicts.
    pattern_ok = True
    if pattern == "BLACKOUT":
        t1_majority = "CALL" if t1_calls >= t1_puts else "PUT"
        expected = "PUT" if t1_majority == "CALL" else "CALL"
        pattern_ok = line["direction"] == expected
    elif pattern == "WHITEOUT":
        t1_majority = "CALL" if t1_calls >= t1_puts else "PUT"
        pattern_ok = line["direction"] == t1_majority
    trend = _trend_agrees(db, line["asset"], line["direction"], today)
    if win_rate * 100 < pct:
        return False, (line, win_rate, pattern, False,
                       f"win {win_rate * 100:.0f}% < {pct}%")
    if not pattern_ok:
        return False, (line, win_rate, pattern, False,
                       f"{pattern} says the other way")
    if trend is False:
        return False, (line, win_rate, pattern, False, "trend disagrees")
    return True, (line, win_rate, pattern, True, "")


def filter_signals_by_db(db, lines, days, pct, today=None, mode="OTC",
                         progress=None):
    """Filter parsed signal lines against the DB. Returns
    (kept, stats) where kept is the list of kept line dicts (same
    order as the input) and stats is {"total", "kept", "dropped",
    "no_data", "details": [(line, win_rate, pattern, kept, reason)]}.
    mode (Fix 34) is passed through to filter_one_line: lines
    without a direction are only meaningful in BLACKOUT/WHITEOUT
    mode. Fix 37: a kept line keeps its pasted format — a
    Blackout/Whiteout line without a direction keeps
    direction None (the derived direction is not written back).
    `progress` (Fix 73, optional): a dict the filter writes
    {"done": i, "total": n} into after each line, so a caller
    running this in a worker thread can poll the progress on the
    event loop without any Telegram I/O in the thread."""
    today = today or _today_str()
    kept = []
    details = []
    no_data = 0
    for i, line in enumerate(lines):
        ok, detail = filter_one_line(db, line, days, pct, today, mode)
        if ok:
            kept.append(line)
        elif detail[4] == "no data":
            no_data += 1
        details.append(detail)
        if progress is not None:
            progress["done"] = i + 1
            progress["total"] = len(lines)
    stats = {
        "total": len(lines),
        "kept": len(kept),
        "dropped": len(lines) - len(kept),
        "no_data": no_data,
        "details": details,
    }
    return kept, stats


def progress_bar(pct):
    """A download-style progress bar: 10 blocks + the %."""
    filled = max(0, min(10, int(pct / 10)))
    return "█" * filled + "░" * (10 - filled) + f" {pct:.0f}%"


def format_filter_body(kept):
    """The kept lines in exactly the input's format, plain text.
    Fix 37: a kept line is shown exactly as it was pasted — a line
    without a direction shows none and no mode marker
    ("BTCUSD-OTC,10:02 M1"), a line pasted WITH a direction keeps
    it ("BTCUSD-OTC,09:02 M1 CALL"). Empty result: one plain line.
    Fix 59: the caller wraps this body in a monospace block; the
    summary lives OUTSIDE it (see format_filter_summary)."""
    if kept:
        lines = []
        for s in kept:
            ln = f"{s['asset']},{s['hhmm']} M1"
            if s.get("direction"):
                ln += f" {s['direction']}"
            lines.append(ln)
        return "\n".join(lines)
    return "No signals passed the filter."


def format_filter_summary(stats, days, pct, mode="OTC"):
    """The 'Filtered: X/Y kept (...)' summary line, plain text.
    Fix 59: the handler renders this line OUTSIDE the monospace
    block with a premium emoji — a <tg-emoji> tag does not render
    inside <code>. The summary still names the mode for
    Blackout/Whiteout, so the mode is not lost."""
    mode = (mode or "OTC").upper()
    if mode in ("BLACKOUT", "WHITEOUT"):
        scope = f"{mode.title()}, {days} days, win >= {pct}%"
    else:
        scope = f"{days} days, win >= {pct}%"
    return (f"Filtered: {stats['kept']}/{stats['total']} kept "
            f"({scope})")


def format_filter_result(kept, stats, days, pct, mode="OTC"):
    """The kept lines in exactly the input's format, plus a summary.
    The kept lines are returned as plain text (the caller wraps them
    in a monospace code block, as the input list is shown). Fix 37:
    a kept line is shown exactly as it was pasted — a line without
    a direction shows none and no mode marker
    ("BTCUSD-OTC,10:02 M1"), a line pasted WITH a direction keeps
    it ("BTCUSD-OTC,09:02 M1 CALL"). The summary still names the
    mode for Blackout/Whiteout, so the mode is not lost."""
    return (format_filter_body(kept) + "\n\n"
            + format_filter_summary(stats, days, pct, mode))
