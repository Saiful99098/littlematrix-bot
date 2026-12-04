"""Fix 83 — memory leak: permanent fix (the owner, 2026-12-04).
Render memory graph showed the bot climbing ~0.15 points/min
(~46 MB/hour) on 512 MB and OOMing — and Fix 82 did NOT change
the rate. The audit found the dominant growth was NOT the
EventRegistry Fix 82 bounded, but:

(1) fill_gaps fetched ALL assets' raw candles before storing ANY
    (~50-75 MB transient) — the 2026-12-04 Fill Gaps step
    21.6% -> 35.3% in ~6 min — and re-converted each asset's full
    raw list once per gap; the same shape in _tail_fill_attempt.
(2) _publish_live_ticks did a json.dumps + DB set_state EVERY 1 s
    poll (3,600 writes/h) although the viewer refreshes every 10 s.
(3) realtime_price capped at 1000 ticks/asset (~27 MB) with an
    O(n) pop(0) memmove per tick at the cap.
(4) per-asset history replies retained 3x (candle_v2_data + slot +
    generic event) although the bot's fetch path never reads the
    first two.
(5) deals traffic unbounded: ListInfoData + keyed win_result slots
    grew one entry per closed deal forever (the bot never calls
    check_win(), so nothing was ever released).

Run: .venv-test/bin/python tests/test_fix_83.py

(a) fill_gaps streams: a 429 on the 2nd batch still leaves batch
    1's candles in the DB (old code stored NOTHING); multi-gap /
    multi-asset correctness (same return values + DB contents).
(b) _tail_fill_attempt streams the same way (429 midway keeps
    batch 1; clean run stores everything).
(c) live-ticks publish is throttled: 200 polls (1 s) write the
    live_ticks state only a handful of times (old code: 200), and
    the stored payload stays fresh.
(d) realtime_price is a deque(maxlen=300): 400 appends keep 300;
    the drain rebinds a deque with the same maxlen (a plain []
    would lose the cap).
(e) a history reply with NO get_candle_v2 waiter retains nothing
    (candle_v2_data + slot stay empty) but still fires the generic
    candles_ready event; WITH a waiter the data IS retained.
(f) 1500 deals frames leave <= 1000 listinfodata entries and
    <= 200 win_result slots, FIFO (newest deals still resolvable
    via check_win's fast path, oldest evicted).
"""
from __future__ import annotations

import asyncio
import json
import sys
import tempfile
from collections import deque
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
sys.path.insert(0, str(Path(__file__).resolve().parent))

from test_live_stream import (  # noqa: E402
    _ClockSleep,
    _FakeClock,
    _StopLoop,
    _TickScriptSession,
    _tmp_db,
)

from bot import live_stream  # noqa: E402
from bot.candles_db import DHAKA  # noqa: E402
from bot.collector import SharedQuotexSession, fill_gaps  # noqa: E402
from bot.live_stream import _tail_fill_attempt  # noqa: E402
from bot.quotex_client import QuotexRateLimited  # noqa: E402
from pyquotex.api import QuotexAPI, REALTIME_PRICE_MAXLEN  # noqa: E402


# ---- shared fakes ------------------------------------------------------

def _seed_day_with_holes(db, asset, date_str, holes, base=1.08):
    """One full Dhaka day of candles for `asset` except the minutes
    in `holes` (list of (start_min, end_min) — end exclusive)."""
    day = datetime.strptime(date_str, "%Y-%m-%d").replace(tzinfo=DHAKA)
    rows = []
    for minute in range(1440):
        if any(s <= minute < e for s, e in holes):
            continue
        ts = day + timedelta(minutes=minute)
        o = base + (minute % 10) * 0.001
        c = o + 0.001 if minute % 2 == 0 else o - 0.001
        rows.append({"ts": ts, "open": o, "high": max(o, c) + 0.001,
                     "low": min(o, c) - 0.001, "close": c})
    return db.insert_candles(asset, rows, on_conflict="nothing")


class _SpanSession:
    """Fake session returning deterministic 1-min candles for a
    span (values depend on the absolute minute, like the real
    server); raises 429 after `crash_after` fetches (None = never)."""

    def __init__(self, crash_after=None, now=None):
        self._fetched = 0
        self._crash_after = crash_after
        self.now = now or datetime.now(timezone.utc)

    async def fetch_asset_span(self, asset, seconds_back):
        self._fetched += 1
        if (self._crash_after is not None
                and self._fetched > self._crash_after):
            raise QuotexRateLimited("Quotex temporarily blocked us (429).")
        now = self.now.replace(second=0, microsecond=0)
        start = now - timedelta(seconds=int(seconds_back))
        out = []
        t = start
        while t <= now:
            i = int(t.timestamp()) // 60
            o = 1.08 + (i % 10) * 0.001
            c = o + 0.001 if i % 2 == 0 else o - 0.001
            out.append({"time": int(t.timestamp()), "open": o,
                        "high": max(o, c) + 0.001, "low": min(o, c) - 0.001,
                        "close": c})
            t += timedelta(minutes=1)
        return out


# ---- (a) fill_gaps streams ---------------------------------------------

def test_a_fill_gaps_streams_batches():
    db, _tmp = _tmp_db()
    date = "2026-11-25"
    now = datetime(2026, 11, 25, 12, 0, tzinfo=DHAKA)
    assets = [f"AST{i}_otc" for i in range(6)]
    for a in assets:
        _seed_day_with_holes(db, a, date, [(161, 513)])  # 02:41-08:32
    # The 4th fetch raises 429: the old code fetched ALL assets
    # first and stored nothing; the new code stores batch 1 first.
    session = _SpanSession(crash_after=3, now=now)
    try:
        asyncio.run(fill_gaps(db, session, date_str=date, assets=assets,
                              now=now))
    except QuotexRateLimited:
        pass
    else:
        raise AssertionError("fill_gaps should propagate the 429")
    for a in assets[:3]:
        assert len(db.get_candles(a, date)) == 1440, a
    for a in assets[3:]:
        assert len(db.get_candles(a, date)) == 1440 - 352, a
    print("PASS (a1) fill_gaps streams: 429 on batch 2 keeps batch 1 "
          "stored (3/6 assets complete)")

    # Multi-gap / multi-asset correctness: same return values and
    # DB contents as the old fetch-everything-first shape.
    db2, _tmp2 = _tmp_db()
    _seed_day_with_holes(db2, "AAA_otc", date, [(100, 150), (300, 350)])
    _seed_day_with_holes(db2, "BBB_otc", date, [(200, 260)])
    result = asyncio.run(fill_gaps(
        db2, _SpanSession(now=now), date_str=date,
        assets=["AAA_otc", "BBB_otc"], now=now))
    assert result == (2, 3, 160), result
    assert len(db2.get_candles("AAA_otc", date)) == 1440
    assert len(db2.get_candles("BBB_otc", date)) == 1440
    print("PASS (a2) fill_gaps multi-gap correctness: (2, 3, 160), "
          "both days complete")


# ---- (b) tail-fill streams ---------------------------------------------

def test_b_tail_fill_streams_batches():
    db, _tmp = _tmp_db()
    todo = [f"TL{i}_otc" for i in range(6)]
    spans = {a: 600 for a in todo}
    # 429 on the 4th fetch: batch 1 (3 assets x 11 rows) is stored.
    session = _SpanSession(crash_after=3)
    try:
        asyncio.run(_tail_fill_attempt(db, session, todo, spans))
    except QuotexRateLimited:
        pass
    else:
        raise AssertionError("_tail_fill_attempt should propagate 429")
    assert db.count_total() == 33, db.count_total()
    # Clean run: everything stored, return value is the total.
    db2, _tmp2 = _tmp_db()
    total = asyncio.run(_tail_fill_attempt(
        db2, _SpanSession(), todo, spans))
    assert total == 66, total
    assert db2.count_total() == 66
    print("PASS (b) tail-fill streams: 429 midway keeps batch 1 "
          "(33 rows); clean run stores 66")


# ---- (c) live-ticks publish throttled ----------------------------------

def test_c_publish_throttled():
    db, _tmp = _tmp_db()
    clock = _FakeClock(1_700_000_000)
    session = _TickScriptSession(clock, eth_stop=1_700_000_000 + 10 ** 6)
    writes = []
    real_safe_set = live_stream._safe_set_state

    def _counting_safe_set(db_, key, value):
        if key == live_stream._LIVE_TICKS_STATE_KEY:
            writes.append(value)
        return real_safe_set(db_, key, value)

    live_stream._safe_set_state = _counting_safe_set
    real_time = live_stream.time
    live_stream.time = clock
    try:
        asyncio.run(live_stream.live_stream_loop(
            db=db, session_factory=lambda: session,
            sleep=_ClockSleep(clock, max_calls=200)))
    except _StopLoop:
        pass
    finally:
        live_stream.time = real_time
        live_stream._safe_set_state = real_safe_set
    # 200 polls at 1 s: the old code wrote live_ticks 200 times.
    # The payload only changes once a minute (new minute + ts),
    # and the gate only fires every 5 s — a handful of writes.
    assert 1 <= len(writes) <= 10, len(writes)
    payload = json.loads(db.get_state("live_ticks"))
    assert "BTCUSD_otc" in payload and "ETHUSD_otc" in payload, payload
    assert payload["BTCUSD_otc"]["minute"].startswith("2023-11-14 22:1"), payload
    print(f"PASS (c) live-ticks publish throttled: {len(writes)} writes "
          f"over 200 polls (was 200), payload fresh")


# ---- (d) realtime_price deque ------------------------------------------

def test_d_realtime_price_deque():
    async def _run():
        api = QuotexAPI("market-qx.info", "u", "p", "en")
        buf = api.realtime_price["BTCUSD_otc"]
        assert isinstance(buf, deque), type(buf)
        assert buf.maxlen == REALTIME_PRICE_MAXLEN == 300
        for i in range(400):
            buf.append({"time": 1_700_000_000 + i, "price": 100.0})
        assert len(buf) == 300, len(buf)
        assert buf[0]["time"] == 1_700_000_000 + 100
        assert buf[-1]["time"] == 1_700_000_000 + 399
        # The drain hands the buffer over and rebinds a deque with
        # the same maxlen (a plain [] would lose the cap).
        fake = SimpleNamespace(client=SimpleNamespace(api=api))
        out = SharedQuotexSession.drain_generated_ticks(fake)
        assert out["BTCUSD_otc"] is buf
        assert len(out["BTCUSD_otc"]) == 300
        new_buf = api.realtime_price["BTCUSD_otc"]
        assert isinstance(new_buf, deque) and new_buf.maxlen == 300
        assert len(new_buf) == 0
        for i in range(400):
            new_buf.append({"time": 2_000_000_000 + i, "price": 100.0})
        assert len(new_buf) == 300, len(new_buf)

    asyncio.run(_run())
    print("PASS (d) realtime_price is a deque(maxlen=300); drain "
          "preserves the cap")


# ---- (e) history reply not retained without a waiter -------------------

def test_e_history_not_retained_without_waiter():
    async def _drive(api, frames):
        for f in frames:
            await api._on_message(f)

    api = QuotexAPI("market-qx.info", "u", "p", "en")
    frame = json.dumps({
        "asset": "BTCUSD_otc",
        "data": [[1_700_000_000, 1.0, 1.1, 0.9, 1.05]],
        "index": 123})
    asyncio.run(_drive(api, [frame] * 3))
    # No get_candle_v2 waiter: nothing retained — the bot's fetch
    # path never reads candle_v2_data or the slot.
    assert api.candle_v2_data == {}, api.candle_v2_data
    assert api.slots._candle_v2 == {}, api.slots._candle_v2
    # ...but the generic event still fired (the batch path's
    # channel is untouched).
    assert "candles_ready_BTCUSD_otc" in api.event_registry._events
    # With a real get_candle_v2 waiter, the data IS retained.
    slot = api.slots.candle_v2("ETHUSD_otc")
    frame2 = json.dumps({
        "asset": "ETHUSD_otc",
        "data": [[1_700_000_100, 2.0, 2.1, 1.9, 2.05]],
        "index": 7})
    asyncio.run(_drive(api, [frame2]))
    assert api.candle_v2_data.get("ETHUSD_otc") is not None
    assert slot.is_set()
    print("PASS (e) history reply retained only with a waiter; "
          "generic event still fires")


# ---- (f) deals bounded ---------------------------------------------------

def test_f_deals_bounded():
    async def _drive(api, n):
        for i in range(n):
            frame = json.dumps(
                {"deals": [{"id": 1_000_000 + i, "profit": 5}]})
            await api._on_message(frame)

    api = QuotexAPI("market-qx.info", "u", "p", "en")
    asyncio.run(_drive(api, 1500))
    assert len(api.listinfodata.listinfodata_dict) <= 1000, (
        len(api.listinfodata.listinfodata_dict))
    assert len(api.slots._win_result) <= 200, len(api.slots._win_result)
    # FIFO keeps the NEWEST deals: the last one is still resolvable
    # (check_win's fast path) and the oldest is evicted.
    last = api.listinfodata.get(str(1_001_499))
    assert last is not None and last["win"] == "win", last
    assert last["profit"] == 5, last
    assert "1001499" in api.slots._win_result
    assert api.slots._win_result["1001499"].is_set()
    assert "1000000" not in api.slots._win_result
    print("PASS (f) 1500 deals bounded: listinfodata <="
          f" {len(api.listinfodata.listinfodata_dict)}, win_result <="
          f" {len(api.slots._win_result)}, newest still resolvable")


# ---- runner --------------------------------------------------------------

def main():
    tests = [
        ("(a) fill_gaps streams", test_a_fill_gaps_streams_batches),
        ("(b) tail-fill streams", test_b_tail_fill_streams_batches),
        ("(c) publish throttled", test_c_publish_throttled),
        ("(d) realtime_price deque", test_d_realtime_price_deque),
        ("(e) history not retained", test_e_history_not_retained_without_waiter),
        ("(f) deals bounded", test_f_deals_bounded),
    ]
    failed = 0
    for name, fn in tests:
        print(f"Fix 83 {name} ...")
        try:
            fn()
        except AssertionError as exc:
            failed += 1
            print(f"  FAIL: {exc}")
    print(f"\nFix 83: {len(tests) - failed}/{len(tests)} passed")
    return 1 if failed else 0


if __name__ == "__main__":
    raise SystemExit(main())
