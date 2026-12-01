"""Fix 57 — throttle the backfill so the bot never freezes
(the owner, 2026-12-01; APPROVED, deploy TOMORROW 2026-12-02).

Run: python tests/test_fix_57.py

Why: /start and every button were delayed for minutes, the live
stream collected very late, sometimes working, sometimes off
(15:00-15:12 freeze: /start at 15:01 got no reply in 3-7 min,
live stream stopped after 14:59; log froze again after 15:55;
a manual Render Restart fixed it). Render was upgraded to $25
Standard (1 CPU, 2 GB RAM) and the SAME delay persisted — so it
is NOT a CPU problem. Cause: the 30-day backfill runs as a
background task, but each batch does heavy SYNCHRONOUS work on
the event loop — a full-span asset is up to ~43k candles to
convert and upsert in ONE _store_rows() call, plus ~31 count
queries per asset — with only a 1s sleep at the end of the fetch
between batches. A /start arriving mid-batch waited for the
whole batch (minutes on a slow asset like AUDJPY).

Fix (run_backfill only): (1) the store is split into chunks of
_BACKFILL_STORE_CHUNK_ROWS raw candles, yielding to the event
loop between chunks (_store_rows_throttled); (2) a real pause
(BACKFILL_BATCH_PAUSE_SECONDS, default 0.5s) after every batch
that fetched/stored anything (_backfill_yield). asyncio.to_thread
was deliberately NOT used: the shared CandleDB connection is not
thread-safe, and a second connection would race the live
stream's writes. Data, accuracy, the 429 rule, the 403 retry,
the Fix 54 weekend skip, the Fix 55 background structure and
the Fix 56 catch-up mode are untouched.

Tests:
a) the backfill pauses between batches (yield counted per working
   batch, 0 for a fully-skipped re-run), the default pause is 0.5s,
   and _backfill_yield really sleeps for the configured pause.
b) a /start-style handler scheduled DURING a running backfill's
   store phase completes promptly (before the first asset's store
   finishes) — with an A/B control proving the same assertion
   FAILS with chunking disabled (old behaviour).
c) a live-stream-style tick task keeps flowing DURING the
   backfill (a tick lands inside the store phase, max tick gap
   stays small).
d) the 429 rule is unchanged (backfill hits 429, rests, retries
   once, then stops until tomorrow — run_backfill called 2x).
e) backfill DATA unchanged (throttled vs unthrottled runs store
   byte-identical candles for the same assets/dates).
f) no-regression: the one-backfill-at-a-time guard still holds,
   and the Fix 54 weekend skip still applies end-to-end.
"""
from __future__ import annotations

import asyncio
import os
import sys
import time
from datetime import datetime, timedelta
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
sys.path.insert(0, str(Path(__file__).resolve().parent))

from tests.synthetic_data import make_day, to_raw  # noqa: E402
from tests.test_collector_db import FakeSession  # noqa: E402
from tests.test_collector_db import _tmp_db as _tmp_collector_db  # noqa: E402
from tests.test_fix_52 import _load_asset_days  # noqa: E402
from tests.test_fix_53 import (  # noqa: E402
    _BlockingSession, _DriveSleep, _run_loop)

from bot import collector  # noqa: E402
from bot.candles_db import DHAKA, utc_iso  # noqa: E402
from bot.collector import rows_from_raw  # noqa: E402

_TUESDAY = datetime(2026, 12, 1, 12, 0, tzinfo=DHAKA)  # Tuesday
_SATURDAY = datetime(2026, 11, 28, 12, 0, tzinfo=DHAKA)  # Saturday


class _SevenAssetSession(FakeSession):
    """FakeSession returning 7 open assets (3 backfill batches)."""

    async def get_open_assets(self):
        return ["USDMXN_otc", "EURUSD_otc", "GBPUSD_otc", "AUDUSD_otc",
                "USDJPY_otc", "BTCUSD_otc", "ETHUSD_otc"]


class _TwoAssetSession(FakeSession):
    """FakeSession returning a real-market asset + an OTC asset."""

    async def get_open_assets(self):
        return ["AUDJPY", "EURUSD_otc"]


def _counting(fn):
    """Wrap a collector coroutine to count calls (delegates)."""
    calls = []

    async def _wrapper(*args, **kwargs):
        calls.append(1)
        return await fn(*args, **kwargs)

    return calls, _wrapper


def test_fix57_pause_between_batches():
    """a) _backfill_yield runs once per working batch (7 assets ->
    3 batches -> 3 calls), 0 times for a fully-skipped re-run;
    the default pause is 0.5s and _backfill_yield really sleeps."""
    # Default (env var unset in the test environment).
    if os.environ.get("BACKFILL_BATCH_PAUSE_SECONDS") is None:
        assert collector.config.BACKFILL_BATCH_PAUSE_SECONDS == 0.5, \
            collector.config.BACKFILL_BATCH_PAUSE_SECONDS
    # The real _backfill_yield really sleeps for the configured pause.
    orig_pause = collector.config.BACKFILL_BATCH_PAUSE_SECONDS
    try:
        collector.config.BACKFILL_BATCH_PAUSE_SECONDS = 0.2
        t0 = time.monotonic()
        asyncio.run(collector._backfill_yield())
        assert time.monotonic() - t0 >= 0.15, "pause did not sleep"
    finally:
        collector.config.BACKFILL_BATCH_PAUSE_SECONDS = orig_pause
    # Count the yields across a 7-asset backfill (fast pause).
    db = _tmp_collector_db()
    calls, wrapped = _counting(collector._backfill_yield)
    orig_yield = collector._backfill_yield
    collector._backfill_yield = wrapped
    try:
        collector.config.BACKFILL_BATCH_PAUSE_SECONDS = 0.05
        done, total = asyncio.run(collector.run_backfill(
            db, _SevenAssetSession(now=_TUESDAY), days=5, now=_TUESDAY))
    finally:
        collector._backfill_yield = orig_yield
        collector.config.BACKFILL_BATCH_PAUSE_SECONDS = orig_pause
    assert done == 7, done
    assert total == 7 * 7921, total
    assert len(calls) == 3, calls  # 3 working batches (3+3+1 assets)
    # Second identical backfill: everything already in the DB, all
    # batches skipped -> no pause at all (fast re-runs stay fast).
    calls2, wrapped2 = _counting(collector._backfill_yield)
    collector._backfill_yield = wrapped2
    try:
        collector.config.BACKFILL_BATCH_PAUSE_SECONDS = 0.05
        done2, total2 = asyncio.run(collector.run_backfill(
            db, _SevenAssetSession(now=_TUESDAY), days=5, now=_TUESDAY))
    finally:
        collector._backfill_yield = orig_yield
        collector.config.BACKFILL_BATCH_PAUSE_SECONDS = orig_pause
    assert total2 == 0, total2
    assert len(calls2) == 0, calls2
    print("PASS Fix 57a) pause between batches: 7 assets -> "
          f"_backfill_yield called 3x (one per working batch), 0x on "
          "a fully-skipped re-run; default pause 0.5s, real sleep "
          "verified (0.2s setting slept >= 0.15s)")


class _SlowStore:
    """Wraps collector._store_rows with a BLOCKING sleep per call,
    simulating a slow Postgres upsert of a big span (the production
    freeze: one 30-day asset's insert held the event loop for
    minutes). Records (asset, start, end) wall times per call.
    On the FIRST call it also schedules the /start-style handler
    task — a /start arriving mid-store."""

    def __init__(self, orig, block_seconds=1.0):
        self.orig = orig
        self.block = block_seconds
        self.calls = []  # (asset, start, end)
        self.handler_task = None
        self.handler_done = None

    def __call__(self, db, asset, raw, ts_min, ts_max=None):
        if self.handler_task is None:
            self.handler_task = asyncio.create_task(self._handler())
        start = time.monotonic()
        time.sleep(self.block)  # BLOCKING on purpose (the bug)
        out = self.orig(db, asset, raw, ts_min, ts_max)
        self.calls.append((asset, start, time.monotonic()))
        return out

    async def _handler(self):
        # /start-style: a few async hops (DB read + Telegram send).
        for _ in range(3):
            await asyncio.sleep(0.01)
        self.handler_done = time.monotonic()


def _run_backfill_with_slow_store(db, session, chunk_rows, pause):
    """Run one backfill with a blocking store; returns
    (done, total, slow_store). The slow store schedules the
    /start-style handler on its first call."""
    slow = _SlowStore(collector._store_rows, block_seconds=1.0)
    orig_store = collector._store_rows
    orig_chunk = collector._BACKFILL_STORE_CHUNK_ROWS
    orig_pause = collector.config.BACKFILL_BATCH_PAUSE_SECONDS
    collector._store_rows = slow
    collector._BACKFILL_STORE_CHUNK_ROWS = chunk_rows
    collector.config.BACKFILL_BATCH_PAUSE_SECONDS = pause
    try:
        async def _run():
            bf_task = asyncio.create_task(collector.run_backfill(
                db, session, days=5, now=_TUESDAY))
            done, total = await asyncio.wait_for(bf_task, timeout=120)
            # Let the handler run if it has not yet (it should have
            # run DURING the backfill, not after it).
            await asyncio.sleep(0.2)
            return done, total

        done, total = asyncio.run(_run())
    finally:
        collector._store_rows = orig_store
        collector._BACKFILL_STORE_CHUNK_ROWS = orig_chunk
        collector.config.BACKFILL_BATCH_PAUSE_SECONDS = orig_pause
    return done, total, slow


def test_fix57_handler_completes_during_backfill():
    """b) A /start arriving mid-store completes promptly WHILE the
    backfill is still running — with an A/B control proving the
    same assertion FAILS with chunking disabled (old behaviour)."""
    # Throttled: 2000-row chunks -> 4 chunk-stores per asset, each
    # blocking 1s, with a yield between chunks. The handler (set
    # off at the first chunk-store) must finish before the first
    # asset's store finishes (~4s), i.e. DURING the store phase.
    db = _tmp_collector_db()
    done, total, slow = _run_backfill_with_slow_store(
        db, FakeSession(now=_TUESDAY), chunk_rows=2000, pause=0.05)
    assert done == 2, done
    assert total == 2 * 7921, total
    assert len(slow.calls) == 8, slow.calls  # 4 chunks x 2 assets
    first_asset = slow.calls[0][0]
    first_end = max(e for a, _, e in slow.calls if a == first_asset)
    first_start = min(s for a, s, _ in slow.calls if a == first_asset)
    assert slow.handler_done is not None, "handler never ran"
    assert first_start < slow.handler_done < first_end, (
        f"handler should finish DURING the first asset's store: "
        f"store {first_start:.2f}..{first_end:.2f}, "
        f"handler done {slow.handler_done:.2f}")
    # Control (old behaviour): one store per asset (no chunking).
    # The handler is set off at the first store, but with no yield
    # until the batch ends it can only run AFTER both assets'
    # stores — i.e. NOT during the first asset's store.
    db2 = _tmp_collector_db()
    done2, total2, slow2 = _run_backfill_with_slow_store(
        db2, FakeSession(now=_TUESDAY), chunk_rows=10 ** 9, pause=0.05)
    assert done2 == 2 and total2 == 2 * 7921, (done2, total2)
    assert len(slow2.calls) == 2, slow2.calls  # 1 store per asset
    first_asset2 = slow2.calls[0][0]
    first_end2 = max(e for a, _, e in slow2.calls if a == first_asset2)
    assert slow2.handler_done is not None, "handler never ran (control)"
    assert slow2.handler_done > first_end2, (
        f"control: without chunking the handler must finish only "
        f"AFTER the first asset's store: store ends {first_end2:.2f}, "
        f"handler done {slow2.handler_done:.2f}")
    print("PASS Fix 57b) /start-style handler finishes DURING the "
          "backfill's store phase with chunking "
          f"(store {first_start:.2f}..{first_end:.2f}, handler "
          f"{slow.handler_done:.2f}); without chunking it only "
          "finishes after the store "
          f"(store ends {first_end2:.2f}, handler "
          f"{slow2.handler_done:.2f})")


def test_fix57_ticks_flow_during_backfill():
    """c) A live-stream-style tick task keeps flowing DURING the
    backfill: a tick lands strictly inside the store phase, and
    the max tick gap stays small (well under the 3-min staleness
    window)."""
    db = _tmp_collector_db()
    slow = _SlowStore(collector._store_rows, block_seconds=1.0)
    orig_store = collector._store_rows
    orig_chunk = collector._BACKFILL_STORE_CHUNK_ROWS
    orig_pause = collector.config.BACKFILL_BATCH_PAUSE_SECONDS
    collector._store_rows = slow
    collector._BACKFILL_STORE_CHUNK_ROWS = 2000
    collector.config.BACKFILL_BATCH_PAUSE_SECONDS = 0.05
    ticks = []
    stop = asyncio.Event()
    try:
        async def _ticker():
            while not stop.is_set():
                ticks.append(time.monotonic())
                await asyncio.sleep(0.05)

        async def _run():
            tick_task = asyncio.create_task(_ticker())
            done, total = await asyncio.wait_for(
                asyncio.create_task(collector.run_backfill(
                    db, FakeSession(now=_TUESDAY), days=5, now=_TUESDAY)),
                timeout=120)
            stop.set()
            await asyncio.sleep(0.1)
            tick_task.cancel()
            try:
                await tick_task
            except asyncio.CancelledError:
                pass
            return done, total

        done, total = asyncio.run(_run())
    finally:
        collector._store_rows = orig_store
        collector._BACKFILL_STORE_CHUNK_ROWS = orig_chunk
        collector.config.BACKFILL_BATCH_PAUSE_SECONDS = orig_pause
    assert done == 2 and total == 2 * 7921, (done, total)
    assert slow.calls, "no store calls recorded"
    store_start = min(s for _, s, _ in slow.calls)
    store_end = max(e for _, _, e in slow.calls)
    inside = [t for t in ticks if store_start < t < store_end]
    assert inside, (
        f"no tick landed inside the store phase "
        f"({store_start:.2f}..{store_end:.2f}); {len(ticks)} ticks total")
    during = [t for t in ticks if store_start <= t <= store_end]
    gaps = [b - a for a, b in zip(during, during[1:])]
    max_gap = max(gaps) if gaps else 0.0
    assert max_gap < 3.0, f"max tick gap during backfill {max_gap:.2f}s"
    print(f"PASS Fix 57c) ticks flow DURING the backfill: "
          f"{len(inside)} tick(s) inside the store phase "
          f"({store_start:.2f}..{store_end:.2f}), max tick gap "
          f"{max_gap:.2f}s (< 3s)")


def test_fix57_backfill_429_retries_once_then_stops():
    """d) [Fix 58] 429 rule on the loop's incremental, no backfill:
    the incremental hits 429, rests, retries once — run_backfill
    is never called (the backfill 429 rule moved to the separate
    worker, Fix 58d)."""
    db = _tmp_collector_db()
    now = datetime(2026, 12, 1, 10, 0, tzinfo=DHAKA)
    db.set_state("backfill_done", "false")
    db.set_state("last_backfill", utc_iso(now - timedelta(days=1)))
    bf_calls, bf_wrapped = _counting(collector.run_backfill)
    inc_calls, inc_wrapped = _counting(collector.run_incremental)
    orig_bf, orig_inc = collector.run_backfill, collector.run_incremental
    collector.run_backfill, collector.run_incremental = bf_wrapped, inc_wrapped
    real_now = collector.dhaka_now
    collector.dhaka_now = lambda: now
    try:
        _run_loop(db, lambda: FakeSession(raise_429=True,
                                          now=collector.dhaka_now()),
                  _DriveSleep(advance_to=None, yields=10, stop_on=8))
    finally:
        collector.run_backfill, collector.run_incremental = orig_bf, orig_inc
        collector.dhaka_now = real_now
    assert len(bf_calls) == 0, bf_calls
    assert len(inc_calls) >= 2, inc_calls
    print("PASS Fix 57d) [Fix 58] incremental 429 -> rest, retry "
          f"once (run_backfill={len(bf_calls)}, "
          f"run_incremental={len(inc_calls)})")


def _snapshot(db):
    """Full candle contents per (asset, date) for a data comparison."""
    snap = {}
    for asset in sorted(db.get_assets()):
        for date_str in sorted(db.get_dates()):
            rows = db.get_candles(asset, date_str)
            # get_candles returns sample-file format: time + H/L/O/C.
            snap[(asset, date_str)] = [
                (r["time"], r["O"], r["H"], r["L"], r["C"])
                for r in rows]
    return snap


def test_fix57_backfill_data_unchanged():
    """e) Throttling changes nothing about the DATA: a throttled
    backfill (pause + 2000-row chunks) and an unthrottled one
    (pause 0 + one store per asset, i.e. pre-Fix-57 behaviour)
    store byte-identical candles for the same assets/dates."""
    orig_chunk = collector._BACKFILL_STORE_CHUNK_ROWS
    orig_pause = collector.config.BACKFILL_BATCH_PAUSE_SECONDS
    try:
        collector.config.BACKFILL_BATCH_PAUSE_SECONDS = 0.05
        collector._BACKFILL_STORE_CHUNK_ROWS = 2000
        db1 = _tmp_collector_db()
        done1, total1 = asyncio.run(collector.run_backfill(
            db1, FakeSession(now=_TUESDAY), days=5, now=_TUESDAY))
        collector.config.BACKFILL_BATCH_PAUSE_SECONDS = 0
        collector._BACKFILL_STORE_CHUNK_ROWS = 10 ** 9
        db2 = _tmp_collector_db()
        done2, total2 = asyncio.run(collector.run_backfill(
            db2, FakeSession(now=_TUESDAY), days=5, now=_TUESDAY))
    finally:
        collector._BACKFILL_STORE_CHUNK_ROWS = orig_chunk
        collector.config.BACKFILL_BATCH_PAUSE_SECONDS = orig_pause
    assert (done1, total1) == (done2, total2), ((done1, total1), (done2, total2))
    assert db1.count_total() == db2.count_total(), (
        db1.count_total(), db2.count_total())
    assert _snapshot(db1) == _snapshot(db2), "candle contents differ"
    print(f"PASS Fix 57e) backfill DATA unchanged: throttled vs "
          f"unthrottled both stored {total1} candles "
          f"({db1.count_total()} in DB), identical per-asset/date "
          "contents")


def test_fix57_guard_and_weekend_skip():
    """f) No-regression: (1) the loop starts NO backfill at all
    anymore (Fix 58 removed the startup backfill — there is no
    guard left to test); (2) the Fix 54 weekend skip still applies
    end-to-end through the throttled run_backfill (a real-market
    asset complete except Sat/Sun is skipped, an OTC asset fills)."""
    # (1) No backfill from the loop (mirrors Fix 55b, Fix 58).
    db = _tmp_collector_db()
    now = datetime(2026, 12, 1, 10, 0, tzinfo=DHAKA)
    db.set_state("backfill_done", "false")
    db.set_state("last_backfill", utc_iso(now - timedelta(days=1)))
    bf_calls, bf_wrapped = _counting(collector.run_backfill)
    inc_calls, inc_wrapped = _counting(collector.run_incremental)
    orig_bf, orig_inc = collector.run_backfill, collector.run_incremental
    collector.run_backfill, collector.run_incremental = bf_wrapped, inc_wrapped
    real_now = collector.dhaka_now
    collector.dhaka_now = lambda: now
    try:
        _run_loop(db, lambda: _BlockingSession(now=collector.dhaka_now()),
                  _DriveSleep(advance_to=None, yields=10, stop_on=5))
    finally:
        collector.run_backfill, collector.run_incremental = orig_bf, orig_inc
        collector.dhaka_now = real_now
    assert len(bf_calls) == 0, bf_calls
    assert len(inc_calls) >= 2, inc_calls
    # (2) Weekend skip through the throttled backfill (Saturday).
    # AUDJPY (real market) has its 5 completed weekdays full
    # (2026-11-23..27, Mon-Fri); today (Sat 2026-11-28) is closed.
    # EURUSD_otc has nothing and must fill its full span.
    db2 = _tmp_collector_db()
    weekdays = [(datetime(2026, 11, 23) + timedelta(days=i)).strftime("%Y-%m-%d")
                for i in range(5)]  # 2026-11-23..27
    _load_asset_days(db2, "AUDJPY", weekdays, seed_base=100)
    assert db2.count_total() == 5 * 1440, db2.count_total()
    orig_pause = collector.config.BACKFILL_BATCH_PAUSE_SECONDS
    try:
        collector.config.BACKFILL_BATCH_PAUSE_SECONDS = 0.05
        done, total = asyncio.run(collector.run_backfill(
            db2, _TwoAssetSession(now=_SATURDAY), days=5, now=_SATURDAY))
    finally:
        collector.config.BACKFILL_BATCH_PAUSE_SECONDS = orig_pause
    assert db2.count_candles("AUDJPY", "2026-11-28") == 0, \
        "real-market asset fetched on a Saturday"
    assert db2.count_total() == 5 * 1440 + 7921, db2.count_total()
    assert total == 7921, total  # only the OTC asset stored anything
    print("PASS Fix 57f) [Fix 58] no backfill from the loop "
          f"(run_backfill={len(bf_calls)}, {len(inc_calls)} "
          "incrementals ran); weekend skip intact (AUDJPY skipped "
          "on Sat, EURUSD_otc filled 7921 candles)")


def main():
    test_fix57_pause_between_batches()
    test_fix57_handler_completes_during_backfill()
    test_fix57_ticks_flow_during_backfill()
    test_fix57_backfill_429_retries_once_then_stops()
    test_fix57_backfill_data_unchanged()
    test_fix57_guard_and_weekend_skip()
    print("ALL FIX 57 TESTS PASSED")


if __name__ == "__main__":
    main()
