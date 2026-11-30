"""Fix 44 — FS generations must not starve the event loop (load test, 2026-11-30).

Run: python tests/test_fix_44.py

Problem: one FS generation is CPU-heavy (SQL aggregation over
~1.4M rows + ~135k aggregated rows materialised into Python
dicts) and the worker threads share the process's ~1.5 CPUs with
the event loop. With no cap, 50 concurrent users starved the
loop for 66-131 s (buttons unanswered, AI/FS calls timing out
at 120 s). Fix: an asyncio.Semaphore(2) around the db-mode FS
compute — at most 2 generations at once, so the loop keeps CPU
for other users; further FS requests queue (slower FS, but a
responsive bot).

Regression: 6 concurrent max-case FS generations (ALL + 9 days
+ 92%) all complete, the event-loop max gap stays small (the
loop keeps answering), and a /start issued mid-generation
answers in a few seconds.
"""
from __future__ import annotations

import asyncio
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
sys.path.insert(0, str(Path(__file__).resolve().parent))

from tests.load_test import (  # noqa: E402
    ALL_ASSETS, Env, Heartbeat, LoadBot, LoadContext, Recorder,
    _call, act_fs, act_start, cancel_all_loops)


async def amain():
    env = Env()
    env.setup()
    try:
        n, seed_s, _ = env.seed(days=10)
        print(f"seeded {n} in {seed_s:.1f}s")
        rec = Recorder()
        hb = Heartbeat()
        hb.start()

        async def _one(uid):
            bot = LoadBot(uid)
            ctx = LoadContext(bot)
            await act_start(ctx, uid)
            try:
                await _call(rec, "fs_max",
                            act_fs(ctx, uid, "OTC FS", "OTC", 9, 92,
                                   "00:00 23:00"), timeout=300.0)
            finally:
                from tests.load_test import cancel_loops
                cancel_loops(uid)

        async def _probe_start():
            # A /start issued while the generations run.
            await asyncio.sleep(1.0)
            bot = LoadBot(9000001)
            ctx = LoadContext(bot)
            t0 = time.monotonic()
            await act_start(ctx, 9000001)
            return time.monotonic() - t0

        t0 = time.monotonic()
        probe_task = asyncio.create_task(_probe_start())
        await asyncio.gather(
            *[_one(8000000 + i) for i in range(6)],
            return_exceptions=True)
        wall = time.monotonic() - t0
        start_lat = await probe_task
        await hb.stop()
        by = rec.summary()
        fs = by.get("fs_max", {})
        print(f"6 max-case FS: wall={wall:.1f}s ok={fs.get('ok', 0)}/"
              f"{fs.get('n', 0)} max_gap={hb.max_gap:.2f}s "
              f"/start during FS={start_lat:.2f}s")
        assert fs.get("ok", 0) == 6, f"only {fs.get('ok', 0)}/6 FS ok"
        assert hb.max_gap < 15.0, f"loop froze {hb.max_gap:.1f}s"
        assert start_lat < 10.0, f"/start took {start_lat:.1f}s"
        print("FIX 44 OK")
    finally:
        cancel_all_loops()
        env.teardown()


if __name__ == "__main__":
    asyncio.run(amain())
