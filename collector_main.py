"""Collector Worker — Fix 88 split, Part 1 (data collectors only).

Run on Render as a Background Worker (see render.yaml):
    python collector_main.py

This process runs ONLY the data collectors — the 30-minute
incremental collector loop and the live candle stream — on ONE
shared Quotex session (Fix 88 Scope A). It has NO Telegram
webhook and never imports main.py: the main bot (Part 2) runs
separately and is 100% DB-only, so deploying it never restarts
the collector and never costs a new Quotex login.

The main bot asks this service for work through DB flags
(collector_state keys "gapfill_request" / "catchup_request",
written by bot/handlers.py) — the collector loop polls them at
least once a minute and runs the job on the shared session.

Check mode (no Quotex login, no DB connection, no webhook):
    python collector_main.py --check
"""
from __future__ import annotations

import asyncio
import logging
import signal
import sys
from pathlib import Path

# Running as `python collector_main.py` puts the repo root on
# sys.path[0] already (script directory); the insert below only
# covers running it from another directory.
sys.path.insert(0, str(Path(__file__).resolve().parent))

from bot import collector, config, live_stream  # noqa: E402
from bot.candles_db import get_candle_db  # noqa: E402

logging.basicConfig(
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
    level=logging.INFO,
)
logger = logging.getLogger("littlematrix.collector_main")


def _print_config_summary():
    """Config summary for --check (mirrors main.py --check)."""
    print("OK: collector worker imports work")
    print("DATA_MODE:", config.DATA_MODE,
          "| COLLECTOR_ENABLED:", config.COLLECTOR_ENABLED,
          "| collector active:", config.collector_active(),
          "| LIVE_STREAM_ENABLED:", config.LIVE_STREAM_ENABLED,
          "| live stream active:", config.live_stream_active())
    print("COLLECTOR_INTERVAL_SECONDS:", config.COLLECTOR_INTERVAL_SECONDS,
          "| BACKFILL_DAYS:", config.BACKFILL_DAYS,
          "| QUOTEX_PROXY:", "set" if config.QUOTEX_PROXY else "none",
          "| QUOTEX_HOST:", config.QUOTEX_HOST or "market-qx.info (default)")
    print("MODE: collector worker (Fix 88 Part 1) — collector loop + "
          "live stream on ONE shared Quotex session; no Telegram webhook")


async def _run_worker():
    """Start the collector loop + live stream and run until a
    shutdown signal. Both loops share the one process-wide
    Quotex session (collector.get_shared_session) — one login
    with one SSID for the whole process. Returns when both loops
    have stopped (they never stop by design, except on shutdown).
    """
    db = get_candle_db()
    shared = collector.get_shared_session()
    logger.info("collector worker starting (Fix 88 split Part 1) — "
                "collector loop + live stream on ONE shared Quotex "
                "session; no Telegram webhook")

    tasks = []
    if config.collector_active():
        tasks.append(asyncio.create_task(
            collector.collector_loop(
                db=db, session_factory=collector.get_shared_session),
            name="collector_loop"))
        logger.info("collector worker: collector loop enabled "
                    "(every %d minutes)",
                    config.COLLECTOR_INTERVAL_SECONDS // 60)
    else:
        logger.warning("collector worker: collector loop NOT active "
                       "(DATA_MODE=%s, COLLECTOR_ENABLED=%s) — "
                       "only the live stream will run",
                       config.DATA_MODE, config.COLLECTOR_ENABLED)
    if config.live_stream_active():
        tasks.append(asyncio.create_task(
            live_stream.live_stream_loop(
                db=db, session_factory=collector.get_shared_session),
            name="live_stream_loop"))
        logger.info("collector worker: live stream enabled")
    else:
        logger.warning("collector worker: live stream NOT active "
                       "(DATA_MODE=%s, COLLECTOR_ENABLED=%s, "
                       "LIVE_STREAM_ENABLED=%s) — only the collector "
                       "loop will run",
                       config.DATA_MODE, config.COLLECTOR_ENABLED,
                       config.LIVE_STREAM_ENABLED)
    if not tasks:
        logger.error("collector worker: nothing is active — check "
                     "DATA_MODE=db and COLLECTOR_ENABLED=true")
        return 1

    # Graceful shutdown: SIGTERM (Render stop/deploy) or SIGINT
    # cancels the loops, then the shared session is force-closed
    # (the ONLY close it ever gets) and the DB connection closes.
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, stop.set)
        except (NotImplementedError, RuntimeError, ValueError):
            pass  # e.g. non-main thread / Windows — Ctrl-C still works
    await stop.wait()
    logger.info("collector worker: shutdown signal — stopping loops")
    for task in tasks:
        task.cancel()
    await asyncio.gather(*tasks, return_exceptions=True)
    try:
        await shared.close(force=True)
    except Exception:
        pass
    try:
        db.close()
    except Exception:
        pass
    logger.info("collector worker: stopped cleanly")
    return 0


def main():
    if "--check" in sys.argv:
        _print_config_summary()
        return 0
    return asyncio.run(_run_worker())


if __name__ == "__main__":
    raise SystemExit(main())
