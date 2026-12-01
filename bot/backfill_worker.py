"""Standalone 30-day backfill worker (Fix 58) — separate collector.

Why this exists (2026-12-01): the 30-day backfill used to run
INSIDE the main bot (startup backfill, Fix 55; daily auto-backfill
after midnight Dhaka, Fix 53), and its heavy fetch/store batches
kept blocking the bot's event loop — /start and buttons froze for
minutes and the live stream went silent (2026-12-01: 15:00, 15:55,
17:01), even after the Fix 57 store throttle, because the FETCH
still blocks. The owner (2026-12-01) decided the backfill moves
OUT of the bot: this worker runs the same run_backfill() in its
own process, with its own Quotex login (its own proxy session)
and its own DB connection, writing into the same Postgres DB
(littlematrix-db). The bot never runs a backfill anymore — it only
runs the 30-min incremental collector, the live stream and the
Telegram handlers.

- Reuses bot/collector.py's run_backfill() + _backfill_seconds_back
  + weekend skip (Fix 54) + Fix 57 throttle — NO duplicated
  collection logic. Only missing data is fetched (complete
  assets/days are skipped, never refetched).
- Each pass fills TODAY's gaps FIRST (collector.fill_gaps for
  today's Dhaka date), then runs the backfill — run_backfill
  alone does NOT fill today's middle gaps for assets whose old
  days are complete (those get a tail-only fetch from the last
  stored candle). Both steps share one Quotex session (one login).
- Range: the last BACKFILL_DAYS completed days (30 by default —
  2026-11-01..today) + today 00:00-now. Real-market assets skip
  Sat/Sun (Fix 54); OTC trades 7 days.
- One Quotex login for the whole run. On 429: wait 10 minutes and
  retry once, then stop (exit 1). A transient failure (e.g. login
  403) also gets one retry after a short wait, then stops (exit 1).
  Never hammer Quotex.
- NO Telegram imports, no webhook, no handlers — keep it light.

Deploy: as a Render Cron Job on the same repo (see
COLLECTOR_DEPLOY_STEPS.md in the project root). It runs ONE pass
and exits — the cron schedule decides how often it runs. Each
pass fills TODAY's gaps first, then the 30-day backfill.

Usage (in the littlematrix-bot-local folder on the PC, for a test):
    python -m bot.backfill_worker            # one pass, BACKFILL_DAYS days
    python -m bot.backfill_worker --days 5   # one pass, 5 days

Exit codes: 0 = pass done; 1 = run failed after its retry
(429/403); 2 = config error (no Quotex login / no DATABASE_URL).
"""
from __future__ import annotations

import argparse
import asyncio
import logging
import sys
from pathlib import Path

BASE_DIR = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(BASE_DIR))  # so `bot` imports work from any cwd

from bot import collector, config  # noqa: E402
from bot.quotex_client import QuotexRateLimited  # noqa: E402
from collect_to_db import build_db  # noqa: E402

logging.basicConfig(
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
    level=logging.INFO,
)
logger = logging.getLogger("littlematrix.backfill_worker")


async def _run_once(db, days, now=None, session_factory=None):
    """One worker pass on one Quotex session: fill TODAY's gaps
    first, then the 30-day backfill. Returns the run_backfill()
    tuple (assets_done, candles_inserted). Raises
    QuotexRateLimited / RuntimeError so the caller can retry.

    Today's gaps first (Fix 58 scope update, 2026-12-01):
    run_backfill alone does NOT fill today's middle gaps for
    assets whose old days are complete (those get a tail-only
    fetch from the last stored candle). fill_gaps() scans the DB
    first and only fetches gapped assets (span = first gap start
    -> now), so when there are no gaps it costs nothing. Same
    session as the backfill (one login for the whole pass)."""
    session_factory = session_factory or collector.SharedQuotexSession
    session = session_factory()
    try:
        await session.connect()
        today = (now or collector.dhaka_now()).strftime("%Y-%m-%d")
        try:
            assets = db.get_assets()
        except Exception:
            assets = []
        if collector.is_weekend_dhaka(today):
            # Fix 54: real-market assets are closed Sat/Sun —
            # nothing to fill for them, only OTC trades.
            assets = [a for a in assets if collector.is_otc_asset(a)]
        gap_assets, gap_count, gap_candles = await collector.fill_gaps(
            db, session, date_str=today, assets=assets, now=now)
        logger.info("backfill-worker: today gap-fill %s — %d asset(s), "
                    "%d gap(s), %d new candles",
                    today, gap_assets, gap_count, gap_candles)
        return await collector.run_backfill(db, session, days=days, now=now)
    finally:
        try:
            await session.close()
        except Exception:
            pass


async def run(db, days=None, now=None, session_factory=None, sleep=None):
    """One worker pass (today's gap-fill, then the backfill) with
    the bot's 429 rule (rest 10 minutes, retry once, then stop)
    and one retry for transient failures (e.g. login 403).
    Returns (assets_done, candles_inserted) from the backfill.
    Raises QuotexRateLimited / RuntimeError when the retry also
    fails, so the caller (main) can exit nonzero and the next
    cron run retries it. A retry re-runs the whole pass — the
    gap-fill finds no gaps the second time (idempotent), so
    nothing is fetched twice."""
    days = days if days is not None else config.BACKFILL_DAYS
    sleep = sleep or asyncio.sleep
    try:
        return await _run_once(db, days, now, session_factory)
    except QuotexRateLimited as exc:
        logger.warning("backfill-worker: 429 — %s", exc)
        logger.info("backfill-worker: retrying once in %d minutes",
                    config.COLLECTOR_429_RETRY_MINUTES)
        await sleep(config.COLLECTOR_429_RETRY_MINUTES * 60)
        return await _run_once(db, days, now, session_factory)
    except Exception as exc:
        logger.warning("backfill-worker: run failed: %s", exc)
        logger.info("backfill-worker: retrying once in %d seconds",
                    config.COLLECTOR_FAILED_RUN_RETRY_SECONDS)
        await sleep(config.COLLECTOR_FAILED_RUN_RETRY_SECONDS)
        return await _run_once(db, days, now, session_factory)


def main(argv=None):
    parser = argparse.ArgumentParser(
        description="Standalone 30-day backfill collector — fills the "
                    "missing past days in the Render Postgres DB "
                    "(one pass, then exits).")
    parser.add_argument("--days", type=int, default=None,
                        help="Days to backfill (default: BACKFILL_DAYS "
                             "env, 30)")
    args = parser.parse_args(argv)

    if not config.has_quotex_login():
        print("ERROR: QUOTEX_EMAIL / QUOTEX_PASSWORD are not set.")
        print("Set them in the Render Dashboard (Environment) — the "
              "worker needs its own Quotex login, same as the bot.")
        return 2
    try:
        db = build_db()
    except RuntimeError as exc:
        print(f"ERROR: {exc}")
        return 2
    except Exception as exc:
        print("ERROR: Could not connect to the database.")
        print("Check the DATABASE_URL (Render Dashboard -> "
              "littlematrix-db -> Info -> External Database URL).")
        print(f"Database error: {exc}")
        return 2
    days = args.days if args.days is not None else config.BACKFILL_DAYS
    logger.info("backfill-worker: starting — %d days, backend=%s",
                days, db.backend)
    try:
        done, total = asyncio.run(run(db, days=days))
    except QuotexRateLimited as exc:
        logger.warning("backfill-worker: 429 again after retry — "
                       "stopping: %s", exc)
        return 1
    except Exception as exc:
        logger.warning("backfill-worker: run failed after retry: %s", exc)
        return 1
    finally:
        try:
            db.close()
        except Exception:
            pass
    logger.info("backfill-worker: done — %d assets, %d new candles",
                done, total)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
