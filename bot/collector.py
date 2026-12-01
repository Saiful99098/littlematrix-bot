"""Background candle collector (Render / db mode).

Anti-429 design (agreed with the owner):
- ONE shared Quotex session per collector run: login once, fetch
  all assets on that session, close. Signals and CHECKER never
  log in — they read only from the database.
- Live fetching is 3 assets at a time with a 1s pause between
  batches (the 3-at-a-time rule is ONLY for the live collector).
- On HTTP 429: stop the run immediately, log it, wait 10 minutes
  and retry once. Never hammer Quotex.
- Collection window is the FULL Asia/Dhaka day 00:00-23:59
  (1440 one-minute candles per asset per day). Only candles inside
  the window are stored.
- Resumable: UNIQUE(asset, ts) ignores candles already in the DB,
  and every run re-fetches the last 10 minutes as overlap.
  The backfill saves progress per batch: each batch of 3 assets is
  fetched AND stored immediately, and assets whose backfill span is
  already complete are skipped — so a Render sleep/restart resumes
  where the last run stopped instead of starting over from asset 1.

Runs:
- Backfill (once, on startup, and once a day after midnight
  Dhaka — Fix 53): the last BACKFILL_DAYS completed days (30
  since Fix 52; full Dhaka days each) for all open assets,
  plus today 00:00-now — so CHECKER can verify today's signals.
  One get_historical_candles() call per asset covers the whole
  span; days are split locally. Only missing dates are fetched.
- Incremental (every COLLECTOR_INTERVAL_SECONDS, 30 min since
  2026-11-27): the last interval + 10 min overlap for all open
  assets.
"""
from __future__ import annotations

import asyncio
import logging
import time
from datetime import datetime, timedelta, timezone

from . import candles_db, config, quotex_client
from .candles_db import DHAKA, normalize_asset_name, utc_iso

logger = logging.getLogger("littlematrix.collector")

# One Quotex login at a time, across the whole process: the batch
# collector runs and the live stream's reconnects share this lock, so
# they can never log in simultaneously (two logins at once is what
# trips Quotex 429). Only the login call itself is locked, never a
# whole collection run.
_CONNECT_LOCK = asyncio.Lock()

def _safe_set_state(db, key, value):
    """Write one collector_state row; never raise.

    A state write is bookkeeping, not the collection itself. Render's
    Postgres closes idle connections, and if that write fails the
    collector loop used to die silently from _one_run's finally block
    while the bot kept answering Telegram — Bot Status then froze at
    the last successful run. Swallow + log instead.
    """
    try:
        db.set_state(key, value)
    except Exception as exc:  # noqa: BLE001 - bookkeeping must not kill the loop
        logger.warning("collector: could not save state %s: %s", key, exc)


# Backfill window version, stored in collector_state. When the window
# changes (e.g. 00:00-11:59 -> full day), the next startup re-runs the
# backfill once so the missing half of every day gets collected,
# instead of skipping it because backfill_done is already "true".
BACKFILL_WINDOW = "full-day"

# One full Dhaka day = 1440 one-minute candles.
CANDLES_PER_DAY = 1440


# ---------------------------------------------------------------------------
# Window math (pure functions — unit tested)
# ---------------------------------------------------------------------------
def dhaka_now():
    return datetime.now(DHAKA)


def is_otc_asset(asset):
    """True when the asset is an OTC pair (normalized name ends
    with _otc). Real-market assets have no suffix (e.g. AUDJPY).
    OTC assets trade 7 days a week; real markets close Sat/Sun
    (Fix 54)."""
    return normalize_asset_name(asset).endswith("_otc")


def is_weekend_dhaka(value):
    """True when the given Dhaka date is a Saturday or Sunday.

    Accepts a date, a datetime, or a 'YYYY-MM-DD' string. A
    datetime is converted to Dhaka time first — a UTC Saturday
    22:00 is already Sunday in Dhaka, so the UTC weekday would
    be wrong. A naive datetime is read as Dhaka wall time (the
    bot works in Dhaka time; dhaka_now() is aware). Returns
    False for unparseable input.
    """
    if isinstance(value, str):
        try:
            d = datetime.strptime(value, "%Y-%m-%d").date()
        except ValueError:
            return False
        return d.weekday() >= 5
    if isinstance(value, datetime):
        if value.tzinfo is None:
            d = value.date()
        else:
            d = value.astimezone(DHAKA).date()
        return d.weekday() >= 5
    try:
        return value.weekday() >= 5
    except AttributeError:
        return False


def _skip_asset_on_date(asset, value):
    """True when (asset, date) must not be collected (Fix 54): a
    real-market asset on a Sat/Sun Dhaka date — the market is
    closed, no data exists, and fetching only wastes time (the
    batch fetches time out). OTC assets trade every day."""
    return not is_otc_asset(asset) and is_weekend_dhaka(value)


def backfill_dates(n_days=None, now=None):
    """Date strings of the last n completed days (yesterday first).

    A day is complete once its full Dhaka day (00:00-23:59) has passed,
    so every day before today is complete. Returns newest first.
    """
    n_days = n_days if n_days is not None else config.BACKFILL_DAYS
    now = now or dhaka_now()
    today = now.date()
    return [(today - timedelta(days=i)).strftime("%Y-%m-%d")
            for i in range(1, n_days + 1)]


def day_window_utc(date_str):
    """Half-open UTC range for one Dhaka date's collection window."""
    return candles_db.dhaka_date_range_utc(date_str)


def today_window_utc(now=None):
    """UTC range [today 00:00 Dhaka, min(now, tomorrow 00:00 Dhaka))."""
    now = now or dhaka_now()
    today = now.strftime("%Y-%m-%d")
    start, end = day_window_utc(today)
    now_utc = now.astimezone(timezone.utc)
    return start, min(now_utc, end)


def recent_window_utc(now=None, hours=None, overlap_minutes=None):
    """UTC range for one incremental run: last interval + overlap.

    `hours` defaults to COLLECTOR_INTERVAL_SECONDS, so the window
    follows the collection cadence (30 min + 10 min overlap now,
    not the old 2h + 10 min). Pass `hours` explicitly to override
    (tests do)."""
    if hours is None:
        hours = config.COLLECTOR_INTERVAL_SECONDS / 3600
    overlap = (overlap_minutes if overlap_minutes is not None
               else config.COLLECTOR_OVERLAP_MINUTES)
    now = now or dhaka_now()
    now_utc = now.astimezone(timezone.utc)
    start = now_utc - timedelta(hours=hours, minutes=overlap)
    return start, now_utc


def in_collection_window(dt_dhaka):
    """True when a Dhaka datetime is inside the collection window.
    The window is the FULL Dhaka day (00:00-23:59), so every minute
    of the day counts."""
    return True


def fetch_seconds_back(window_start_utc, now=None):
    """Seconds for get_historical_candles(): it fetches back from NOW,
    so the amount must reach from now back to the window start
    (+120s buffer so the first candle of the window is included)."""
    now = (now or dhaka_now()).astimezone(timezone.utc)
    seconds = int((now - window_start_utc).total_seconds()) + 120
    return max(seconds, 3600)


def rows_from_raw(raw_candles):
    """pyquotex/sample raw candles -> DB rows, filtered to the
    collection window (the full Dhaka day 00:00-23:59).

    Input: list of dicts with unix 'time' + open/high/low/close
    (or 'datetime' + O/H/L/C). Output: list of dicts with keys
    ts (aware UTC datetime), open, high, low, close.
    """
    rows = []
    for c in raw_candles or []:
        try:
            if c.get("time") is not None:
                ts_utc = datetime.fromtimestamp(int(c["time"]), tz=timezone.utc)
                o = c.get("open", c.get("O"))
                h = c.get("high", c.get("H"))
                low = c.get("low", c.get("L"))
                cl = c.get("close", c.get("C"))
            else:
                dt = datetime.strptime(c["datetime"], "%Y-%m-%d %H:%M:%S")
                ts_utc = dt.replace(tzinfo=DHAKA).astimezone(timezone.utc)
                o, h, low, cl = c.get("O"), c.get("H"), c.get("L"), c.get("C")
            if None in (o, h, low, cl):
                continue
            if not in_collection_window(ts_utc.astimezone(DHAKA)):
                continue
            rows.append({"ts": ts_utc, "open": float(o), "high": float(h),
                         "low": float(low), "close": float(cl)})
        except Exception:
            continue
    rows.sort(key=lambda r: r["ts"])
    return rows


# ---------------------------------------------------------------------------
# Shared Quotex session — ONE login per collector run
# ---------------------------------------------------------------------------
class SharedQuotexSession:
    """One pyquotex client for a whole collector run.

    Duck-typed interface used by run_backfill/run_incremental:
    async get_open_assets() -> list[str] | None
    async fetch_asset_span(asset, seconds_back) -> list of raw candles
    async close()
    Tests pass a FakeSession with the same methods (no real login).
    """

    def __init__(self):
        self.client = None
        self.connected = False
        self.last_login = None
        self.last_error = ""

    async def connect(self):
        from pyquotex.stable_api import Quotex

        # QUOTEX_PROXY (if set) routes the HTTP login through the proxy
        # — this is what avoids the 403 on Render's datacenter IP.
        # QUOTEX_HOST (if set) overrides the broker host. Neither value
        # is ever logged (the proxy URL may contain a password).
        self.client = Quotex(email=config.QUOTEX_EMAIL,
                             password=config.QUOTEX_PASSWORD,
                             proxies=config.quotex_proxies_dict(),
                             host=config.QUOTEX_HOST)
        logger.info("collector: Quotex session connecting (proxy=%s, host=%s)",
                    "set" if config.QUOTEX_PROXY else "none",
                    config.QUOTEX_HOST or "market-qx.info (default)")
        # One login at a time across the process (see _CONNECT_LOCK):
        # the collector runs and the live stream's reconnects share it.
        async with _CONNECT_LOCK:
            check, message = await self.client.connect()
        if not check:
            msg = str(message or "")
            self.last_error = msg
            if "429" in msg or "temporarily" in msg.lower() or "blocked" in msg.lower():
                raise quotex_client.QuotexRateLimited(
                    "Quotex temporarily blocked us (429). Please wait 15-30 minutes, "
                    "do not retry.")
            raise RuntimeError(f"Quotex login failed: {message}")
        self.connected = True
        self.last_login = dhaka_now()
        logger.info("collector: Quotex session connected (one login for this run)")
        return True

    async def get_open_assets(self):
        """Open assets from the shared session (no extra login)."""
        instruments = await self.client.get_instruments()
        open_assets = []
        for row in instruments or []:
            try:
                if len(row) > 14 and row[14] is True and row[1]:
                    open_assets.append(str(row[1]))
            except Exception:
                continue
        return sorted(set(open_assets))

    async def get_payouts(self):
        """{asset: (payout_1m, is_open)} from the live instruments list.

        Same WS call as get_open_assets. The 1M payout is row[-9]
        (falling back to row[5], the base payment). The collector
        stores one snapshot per run, so the Payouts button reads from
        the DB and never logs in to Quotex.
        """
        instruments = await self.client.get_instruments()
        out = {}
        for row in instruments or []:
            try:
                if not row or len(row) < 15 or not row[1]:
                    continue
                payout = None
                for idx in (-9, 5):
                    try:
                        payout = float(row[idx])
                        break
                    except (TypeError, ValueError, IndexError):
                        continue
                out[str(row[1])] = (payout, bool(row[14]))
            except Exception:
                continue
        return out

    async def fetch_asset_span(self, asset, seconds_back):
        """All 1-min candles from now back `seconds_back` seconds."""
        candles = await self.client.get_historical_candles(
            asset=asset,
            amount_of_seconds=int(seconds_back),
            period=60,
            max_workers=5,
        )
        return quotex_client._to_raw_candles(candles)

    async def start_asset_streams(self, assets, period=60):
        """Subscribe to closed-candle events for `assets` (live stream).

        One subscribe per asset, with a small delay between them —
        sending 90 subscribes at once risks a ban/rate-limit (see the
        pyquotex README warning). A failed subscribe is logged and
        skipped; the batch collector still collects that asset.
        """
        # 2026-11-26: the name-based subscribe alone never delivered
        # a single 'candle-generated' event (live diagnostic: "no
        # candle-generated events in the last 60s" on every instance),
        # while the history/fetch path on the same session works. The
        # pyquotex helper that waits for the first event
        # (start_candles_one_stream) follows with the asset's NUMERIC
        # code, not its name — so also follow with the code. The code
        # map (codes_asset) is only built by get_all_assets(), which
        # nothing in the bot ever called — the first version of this
        # fix looked the map up empty and sent zero follows (no "code
        # follow sent" line in the Render log). Fill it here first.
        try:
            get_all = getattr(self.client, "get_all_assets", None)
            if get_all is not None:
                await get_all()
        except Exception as exc:
            logger.warning("collector: stream code map failed: %s", exc)
        codes = getattr(self.client, "codes_asset", None) or {}
        if not codes:
            logger.warning("collector: stream code map empty — code follow skipped")
        code_follows = 0
        for asset in assets:
            try:
                await self.client.start_candles_stream(asset, period)
            except Exception as exc:
                logger.warning("collector: stream subscribe failed for %s: %s",
                               asset, exc)
            try:
                code = codes.get(asset)
                api = getattr(self.client, "api", None)
                if code is not None and api is not None:
                    await api.follow_candle(code)
                    code_follows += 1
            except Exception as exc:
                logger.warning("collector: stream code follow failed for %s: %s",
                               asset, exc)
            await asyncio.sleep(config.LIVE_STREAM_SUBSCRIBE_DELAY)
        if code_follows:
            logger.info("collector: stream code follow sent for %d assets",
                        code_follows)

    async def is_connected(self):
        """True when the WebSocket is still up (state check, no network)."""
        try:
            return bool(await self.client.check_connect())
        except Exception:
            return False

    def generated_ticks(self):
        """Live price ticks per asset, as stored by the vendored
        handler: {asset: [{"time": unix-seconds, "price": float}]}.
        Filled by the same instruments/update subscribe the stream
        already sends — the server pushes a tick on every price move,
        and the lib's own realtime-price path waits on these (not on
        'candle-generated'). Empty when nothing has arrived yet."""
        try:
            api = getattr(self.client, "api", None)
            ticks = getattr(api, "realtime_price", None) if api else None
            if not ticks:
                return {}
            return {a: list(v) for a, v in ticks.items() if v}
        except Exception:
            return {}

    def generated_candles(self):
        """Latest closed-candle event per asset: {asset: {period: event}}.

        The Quotex server sends a 'candle-generated' event each time a
        candle closes; pyquotex stores the newest per asset+period.
        An event carries index (unix ts), open, high, low, close.
        """
        try:
            return self.client.api.candle_generated_check or {}
        except Exception:
            return {}

    async def close(self):
        self.connected = False
        if self.client is not None:
            try:
                await self.client.close()
            except Exception:
                pass
            self.client = None


# ---------------------------------------------------------------------------
# Collection runs (session injected — real or fake for tests)
# ---------------------------------------------------------------------------
async def _fetch_assets_3_at_a_time(session, assets, seconds_back):
    """Fetch one span per asset, 3 at a time, 1s pause between batches.
    `seconds_back` may be one number (same span for all) or a dict
    {asset: seconds} for per-asset tail fetches.
    Returns {asset: raw_candles or None}. Raises QuotexRateLimited."""
    results = {}
    for i in range(0, len(assets), 3):
        batch = assets[i:i + 3]
        for asset in batch:
            sb = seconds_back[asset] if isinstance(seconds_back, dict) else seconds_back
            try:
                results[asset] = await session.fetch_asset_span(asset, sb)
            except quotex_client.QuotexRateLimited:
                raise
            except Exception as exc:
                logger.warning("collector: fetch failed for %s: %s", asset, exc)
                results[asset] = None
        await asyncio.sleep(1)
    return results


async def _capture_payouts(db, session):
    """Store one payout snapshot from the live session. Nice-to-have:
    it must never fail a collection run, so every error is swallowed."""
    try:
        payouts = await session.get_payouts()
    except AttributeError:
        return  # FakeSession in tests has no get_payouts()
    except Exception as exc:
        logger.warning("collector: payout capture failed: %s", exc)
        return
    if not payouts:
        return
    try:
        # Dhaka time string — the Payouts button shows it as-is.
        now = dhaka_now().strftime("%Y-%m-%d %H:%M:%S")
        db.set_payouts([(a, p, o, now) for a, (p, o) in payouts.items()])
        logger.info("collector: payouts stored for %d assets", len(payouts))
    except Exception as exc:
        logger.warning("collector: payout store failed: %s", exc)


# A DB asset counts as "recently trading" when its last stored candle
# is within this long (24h) — the same window the live stream's
# never-ticked check uses.
_RECENT_TRADE_SECONDS = 86400


def recent_otc_assets_missing(db, assets, seconds=None):
    """Recently-trading OTC assets in the DB that are NOT in `assets`
    (the live open list from Quotex).

    The Quotex open list can silently drop a pair while its market
    stays open (the owner, 2026-11-27: 20 major forex OTC pairs
    vanished at 10:44 and neither the stream nor the batch fetched
    them again, because both build their asset list from that list).
    Real-market assets are excluded: they close on schedule, so a
    missing real asset is normal, not a break. Names are returned in
    the DB/live spelling ('EURUSD_otc'), ready to fetch/subscribe.
    Returns [] when the DB cannot be read (never raises)."""
    seconds = _RECENT_TRADE_SECONDS if seconds is None else seconds
    try:
        db_assets = db.get_assets()
    except Exception:
        return []
    live = {normalize_asset_name(a) for a in assets}
    missing = []
    now_ts = time.time()
    for name in db_assets:
        norm = normalize_asset_name(name)
        if norm in live or not norm.endswith("_otc"):
            continue
        try:
            prev = db.last_candle(name)
        except Exception:
            continue
        if not prev or prev.get("ts") is None:
            continue
        try:
            age = now_ts - prev["ts"].timestamp()
        except Exception:
            continue
        if age < seconds:
            missing.append(norm)
    return missing


def _tail_seconds_back(db, asset, oldest_start, now):
    """Seconds to fetch for one asset: only the missing tail.

    When the asset already has candles up to `last`, only the span
    from `last` (minus a 10-min overlap) to now is fetched — the daily
    top-up becomes a few batches instead of the whole 5-day span
    (~40 batches). Assets with no candles, or whose last candle is
    older than the backfill window, still get the full span.
    """
    last = db.last_candle_time(asset)
    if not last:
        return fetch_seconds_back(oldest_start, now)
    try:
        last_dt = datetime.strptime(last, "%Y-%m-%d %H:%M:%S").replace(tzinfo=timezone.utc)
    except ValueError:
        return fetch_seconds_back(oldest_start, now)
    if last_dt < oldest_start:
        return fetch_seconds_back(oldest_start, now)
    tail_start = last_dt - timedelta(minutes=10)
    return max(600, int((now.astimezone(timezone.utc) - tail_start).total_seconds()))


def _backfill_seconds_back(db, asset, dates, oldest_start, now):
    """Seconds to fetch for one asset in the backfill (Fix 52).

    The plain tail (_tail_seconds_back) only reaches back to the
    asset's LAST stored candle — so an asset with recent data but
    missing OLD days inside the window would fetch a few minutes
    and never fill its old gap, however many times the backfill
    ran. When ANY completed day in `dates` is incomplete for this
    asset, fetch the FULL span (oldest_start -> now) so the old
    gap is filled; otherwise only the recent tail is needed.
    get_historical_candles() fetches back from NOW, so the full
    span re-fetches recent minutes too — harmless, the insert
    upserts them. A fetch that returns nothing for very old dates
    is skipped gracefully by the caller (raw is None/empty).
    """
    for d in dates:
        if _skip_asset_on_date(asset, d):
            continue  # Fix 54: real-market assets are closed Sat/Sun
        if db.count_candles(asset, d) < CANDLES_PER_DAY:
            return fetch_seconds_back(oldest_start, now)
    return _tail_seconds_back(db, asset, oldest_start, now)


def _asset_backfill_complete(db, asset, dates, now):
    """True when an asset already has its full backfill span in the DB:
    every completed day in `dates` at all 1440 candles, and today from
    00:00 up to now. Such assets are skipped on a re-run,
    so a restart resumes instead of re-fetching everything. Today is
    included because a restart must still top today up."""
    for d in dates:
        if _skip_asset_on_date(asset, d):
            continue  # Fix 54: closed Sat/Sun, nothing expected
        if db.count_candles(asset, d) < CANDLES_PER_DAY:
            return False
    if _skip_asset_on_date(asset, now.date()):
        return True  # Fix 54: real-market asset closed today (Sat/Sun)
    end_of_day = now.replace(hour=0, minute=0, second=0, microsecond=0) + timedelta(days=1)
    start = now.replace(hour=0, minute=0, second=0, microsecond=0)
    expected_today = int((min(now, end_of_day) - start).total_seconds() // 60)
    if expected_today > 0:
        if db.count_candles(asset, now.strftime("%Y-%m-%d")) < expected_today:
            return False
    return True


def _store_rows(db, asset, raw, ts_min, ts_max=None):
    """Convert raw candles to rows, keep those in [ts_min, ts_max),
    insert into the DB. Returns (rows_in_window, new_in_db)."""
    rows = rows_from_raw(raw)
    rows = [r for r in rows
            if r["ts"] >= ts_min and (ts_max is None or r["ts"] < ts_max)]
    if not rows:
        return 0, 0
    # Batch truth: overwrite tick-built rows for the same minutes.
    return len(rows), db.insert_candles(asset, rows, on_conflict="update")


def find_gaps(db, asset, date_str, now=None):
    """Missing 1-minute ranges for one asset on one Dhaka date.

    The tail-fill and the incremental collector only fill the RECENT
    tail/window, so a hours-old hole in the middle of the day (the
    owner, 2026-11-27: USDPHP_otc 02:41-08:32, SOLUSD_otc 01:28-08:32)
    is never healed by them. This finds those holes so fill_gaps()
    can fetch exactly them.

    Returns [(start_utc, end_utc), ...] with end exclusive — each
    range is a run of missing minutes. Only minutes AFTER the asset's
    first candle of the day count: a real-market asset that opens at
    08:33 is not "missing" 00:00-08:32, its market was shut. The
    still-forming current minute is never a gap. Assets with no
    candles at all on the date have no gaps (closed market — nothing
    to fill). Never raises: a DB read failure returns [].
    """
    now = now or dhaka_now()
    try:
        rows = db.get_candles(asset, date_str)
    except Exception:
        return []
    if not rows:
        return []
    day_start, day_end = day_window_utc(date_str)
    now_utc = now.astimezone(timezone.utc)
    # Last minute that can be complete: the minute that started at
    # or before now (the current minute is still forming).
    end = min(now_utc.replace(second=0, microsecond=0), day_end)
    present = {int(r["time"]) for r in rows}
    first = min(present)
    gaps = []
    t = max(day_start, datetime.fromtimestamp(first, tz=timezone.utc))
    # Align to the minute grid (stored times are minute-aligned).
    t = t.replace(second=0, microsecond=0)
    gap_start = None
    while t < end:
        ts = int(t.timestamp())
        if ts not in present:
            if gap_start is None:
                gap_start = t
        elif gap_start is not None:
            gaps.append((gap_start, t))
            gap_start = None
        t += timedelta(minutes=1)
    if gap_start is not None:
        gaps.append((gap_start, end))
    return gaps


async def fill_gaps(db, session, date_str=None, assets=None, now=None,
                    dry_run=False):
    """Fill the middle-of-day holes find_gaps() reports.

    One fetch per asset (span = first gap start -> now, via the same
    3-at-a-time fetcher the collector uses), then each gap range is
    stored from those rows — so a 6-hour hole costs one fetch, not
    one per minute. Returns (assets_filled, gaps_filled,
    candles_inserted). With dry_run=True nothing is fetched or
    stored — the gaps are only counted and logged. Raises
    QuotexRateLimited (the caller waits 10 minutes and retries once,
    like every other run); a per-asset fetch failure is logged by the
    fetcher and that asset is skipped.
    """
    now = now or dhaka_now()
    date_str = date_str or now.strftime("%Y-%m-%d")
    if assets is None:
        try:
            assets = db.get_assets()
        except Exception:
            assets = []
    wanted = []
    for asset in assets:
        gaps = find_gaps(db, asset, date_str, now=now)
        if gaps:
            wanted.append((asset, gaps))
    if not wanted:
        logger.info("collector: gap-fill %s — no gaps found", date_str)
        return 0, 0, 0
    total_gaps = sum(len(gaps) for _, gaps in wanted)
    logger.info("collector: gap-fill %s — %d asset(s), %d gap(s)%s",
                date_str, len(wanted), total_gaps,
                " (dry run — nothing fetched)" if dry_run else "")
    for asset, gaps in wanted:
        for gs, ge in gaps:
            mins = int((ge - gs).total_seconds() // 60)
            logger.info("collector: gap-fill %s %s — missing %d min "
                        "(%s-%s Dhaka)", date_str, asset, mins,
                        gs.astimezone(DHAKA).strftime("%H:%M"),
                        ge.astimezone(DHAKA).strftime("%H:%M"))
    if dry_run:
        return len(wanted), total_gaps, 0
    spans = {}
    for asset, gaps in wanted:
        first_start = min(gs for gs, _ in gaps)
        spans[asset] = fetch_seconds_back(first_start, now)
    raw_by_asset = await _fetch_assets_3_at_a_time(
        session, [a for a, _ in wanted], spans)
    assets_filled = 0
    gaps_filled = 0
    total = 0
    for asset, gaps in wanted:
        raw = raw_by_asset.get(asset)
        if not raw:
            continue
        filled_here = 0
        asset_total = 0
        for gs, ge in gaps:
            _, inserted = _store_rows(db, asset, raw, gs, ge)
            total += inserted
            asset_total += inserted
            if inserted:
                filled_here += 1
        if filled_here:
            assets_filled += 1
            gaps_filled += filled_here
            logger.info("collector: gap-fill %s %s — %d/%d gap(s) filled, "
                        "%d candles", date_str, asset, filled_here,
                        len(gaps), asset_total)
    logger.info("collector: gap-fill %s finished — %d asset(s), %d gap(s), "
                "%d new candles", date_str, assets_filled, gaps_filled, total)
    return assets_filled, gaps_filled, total


# ---------------------------------------------------------------------------
# Fix 57 — throttle the backfill so the bot never freezes (2026-12-01)
#
# Symptom: /start and every button delayed for minutes, the live
# stream collecting very late, sometimes working, sometimes off
# (15:00-15:12 and after 15:55 on 2026-12-01; a manual Render
# Restart fixed it). Render was upgraded to $25 Standard (1 CPU,
# 2 GB RAM) and the SAME delay persisted — so it is NOT a CPU
# problem. Cause: the 30-day backfill runs as a background task,
# but each batch does heavy SYNCHRONOUS work on the event loop —
# a full-span asset is up to ~43k candles to convert and upsert
# in one _store_rows() call, plus ~31 count queries per asset for
# the completeness checks — with only a 1s sleep at the end of the
# fetch between batches. A webhook /start arriving mid-batch
# waited for the whole batch (minutes on a slow asset).
#
# Throttle (two parts, both inside run_backfill only):
# 1. _store_rows_throttled(): the store is split into chunks of
#    _BACKFILL_STORE_CHUNK_ROWS raw candles, yielding to the event
#    loop between chunks — so no single synchronous insert ever
#    holds the loop for its whole span. Chunking is data-identical:
#    rows_from_raw() converts each candle independently and
#    _store_rows() filters per row, so storing in chunks inserts
#    exactly the same rows.
#    The yield between chunks MUST be a real sleep
#    (_BACKFILL_CHUNK_YIELD_SECONDS, 0.02s), NOT asyncio.sleep(0):
#    a bare yield re-queues the yielding task via call_soon, so it
#    runs again AHEAD of timer-waiting tasks (a /start handler
#    doing sleep(0.01) hops) — the handler starved until the
#    batch-end pause (proven by a repro: sleep(0) never let the
#    handler run mid-store, sleep(0.05) let it finish right after
#    the first chunk). A 0.02s sleep forces the loop to process
#    timers, so the handler gets ~2 hops per chunk gap (its hops
#    are 0.01s) — and with 8+ chunk gaps per asset that is plenty.
#    0.02 (not 0.05): a 30-day backfill must still finish inside
#    the existing loop tests' real-time drive budget.
# 2. _backfill_yield(): a real pause (BACKFILL_BATCH_PAUSE_SECONDS,
#    default 1s) after every batch that fetched/stored anything —
#    the webhook handler and the live stream get a full window to
#    run, not just a single tick. Skipped batches (already in DB)
#    get no pause: they are fast and the next batch's fetch yields
#    anyway.
# Deliberately NOT used: asyncio.to_thread for the store (Fix 27's
# pattern) — the shared CandleDB connection is not thread-safe
# (sqlite3 check_same_thread, psycopg2 one-connection-per-thread),
# and a second connection would race the live stream's writes.
# Chunked yields achieve the same goal with no thread risk.
# Data, accuracy, the 429 rule, the 403 retry, the Fix 54 weekend
# skip, the Fix 55 background structure and the Fix 56 catch-up
# mode are all untouched — catch-up calls run_backfill, so it is
# throttled automatically too.
# ---------------------------------------------------------------------------
_BACKFILL_STORE_CHUNK_ROWS = 5000
_BACKFILL_CHUNK_YIELD_SECONDS = 0.02


async def _backfill_yield():
    """Fix 57: pause after a backfill batch that did work.

    A real sleep (not sleep(0)): the webhook handler and the live
    stream need a full window to run, and a 1s pause costs ~30s on
    a multi-hour backfill. A pause of 0 still yields once.
    """
    pause = config.BACKFILL_BATCH_PAUSE_SECONDS
    if pause and pause > 0:
        await asyncio.sleep(pause)
    else:
        await asyncio.sleep(0)


async def _store_rows_throttled(db, asset, raw, ts_min):
    """Fix 57: store one backfill asset's span in chunks, yielding
    between chunks. Returns (rows_in_window, new_in_db) — exactly
    what _store_rows() would return for the whole span, since the
    conversion and the ts filter are per-row. Only used by
    run_backfill (fill_gaps / incremental fetch small spans)."""
    total_rows = 0
    total_inserted = 0
    for i in range(0, len(raw), _BACKFILL_STORE_CHUNK_ROWS):
        chunk = raw[i:i + _BACKFILL_STORE_CHUNK_ROWS]
        n_rows, inserted = _store_rows(db, asset, chunk, ts_min)
        total_rows += n_rows
        total_inserted += inserted
        if i + _BACKFILL_STORE_CHUNK_ROWS < len(raw):
            await asyncio.sleep(_BACKFILL_CHUNK_YIELD_SECONDS)
    return total_rows, total_inserted


async def run_backfill(db, session, days=None, now=None):
    """Collect the last `days` completed days + today 00:00-now.

    One fetch per asset covers the whole span; days are split locally.
    Progress is saved per batch: each batch of 3 assets is fetched
    and stored immediately, and assets whose span is already complete
    are skipped — so a restart (Render sleep, crash, redeploy) resumes
    where the last run stopped instead of starting over from asset 1.
    Returns (assets_done, candles_inserted). Raises QuotexRateLimited.
    """
    days = days if days is not None else config.BACKFILL_DAYS
    now = now or dhaka_now()
    dates = backfill_dates(days, now)
    oldest_start, _ = day_window_utc(dates[-1])
    seconds_back = fetch_seconds_back(oldest_start, now)

    assets = await session.get_open_assets()
    if not assets:
        logger.warning("collector: no open assets from Quotex, using sample list")
        assets = list(config.SAMPLE_ASSETS)
    else:
        missing = recent_otc_assets_missing(db, assets)
        if missing:
            logger.warning("collector: %d recently-trading OTC asset(s) missing "
                           "from the Quotex open list — adding from DB: %s%s",
                           len(missing), ", ".join(sorted(missing)[:10]),
                           f" +{len(missing) - 10} more" if len(missing) > 10 else "")
            assets = list(assets) + missing
    logger.info("collector: backfill starting — %d assets, %d days (%s..%s), "
                "span %d seconds back",
                len(assets), days, dates[-1], dates[0], seconds_back)

    total = 0
    done = 0
    for i in range(0, len(assets), 3):
        batch = assets[i:i + 3]
        todo = [a for a in batch
                if not _asset_backfill_complete(db, a, dates, now)]
        if not todo:
            logger.info("collector: backfill batch %s — already in DB, skipped",
                        ", ".join(batch))
            done += len(batch)
            continue
        # Each asset fetches only its missing part: assets missing
        # OLD days get the full span (the tail alone would never
        # reach them), assets complete for old days get just the
        # recent tail (last stored candle -> now), not the whole
        # 30-day span.
        spans = {a: _backfill_seconds_back(db, a, dates, oldest_start, now)
                 for a in todo}
        raw_by_asset = await _fetch_assets_3_at_a_time(session, todo, spans)
        for asset, raw in raw_by_asset.items():
            if not raw:
                continue
            # Fix 57: chunked store (yields between chunks) so one
            # 30-day asset never blocks the event loop for its whole
            # insert; a real yield between assets too.
            n_rows, inserted = await _store_rows_throttled(
                db, asset, raw, oldest_start)
            total += inserted
            done += 1
            logger.info("collector: backfill %s — %d candles in window, %d new in DB",
                        asset, n_rows, inserted)
            await asyncio.sleep(_BACKFILL_CHUNK_YIELD_SECONDS)
        # Fix 57: pause after every batch that did work, so the
        # webhook handler and the live stream get a window to run
        # before the next batch's synchronous checks and fetch.
        await _backfill_yield()

    _safe_set_state(db, "last_backfill", utc_iso(now))
    _safe_set_state(db, "backfill_done", "true")
    _safe_set_state(db, "backfill_window", BACKFILL_WINDOW)
    _safe_set_state(db, "last_collection", utc_iso(now))
    nxt = now + timedelta(seconds=config.COLLECTOR_INTERVAL_SECONDS)
    _safe_set_state(db, "next_collection", utc_iso(nxt))
    logger.info("collector: backfill finished — %d assets, %d new candles, "
                "next run at %s (Dhaka)", done, total, nxt.strftime("%H:%M"))
    return done, total


async def run_incremental(db, session, now=None):
    """Collect the last interval (+10 min overlap) for all open assets.

    Each batch of 3 assets is fetched and stored immediately, so a
    restart keeps what was already collected.
    Returns (assets_done, candles_inserted). Raises QuotexRateLimited.
    """
    now = now or dhaka_now()
    start, end = recent_window_utc(now)
    seconds_back = fetch_seconds_back(start, now)
    mins = config.COLLECTOR_INTERVAL_SECONDS // 60

    assets = await session.get_open_assets()
    if not assets:
        logger.warning("collector: no open assets from Quotex, using sample list")
        assets = list(config.SAMPLE_ASSETS)
    else:
        missing = recent_otc_assets_missing(db, assets)
        if missing:
            logger.warning("collector: %d recently-trading OTC asset(s) missing "
                           "from the Quotex open list — adding from DB: %s%s",
                           len(missing), ", ".join(sorted(missing)[:10]),
                           f" +{len(missing) - 10} more" if len(missing) > 10 else "")
            assets = list(assets) + missing
    if is_weekend_dhaka(now.date()):
        # Fix 54: real-market assets are closed Sat/Sun (Dhaka) —
        # fetching them returns nothing and wastes time. OTC
        # assets trade 7 days a week, so they still run.
        real = [a for a in assets if not is_otc_asset(a)]
        if real:
            logger.info("collector: %s — skipping %d real-market asset(s) "
                        "(market closed): %s",
                        now.strftime("%A"), len(real),
                        ", ".join(sorted(real)[:10]))
            assets = [a for a in assets if is_otc_asset(a)]
    logger.info("collector: %d-minutely run starting — %d assets, window %s..%s Dhaka",
                mins, len(assets),
                start.astimezone(DHAKA).strftime("%H:%M"),
                end.astimezone(DHAKA).strftime("%H:%M"))

    total = 0
    done = 0
    failed = []
    for i in range(0, len(assets), 3):
        batch = assets[i:i + 3]
        raw_by_asset = await _fetch_assets_3_at_a_time(session, batch, seconds_back)
        for asset, raw in raw_by_asset.items():
            if not raw:
                failed.append(asset)
                continue
            n_rows, inserted = _store_rows(db, asset, raw, start, end)
            total += inserted
            done += 1
    # One retry for the assets whose fetch failed (the owner,
    # 2026-11-27: EURUSD-OTC stopped at 10:44 and the 12:00 run
    # never filled it — a single fetch timeout left a hole in that
    # asset until the next run). Only the failed assets are
    # re-fetched, after a short wait; a 429 still propagates to the
    # caller.
    if failed:
        logger.warning("collector: %d-minutely run retrying %d failed "
                       "asset(s): %s", mins, len(failed), ", ".join(failed))
        await asyncio.sleep(config.COLLECTOR_FAILED_ASSET_RETRY_SECONDS)
        raw_by_asset = await _fetch_assets_3_at_a_time(
            session, failed, seconds_back)
        for asset, raw in raw_by_asset.items():
            if not raw:
                continue
            n_rows, inserted = _store_rows(db, asset, raw, start, end)
            total += inserted
            done += 1
    _safe_set_state(db, "last_collection", utc_iso(now))
    nxt = now + timedelta(seconds=config.COLLECTOR_INTERVAL_SECONDS)
    _safe_set_state(db, "next_collection", utc_iso(nxt))
    logger.info("collector: %d-minutely run finished — %d assets, %d new candles, "
                "next run %s Dhaka",
                mins, done, total, nxt.strftime("%H:%M"))
    return done, total


# ---------------------------------------------------------------------------
# Status summary (used by the Bot Status button + backfill log)
# ---------------------------------------------------------------------------
def _dhaka_display(utc_iso_str):
    """Stored UTC 'YYYY-MM-DD HH:MM:SS' -> Dhaka string for display.

    Bot Status used to show the raw UTC value next to a Dhaka 'Time
    now', so every time looked 6 hours stale (last collection 05:48
    read as 5 AM when it was really 11:48 Dhaka).
    """
    if not utc_iso_str:
        return None
    try:
        dt = datetime.strptime(str(utc_iso_str), "%Y-%m-%d %H:%M:%S").replace(
            tzinfo=timezone.utc)
        return dt.astimezone(DHAKA).strftime("%Y-%m-%d %H:%M:%S")
    except ValueError:
        return str(utc_iso_str)


def get_status_summary(db, now=None):
    """Dict for the Bot Status view. No Quotex login here — DB only.

    Times are Dhaka (the stored values are UTC). The live stream's
    own status is included too — the 'Quotex session' line only
    covers the collector, which is deliberately disconnected between
    its runs.
    """
    now = now or dhaka_now()
    total = db.count_total()
    by_asset = db.count_by_asset()
    dates = db.get_dates()
    today_count, today_str = db.today_coverage(now)
    last_collection = _dhaka_display(db.get_state("last_collection"))
    next_collection = _dhaka_display(db.get_state("next_collection"))
    last_backfill = _dhaka_display(db.get_state("last_backfill"))
    last_login = _dhaka_display(db.get_state("quotex_last_login"))
    session_state = db.get_state("quotex_session", "not connected yet")
    stream_status = db.get_state("live_stream_status")
    stream_last_seen = _dhaka_display(db.get_state("live_stream_last_seen"))
    return {
        "mode": config.DATA_MODE,
        "backend": db.backend,
        "total_candles": total,
        "by_asset": by_asset,
        "dates": dates,
        "today_date": today_str,
        "today_count": today_count,
        "last_collection": last_collection,
        "next_collection": next_collection,
        "last_backfill": last_backfill,
        "quotex_last_login": last_login,
        "quotex_session": session_state,
        "live_stream_status": stream_status,
        "live_stream_last_seen": stream_last_seen,
        "now_dhaka": now.strftime("%Y-%m-%d %H:%M"),
    }


def log_status_summary(db, prefix="collector status"):
    """Log a one-block status summary (called after backfill)."""
    s = get_status_summary(db)
    logger.info("%s — mode=%s db=%s candles=%d assets=%d dates=%s "
                "today(%s)=%d last_collection=%s next=%s quotex=%s",
                prefix, s["mode"], s["backend"], s["total_candles"],
                len(s["by_asset"]), ",".join(s["dates"]) or "-",
                s["today_date"], s["today_count"],
                s["last_collection"], s["next_collection"],
                s["quotex_session"])


def _utc_iso_to_dhaka_date(iso_str):
    """Dhaka date (YYYY-MM-DD) of a stored UTC 'YYYY-MM-DD HH:MM:SS' string.

    last_backfill is stored as UTC (utc_iso), but "today" is a Dhaka
    date — comparing the raw [:10] (UTC date) against the Dhaka date
    is wrong for 00:00-06:00 Dhaka (18:00-24:00 UTC the day before):
    a backfill that ran at 00:30 Dhaka would look like "yesterday"
    and run again every cycle until 06:00. The daily auto-backfill
    (Fix 53) runs exactly in that window, so compare Dhaka dates.
    Returns None when the string does not parse.
    """
    try:
        dt = datetime.strptime(iso_str, "%Y-%m-%d %H:%M:%S").replace(
            tzinfo=timezone.utc)
        return dt.astimezone(DHAKA).strftime("%Y-%m-%d")
    except Exception:
        return None


def _backfill_already_done_today(db, now=None):
    """True when the backfill already ran today (Dhaka date).

    The same three conditions as the startup skip-check (Fix 53
    factors it out so the daily auto-backfill in the loop uses the
    identical rule): backfill_done is "true", the window version
    matches, and last_backfill is today's Dhaka date. A DB read
    error is treated as "done" — a broken state read must never
    start a backfill on its own (the loop keeps running).
    """
    now = now or dhaka_now()
    try:
        done = db.get_state("backfill_done") == "true"
        window_ok = db.get_state("backfill_window") == BACKFILL_WINDOW
        last_bf = db.get_state("last_backfill")
    except Exception as exc:  # noqa: BLE001 - never let a state read start work
        logger.warning("collector: could not read backfill state: %s", exc)
        return True
    return bool(done and window_ok and last_bf
                and _utc_iso_to_dhaka_date(last_bf) == now.strftime("%Y-%m-%d"))


# ---------------------------------------------------------------------------
# Fix 56 — 3-session catch-up mode (temporary, gap-triggered only)
# ---------------------------------------------------------------------------
# RISK (accepted by the owner, 2026-12-01): three concurrent Quotex
# logins on one account can trip a 429/403 or an account lock.
# Mitigations, in order:
#   1. The three logins happen SEQUENTIALLY (one after another, with
#      a short pause between them) — never a simultaneous burst.
#   2. Catch-up runs ONLY when there are significant gaps (today's
#      missing minutes across OTC assets reach
#      CATCH_UP_MIN_MISSING_MINUTES) or when the owner starts it
#      from the admin dashboard — never on every cycle.
#   3. It is SHORT-LIVED: at most CATCH_UP_MAX_PASSES verify-and-
#      fill passes, then all three sessions are closed and the bot
#      is back to ONE session (normal mode: one session per run).
#   4. A 403/429 on one session stops ONLY that session's work —
#      the other two keep going, and the daily auto-backfill
#      (Fix 53) remains the fallback for whatever is left.
# The sessions are split BY COLLECTOR (the owner, 2026-12-01),
# not by asset: session 1 = live stream only (it heals today's
# gaps the stream missed while disconnected), session 2 = 30-day
# backfill only, session 3 = 30-min incremental only. Each
# collector uses only its own session, so one collector's work
# never blocks another's. The live stream loop itself is NOT
# changed: catch-up never subscribes to live streams (that would
# double-subscribe) — its "live" session heals the stream's
# missed minutes through the history channel, the same channel
# the stream's own tail-fill uses.
CATCH_UP_ROLES = ("live", "backfill", "incremental")

_CATCH_UP_RUNNING = False


def catch_up_running():
    """True while a catch-up run is active (any caller)."""
    return _CATCH_UP_RUNNING


def catch_up_missing_minutes(db, now=None):
    """Missing minutes today across OTC assets (trigger metric).

    OTC assets trade 24h, so (minutes elapsed today) minus
    (candles stored today) is a real gap count. Real-market assets
    are excluded: they open later in the day, so a morning
    "missing" count for them would be a false positive. Never
    raises — a DB read failure reports 0 (no catch-up).
    Returns (total_missing_minutes, assets_with_gaps).
    """
    now = now or dhaka_now()
    today = now.strftime("%Y-%m-%d")
    start = now.replace(hour=0, minute=0, second=0, microsecond=0)
    expected = int((now - start).total_seconds() // 60)
    if expected <= 0:
        return 0, 0
    try:
        assets = db.get_assets()
    except Exception:
        return 0, 0
    total = 0
    with_gaps = 0
    for asset in assets:
        if not is_otc_asset(asset):
            continue
        try:
            stored = db.count_candles(asset, today)
        except Exception:
            continue
        missing = expected - stored
        if missing > 0:
            total += missing
            with_gaps += 1
    return total, with_gaps


def catch_up_needed(db, now=None, threshold=None):
    """(needed, missing_minutes): True when today's OTC gaps
    exceed the threshold (default CATCH_UP_MIN_MISSING_MINUTES)."""
    if threshold is None:
        threshold = config.CATCH_UP_MIN_MISSING_MINUTES
    missing, _ = catch_up_missing_minutes(db, now)
    return missing > threshold, missing


def _catch_up_verify(db, now=None):
    """Completeness check after a catch-up pass.

    Today: find_gaps() per asset (real holes in the middle of the
    day). Completed days in the backfill window: a day is
    incomplete when count < 1440 (skipping Fix-54 weekend dates
    for real-market assets, where nothing is expected). Returns
    {"missing_minutes_today", "incomplete_days",
    "assets_with_gaps", "complete"}.
    """
    now = now or dhaka_now()
    today = now.strftime("%Y-%m-%d")
    dates = backfill_dates(None, now)
    missing_minutes = 0
    incomplete_days = 0
    with_gaps = set()
    try:
        assets = db.get_assets()
    except Exception:
        assets = []
    for asset in assets:
        for gs, ge in find_gaps(db, asset, today, now=now):
            with_gaps.add(asset)
            missing_minutes += int((ge - gs).total_seconds() // 60)
    for d in dates:
        for asset in assets:
            if _skip_asset_on_date(asset, d):
                continue
            try:
                n = db.count_candles(asset, d)
            except Exception:
                n = 0
            if n < CANDLES_PER_DAY:
                incomplete_days += 1
                with_gaps.add(asset)
    return {
        "missing_minutes_today": missing_minutes,
        "incomplete_days": incomplete_days,
        "assets_with_gaps": sorted(with_gaps),
        "complete": missing_minutes == 0 and incomplete_days == 0,
    }


def catch_up_hole_minutes(db, now=None):
    """Real mid-day hole minutes today, via find_gaps().

    Unlike the count-based metric above, this is 0 for a fresh DB
    (no candles yet) and for an asset that simply has not started
    trading — only genuine holes *after* an asset's first candle
    count. It is the second stage of the loop's auto-trigger.
    """
    now = now or dhaka_now()
    today = now.strftime("%Y-%m-%d")
    try:
        assets = db.get_assets()
    except Exception:
        return 0
    total = 0
    for asset in assets:
        try:
            for gap_start, gap_end in find_gaps(db, asset, today,
                                                 now=now):
                total += int((gap_end - gap_start).total_seconds()
                             // 60)
        except Exception:
            continue
    return total


def catch_up_auto_trigger_ok(db, backfill_running, catch_up_running_flag,
                             now=None):
    """True when the loop may auto-start a catch-up this cycle.

    Only when nothing else is running, the backfill already ran
    today (so catch-up never fires while the backfill is still
    working — that would be a fourth session), and today's gaps
    exceed the threshold. The owner can always force it from the
    admin dashboard regardless of this check.

    Two-stage, so a fresh/empty DB never fires it: stage 1 is the
    cheap count-based check (missing minutes today over the
    threshold); stage 2 confirms with real mid-day holes via
    find_gaps(). A gap that sits entirely *before* an asset's first
    candle of the day (e.g. the stream was down from midnight) is
    not a find_gaps() hole — that case is left to the daily
    auto-backfill and the manual Catch-Up button, which use the
    count-based check.
    """
    if backfill_running or catch_up_running_flag:
        return False
    if not _backfill_already_done_today(db, now):
        return False
    needed, _ = catch_up_needed(db, now)
    if not needed:
        return False
    return (catch_up_hole_minutes(db, now)
            > config.CATCH_UP_MIN_MISSING_MINUTES)


async def _catch_up_job_with_429_retry(job, sleep, retry_wait, role):
    """Run one catch-up job (a no-arg coroutine function) with the
    per-session 429 rule: rest `retry_wait`, retry once, then stop.
    A 403 or any other error stops that job at once (the session
    is dead for this catch-up). Returns (status, result) where
    status is "ok", "rate_limited" or "failed". Never raises."""
    try:
        return "ok", await job()
    except quotex_client.QuotexRateLimited as exc:
        logger.warning("collector: catch-up %s hit 429 (%s) — resting "
                       "%d minutes, retrying once", role, exc,
                       retry_wait // 60)
        await sleep(retry_wait)
        try:
            return "ok", await job()
        except quotex_client.QuotexRateLimited:
            logger.warning("collector: catch-up %s hit 429 again — "
                           "stopping this session's work", role)
            return "rate_limited", None
        except Exception as exc2:
            logger.warning("collector: catch-up %s failed on retry: %s",
                           role, exc2)
            return "failed", exc2
    except Exception as exc:
        logger.warning("collector: catch-up %s failed: %s", role, exc)
        return "failed", exc


async def run_catch_up(db, session_factory=None, now=None, sleep=None,
                       max_passes=None, threshold_minutes=None):
    """3-session catch-up mode (Fix 56) — see the section header.

    Only runs when today's OTC gaps exceed `threshold_minutes`
    (default CATCH_UP_MIN_MISSING_MINUTES). Connects three
    dedicated sessions SEQUENTIALLY (live / backfill /
    incremental), runs the three collectors concurrently on
    their own sessions, verifies completeness, repeats up to
    `max_passes` times, then closes all three sessions and
    returns to 1-session normal mode. Never raises. Returns a
    result dict with started / needed / complete / passes /
    candles_inserted / sessions_created / sessions_connected /
    sessions_closed / mode ("normal") / session_failures.
    """
    global _CATCH_UP_RUNNING
    session_factory = session_factory or SharedQuotexSession
    sleep = sleep or asyncio.sleep
    now = now or dhaka_now()
    if max_passes is None:
        max_passes = config.CATCH_UP_MAX_PASSES
    retry_wait = config.COLLECTOR_429_RETRY_MINUTES * 60
    threshold = (threshold_minutes if threshold_minutes is not None
                 else config.CATCH_UP_MIN_MISSING_MINUTES)

    if _CATCH_UP_RUNNING:
        return {"started": False, "needed": True,
                "missing_minutes_before": None,
                "missing_minutes_after": None,
                "complete": False, "passes": 0, "candles_inserted": 0,
                "sessions_created": 0, "sessions_connected": 0,
                "sessions_closed": 0, "mode": "normal",
                "session_failures": {},
                "reason": "already running"}
    needed, missing_before = catch_up_needed(db, now, threshold)
    if not needed:
        logger.info("collector: catch-up not needed — %d missing minutes "
                    "today (threshold %d)", missing_before, threshold)
        return {"started": False, "needed": False,
                "missing_minutes_before": missing_before,
                "missing_minutes_after": missing_before,
                "complete": True, "passes": 0, "candles_inserted": 0,
                "sessions_created": 0, "sessions_connected": 0,
                "sessions_closed": 0, "mode": "normal",
                "session_failures": {},
                "reason": "no significant gaps"}
    _CATCH_UP_RUNNING = True
    sessions = {}
    failures = {}
    created = 0
    connected = 0
    total_inserted = 0
    passes = 0
    verify = _catch_up_verify(db, now)
    try:
        logger.info("collector: catch-up starting — %d missing minutes "
                    "today, 3 dedicated sessions (live / backfill / "
                    "incremental), logins sequential",
                    missing_before)
        today = now.strftime("%Y-%m-%d")
        # --- connect the three sessions SEQUENTIALLY ---
        for i, role in enumerate(CATCH_UP_ROLES):
            if i:
                # Short pause between logins: no burst of logins.
                await sleep(2)
            session = session_factory()
            created += 1
            try:
                await session.connect()
            except quotex_client.QuotexRateLimited as exc:
                logger.warning("collector: catch-up %s session hit 429 "
                               "on login — skipping this collector", role)
                failures[role] = f"429 on login: {exc}"
                try:
                    await session.close()
                except Exception:
                    pass
                continue
            except Exception as exc:
                logger.warning("collector: catch-up %s session login "
                               "failed: %s — skipping this collector",
                               role, exc)
                failures[role] = str(exc)
                try:
                    await session.close()
                except Exception:
                    pass
                continue
            session._catch_up_role = role  # tag for logs/tests
            sessions[role] = session
            connected += 1
            logger.info("collector: catch-up session connected: %s "
                        "(%d of 3)", role, len(sessions))
        if not sessions:
            logger.warning("collector: catch-up aborted — all 3 sessions "
                           "failed to log in")
            return {"started": True, "needed": True,
                    "missing_minutes_before": missing_before,
                    "missing_minutes_after": verify["missing_minutes_today"],
                    "incomplete_days_after": verify["incomplete_days"],
                    "assets_with_gaps_after": verify["assets_with_gaps"],
                    "complete": False, "passes": 0,
                    "candles_inserted": 0, "sessions_created": created,
                    "sessions_connected": 0, "sessions_closed": 0,
                    "mode": "normal", "session_failures": failures,
                    "reason": "all sessions failed to log in"}
        # --- passes: collect concurrently, verify, repeat ---
        try:
            live_assets = db.get_assets()
        except Exception:
            live_assets = []
        if is_weekend_dhaka(today):
            # Fix 54: real-market assets are closed Sat/Sun —
            # nothing to heal for them, only OTC trades.
            live_assets = [a for a in live_assets if is_otc_asset(a)]
        for pass_no in range(1, max_passes + 1):
            passes = pass_no
            jobs = []
            job_roles = []
            if "backfill" in sessions:
                sess = sessions["backfill"]
                jobs.append(_catch_up_job_with_429_retry(
                    lambda s=sess: run_backfill(db, s, now=now),
                    sleep, retry_wait, "backfill"))
                job_roles.append("backfill")
            if "incremental" in sessions:
                sess = sessions["incremental"]
                jobs.append(_catch_up_job_with_429_retry(
                    lambda s=sess: run_incremental(db, s, now=now),
                    sleep, retry_wait, "incremental"))
                job_roles.append("incremental")
            if "live" in sessions:
                sess = sessions["live"]
                jobs.append(_catch_up_job_with_429_retry(
                    lambda s=sess: fill_gaps(db, s, date_str=today,
                                             assets=list(live_assets),
                                             now=now),
                    sleep, retry_wait, "live"))
                job_roles.append("live")
            if not jobs:
                break
            results = await asyncio.gather(*jobs, return_exceptions=True)
            for role, res in zip(job_roles, results):
                if isinstance(res, Exception):
                    # _catch_up_job_with_429_retry never raises, but
                    # gather with return_exceptions=True is a belt
                    # and braces — treat it as a failed job.
                    logger.warning("collector: catch-up %s crashed: %s",
                                   role, res)
                    status, value = "failed", res
                else:
                    status, value = res
                if status == "ok" and isinstance(value, tuple) and value:
                    total_inserted += value[-1]
                else:
                    # This session is dead for the rest of the
                    # catch-up — close it so the next pass does not
                    # reuse it; its work is left for the daily
                    # auto-backfill (Fix 53).
                    failures[role] = status
                    try:
                        await sessions[role].close()
                    except Exception:
                        pass
                    del sessions[role]
                    logger.warning("collector: catch-up %s session stopped "
                                   "(%s) — its work is left for the daily "
                                   "auto-backfill", role, status)
            verify = _catch_up_verify(db, now)
            logger.info("collector: catch-up pass %d done — %d missing "
                        "minutes today, %d incomplete day(s) left",
                        pass_no, verify["missing_minutes_today"],
                        verify["incomplete_days"])
            if verify["complete"]:
                break
        # --- revert to 1 session (normal mode) ---
        closed = 0
        for role, session in list(sessions.items()):
            try:
                await session.close()
                closed += 1
            except Exception:
                pass
        sessions.clear()
        if not verify["complete"]:
            # Leave the daily auto-backfill (Fix 53) a reason to
            # retry: a partial catch-up must not mark the backfill
            # "done" for today.
            _safe_set_state(db, "backfill_done", "false")
        logger.info("collector: catch-up done — %s, %d pass(es), %d new "
                    "candles, back to 1 session (normal mode)",
                    "complete, no gaps" if verify["complete"]
                    else "gaps remain",
                    passes, total_inserted)
        return {"started": True, "needed": True,
                "missing_minutes_before": missing_before,
                "missing_minutes_after": verify["missing_minutes_today"],
                "incomplete_days_after": verify["incomplete_days"],
                "assets_with_gaps_after": verify["assets_with_gaps"],
                "complete": verify["complete"], "passes": passes,
                "candles_inserted": total_inserted,
                "sessions_created": created,
                "sessions_connected": connected,
                "sessions_closed": closed, "mode": "normal",
                "session_failures": failures,
                "reason": ("complete" if verify["complete"]
                           else "gaps remain after max passes")}
    finally:
        _CATCH_UP_RUNNING = False


# ---------------------------------------------------------------------------
# Background loop (started from main.py post_init)
# ---------------------------------------------------------------------------
async def collector_loop(db=None, session_factory=None, sleep=None, bot=None):
    """Backfill once (in the background), then an incremental run
    every COLLECTOR_INTERVAL_SECONDS, forever.

    Plus a daily auto-backfill after midnight Dhaka (Fix 53): each
    cycle, if the backfill has not run today, it starts as a
    background task — the incremental runs keep going, never blocked.

    Fix 55: the STARTUP backfill also runs as a background task
    (it used to be awaited here, so a 30-day backfill blocked the
    incremental loop for hours and today's data stopped — after
    the 2026-12-01 00:13 deploy, Last collection stayed at
    2026-11-30 23:46:46). After any successful backfill, today's
    gaps are filled too (gaps that formed while the backfill ran).

    session_factory: callable returning a SharedQuotexSession
    (tests inject a fake one). sleep: awaitable seconds (tests inject
    a fast one). bot: telegram Bot for Auto Signal sends (None = off).
    Never raises out of the loop — errors are logged
    and the next cycle is tried.
    """
    db = db or candles_db.get_candle_db()
    session_factory = session_factory or SharedQuotexSession
    sleep = sleep or asyncio.sleep
    interval = config.COLLECTOR_INTERVAL_SECONDS
    retry_wait = config.COLLECTOR_429_RETRY_MINUTES * 60

    logger.info("collector: starting (backfill %d days, then every %d minutes)",
                config.BACKFILL_DAYS, interval // 60)

    async def _one_run(kind):
        """One connected run (backfill or incremental). Returns True on
        success, 'rate_limited' on 429, False on other errors."""
        session = session_factory()
        try:
            await session.connect()
            _safe_set_state(db, "quotex_last_login", utc_iso(dhaka_now()))
            _safe_set_state(db, "quotex_session", "connected")
            await _capture_payouts(db, session)
            if kind == "backfill":
                await run_backfill(db, session)
            else:
                await run_incremental(db, session)
            return True
        except quotex_client.QuotexRateLimited as exc:
            _safe_set_state(db, "quotex_session", f"rate limited (429): {exc}")
            logger.warning("collector: 429 — %s", exc)
            return "rate_limited"
        except Exception as exc:
            _safe_set_state(db, "quotex_session", f"error: {exc}")
            logger.warning("collector: run failed: %s", exc)
            return False
        finally:
            try:
                await session.close()
            except Exception:
                pass
            _safe_set_state(db, "quotex_session", "disconnected (between runs)")

    async def _today_gap_fill():
        """Fill today's missing minutes after a backfill (Fix 55).

        The backfill fetches each asset once, so gaps that form
        WHILE it runs (live-stream disconnects — the owner,
        2026-12-01: 00:20-00:27, 03:37-03:42 and more) are still
        missing when it finishes. This pass reuses fill_gaps()
        for today's Dhaka date, so only the missing minutes are
        fetched (one span per asset, 3 at a time). Best effort: a
        429 (or any failure) is logged and skipped — the next
        30-min incremental run covers recent gaps and tomorrow's
        backfill retries the rest. Never raises. Returns the
        fill_gaps() tuple, or None when it did not run.
        """
        today = dhaka_now().strftime("%Y-%m-%d")
        try:
            assets = db.get_assets()
        except Exception:
            assets = []
        if is_weekend_dhaka(today):
            # Fix 54: real-market assets are closed Sat/Sun —
            # nothing to fill for them, only OTC trades.
            assets = [a for a in assets if is_otc_asset(a)]
        logger.info("collector: backfill done — filling today's gaps (%s)",
                    today)
        session = session_factory()
        try:
            await session.connect()
            return await fill_gaps(db, session, date_str=today,
                                   assets=assets)
        except quotex_client.QuotexRateLimited as exc:
            logger.warning("collector: today gap-fill hit 429 (%s) — "
                           "skipping, next incremental run will cover "
                           "recent gaps", exc)
            return None
        except Exception as exc:
            logger.warning("collector: today gap-fill failed: %s", exc)
            return None
        finally:
            try:
                await session.close()
            except Exception:
                pass

    async def _auto_backfill_runner():
        """One background backfill run (Fix 53; Fix 55: also the
        startup backfill).

        Same 429 rule as the old startup path: rest 10 minutes,
        retry once, then stop until tomorrow. A transient failure
        (e.g. 403) also gets one retry after a short wait. After a
        successful backfill, today's gaps are filled too (Fix 55)
        — gaps that formed while the backfill ran. Never raises —
        the loop must keep running even if the backfill fails.
        Returns the _one_run result (True / "rate_limited" / False).
        """
        try:
            result = await _one_run("backfill")
        except Exception as exc:
            logger.warning("collector: auto backfill run crashed: %s", exc)
            result = False
        if result == "rate_limited":
            logger.info("collector: auto backfill hit 429, retrying in %d minutes",
                        config.COLLECTOR_429_RETRY_MINUTES)
            await sleep(retry_wait)
            try:
                result = await _one_run("backfill")
            except Exception as exc:
                logger.warning("collector: auto backfill retry crashed: %s", exc)
                result = False
            if result == "rate_limited":
                logger.warning("collector: auto backfill hit 429 again, "
                               "will retry tomorrow")
        if result is False:
            logger.info("collector: auto backfill failed (e.g. login 403), "
                        "retrying once in %d seconds",
                        config.COLLECTOR_FAILED_RUN_RETRY_SECONDS)
            await sleep(config.COLLECTOR_FAILED_RUN_RETRY_SECONDS)
            try:
                result = await _one_run("backfill")
            except Exception as exc:
                logger.warning("collector: auto backfill retry crashed: %s", exc)
                result = False
        if result is True:
            log_status_summary(db, "collector: auto backfill done")
            await _today_gap_fill()
        return result

    # Guard state shared by the startup backfill and the daily
    # auto-backfill check (Fix 55): at most one backfill runs at a
    # time; the loop check below reuses this same task handle, so
    # it never starts a second backfill while the startup one is
    # still running.
    auto_bf_task = None
    auto_bf_failed_for = None
    auto_bf_skip_logged_for = None
    # Fix 56: handle for the auto-started catch-up task (same
    # pattern as auto_bf_task — at most one catch-up at a time).
    catch_up_task = None

    # --- backfill first (skip if already done today) ---
    # The backfill also re-runs when the window version changed
    # (e.g. half-day -> full-day), so the missing half of every day
    # gets collected instead of being skipped as "done".
    if _backfill_already_done_today(db):
        try:
            last_bf = db.get_state("last_backfill")
        except Exception:
            last_bf = "?"
        logger.info("collector: backfill already done today (%s), skipping", last_bf)
    else:
        # Fix 55: run it as a background task, do NOT await it —
        # awaiting a 30-day backfill (6-10 hours) blocked the
        # 30-min incremental loop entirely (2026-12-01: Last
        # collection stuck at 2026-11-30 23:46:46, every asset
        # grew the same live-stream disconnect gaps). The loop
        # below starts at once, so the incremental runs keep
        # collecting today's data while the backfill runs.
        logger.info("collector: backfill running in background — "
                    "incremental collector active")
        auto_bf_task = asyncio.create_task(_auto_backfill_runner())

    # --- then every COLLECTOR_INTERVAL_SECONDS, forever ---
    # Daily auto-backfill (Fix 53): the backfill used to run only on
    # startup, so a bot that stayed up across midnight never filled
    # the missing old days (the owner, 2026-11-30: Fix 52's 30-day
    # backfill was skipped on deploy because it had already run that
    # day). Each cycle, if the backfill has not run today (Dhaka
    # date), start it as a background task — the incremental runs
    # keep going and are never blocked by it. At most one
    # auto-backfill runs at a time (guard); a failed run is not
    # retried until tomorrow (no hammering); the "already done"
    # skip is logged at most once a day.
    while True:
        await sleep(interval)
        try:
            result = await _one_run("incremental")
        except Exception as exc:
            logger.warning("collector: incremental run crashed: %s", exc)
            continue
        if result == "rate_limited":
            logger.info("collector: incremental run hit 429, retrying in %d minutes",
                        config.COLLECTOR_429_RETRY_MINUTES)
            await sleep(retry_wait)
            try:
                await _one_run("incremental")
            except Exception as exc:
                logger.warning("collector: incremental retry crashed: %s", exc)
        if result is False:
            # Same one-retry rule as the backfill above: a transient
            # login failure (403) must not cost a whole 30-minute
            # cycle when the block usually clears within minutes.
            logger.info("collector: incremental run failed (e.g. login 403), "
                        "retrying once in %d seconds",
                        config.COLLECTOR_FAILED_RUN_RETRY_SECONDS)
            await sleep(config.COLLECTOR_FAILED_RUN_RETRY_SECONDS)
            try:
                result = await _one_run("incremental")
            except Exception as exc:
                logger.warning("collector: incremental retry crashed: %s", exc)
        # --- daily auto-backfill check (Fix 53) ---
        # Runs after the incremental, so the time-sensitive run is
        # never delayed by it. The backfill itself runs as a
        # background task (it can take hours for 30 days).
        if auto_bf_task is not None and auto_bf_task.done():
            if auto_bf_task.cancelled():
                _bf_result = False
            else:
                try:
                    _bf_result = auto_bf_task.result()
                except Exception:
                    _bf_result = False
            if _bf_result is not True:
                # Failed (429 again, or a transient error): do not
                # hammer Quotex — try again tomorrow, not next cycle.
                auto_bf_failed_for = dhaka_now().strftime("%Y-%m-%d")
            auto_bf_task = None
        if auto_bf_task is None:
            today = dhaka_now().strftime("%Y-%m-%d")
            if auto_bf_failed_for == today:
                pass  # failed today already; try again tomorrow
            elif _backfill_already_done_today(db):
                if auto_bf_skip_logged_for != today:
                    logger.info("collector: auto backfill already done "
                                "today, skipping")
                    auto_bf_skip_logged_for = today
            else:
                try:
                    last_bf = db.get_state("last_backfill")
                except Exception:
                    last_bf = "?"
                logger.info("collector: auto backfill starting — last "
                            "backfill was %s", last_bf)
                auto_bf_task = asyncio.create_task(_auto_backfill_runner())
        # --- catch-up check (Fix 56) ---
        # Only when the backfill already ran today (so catch-up
        # never fires while the backfill is still working — that
        # would be a fourth session) and today's gaps exceed the
        # threshold. The check itself is cheap (COUNT queries);
        # the 3-session run only starts when it is really needed.
        # The owner can always force it from the admin dashboard.
        if catch_up_task is not None and catch_up_task.done():
            catch_up_task = None
        if (catch_up_task is None
                and catch_up_auto_trigger_ok(
                    db, auto_bf_task is not None, catch_up_running(),
                    dhaka_now())):
            logger.info("collector: catch-up needed — starting "
                        "3-session catch-up in the background")
            catch_up_task = asyncio.create_task(
                run_catch_up(db, session_factory))
