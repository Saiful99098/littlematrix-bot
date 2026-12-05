"""Live candle stream (hybrid): one persistent Quotex WebSocket that
writes each closed 1-minute candle for every open asset into the DB
as it arrives.

The batch collector stays the backbone (gap-filling source
of truth); the stream only makes data fresher — AI Signal, Market
Live, Trend Scan and Candle Scan then read candles at most ~1 minute
old instead of up to 30 minutes old, and the CHECKER finds the recent
candles it needs right after a signal window ends.

Safety, in order:
- The batch collector still runs every 30 minutes and fills any gap,
  so a dead stream can never lose data permanently.
- Inserts are idempotent (UNIQUE(asset, ts) — ON CONFLICT DO NOTHING),
  so a candle arriving via both stream and batch is stored once.
- One Quotex login at a time across the process (the collector's
  _CONNECT_LOCK): stream reconnects and collector runs never log in
  simultaneously.
- Reconnects back off on the Fix 90 ladder (10s -> 30s -> 60s ->
  120s -> 300s cap); the vendored WS client's own auto-reconnect
  is disabled for the shared session (collector._build_client),
  so this loop is the SINGLE reconnect authority — no more ~2s
  reconnect bursts from the client's background loop. A 429
  destroys the WS client first (killing its background retries),
  then hard-rests 10 minutes, then 20, then 30 (cap), with ZERO
  connection attempts during the rest — then exactly one retry.
  A long clean run resets both the backoff and the 429 streak.
- On (re)connect the stream tail-fills each asset from its last
  stored candle, so a disconnect gap is closed immediately; a
  tail-fill that stores nothing for stale assets retries once
  after 10s instead of waiting for the next collector run.
- The stream tracks per-asset candle-flow transitions (the owner,
  2026-11-28): which asset's candles just stopped and which just
  resumed — stored in the DB state so Bot Status can show them.
- The loop never raises out of live_stream_loop — a dead stream is
  logged loudly and retried, like the collector loop.

Set LIVE_STREAM_ENABLED=false to turn the stream off; the bot then
works exactly as before, from the batch collector alone.
"""
from __future__ import annotations

import asyncio
import json
import logging
import time
from datetime import datetime, timedelta, timezone

from . import candles_db, config, quotex_client
from .candles_db import DHAKA, utc_iso
from .collector import (
    SharedQuotexSession,
    _capture_payouts,
    _fetch_assets_3_at_a_time,
    _safe_set_state,
    _tail_seconds_back,
    backfill_dates,
    day_window_utc,
    dhaka_now,
    fetch_seconds_back,
    get_shared_session,
    is_login_blocked,
    is_rate_limited,
    login_throttle_seconds_left,
    note_login_throttle,
    is_otc_asset,
    is_weekend_dhaka,
    recent_otc_assets_missing,
    register_stream_assets,
    rows_from_raw,
    stream_subscriptions,
)

logger = logging.getLogger("littlematrix.live_stream")

# A subscribed asset counts as "was trading recently" when its last
# stored candle is within this long (24h). Used by the never-ticked
# check: a subscribed asset that was trading recently but delivers
# no tick at all in this run has a broken subscription.
_NEVER_TICKED_RECENT_SECONDS = 86400
# After a never-ticked reconnect, don't re-trigger for the same
# asset within this long (2h) — bounds reconnect flapping when a
# subscription stays broken.
_NEVER_TICKED_COOLDOWN_SECONDS = 7200
# Tail-fill skip window (the owner, 2026-11-27): an asset whose last
# stored candle is this fresh has no gap worth fetching — the fetch
# floor is 10 min, so fetching it would only re-store minutes the DB
# already has. Skipping current assets is what keeps the tail-fill
# cheap in the normal case.
_TAIL_FILL_SKIP_SECONDS = 120
# Payout refresh interval (the owner, 2026-11-28): the live stream
# refreshes the payout snapshot this often, reusing its own session.
_PAYOUT_REFRESH_SECONDS = 120
# Fix 92 (2026-12-05): SSID refresh interval — every 30 minutes the
# poll loop asks the live authenticated session for a fresh SSID
# token (one digest GET, no login) and saves it when Quotex issues
# a new one. Only while the WS is connected (the loop returns early
# on disconnect), so a dead session never refreshes.
_SSID_REFRESH_SECONDS = 1800
# Fix 83: minimum seconds between live-ticks publishes (see
# _publish_live_ticks). The viewer refreshes every 10 s, so 5 s
# stays 2x fresher than it needs — the old code published on EVERY
# 1 s poll (a json.dumps + DB set_state 3,600 times an hour).
_LIVE_PUBLISH_MIN_SECONDS = 5
# Live ticks for the candle viewer (the owner, 2026-11-28): the DB
# stores only CLOSED candles, so the viewer cannot draw the forming
# (live) candle from the DB alone. The poll loop publishes the
# forming 1-minute candle per asset under this DB state key as JSON:
# {asset: {"minute": "YYYY-MM-DD HH:MM" (UTC), "open": float,
# "high": float, "low": float, "close": float, "ts": int}} where ts
# is the Unix seconds (UTC) of the asset's newest tick this poll.
# Only assets that ticked in this poll are included — a missing
# entry means that asset is STALE to the viewer. The forming candle
# comes straight from the tick buckets _store_tick_candles already
# builds (open = first tick of the minute, close = latest, high/low
# = extremes), so the viewer gets the true intra-minute high/low
# even if the page just loaded — no extra Quotex request.
_LIVE_TICKS_STATE_KEY = "live_ticks"
# Disconnect detector (the owner, 2026-11-28): per-asset candle-flow
# transitions are stored under this DB state key as JSON
# {"stopped": [[asset, "HH:MM"], ...], "resumed": [[asset, "HH:MM"],
# ...]} — Bot Status reads it. "Stopped" = the asset's candles went
# quiet while others kept ticking; "Resumed" = its candles flowed
# again after being stopped.
_FLOW_STATE_KEY = "live_stream_flow"
# How many resumed assets Bot Status keeps (most recent first).
_FLOW_RESUMED_KEEP = 10
# Reconnect backoff (the owner, 2026-11-28): the first reconnect
# waits 10s (was 30s) so a disconnect gap heals faster; a flapping
# connection still doubles up to the 300s cap.
_RECONNECT_BACKOFF_SECONDS = 10
# Fix 90 (2026-12-05): the non-429 reconnect backoff LADDER.
# 10s -> 30s -> 60s -> 120s -> 300s (cap) — the old doubling
# (10 -> 20 -> 40 -> ...) was replaced because the vendored WS
# client's own 1s-base retries produced ~2s reconnect bursts;
# the ladder is the loop's own pacing now that the client's
# auto-reconnect is disabled (collector._build_client).
_RECONNECT_BACKOFF_LADDER = (10, 30, 60, 120, 300)
# Fix 90 (2026-12-05): the 429 rest LADDER — 10 min, then 20,
# then 30 (cap). Consecutive 429s escalate; a long clean run (or
# any non-429 outcome) resets the streak to the 10-minute rest.
_RATE_LIMITED_REST_SECONDS = (600, 1200, 1800)
# Fix 84 (the owner, 2026-12-04): login-blocked (403) cooldown.
# A 403 is not a transient disconnect — Quotex is refusing logins,
# and every retry extends the block (the stream retried every
# ~40-80s through the 2026-12-04 throttle). The first 403 cools
# down 10 minutes, like the 429 rest; each consecutive 403 doubles
# it, up to 30 minutes. A long clean run resets the streak. The
# cooldown is recorded in the shared throttle state too, so
# Catch-Up and Fill Gaps defer instead of firing their own logins
# into the block. The 30-min collector + tail-fill keep the DB fed
# meanwhile, so a longer stream pause loses no data.
_LOGIN_BLOCKED_FIRST_COOLDOWN_SECONDS = 600
_LOGIN_BLOCKED_MAX_COOLDOWN_SECONDS = 1800
# Fix 84: never-ticked confirmation window. A fresh run's
# subscriptions can take minutes to deliver a first tick, so an
# asset that never ticked is only a SUSPECT until it stays silent
# this long past first suspicion — then the stream reconnects for
# it. (The 11:05 drop on 2026-12-04 reconnected a 3.5-minute-old
# run for 21 assets that had simply not ticked yet.)
_NEVER_TICKED_CONFIRM_SECONDS = 60
# Tail-fill retry (the owner, 2026-11-28): when a reconnect's
# tail-fill stores nothing for stale assets (the AUDCAD_otc
# 00:18-00:20 gap on 2026-11-28 waited for the next 30-min collector
# run), retry once after this long instead of waiting.
_TAIL_FILL_RETRY_SECONDS = 10


def _load_flow_state(db):
    """(stopped, resumed) from the DB state: stopped is {asset:
    "HH:MM"} for assets currently stopped; resumed is [(asset,
    "HH:MM")] most recent first. Empty on any error or no state."""
    try:
        raw = db.get_state(_FLOW_STATE_KEY, None)
    except Exception:
        return {}, []
    if not raw:
        return {}, []
    try:
        data = json.loads(raw)
    except Exception:
        return {}, []
    stopped = {a: t for a, t in data.get("stopped", [])}
    resumed = [(a, t) for a, t in data.get("resumed", [])]
    return stopped, resumed


def _save_flow_state(db, stopped, resumed):
    """Persist the (stopped, resumed) flow state; never raises."""
    data = {"stopped": sorted(stopped.items()),
            "resumed": list(resumed)[:_FLOW_RESUMED_KEEP]}
    _safe_set_state(db, _FLOW_STATE_KEY, json.dumps(data))


def _dhaka_hhmm():
    """The current Dhaka time as HH:MM."""
    return dhaka_now().strftime("%H:%M")


def _tail_is_stale(db, asset, now):
    """True when the asset's last DB candle is older than the skip
    window (or missing/unreadable) — it has a real gap worth fetching."""
    try:
        last = db.last_candle_time(asset)
    except Exception:
        return True
    if not last:
        return True
    try:
        last_dt = datetime.strptime(last, "%Y-%m-%d %H:%M:%S").replace(
            tzinfo=timezone.utc)
    except ValueError:
        return True
    return ((now.astimezone(timezone.utc) - last_dt).total_seconds()
            > _TAIL_FILL_SKIP_SECONDS)


def _row_from_event(asset, ev, prev_ts, prev_close):
    """One closed-candle server event -> DB row, or None to skip.

    The 'candle-generated' event carries index (unix ts), open, high,
    low, close. If open is missing, it is the previous candle's close
    — but only when the previous candle ends exactly where this one
    starts (continuous 1-min candles); otherwise the row is skipped
    and the batch collector fills it with the true values. A guessed
    open must never overwrite the batch's true candle (inserts are
    ON CONFLICT DO NOTHING).
    """
    try:
        idx = int(ev.get("index") or ev.get("time") or 0)
        high, low, close = ev.get("high"), ev.get("low"), ev.get("close")
        if not idx or None in (high, low, close):
            return None
        open_ = ev.get("open")
        if open_ is None:
            if (prev_ts is not None and prev_close is not None
                    and idx - int(prev_ts.timestamp()) == 60):
                open_ = prev_close
            else:
                return None
        ts = datetime.fromtimestamp(idx, tz=timezone.utc)
        return {"ts": ts, "open": float(open_), "high": float(high),
                "low": float(low), "close": float(close)}
    except (TypeError, ValueError):
        return None


async def _stream_assets(db, session):
    """Assets to stream: live open assets, falling back to every
    asset already in the DB when the live list fails."""
    try:
        assets = await session.get_open_assets()
    except Exception as exc:
        logger.warning("live stream: open assets failed: %s", exc)
        assets = None
    if assets:
        # The open list can silently drop a pair while its market
        # stays open (the owner, 2026-11-27: 20 major forex OTC pairs
        # vanished at 10:44) — add recently-trading OTC assets from
        # the DB so they keep streaming and tail-filling anyway.
        missing = recent_otc_assets_missing(db, assets)
        if missing:
            logger.warning("live stream: %d recently-trading OTC asset(s) "
                           "missing from the Quotex open list — adding "
                           "from DB: %s%s",
                           len(missing), ", ".join(sorted(missing)[:10]),
                           f" +{len(missing) - 10} more" if len(missing) > 10 else "")
            assets = sorted(set(assets) | set(missing))
        return sorted(set(assets))
    try:
        return sorted(db.get_assets())
    except Exception:
        return []


def _pick_stream_assets(assets, test_asset):
    """TEST MODE (2026-11-26): the 61-asset bulk subscribe never
    delivered a single 'candle-generated' event, even with the
    numeric-code follow sent for all 61. When LIVE_STREAM_TEST_ASSET
    names one asset, stream only that asset — if events flow for one,
    the server caps bulk subscribes; if not, the subscribe itself is
    wrong. An empty test asset (default) streams everything, as
    before. The name may use '-' or '_' (BTCUSD-OTC = BTCUSD_otc)."""
    if not test_asset:
        return list(assets)
    wanted = test_asset.replace("-", "_").upper()
    for asset in assets:
        if asset.replace("-", "_").upper() == wanted:
            logger.info("live stream: TEST MODE — streaming only %s", asset)
            return [asset]
    logger.warning("live stream: TEST asset %s is not open — streaming all %d assets",
                   test_asset, len(assets))
    return list(assets)


# Tick filter (the owner, 2026-11-28): a bad tick (a wrong price from
# the feed) poisons the whole 1-min candle it lands in — and every
# tool reads that candle (AI Signal, Candle Scan, Trend Scan, Market
# Live, CHECKER). Drop a tick whose price jumps too far from the
# asset's last accepted price in a single step. A genuine level
# shift is NOT dropped: a jump is held as a suspect, and only
# accepted when the next tick confirms the new level (within 1%);
# a lone spike is dropped when the next tick comes back near the
# reference. The filter runs in one place only — the poll loop,
# before the ticks reach the candle builder.
_TICK_FILTER_MAX_JUMP = 0.05  # 5% in one tick
_TICK_FILTER_CONFIRM = 0.01  # 1% — the next tick must agree


def _filter_ticks(ticks, last_price, suspects):
    """Drop abnormal-price ticks.

    `last_price` maps asset -> last accepted price (seeded from the
    DB's last candle close); `suspects` maps asset -> a held tick
    that jumped too far, awaiting confirmation. Both dicts are
    updated in place. Returns (filtered_ticks, n_dropped)."""
    dropped = 0
    out = {}
    for asset, tick_list in (ticks or {}).items():
        kept = []
        ref = last_price.get(asset)
        suspect = suspects.get(asset)
        for t in tick_list or []:
            try:
                price = float(t["price"])
            except (KeyError, TypeError, ValueError):
                continue
            if price <= 0:
                dropped += 1
                continue
            if ref is None or ref <= 0:
                kept.append(t)
                last_price[asset] = price
                ref = price
                suspect = None
                continue
            if abs(price - ref) / ref > _TICK_FILTER_MAX_JUMP:
                if suspect is not None and abs(
                        price - suspect[1]) / suspect[1] <= _TICK_FILTER_CONFIRM:
                    # Confirmed: the level really moved — accept the
                    # suspect tick too, then this one.
                    kept.append(suspect[0])
                    kept.append(t)
                    last_price[asset] = price
                    ref = price
                    suspect = None
                else:
                    # A new suspect replaces an old one — the old one
                    # was a spike, not a shift.
                    if suspect is not None:
                        dropped += 1
                    suspect = (t, price)
                continue
            # A normal tick: a pending suspect was a lone spike.
            if suspect is not None:
                dropped += 1
                suspect = None
            kept.append(t)
            last_price[asset] = price
            ref = price
        if suspect is not None:
            suspects[asset] = suspect
        elif asset in suspects:
            del suspects[asset]
        if kept:
            out[asset] = kept
    return out, dropped


async def _tail_fill(db, session, assets, now=None, sleep=None):
    """Fetch only each asset's missing tail (last stored candle ->
    now) and store it — closes the gap a disconnect left behind.
    Reuses the collector's tail machinery; never raises. Returns
    the number of candles stored.

    Assets already current (last candle within _TAIL_FILL_SKIP_SECONDS)
    are skipped: fetching them would only re-store minutes the DB
    already has (the fetch floor is 10 min), and skipping them is
    what keeps the tail-fill cheap in the normal case — a restart a
    minute after the old instance stopped has almost nothing to fetch.

    Retry (the owner, 2026-11-28): when the first attempt has stale
    assets to heal but stores nothing (the AUDCAD_otc 00:18-00:20
    gap on 2026-11-28 waited for the next 30-min collector run),
    wait _TAIL_FILL_RETRY_SECONDS and try once more instead of
    waiting for the next cycle.
    """
    sleep = sleep or asyncio.sleep
    now = now or dhaka_now()
    try:
        dates = backfill_dates(config.BACKFILL_DAYS, now)
        oldest_start, _ = day_window_utc(dates[-1])
        todo = [a for a in assets if _tail_is_stale(db, a, now)]
        if not todo:
            return 0
        spans = {a: _tail_seconds_back(db, a, oldest_start, now)
                 for a in todo}
        total = await _tail_fill_attempt(db, session, todo, spans)
        if total == 0:
            logger.warning(
                "live stream: tail-fill stored nothing for %d stale "
                "asset(s) — retrying once in %ds",
                len(todo), _TAIL_FILL_RETRY_SECONDS)
            await sleep(_TAIL_FILL_RETRY_SECONDS)
            total = await _tail_fill_attempt(db, session, todo, spans)
        if total:
            logger.info("live stream: tail-fill stored %d candles", total)
        return total
    except quotex_client.QuotexRateLimited:
        raise
    except Exception as exc:
        logger.warning("live stream: tail-fill failed: %s", exc)
        return 0


async def _tail_fill_attempt(db, session, todo, spans):
    """One tail-fill fetch+store pass over `todo`. Returns the number
    of candles stored (0 when the fetch returned nothing)."""
    # Fix 83: stream — fetch AND store each batch of 3 assets before
    # fetching the next, instead of holding every stale asset's raw
    # candles at once (same accumulation as the old fill_gaps).
    total = 0
    for i in range(0, len(todo), 3):
        batch = todo[i:i + 3]
        results = await _fetch_assets_3_at_a_time(session, batch, spans)
        for asset, raw in results.items():
            if not raw:
                continue
            # Batch truth: overwrite tick-built rows for the same minutes.
            total += db.insert_candles(asset, rows_from_raw(raw),
                                       on_conflict="update")
    return total


# Fix 80 (the owner, 2026-12-03): how late a tick may still
# update a tick-built candle — 10 minutes. A tick for a minute
# built longer ago than this is still skipped; the 30-min batch
# remains the backstop for those.
_LATE_TICK_WINDOW_SECONDS = 600


def _store_tick_candles(db, ticks, period, buckets, built_until, now_s):
    """Build 1-minute candles from live price ticks and store the
    minutes that have closed.

    2026-11-26: the server never sends 'candle-generated' — not for
    61 assets, not even for 1 — but the SAME subscribe already
    delivers price ticks (the lib's own realtime-price path waits on
    them, not on the event). A tick is [asset, ts-seconds, price]:
    feed it through the vendored process_tick (open = first tick of
    the minute, close = latest, high/low = extremes). Closed minutes
    are inserted with on_conflict="nothing", so a tick-built row
    never overwrites a batch/event row — the batch collector
    (on_conflict="update") corrects it with the server's true candle
    within 30 minutes. Returns (n_inserted, n_assets_with_ticks,
    newest_tick_ts|None)."""
    from pyquotex.utils.processor import process_tick

    cur_min = now_s - (now_s % period)
    inserted = 0
    newest_ts = None
    for asset, tick_list in (ticks or {}).items():
        if not tick_list:
            continue
        asset_buckets = buckets.setdefault(asset, {})
        for t in tick_list:
            try:
                ts = float(t["time"])
                price = float(t["price"])
            except (KeyError, TypeError, ValueError):
                continue
            if ts > 1e11:  # milliseconds — normalize to seconds
                ts /= 1000.0
            if newest_ts is None or ts > newest_ts:
                newest_ts = ts
            minute = int(ts // period * period)
            if minute <= built_until.get(asset, -1):
                # Fix 80: a late tick for a RECENTLY-built minute
                # updates the tick-built candle instead of being
                # dropped (the proven 21:15 NZDCHF-OTC case: the
                # stored close missed the final uptick by 1 tick
                # and the candle read RED while the market was
                # GREEN). Only minutes built within the last 10
                # min are updated; older ticks are still skipped
                # and the batch remains the backstop. The update
                # itself only touches rows whose source is
                # 'tick' — a batch row is never overwritten.
                # Best-effort: a failure never breaks the loop.
                if minute >= cur_min - _LATE_TICK_WINDOW_SECONDS:
                    try:
                        db.update_tick_candle(asset, minute, price)
                    except Exception as exc:
                        logger.warning(
                            "live stream: late-tick update failed "
                            "for %s: %s", asset, exc)
                continue
            process_tick([asset, ts, price, 0], period, asset_buckets)
        for minute in sorted(asset_buckets):
            if minute >= cur_min:
                break
            candle = asset_buckets.pop(minute)
            row = {"ts": datetime.fromtimestamp(minute, tz=timezone.utc),
                   "open": candle["open"], "high": candle["high"],
                   "low": candle["low"], "close": candle["close"]}
            try:
                # Fix 80: tick-built rows are stamped src='tick'
                # so a late tick may update them — and only them.
                n = db.insert_candles(asset, [row], source="tick")
            except Exception as exc:
                logger.warning("live stream: tick insert failed for %s: %s",
                               asset, exc)
                continue
            if n:
                inserted += 1
            built_until[asset] = minute
    n_assets = sum(1 for a in (ticks or {}) if ticks[a])
    return inserted, n_assets, newest_ts


def _publish_live_ticks(db, ticks, tick_buckets, now_s, period,
                        last_payload=None):
    """Publish the forming (live) candle per asset for the viewer.

    `tick_buckets` is the loop's own bucket dict — _store_tick_candles
    has just popped the closed minutes out of it, so the only minute
    left per asset is the one still forming. Only assets that ticked
    in THIS poll are included (a missing entry means STALE to the
    viewer); when nothing ticked at all an empty dict is written so
    stale entries are cleared instead of lingering. The write goes
    through _safe_set_state and the whole helper never raises — a
    failed publish must never break the poll loop.

    Fix 83: returns the payload string written (or `last_payload`
    when the payload is unchanged, so the caller can skip the
    write). The poll loop calls this at most once every
    _LIVE_PUBLISH_MIN_SECONDS — the old code did a json.dumps +
    DB set_state on EVERY 1 s poll (3,600 writes/h) although the
    viewer only refreshes every 10 s. On any error it returns
    `last_payload` unchanged.
    """
    try:
        cur_min = now_s - (now_s % period)
        minute_str = datetime.fromtimestamp(
            cur_min, tz=timezone.utc).strftime("%Y-%m-%d %H:%M")
        out = {}
        for asset, tick_list in (ticks or {}).items():
            if not tick_list:
                continue
            candle = (tick_buckets or {}).get(asset, {}).get(cur_min)
            if candle is None:
                continue
            newest = None
            for t in tick_list:
                try:
                    ts = float(t["time"])
                except (KeyError, TypeError, ValueError):
                    continue
                if ts > 1e11:  # milliseconds — normalize to seconds
                    ts /= 1000.0
                if newest is None or ts > newest:
                    newest = ts
            if newest is None:
                continue
            try:
                out[asset] = {
                    "minute": minute_str,
                    "open": float(candle["open"]),
                    "high": float(candle["high"]),
                    "low": float(candle["low"]),
                    "close": float(candle["close"]),
                    "ts": int(newest),
                }
            except (KeyError, TypeError, ValueError):
                continue
        payload = json.dumps(out)
        if payload == last_payload:
            return last_payload
        _safe_set_state(db, _LIVE_TICKS_STATE_KEY, payload)
        return payload
    except Exception as exc:  # noqa: BLE001 - publish must not kill the loop
        logger.warning("live stream: could not publish live ticks: %s", exc)
        return last_payload


async def _poll_loop(db, session, sleep, assets=(), never_cool=None):
    """Watch for newly closed candles and store them.

    Returns only when the connection is lost, goes stale, one asset
    goes silent while others tick, or a subscribed asset never ticks
    at all in this run — the caller reconnects. Raises nothing
    except the injected sleep's stop signal (tests) and
    QuotexRateLimited.

    Fix 85: it also returns at once when the server rejected this
    session's SSID (auth_status FAILED) — before the stale window
    fires — so the caller reconnects and the checker can wipe the
    dead SSID and do one full login.

    Diagnostic (the owner, 2026-11-26): the stream can sit
    "connected" while delivering nothing — Bot Status then shows
    last candle "—" and the checker shows "?" for recent minutes.
    So the loop reports, at most once a minute, which of the two
    silent states it is in: no candle-generated events at all, or
    events arriving but no candle stored (with a sample of the
    dropped event's keys, so the log shows whether 'open' is
    missing or the shape is wrong). Since 2026-11-26 the event
    channel never delivers at all — so closed minutes are ALSO
    built from live price ticks (_store_tick_candles), and the
    diagnostic says which channel is alive. The tail-fill and the
    batch collector keep the DB fed meanwhile, so silence is a
    warning, never a crash.
    """
    period = config.LIVE_STREAM_PERIOD
    poll = config.LIVE_STREAM_POLL_SECONDS
    stale_after = config.LIVE_STREAM_STALE_MINUTES * 60
    # Fix 88: n_assets is recomputed every poll (see the loop) —
    # the shared asset set grows when the collector subscribes a
    # new asset mid-run.
    never_cool = never_cool if never_cool is not None else {}
    # Fix 84: never-ticked suspects — {asset: monotonic time first
    # suspected}. An asset is only a reconnect reason once it stays
    # silent past the confirmation window (see below).
    never_suspects = {}
    diag_polls = max(1, int(60 // poll))  # ~60s between diagnostic lines
    last_ts = {}     # asset -> datetime (UTC) of last stored stream candle
    last_close = {}  # asset -> close of that candle
    # Seed for the FIRST event only: the DB's last candle (ts, close),
    # used solely to fill a missing 'open' when the event continues
    # it exactly. Never the dedup watermark — the tail-fill already
    # stored newer candles, so seeding last_ts itself would wrongly
    # suppress the stream's own older events.
    seed_ts = {}
    seed_close = {}
    seeded = set()
    last_any = time.monotonic()
    quiet_polls = 0    # consecutive polls with no events at all
    drop_polls = 0     # consecutive polls with events but 0 stored
    drop_sample = None  # (asset, keys, open_present) of a dropped event
    # Tick-built candles (2026-11-26): 'candle-generated' never
    # arrives, so closed minutes are built from live price ticks
    # instead — see _store_tick_candles. Buckets hold the minutes
    # still being built; built_until remembers the last stored
    # minute per asset so late ticks never rebuild it.
    tick_buckets = {}
    built_until = {}
    last_tick = {}  # asset -> newest tick unix-seconds seen in THIS run
    loop_started = time.monotonic()
    # Assets that were trading recently (last DB candle within 24h)
    # but have not ticked at all in THIS run — see the never-ticked
    # check at the end of the poll. Closed assets are never in the
    # open-assets list, so a subscribed asset in this set is one
    # whose subscription is broken, not one whose market is shut.
    expected = {}
    # Tick-filter reference prices (the owner, 2026-11-28): the last
    # accepted price per asset, seeded from the DB's last candle
    # close so the first tick of a run is judged against real data.
    last_price = {}
    suspects = {}

    def _seed_asset(asset):
        """Seed expected/last_price for one asset from the DB's last
        candle. Called for every asset at startup, and again for
        any asset the collector's refresh subscribes mid-run
        (Fix 88) — so a new asset is covered by the never-ticked
        check and the tick filter from its first poll. One DB read
        per asset, once."""
        try:
            prev = db.last_candle(asset)
        except Exception:
            prev = None
        if not prev or prev.get("ts") is None:
            return
        try:
            age = time.time() - prev["ts"].timestamp()
        except Exception:
            return
        if age < _NEVER_TICKED_RECENT_SECONDS:
            expected[asset] = prev["ts"]
        if prev.get("close"):
            try:
                last_price[asset] = float(prev["close"])
            except (TypeError, ValueError):
                pass

    if assets:
        for asset in assets:
            _seed_asset(asset)
    # Fix 88: assets the collector subscribes mid-run (the shared
    # set below) join the poll loop's view — `seen` tracks which
    # assets are already seeded, and each poll seeds the new ones.
    seen = set(assets)
    filter_log_at = 0.0  # monotonic time of the last filter-drop log
    # Disconnect detector (the owner, 2026-11-28): per-asset
    # candle-flow transitions. `stopped` is {asset: "HH:MM"} for
    # assets whose candles went quiet in this run (or a previous
    # one — loaded from the DB so a resume after a reconnect is
    # still recognised); `resumed` is [(asset, "HH:MM")] most recent
    # first. Both are persisted on every change so Bot Status can
    # show them even after the loop returns.
    stopped, resumed = _load_flow_state(db)
    # Payout refresh (the owner, 2026-11-28): the Live Payouts board
    # used to update only when the 30-min collector ran. The stream
    # reuses its own already-connected session (no extra Quotex
    # login) to refresh the payout snapshot every 2 minutes.
    last_payout_at = 0.0  # 0 -> refresh on the first poll
    # Fix 92: SSID refresh — 0 -> attempt on the first poll (the
    # live self-test: the log shows at once whether Quotex issues
    # a new token on re-call), then every 30 minutes.
    last_ssid_refresh_at = 0.0
    # Fix 83: live-ticks publish throttle (see _publish_live_ticks):
    # publish at most once every _LIVE_PUBLISH_MIN_SECONDS and
    # only when the payload changed.
    last_live_publish_at = 0.0
    last_live_payload = None
    while True:
        await sleep(poll)
        if not await session.is_connected():
            logger.warning("live stream: connection lost")
            return
        # Fix 88: newly subscribed assets (the collector's refresh
        # adds them to the shared set) join the poll loop's view —
        # seed their never-ticked/tick-filter state and count them
        # in the diagnostics from this poll on.
        n_assets = len(assets)
        new_assets = [a for a in assets if a not in seen]
        if new_assets:
            seen.update(new_assets)
            for asset in new_assets:
                _seed_asset(asset)
            logger.info("live stream: %d new asset(s) joined the poll "
                        "loop (%s)", len(new_assets),
                        ", ".join(sorted(new_assets)))
        # Fix 85: if the server rejected this session's SSID
        # (authorization/reject → auth_status FAILED), reconnect at
        # once — do not wait for the 3-min stale window to fire.
        # is_connected() alone cannot see this: it only checks the
        # socket status, not the auth status. The reconnect goes
        # through SharedQuotexSession.connect(), which persists the
        # wipe of the dead SSID before doing one full login.
        auth_failed = getattr(session, "auth_failed", None)
        if callable(auth_failed):
            try:
                if auth_failed():
                    logger.warning("live stream: session authorization "
                                   "rejected (SSID expired?) — reconnecting")
                    return
            except Exception:
                pass
        try:
            generated = session.generated_candles() or {}
        except Exception:
            generated = {}
        inserted = 0
        events_seen = 0
        dropped_this_poll = False
        for asset, by_period in generated.items():
            ev = (by_period or {}).get(period)
            if not isinstance(ev, dict) or not ev:
                continue
            events_seen += 1
            if asset not in last_ts and asset not in seeded:
                seeded.add(asset)
                try:
                    prev = db.last_candle(asset)
                except Exception:
                    prev = None
                if prev:
                    seed_ts[asset] = prev["ts"]
                    seed_close[asset] = prev["close"]
            row = _row_from_event(
                asset, ev,
                last_ts.get(asset, seed_ts.get(asset)),
                last_close.get(asset, seed_close.get(asset)))
            if row is None:
                dropped_this_poll = True
                drop_sample = (asset, sorted(ev.keys()), "open" in ev)
                continue
            if asset in last_ts and row["ts"] <= last_ts[asset]:
                continue
            try:
                # Server truth: a closed-candle event corrects a
                # tick-built row for the same minute at once.
                n = db.insert_candles(asset, [row], on_conflict="update")
            except Exception as exc:
                logger.warning("live stream: insert failed for %s: %s",
                               asset, exc)
                continue
            if n:
                inserted += 1
            last_ts[asset] = row["ts"]
            last_close[asset] = row["close"]
        # Tick path: build closed minutes from live price ticks.
        # Runs every poll; inert when no ticks arrive.
        tick_inserted = 0
        tick_assets = 0
        tick_age = None
        now_s = int(time.time())
        try:
            # Fix 82: drain the tick buffer instead of copying it
            # every poll. Fall back to the copy for sessions that do
            # not implement drain (older test fakes).
            drain = getattr(session, "drain_generated_ticks", None)
            if drain is not None:
                ticks = drain() or {}
            else:
                ticks = session.generated_ticks() or {}
        except Exception:
            ticks = {}
        # Tick filter (the owner, 2026-11-28): drop abnormal-price
        # ticks here, in the one place they enter the stream, before
        # the liveness check and the candle builder see them.
        try:
            ticks, n_dropped = _filter_ticks(ticks, last_price, suspects)
        except Exception as exc:
            logger.warning("live stream: tick filter failed: %s", exc)
            n_dropped = 0
        if n_dropped:
            now_mono = time.monotonic()
            if now_mono - filter_log_at >= 60:
                filter_log_at = now_mono
                logger.info("live stream: tick filter dropped %d bad "
                            "tick(s)", n_dropped)
        # Per-asset liveness (the owner, 2026-11-27): remember the
        # newest tick seen for each asset in THIS run — the
        # per-asset silence check at the end of the poll uses it.
        for asset, tick_list in (ticks or {}).items():
            for t in tick_list or []:
                try:
                    ts = float(t["time"])
                except (KeyError, TypeError, ValueError):
                    continue
                if ts > 1e11:  # milliseconds — normalize to seconds
                    ts /= 1000.0
                if asset not in last_tick or ts > last_tick[asset]:
                    last_tick[asset] = ts
        # Disconnect detector: an asset that was stopped and now
        # ticks again has RESUMED — move it from the stopped set to
        # the resumed list (with the Dhaka time) and persist it.
        if stopped:
            now_hhmm = _dhaka_hhmm()
            just_resumed = [a for a in stopped
                            if a in last_tick
                            and now_s - last_tick[a] <= stale_after]
            if just_resumed:
                for a in just_resumed:
                    del stopped[a]
                    resumed.insert(0, (a, now_hhmm))
                resumed = resumed[:_FLOW_RESUMED_KEEP]
                _save_flow_state(db, stopped, resumed)
                logger.info("live stream: %d asset(s) resumed (%s)",
                            len(just_resumed),
                            ", ".join(sorted(just_resumed)))
        try:
            tick_inserted, tick_assets, newest_ts = _store_tick_candles(
                db, ticks, period, tick_buckets, built_until, now_s)
        except Exception as exc:
            logger.warning("live stream: tick build failed: %s", exc)
            tick_inserted, tick_assets, newest_ts = 0, 0, None
        if newest_ts is not None:
            tick_age = max(0, now_s - int(newest_ts))
        # Live ticks for the candle viewer (2026-11-28): publish the
        # forming candle per asset, once per poll, AFTER the ticks
        # were filtered and the closed minutes stored — so the
        # published high/low are the true intra-minute extremes and
        # a bad tick never reaches the viewer. Never raises.
        # Fix 83: publish the forming candles at most once every
        # _LIVE_PUBLISH_MIN_SECONDS (the viewer refreshes every
        # 10 s) and only when the payload changed — the old code
        # did a json.dumps + DB set_state on EVERY 1 s poll.
        if time.monotonic() - last_live_publish_at >= _LIVE_PUBLISH_MIN_SECONDS:
            last_live_publish_at = time.monotonic()
            last_live_payload = _publish_live_ticks(
                db, ticks, tick_buckets, now_s, period, last_live_payload)
        if inserted or tick_inserted:
            last_any = time.monotonic()
            quiet_polls = 0
            drop_polls = 0
            _safe_set_state(db, "live_stream_last_seen", utc_iso(dhaka_now()))
            # Heartbeat (the owner, 2026-11-28): the status is only
            # written at connect and in the reconnect finally, so one
            # failed "connected" write left Bot Status stuck on
            # "reconnecting" for a whole run even while ticks flowed.
            # Re-assert it whenever candles are stored, so the status
            # follows reality within a minute.
            _safe_set_state(db, "live_stream_status", "connected")
            if inserted:
                logger.info("live stream: %d new candles", inserted)
            if tick_inserted:
                logger.info("live stream: %d tick-built candles",
                            tick_inserted)
        elif dropped_this_poll:
            # Events arrived but at least one was dropped by the row
            # builder (missing fields / missing 'open' with no
            # continuous previous candle). A healthy stream re-reads
            # the same already-stored event most polls — that is a
            # dedup skip, not a drop, and resets this counter.
            drop_polls += 1
            quiet_polls = 0
            if drop_polls >= diag_polls and drop_sample is not None:
                logger.warning(
                    "live stream: events arrived but 0 candles stored in "
                    "the last 60s (sample %s keys=%s open=%s — the event "
                    "shape is being dropped)", drop_sample[0],
                    drop_sample[1], drop_sample[2])
                drop_polls = 0
        elif events_seen:
            drop_polls = 0
            quiet_polls = 0
        else:
            quiet_polls += 1
            drop_polls = 0
            if quiet_polls >= diag_polls:
                if tick_assets:
                    # The event channel is dead but ticks flow and
                    # candles are being built from them — info, not a
                    # warning. (When tick_inserted > 0 this branch is
                    # never reached; this covers ticks arriving but no
                    # minute closing yet.)
                    logger.info(
                        "live stream: no candle-generated events in the "
                        "last 60s (%d assets subscribed) — building "
                        "candles from ticks (%d assets, newest tick %ds ago)",
                        n_assets, tick_assets,
                        tick_age if tick_age is not None else -1)
                else:
                    logger.warning(
                        "live stream: no candle-generated events in the last "
                        "60s (%d assets subscribed — server silent or "
                        "subscription not delivering)", n_assets)
                quiet_polls = 0
        # Payout refresh (the owner, 2026-11-28): every 2 minutes the
        # stream reuses its own live session to refresh the payout
        # snapshot — no extra Quotex login, and the Payouts board
        # stops going stale between collector runs. _capture_payouts
        # never raises (a failed capture is just a warning).
        if time.monotonic() - last_payout_at >= _PAYOUT_REFRESH_SECONDS:
            last_payout_at = time.monotonic()
            await _capture_payouts(db, session)
        # Fix 92: SSID refresh — every 30 minutes, ask the live
        # authenticated session for a fresh token (one digest GET,
        # no login) and save it when Quotex issues a new one, so a
        # later Worker restart reuses the fresh token instead of
        # needing a manual inject. Best-effort: a failed refresh is
        # just a log line (refresh_ssid never raises), and a
        # session without refresh_ssid (test fakes) is skipped.
        if time.monotonic() - last_ssid_refresh_at >= _SSID_REFRESH_SECONDS:
            last_ssid_refresh_at = time.monotonic()
            refresh = getattr(session, "refresh_ssid", None)
            if callable(refresh):
                try:
                    await refresh()
                except Exception as exc:  # noqa: BLE001 - refresh must not kill the loop
                    logger.warning("live stream: Fix 92 SSID refresh "
                                   "failed: %s", exc)
        if time.monotonic() - last_any > stale_after:
            logger.warning("live stream: stale — no new candle for %d "
                           "minutes, reconnecting",
                           config.LIVE_STREAM_STALE_MINUTES)
            return
        # Per-asset silence (the owner, 2026-11-27): EURUSD-OTC and
        # USDJPY-OTC stopped at 10:44 and BTCUSD-OTC at 12:13 while
        # USDPKR-OTC kept ticking — the GLOBAL check above never
        # fired, because last_any resets on ANY asset's candle, so
        # the loop sat "connected" for hours with most assets dead.
        # An asset that ticked during THIS run and then goes quiet
        # for the whole stale window while others still tick has a
        # broken subscription — reconnect (the tail-fill on
        # reconnect closes its gap). Assets that never ticked in
        # this run (closed market) never trigger this.
        # Fix 54: on Sat/Sun (Dhaka) real-market assets are closed —
        # they never tick, so they must not count as "silent" or
        # "never ticked" and must not trigger a reconnect. OTC
        # assets trade 7 days a week.
        weekend = is_weekend_dhaka(dhaka_now().date())
        fresh = [a for a, ts in last_tick.items()
                 if now_s - ts <= stale_after]
        silent = [a for a, ts in last_tick.items()
                  if now_s - ts > stale_after
                  and not (weekend and not is_otc_asset(a))]
        if silent and fresh:
            shown = ", ".join(sorted(silent)[:10])
            extra = (f" +{len(silent) - 10} more"
                     if len(silent) > 10 else "")
            logger.warning(
                "live stream: %d asset(s) silent for %d minutes while "
                "others still tick (%s%s) — reconnecting",
                len(silent), config.LIVE_STREAM_STALE_MINUTES, shown, extra)
            # Disconnect detector: record the stopped assets (with
            # the Dhaka time) before reconnecting, so Bot Status
            # shows them even after this loop returns.
            now_hhmm = _dhaka_hhmm()
            for a in silent:
                stopped.setdefault(a, now_hhmm)
            _save_flow_state(db, stopped, resumed)
            return
        # Never ticked at all in this run (the owner, 2026-11-27):
        # 20 major forex OTC pairs sat at 10:44 while exotics kept
        # ticking — they never ticked in the new run, so neither the
        # global check nor the per-asset silence check above could
        # fire for them. A subscribed asset that was trading
        # recently but stays completely silent for the whole stale
        # window — the run must be older than the window first, so
        # subscriptions have time to deliver first ticks — while
        # others tick has a broken subscription. Reconnect so the
        # tail-fill can heal it. A per-asset cooldown (2h) bounds
        # reconnect flapping when the subscription stays broken.
        if expected and fresh and time.monotonic() - loop_started > stale_after:
            now_mono = time.monotonic()
            # Fix 84: a suspect that has ticked since is no suspect.
            for a in list(never_suspects):
                if a in last_tick:
                    del never_suspects[a]
            never = [a for a in expected
                     if a not in last_tick
                     and not (weekend and not is_otc_asset(a))
                     and now_mono - never_cool.get(a, 0)
                     > _NEVER_TICKED_COOLDOWN_SECONDS]
            if never:
                # Fix 84: confirm before reconnecting — a fresh run's
                # subscriptions can take minutes to deliver a first
                # tick, so a never-ticked asset is only a suspect
                # until it stays silent past the confirmation window.
                # (The 11:05 drop on 2026-12-04 reconnected a
                # 3.5-minute-old run for 21 assets that had simply
                # not ticked yet.)
                confirmed = [a for a in never
                             if now_mono - never_suspects.get(a, now_mono)
                             >= _NEVER_TICKED_CONFIRM_SECONDS]
                if not confirmed:
                    for a in never:
                        never_suspects.setdefault(a, now_mono)
                    shown = ", ".join(sorted(never)[:10])
                    extra = (f" +{len(never) - 10} more"
                             if len(never) > 10 else "")
                    logger.warning(
                        "live stream: %d subscribed asset(s) never ticked "
                        "in this run while others tick (%s%s) — watching "
                        "for %ds before reconnecting",
                        len(never), shown, extra,
                        _NEVER_TICKED_CONFIRM_SECONDS)
                else:
                    for a in confirmed:
                        never_cool[a] = now_mono
                        never_suspects.pop(a, None)
                    shown = ", ".join(sorted(confirmed)[:10])
                    extra = (f" +{len(confirmed) - 10} more"
                             if len(confirmed) > 10 else "")
                    logger.warning(
                        "live stream: %d subscribed asset(s) never ticked "
                        "in this run while others tick (%s%s) — reconnecting",
                        len(confirmed), shown, extra)
                    # Disconnect detector: record the stopped assets.
                    now_hhmm = _dhaka_hhmm()
                    for a in confirmed:
                        stopped.setdefault(a, now_hhmm)
                    _save_flow_state(db, stopped, resumed)
                    return


async def _destroy_websocket(session):
    """Fix 90: kill the WS client (its background retry loop)
    without logging out. Prefers session.destroy_websocket()
    (SharedQuotexSession); falls back to session.close() for
    sessions without it. Best-effort, never raises — a failed
    destroy must not skip the 429 rest that follows it."""
    try:
        destroy = getattr(session, "destroy_websocket", None)
        if callable(destroy):
            await destroy()
            return
        close = getattr(session, "close", None)
        if callable(close):
            await close()
    except Exception as exc:  # noqa: BLE001 - destroy must not kill the loop
        logger.warning("live stream: WS destroy failed (continuing "
                       "to rest): %s", exc)


async def live_stream_loop(db=None, session_factory=None, sleep=None):
    """Keep the live candle stream running forever. Never raises out
    of the loop — disconnects back off and reconnect, a 429 rests
    10 minutes, and every other error is logged and retried. The
    2-hourly batch collector keeps filling any gap meanwhile.

    Fix 88: the default session_factory is get_shared_session —
    the ONE process-wide session the collector loop also uses.
    connect() prefers the live session (no new login while it is
    alive) and the shared session is never closed here, so a
    reconnect reuses the same login.

    Fix 90: a 429 destroys the WS client first (killing the
    vendored client's background retry loop), then hard-rests
    10 -> 20 -> 30 minutes with ZERO connection attempts, then
    exactly one retry. Non-429 disconnects back off on the
    10 -> 30 -> 60 -> 120 -> 300s ladder.
    """
    db = db or candles_db.get_candle_db()
    session_factory = session_factory or get_shared_session
    sleep = sleep or asyncio.sleep
    backoff_idx = 0
    # Consecutive 429s — the rest escalates with this streak
    # (Fix 90); a long clean run (or any non-429 outcome) resets it.
    rate_streak = 0
    # Consecutive login-blocked (403) failures — the 403 cooldown
    # doubles with this streak (Fix 84); a long clean run resets it.
    blocked_streak = 0
    # Per-asset cooldown for the never-ticked reconnect trigger —
    # shared across reconnects so one broken subscription cannot
    # flap the stream every few minutes (the stale window is 3 min
    # since 2026-11-27).
    never_cool = {}
    logger.info("live stream: starting (all open assets, %d-second candles)",
                config.LIVE_STREAM_PERIOD)
    while True:
        session = None
        tail_task = None
        try:
            session = session_factory()
            await session.connect()
            assets = await _stream_assets(db, session)
            if not assets:
                raise RuntimeError("no assets to stream")
            assets = _pick_stream_assets(assets, config.LIVE_STREAM_TEST_ASSET)
            logger.info("live stream: subscribed to %d assets", len(assets))
            await session.start_asset_streams(assets, config.LIVE_STREAM_PERIOD)
            # Fix 88: record the subscriptions in the shared set —
            # the collector's refresh adds new assets to it, and
            # the poll loop reads the same set, so a new asset
            # joins the poll loop mid-run without a reconnect.
            register_stream_assets(assets)
            # The poll loop reads the LIVE set (not a snapshot), so
            # the collector's mid-run subscribes are visible to it.
            assets = stream_subscriptions()
            # PERMANENT delay fix (the owner, 2026-11-27): the tail-fill
            # used to run BEFORE the poll loop, so a slow tail-fill
            # (timed-out history fetches) froze the stream for ~10 min
            # — no live tick was stored and the staleness trigger could
            # not fire either, which is exactly the 20:41 freeze on
            # 2026-11-27. Now the poll loop starts at once and the
            # tail-fill runs in the background: live ticks flow from
            # the first second, the gaps fill behind them. The
            # tail-fill shares this session's history-fetch channel
            # while the poll loop only reads local tick buffers, so
            # they do not interfere; and the tail-fill never raises.
            tail_task = asyncio.create_task(_tail_fill(db, session, assets))
            _safe_set_state(db, "live_stream_status", "connected")
            run_started = time.monotonic()
            await _poll_loop(db, session, sleep, assets, never_cool)
            # A long clean run resets the backoff ladder (and the
            # 403 streak and the 429 streak); a flapping connection
            # keeps climbing it (up to 5 minutes).
            if time.monotonic() - run_started > 300:
                backoff_idx = 0
                blocked_streak = 0
                rate_streak = 0
            logger.warning("live stream: disconnected, reconnecting")
        except quotex_client.QuotexRateLimited:
            # Fix 90: a 429 MUST actually stop all retries. The
            # old code only slept here while the vendored client's
            # own background loop kept retrying upgrades (the
            # 2026-12-05 storm: ~28 reconnects ~2s apart, then
            # 429s). Destroy the WS client first (kills its
            # background retry loop — no logout, SSID kept), then
            # hard-rest with ZERO connection attempts: 10 min, then
            # 20, then 30 (cap) on consecutive 429s. The loop's
            # next iteration is exactly ONE retry. The full rest is
            # recorded in the shared throttle so the collector,
            # Catch-Up and Fill Gaps defer too (Fix 87).
            rate_streak += 1
            rest = _RATE_LIMITED_REST_SECONDS[min(rate_streak - 1, 2)]
            logger.warning("live stream: 429 — destroying WS client, "
                           "resting %d minutes (streak %d)",
                           rest // 60, rate_streak)
            await _destroy_websocket(session)
            note_login_throttle(rest)
            await sleep(rest)
            backoff_idx = 0
            blocked_streak = 0
            continue
        except quotex_client.QuotexLoginThrottled:
            # Fix 85: the saved SSID is dead and Quotex is refusing
            # logins right now — do not spin on the short backoff
            # (connect() would only defer again). Sleep out the
            # remaining throttle (at most 10 minutes), then retry;
            # the next connect() finds no saved SSID and does one
            # full login once the throttle clears. The 429 streak
            # is NOT reset here — a defer is still the same 429
            # episode, not a fresh outcome.
            wait = int(login_throttle_seconds_left())
            wait = max(60, min(wait, 600)) if wait > 0 else 600
            logger.warning("live stream: login throttled — resting "
                           "%d seconds", wait)
            await sleep(wait)
            backoff_idx = 0
            blocked_streak = 0
            continue
        except Exception as exc:
            if is_rate_limited(exc):
                # A WS-upgrade 429 arrives as a plain RuntimeError
                # ("Refused WebSocket upgrade: 429"), not as
                # QuotexRateLimited — destroy + rest exactly like a
                # 429 (Fix 90), instead of retrying on the short
                # backoff.
                rate_streak += 1
                rest = _RATE_LIMITED_REST_SECONDS[min(rate_streak - 1, 2)]
                logger.warning("live stream: 429 (%s) — destroying "
                               "WS client, resting %d minutes "
                               "(streak %d)", exc, rest // 60, rate_streak)
                await _destroy_websocket(session)
                note_login_throttle(rest)
                await sleep(rest)
                backoff_idx = 0
                blocked_streak = 0
                continue
            if is_login_blocked(exc):
                # Fix 84: a 403 is Quotex refusing logins — retrying
                # every ~1 minute only extends the block (the
                # 2026-12-04 throttle). Cool down 10 minutes on the
                # first 403, doubling to 30 minutes on consecutive
                # ones; the 30-min collector + tail-fill keep the DB
                # fed meanwhile. Also recorded in the shared throttle
                # state so Catch-Up and Fill Gaps defer.
                blocked_streak += 1
                rate_streak = 0
                cooldown = min(
                    _LOGIN_BLOCKED_FIRST_COOLDOWN_SECONDS
                    * (2 ** (blocked_streak - 1)),
                    _LOGIN_BLOCKED_MAX_COOLDOWN_SECONDS)
                note_login_throttle(cooldown)
                logger.warning(
                    "live stream: login blocked (403) — cooling down "
                    "%d minutes (streak %d) so the throttle can clear",
                    cooldown // 60, blocked_streak)
                await sleep(cooldown)
                backoff_idx = 0
                continue
            logger.warning("live stream: %s", exc)
            blocked_streak = 0
            rate_streak = 0
        finally:
            _safe_set_state(db, "live_stream_status", "reconnecting")
            # Stop the background tail-fill before closing the session
            # it fetches through — otherwise it would keep fetching
            # against a closed session and log failures.
            if tail_task is not None and not tail_task.done():
                tail_task.cancel()
                try:
                    await asyncio.wait_for(tail_task, timeout=5)
                except (asyncio.CancelledError, asyncio.TimeoutError):
                    pass
                except Exception:
                    pass
            if session is not None:
                try:
                    await session.close()
                except Exception:
                    pass
        # Fix 90: non-429 reconnects climb the backoff ladder
        # (10 -> 30 -> 60 -> 120 -> 300s cap) instead of doubling.
        await sleep(_RECONNECT_BACKOFF_LADDER[backoff_idx])
        backoff_idx = min(backoff_idx + 1,
                          len(_RECONNECT_BACKOFF_LADDER) - 1)
