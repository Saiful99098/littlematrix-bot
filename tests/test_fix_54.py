"""Fix 54 — skip real-market assets on Sat/Sun (Dhaka) in the
backfill/collector and the live-stream silence check (the owner,
2026-12-01).

Run: python tests/test_fix_54.py

Why: when the backfill collects 30 days of data it also tries
Saturday and Sunday for REAL MARKET assets (no _otc suffix, e.g.
AUDJPY) — but the market is closed on Sat/Sun, no trading
happens, no data comes back, it just wastes time (and the batch
fetches time out). OTC assets trade 7 days a week, so they are
unaffected.

Fix: a Dhaka-date weekend check (Saturday=5, Sunday=6) applied
where the collector decides what to fetch — the backfill
completeness/span helpers skip Sat/Sun dates for real-market
assets, the incremental collector skips real-market assets
entirely on Sat/Sun, and the live stream's per-asset silence /
never-ticked checks ignore real-market assets on Sat/Sun (they
are closed, not broken). Weekday behaviour is unchanged.

Tests:
a) is_weekend_dhaka: Sat/Sun True, weekdays False, for date /
   datetime / string inputs, including the UTC-vs-Dhaka boundary
   (Sat 22:00 UTC = Sun Dhaka -> weekend; Sun 22:00 UTC = Mon
   Dhaka -> weekday). is_otc_asset: _otc / -OTC suffixes.
b) backfill: a real-market asset missing only Sat/Sun dates
   counts as complete and gets only the tail span; the same
   loading for an OTC asset counts as incomplete and gets the
   full span.
c) a real-market asset whose ONLY missing dates are Sat/Sun
   counts as complete — also when today itself is Sat/Sun.
d) live stream: on a Saturday a subscribed real-market asset
   that never ticks does NOT trigger a reconnect; on a Friday
   it DOES (control).
e) weekday behaviour unchanged: a real-market asset missing a
   weekday date is incomplete and gets the full span; the
   incremental collector fetches all assets on a weekday and
   only OTC assets on a Saturday.
"""
from __future__ import annotations

import asyncio
import logging
import sys
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
sys.path.insert(0, str(Path(__file__).resolve().parent))

from tests.test_collector_db import (  # noqa: E402
    FakeSession as _CollectorFakeSession, _tmp_db as _tmp_collector_db)
from tests.test_fix_52 import _load_asset_days  # noqa: E402
from tests.test_live_stream import (  # noqa: E402
    _CaptureHandler, _ClockSleep, _FakeClock, _StopLoop,
    _tmp_db as _tmp_stream_db, FakeSession as _LSFakeSession)

from bot import collector, live_stream  # noqa: E402
from bot.candles_db import DHAKA  # noqa: E402
from bot.collector import (  # noqa: E402
    _asset_backfill_complete, _backfill_seconds_back,
    _tail_seconds_back, backfill_dates, day_window_utc,
    fetch_seconds_back, is_otc_asset, is_weekend_dhaka)


def test_fix54_weekend_helper():
    """a) is_weekend_dhaka: Sat/Sun True, weekdays False — for a
    date, a datetime and a string, with the UTC-vs-Dhaka boundary
    (a UTC Saturday 22:00 is already Sunday in Dhaka)."""
    assert is_weekend_dhaka("2026-11-28") is True   # Saturday
    assert is_weekend_dhaka("2026-11-29") is True   # Sunday
    assert is_weekend_dhaka("2026-11-27") is False  # Friday
    assert is_weekend_dhaka("2026-11-30") is False  # Monday
    assert is_weekend_dhaka(date(2026, 11, 28)) is True
    assert is_weekend_dhaka(date(2026, 11, 30)) is False
    # Aware datetimes convert to Dhaka first.
    assert is_weekend_dhaka(
        datetime(2026, 11, 28, 22, 0, tzinfo=timezone.utc)) is True
    # Sat 22:00 UTC = Sun 04:00 Dhaka -> weekend.
    assert is_weekend_dhaka(
        datetime(2026, 11, 29, 22, 0, tzinfo=timezone.utc)) is False
    # Sun 22:00 UTC = Mon 04:00 Dhaka -> weekday.
    assert is_weekend_dhaka(
        datetime(2026, 11, 28, 12, 0, tzinfo=DHAKA)) is True
    assert is_weekend_dhaka(
        datetime(2026, 11, 30, 12, 0, tzinfo=DHAKA)) is False
    # Naive datetimes are Dhaka wall time.
    assert is_weekend_dhaka(datetime(2026, 11, 29, 9, 0)) is True
    assert is_weekend_dhaka(datetime(2026, 11, 30, 9, 0)) is False
    # Unparseable input is not a weekend (never skip on a guess).
    assert is_weekend_dhaka("not-a-date") is False
    assert is_weekend_dhaka(None) is False
    # OTC detection (both spellings normalize to _otc).
    assert is_otc_asset("AUDJPY_otc") is True
    assert is_otc_asset("AUDJPY-OTC") is True
    assert is_otc_asset("EURUSD_otc") is True
    assert is_otc_asset("AUDJPY") is False
    assert is_otc_asset("EURUSD") is False
    print("PASS a) is_weekend_dhaka + is_otc_asset (incl. UTC boundary)")


def _seven_day_setup(now):
    """DB + dates for a 7-day backfill window ending at `now`.
    Returns (db, dates, oldest_start, full_seconds)."""
    db = _tmp_collector_db()
    dates = backfill_dates(7, now)
    oldest_start, _ = day_window_utc(dates[-1])
    full = fetch_seconds_back(oldest_start, now)
    return db, dates, oldest_start, full


def test_fix54_backfill_skips_weekends_for_real_assets():
    """b) A real-market asset missing ONLY Sat/Sun dates counts as
    complete and gets only the tail span; the same loading for an
    OTC asset counts as incomplete and gets the full span."""
    now = datetime(2026, 11, 30, 12, 0, tzinfo=DHAKA)  # Monday
    db, dates, oldest_start, full = _seven_day_setup(now)
    # dates = Nov 29 (Sun), Nov 28 (Sat), Nov 27-23 (Fri-Mon).
    weekdays = ["2026-11-27", "2026-11-26", "2026-11-25",
                "2026-11-24", "2026-11-23"]
    # Real-market asset: all 5 weekdays + today to 12:00, no weekends.
    _load_asset_days(db, "AUDJPY", weekdays + ["2026-11-30"],
                     seed_base=100, up_to="12:00")
    # OTC asset: the exact same loading.
    _load_asset_days(db, "AUDJPY_otc", weekdays + ["2026-11-30"],
                     seed_base=200, up_to="12:00")
    # Real-market: only Sat/Sun missing -> complete, tail only.
    assert _asset_backfill_complete(db, "AUDJPY", dates, now) is True
    got_real = _backfill_seconds_back(db, "AUDJPY", dates, oldest_start, now)
    tail = _tail_seconds_back(db, "AUDJPY", oldest_start, now)
    assert got_real == tail, (got_real, tail)
    assert got_real < full, (got_real, full)
    # OTC: the same missing weekends DO count -> incomplete, full span.
    assert _asset_backfill_complete(db, "AUDJPY_otc", dates, now) is False
    got_otc = _backfill_seconds_back(db, "AUDJPY_otc", dates,
                                     oldest_start, now)
    assert got_otc == full, (got_otc, full)
    print("PASS b) backfill skips Sat/Sun for real assets, not for OTC")


def test_fix54_real_asset_only_weekends_missing_is_complete():
    """c) A real-market asset whose ONLY missing dates are Sat/Sun
    counts as complete — also when today itself is Sat/Sun (the
    today check is skipped for a closed market)."""
    # Saturday noon: window Nov 27 (Fri) .. Nov 21 (Sat).
    now = datetime(2026, 11, 28, 12, 0, tzinfo=DHAKA)  # Saturday
    db, dates, oldest_start, full = _seven_day_setup(now)
    weekdays = ["2026-11-27", "2026-11-26", "2026-11-25",
                "2026-11-24", "2026-11-23"]
    # Real-market asset: weekdays only — no Sat/Sun dates, no today
    # (Saturday, market closed, so nothing is expected today).
    _load_asset_days(db, "AUDJPY", weekdays, seed_base=100)
    assert _asset_backfill_complete(db, "AUDJPY", dates, now) is True
    # Same loading for OTC: weekends + today are missing -> incomplete.
    _load_asset_days(db, "AUDJPY_otc", weekdays, seed_base=200)
    assert _asset_backfill_complete(db, "AUDJPY_otc", dates, now) is False
    print("PASS c) real asset with only Sat/Sun missing is complete "
          "(incl. today-is-Saturday)")


def test_fix54_weekday_missing_still_full_span():
    """e1) Weekday behaviour unchanged: a real-market asset missing
    a WEEKDAY date is incomplete and gets the full span."""
    now = datetime(2026, 11, 30, 12, 0, tzinfo=DHAKA)  # Monday
    db, dates, oldest_start, full = _seven_day_setup(now)
    # EURUSD (real): 4 of 5 weekdays + today — Friday Nov 27 missing.
    _load_asset_days(db, "EURUSD",
                     ["2026-11-26", "2026-11-25", "2026-11-24",
                      "2026-11-23", "2026-11-30"],
                     seed_base=100, up_to="12:00")
    assert _asset_backfill_complete(db, "EURUSD", dates, now) is False
    got = _backfill_seconds_back(db, "EURUSD", dates, oldest_start, now)
    assert got == full, (got, full)
    print("PASS e1) weekday missing -> incomplete + full span (unchanged)")


class _MixedSession(_CollectorFakeSession):
    """FakeSession whose open list mixes one real-market asset with
    OTC assets; records which assets were actually fetched."""

    def __init__(self, now):
        super().__init__(now=now)
        self.fetched = []

    async def get_open_assets(self):
        return ["AUDJPY", "AUDJPY_otc", "EURUSD_otc"]

    async def fetch_asset_span(self, asset, seconds_back):
        self.fetched.append(asset)
        return await super().fetch_asset_span(asset, seconds_back)


def test_fix54_incremental_skips_real_assets_on_weekend():
    """e2) The incremental collector fetches only OTC assets on a
    Saturday, and all assets on a Monday (weekday unchanged)."""
    # Saturday: only the two OTC assets are fetched.
    db = _tmp_collector_db()
    sat = datetime(2026, 11, 28, 12, 0, tzinfo=DHAKA)
    sess_sat = _MixedSession(sat)
    done, total = asyncio.run(collector.run_incremental(
        db, sess_sat, now=sat))
    assert sess_sat.fetched == ["AUDJPY_otc", "EURUSD_otc"], sess_sat.fetched
    assert done == 2, done
    # Monday: every asset is fetched, real-market included.
    db2 = _tmp_collector_db()
    mon = datetime(2026, 11, 30, 12, 0, tzinfo=DHAKA)
    sess_mon = _MixedSession(mon)
    done2, _ = asyncio.run(collector.run_incremental(
        db2, sess_mon, now=mon))
    assert sess_mon.fetched == ["AUDJPY", "AUDJPY_otc", "EURUSD_otc"], \
        sess_mon.fetched
    assert done2 == 3, done2
    print("PASS e2) incremental: Sat -> OTC only, Mon -> all assets")


class _WeekendSession(_LSFakeSession):
    """Ticks for BTCUSD_otc always; AUDJPY (real market) never ticks.
    Open list mixes one real-market asset with OTC."""

    def __init__(self, clock):
        super().__init__(event_from_poll=999, tail_candles=[])
        self.clock = clock

    async def get_open_assets(self):
        return ["BTCUSD_otc", "AUDJPY"]

    def generated_ticks(self):
        now = int(self.clock.time())
        cur_min = now - (now % 60)
        return {"BTCUSD_otc": [{"time": cur_min + 5, "price": 100.0}]}


def _run_stream_loop(db, session, clock, dhaka_dt, max_calls=300):
    """Run live_stream_loop with the fake clock and a patched
    dhaka_now (the weekend check reads it). Returns
    (connects, captured log messages)."""
    real_time = live_stream.time
    real_dhaka_now = live_stream.dhaka_now
    live_stream.time = clock
    live_stream.dhaka_now = lambda: dhaka_dt
    cap = _CaptureHandler()
    logger = logging.getLogger("littlematrix.live_stream")
    logger.addHandler(cap)
    try:
        asyncio.run(live_stream.live_stream_loop(
            db=db, session_factory=lambda: session,
            sleep=_ClockSleep(clock, max_calls=max_calls)))
    except _StopLoop:
        pass
    finally:
        live_stream.time = real_time
        live_stream.dhaka_now = real_dhaka_now
        logger.removeHandler(cap)
    return session.connects, cap.records


def _stream_db_with_recent(clock_start, assets):
    """Temp DB with one recent candle per asset (30 min before the
    fake clock start), so every asset counts as 'recently trading'
    for the never-ticked check."""
    db, tmp = _tmp_stream_db()
    for asset in assets:
        db.insert_candles(asset, [{
            "ts": datetime.fromtimestamp(clock_start - 1800,
                                         tz=timezone.utc),
            "open": 100.0, "high": 101.0, "low": 99.0, "close": 100.5}])
    return db, tmp


def test_fix54_stream_ignores_real_asset_on_weekend():
    """d) On a Saturday a subscribed real-market asset that never
    ticks does NOT trigger a reconnect (it is closed, not broken);
    on a Friday the same setup DOES reconnect (control)."""
    # Saturday: fake clock + dhaka_now both Saturday 2026-11-28.
    sat_start = int(datetime(2026, 11, 28, 12, 0,
                             tzinfo=timezone.utc).timestamp())
    db, tmp = _stream_db_with_recent(
        sat_start, ["BTCUSD_otc", "AUDJPY"])
    clock = _FakeClock(sat_start)
    session = _WeekendSession(clock)
    connects, msgs = _run_stream_loop(
        db, session, clock,
        datetime(2026, 11, 28, 12, 0, tzinfo=DHAKA))
    assert connects == 1, connects
    hit = [m for m in msgs if "never ticked" in m and "AUDJPY" in m]
    assert not hit, hit
    # Friday control: the same never-ticking real asset MUST
    # trigger a reconnect (on a weekday it is a broken subscription).
    fri_start = int(datetime(2026, 11, 27, 12, 0,
                             tzinfo=timezone.utc).timestamp())
    db2, tmp2 = _stream_db_with_recent(
        fri_start, ["BTCUSD_otc", "AUDJPY"])
    clock2 = _FakeClock(fri_start)
    session2 = _WeekendSession(clock2)
    connects2, msgs2 = _run_stream_loop(
        db2, session2, clock2,
        datetime(2026, 11, 27, 12, 0, tzinfo=DHAKA))
    assert connects2 >= 2, connects2
    hit2 = [m for m in msgs2 if "never ticked" in m]
    assert hit2, msgs2
    assert "AUDJPY" in hit2[0], hit2
    print("PASS d) stream: Sat ignores never-ticking real asset, "
          "Fri reconnects (control)")


def main():
    test_fix54_weekend_helper()
    test_fix54_backfill_skips_weekends_for_real_assets()
    test_fix54_real_asset_only_weekends_missing_is_complete()
    test_fix54_weekday_missing_still_full_span()
    test_fix54_incremental_skips_real_assets_on_weekend()
    test_fix54_stream_ignores_real_asset_on_weekend()
    print("ALL FIX-54 TESTS PASSED")


if __name__ == "__main__":
    main()
