"""Candle database — one schema, two backends.

- Postgres when DATABASE_URL is set (Render free Postgres).
- SQLite file (data/candles.db) otherwise (local testing).

Tables:
    candles (asset TEXT, ts TIMESTAMP, open/high/low/close REAL,
             UNIQUE(asset, ts))
    collector_state (key TEXT PRIMARY KEY, value TEXT)

All timestamps are stored in UTC as 'YYYY-MM-DD HH:MM:SS'.
The collection window is the FULL Asia/Dhaka day 00:00-23:59,
so a Dhaka date D covers UTC (D-1) 18:00 up to D 18:00 (half-open).

Only the candles module uses this file. The user/premium tables
stay in bot/database.py (SQLite) — moving them to Postgres is a
later step; on Render they reset when the service restarts.
"""
from __future__ import annotations

import calendar
import logging
import sqlite3
import threading
import time
from datetime import date as _date, datetime, timedelta, timezone

from . import config

logger = logging.getLogger("littlematrix.candles_db")

# Errors that mean "the server closed our connection" — the query can
# be retried once on a fresh connection. psycopg2 is imported lazily
# (it is only installed where Postgres is used); sqlite raises
# ProgrammingError on a closed connection.
_CONNECTION_ERRORS = (sqlite3.ProgrammingError,)
try:
    import psycopg2 as _psycopg2
    _CONNECTION_ERRORS = (_psycopg2.InterfaceError, _psycopg2.OperationalError,
                          sqlite3.ProgrammingError)
except ImportError:
    pass


def normalize_asset_name(asset):
    """Asset name in the form the DB stores it.

    Quotex instruments are stored as e.g. 'BTCUSD_otc' (base upper,
    '_otc' lower) or 'EURUSD'. A pasted signal line gives 'BTCUSD-OTC'
    (all upper) — without this, `WHERE asset = ?` (case-sensitive on
    both Postgres and SQLite) finds nothing and the CHECKER reports
    NO DATA even though the candles are in the DB. Every method below
    normalizes its asset argument through this helper.
    """
    a = (asset or "").strip().upper().replace("-", "_")
    if a.endswith("_OTC"):
        a = a[:-4] + "_otc"
    return a

try:
    from zoneinfo import ZoneInfo
    DHAKA = ZoneInfo("Asia/Dhaka")
except Exception:
    DHAKA = timezone(timedelta(hours=6))

UTC = timezone.utc

SCHEMA_CANDLES = """
CREATE TABLE IF NOT EXISTS candles (
    asset TEXT NOT NULL,
    ts TIMESTAMP NOT NULL,
    open REAL NOT NULL,
    high REAL NOT NULL,
    low REAL NOT NULL,
    close REAL NOT NULL,
    src TEXT NOT NULL DEFAULT 'batch',
    UNIQUE(asset, ts)
);
CREATE INDEX IF NOT EXISTS idx_candles_asset_ts ON candles (asset, ts);
-- Fix 61 perf (the owner, 2026-12-02 — hard 10-15 s generation
-- budget): has_date() / recent_completed_dates() probe a ts-only
-- range (SELECT 1 ... WHERE ts >= ? AND ts < ? LIMIT 1), which
-- the (asset, ts) index CANNOT serve — ts is its second column,
-- so every probe full-scanned ~3.7M rows (0.35 s each; 31 probes
-- = ~11 s of every FS generation, measured 90 assets x 30 days).
-- This ts-only index makes each probe ~1 ms (as Fix 43's
-- docstring promised). One-time build on the deploy that
-- introduces it (~7 s on 3.9M rows SQLite; ~10-30 s on Render
-- Postgres — the bot's startup init waits, writes block briefly,
-- no errors). Storage ~190 MB SQLite / ~80 MB Postgres for 4M
-- rows; insert cost negligible (~130k rows/day).
CREATE INDEX IF NOT EXISTS idx_candles_ts ON candles (ts);
"""

SCHEMA_STATE = """
CREATE TABLE IF NOT EXISTS collector_state (
    key TEXT PRIMARY KEY,
    value TEXT
);
"""

SCHEMA_PAYOUTS = """
CREATE TABLE IF NOT EXISTS payouts (
    asset TEXT PRIMARY KEY,
    payout_1m REAL,
    is_open INTEGER NOT NULL DEFAULT 1,
    updated_at TEXT
);
"""

# Fix 79 (the owner, 2026-12-03) — timestamped payout
# snapshots. Fix 77 stored the payout LIVE AT CHECK TIME with
# the signal — wrong: a morning 00:18 loss showed the 9 PM
# payout (83%). The payout of a signal is the payout AT THE
# SIGNAL'S OWN TIME, so every capture is now kept WITH its
# timestamp, and SHOW PAYOUT looks up the snapshot NEAREST
# the loss's HH:MM (within +/-30 min; farther than that ->
# missing, never a fake number). One row per (asset, capture)
# — the live stream captures every 2 min, the collector every
# 30 min — and the 60-day cleanup prunes them with the
# candles (same retention, same worker).
SCHEMA_PAYOUT_SNAPSHOTS = """
CREATE TABLE IF NOT EXISTS payout_snapshots (
    asset TEXT NOT NULL,
    payout INTEGER,
    captured_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_payout_snapshots_asset_time
    ON payout_snapshots (asset, captured_at);
"""

# Fix 71 (the owner, 2026-12-03) — self-learning tables. The
# nightly worker (bot/learning_worker.py) writes learned_scores;
# the FS generator only READS it. fs_generated / auto_live_sent
# are the feedback records the morning verifier checks against
# DB candles (signals are NOT stored anywhere else today).
# live_wins / live_votes on learned_scores accumulate the
# morning-verified live outcomes per slot so the combined score
# (60% live + 40% backtest) survives across runs. `verified`
# on the generated/sent tables stops a row being counted twice.
# The 60-day candle cleanup (Fix 71) NEVER deletes candles for
# being losses — only bad slots' SCORE rows are dropped, never
# candle rows (a losing candle inside 60 days always survives).
SCHEMA_LEARNING = """
CREATE TABLE IF NOT EXISTS learned_scores (
    asset TEXT NOT NULL,
    minute TEXT NOT NULL,
    direction TEXT NOT NULL,
    setting TEXT NOT NULL,
    m1_wr REAL NOT NULL,
    mtg1_wr REAL NOT NULL,
    score REAL NOT NULL,
    sample_days INTEGER NOT NULL,
    live_wins INTEGER NOT NULL DEFAULT 0,
    live_votes INTEGER NOT NULL DEFAULT 0,
    updated_at TEXT NOT NULL,
    PRIMARY KEY (asset, minute, direction, setting)
);
CREATE INDEX IF NOT EXISTS idx_learned_scores_slot
    ON learned_scores (asset, minute, direction);
CREATE TABLE IF NOT EXISTS fs_generated (
    gen_date TEXT NOT NULL,
    asset TEXT NOT NULL,
    minute TEXT NOT NULL,
    direction TEXT NOT NULL,
    days INTEGER NOT NULL,
    threshold INTEGER NOT NULL,
    payout INTEGER,
    verified INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (gen_date, asset, minute, direction, days, threshold)
);
CREATE TABLE IF NOT EXISTS auto_live_sent (
    sent_date TEXT NOT NULL,
    asset TEXT NOT NULL,
    minute TEXT NOT NULL,
    direction TEXT NOT NULL,
    payout INTEGER,
    verified INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (sent_date, asset, minute, direction)
);
-- Fix 89 (the owner, 2026-12-05) — SHADOW MODE for the
-- learned-score gate: every Auto Live signal the 4 checks passed
-- gets one row with the learned score that WOULD have gated it
-- (NULL when no learned row exists) and whether it would have
-- been blocked. The gate never blocks in shadow mode; after 3-5
-- days this table joins to auto_live_sent on (sent_date, asset,
-- minute, direction) for the analysis, and the morning verifier
-- supplies the outcome — it is NOT verified here.
CREATE TABLE IF NOT EXISTS auto_live_shadow (
    sent_date TEXT NOT NULL,
    asset TEXT NOT NULL,
    minute TEXT NOT NULL,
    direction TEXT NOT NULL,
    score REAL,
    min_wr REAL NOT NULL,
    would_block INTEGER NOT NULL,
    PRIMARY KEY (sent_date, asset, minute, direction)
);
-- Fix 76 (the owner, 2026-12-03) — Checker / Backtest Lab
-- feedback. Until Fix 76 the morning verifier only knew the
-- FS lists (fs_generated) and the sent Auto Live signals
-- (auto_live_sent); Checker and Backtest Lab results were
-- never stored, so they could not feed learning. This table
-- records every signal either tool checks, so the worker can
-- fold the outcomes into the learned scores the same way it
-- folds FS + Auto Live feedback (60% live + 40% backtest).
-- One row per (date, asset, minute, direction, source):
--   source 'checker' — the outcome is KNOWN at check time
--     (the Checker judged it against that date's candles):
--     m1_win 1 = M1 win, 0 = M1 loss; mtg1_win 1 = the M1 loss
--     was recovered by MTG1 (T+1 same direction), 0 = no
--     recovery, NULL = MTG1 was not asked (Non-MTG mode).
--     DOJI / NO DATA lines are never stored (excluded like
--     the Checker excludes them).
--   source 'backtest' — the line is a FUTURE signal for today
--     (the Backtest Lab filters lists the user will trade):
--     the outcome is NOT known yet, so m1_win / mtg1_win are
--     NULL and verified = 0; the worker verifies the row
--     against that date's candles on the next morning run,
--     exactly like an fs_generated row. Rows for a day that is
--     not complete yet are left unverified and retried
--     tomorrow, never counted as losses.
-- `verified` stops a row being folded twice. The 60-day
-- cleanup prunes this table with the other feedback tables.
CREATE TABLE IF NOT EXISTS checker_backtest_checked (
    check_date TEXT NOT NULL,
    asset TEXT NOT NULL,
    minute TEXT NOT NULL,
    direction TEXT NOT NULL,
    source TEXT NOT NULL,
    m1_win INTEGER,
    mtg1_win INTEGER,
    payout INTEGER,
    verified INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (check_date, asset, minute, direction, source)
);
CREATE INDEX IF NOT EXISTS idx_cb_checked_unverified
    ON checker_backtest_checked (verified, check_date);
"""


def utc_iso(dt):
    """Aware datetime -> 'YYYY-MM-DD HH:MM:SS' UTC string."""
    return dt.astimezone(UTC).strftime("%Y-%m-%d %H:%M:%S")


def dhaka_date_range_utc(date_str):
    """Half-open UTC range [start, end) for one FULL Dhaka date
    (00:00-23:59 Dhaka = 18:00 prev day - 18:00 UTC).
    Returns (start_dt, end_dt) as aware UTC datetimes."""
    d = datetime.strptime(date_str, "%Y-%m-%d").date()
    start_dhaka = datetime(d.year, d.month, d.day, 0, 0, tzinfo=DHAKA)
    end_dhaka = datetime(d.year, d.month, d.day, 0, 0, tzinfo=DHAKA) + timedelta(days=1)
    return start_dhaka.astimezone(UTC), end_dhaka.astimezone(UTC)


def _to_iso(value):
    """A DB timestamp value (str or datetime) -> ISO string."""
    if isinstance(value, datetime):
        return utc_iso(value)
    return str(value)


def _dhaka_str_from_utc_iso(iso_str):
    """UTC ISO string -> Dhaka 'YYYY-MM-DD HH:MM:SS' string."""
    dt = datetime.strptime(iso_str, "%Y-%m-%d %H:%M:%S").replace(tzinfo=UTC)
    return dt.astimezone(DHAKA).strftime("%Y-%m-%d %H:%M:%S")


# Fix 28 (the owner, 2026-11-30): the old row conversion did TWO
# strptime calls + astimezone + strftime per candle (~34 us/row —
# ~30 s for a 60-asset x 10-day generation). This is the fast
# replacement: parse the timestamp once (int slices for a string,
# attributes for a datetime) and build the Dhaka string with an
# f-string. Same values out, ~4 us/row. The +6h day rollover (UTC
# 18:00-23:59 is the next Dhaka date) reuses a tiny per-date cache
# so the common case never builds a date object.
_NEXT_DHAKA_DATE = {}


# Fix 45 (load test, 2026-11-30): get_assets() cache. The asset
# list is essentially static (new assets appear only when the
# collector backfills one), but get_assets() runs a full-index
# DISTINCT scan (~0.1 s on 1.4M rows) and is called on EVERY
# analysis-picker render and EVERY FS generation — 257 calls /
# 25 s in a 15-user run. Cache per database (keyed by URL/path)
# for 60 s; a brand-new asset shows up within a minute. The lock
# makes it safe across the FS worker threads (each opens its own
# CandleDB) and the event loop.
_ASSETS_CACHE = {}
_ASSETS_CACHE_TTL = 60.0
_ASSETS_CACHE_LOCK = threading.Lock()


def _next_date_str(y, mo, d):
    """'YYYY-MM-DD' for the day after (y, mo, d), cached per date."""
    key = (y, mo, d)
    s = _NEXT_DHAKA_DATE.get(key)
    if s is None:
        nd = _date(y, mo, d) + timedelta(days=1)
        s = f"{nd.year:04d}-{nd.month:02d}-{nd.day:02d}"
        _NEXT_DHAKA_DATE[key] = s
    return s


def _candle_from_row(ts, o, h, low, c):
    """One DB row -> raw-like candle dict.

    Exactly the shape/values the old code produced (see
    get_candles): {"time": unix, "datetime": "YYYY-MM-DD HH:MM:SS"
    (Dhaka), "H", "L", "O", "C"}. `ts` is a 'YYYY-MM-DD HH:MM:SS'
    UTC string (SQLite) or a datetime (Postgres TIMESTAMP — naive
    values are stored UTC, per this module's contract).
    """
    if isinstance(ts, datetime):
        y, mo, d = ts.year, ts.month, ts.day
        hh, mi, s = ts.hour, ts.minute, ts.second
        if ts.tzinfo is None:
            epoch = int(ts.replace(tzinfo=UTC).timestamp())
        else:
            epoch = int(ts.astimezone(UTC).timestamp())
    else:
        iso = str(ts)
        y = int(iso[0:4])
        mo = int(iso[5:7])
        d = int(iso[8:10])
        hh = int(iso[11:13])
        mi = int(iso[14:16])
        s = int(iso[17:19])
        epoch = calendar.timegm((y, mo, d, hh, mi, s, 0, 0, 0))
    dh = hh + 6
    if dh >= 24:
        dh -= 24
        dhaka = f"{_next_date_str(y, mo, d)} {dh:02d}:{mi:02d}:{s:02d}"
    else:
        dhaka = f"{y:04d}-{mo:02d}-{d:02d} {dh:02d}:{mi:02d}:{s:02d}"
    return {"time": epoch, "datetime": dhaka, "H": h, "L": low,
            "O": o, "C": c}


def _dates_are_consecutive(dates):
    """True when the sorted unique date strings form one
    consecutive run (no gaps). Used by the Fix 61 perf fast
    path: with consecutive dates the ts range [start of the
    first date, end of the last date) already bounds exactly
    those dates, so the per-row Dhaka-date evaluation in the
    WHERE clause is redundant and can be skipped."""
    ds = sorted(set(dates))
    if len(ds) <= 1:
        return True
    try:
        cur = _date.fromisoformat(ds[0])
    except ValueError:
        return False
    for s in ds[1:]:
        cur = cur + timedelta(days=1)
        if s != cur.isoformat():
            return False
    return True


class CandleDB:
    """Thin wrapper over sqlite3 or psycopg2 with one SQL dialect.

    SQL is written with '?' placeholders (sqlite style) and translated
    to '%s' for Postgres. No literal '?' appears in any query here.
    """

    def __init__(self, database_url=None, sqlite_path=None):
        self.database_url = database_url or config.DATABASE_URL or ""
        self.sqlite_path = sqlite_path or config.CANDLES_DB_PATH
        self.backend = "postgres" if self.database_url else "sqlite"
        self._conn = None

    # -- connection ---------------------------------------------------
    def connect(self):
        if self._conn is not None:
            return self._conn
        if self.backend == "postgres":
            import psycopg2
            self._conn = psycopg2.connect(self.database_url)
            self._conn.autocommit = True
        else:
            self.sqlite_path.parent.mkdir(parents=True, exist_ok=True)
            self._conn = sqlite3.connect(str(self.sqlite_path))
            self._conn.execute("PRAGMA journal_mode=WAL")
        return self._conn

    def close(self):
        if self._conn is not None:
            try:
                self._conn.close()
            except Exception:
                pass
            self._conn = None

    def init(self):
        conn = self.connect()
        cur = conn.cursor()
        if self.backend == "postgres":
            # psycopg2 accepts several statements in one execute().
            cur.execute(SCHEMA_CANDLES)
            cur.execute(SCHEMA_STATE)
            cur.execute(SCHEMA_PAYOUTS)
            cur.execute(SCHEMA_PAYOUT_SNAPSHOTS)
            cur.execute(SCHEMA_LEARNING)
        else:
            cur.executescript(SCHEMA_CANDLES)
            cur.executescript(SCHEMA_STATE)
            cur.executescript(SCHEMA_PAYOUTS)
            cur.executescript(SCHEMA_PAYOUT_SNAPSHOTS)
            cur.executescript(SCHEMA_LEARNING)
            conn.commit()
        self._ensure_payout_columns()
        self._ensure_candle_src_column()
        return self

    def _ensure_candle_src_column(self):
        """Fix 80: add the `src` flag to the candles table on DBs
        created before this fix (fresh DBs get it from
        SCHEMA_CANDLES above). 'tick' = built from live ticks by
        the stream; 'batch' = batch/event truth. The default is
        'batch' — the SAFE side: a pre-fix row can never be
        overwritten by a late tick (only the batch corrects it).
        Tolerant — Postgres ADD COLUMN IF NOT EXISTS, SQLite
        try/except duplicate-column (the Fix 77 migration
        pattern) — a failure only logs, it never breaks startup."""
        try:
            if self.backend == "postgres":
                self._execute(
                    "ALTER TABLE candles ADD COLUMN IF NOT EXISTS "
                    "src TEXT NOT NULL DEFAULT 'batch'")
            else:
                import sqlite3
                try:
                    self._execute(
                        "ALTER TABLE candles ADD COLUMN src TEXT "
                        "NOT NULL DEFAULT 'batch'")
                except sqlite3.OperationalError as exc:
                    if "duplicate column" not in str(exc):
                        raise
        except Exception as exc:
            logger.warning(
                "candles_db: src column migration failed: %s", exc)

    def _ensure_payout_columns(self):
        """Fix 77: add the `payout` column to the three
        stored-signal tables on DBs created before this fix
        (fresh DBs get it from SCHEMA_LEARNING above). Tolerant
        — Postgres ADD COLUMN IF NOT EXISTS, SQLite try/except
        duplicate-column (the database.py migration pattern) —
        a failure only logs, it never breaks startup."""
        tables = ("fs_generated", "auto_live_sent",
                  "checker_backtest_checked")
        try:
            if self.backend == "postgres":
                for table in tables:
                    self._execute(
                        f"ALTER TABLE {table} "
                        "ADD COLUMN IF NOT EXISTS payout INTEGER")
            else:
                import sqlite3
                for table in tables:
                    try:
                        self._execute(
                            f"ALTER TABLE {table} "
                            "ADD COLUMN payout INTEGER")
                    except sqlite3.OperationalError as exc:
                        if "duplicate column" not in str(exc):
                            raise
        except Exception as exc:
            logger.warning(
                "candles_db: payout column migration failed: %s", exc)

    def ensure_learning_tables(self):
        """Create the Fix 71 learning tables if they are missing
        (idempotent). The worker calls this at the start of every
        run — the bot's init() already runs it at startup, but the
        worker must not depend on the bot having deployed first."""
        conn = self.connect()
        cur = conn.cursor()
        if self.backend == "postgres":
            cur.execute(SCHEMA_LEARNING)
            cur.execute(SCHEMA_PAYOUT_SNAPSHOTS)
        else:
            cur.executescript(SCHEMA_LEARNING)
            cur.executescript(SCHEMA_PAYOUT_SNAPSHOTS)
            conn.commit()
        self._ensure_payout_columns()
        return self

    # -- helpers ------------------------------------------------------
    def _q(self, sql):
        if self.backend == "postgres":
            return sql.replace("?", "%s")
        return sql

    def _execute(self, sql, params=()):
        try:
            return self._execute_once(sql, params)
        except _CONNECTION_ERRORS:
            # Render's Postgres closes idle connections (and restarts
            # the free DB) — the next query then raises InterfaceError:
            # "connection already closed". Reconnect once and retry.
            logger.warning("candles_db: connection lost, reconnecting once")
            self._conn = None
            return self._execute_once(sql, params)

    def _execute_once(self, sql, params=()):
        conn = self.connect()
        cur = conn.cursor()
        cur.execute(self._q(sql), params)
        if self.backend == "sqlite":
            conn.commit()
        return cur

    def _executemany(self, sql, rows):
        try:
            return self._executemany_once(sql, rows)
        except _CONNECTION_ERRORS:
            logger.warning("candles_db: connection lost, reconnecting once")
            self._conn = None
            return self._executemany_once(sql, rows)

    def _executemany_once(self, sql, rows):
        conn = self.connect()
        cur = conn.cursor()
        cur.executemany(self._q(sql), rows)
        if self.backend == "sqlite":
            conn.commit()
        return cur

    # -- candles ------------------------------------------------------
    def insert_candles(self, asset, rows, on_conflict="nothing",
                       source="batch"):
        """Insert candles. rows: list of dicts with keys
        ts (aware datetime, UTC, or ISO string), open, high, low, close.
        Duplicates (same asset+ts) are ignored by the UNIQUE index.
        Returns the number of NEW rows inserted.
        on_conflict="update" (batch/event truth only): a later insert
        OVERWRITES the row — the batch collector and the server's own
        closed-candle events correct tick-built rows (the tick builder
        inserts with "nothing" and can never overwrite truth).
        source (Fix 80): 'tick' for rows built from live ticks,
        'batch' for batch/event truth (the default — also the
        column default, so pre-fix rows and test inserts count as
        batch truth). The update path stamps the source too, and
        its WHERE also fires when the stored source differs — a
        batch row confirming a tick-built minute (even with
        identical values) promotes it to batch truth, so a later
        late tick can never touch it again. A batch-after-batch
        repeat still counts 0 (values AND source already match)."""
        asset = normalize_asset_name(asset)
        if not rows:
            return 0
        data = []
        for r in rows:
            ts = r["ts"]
            if isinstance(ts, datetime):
                ts = utc_iso(ts)
            data.append((asset, ts, float(r["open"]), float(r["high"]),
                         float(r["low"]), float(r["close"]), source))
        if on_conflict == "update":
            # The WHERE keeps the "new rows" count honest: a repeat
            # insert of identical values updates nothing and counts
            # 0 (the collector's idempotency tests rely on this), while
            # a genuinely different row (a tick-built minute corrected
            # by the batch) is overwritten and counted. The src
            # comparison (Fix 80) promotes a tick row to batch truth
            # even when the values already match.
            sql = ("INSERT INTO candles (asset, ts, open, high, low, close, src) "
                   "VALUES (?, ?, ?, ?, ?, ?, ?) ON CONFLICT (asset, ts) DO UPDATE SET "
                   "open = EXCLUDED.open, high = EXCLUDED.high, "
                   "low = EXCLUDED.low, close = EXCLUDED.close, "
                   "src = EXCLUDED.src "
                   "WHERE candles.open <> EXCLUDED.open "
                   "OR candles.high <> EXCLUDED.high "
                   "OR candles.low <> EXCLUDED.low "
                   "OR candles.close <> EXCLUDED.close "
                   "OR candles.src <> EXCLUDED.src")
        elif self.backend == "postgres":
            sql = ("INSERT INTO candles (asset, ts, open, high, low, close, src) "
                   "VALUES (?, ?, ?, ?, ?, ?, ?) ON CONFLICT (asset, ts) DO NOTHING")
        else:
            sql = ("INSERT OR IGNORE INTO candles (asset, ts, open, high, low, close, src) "
                   "VALUES (?, ?, ?, ?, ?, ?, ?)")
        cur = self._executemany(sql, data)
        n = (cur.rowcount if cur.rowcount is not None and cur.rowcount >= 0
             else len(data))
        # Fix 45 (follow-up): a new asset only appears when new rows
        # land — invalidate this DB's get_assets() cache entry then,
        # so a backfilled asset shows up at once instead of after
        # the 60 s TTL (a test inserts BTCUSD_otc into an empty DB
        # and expects it immediately).
        if n > 0:
            self._invalidate_assets_cache()
        return n

    def update_tick_candle(self, asset, minute_ts, price):
        """Fix 80: fold ONE late tick into a tick-built candle.
        close becomes the late price; high/low are the extremes
        against it; open never moves (first tick of the minute).
        Applies ONLY when the stored row's source is 'tick' — a
        batch row is NEVER overwritten by a tick, and a missing
        row updates nothing. Returns rows updated (0 or 1).
        Plain UPDATE with a CASE WHEN — no SUM, Postgres-safe."""
        asset = normalize_asset_name(asset)
        ts = utc_iso(datetime.fromtimestamp(minute_ts, tz=timezone.utc))
        cur = self._execute(
            "UPDATE candles SET close = ?, "
            "high = CASE WHEN ? > high THEN ? ELSE high END, "
            "low = CASE WHEN ? < low THEN ? ELSE low END "
            "WHERE asset = ? AND ts = ? AND src = 'tick'",
            (price, price, price, price, price, asset, ts))
        return cur.rowcount if cur.rowcount is not None else 0

    def get_candles(self, asset, date_str):
        """Candles for one asset on one FULL Dhaka date (00:00-23:59).

        Returns raw-like dicts in sample-file format, sorted by time:
        {"time": unix, "datetime": "YYYY-MM-DD HH:MM:SS" (Dhaka),
         "H", "L", "O", "C"} — signal_engine.normalize_candle reads
        exactly this shape.
        """
        asset = normalize_asset_name(asset)
        start, end = dhaka_date_range_utc(date_str)
        cur = self._execute(
            "SELECT ts, open, high, low, close FROM candles "
            "WHERE asset = ? AND ts >= ? AND ts < ? ORDER BY ts",
            (asset, utc_iso(start), utc_iso(end)))
        return [_candle_from_row(ts, o, h, low, c)
                for ts, o, h, low, c in cur.fetchall()]

    def get_candles_multi(self, asset, dates):
        """Candles for one asset over several FULL Dhaka dates.

        Fix 28: ONE range query (earliest start .. latest end)
        instead of one query per date, split back into per-date
        lists in Python. Returns {date_str: [candles]} with one
        entry per requested date (empty list when a date has no
        candles) — the candle dicts are identical to get_candles().
        Dates need not be contiguous; rows for unrequested dates
        inside the range (gap days) are dropped.
        """
        asset = normalize_asset_name(asset)
        dates = sorted(set(dates))
        if not dates:
            return {}
        start, _ = dhaka_date_range_utc(dates[0])
        _, end = dhaka_date_range_utc(dates[-1])
        cur = self._execute(
            "SELECT ts, open, high, low, close FROM candles "
            "WHERE asset = ? AND ts >= ? AND ts < ? ORDER BY ts",
            (asset, utc_iso(start), utc_iso(end)))
        wanted = set(dates)
        out = {d: [] for d in dates}
        for ts, o, h, low, c in cur.fetchall():
            candle = _candle_from_row(ts, o, h, low, c)
            d = candle["datetime"][:10]
            if d in wanted:
                out[d].append(candle)
        return out

    def get_candles_multi_assets(self, assets, dates):
        """Candles for several assets over several FULL Dhaka dates.

        Fix 28: ONE query for everything (the ALL-assets generation
        used to run one query per (asset, date) — ~600 queries for
        60 assets x 10 days). Returns {asset: {date_str: [candles]}}
        with one entry per requested asset/date (empty lists when
        there are no candles) — the candle dicts are identical to
        get_candles().
        """
        assets = [normalize_asset_name(a) for a in assets]
        dates = sorted(set(dates))
        out = {a: {d: [] for d in dates} for a in assets}
        if not assets or not dates:
            return out
        start, _ = dhaka_date_range_utc(dates[0])
        _, end = dhaka_date_range_utc(dates[-1])
        placeholders = ",".join("?" * len(assets))
        cur = self._execute(
            "SELECT asset, ts, open, high, low, close FROM candles "
            f"WHERE asset IN ({placeholders}) AND ts >= ? AND ts < ? "
            "ORDER BY asset, ts",
            (*assets, utc_iso(start), utc_iso(end)))
        wanted = set(dates)
        for asset, ts, o, h, low, c in cur.fetchall():
            candle = _candle_from_row(ts, o, h, low, c)
            d = candle["datetime"][:10]
            if d in wanted:
                out[asset][d].append(candle)
        return out

    def get_minute_stats(self, assets, dates, start="00:00", end="23:59",
                         mtg1=True):
        """Per-(asset, HH:MM) vote counts + representative candles,
        aggregated IN SQL (Fix 33, the owner, 2026-11-30).

        The old db-mode FS path loaded EVERY raw candle (~1.19M rows
        for ALL assets x 9 days) into Python and majority-voted /
        strength-checked them in pure-Python loops — CPU-bound work
        that starved the event loop (and, on Render/Postgres, moved
        ~1M rows over the network first). This returns only one row
        per (asset, minute) that has candles in the window.

        Returns {asset: {hhmm: {"calls": int, "puts": int,
        "mtg_calls": int, "mtg_puts": int,
        "rep": {"open","high","low","close"} | None,
        "rep_voting": {...} | None}}} where:
        - calls/puts count the days whose candle at that HH:MM
          closed up / down (DOJI days count for neither — exactly
          the old majority_vote inputs).
        - mtg_calls / mtg_puts (Fix 65, the owner, 2026-12-02):
          MTG1 recoveries — days whose M1 candle went the OTHER
          way but whose NEXT minute's candle went this way
          (mtg_calls: T=PUT, T+1=CALL; mtg_puts: T=CALL,
          T+1=PUT). The MTG1-aware win% for CALL is
          (calls + mtg_calls) / (calls + puts), for PUT
          (puts + mtg_puts) / (calls + puts) — the checker's
          MTG1 rule (same direction, next minute), so the
          definition is consistent across the bot. A missing or
          DOJI T+1 never recovers (the M1 loss stands).
        - "rep" is the NEWEST selected day's candle at that HH:MM
          (the old engine's `slot["candle"] = c` overwrite order).
        - "rep_voting" is the newest day's NON-DOJI candle at that
          HH:MM (the old BLACKOUT/WHITEOUT engine's representative
          candle — it only ever kept a non-DOJI T-1 candle). None
          when every day at that minute is DOJI / missing.
        Assets with no candles get an empty dict. The SQL is
        backend-conditional (same pattern as get_dates): Postgres
        DATE(ts + INTERVAL '6 hours') / to_char(..., 'HH24:MI'),
        SQLite date(ts, '+6 hours') / strftime('%H:%M', ...).
        Formulation: one GROUP BY for the counts plus the newest
        timestamp per (asset, minute) — the newest day's row at
        that minute IS the max ts in the group — then two indexed
        joins back to the candles table for the representative
        rows (newest day, and newest non-DOJI day). The ts range
        probe uses the (asset, ts) index, like
        get_candles_multi_assets; the Dhaka-date IN list drops
        gap days inside the range. (An earlier window-function
        formulation — ROW_NUMBER + SUM OVER — was correct but
        slower than the old path on SQLite: 13.6 s vs 9.3 s, so
        it was replaced by this GROUP BY + join form.)

        Fix 65 perf: the T+1 candle comes from the SAME scan —
        LEAD(close - open / ts) OVER (PARTITION BY asset ORDER
        BY ts) in an inner subquery — so the MTG1 check adds NO
        second query and NO per-row self-join (a join would be
        one (asset, ts) index probe per raw row, ~4M probes at
        ALL x 30 days); one pass, two extra window columns
        (n_d = the next minute's price move, n_ts = its time),
        two extra SUM aggregates. The sign of n_d alone decides
        the T+1 direction (n_d > 0 CALL, n_d < 0 PUT, n_d = 0
        DOJI, NULL no next row) — one LEAD fewer than carrying
        n_open and n_close separately. The inner range is extended by
        60 s so a 23:59 T row can see the next day's 00:00
        candle; the outer filter (ts < end_utc) keeps that extra
        row out of the aggregation itself — it is only ever a
        LEAD target, never a vote. n_ts must be EXACTLY ts + 60 s
        — a gap day's next existing candle is NOT the next
        minute, so it never counts as a recovery (the same rule
        as the checker's NO DATA). mtg1=False runs the old
        M1-only shape (mtg counts 0) — the timing baseline in
        tests/test_fix_65.py uses it; production always passes
        True (the default)."""
        assets = [normalize_asset_name(a) for a in assets]
        dates = sorted(set(dates))
        out = {a: {} for a in assets}
        if not assets or not dates:
            return out
        if self.backend == "postgres":
            ddate = "DATE(ts + INTERVAL '6 hours')"
            hhmm = "to_char(ts + INTERVAL '6 hours', 'HH24:MI')"
            next_ok = "n_ts = ts + INTERVAL '60 seconds'"
        else:
            ddate = "date(ts, '+6 hours')"
            hhmm = "strftime('%H:%M', ts, '+6 hours')"
            next_ok = "n_ts = datetime(ts, '+60 seconds')"
        placeholders_a = ",".join("?" * len(assets))
        placeholders_d = ",".join("?" * len(dates))
        start_utc, _ = dhaka_date_range_utc(dates[0])
        _, end_utc = dhaka_date_range_utc(dates[-1])
        # Fix 65: the LEAD subquery (see the docstring) — the
        # inner range runs 60 s past end_utc so the last day's
        # 23:59 rows can see the next day's 00:00 candle; the
        # outer filter drops that extra row from the counts.
        params = []
        if mtg1:
            end_ext = end_utc + timedelta(minutes=1)
            inner = (
                "SELECT asset, ts, open, close, "
                "LEAD(close - open) OVER "
                "(PARTITION BY asset ORDER BY ts) AS n_d, "
                "LEAD(ts) OVER (PARTITION BY asset ORDER BY ts) "
                "AS n_ts "
                "FROM candles "
                f"WHERE asset IN ({placeholders_a}) "
                "AND ts >= ? AND ts < ? "
            )
            from_clause = f"FROM ({inner}) s WHERE ts < ? "
            params.extend((*assets, utc_iso(start_utc),
                           utc_iso(end_ext), utc_iso(end_utc)))
        else:
            from_clause = (
                "FROM candles "
                f"WHERE asset IN ({placeholders_a}) "
                "AND ts >= ? AND ts < ? "
            )
            params.extend((*assets, utc_iso(start_utc),
                           utc_iso(end_utc)))
        # Fix 61 perf (the owner, 2026-12-02 — hard 10-15 s
        # generation budget): the aggregation scans ~4M rows for
        # ALL x 30 days, and every per-row function call costs.
        # Two filters are provably redundant and are skipped:
        # (1) with consecutive dates the ts range already bounds
        # exactly those dates, so the per-row date(ts, ...) call
        # in the WHERE clause adds nothing; (2) with the full-day
        # window (00:00-23:59) the hhmm BETWEEN is always true
        # (a minute of day is always in 00:00-23:59), so the
        # per-row strftime/to_char call adds nothing. Both are
        # exact — no row changes, only function calls removed.
        # Non-consecutive dates / partial windows keep the
        # filters (params below follow the same conditions).
        date_filter = "" if _dates_are_consecutive(dates) else \
            f"AND {ddate} IN ({placeholders_d}) "
        full_day = (start == "00:00" and end == "23:59")
        hhmm_filter = "" if full_day else \
            f"AND {hhmm} BETWEEN ? AND ? "
        if mtg1:
            mtg_select = (
                ", SUM(CASE WHEN close < open AND "
                f"{next_ok} AND n_d > 0 THEN 1 ELSE 0 END) "
                "AS mtg_calls, "
                "SUM(CASE WHEN close > open AND "
                f"{next_ok} AND n_d < 0 THEN 1 ELSE 0 END) "
                "AS mtg_puts"
            )
        else:
            mtg_select = ""
        grouped = (
            "SELECT asset, "
            f"{hhmm} AS hhmm, "
            "SUM(CASE WHEN close > open THEN 1 ELSE 0 END) AS calls, "
            "SUM(CASE WHEN close < open THEN 1 ELSE 0 END) AS puts"
            f"{mtg_select}, "
            "MAX(ts) AS max_ts, "
            "MAX(CASE WHEN close <> open THEN ts END) AS max_ts_voting "
            f"{from_clause}"
            f"{date_filter}"
            f"{hhmm_filter}"
            f"GROUP BY asset, {hhmm}"
        )
        sql = (
            "SELECT g.asset, g.hhmm, g.calls, g.puts, "
            f"{'g.mtg_calls, g.mtg_puts, ' if mtg1 else ''}"
            "r.open, r.high, r.low, r.close, "
            "rv.open, rv.high, rv.low, rv.close "
            "FROM (" + grouped + ") g "
            "JOIN candles r ON r.asset = g.asset AND r.ts = g.max_ts "
            "LEFT JOIN candles rv ON rv.asset = g.asset "
            "AND rv.ts = g.max_ts_voting "
            "ORDER BY g.asset, g.hhmm"
        )
        params.extend([] if date_filter == "" else dates)
        params.extend([] if full_day else (start, end))
        cur = self._execute(sql, tuple(params))
        for row in cur.fetchall():
            if mtg1:
                (asset, hh, calls, puts, mtg_calls, mtg_puts,
                 ro, rh, rl, rc, vo, vh, vl, vc) = row
            else:
                (asset, hh, calls, puts,
                 ro, rh, rl, rc, vo, vh, vl, vc) = row
                mtg_calls = mtg_puts = 0
            rep = ({"open": float(ro), "high": float(rh),
                    "low": float(rl), "close": float(rc)}
                   if ro is not None else None)
            rep_voting = ({"open": float(vo), "high": float(vh),
                           "low": float(vl), "close": float(vc)}
                          if vo is not None else None)
            out[asset][hh] = {"calls": int(calls), "puts": int(puts),
                              "mtg_calls": int(mtg_calls),
                              "mtg_puts": int(mtg_puts),
                              "rep": rep, "rep_voting": rep_voting}
        return out

    def get_minute_stats_split(self, assets, sel_dates, val_dates,
                               start="00:00", end="23:59", mtg1=True):
        """Per-(asset, HH:MM) vote counts for BOTH Fix 61 windows
        in ONE SQL query (the owner, 2026-12-02 — hard 10-15 s
        generation budget: the validation must NOT double the
        aggregation cost).

        Returns (sel_stats, val_stats), each in the exact
        get_minute_stats() shape {asset: {hhmm: {"calls", "puts",
        "mtg_calls", "mtg_puts", "rep", "rep_voting"}}}. The
        single GROUP BY scans the union date range once;
        conditional aggregation splits the counts — plain union
        SUMs minus the validation-window SUMs (CASE WHEN ts >=
        the validation start) = the selection counts, exact
        because every row is either before or after the one UTC
        boundary — so the validation adds ~zero extra query cost
        over the old one-window query: same rows scanned once,
        same GROUP BY, two extra SUM columns (measured: the
        naive 6-aggregate form cost 2.92 s vs 2.28 s for the old
        query at 30 assets x 30 days; this derived form costs
        2.71 s). (The boundary is a UTC timestamp, not a
        per-row Dhaka-date evaluation: date(ts, '+6 hours') is
        a function call, and six CASEs evaluating it made the
        first version of this query ~65% SLOWER than the old one
        — measured 30 assets x 30 days, 6.50 s vs 3.95 s. The
        ts comparison is a cheap text comparison on the indexed
        column.) The representative candles ("rep" /
        "rep_voting") are fetched ONLY for the selection window
        (two indexed joins, exactly like get_minute_stats); the
        validation side carries counts only — rep/rep_voting are
        None there BY DESIGN, because its only consumer,
        signal_engine.annotate_validation, reads calls/puts and
        never touches a representative candle. A minute present
        in only one window gets 0 counts + None reps in the other.

        Fix 65 (the owner, 2026-12-02): the MTG1 recovery counts
        (mtg_calls / mtg_puts — see get_minute_stats) are
        aggregated the same way — union SUMs minus validation
        SUMs = selection, exact by the same boundary argument —
        from the SAME single scan: the T+1 candle comes from the
        LEAD() subquery (see get_minute_stats), so the MTG1
        check adds no second query. The validation window's mtg
        counts are what make Fix 61 validation MTG1-aware too.
        mtg1=False runs the old M1-only shape (mtg counts 0) —
        the timing baseline in tests/test_fix_65.py uses it.

        Correct by construction: the counts equal two separate
        get_minute_stats() calls (one per window) — asserted in
        tests/test_fix_61.py. sel_dates must be the older days,
        val_dates the most recent ones (split_validation_dates
        order); the union range is sel_dates[0]..val_dates[-1].
        Empty sel/val lists return ({}, {})-shaped empties (the
        caller only calls this when validation is on, so both are
        non-empty in practice)."""
        assets = [normalize_asset_name(a) for a in assets]
        sel_dates = sorted(set(sel_dates))
        val_dates = sorted(set(val_dates))
        out_sel = {a: {} for a in assets}
        out_val = {a: {} for a in assets}
        if not assets or not sel_dates or not val_dates:
            return out_sel, out_val
        if self.backend == "postgres":
            hhmm = "to_char(ts + INTERVAL '6 hours', 'HH24:MI')"
            next_ok = "n_ts = ts + INTERVAL '60 seconds'"
        else:
            hhmm = "strftime('%H:%M', ts, '+6 hours')"
            next_ok = "n_ts = datetime(ts, '+60 seconds')"
        all_dates = sorted(set(sel_dates) | set(val_dates))
        # The split MUST partition one consecutive date range
        # (split_validation_dates guarantees this: selection =
        # the older days, validation = the most recent days, no
        # gaps in the list). The CASEs below use a single UTC
        # timestamp boundary instead of re-evaluating the Dhaka
        # date per row — date(ts, '+6 hours') is a function call,
        # and six CASEs x one call each made the single query
        # ~65% SLOWER than the old one (measured 30 assets x 30
        # days: 6.50 s vs 3.95 s). The ts comparison is a cheap
        # text comparison on the indexed column. Fail loud if a
        # future caller passes a non-consecutive split.
        _d0 = _date.fromisoformat(all_dates[0])
        _expect = [(_d0 + timedelta(days=i)).isoformat()
                   for i in range(len(all_dates))]
        if _expect != all_dates:
            raise ValueError(
                "get_minute_stats_split needs consecutive dates, "
                f"got {all_dates}")
        if max(sel_dates) >= min(val_dates):
            raise ValueError(
                "get_minute_stats_split needs selection older than "
                f"validation, got sel={sel_dates} val={val_dates}")
        placeholders_a = ",".join("?" * len(assets))
        start_utc, _ = dhaka_date_range_utc(all_dates[0])
        _, end_utc = dhaka_date_range_utc(all_dates[-1])
        val_start_utc, _ = dhaka_date_range_utc(val_dates[0])
        val_start = utc_iso(val_start_utc)
        # Fix 61 perf: the union dates are consecutive by
        # construction (validated above), so the ts range already
        # bounds exactly those dates — the per-row date(ts, ...)
        # call in the WHERE clause is redundant and skipped.
        # With the full-day window the hhmm BETWEEN is always
        # true and its per-row strftime/to_char call is skipped
        # too. Both exact — see get_minute_stats.
        # Aggregate shape (measured 30 assets x 30 days): the
        # naive 6-aggregate form (sel/val SUMs + 2 MAXs) cost
        # 2.92 s vs 2.28 s for the old 4-aggregate query — each
        # extra aggregate costs ~0.2 s here, ~0.6 s at 90
        # assets. So the selection counts are DERIVED, not
        # aggregated: union SUMs minus the validation SUMs
        # (conditional) = selection — exact, because every row
        # is either before or after the boundary (2.71 s vs
        # 2.92 s for the naive form). Fix 62 (the owner,
        # 2026-12-02): the union SUMs MUST use the CASE WHEN
        # form like get_minute_stats — the plain
        # SUM(close > open) form worked on SQLite but Postgres
        # rejects SUM() over a boolean ("function sum(boolean)
        # does not exist") and FS generation failed live.
        # Fix 65: the MTG1 counts use the same derived form
        # (union minus validation); the T+1 candle comes from
        # the LEAD() subquery (see get_minute_stats) — the
        # inner range runs 60 s past end_utc so the last day's
        # 23:59 rows can see the next day's 00:00 candle, and
        # the outer filter keeps that extra row out of the
        # counts (it is only ever a LEAD target).
        full_day = (start == "00:00" and end == "23:59")
        hhmm_filter = "" if full_day else \
            f"AND {hhmm} BETWEEN ? AND ? "
        params = []
        if mtg1:
            end_ext = end_utc + timedelta(minutes=1)
            inner = (
                "SELECT asset, ts, open, close, "
                "LEAD(close - open) OVER "
                "(PARTITION BY asset ORDER BY ts) AS n_d, "
                "LEAD(ts) OVER (PARTITION BY asset ORDER BY ts) "
                "AS n_ts "
                "FROM candles "
                f"WHERE asset IN ({placeholders_a}) "
                "AND ts >= ? AND ts < ? "
            )
            from_clause = f"FROM ({inner}) s WHERE ts < ? "
            mtg_union_select = (
                ", SUM(CASE WHEN close < open AND "
                f"{next_ok} AND n_d > 0 THEN 1 ELSE 0 END) "
                "AS mtg_calls_union, "
                "SUM(CASE WHEN close > open AND "
                f"{next_ok} AND n_d < 0 THEN 1 ELSE 0 END) "
                "AS mtg_puts_union"
            )
            mtg_val_select = (
                ", SUM(CASE WHEN ts >= ? AND close < open AND "
                f"{next_ok} AND n_d > 0 THEN 1 ELSE 0 END) "
                "AS mtg_calls_val, "
                "SUM(CASE WHEN ts >= ? AND close > open AND "
                f"{next_ok} AND n_d < 0 THEN 1 ELSE 0 END) "
                "AS mtg_puts_val"
            )
            # Param order: the grouped SELECT's `?`s first
            # (calls_val, puts_val, mtg_calls_val, mtg_puts_val,
            # max_ts_sel, max_ts_voting_sel), then the inner
            # WHERE (assets, start_utc, end_ext), then the outer
            # WHERE (end_utc), then the window filter.
            params.extend([val_start] * 6)
            params.extend((*assets, utc_iso(start_utc),
                           utc_iso(end_ext), utc_iso(end_utc)))
        else:
            from_clause = (
                "FROM candles "
                f"WHERE asset IN ({placeholders_a}) "
                "AND ts >= ? AND ts < ? "
            )
            mtg_union_select = ""
            mtg_val_select = ""
            params.extend([val_start] * 4)
            params.extend((*assets, utc_iso(start_utc),
                           utc_iso(end_utc)))
        params.extend([] if full_day else (start, end))
        grouped = (
            "SELECT asset, "
            f"{hhmm} AS hhmm, "
            "SUM(CASE WHEN close > open THEN 1 ELSE 0 END) "
            "AS calls_union, "
            "SUM(CASE WHEN close < open THEN 1 ELSE 0 END) "
            "AS puts_union, "
            "SUM(CASE WHEN ts >= ? AND close > open THEN 1 ELSE 0 END) "
            "AS calls_val, "
            "SUM(CASE WHEN ts >= ? AND close < open THEN 1 ELSE 0 END) "
            "AS puts_val"
            f"{mtg_union_select}"
            f"{mtg_val_select}, "
            "MAX(CASE WHEN ts < ? THEN ts END) AS max_ts_sel, "
            "MAX(CASE WHEN ts < ? AND close <> open THEN ts END) "
            "AS max_ts_voting_sel "
            f"{from_clause}"
            f"{hhmm_filter}"
            f"GROUP BY asset, {hhmm}"
        )
        sql = (
            "SELECT g.asset, g.hhmm, "
            "g.calls_union, g.puts_union, g.calls_val, g.puts_val, "
            f"{'g.mtg_calls_union, g.mtg_puts_union, '
              'g.mtg_calls_val, g.mtg_puts_val, ' if mtg1 else ''}"
            "r.open, r.high, r.low, r.close, "
            "rv.open, rv.high, rv.low, rv.close "
            "FROM (" + grouped + ") g "
            "LEFT JOIN candles r ON r.asset = g.asset "
            "AND r.ts = g.max_ts_sel "
            "LEFT JOIN candles rv ON rv.asset = g.asset "
            "AND rv.ts = g.max_ts_voting_sel "
            "ORDER BY g.asset, g.hhmm"
        )
        cur = self._execute(sql, tuple(params))
        for row in cur.fetchall():
            if mtg1:
                (asset, hh, c_union, p_union, c_val, p_val,
                 mc_union, mp_union, mc_val, mp_val,
                 ro, rh, rl, rc, vo, vh, vl, vc) = row
            else:
                (asset, hh, c_union, p_union, c_val, p_val,
                 ro, rh, rl, rc, vo, vh, vl, vc) = row
                mc_union = mp_union = mc_val = mp_val = 0
            rep = ({"open": float(ro), "high": float(rh),
                    "low": float(rl), "close": float(rc)}
                   if ro is not None else None)
            rep_voting = ({"open": float(vo), "high": float(vh),
                           "low": float(vl), "close": float(vc)}
                          if vo is not None else None)
            # Selection counts are derived (union minus
            # validation) — exact, see the grouped query above.
            out_sel[asset][hh] = {"calls": int(c_union) - int(c_val),
                                  "puts": int(p_union) - int(p_val),
                                  "mtg_calls": int(mc_union) - int(mc_val),
                                  "mtg_puts": int(mp_union) - int(mp_val),
                                  "rep": rep, "rep_voting": rep_voting}
            # Validation side: counts only (rep/rep_voting None
            # by design — see the docstring).
            out_val[asset][hh] = {"calls": int(c_val),
                                  "puts": int(p_val),
                                  "mtg_calls": int(mc_val),
                                  "mtg_puts": int(mp_val),
                                  "rep": None, "rep_voting": None}
        return out_sel, out_val

    def get_recent_candles(self, asset, n, date_str=None):
        """Last `n` candles for one asset, ascending by time, or [].

        Fix 46 (load test, 2026-11-30): callers that only need the
        most recent candles (AI signal's last 60, the chart's last
        30) were loading the asset's FULL day (1440 rows) via
        get_candles() and slicing [-n:] — 1695 such loads in a
        15-user run, ~2.7M row conversions. This fetches at most
        `n` rows (indexed ORDER BY ts DESC LIMIT n). With date_str
        it is the last n of that Dhaka date — exactly the rows
        get_candles(date)[-n:] returns; without it, the last n
        overall."""
        asset = normalize_asset_name(asset)
        if date_str is not None:
            start, end = dhaka_date_range_utc(date_str)
            cur = self._execute(
                "SELECT ts, open, high, low, close FROM candles "
                "WHERE asset = ? AND ts >= ? AND ts < ? "
                "ORDER BY ts DESC LIMIT ?",
                (asset, utc_iso(start), utc_iso(end), n))
        else:
            cur = self._execute(
                "SELECT ts, open, high, low, close FROM candles "
                "WHERE asset = ? ORDER BY ts DESC LIMIT ?",
                (asset, n))
        rows = cur.fetchall()
        rows.reverse()
        return [_candle_from_row(ts, o, h, low, c)
                for ts, o, h, low, c in rows]

    def get_candle(self, asset, date_str, hhmm):
        """One candle for asset + Dhaka date + HH:MM, or None.

        Fix 42 (load test, 2026-11-30): the old implementation
        loaded the asset's FULL day (1440 candles) via
        get_candles() and scanned it for one minute — O(1440) per
        lookup. _win_rate_and_pattern calls it twice per date per
        line (T and T-1), so one 5-line backtest fetched ~57,600
        rows on the event loop; under 50 concurrent users the loop
        froze for 131 s and AI/FS calls timed out. This queries
        the single minute directly (indexed (asset, ts) range, at
        most one row) — O(1) per lookup, the same candle back.
        The 60-second window (not exact ts equality) is deliberate:
        it matches the minute even if a candle was stored a few
        seconds off the boundary."""
        asset = normalize_asset_name(asset)
        d = datetime.strptime(date_str, "%Y-%m-%d").date()
        hh, mm = int(hhmm[:2]), int(hhmm[3:5])
        start = datetime(d.year, d.month, d.day, hh, mm,
                         tzinfo=DHAKA).astimezone(UTC)
        end = start + timedelta(minutes=1)
        cur = self._execute(
            "SELECT ts, open, high, low, close FROM candles "
            "WHERE asset = ? AND ts >= ? AND ts < ?",
            (asset, utc_iso(start), utc_iso(end)))
        row = cur.fetchone()
        if row is None:
            return None
        return _candle_from_row(*row)

    def get_candles_range(self, asset, start_utc, end_utc):
        """Candles for one asset in a UTC [start, end) range.
        Same raw-like dict format as get_candles()."""
        asset = normalize_asset_name(asset)
        cur = self._execute(
            "SELECT ts, open, high, low, close FROM candles "
            "WHERE asset = ? AND ts >= ? AND ts < ? ORDER BY ts",
            (asset, utc_iso(start_utc), utc_iso(end_utc)))
        return [_candle_from_row(ts, o, h, low, c)
                for ts, o, h, low, c in cur.fetchall()]

    def count_candles(self, asset, date_str):
        """Candles stored for one asset on one FULL Dhaka date.
        Used by the collector to skip assets whose backfill span is
        already complete, so a restart resumes instead of re-fetching."""
        asset = normalize_asset_name(asset)
        start, end = dhaka_date_range_utc(date_str)
        cur = self._execute(
            "SELECT COUNT(*) FROM candles "
            "WHERE asset = ? AND ts >= ? AND ts < ?",
            (asset, utc_iso(start), utc_iso(end)))
        return cur.fetchone()[0]

    def last_candle(self, asset):
        """Newest stored candle for one asset as {"ts": aware UTC
        datetime, "close": float}, or None. Used by the live stream
        to seed the previous candle, so a stream event without 'open'
        can still be stored when it continues the DB's last candle
        exactly (60s later)."""
        asset = normalize_asset_name(asset)
        cur = self._execute(
            "SELECT ts, close FROM candles WHERE asset = ? "
            "ORDER BY ts DESC LIMIT 1", (asset,))
        row = cur.fetchone()
        if not row:
            return None
        iso = _to_iso(row[0])
        try:
            ts = datetime.strptime(iso, "%Y-%m-%d %H:%M:%S").replace(tzinfo=UTC)
        except ValueError:
            return None
        return {"ts": ts, "close": float(row[1])}

    def last_candle_time(self, asset):
        """UTC ISO string of the newest stored candle for one asset,
        or None when the asset has no candles. Used by the backfill
        to fetch only the missing tail instead of the whole span."""
        asset = normalize_asset_name(asset)
        cur = self._execute(
            "SELECT MAX(ts) FROM candles WHERE asset = ?", (asset,))
        row = cur.fetchone()
        if not row or row[0] is None:
            return None
        return _to_iso(row[0])

    # -- payouts ------------------------------------------------------
    def set_payouts(self, rows):
        """Store one payout snapshot: rows are (asset, payout_1m,
        is_open, updated_at_iso). Old rows for the asset are replaced.
        Called once per collector run from the live instruments list,
        so the Payouts button reads from the DB, never from Quotex."""
        if not rows:
            return
        data = [(normalize_asset_name(a), float(p) if p is not None else None,
                 1 if o else 0, u) for a, p, o, u in rows]
        if self.backend == "postgres":
            sql = ("INSERT INTO payouts (asset, payout_1m, is_open, updated_at) "
                   "VALUES (?, ?, ?, ?) "
                   "ON CONFLICT (asset) DO UPDATE SET payout_1m = EXCLUDED.payout_1m, "
                   "is_open = EXCLUDED.is_open, updated_at = EXCLUDED.updated_at")
        else:
            sql = ("INSERT OR REPLACE INTO payouts (asset, payout_1m, is_open, updated_at) "
                   "VALUES (?, ?, ?, ?)")
        self._executemany(sql, data)

    def get_payouts(self):
        """[(asset, payout_1m, is_open, updated_at)] best payout first.
        Empty when the collector has never stored a snapshot yet."""
        cur = self._execute(
            "SELECT asset, payout_1m, is_open, updated_at FROM payouts "
            "ORDER BY payout_1m DESC NULLS LAST, asset")
        return [(row[0], row[1], bool(row[2]), row[3]) for row in cur.fetchall()]

    def store_payout_snapshots(self, rows):
        """Fix 79: store timestamped payout snapshots — rows are
        (asset, payout, captured_at) with captured_at a Dhaka
        'YYYY-MM-DD HH:MM:SS' string. One row per capture per
        asset (live stream every 2 min, collector every 30 min);
        the 60-day cleanup prunes them. Called from
        collector._capture_payouts, so both capture paths write
        here. Best-effort caller-side — never raises into a
        collection run (the caller swallows errors)."""
        if not rows:
            return
        data = [(normalize_asset_name(a),
                 (int(round(p)) if p is not None else None), c)
                for a, p, c in rows]
        self._executemany(
            "INSERT INTO payout_snapshots (asset, payout, captured_at) "
            "VALUES (?, ?, ?)", data)

    def get_payout_at(self, asset, date_str, hhmm, window_minutes=30):
        """Fix 79: the payout % nearest to ONE signal's OWN time
        — the snapshot closest (before or after) to date_str +
        hhmm, within +/-window_minutes. None when no snapshot is
        that close: missing -> '—' in SHOW PAYOUT, never a fake
        number. The window is +/-30 min: captures run every
        ~2 min, so a live signal is normally ~2 min from a
        snapshot; the window only tolerates capture gaps. SQL is
        a plain range scan on the (asset, captured_at) index —
        no SUM, no backend-specific functions."""
        try:
            target = datetime.strptime(f"{date_str} {hhmm}",
                                       "%Y-%m-%d %H:%M")
        except Exception:
            return None
        lo = (target - timedelta(minutes=window_minutes)).strftime(
            "%Y-%m-%d %H:%M:%S")
        hi = (target + timedelta(minutes=window_minutes)).strftime(
            "%Y-%m-%d %H:%M:%S")
        try:
            cur = self._execute(
                "SELECT payout, captured_at FROM payout_snapshots "
                "WHERE asset = ? AND captured_at >= ? "
                "AND captured_at <= ?",
                (normalize_asset_name(asset), lo, hi))
            rows = cur.fetchall()
        except Exception:
            return None
        best, best_diff = None, None
        for payout, captured_at in rows:
            try:
                t = datetime.strptime(captured_at, "%Y-%m-%d %H:%M:%S")
            except Exception:
                continue
            diff = abs((t - target).total_seconds())
            if best_diff is None or diff < best_diff:
                best, best_diff = payout, diff
        return int(best) if best is not None else None

    def prune_old_payout_snapshots(self, cutoff_date):
        """Fix 79: delete payout snapshots older than the cutoff
        Dhaka date (60-day retention, same as candles). Returns
        rows deleted. String compare works: captured_at is a
        fixed-width 'YYYY-MM-DD HH:MM:SS' Dhaka string."""
        cur = self._execute(
            "DELETE FROM payout_snapshots WHERE captured_at < ?",
            (cutoff_date + " 00:00:00",))
        return cur.rowcount if cur.rowcount is not None else 0

    # -- self-learning (Fix 71) ---------------------------------------
    # All SQL here is Postgres-compatible by construction (the Fix
    # 62 lesson): every SUM is SUM(CASE WHEN ... THEN 1 ELSE 0
    # END), never SUM(boolean); ON CONFLICT upserts use the form
    # both backends accept (see insert_candles). The FS lookup
    # (get_learned_scores) is ONE indexed query — the 10-20 s
    # generation budget must not grow a per-signal query.
    def upsert_learned_scores(self, rows):
        """Store learned score rows: dicts with asset, minute,
        direction, setting, m1_wr, mtg1_wr, score, sample_days,
        live_wins, live_votes, updated_at. On conflict the
        backtest columns + score are replaced (the worker
        recomputes them nightly) while live_wins/live_votes are
        carried in the row itself, so feedback is never reset
        by a re-learn. Returns the number of rows written."""
        if not rows:
            return 0
        data = [(normalize_asset_name(r["asset"]), r["minute"],
                 r["direction"], r["setting"], float(r["m1_wr"]),
                 float(r["mtg1_wr"]), float(r["score"]),
                 int(r["sample_days"]), int(r.get("live_wins", 0)),
                 int(r.get("live_votes", 0)), r["updated_at"])
                for r in rows]
        sql = ("INSERT INTO learned_scores (asset, minute, direction, "
               "setting, m1_wr, mtg1_wr, score, sample_days, live_wins, "
               "live_votes, updated_at) VALUES "
               "(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?) "
               "ON CONFLICT (asset, minute, direction, setting) DO UPDATE SET "
               "m1_wr = EXCLUDED.m1_wr, mtg1_wr = EXCLUDED.mtg1_wr, "
               "score = EXCLUDED.score, sample_days = EXCLUDED.sample_days, "
               "live_wins = EXCLUDED.live_wins, "
               "live_votes = EXCLUDED.live_votes, "
               "updated_at = EXCLUDED.updated_at")
        cur = self._executemany(sql, data)
        return (cur.rowcount if cur.rowcount is not None and cur.rowcount >= 0
                else len(data))

    def get_learned_scores(self, keys, settings):
        """{(asset, minute, direction, setting): (score, m1_wr,
        mtg1_wr, sample_days, live_wins, live_votes)} for the
        given (asset, minute, direction) keys and setting keys.
        ONE indexed query (idx_learned_scores_slot + PK). Empty
        dict when nothing matches."""
        if not keys or not settings:
            return {}
        placeholders_k = ",".join("(?, ?, ?)" for _ in keys)
        placeholders_s = ",".join("?" for _ in settings)
        params = [v for k in keys for v in k] + list(settings)
        cur = self._execute(
            "SELECT asset, minute, direction, setting, score, m1_wr, "
            "mtg1_wr, sample_days, live_wins, live_votes "
            "FROM learned_scores "
            f"WHERE (asset, minute, direction) IN ({placeholders_k}) "
            f"AND setting IN ({placeholders_s})",
            tuple(params))
        return {(a, m, d, s): (float(sc), float(m1), float(mt),
                               int(sd), int(lw), int(lv))
                for a, m, d, s, sc, m1, mt, sd, lw, lv in cur.fetchall()}

    def get_learned_live(self, settings):
        """{(asset, minute, direction, setting): (live_wins,
        live_votes)} for the given setting keys. The nightly
        learn loads this once per setting so a re-learn carries
        the accumulated live feedback forward instead of
        resetting it (the upsert replaces the row)."""
        if not settings:
            return {}
        placeholders = ",".join("?" for _ in settings)
        cur = self._execute(
            "SELECT asset, minute, direction, setting, live_wins, "
            "live_votes FROM learned_scores "
            f"WHERE setting IN ({placeholders})",
            tuple(settings))
        return {(a, m, d, s): (int(lw), int(lv))
                for a, m, d, s, lw, lv in cur.fetchall()}

    def get_scores_for_slot(self, asset, minute, direction):
        """All stored rows for one slot: {setting: (score, m1_wr,
        mtg1_wr, sample_days, live_wins, live_votes)}. Used by
        the morning feedback to update live accumulation."""
        cur = self._execute(
            "SELECT setting, score, m1_wr, mtg1_wr, sample_days, "
            "live_wins, live_votes FROM learned_scores "
            "WHERE asset = ? AND minute = ? AND direction = ?",
            (normalize_asset_name(asset), minute, direction))
        return {s: (float(sc), float(m1), float(mt), int(sd),
                    int(lw), int(lv))
                for s, sc, m1, mt, sd, lw, lv in cur.fetchall()}

    def delete_learned_scores(self, asset, setting, keep_keys=None):
        """Delete stored rows for one (asset, setting) EXCEPT the
        (minute, direction) keys in keep_keys (set of tuples).
        The nightly learn drops slots that stopped passing the
        gates — scores only, never candles. Returns rows deleted.
        keep_keys=None deletes every row for the asset+setting."""
        params = [normalize_asset_name(asset), setting]
        if keep_keys:
            placeholders = ",".join("(?, ?)" for _ in keep_keys)
            params.extend([v for k in sorted(keep_keys) for v in k])
            sql = ("DELETE FROM learned_scores WHERE asset = ? "
                   "AND setting = ? "
                   f"AND (minute, direction) NOT IN ({placeholders})")
        else:
            sql = ("DELETE FROM learned_scores WHERE asset = ? "
                   "AND setting = ?")
        cur = self._execute(sql, tuple(params))
        return cur.rowcount if cur.rowcount is not None else 0

    def delete_learned_score(self, asset, minute, direction, setting):
        """Delete one score row (a slot whose combined score fell
        below its setting threshold after live feedback)."""
        cur = self._execute(
            "DELETE FROM learned_scores WHERE asset = ? AND minute = ? "
            "AND direction = ? AND setting = ?",
            (normalize_asset_name(asset), minute, direction, setting))
        return cur.rowcount if cur.rowcount is not None else 0

    def count_learned_slots(self):
        """How many score rows are stored (Bot Status + the admin
        'Learning complete' message)."""
        cur = self._execute("SELECT COUNT(*) FROM learned_scores")
        return cur.fetchone()[0]

    def average_learned_score(self):
        """Mean stored score, or None when the table is empty."""
        cur = self._execute("SELECT AVG(score) FROM learned_scores")
        row = cur.fetchone()
        return float(row[0]) if row and row[0] is not None else None

    def store_fs_generated(self, gen_date, rows):
        """Record a generated FS list for the morning verifier:
        rows are (asset, minute, direction, days, threshold)
        with an optional 6th element, the payout % recorded
        at generation time (Fix 77 — None when unknown).
        Duplicates (same list generated twice) are ignored.
        Returns rows written."""
        if not rows:
            return 0
        data = []
        for row in rows:
            payout = (int(row[5]) if len(row) > 5 and row[5] is not None
                      else None)
            data.append((normalize_asset_name(row[0]), row[1], row[2],
                         int(row[3]), int(row[4]), payout))
        if self.backend == "postgres":
            sql = ("INSERT INTO fs_generated (gen_date, asset, minute, "
                   "direction, days, threshold, payout) "
                   "VALUES (?, ?, ?, ?, ?, ?, ?) "
                   "ON CONFLICT (gen_date, asset, minute, direction, days, "
                   "threshold) DO NOTHING")
        else:
            sql = ("INSERT OR IGNORE INTO fs_generated (gen_date, asset, "
                   "minute, direction, days, threshold, payout) "
                   "VALUES (?, ?, ?, ?, ?, ?, ?)")
        data = [(gen_date,) + r for r in data]
        cur = self._executemany(sql, data)
        return (cur.rowcount if cur.rowcount is not None and cur.rowcount >= 0
                else len(data))

    def get_unverified_fs(self, gen_date):
        """[(asset, minute, direction, days, threshold)] generated
        on gen_date and not yet morning-verified."""
        cur = self._execute(
            "SELECT asset, minute, direction, days, threshold "
            "FROM fs_generated WHERE gen_date = ? AND verified = 0",
            (gen_date,))
        return [(r[0], r[1], r[2], int(r[3]), int(r[4]))
                for r in cur.fetchall()]

    def mark_fs_verified(self, gen_date, keys):
        """Mark fs_generated rows verified (keys are the full
        (asset, minute, direction, days, threshold) tuples)."""
        if not keys:
            return 0
        data = [(gen_date, a, m, d, days, pct)
                for a, m, d, days, pct in keys]
        cur = self._executemany(
            "UPDATE fs_generated SET verified = 1 WHERE gen_date = ? "
            "AND asset = ? AND minute = ? AND direction = ? "
            "AND days = ? AND threshold = ?",
            data)
        return (cur.rowcount if cur.rowcount is not None and cur.rowcount >= 0
                else len(data))

    def record_auto_live_sent(self, sent_date, asset, minute, direction,
                              payout=None):
        """Record one sent Auto Live signal for the morning
        verifier. Duplicates (same signal sent to several users /
        channels) are ignored — one row per signal. `payout` is
        the live payout % at send time (Fix 77 — None when
        unknown)."""
        if self.backend == "postgres":
            sql = ("INSERT INTO auto_live_sent (sent_date, asset, minute, "
                   "direction, payout) VALUES (?, ?, ?, ?, ?) "
                   "ON CONFLICT (sent_date, asset, minute, direction) "
                   "DO NOTHING")
        else:
            sql = ("INSERT OR IGNORE INTO auto_live_sent (sent_date, asset, "
                   "minute, direction, payout) VALUES (?, ?, ?, ?, ?)")
        cur = self._execute(
            sql, (sent_date, normalize_asset_name(asset), minute, direction,
                  (int(payout) if payout is not None else None)))
        return (cur.rowcount if cur.rowcount is not None and cur.rowcount >= 0
                else 1)

    def record_auto_live_shadow(self, sent_date, asset, minute, direction,
                                score, min_wr, would_block):
        """Fix 89 (2026-12-05): record one SHADOW-MODE learned-score
        gate check for a signal the 4 checks already passed.
        Duplicates (same signal checked twice) are ignored — one
        row per signal. `score` is None when no learned row exists
        for the slot (fail-open, never blocks); `would_block` is 1
        only when a stored score is below min_wr. The outcome is
        NOT verified here — the morning verifier checks
        auto_live_sent, and this table joins to it on
        (sent_date, asset, minute, direction)."""
        if self.backend == "postgres":
            sql = ("INSERT INTO auto_live_shadow (sent_date, asset, minute, "
                   "direction, score, min_wr, would_block) "
                   "VALUES (?, ?, ?, ?, ?, ?, ?) "
                   "ON CONFLICT (sent_date, asset, minute, direction) "
                   "DO NOTHING")
        else:
            sql = ("INSERT OR IGNORE INTO auto_live_shadow (sent_date, asset, "
                   "minute, direction, score, min_wr, would_block) "
                   "VALUES (?, ?, ?, ?, ?, ?, ?)")
        cur = self._execute(
            sql, (sent_date, normalize_asset_name(asset), minute, direction,
                  (float(score) if score is not None else None),
                  float(min_wr), 1 if would_block else 0))
        return (cur.rowcount if cur.rowcount is not None and cur.rowcount >= 0
                else 1)

    def get_unverified_auto_live(self, sent_date):
        """[(asset, minute, direction)] sent on sent_date and not
        yet morning-verified."""
        cur = self._execute(
            "SELECT asset, minute, direction FROM auto_live_sent "
            "WHERE sent_date = ? AND verified = 0",
            (sent_date,))
        return [(r[0], r[1], r[2]) for r in cur.fetchall()]

    def mark_auto_live_verified(self, sent_date, keys):
        """Mark auto_live_sent rows verified (keys are
        (asset, minute, direction) tuples)."""
        if not keys:
            return 0
        data = [(sent_date, a, m, d) for a, m, d in keys]
        cur = self._executemany(
            "UPDATE auto_live_sent SET verified = 1 WHERE sent_date = ? "
            "AND asset = ? AND minute = ? AND direction = ?",
            data)
        return (cur.rowcount if cur.rowcount is not None and cur.rowcount >= 0
                else len(data))

    def store_checker_backtest_checked(self, check_date, rows):
        """Fix 76: record Checker / Backtest Lab checked signals
        for the morning verifier. Rows are (asset, minute,
        direction, source, m1_win, mtg1_win) — source is
        'checker' (outcome known: m1_win 1/0, mtg1_win 1/0/None)
        or 'backtest' (pending: both None, the worker verifies
        them against the candles of check_date) — with an
        optional 7th element, the payout % recorded at check
        time (Fix 77 — None when unknown). Duplicates
        (the same signal checked twice) are ignored. Returns
        rows written."""
        if not rows:
            return 0
        data = []
        for row in rows:
            payout = (int(row[6]) if len(row) > 6 and row[6] is not None
                      else None)
            data.append((normalize_asset_name(row[0]), row[1], row[2],
                         row[3], row[4], row[5], payout))
        if self.backend == "postgres":
            sql = ("INSERT INTO checker_backtest_checked (check_date, "
                   "asset, minute, direction, source, m1_win, mtg1_win, "
                   "payout) VALUES (?, ?, ?, ?, ?, ?, ?, ?) "
                   "ON CONFLICT (check_date, asset, minute, direction, "
                   "source) DO NOTHING")
        else:
            sql = ("INSERT OR IGNORE INTO checker_backtest_checked "
                   "(check_date, asset, minute, direction, source, "
                   "m1_win, mtg1_win, payout) "
                   "VALUES (?, ?, ?, ?, ?, ?, ?, ?)")
        data = [(check_date,) + r for r in data]
        cur = self._executemany(sql, data)
        return (cur.rowcount if cur.rowcount is not None and cur.rowcount >= 0
                else len(data))

    def get_unverified_checker_backtest(self):
        """Fix 76: [(check_date, asset, minute, direction, source,
        m1_win, mtg1_win)] not yet morning-verified, oldest
        first. Checker rows carry their outcome already;
        backtest rows carry NULLs until the worker verifies
        them against the candles."""
        cur = self._execute(
            "SELECT check_date, asset, minute, direction, source, "
            "m1_win, mtg1_win FROM checker_backtest_checked "
            "WHERE verified = 0 ORDER BY check_date, asset, minute")
        return [(r[0], r[1], r[2], r[3], r[4],
                 (int(r[5]) if r[5] is not None else None),
                 (int(r[6]) if r[6] is not None else None))
                for r in cur.fetchall()]

    def mark_checker_backtest_verified(self, keys):
        """Fix 76: mark checker_backtest_checked rows verified
        (keys are the full (check_date, asset, minute, direction,
        source) tuples)."""
        if not keys:
            return 0
        cur = self._executemany(
            "UPDATE checker_backtest_checked SET verified = 1 "
            "WHERE check_date = ? AND asset = ? AND minute = ? "
            "AND direction = ? AND source = ?",
            list(keys))
        return (cur.rowcount if cur.rowcount is not None and cur.rowcount >= 0
                else len(keys))

    def get_stored_payouts(self, check_date, source):
        """Fix 77: {(asset, minute, direction): payout} recorded
        for one (check_date, source) — the SHOW PAYOUT lookup.
        Payout is None when the signal was recorded without one
        (pre-Fix-77 rows, or an asset with no payout snapshot).
        A missing `payout` column (a DB created before this fix
        whose migration has not run yet) returns {} instead of
        raising — the caller then shows —, never a fake number."""
        try:
            cur = self._execute(
                "SELECT asset, minute, direction, payout "
                "FROM checker_backtest_checked "
                "WHERE check_date = ? AND source = ?",
                (check_date, source))
            return {(r[0], r[1], r[2]):
                    (int(r[3]) if r[3] is not None else None)
                    for r in cur.fetchall()}
        except Exception:
            return {}

    def delete_old_candles(self, cutoff_utc_iso):
        """Delete candles older than the cutoff (Fix 71: the DB
        keeps only the recent 60 days). Returns rows deleted.
        Deletes by AGE only — win and loss candles are deleted
        alike when old, and NOTHING inside 60 days is touched,
        so win% can never be faked by deleting losses."""
        cur = self._execute(
            "DELETE FROM candles WHERE ts < ?", (cutoff_utc_iso,))
        return cur.rowcount if cur.rowcount is not None else 0

    def prune_old_generated(self, cutoff_date):
        """Delete fs_generated / auto_live_sent /
        checker_backtest_checked rows older than the cutoff
        Dhaka date (their candles are gone too, so they can
        never be verified). Returns rows deleted."""
        total = 0
        for table, col in (("fs_generated", "gen_date"),
                           ("auto_live_sent", "sent_date"),
                           ("checker_backtest_checked", "check_date")):
            cur = self._execute(
                f"DELETE FROM {table} WHERE {col} < ?", (cutoff_date,))
            total += cur.rowcount if cur.rowcount is not None else 0
        return total

    def _invalidate_assets_cache(self):
        """Drop this DB's get_assets() cache entry (Fix 45). Called
        when new candles land, so a new asset appears at once."""
        key = (self.database_url, str(self.sqlite_path))
        with _ASSETS_CACHE_LOCK:
            _ASSETS_CACHE.pop(key, None)

    def get_assets(self):
        """Assets with candles, sorted. Fix 45: cached per database
        for 60 s (see _ASSETS_CACHE) — the DISTINCT scan is ~0.1 s
        and this is called on every picker render and FS run."""
        key = (self.database_url, str(self.sqlite_path))
        now = time.monotonic()
        with _ASSETS_CACHE_LOCK:
            entry = _ASSETS_CACHE.get(key)
            if entry is not None and now - entry[0] < _ASSETS_CACHE_TTL:
                return list(entry[1])
        cur = self._execute("SELECT DISTINCT asset FROM candles ORDER BY asset")
        assets = [row[0] for row in cur.fetchall()]
        with _ASSETS_CACHE_LOCK:
            _ASSETS_CACHE[key] = (now, assets)
        return list(assets)

    def get_dates(self, asset=None):
        """Dhaka dates (full day) that have candles, sorted.
        A candle belongs to the Dhaka date of its Dhaka wall-clock time
        (UTC ts + 6h).

        Fix 28: SQL DISTINCT on the Dhaka date instead of fetching
        EVERY timestamp and converting it in Python (the old code
        took ~13 s on 864k rows just to answer "which 10 dates").
        Same return values; the SQL is backend-conditional so it
        works on both Postgres and SQLite.
        """
        if self.backend == "postgres":
            sql = "SELECT DISTINCT DATE(ts + INTERVAL '6 hours') FROM candles"
        else:
            sql = "SELECT DISTINCT date(ts, '+6 hours') FROM candles"
        params = ()
        if asset:
            asset = normalize_asset_name(asset)
            sql += " WHERE asset = ?"
            params = (asset,)
        sql += " ORDER BY 1"
        cur = self._execute(sql, params)
        return [str(row[0]) for row in cur.fetchall()]

    def recent_completed_dates(self, n_days, today=None):
        """The most recent `n_days` COMPLETED Dhaka dates with any
        candles, oldest first.

        Fix 43 (load test, 2026-11-30): the multi-asset FS path
        called get_dates() (no asset) on EVERY generation — a
        full-table DISTINCT scan (~0.94 s on 1.4M rows) just to
        learn the last few dates. This probes backwards from
        yesterday with has_date() (indexed LIMIT 1, ~1 ms each)
        instead. Same result as
        `[d for d in get_dates() if d < today][-n_days:]` when
        completed days exist; when none do (only today has data
        yet) it falls back to today, matching the old
        `or all_dates` fallback. `today` is a 'YYYY-MM-DD' Dhaka
        date (defaults to today)."""
        from datetime import date as _date
        if today is None:
            today = datetime.now(DHAKA).strftime("%Y-%m-%d")
        today_d = _date.fromisoformat(today)
        out = []
        d = today_d - timedelta(days=1)
        # The DB holds ~10 days; 40 days of lookback covers gap
        # days and a slow backfill without an unbounded loop.
        for _ in range(40):
            if len(out) >= n_days:
                break
            ds = d.isoformat()
            if self.has_date(ds):
                out.append(ds)
            d -= timedelta(days=1)
        if not out:
            if self.has_date(today):
                return [today]
            return []
        out.reverse()
        return out

    def has_date(self, date_str):
        """True when ANY candle exists on one FULL Dhaka date.
        A single range probe (LIMIT 1) — NOT the full-table scan
        get_dates() does. The CHECKER date step used get_dates()
        (no asset) and fetched every candle's timestamp (~1M rows)
        just to answer "does this date exist", which is why the
        next prompt took so long to appear (the owner, 2026-11-29)."""
        start, end = dhaka_date_range_utc(date_str)
        cur = self._execute(
            "SELECT 1 FROM candles WHERE ts >= ? AND ts < ? LIMIT 1",
            (utc_iso(start), utc_iso(end)))
        return cur.fetchone() is not None

    def count_total(self):
        cur = self._execute("SELECT COUNT(*) FROM candles")
        return cur.fetchone()[0]

    def count_by_asset(self):
        cur = self._execute(
            "SELECT asset, COUNT(*) FROM candles GROUP BY asset ORDER BY asset")
        return {row[0]: row[1] for row in cur.fetchall()}

    def daily_counts(self):
        """{date_str: {asset: count}} for the Dhaka dates in the DB.
        Built in Python from the ts values so the SQL stays identical
        on both backends."""
        cur = self._execute("SELECT asset, ts FROM candles ORDER BY ts")
        out = {}
        for asset, ts in cur.fetchall():
            d = _dhaka_str_from_utc_iso(_to_iso(ts))[:10]
            out.setdefault(d, {}).setdefault(asset, 0)
            out[d][asset] += 1
        return out

    def today_coverage(self, now=None):
        """Candles stored for today (Dhaka) from 00:00 up to now.
        Returns (count, today_date_str)."""
        now = now or datetime.now(DHAKA)
        today = now.strftime("%Y-%m-%d")
        start, _ = dhaka_date_range_utc(today)
        cur = self._execute(
            "SELECT COUNT(*) FROM candles WHERE ts >= ? AND ts < ?",
            (utc_iso(start), utc_iso(now.astimezone(UTC))))
        return cur.fetchone()[0], today

    # -- collector state ----------------------------------------------
    def get_state(self, key, default=None):
        cur = self._execute(
            "SELECT value FROM collector_state WHERE key = ?", (key,))
        row = cur.fetchone()
        return row[0] if row else default

    def set_state(self, key, value):
        if self.backend == "postgres":
            self._execute(
                "INSERT INTO collector_state (key, value) VALUES (?, ?) "
                "ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value",
                (key, str(value)))
        else:
            self._execute(
                "INSERT OR REPLACE INTO collector_state (key, value) VALUES (?, ?)",
                (key, str(value)))


# Module-level singleton (one DB per process, like database.py).
_DB = None


def get_candle_db():
    global _DB
    if _DB is None:
        _DB = CandleDB().init()
    return _DB


def reset_candle_db():
    """Tests only: drop the singleton so a fresh DB is built."""
    global _DB
    if _DB is not None:
        _DB.close()
    _DB = None
