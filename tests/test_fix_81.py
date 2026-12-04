"""Fix 81 — move heavy DB work off the event loop + cache status counts
(the owner, 2026-12-04 06:47: /start took ~1 min — Bot Status Refresh
ran COUNT(*) + GROUP BY + DISTINCT over ~4M candles SYNCHRONOUSLY on
the event loop, blocking ALL handlers; /start + every button also do
sync DB calls on the same single loop thread).

Run: .venv-test/bin/python tests/test_fix_81.py

(a) status aggregation runs off-loop — a probe task keeps advancing
    while a slow (0.8 s sync) aggregation runs, and the rendered
    status text matches the DB (real aggregation, correct totals).
(b) cached counts used — a second Refresh within the 60 s TTL does
    not re-fetch; expiring the cache re-fetches once.
(c) Refresh does not full-scan when the cache is fresh — the
    count_total / count_by_asset / get_dates / today_coverage
    queries run once for the first Refresh and never again while
    the cache is fresh.
(d) Admin Dashboard 10 s loop is cheap — only the first render
    fetches (get_user_stats runs once); every 10 s cycle edits
    from the cache. A toggle flip invalidates the cache, so the
    re-render shows the new state.
(e) /start runs its DB work off-loop — a probe task keeps advancing
    while a slow (0.6 s sync) get_or_create_user runs, and the
    welcome still renders.
(f) users DB is thread-local — a worker-thread read/write sees the
    same rows as the loop thread, and swapping config.DB_PATH still
    reconnects (the old `database._CONN = None` pattern).
(g) SQL audit — the fix adds no SQL of its own; the aggregated
    queries are the pre-existing Postgres-safe ones.
(h) regression — the rendered Bot Status text is unchanged
    (same lines, same numbers as the DB).
"""
from __future__ import annotations

import asyncio
import inspect
import sys
import tempfile
import time
from datetime import datetime, timedelta
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
sys.path.insert(0, str(Path(__file__).resolve().parent))

from test_auto_live import _setup_users  # noqa: E402
from test_multiselect import (  # noqa: E402
    FakeContext,
    FakeQuery,
    FakeTextUpdate,
    _load_two_assets_two_days,
    _setup,
    _tmp_db,
)

from bot import candles_db, config, database  # noqa: E402
from bot import handlers  # noqa: E402


# ---- shared helpers -------------------------------------------------

async def _probe(counter, stop):
    """Spin on the event loop; a blocked loop cannot advance this."""
    while not stop["done"]:
        counter["n"] += 1
        await asyncio.sleep(0)


class _DashMessage:
    def __init__(self):
        self.message_id = 123
        self.chat_id = 999


class _DashQuery(FakeQuery):
    """FakeQuery whose message carries a chat_id (the dashboard
    loop edits by chat_id + message_id)."""

    def __init__(self, data="menu_admin"):
        super().__init__(data)
        self.message = _DashMessage()


class _DashBot:
    """Fake bot that records dashboard-loop edits."""

    def __init__(self):
        self.edits = []

    async def edit_message_text(self, chat_id, message_id, text,
                                reply_markup=None, parse_mode=None):
        self.edits.append(text)
        return None

    async def get_chat_member(self, chat_id, user_id):
        from test_multiselect import FakeMember
        return FakeMember()


def _buttons(query):
    kb = query.markups[-1]
    return [b for row in kb.inline_keyboard for b in row]


# ---- (a) status aggregation off-loop --------------------------------

def test_a_status_refresh_off_loop():
    """(a) A slow (0.8 s sync) aggregation runs on a worker thread:
    the probe keeps advancing while it runs, and the rendered
    text matches the DB. If the aggregation ran on the loop, the
    probe would advance ~0 times during the 0.8 s."""
    db, tmp = _tmp_db()
    _load_two_assets_two_days(db)
    restore = _setup(db)
    try:
        handlers._reset_status_cache()
        real_summary = handlers.collector.get_status_summary

        def slow_summary(db2):
            time.sleep(0.8)  # sync sleep: blocks ONLY the worker thread
            return real_summary(db2)

        handlers.collector.get_status_summary = slow_summary
        try:
            q = FakeQuery("botstatus")
            counter = {"n": 0}
            stop = {"done": False}

            async def drive():
                probe = asyncio.create_task(_probe(counter, stop))
                await handlers._run_bot_status(q)
                stop["done"] = True
                await probe

            asyncio.run(drive())
        finally:
            handlers.collector.get_status_summary = real_summary
        assert counter["n"] > 20, counter
        assert q.texts and "BOT STATUS" in q.texts[-1], q.texts
        total = db.count_total()
        assert f"{total} candles" in q.texts[-1], q.texts[-1]
        print(f"  probe advanced {counter['n']} times during the 0.8 s "
              f"aggregation; status shows {total} candles")
        print("  (a) PASS")
    finally:
        restore()
        handlers._reset_status_cache()


# ---- (b) cached counts ----------------------------------------------

def test_b_status_cache():
    """(b) Second Refresh within the 60 s TTL does not re-fetch;
    expiring the cache re-fetches exactly once."""
    db, tmp = _tmp_db()
    _load_two_assets_two_days(db)
    restore = _setup(db)
    try:
        handlers._reset_status_cache()
        calls = {"n": 0}
        real_fetch = handlers._fetch_status_summary

        def counting_fetch(url, path):
            calls["n"] += 1
            return real_fetch(url, path)

        handlers._fetch_status_summary = counting_fetch
        try:
            q = FakeQuery("botstatus")

            async def drive():
                await handlers._run_bot_status(q)
                await handlers._run_bot_status(q)
                assert calls["n"] == 1, calls  # 2nd Refresh: cached
                # Expire the cache: the next Refresh shows the stale
                # summary at once and refills in the background.
                handlers._STATUS_CACHE["at"] = time.monotonic() - 61
                await handlers._run_bot_status(q)
                await asyncio.sleep(0.3)  # let the background refill run
                assert calls["n"] == 2, calls

            asyncio.run(drive())
        finally:
            handlers._fetch_status_summary = real_fetch
        print("  2 Refreshes in TTL = 1 fetch; expired cache = 1 refill")
        print("  (b) PASS")
    finally:
        restore()
        handlers._reset_status_cache()


# ---- (c) no full-scan when the cache is fresh -----------------------

def test_c_refresh_no_full_scan_when_fresh():
    """(c) The aggregation queries run once for the first Refresh
    and never again while the cache is fresh."""
    db, tmp = _tmp_db()
    _load_two_assets_two_days(db)
    restore = _setup(db)
    try:
        handlers._reset_status_cache()
        counts = {"count_total": 0, "count_by_asset": 0,
                  "get_dates": 0, "today_coverage": 0}
        originals = {}
        for name in counts:
            originals[name] = getattr(candles_db.CandleDB, name)

            def make_wrapper(nm, orig):
                def wrapper(self, *a, **k):
                    counts[nm] += 1
                    return orig(self, *a, **k)
                return wrapper

            setattr(candles_db.CandleDB, name,
                    make_wrapper(name, originals[name]))
        try:
            q = FakeQuery("botstatus")
            asyncio.run(handlers._run_bot_status(q))
            first = dict(counts)
            assert first["count_total"] == 1, first
            assert first["count_by_asset"] == 1, first
            asyncio.run(handlers._run_bot_status(q))
            assert counts == first, (first, counts)
        finally:
            for name, orig in originals.items():
                setattr(candles_db.CandleDB, name, orig)
        print(f"  first Refresh scans: {first}; second Refresh: none")
        print("  (c) PASS")
    finally:
        restore()
        handlers._reset_status_cache()


# ---- (d) admin dashboard loop cheap + toggle invalidation -----------

def test_d_admin_dashboard_loop_cached():
    """(d) The 10 s dashboard loop edits every cycle from the
    cache — get_user_stats runs exactly once (first render)."""
    db, tmp = _tmp_db()
    _load_two_assets_two_days(db)
    restore_users = _setup_users()
    # Seed BEFORE _setup(db): it neuters get_or_create_user.
    database.get_or_create_user(111, "one")
    database.grant_premium(111, days=30)
    database.get_or_create_user(222, "two")
    old_seen = (datetime.now() - timedelta(minutes=20)).isoformat(
        timespec="seconds")
    database._execute("UPDATE users SET last_seen=? WHERE telegram_id=?",
                      (old_seen, 222))
    restore = _setup(db)
    try:
        handlers._reset_admin_dashboard_cache()
        calls = {"n": 0}
        real_stats = database.get_user_stats

        def counting_stats():
            calls["n"] += 1
            return real_stats()

        database.get_user_stats = counting_stats
        old_interval = handlers._ADMIN_DASH_INTERVAL_SECONDS
        old_runs = handlers._ADMIN_DASH_MAX_RUNS
        handlers._ADMIN_DASH_INTERVAL_SECONDS = 0.05
        handlers._ADMIN_DASH_MAX_RUNS = 4
        try:
            ctx = FakeContext()
            ctx.bot = _DashBot()
            q = _DashQuery("menu_admin")

            async def drive():
                await handlers._run_admin_dashboard(q, ctx, 999)
                await asyncio.sleep(0.4)  # ~4 loop cycles at 0.05 s
                handlers._cancel_admin_dash(999)
                await asyncio.sleep(0.05)

            asyncio.run(drive())
            assert len(ctx.bot.edits) >= 3, len(ctx.bot.edits)
            assert all("ADMIN DASHBOARD" in t for t in ctx.bot.edits)
            assert calls["n"] == 1, calls
            btns = _buttons(q)
            assert any(b.text == "Total Users: 2" for b in btns), btns
            assert any(b.text == "Online Now: 1" for b in btns), btns
        finally:
            handlers._ADMIN_DASH_INTERVAL_SECONDS = old_interval
            handlers._ADMIN_DASH_MAX_RUNS = old_runs
            database.get_user_stats = real_stats
        print(f"  {len(ctx.bot.edits)} loop edits, get_user_stats "
              f"called {calls['n']} time")
        print("  (d) PASS")
    finally:
        restore_users()
        restore()
        handlers._reset_admin_dashboard_cache()


def test_d2_admin_toggle_invalidates_cache():
    """(d2) Flipping a switch + invalidating the cache makes the
    next render re-fetch and show the new state."""
    db, tmp = _tmp_db()
    restore_users = _setup_users()
    # Seed BEFORE _setup(db): it neuters get_or_create_user.
    database.get_or_create_user(111, "one")
    restore = _setup(db)
    try:
        handlers._reset_admin_dashboard_cache()
        calls = {"n": 0}
        real_stats = database.get_user_stats

        def counting_stats():
            calls["n"] += 1
            return real_stats()

        database.get_user_stats = counting_stats
        try:
            async def drive():
                p1 = await handlers._get_admin_dashboard_cached()
                assert calls["n"] == 1, calls
                p2 = await handlers._get_admin_dashboard_cached()
                assert calls["n"] == 1, calls  # cached
                assert p1["free_on"] is True
                db.set_state(handlers._BOT_ON_FREE_KEY, "0")
                handlers._invalidate_admin_dashboard_cache()
                p3 = await handlers._get_admin_dashboard_cached()
                assert calls["n"] == 2, calls  # re-fetched
                assert p3["free_on"] is False, p3
                kb = handlers._admin_dashboard_keyboard(
                    p3["stats"], p3["free_on"], p3["premium_on"],
                    p3["learn_on"])
                texts = [b.text for row in kb.inline_keyboard
                         for b in row]
                assert ("Bot ON for Free Users: OFF" in texts), texts

            asyncio.run(drive())
        finally:
            database.get_user_stats = real_stats
        print("  cached payload reused, then re-fetched after "
              "invalidation and shows Free OFF")
        print("  (d2) PASS")
    finally:
        restore_users()
        restore()
        handlers._reset_admin_dashboard_cache()


# ---- (e) /start off-loop --------------------------------------------

def test_e_start_off_loop():
    """(e) /start's DB work runs off-loop: the probe keeps
    advancing while a slow (0.6 s sync) get_or_create_user runs
    (twice — set_menu_started_at + the direct call — plus the
    tier check), and the welcome still renders."""
    db, tmp = _tmp_db()
    restore_users = _setup_users()
    import bot.candles_db as candles_db_mod
    real_get_db = candles_db_mod.get_candle_db
    candles_db_mod.get_candle_db = lambda: db
    old_mode = config.DATA_MODE
    config.DATA_MODE = "db"
    old_admins = config.ADMIN_USER_IDS
    config.ADMIN_USER_IDS = {12345}  # FakeUser 999 is NOT admin
    try:
        real_goc = database.get_or_create_user

        def slow_goc(telegram_id, username=""):
            time.sleep(0.6)  # sync sleep: must run off-loop
            return real_goc(telegram_id, username)

        database.get_or_create_user = slow_goc
        try:
            ctx = FakeContext()
            upd = FakeTextUpdate("/start")
            counter = {"n": 0}
            stop = {"done": False}

            async def drive():
                probe = asyncio.create_task(_probe(counter, stop))
                await handlers.start(upd, ctx)
                stop["done"] = True
                await probe

            asyncio.run(drive())
            assert counter["n"] > 20, counter
            welcome = upd.message.texts[-1]
            assert "BLUE FISH PRIME" in welcome, welcome
            assert "Contact for more" in welcome, welcome
        finally:
            database.get_or_create_user = real_goc
        print(f"  probe advanced {counter['n']} times during ~1.8 s "
              f"of sync DB work in /start")
        print("  (e) PASS")
    finally:
        config.ADMIN_USER_IDS = old_admins
        config.DATA_MODE = old_mode
        candles_db_mod.get_candle_db = real_get_db
        restore_users()


# ---- (f) users DB thread-local --------------------------------------

def test_f_users_db_thread_local():
    """(f) A worker-thread read/write sees the same rows as the
    loop thread (same SQLite file, own connection per thread),
    and swapping config.DB_PATH still reconnects."""
    restore_users = _setup_users()
    try:
        database.get_or_create_user(777, "worker")

        async def drive():
            u = await asyncio.to_thread(database.get_or_create_user, 777)
            assert u["telegram_id"] == 777
            database.grant_premium(777, days=5)
            premium = await asyncio.to_thread(database.is_premium, 777)
            assert premium is True
            bal = await asyncio.to_thread(database.get_coin_balance, 777)
            assert bal == 0

        asyncio.run(drive())
        old_path = config.DB_PATH
        config.DB_PATH = Path(tempfile.mkdtemp()) / "users2.db"
        database._CONN = None  # the old reset pattern (now a no-op)
        assert database.is_premium(777) is False  # fresh DB, no user
        config.DB_PATH = old_path
        database._CONN = None
        assert database.is_premium(777) is True  # back to the first DB
        print("  worker thread sees loop-thread rows; config swap "
              "still reconnects")
        print("  (f) PASS")
    finally:
        restore_users()


# ---- (g) SQL audit ---------------------------------------------------

def test_g_sql_audit():
    """(g) The fix adds no SQL of its own; the aggregated queries
    are the pre-existing Postgres-safe ones (no bare SUM(boolean)
    — Fix 62 audited the same SQL)."""
    for fn in (handlers._fetch_status_summary,
               handlers._fetch_admin_dashboard,
               handlers._get_status_summary_cached,
               handlers._get_admin_dashboard_cached,
               handlers._bot_on_for_sync):
        src = inspect.getsource(fn)
        assert "SELECT" not in src and "INSERT" not in src, fn.__name__
        assert "SUM(" not in src, fn.__name__
    for name in ("count_total", "count_by_asset", "get_dates",
                 "today_coverage"):
        src = inspect.getsource(getattr(candles_db.CandleDB, name))
        assert "SUM(" not in src, name
    print("  no new SQL; aggregated queries unchanged and "
          "Postgres-safe")
    print("  (g) PASS")


# ---- (h) status text regression --------------------------------------

def test_h_status_text_unchanged():
    """(h) The rendered Bot Status text is unchanged — same lines,
    same numbers as the DB."""
    db, tmp = _tmp_db()
    _load_two_assets_two_days(db)
    db.set_state("last_collection", "2026-12-04 00:00:00")
    db.set_state("quotex_last_login", "2026-12-04 00:00:00")
    restore = _setup(db)
    try:
        handlers._reset_status_cache()
        q = FakeQuery("botstatus")
        asyncio.run(handlers._run_bot_status(q))
        text = q.texts[-1]
        total = db.count_total()
        assert f"SQLite — {total} candles" in text, text
        assert "BTCUSD-OTC: 2880" in text, text
        assert "ETHUSD-OTC: 2880" in text, text
        assert "USDMXN-OTC: 2880" in text, text
        assert "Mode: Render / Database" in text, text
        assert "Days in DB: 2026-11-20, 2026-11-21" in text, text
        assert "Learning: not run yet" in text, text
        assert "Stopped: none" in text, text
        assert "Resumed: none" in text, text
        assert "Live stream: not running" in text, text
        assert "Last collection: 2026-12-04 06:00:00" in text, text
        assert "00:00-now: 0 candles" in text, text
        print(f"  status text matches DB ({total} candles, per-asset "
              f"2880 each, Dhaka times converted)")
        print("  (h) PASS")
    finally:
        restore()
        handlers._reset_status_cache()


def main():
    tests = [
        ("(a) status aggregation off-loop", test_a_status_refresh_off_loop),
        ("(b) cached counts", test_b_status_cache),
        ("(c) no full-scan when cache fresh",
         test_c_refresh_no_full_scan_when_fresh),
        ("(d) admin dashboard loop cached",
         test_d_admin_dashboard_loop_cached),
        ("(d2) toggle invalidates cache",
         test_d2_admin_toggle_invalidates_cache),
        ("(e) /start off-loop", test_e_start_off_loop),
        ("(f) users DB thread-local", test_f_users_db_thread_local),
        ("(g) SQL audit", test_g_sql_audit),
        ("(h) status text regression", test_h_status_text_unchanged),
    ]
    failed = 0
    for name, fn in tests:
        print(f"Fix 81 {name} ...")
        try:
            fn()
        except AssertionError as exc:
            failed += 1
            print(f"  FAIL: {exc}")
    print(f"\nFix 81: {len(tests) - failed}/{len(tests)} passed")
    return 1 if failed else 0


if __name__ == "__main__":
    raise SystemExit(main())
