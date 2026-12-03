"""Fix 73 — every button from signal generator to Auto Live Signal
answers immediately, no delay (the owner, 2026-12-03 15:30), plus
the global error handler (15:32) and the Auto Live per-destination
result / summary separation (15:36).

Run: .venv-test/bin/python tests/test_fix_73.py

(a) every in-scope callback handler answers the callback query
    BEFORE any heavy work starts (answer first in the order log).
(b) a mode / asset / days / % tap renders the next screen at once —
    with a fresh asset cache NO fetch runs at tap time; a stale
    cache renders from the stale list and refills in the back-
    ground; only the very first click (empty cache) waits for one
    off-loop fetch.
(c) the event loop is not blocked while a generation runs — a
    second callback is answered and rendered while FS generation
    is still running in its worker thread.
(d) regression: FS picker -> Generate produces the same signals
    as the engine run directly; the Auto Live ON/OFF toggle
    still flips.
(e) no handler in the audited flows performs a sync DB call on
    the event loop before answering.
(f) error handler: a TimedOut logs ONE clean WARNING line (no
    traceback); an unexpected exception still logs ERROR with
    traceback; the handler is registered on the Application.
(g) channel separation: a channel gets ONLY the results of the
    signals that went to THAT channel (recorded at send time);
    each destination's summary holds ONLY its own signals.
"""
from __future__ import annotations

import asyncio
import inspect
import logging
import sys
import threading
import time
from datetime import datetime
from pathlib import Path
from types import SimpleNamespace

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
sys.path.insert(0, str(Path(__file__).resolve().parent))

import main as main_mod  # noqa: E402
from test_auto_live import (  # noqa: E402
    FakeBot as _ALFakeBot,
    _FakeClock,
    _now_fn,
    _setup_candles as _setup_candles_al,
    _setup_users as _setup_users_al,
    _tmp_candle_db,
)
from test_fix_61 import _parse_code_lines, _run_mode  # noqa: E402
from test_fix_71 import _OrderQuery, _drive_pump, _reset_fs_cache  # noqa: E402
from test_multiselect import (  # noqa: E402
    FakeContext,
    _drive,
    _load_two_assets_two_days,
    _send_text,
    _tmp_db,
)
from tests.synthetic_data import make_day, to_raw  # noqa: E402

from bot import auto_live, candles_db, config, database  # noqa: E402
from bot import handlers  # noqa: E402
from bot.collector import rows_from_raw  # noqa: E402
from telegram.error import TimedOut  # noqa: E402

ADMIN = 123
CH1 = "-100111"
CH2 = "-100222"


# ---- (a) every in-scope button answers first --------------------

def _tap(ctx, data):
    """Drive one callback tap and assert it was answered first."""
    q = _OrderQuery(data)
    _drive(ctx, q, data)
    assert q.order and q.order[0] == "answer", (data, q.order)
    return q


def _load_real_asset(db):
    """One day of a non-OTC asset, so the REAL MARKET picker has
    something to show (OTC-only data renders its empty state)."""
    day = make_day("EURUSD", "2026-11-20", seed=42)
    db.insert_candles("EURUSD", rows_from_raw(to_raw(day)))


def test_a_all_buttons_answer_first():
    """(a) Each audited callback is answered before any edit /
    heavy work: the 4 FS mode buttons, the asset toggle, the
    days picker, the checker / backtest / formatter / market /
    payouts entries, the Auto Live dashboard + toggle + channel
    picker, and Back to Menu."""
    db, tmp = _tmp_db()
    _load_two_assets_two_days(db)
    _load_real_asset(db)
    restore_users = _setup_users_al()
    restore = _setup_candles_al(db)
    try:
        assets = db.get_assets()
        _reset_fs_cache(list(assets), age=0.0)  # fresh cache
        # 4 FS mode buttons: answer first + next screen appears.
        cases = [
            ("fs_mode_OTC FS", "CHOOSE ASSET"),
            ("fs_mode_REAL", "CHOOSE ASSET"),
            ("fs_mode_BLACKOUT FS", "Which market"),
            ("fs_mode_WHITEOUT FS", "Which market"),
        ]
        for data, want in cases:
            ctx = FakeContext()
            q = _tap(ctx, data)
            assert q.texts and want in q.texts[-1], (data, q.texts)
        # Asset toggle -> Next -> days picker: answer first at
        # every step, the % prompt follows (flow flips).
        ctx = FakeContext()
        q = _tap(ctx, "fs_mode_OTC FS")
        q = _tap(ctx, "fs_asset_BTCUSD_otc")
        assert "Selected: 1" in q.texts[-1], q.texts[-1]
        q = _tap(ctx, "fs_next")
        assert "How many days" in q.texts[-1], q.texts[-1]
        q = _tap(ctx, "fs_days_2")
        assert ctx.user_data.get("flow") == "futures_pct", ctx.user_data
        # Analysis picker toggle: answer first, selection renders.
        ctx = FakeContext()
        q = _tap(ctx, "menu_counter")
        q = _tap(ctx, "an_asset_counter_ETHUSD_otc")
        assert "Selected: 1" in q.texts[-1], q.texts[-1]
        # Entry buttons of the other flows: answer first + a
        # screen renders (no heavy work before the answer).
        for data in ("menu_checker", "menu_backtest", "menu_formatter",
                     "menu_market", "menu_payouts"):
            ctx = FakeContext()
            q = _tap(ctx, data)
            assert q.texts, (data, "no screen rendered")
        # Checker mode choice + Backtest mode choice.
        ctx = FakeContext()
        _tap(ctx, "menu_checker")
        _tap(ctx, "checker_mtg_1")
        ctx = FakeContext()
        _tap(ctx, "menu_backtest")
        _tap(ctx, "backtest_mode_OTC")
        # Auto Live dashboard, toggle, channel picker, Back.
        ctx = FakeContext()
        q = _tap(ctx, "menu_autolive")
        assert q.texts, "no Auto Live dashboard rendered"
        _tap(ctx, "autolive_toggle")
        _tap(ctx, "autolive_channels")
        q = _tap(ctx, "menu_main")
        assert q.texts, "no main menu rendered"
        # Refresh: after a Candle Scan run, the Refresh tap is
        # answered before the scan re-runs.
        ctx = FakeContext()
        _tap(ctx, "menu_counter")
        _tap(ctx, "an_asset_counter_ETHUSD_otc")
        q = _tap(ctx, "an_next_counter")
        assert "CANDLE SCAN" in q.texts[-1], q.texts[-1]
        q2 = _tap(ctx, "refresh")
        assert "CANDLE SCAN" in q2.texts[-1], q2.texts[-1]
    finally:
        restore()
        restore_users()
        _reset_fs_cache(None)
    print("PASS (a) all audited buttons answer before any heavy work")


# ---- (b) picker renders without a heavy fetch -------------------

def test_b_picker_no_fetch_on_fresh_cache():
    """(b) Fresh cache: a mode tap runs NO asset fetch at all.
    Stale cache: the picker renders from the stale list at once
    and the refresh refills in the background (no tap waits)."""
    db, tmp = _tmp_db()
    _load_two_assets_two_days(db)
    restore_users = _setup_users_al()
    restore = _setup_candles_al(db)
    try:
        assets = db.get_assets()
        calls = []

        real_fetch = handlers._fetch_fs_assets

        def _counting_fetch(*a, **k):
            calls.append(1)
            return real_fetch(*a, **k)

        handlers._fetch_fs_assets = _counting_fetch
        try:
            _reset_fs_cache(list(assets), age=0.0)  # fresh
            ctx = FakeContext()
            q = _OrderQuery("fs_mode_OTC FS")
            _drive(ctx, q, "fs_mode_OTC FS")
            assert calls == [], f"fresh cache fetched {len(calls)}x"
            assert "CHOOSE ASSET" in q.texts[-1], q.texts[-1]
            # Stale cache: renders at once from the stale list.
            _reset_fs_cache(list(assets), age=120.0)
            ctx = FakeContext()
            q = _OrderQuery("fs_mode_OTC FS")
            asyncio.run(_drive_pump(ctx, q, "fs_mode_OTC FS"))
            assert q.order[0] == "answer", q.order
            assert "CHOOSE ASSET" in q.texts[-1], q.texts[-1]
            # The background refresh refilled the cache.
            assert handlers._FS_ASSETS_CACHE["assets"] is not None
            assert (time.monotonic()
                    - handlers._FS_ASSETS_CACHE["at"] < 60.0)
        finally:
            handlers._fetch_fs_assets = real_fetch
    finally:
        restore()
        restore_users()
        _reset_fs_cache(None)
    print("PASS (b) picker renders with no fetch on a fresh cache, "
          "stale cache renders + refills in the background")


# ---- (c) loop stays free during generation ----------------------

async def _run_c_loop_free():
    """(c) While FS generation is stuck in a slow stats query
    (1.5 s, worker thread), a second callback — an analysis
    picker toggle — is answered and rendered BEFORE the
    generation finishes."""
    db, tmp = _tmp_db()
    _load_two_assets_two_days(db)
    restore_users = _setup_users_al()
    restore = _setup_candles_al(db)
    real_stats = candles_db.CandleDB.get_minute_stats
    try:
        assets = db.get_assets()
        _reset_fs_cache(list(assets), age=0.0)

        def _slow_stats(self, *a, **k):
            time.sleep(1.5)  # slow SQL, on the worker thread only
            return real_stats(self, *a, **k)

        candles_db.CandleDB.get_minute_stats = _slow_stats
        ctx = FakeContext()
        ctx.user_data.update({
            "fs_mode": "OTC FS", "fs_asset": ["BTCUSD_otc"],
            "fs_days": 2, "fs_pct": 80})
        from test_multiselect import FakeUpdate as _FU
        q = _OrderQuery("fs_time_09:00-10:59")
        gen = asyncio.create_task(handlers.menu_callback(_FU(q), ctx))
        await asyncio.sleep(0.3)  # generation started, in the query
        assert not gen.done(), "generation finished too fast to test"
        # Second user opens the analysis picker and taps a toggle
        # WHILE the generation runs — both taps must answer first.
        ctx2 = FakeContext()
        q2 = _OrderQuery("menu_counter")
        await handlers.menu_callback(_FU(q2), ctx2)
        assert q2.order[0] == "answer", q2.order
        q2b = _OrderQuery("an_asset_counter_ETHUSD_otc")
        await handlers.menu_callback(_FU(q2b), ctx2)
        assert q2b.order[0] == "answer", q2b.order
        assert "Selected: 1" in q2b.texts[-1], q2b.texts[-1]
        assert not gen.done(), \
            "generation finished before the toggle completed"
        await gen  # must complete cleanly afterwards
        assert q.texts, "no result rendered"
        assert ("FUTURE SIGNALS" in q.texts[-1]
                or "No signals found" in q.texts[-1]), q.texts[-1]
    finally:
        candles_db.CandleDB.get_minute_stats = real_stats
        restore()
        restore_users()
        _reset_fs_cache(None)


def test_c_loop_free_during_generation():
    asyncio.run(_run_c_loop_free())
    print("PASS (c) second callback answered + rendered while "
          "generation still runs in its worker thread")


# ---- (d) regression: same signals, toggle still works -----------

def test_d_fs_flow_matches_engine_and_toggle_works():
    """(d) The full picker flow (mode -> asset -> days -> typed %
    -> time) produces EXACTLY the signals the engine returns
    directly on the same DB; and the Auto Live ON/OFF toggle
    still flips the subscription."""
    db, tmp = _tmp_db()
    _load_two_assets_two_days(db)
    restore_users = _setup_users_al()
    restore = _setup_candles_al(db)
    try:
        assets = db.get_assets()
        _reset_fs_cache(list(assets), age=0.0)
        ctx = FakeContext()
        q = _tap(ctx, "fs_mode_OTC FS")
        q = _tap(ctx, "fs_asset_BTCUSD_otc")
        assert "Selected: 1" in q.texts[-1], q.texts[-1]
        q = _tap(ctx, "fs_next")
        assert "How many days" in q.texts[-1], q.texts[-1]
        q = _tap(ctx, "fs_days_2")
        assert ctx.user_data.get("flow") == "futures_pct", ctx.user_data
        _send_text(ctx, "80")
        assert ctx.user_data.get("flow") == "futures_time", ctx.user_data
        q = _tap(ctx, "fs_time_09:00-10:59")
        got = _parse_code_lines(q.texts[-1])
        # The engine on the flow's own user_data (same inputs).
        expected, _text = _run_mode(
            db, {"fs_asset": ctx.user_data["fs_asset"], "fs_days": 2,
                 "fs_mode": "OTC FS", "fs_pct": 80},
            "09:00", "10:59")
        assert expected, "fixture produced no signals — vacuous test"
        assert got == expected, (got, expected)
        # Auto Live toggle flips the subscription both ways.
        # (The toggle needs a picked market first.)
        database.set_auto_asset(999, "BTCUSD_otc")
        ctx = FakeContext()
        q = _tap(ctx, "menu_autolive")
        assert database.is_auto_subscriber(999) is False
        _tap(ctx, "autolive_toggle")
        assert database.is_auto_subscriber(999) is True
        _tap(ctx, "autolive_toggle")
        assert database.is_auto_subscriber(999) is False
    finally:
        restore()
        restore_users()
        _reset_fs_cache(None)
    print("PASS (d) picker flow produces the engine's signals; "
          "Auto Live toggle flips ON/OFF")


# ---- (e) no sync DB call on the loop before answering -----------

def test_e_no_sync_db_before_answer():
    """(e) During the audited taps, every sync DB call either
    runs off the event loop (worker thread) or AFTER the query
    was answered — none runs on the loop before the answer.
    Plus: the checker / backtest text paths run their sync work
    via asyncio.to_thread, and the pickers via the shared cache."""
    db, tmp = _tmp_db()
    _load_two_assets_two_days(db)
    restore_users = _setup_users_al()
    restore = _setup_candles_al(db)
    try:
        assets = db.get_assets()
        # Empty cache: the first tap MUST fetch once (off-loop) —
        # that fetch is the observed sync DB call below.
        _reset_fs_cache(None)
        main_ident = threading.get_ident()
        seen = []
        order_ref = {"order": []}

        def _wrap(name):
            real = getattr(candles_db.CandleDB, name)

            def _rec(self, *a, **k):
                seen.append((name, threading.get_ident() == main_ident,
                             "answer" in order_ref["order"]))
                return real(self, *a, **k)

            return _rec

        patched = {}
        for _name in ("get_assets", "get_candles", "get_candle",
                      "get_minute_stats", "get_minute_stats_split"):
            patched[_name] = getattr(candles_db.CandleDB, _name)
            setattr(candles_db.CandleDB, _name, _wrap(_name))
        try:
            for data in ("fs_mode_OTC FS", "menu_counter",
                         "menu_autolive", "autolive_toggle"):
                ctx = FakeContext()
                q = _OrderQuery(data)
                order_ref["order"] = q.order
                _drive(ctx, q, data)
                assert q.order[0] == "answer", (data, q.order)
            bad = [s for s in seen if s[1] and not s[2]]
            assert not bad, f"sync DB on loop before answer: {bad}"
            assert seen, "no DB call observed at all — vacuous test"
        finally:
            for _name, _real in patched.items():
                setattr(candles_db.CandleDB, _name, _real)
        src = inspect.getsource(handlers.text_message)
        assert "asyncio.to_thread" in src, \
            "text_message lost its to_thread off-loop paths"
        assert "asyncio.to_thread" in inspect.getsource(
            handlers._get_cached_assets), \
            "shared asset cache lost its off-loop fetch"
    finally:
        restore()
        restore_users()
        _reset_fs_cache(None)
    print("PASS (e) no sync DB call on the event loop before answering")


# ---- (f) global error handler ------------------------------------

class _CaptureHandler(logging.Handler):
    """Capture formatted log records (level + text incl. traceback)."""

    def __init__(self):
        super().__init__()
        self.records = []
        self.setFormatter(
            logging.Formatter("%(levelname)s %(message)s\n%(exc_text)s"))

    def emit(self, record):
        self.records.append((record.levelno, self.format(record)))


def _run_error_handler(err, update=None):
    """Drive main._error_handler with a fake context; return the
    captured (level, text) records from the littlematrix logger."""
    logger = logging.getLogger("littlematrix")
    cap = _CaptureHandler()
    old_level = logger.level
    logger.addHandler(cap)
    logger.setLevel(logging.DEBUG)
    try:
        ctx = SimpleNamespace(error=err)
        asyncio.run(main_mod._error_handler(update, ctx))
    finally:
        logger.removeHandler(cap)
        logger.setLevel(old_level)
    return cap.records


def test_f_error_handler_timeout_clean():
    """(f-i) A TimedOut logs ONE clean WARNING line — no traceback,
    no 'No error handlers are registered' ERROR — with the
    update/user context in it. A handler that cannot even read
    the update must not raise."""
    upd = SimpleNamespace(update_id=77,
                          effective_user=SimpleNamespace(id=999))
    recs = _run_error_handler(TimedOut("Timed out"), update=upd)
    assert len(recs) == 1, recs
    level, text = recs[0]
    assert level == logging.WARNING, recs
    assert "TimedOut" in text and "Timed out" in text, text
    assert "update_id=77" in text and "user_id=999" in text, text
    assert "Traceback" not in text, text
    assert "No error handlers" not in text, text
    # Degenerate inputs: no update, no error — must not raise.
    recs = _run_error_handler(None, update=None)
    assert len(recs) == 1 and recs[0][0] == logging.ERROR, recs
    print("PASS (f-i) TimedOut logs one clean WARNING line, no traceback")


def test_f_error_handler_unexpected_still_visible():
    """(f-ii) A non-Telegram exception still logs at ERROR WITH
    its traceback — real bugs are never swallowed silently."""
    # A real context.error was RAISED somewhere, so it carries a
    # traceback — raise-and-catch here to mirror that.
    try:
        raise RuntimeError("boom")
    except RuntimeError as err:
        recs = _run_error_handler(err)
    assert len(recs) == 1, recs
    level, text = recs[0]
    assert level == logging.ERROR, recs
    assert "Traceback" in text and "boom" in text, text
    print("PASS (f-ii) unexpected exception still logs ERROR + traceback")


def test_f_error_handler_registered():
    """(f-iii) The handler is registered on the Application."""
    app = main_mod.build_application()
    assert main_mod._error_handler in app.error_handlers, \
        app.error_handlers
    print("PASS (f-iii) error handler registered on the Application")


# ---- (g) Auto Live per-destination separation --------------------

def _set_channels_for_test():
    old_admins = config.ADMIN_USER_IDS
    old_ch1, old_ch2 = config.REQUIRED_CHANNEL, config.REQUIRED_CHANNEL_2
    config.ADMIN_USER_IDS = {ADMIN}
    config.REQUIRED_CHANNEL = CH1
    config.REQUIRED_CHANNEL_2 = CH2

    def restore():
        config.ADMIN_USER_IDS = old_admins
        config.REQUIRED_CHANNEL = old_ch1
        config.REQUIRED_CHANNEL_2 = old_ch2

    return restore


def _win_candle(db, asset, minute, direction="CALL"):
    """One deciding candle at `minute` (2026-11-28 HH:MM) that
    wins for `direction`."""
    from datetime import datetime as _dt
    ts = _dt.strptime(f"2026-11-28 {minute}", "%Y-%m-%d %H:%M")
    ts = ts.replace(tzinfo=candles_db.DHAKA)
    up = direction == "CALL"
    db.insert_candles(asset, [{
        "ts": ts, "open": 100.0 if up else 100.2,
        "high": 100.3, "low": 99.9,
        "close": 100.2 if up else 100.0}])


def _pending(uid, asset, minute, direction="CALL", dm=True, chats=()):
    rec = {"uid": uid, "asset": asset, "minute": f"2026-11-28 {minute}",
           "direction": direction, "mtg1": False}
    if dm is not None:
        rec["dm"] = dm
    if chats is not None:
        rec["chats"] = list(chats)
    return rec


def _photos_to(bot, chat_id):
    return [p for p in bot.photos if p[0] == chat_id]


def _msgs_to(bot, chat_id):
    return [m for m in bot.messages if m[0] == chat_id]


def _tick_at(db, bot, hhmm):
    """Run one auto-live tick at 2026-11-28 hhmm:05 Dhaka."""
    start = datetime(2026, 11, 28, 12, 0, tzinfo=candles_db.DHAKA)
    clock = _FakeClock(start.timestamp())
    h, m = map(int, hhmm.split(":"))
    clock.now = datetime(2026, 11, 28, h, m, 5,
                         tzinfo=candles_db.DHAKA).timestamp()
    asyncio.run(auto_live._auto_live_tick(bot, db, now_fn=_now_fn(clock)))


def test_g_result_follows_recorded_destinations():
    """(g-a) The result goes to the destinations recorded when
    the signal was sent — NOT to whatever the channel config
    says at result time. The config is SWAPPED between send and
    result: on the old code Ch1 would get the ETH result and
    Ch2 the BTC result (recomputed); on the fixed code each
    channel gets only its own signal's result."""
    db = _tmp_candle_db()
    restore_users = _setup_users_al()
    restore_ch = _set_channels_for_test()
    try:
        database.set_auto_asset(ADMIN, "BTCUSD_otc")
        database.set_auto_signals(ADMIN, True)
        auto_live.set_signal_channel(db, CH1, True, ["BTCUSD_otc"])
        auto_live.set_signal_channel(db, CH2, True, ["ETHUSD_otc"])
        _win_candle(db, "BTCUSD_otc", "12:01")
        _win_candle(db, "ETHUSD_otc", "12:01")
        auto_live._save_pending(db, [
            _pending(ADMIN, "BTCUSD_otc", "12:01", chats=[CH1]),
            _pending(ADMIN, "ETHUSD_otc", "12:01", chats=[CH2]),
        ])
        # Config drift AFTER the signals were sent: swap the lists.
        auto_live.set_signal_channel(db, CH1, True, ["ETHUSD_otc"])
        auto_live.set_signal_channel(db, CH2, True, ["BTCUSD_otc"])
        bot = _ALFakeBot()
        _tick_at(db, bot, "12:02")
        assert len(_photos_to(bot, ADMIN)) == 2, bot.photos
        ch1 = _photos_to(bot, CH1)
        ch2 = _photos_to(bot, CH2)
        assert len(ch1) == 1 and "BTCUSD-OTC" in ch1[0][2], ch1
        assert len(ch2) == 1 and "ETHUSD-OTC" in ch2[0][2], ch2
        assert auto_live.history_count(db, ADMIN) == 2
        assert auto_live.channel_history_count(db, CH1) == 1
        assert auto_live.channel_history_count(db, CH2) == 1
    finally:
        restore_ch()
        restore_users()
    print("PASS (g-a) channel gets ONLY its own signals' results, "
          "even when the config changed after the send")


def test_g_dm_summary_only_dm_signals():
    """(g-b) The DM 5-signal summary holds ONLY the DM's signals:
    5 DM-only signals -> one DM summary, nothing to either
    channel (no result photo, no summary, no banked entry)."""
    db = _tmp_candle_db()
    restore_users = _setup_users_al()
    restore_ch = _set_channels_for_test()
    try:
        database.set_auto_asset(ADMIN, "BTCUSD_otc")
        database.set_auto_signals(ADMIN, True)
        auto_live.set_signal_channel(db, CH1, True, ["BTCUSD_otc"])
        auto_live.set_signal_channel(db, CH2, True, ["BTCUSD_otc"])
        for m in range(1, 6):
            _win_candle(db, "BTCUSD_otc", f"12:{m:02d}")
        auto_live._save_pending(db, [
            _pending(ADMIN, "BTCUSD_otc", f"12:{m:02d}", chats=[])
            for m in range(1, 6)])
        bot = _ALFakeBot()
        _tick_at(db, bot, "12:06")
        assert len(_photos_to(bot, ADMIN)) == 5, bot.photos
        assert _photos_to(bot, CH1) == [] and _photos_to(bot, CH2) == []
        dm_msgs = _msgs_to(bot, ADMIN)
        assert len(dm_msgs) == 1, dm_msgs
        summary = dm_msgs[0][1]
        assert "Auto Live Signal" in summary, summary
        assert summary.count("<code>") == 5, summary
        assert "BTCUSD-OTC" in summary, summary
        assert _msgs_to(bot, CH1) == [] and _msgs_to(bot, CH2) == []
        assert auto_live.history_count(db, ADMIN) == 0
        assert auto_live.channel_history_count(db, CH1) == 0
        assert auto_live.channel_history_count(db, CH2) == 0
    finally:
        restore_ch()
        restore_users()
    print("PASS (g-b) DM summary holds ONLY DM signals")


def test_g_channel_summary_only_its_signals():
    """(g-c) Each channel's summary holds ONLY that channel's
    signals: 5 Ch1 signals -> Ch1 gets a 5-line summary with no
    Ch2 signal in it; Ch2 (2 banked) gets no summary at all."""
    db = _tmp_candle_db()
    restore_users = _setup_users_al()
    restore_ch = _set_channels_for_test()
    try:
        database.set_auto_asset(ADMIN, "BTCUSD_otc")
        database.set_auto_signals(ADMIN, True)
        auto_live.set_signal_channel(db, CH1, True, ["BTCUSD_otc"])
        auto_live.set_signal_channel(db, CH2, True, ["ETHUSD_otc"])
        for m in range(1, 6):
            _win_candle(db, "BTCUSD_otc", f"12:{m:02d}")
        for m in range(1, 3):
            _win_candle(db, "ETHUSD_otc", f"12:{m:02d}")
        pending = [_pending(ADMIN, "BTCUSD_otc", f"12:{m:02d}",
                            chats=[CH1]) for m in range(1, 6)]
        pending += [_pending(ADMIN, "ETHUSD_otc", f"12:{m:02d}",
                             chats=[CH2]) for m in range(1, 3)]
        auto_live._save_pending(db, pending)
        bot = _ALFakeBot()
        _tick_at(db, bot, "12:06")
        assert len(_photos_to(bot, CH1)) == 5, bot.photos
        assert len(_photos_to(bot, CH2)) == 2, bot.photos
        ch1_msgs = _msgs_to(bot, CH1)
        assert len(ch1_msgs) == 1, ch1_msgs
        summary = ch1_msgs[0][1]
        assert "Auto Live Signal" in summary, summary
        assert summary.count("<code>") == 5, summary
        assert "BTCUSD-OTC" in summary, summary
        assert "ETHUSD-OTC" not in summary, summary
        assert _msgs_to(bot, CH2) == [], bot.messages
        assert auto_live.channel_history_count(db, CH1) == 0
        assert auto_live.channel_history_count(db, CH2) == 2
    finally:
        restore_ch()
        restore_users()
    print("PASS (g-c) channel summary holds ONLY that channel's signals")


def test_g_both_destinations_and_channel_only():
    """(g-d) A signal sent to DM + a channel appears in BOTH
    summaries; a Channel-1-only signal (dm False) appears in
    NEITHER the DM nor Channel 2 — not even in the DM's history
    or the all-time W/L count."""
    db = _tmp_candle_db()
    restore_users = _setup_users_al()
    restore_ch = _set_channels_for_test()
    try:
        database.set_auto_asset(ADMIN, "BTCUSD_otc")
        database.set_auto_signals(ADMIN, True)
        auto_live.set_signal_channel(db, CH1, True, ["BTCUSD_otc"])
        auto_live.set_signal_channel(db, CH2, True, ["BTCUSD_otc"])
        for m in range(1, 6):
            _win_candle(db, "BTCUSD_otc", f"12:{m:02d}")
        pending = [_pending(ADMIN, "BTCUSD_otc", f"12:{m:02d}",
                            dm=True, chats=[CH1]) for m in range(1, 4)]
        pending += [_pending(ADMIN, "BTCUSD_otc", f"12:{m:02d}",
                             dm=False, chats=[CH1]) for m in range(4, 6)]
        auto_live._save_pending(db, pending)
        bot = _ALFakeBot()
        _tick_at(db, bot, "12:06")
        assert len(_photos_to(bot, ADMIN)) == 3, bot.photos
        assert len(_photos_to(bot, CH1)) == 5, bot.photos
        assert _photos_to(bot, CH2) == [], bot.photos
        # DM banked only its 3 — no summary yet; Ch1 hit 5.
        assert auto_live.history_count(db, ADMIN) == 3
        assert _msgs_to(bot, ADMIN) == [], bot.messages
        ch1_msgs = _msgs_to(bot, CH1)
        assert len(ch1_msgs) == 1, ch1_msgs
        assert ch1_msgs[0][1].count("<code>") == 5, ch1_msgs[0][1]
        assert auto_live.channel_history_count(db, CH1) == 0
        assert _msgs_to(bot, CH2) == [], bot.messages
        assert auto_live.channel_history_count(db, CH2) == 0
        # Channel-only results never count toward all-time W/L.
        assert database.get_al_wl(ADMIN) == (3, 0, 0), \
            database.get_al_wl(ADMIN)
    finally:
        restore_ch()
        restore_users()
    print("PASS (g-d) both-destination signal in both summaries; "
          "Channel-1-only signal in neither DM nor Channel 2")


def test_g_legacy_pending_falls_back():
    """Compat: a pending record written before Fix 73 has no
    dm/chats keys — its result still routes the old way
    (recomputed from the live config) instead of being dropped."""
    db = _tmp_candle_db()
    restore_users = _setup_users_al()
    restore_ch = _set_channels_for_test()
    try:
        database.set_auto_asset(ADMIN, "BTCUSD_otc")
        database.set_auto_signals(ADMIN, True)
        auto_live.set_signal_channel(db, CH1, True, ["BTCUSD_otc"])
        _win_candle(db, "BTCUSD_otc", "12:01")
        legacy = {"uid": ADMIN, "asset": "BTCUSD_otc",
                  "minute": "2026-11-28 12:01", "direction": "CALL",
                  "mtg1": False}
        auto_live._save_pending(db, [legacy])
        bot = _ALFakeBot()
        _tick_at(db, bot, "12:02")
        assert len(_photos_to(bot, ADMIN)) == 1, bot.photos
        assert len(_photos_to(bot, CH1)) == 1, bot.photos
        assert auto_live.history_count(db, ADMIN) == 1
        assert auto_live.channel_history_count(db, CH1) == 1
    finally:
        restore_ch()
        restore_users()
    print("PASS (g) legacy pending record still routes (old recompute)")


if __name__ == "__main__":
    test_a_all_buttons_answer_first()
    test_b_picker_no_fetch_on_fresh_cache()
    test_c_loop_free_during_generation()
    test_d_fs_flow_matches_engine_and_toggle_works()
    test_e_no_sync_db_before_answer()
    test_f_error_handler_timeout_clean()
    test_f_error_handler_unexpected_still_visible()
    test_f_error_handler_registered()
    test_g_result_follows_recorded_destinations()
    test_g_dm_summary_only_dm_signals()
    test_g_channel_summary_only_its_signals()
    test_g_both_destinations_and_channel_only()
    test_g_legacy_pending_falls_back()
    print("ALL FIX 73 TESTS PASSED")
