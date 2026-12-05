"""Fix 88 (main bot half) — the bot split: the main bot is 100%
DB-only (the owner, 2026-12-05).

The candle collector + live stream moved to a separate Collector
Worker service (collector_main.py). This process must NEVER log in
to Quotex: main.py starts no collector/stream task, and the two
admin Dashboard buttons (Fill Gaps, Catch-Up Mode) only write a
request flag into collector_state — the worker picks it up on its
one shared session.

Run: python tests/test_fix_88_mainbot.py

Tests (all mock-based, no real Quotex login, no real credentials):
a) post_init starts ONLY auto_live_task — no collector_task, no
   live_stream_task — even with collector + stream enabled in
   config; and starts nothing when the collector is off.
b) Fill Gaps writes a "pending" gapfill_request flag with the
   right date/assets/requester and does NOT create a Quotex
   session (SharedQuotexSession / fill_gaps would raise).
c) Catch-Up writes a "pending" catchup_request flag and does NOT
   create a session; the message drops the old "3 sessions"
   wording and says the collector will run it.
d) main.py --check still prints OK (build_application builds
   without starting collector/stream).
e) Fill Gaps with no gaps writes NO flag and says so.
f) The dashboard shows the last request outcome (done/pending)
   in one short line each, and nothing when no flag exists.
g) Explicit date_str/assets are honoured in the flag.
"""
from __future__ import annotations

import asyncio
import io
import json
import sys
from contextlib import redirect_stdout
from datetime import datetime
from pathlib import Path
from types import SimpleNamespace

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
sys.path.insert(0, str(Path(__file__).resolve().parent))

from tests.test_fix_56 import _load_today_with_gaps  # noqa: E402
from tests.test_edit_round import _seed_day_with_hole  # noqa: E402
from tests.test_live_stream import _tmp_db  # noqa: E402

import main as main_mod  # noqa: E402
from bot import collector, config, handlers  # noqa: E402
from bot.candles_db import DHAKA  # noqa: E402


class _FakeBot:
    """Minimal fake Telegram bot: records sends/edits + markup."""

    def __init__(self):
        self.sends = []
        self.edits = []
        self.edit_markups = []

    async def send_message(self, chat_id, text, parse_mode=None,
                           reply_markup=None):
        self.sends.append(text)
        return SimpleNamespace(message_id=1)

    async def edit_message_text(self, chat_id, message_id, text,
                                parse_mode=None, reply_markup=None):
        self.edits.append(text)
        self.edit_markups.append(reply_markup)

    async def set_my_commands(self, commands):
        return None


def _raise_login(*args, **kwargs):
    """Any Quotex login/fetch attempt from the main bot is a bug."""
    raise AssertionError("main bot must not log in to Quotex")


def _guard_no_login():
    """Patch every Quotex entry point the old jobs used so a login
    attempt fails the test loudly. Returns a restore function."""
    old = (collector.SharedQuotexSession, collector.fill_gaps,
           collector.run_catch_up)
    collector.SharedQuotexSession = _raise_login
    collector.fill_gaps = _raise_login
    collector.run_catch_up = _raise_login

    def restore():
        (collector.SharedQuotexSession, collector.fill_gaps,
         collector.run_catch_up) = old

    return restore


def test_a_post_init_starts_auto_live_only():
    """a) post_init starts ONLY auto_live_task — no collector_task,
    no live_stream_task — even with collector + stream enabled."""
    old = (config.DATA_MODE, config.COLLECTOR_ENABLED,
           config.LIVE_STREAM_ENABLED)
    old_restart = main_mod._restart_task
    started = []
    try:
        config.DATA_MODE = "db"
        config.COLLECTOR_ENABLED = True
        config.LIVE_STREAM_ENABLED = True
        main_mod._restart_task = lambda app, key, fn, label: \
            started.append((key, label))
        app = SimpleNamespace(bot=_FakeBot(), bot_data={})
        asyncio.run(main_mod.post_init(app))
        assert ("auto_live_task", "auto live signal") in started, started
        assert not any(k == "collector_task" for k, _ in started), started
        assert not any(k == "live_stream_task" for k, _ in started), started
        assert "collector_task" not in app.bot_data, app.bot_data
        assert "live_stream_task" not in app.bot_data, app.bot_data
        # Collector off: nothing starts at all.
        started.clear()
        config.COLLECTOR_ENABLED = False
        app2 = SimpleNamespace(bot=_FakeBot(), bot_data={})
        asyncio.run(main_mod.post_init(app2))
        assert started == [], started
    finally:
        (config.DATA_MODE, config.COLLECTOR_ENABLED,
         config.LIVE_STREAM_ENABLED) = old
        main_mod._restart_task = old_restart
    print("PASS a) post_init starts auto_live only, never "
          "collector/stream")


def test_b_fill_gaps_writes_flag_no_login():
    """b) Fill Gaps writes a pending gapfill_request flag with the
    right date/assets/requester and creates no Quotex session."""
    db, tmp = _tmp_db()
    date = "2026-11-27"
    now = datetime(2026, 11, 27, 19, 30, tzinfo=DHAKA)
    gap_hhmms = {f"02:{m:02d}" for m in range(41, 60)}
    _load_today_with_gaps(db, "USDPHP_otc", date, gap_hhmms,
                          seed_base=100, up_to="19:30")
    bot = _FakeBot()
    restore = _guard_no_login()
    try:
        result = asyncio.run(handlers._gap_fill_job(
            bot, 999, db=db, user_id=999, now=now))
    finally:
        restore()
    assert isinstance(result, dict), result
    raw = db.get_state("gapfill_request")
    assert raw, "gapfill_request flag was not written"
    flag = json.loads(raw)
    assert flag["status"] == "pending", flag
    assert flag["date"] == date, flag
    assert flag["assets"] == ["USDPHP_otc"], flag
    assert flag["requested_by"] == 999, flag
    assert len(flag["request_id"]) == 32, flag
    assert flag["requested_at"], flag
    assert result["request_id"] == flag["request_id"], (result, flag)
    assert any("Gap-fill requested" in (t or "") for t in bot.edits), \
        bot.edits
    assert any("collector will fill" in (t or "") for t in bot.edits), \
        bot.edits
    # Back button on the result message.
    assert bot.edit_markups[-1] is not None, bot.edit_markups
    assert [b.callback_data
            for row in bot.edit_markups[-1].inline_keyboard
            for b in row] == ["menu_main"], bot.edit_markups[-1].inline_keyboard
    print("PASS b) Fill Gaps writes pending flag, no session")


def test_c_catch_up_writes_flag_no_login():
    """c) Catch-Up writes a pending catchup_request flag, creates
    no session, and drops the old '3 sessions' wording."""
    db, tmp = _tmp_db()
    bot = _FakeBot()
    restore = _guard_no_login()
    try:
        result = asyncio.run(handlers._catch_up_job(
            bot, 999, db=db, user_id=999))
    finally:
        restore()
    assert isinstance(result, dict), result
    raw = db.get_state("catchup_request")
    assert raw, "catchup_request flag was not written"
    flag = json.loads(raw)
    assert flag["status"] == "pending", flag
    assert flag["requested_by"] == 999, flag
    assert len(flag["request_id"]) == 32, flag
    assert flag["requested_at"], flag
    assert result["request_id"] == flag["request_id"], (result, flag)
    assert any("Catch-Up Mode requested" in (t or "") for t in bot.edits), \
        bot.edits
    assert any("one shared session" in (t or "") for t in bot.edits), \
        bot.edits
    assert not any("3 sessions" in (t or "") for t in bot.edits), bot.edits
    assert not any("3 sessions" in (t or "") for t in bot.sends), bot.sends
    print("PASS c) Catch-Up writes pending flag, no session, "
          "no '3 sessions' wording")


def test_d_main_check():
    """d) main.py --check still prints OK (builds the app without
    starting collector/stream)."""
    old_argv = sys.argv
    buf = io.StringIO()
    try:
        sys.argv = ["main.py", "--check"]
        with redirect_stdout(buf):
            rc = main_mod.main()
    finally:
        sys.argv = old_argv
    out = buf.getvalue()
    assert rc == 0, (rc, out)
    assert "OK: imports work" in out, out
    print("PASS d) main.py --check prints OK")


def test_e_fill_gaps_no_gaps_no_flag():
    """e) Fill Gaps with a complete day writes NO flag and says
    there are no gaps."""
    db, tmp = _tmp_db()
    date = "2026-11-27"
    now = datetime(2026, 11, 27, 19, 30, tzinfo=DHAKA)
    _seed_day_with_hole(db, "EURUSD_otc", date, 1440, 1440)  # full day
    bot = _FakeBot()
    restore = _guard_no_login()
    try:
        result = asyncio.run(handlers._gap_fill_job(
            bot, 999, db=db, user_id=999, now=now))
    finally:
        restore()
    assert result is None, result
    assert db.get_state("gapfill_request") is None, \
        db.get_state("gapfill_request")
    assert any("no gaps found" in (t or "") for t in bot.edits), bot.edits
    print("PASS e) Fill Gaps with no gaps writes no flag")


def test_f_dashboard_outcome_lines():
    """f) The dashboard shows the last request outcome in one
    short line each, and nothing when no flag exists."""
    stats = {"total": 5, "premium": 1, "free": 4, "online": 2}
    text = handlers._admin_dashboard_text(stats)
    assert "Gap-fill:" not in text and "Catch-Up:" not in text, text
    done = json.dumps({"request_id": "x" * 32, "status": "done",
                       "result": "1 asset, 19 gaps, 352 candles",
                       "finished_at": "2026-12-05T09:00:00+00:00"})
    pending = json.dumps({"request_id": "y" * 32, "status": "pending"})
    text2 = handlers._admin_dashboard_text(stats, done, pending)
    assert "Gap-fill: done — 1 asset, 19 gaps, 352 candles" in text2, text2
    assert "2026-12-05T09:00:00+00:00" in text2, text2
    assert "Catch-Up: requested — waiting for the collector" in text2, text2
    assert handlers._request_outcome_line("Gap-fill", "not-json") is None
    assert handlers._request_outcome_line("Gap-fill", None) is None
    print("PASS f) dashboard outcome lines render (done/pending/none)")


def test_g_explicit_date_and_assets():
    """g) Explicit date_str/assets are honoured in the flag (the
    scan is skipped when assets are given)."""
    db, tmp = _tmp_db()
    bot = _FakeBot()
    restore = _guard_no_login()
    try:
        result = asyncio.run(handlers._gap_fill_job(
            bot, 999, db=db, user_id=999, date_str="2026-11-27",
            assets=["USDPHP_otc", "EURUSD_otc"]))
    finally:
        restore()
    assert isinstance(result, dict), result
    flag = json.loads(db.get_state("gapfill_request"))
    assert flag["date"] == "2026-11-27", flag
    assert flag["assets"] == ["USDPHP_otc", "EURUSD_otc"], flag
    assert flag["status"] == "pending", flag
    print("PASS g) explicit date_str/assets honoured in the flag")


def main():
    tests = [
        ("(a) post_init starts auto_live only",
         test_a_post_init_starts_auto_live_only),
        ("(b) Fill Gaps writes pending flag, no session",
         test_b_fill_gaps_writes_flag_no_login),
        ("(c) Catch-Up writes pending flag, no session",
         test_c_catch_up_writes_flag_no_login),
        ("(d) main.py --check prints OK", test_d_main_check),
        ("(e) Fill Gaps with no gaps writes no flag",
         test_e_fill_gaps_no_gaps_no_flag),
        ("(f) dashboard outcome lines", test_f_dashboard_outcome_lines),
        ("(g) explicit date_str/assets honoured",
         test_g_explicit_date_and_assets),
    ]
    failed = 0
    for name, fn in tests:
        print(f"Fix 88 mainbot {name} ...")
        try:
            fn()
        except AssertionError as exc:
            failed += 1
            print(f"  FAIL: {exc}")
    print(f"\nFix 88 mainbot: {len(tests) - failed}/{len(tests)} passed")
    return 1 if failed else 0


if __name__ == "__main__":
    raise SystemExit(main())
