"""Fix 32 — Swap C/P, Font Lab, News Desk and the OLD Backtest Lab
are removed; the Signal Filter is renamed Backtest Lab.

Run: python tests/test_fix_32.py

a) Removed buttons/callbacks are gone: MAIN_MENU has no Swap C/P,
   Font Lab, News Desk or Signal Filter button and no menu_swap /
   menu_font / menu_news / menu_filter callback; the old lab's
   backtest_mtg1 / backtest_nonmtg / backtest_date_yesterday
   callbacks are gone too (handlers.py source has none of them).
   Driving any removed callback opens no tool.
b) Exactly ONE Backtest Lab in the menu and it IS the filter:
   tapping menu_backtest shows the mode picker (Fix 34: OTC,
   Blackout, Whiteout, Real Market); tapping OTC shows the filter
   intro ("Send the signal list to filter..."); pasting a list
   offers backtest_days_1..10; tapping one asks for the win-%
   threshold and stores it under the backtest keys (flow
   backtest_pct, user_data backtest_days).
c) Limits consolidated: _LIMITED_FEATURES / _LIMIT_LABELS contain
   exactly one "backtest" entry and no "news" / "swap" / "filter"
   entries; running the renamed lab counts one use under the
   "backtest" key (and zero under the old "filter" key).
d) The menu layout is still paired: 17 buttons in 10 rows, no
   single-orphan row except the three intentional singles
   (Referral, Get Premium, Contact Owner).
"""
from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
sys.path.insert(0, str(Path(__file__).resolve().parent))

from tests.test_limits_premium import _setup_candles, _setup_users  # noqa: E402
from tests.test_multiselect import (  # noqa: E402
    FakeContext, FakeQuery, _drive, _load_today, _send_text,
    _seed_backtest_days, _setup, _tmp_db)

from bot import config, database, handlers  # noqa: E402

REMOVED_CALLBACKS = ("menu_swap", "menu_font", "menu_news",
                     "menu_filter", "backtest_mtg1", "backtest_nonmtg",
                     "backtest_date_yesterday")
REMOVED_TEXTS = ("Swap C/P", "Font Lab", "News Desk", "Signal Filter")

EXPECTED_MENU = [
    [("Check Signals", "menu_checker"),
     ("AI Signal", "menu_ai")],
    [("Future Signals", "menu_futures"),
     ("Market Live", "menu_market")],
    [("OTC Board", "menu_otc"),
     ("Payouts", "menu_payouts")],
    [("Candle Scan", "menu_counter"),
     ("Backtest Lab", "menu_backtest")],
    [("Trend Scan", "menu_trend"),
     ("Signal Formatter", "menu_formatter")],
    [("Timezone", "menu_timezone"),
     ("My Status", "menu_status")],
    [("About", "menu_about"),
     ("Auto Signals", "menu_autolive")],
    [("Referral — Earn Coins", "menu_referral")],
    [("Get Premium", "menu_premium")],
    [("Contact Owner", None)],  # URL button, no callback
]


def _menu_buttons():
    return [[(b.text, getattr(b, "callback_data", None))
             for b in row] for row in handlers.MAIN_MENU]


def test_removed_buttons_and_callbacks_gone():
    """a) No removed button text / callback in MAIN_MENU, and no
    removed branch left in handlers.py source. The NEW filter
    reuses backtest_days_, so that one must EXIST."""
    rows = _menu_buttons()
    texts = [t for row in rows for t, _cb in row]
    cbs = [cb for row in rows for _t, cb in row if cb]
    for text in REMOVED_TEXTS:
        assert text not in texts, (text, texts)
    for cb in REMOVED_CALLBACKS:
        assert cb not in cbs, (cb, cbs)
    assert texts.count("Backtest Lab") == 1, texts
    assert cbs.count("menu_backtest") == 1, cbs
    assert rows == EXPECTED_MENU, rows
    assert len(texts) == 17, texts
    # Source-level: no removed branch / handler left in handlers.py.
    src = Path(handlers.__file__).read_text()
    for token in (REMOVED_CALLBACKS
                  + ("_run_backtest", "_run_news", "flow == \"swap\"",
                     "flow == \"font\"", "Swap C/P", "Font Lab",
                     "News Desk", "Signal Filter")):
        assert token not in src, token
    # The renamed filter reuses backtest_days_ — it must exist.
    assert "backtest_days_" in src, src
    assert "menu_backtest" in src, src
    print("PASS a) removed buttons/callbacks gone from menu + source; "
          "exactly one Backtest Lab (menu_backtest); menu is 17 "
          "buttons in the expected 10-row layout")


def test_removed_callbacks_do_nothing():
    """a, continued) Tapping a removed callback opens no tool —
    menu_callback falls through without editing a message."""
    db, tmp = _tmp_db()
    restore = _setup(db)
    try:
        ctx = FakeContext()
        for cb in REMOVED_CALLBACKS:
            q = FakeQuery(cb)
            _drive(ctx, q, cb)
            assert q.texts == [], (cb, q.texts)
    finally:
        restore()
    print("PASS a) removed callbacks drive no tool (no message edit)")


def test_menu_backtest_is_the_filter():
    """b) menu_backtest shows the mode picker (Fix 34: OTC /
    Blackout / Whiteout / Real Market first); tapping OTC shows
    the filter intro; pasting a list offers backtest_days_1..10;
    tapping one asks for the win-% threshold under the backtest
    keys."""
    db, tmp = _tmp_db()
    restore = _setup(db)
    try:
        ctx = FakeContext()
        q = FakeQuery("menu_backtest")
        _drive(ctx, q, "menu_backtest")
        picker = q.texts[-1]
        assert "Backtest Lab" in picker, picker
        assert "Which signal type" in picker, picker
        rows = [[b.callback_data for b in row]
                for row in q.markups[-1].inline_keyboard]
        assert rows == [["backtest_mode_OTC", "backtest_mode_BLACKOUT"],
                        ["backtest_mode_WHITEOUT", "backtest_mode_REAL"],
                        ["menu_main"]], rows
        # Tapping OTC shows the filter intro (Fix 29 wording).
        _drive(ctx, q, "backtest_mode_OTC")
        intro = q.texts[-1]
        assert "Backtest Lab" in intro, intro
        assert "Send the signal list to filter" in intro, intro
        assert "BTCUSD-OTC,09:02 M1 CALL" in intro, intro
        upd = _send_text(ctx, "BTCUSD-OTC,09:02 M1 CALL\n"
                              "BTCUSD-OTC,09:12 M1 CALL")
        kb = upd.message.markups[-1]
        rows = [[b.callback_data for b in row]
                for row in kb.inline_keyboard]
        assert rows[0] == ["backtest_days_1", "backtest_days_2",
                           "backtest_days_3", "backtest_days_4",
                           "backtest_days_5"], rows
        assert rows[1] == ["backtest_days_6", "backtest_days_7",
                           "backtest_days_8", "backtest_days_9",
                           "backtest_days_10"], rows
        assert ctx.user_data["flow"] == "backtest_days", ctx.user_data
        assert ctx.user_data["backtest_lines"], ctx.user_data
        # Tap 3 days: the % prompt, stored under the backtest keys.
        _drive(ctx, q, "backtest_days_3")
        assert ctx.user_data["backtest_days"] == 3, ctx.user_data
        assert ctx.user_data["flow"] == "backtest_pct", ctx.user_data
        assert "minimum win rate" in q.texts[-1], q.texts[-1]
        assert "3 day(s)" in q.texts[-1], q.texts[-1]
    finally:
        restore()
    print("PASS b) menu_backtest is the filter: mode picker (Fix 34) "
          "+ intro + 1-10 day picker + backtest_days/backtest_pct keys")


def test_limits_consolidated():
    """c) Exactly one backtest limit entry (the renamed filter);
    no news/swap/filter keys. Running the lab counts under
    "backtest", not the old "filter" key."""
    assert handlers._LIMITED_FEATURES == {
        "ai_signal", "market_live", "payouts", "candle_scan",
        "trend_scan", "backtest", "formatter"}, handlers._LIMITED_FEATURES
    label_keys = [k for k, _label in handlers._LIMIT_LABELS]
    assert label_keys.count("backtest") == 1, label_keys
    assert dict(handlers._LIMIT_LABELS)["backtest"] == "Backtest Lab"
    for gone in ("news", "swap", "filter"):
        assert gone not in handlers._LIMITED_FEATURES, gone
        assert gone not in label_keys, (gone, label_keys)
    # End to end: run the renamed lab once and check the counter.
    # _setup_candles (not _setup): the user row must really exist,
    # or is_premium raises and _free_feature_use silently skips
    # the count — the real bot creates the row on every message.
    db, tmp = _tmp_db()
    _seed_backtest_days(db)
    _load_today(db, "BTCUSD_otc")  # today: 60 candles, trend UP.
    restore = _setup_candles(db)
    restore_users = _setup_users()
    old_admins = config.ADMIN_USER_IDS
    try:
        config.ADMIN_USER_IDS = {12345}  # FakeUser 999 is NOT admin
        ctx = FakeContext()
        q = FakeQuery("menu_backtest")
        _drive(ctx, q, "menu_backtest")
        # Fix 34: pick the mode first, then paste the list.
        _drive(ctx, q, "backtest_mode_OTC")
        _send_text(ctx, "BTCUSD-OTC,09:00 M1 CALL")
        _drive(ctx, q, "backtest_days_2")
        upd = _send_text(ctx, "70")
        result = upd.message.working.texts[-1]
        # Fix 37: no "Backtest Lab Results" title — the result
        # starts directly with the kept lines.
        assert "Backtest Lab Results" not in result, result
        assert "BTCUSD-OTC,09:00 M1 CALL" in result, result
        today = handlers._today_date_str()
        assert database.get_usage(999, "backtest", today) == 1, (
            database.get_usage(999, "backtest", today))
        assert database.get_usage(999, "filter", today) == 0
    finally:
        config.ADMIN_USER_IDS = old_admins
        restore_users()
        restore()
    print("PASS c) limits consolidated: one backtest entry, no "
          "news/swap/filter; one lab run counts 1 under 'backtest'")


def main():
    test_removed_buttons_and_callbacks_gone()
    test_removed_callbacks_do_nothing()
    test_menu_backtest_is_the_filter()
    test_limits_consolidated()
    print("ALL FIX 32 TESTS PASSED")


if __name__ == "__main__":
    main()
