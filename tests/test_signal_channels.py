"""2-channel Auto Live signal routing + dual-channel gate
(the owner, 2026-11-28).

Run: python tests/test_signal_channels.py

a) Gate: a member of only one channel is blocked when both are
   enforced; a member of both passes; with channel 2 unconfigured
   the gate is Blue Fish-only; a channel whose check errors fails
   OPEN.
b) Join keyboard: one Join button per missing channel (both
   channels when both are missing), and the gate text mentions
   both channels.
c) Routing: channel 1 ON [A,B], channel 2 ON [B,C] -> A->[ch1],
   B->[ch1,ch2], C->[ch2], D (in neither)->[].
d) Non-admin uid -> routing [].
e) Turning a channel OFF stops its sends (assets are kept).
f) Setup flow: channel picker -> asset picker -> Next saves +
   turns ON for both channels; dashboard shows "Send to Channel:
   2 ON".
g) Migration: the old auto_live_channel="1" flag carries channel 1
   over ON with the owner's picked Auto Live markets.
"""
from __future__ import annotations

import asyncio
import sys
import tempfile
from datetime import datetime
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
sys.path.insert(0, str(Path(__file__).resolve().parent))

from bot import auto_live, config, database, handlers
from bot.candles_db import CandleDB

CH1 = "-100123"
CH2 = "-100456"
LINK1 = "https://t.me/+first1"
LINK2 = "https://t.me/+second2"


def _tmp_candle_db():
    return CandleDB(database_url="", sqlite_path=Path(tempfile.mkdtemp()) / "c.db").init()


class _GateBot:
    """get_chat_member returning a per-channel status (or raising
    for channels in `fail`)."""

    def __init__(self, statuses, fail=()):
        self.statuses = dict(statuses)
        self.fail = set(fail)
        self.calls = []

    async def get_chat_member(self, chat_id, user_id):
        self.calls.append(str(chat_id))
        if str(chat_id) in self.fail:
            raise RuntimeError("Forbidden: bot is not a member of the chat")
        status = self.statuses.get(str(chat_id), "left")
        return type("M", (), {"status": status})()


def _set_channels(ch1=True, ch2=True, link2=True):
    config.REQUIRED_CHANNEL = CH1 if ch1 else ""
    config.REQUIRED_CHANNEL_2 = CH2 if ch2 else ""
    config.CHANNEL_INVITE_LINK = LINK1
    config.CHANNEL_INVITE_LINK_2 = LINK2 if link2 else ""
    handlers._member_cache.clear()
    handlers._member_channel_cache.clear()


def test_gate_requires_both_channels():
    old_ch1, old_ch2 = config.REQUIRED_CHANNEL, config.REQUIRED_CHANNEL_2
    old_inv1, old_inv2 = config.CHANNEL_INVITE_LINK, config.CHANNEL_INVITE_LINK_2
    try:
        # Both enforced: member of only one is blocked. (A distinct
        # user id per case — the gate caches per user for 10 minutes.)
        _set_channels()
        assert asyncio.run(handlers._is_channel_member(
            _GateBot({CH1: "member", CH2: "member"}), 71)) is True
        assert asyncio.run(handlers._is_channel_member(
            _GateBot({CH1: "member", CH2: "left"}), 72)) is False
        assert asyncio.run(handlers._is_channel_member(
            _GateBot({CH1: "left", CH2: "member"}), 73)) is False
        assert asyncio.run(handlers._is_channel_member(
            _GateBot({CH1: "left", CH2: "left"}), 74)) is False
        # A failed check fails OPEN (bot not admin in channel 2).
        assert asyncio.run(handlers._is_channel_member(
            _GateBot({CH1: "member"}, fail={CH2}), 75)) is True
        # Missing channels: only channel 2 is missing.
        missing = asyncio.run(handlers._missing_channels(
            _GateBot({CH1: "member", CH2: "left"}), 76))
        assert missing == [(CH2, LINK2)], missing
        # Channel 2 unconfigured: Blue Fish-only gate.
        _set_channels(ch2=False)
        assert asyncio.run(handlers._is_channel_member(
            _GateBot({CH1: "member"}), 77)) is True
        assert asyncio.run(handlers._is_channel_member(
            _GateBot({CH1: "left"}), 78)) is False
        # Channel 2 ID set but invite link missing: not enforced.
        _set_channels(link2=False)
        assert asyncio.run(handlers._is_channel_member(
            _GateBot({CH1: "member"}), 79)) is True
        # Gate off entirely: everyone passes.
        _set_channels(ch1=False, ch2=False)
        assert asyncio.run(handlers._is_channel_member(
            _GateBot({}), 80)) is True
    finally:
        config.REQUIRED_CHANNEL = old_ch1
        config.REQUIRED_CHANNEL_2 = old_ch2
        config.CHANNEL_INVITE_LINK = old_inv1
        config.CHANNEL_INVITE_LINK_2 = old_inv2
        handlers._member_cache.clear()
        handlers._member_channel_cache.clear()
    print("PASS a) gate requires BOTH channels when configured, Blue Fish-only otherwise, fails open")


def test_join_keyboard_both_channels():
    old_ch1, old_ch2 = config.REQUIRED_CHANNEL, config.REQUIRED_CHANNEL_2
    old_inv1, old_inv2 = config.CHANNEL_INVITE_LINK, config.CHANNEL_INVITE_LINK_2
    try:
        _set_channels()
        kb = handlers._join_keyboard()
        urls = [b.url for row in kb.inline_keyboard for b in row
                if getattr(b, "url", None)]
        assert urls == [LINK1, LINK2], urls
        labels = [b.text for row in kb.inline_keyboard for b in row
                  if getattr(b, "url", None)]
        assert labels == ["Join Blue Fish", "Join Channel 2"], labels
        # Only the missing channel gets a Join button.
        kb = handlers._join_keyboard(missing=[(CH2, LINK2)])
        urls = [b.url for row in kb.inline_keyboard for b in row
                if getattr(b, "url", None)]
        assert urls == [LINK2], urls
        # Gate text mentions both channels.
        assert "both channels" in handlers._join_gate_text()
        # Single channel: one "Join Now" button, old text.
        _set_channels(ch2=False)
        kb = handlers._join_keyboard()
        urls = [b.url for row in kb.inline_keyboard for b in row
                if getattr(b, "url", None)]
        assert urls == [LINK1], urls
        labels = [b.text for row in kb.inline_keyboard for b in row
                  if getattr(b, "url", None)]
        assert labels == ["Join Now"], labels
        assert "both channels" not in handlers._join_gate_text()
    finally:
        config.REQUIRED_CHANNEL = old_ch1
        config.REQUIRED_CHANNEL_2 = old_ch2
        config.CHANNEL_INVITE_LINK = old_inv1
        config.CHANNEL_INVITE_LINK_2 = old_inv2
    print("PASS b) join keyboard: one Join button per missing channel, both-channels text")


def test_routing_per_channel_assets():
    from tests.test_auto_live import _setup_users
    db = _tmp_candle_db()
    restore_users = _setup_users()
    old_admins = config.ADMIN_USER_IDS
    old_ch1, old_ch2 = config.REQUIRED_CHANNEL, config.REQUIRED_CHANNEL_2
    try:
        config.ADMIN_USER_IDS = {123}
        _set_channels()
        auto_live.set_signal_channel(db, CH1, True, ["A_otc", "B_otc"])
        auto_live.set_signal_channel(db, CH2, True, ["B_otc", "C_otc"])
        assert auto_live.signal_channels_for_asset(db, 123, "A_otc") == [CH1]
        assert auto_live.signal_channels_for_asset(db, 123, "B_otc") == [CH1, CH2]
        assert auto_live.signal_channels_for_asset(db, 123, "C_otc") == [CH2]
        assert auto_live.signal_channels_for_asset(db, 123, "D_otc") == []
        # Summary: 2 ON of 2 configured.
        assert auto_live.signal_channels_summary(db) == (2, 2)
    finally:
        config.ADMIN_USER_IDS = old_admins
        config.REQUIRED_CHANNEL = old_ch1
        config.REQUIRED_CHANNEL_2 = old_ch2
        restore_users()
    print("PASS c) routing: per-channel asset lists (A->ch1, B->both, C->ch2, D->none)")


def test_routing_non_admin_empty():
    db = _tmp_candle_db()
    old_admins = config.ADMIN_USER_IDS
    old_ch1, old_ch2 = config.REQUIRED_CHANNEL, config.REQUIRED_CHANNEL_2
    try:
        config.ADMIN_USER_IDS = {123}
        _set_channels()
        auto_live.set_signal_channel(db, CH1, True, ["A_otc"])
        auto_live.set_signal_channel(db, CH2, True, ["A_otc"])
        assert auto_live.signal_channels_for_asset(db, 999, "A_otc") == []
        assert auto_live.signal_channels_for_asset(db, 123, "A_otc") == [CH1, CH2]
    finally:
        config.ADMIN_USER_IDS = old_admins
        config.REQUIRED_CHANNEL = old_ch1
        config.REQUIRED_CHANNEL_2 = old_ch2
    print("PASS d) routing: non-admin uid gets no channel sends")


def test_channel_off_stops_sends():
    db = _tmp_candle_db()
    old_admins = config.ADMIN_USER_IDS
    old_ch1, old_ch2 = config.REQUIRED_CHANNEL, config.REQUIRED_CHANNEL_2
    try:
        config.ADMIN_USER_IDS = {123}
        _set_channels()
        auto_live.set_signal_channel(db, CH1, True, ["A_otc"])
        auto_live.set_signal_channel(db, CH2, True, ["A_otc"])
        assert auto_live.signal_channels_for_asset(db, 123, "A_otc") == [CH1, CH2]
        # Turn channel 1 OFF: its sends stop, its assets are kept.
        auto_live.set_signal_channel(db, CH1, False, ["A_otc"])
        assert auto_live.signal_channels_for_asset(db, 123, "A_otc") == [CH2]
        assert auto_live.get_signal_channels(db)[CH1] == {"on": False, "assets": ["A_otc"]}
        assert auto_live.signal_channels_summary(db) == (1, 2)
    finally:
        config.ADMIN_USER_IDS = old_admins
        config.REQUIRED_CHANNEL = old_ch1
        config.REQUIRED_CHANNEL_2 = old_ch2
    print("PASS e) turning a channel OFF stops its sends, assets kept")


def test_both_channels_on_flow():
    """f) Setup flow through the handlers: channel picker -> asset
    picker -> Next for both channels; dashboard shows 2 ON."""
    from tests.test_auto_live import _setup_candles, _setup_users
    from tests.test_multiselect import (
        FakeContext, FakeQuery, _button, _drive, _load_today)
    db = _tmp_candle_db()
    _load_today(db, "BTCUSD_otc")
    _load_today(db, "ETHUSD_otc")
    restore = _setup_candles(db)
    restore_users = _setup_users()
    old_admins = config.ADMIN_USER_IDS
    old_ch1, old_ch2 = config.REQUIRED_CHANNEL, config.REQUIRED_CHANNEL_2
    old_inv2 = config.CHANNEL_INVITE_LINK_2
    try:
        config.ADMIN_USER_IDS = {999}
        _set_channels()
        ctx = FakeContext()
        q = FakeQuery("menu_autolive")
        _drive(ctx, q, "menu_autolive")
        _drive(ctx, q, "autolive_channels")
        # Channel 1: pick BTCUSD, Next.
        _drive(ctx, q, "sigch_pick_-100123")
        _drive(ctx, q, "sigch_asset_BTCUSD_otc")
        _drive(ctx, q, "sigch_next")
        assert _button(q, "sigch_pick_-100123").text == "Blue Fish: ON (1 assets)"
        # Channel 2: pick ETHUSD, Next.
        _drive(ctx, q, "sigch_pick_-100456")
        _drive(ctx, q, "sigch_asset_ETHUSD_otc")
        _drive(ctx, q, "sigch_next")
        assert _button(q, "sigch_pick_-100456").text == "Channel 2: ON (1 assets)"
        # Dashboard shows 2 ON; routing splits by asset.
        _drive(ctx, q, "menu_autolive")
        assert _button(q, "autolive_channels").text == "Send to Channel: 2 ON"
        assert auto_live.signal_channels_for_asset(db, 999, "BTCUSD_otc") == [CH1]
        assert auto_live.signal_channels_for_asset(db, 999, "ETHUSD_otc") == [CH2]
    finally:
        config.ADMIN_USER_IDS = old_admins
        config.REQUIRED_CHANNEL = old_ch1
        config.REQUIRED_CHANNEL_2 = old_ch2
        config.CHANNEL_INVITE_LINK_2 = old_inv2
        handlers._member_cache.clear()
        handlers._member_channel_cache.clear()
        restore()
        restore_users()
    print("PASS f) setup flow: both channels ON with their own assets, dashboard shows 2 ON")


def test_migration_from_old_channel_flag():
    """g) Old auto_live_channel="1" carries channel 1 over ON with
    the owner's picked Auto Live markets; "0" migrates nothing; an
    existing per-channel config is never overwritten."""
    from tests.test_auto_live import _setup_users
    db = _tmp_candle_db()
    restore_users = _setup_users()
    old_admins = config.ADMIN_USER_IDS
    old_ch1, old_ch2 = config.REQUIRED_CHANNEL, config.REQUIRED_CHANNEL_2
    try:
        config.ADMIN_USER_IDS = {123}
        config.REQUIRED_CHANNEL = CH1
        config.REQUIRED_CHANNEL_2 = ""
        database.set_auto_assets(123, ["BTCUSD_otc", "ETHUSD_otc"])
        # Old flag ON, no new config yet -> migrated.
        db.set_state("auto_live_channel", "1")
        cfg = auto_live.get_signal_channels(db)
        assert cfg[CH1] == {"on": True, "assets": ["BTCUSD_otc", "ETHUSD_otc"]}, cfg
        assert auto_live.channel_send_on(db) is True
        # Old flag OFF -> nothing migrated.
        db2 = _tmp_candle_db()
        db2.set_state("auto_live_channel", "0")
        assert auto_live.get_signal_channels(db2) == {}
        assert auto_live.channel_send_on(db2) is False
        # Existing config is never overwritten by the migration.
        db3 = _tmp_candle_db()
        db3.set_state("auto_live_channel", "1")
        auto_live.set_signal_channel(db3, CH1, False, ["X_otc"])
        assert auto_live.get_signal_channels(db3)[CH1] == {"on": False, "assets": ["X_otc"]}
    finally:
        config.ADMIN_USER_IDS = old_admins
        config.REQUIRED_CHANNEL = old_ch1
        config.REQUIRED_CHANNEL_2 = old_ch2
        restore_users()
    print("PASS g) migration: old channel flag carries channel 1 over ON with picked markets")


if __name__ == "__main__":
    test_gate_requires_both_channels()
    test_join_keyboard_both_channels()
    test_routing_per_channel_assets()
    test_routing_non_admin_empty()
    test_channel_off_stops_sends()
    test_both_channels_on_flow()
    test_migration_from_old_channel_flag()
    print("ALL SIGNAL-CHANNEL TESTS PASSED")
