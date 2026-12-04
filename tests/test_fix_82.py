"""Fix 82 — memory leak: bound pyquotex event registry + drain tick buffer
(the owner, 2026-12-04: Render memory graph showed the bot climbing a
staircase 20% -> 100% of 512 MB overnight and OOMing; the audit found
(1) the vendored EventRegistry keeps one entry — holding the full WS
reply — per history batch, keyed candles_ready_{asset}_{index} with a
monotonic counter, and clear_event() never deletes a key; (2) the poll
loop copies the whole tick buffer (~93 assets x 1000 ticks) every
second; (3) orphaned heartbeat tasks on clean WS close; (4) close()
never cancels the run_forever task, so a closing session does one
more connect cycle).

Run: .venv-test/bin/python tests/test_fix_82.py

(a) registry stays bounded — 200 simulated batches (set + wait +
    remove) leave zero keys; set_event_if_present drops a late reply
    for a removed key instead of resurrecting it; a late/second
    waiter on a fixed-name (broadcast) key still gets the data.
(b) _fetch_historical_batch removes its one-shot key on success,
    on timeout, and on the generic-fallback race — and the generic
    per-asset key is left alone (bounded, shared).
(c) tick drain — a drain hands the ticks over and empties the buffer
    (second drain is empty; new ticks arrive alone); the poll loop
    stores exactly the closed minutes, once each, via drain (the
    copy path would raise); a late tick arriving in a later poll
    still updates a tick-built minute (Fix 80).
(d) heartbeat — a second _on_open cancels the first heartbeat task;
    a clean WS close runs _on_close (status DISCONNECTED, heartbeat
    gone) instead of orphaning the task.
(e) close() — run_forever returns at once when closing (no extra
    connect cycle) and api.close() cancels + awaits its websocket
    task instead of letting it linger in backoff.
(f) _mem_cache is bounded (oldest entry evicted at the cap).
"""
from __future__ import annotations

import asyncio
import json
import sys
import tempfile
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
sys.path.insert(0, str(Path(__file__).resolve().parent))

from test_live_stream import (  # noqa: E402
    _ClockSleep,
    _FakeClock,
    _StopLoop,
    _tmp_db,
    FakeSession,
)

from bot import candles_db, config, live_stream  # noqa: E402
from bot import quotex_client  # noqa: E402
from bot.collector import SharedQuotexSession  # noqa: E402
from pyquotex._api.history import HistoryMixin  # noqa: E402
from pyquotex.api import QuotexAPI  # noqa: E402
from pyquotex.global_value import WebsocketStatus  # noqa: E402
from pyquotex.qxtypes import ReconnectPolicy  # noqa: E402
from pyquotex.utils.async_utils import EventRegistry  # noqa: E402
from pyquotex.ws.client import WebsocketClient  # noqa: E402


# ---- (a) registry primitives -----------------------------------------

async def _a_registry_bounded():
    reg = EventRegistry()
    peak = 0
    for i in range(200):
        key = f"candles_ready_BTCUSD_otc_{1_700_000_000_000 + i}"
        await reg.set_event(key, {"data": [[1_700_000_000 + i, 1.0, 1.0, 1.0, 1.0]]})
        got = await reg.wait_event(key, timeout=1)
        assert got["data"][0][0] == 1_700_000_000 + i, got
        await reg.remove_event(key)
        peak = max(peak, len(reg._events))
    assert len(reg._events) == 0, len(reg._events)
    assert peak <= 1, peak
    # set_event_if_present: missing key -> dropped, not created.
    assert await reg.set_event_if_present("candles_ready_X_1", {"data": []}) is False
    assert "candles_ready_X_1" not in reg._events
    # ... present key -> delivered.
    await reg.get_event("candles_ready_X_2")
    assert await reg.set_event_if_present("candles_ready_X_2", {"data": [1]}) is True
    assert await reg.wait_event("candles_ready_X_2", timeout=1) == {"data": [1]}
    # Late/second waiter on a fixed-name (broadcast) key still works.
    await reg.set_event("status_changed", "CONNECTED")
    assert await reg.wait_event("status_changed", timeout=1) == "CONNECTED"
    assert await reg.wait_event("status_changed", timeout=1) == "CONNECTED"
    assert "status_changed" in reg._events  # fixed keys are never removed


def test_a_registry_bounded():
    asyncio.run(_a_registry_bounded())
    print("PASS (a) registry stays bounded over 200 batches; "
          "late replies dropped; broadcast keys keep working")


# ---- (b) _fetch_historical_batch removes its one-shot key -----------

class _FakeBatchApi:
    """Mimics api.py _on_message for history replies: the index-scoped
    event is delivered only when a waiter registered it (Fix 82
    set_event_if_present); the generic per-asset event uses the
    plain set_event, exactly like production."""

    def __init__(self, reply=None, reply_delay=0.0, generic_only=False):
        self.event_registry = EventRegistry()
        self.reply = reply
        self.reply_delay = reply_delay
        self.generic_only = generic_only
        self.sent = []

    async def send_websocket_request(self, ws_msg):
        self.sent.append(ws_msg)
        payload = json.loads(ws_msg.split(",", 1)[1].rstrip("]"))
        asset, index = payload["asset"], payload["index"]

        async def _reply():
            if self.reply_delay:
                await asyncio.sleep(self.reply_delay)
            if self.reply is None:
                return
            if self.generic_only:
                await self.event_registry.set_event(
                    f"candles_ready_{asset}", self.reply)
            else:
                await self.event_registry.set_event_if_present(
                    f"candles_ready_{asset}_{index}", self.reply)

        asyncio.create_task(_reply())


async def _b_batch_removes_key():
    batch = {"data": [[1_700_000_000, 100.0, 100.5, 101.0, 99.0]]}
    # Success path: specific reply, no fallback.
    api = _FakeBatchApi(reply=batch)
    got = await HistoryMixin._fetch_historical_batch(
        SimpleNamespace(api=api), "BTCUSD_otc", 1_700_000_000,
        12000, 60, 1_700_000_001, 5)
    assert got == batch, got
    assert len(api.event_registry._events) == 0, api.event_registry._events
    # Generic-fallback path: broker echoes index=1, only the generic
    # event fires — the specific key is still removed, the generic
    # (shared, bounded) key stays.
    api = _FakeBatchApi(reply=batch, generic_only=True)
    got = await HistoryMixin._fetch_historical_batch(
        SimpleNamespace(api=api), "BTCUSD_otc", 1_700_000_000,
        12000, 60, 1_700_000_002, 5, allow_generic_fallback=True)
    assert got == batch, got
    assert "candles_ready_BTCUSD_otc_1700000002" not in api.event_registry._events
    assert "candles_ready_BTCUSD_otc" in api.event_registry._events
    # Timeout path: no reply at all — the key is still removed.
    api = _FakeBatchApi(reply=None)
    got = await HistoryMixin._fetch_historical_batch(
        SimpleNamespace(api=api), "BTCUSD_otc", 1_700_000_000,
        12000, 60, 1_700_000_003, 0.2)
    assert got is None, got
    assert len(api.event_registry._events) == 0, api.event_registry._events
    # Late reply after a timeout must NOT resurrect the removed key.
    api = _FakeBatchApi(reply=batch, reply_delay=0.2)
    got = await HistoryMixin._fetch_historical_batch(
        SimpleNamespace(api=api), "BTCUSD_otc", 1_700_000_000,
        12000, 60, 1_700_000_004, 0.05)
    assert got is None, got
    await asyncio.sleep(0.3)
    assert len(api.event_registry._events) == 0, api.event_registry._events


def test_b_batch_removes_key():
    asyncio.run(_b_batch_removes_key())
    print("PASS (b) _fetch_historical_batch removes its one-shot key "
          "(success / timeout / fallback); late replies do not "
          "resurrect it; generic key left alone")


# ---- (c) tick drain ---------------------------------------------------

class _FakeTickApi:
    def __init__(self):
        self.realtime_price = defaultdict(list)


class _FakeTickClient:
    def __init__(self, api):
        self.api = api


def test_c1_drain_hands_over_and_empties():
    api = _FakeTickApi()
    api.realtime_price["BTCUSD_otc"] = [
        {"time": 1_700_000_001, "price": 100.0},
        {"time": 1_700_000_002, "price": 100.5},
    ]
    api.realtime_price["ETHUSD_otc"] = [{"time": 1_700_000_001, "price": 200.0}]
    session = SharedQuotexSession()
    session.client = _FakeTickClient(api)
    first = session.drain_generated_ticks()
    assert len(first["BTCUSD_otc"]) == 2 and len(first["ETHUSD_otc"]) == 1, first
    assert api.realtime_price["BTCUSD_otc"] == []
    assert api.realtime_price["ETHUSD_otc"] == []
    # Second drain is empty — no tick is ever re-processed.
    assert session.drain_generated_ticks() == {}
    # New ticks arrive alone (no loss, no duplicates).
    api.realtime_price["BTCUSD_otc"].append({"time": 1_700_000_003, "price": 101.0})
    second = session.drain_generated_ticks()
    assert len(second) == 1 and second["BTCUSD_otc"][0]["price"] == 101.0, second
    # The copy path still works and does not drain.
    api.realtime_price["BTCUSD_otc"].append({"time": 1_700_000_004, "price": 102.0})
    copied = session.generated_ticks()
    assert len(copied["BTCUSD_otc"]) == 1, copied
    assert len(api.realtime_price["BTCUSD_otc"]) == 1
    print("PASS (c1) drain hands ticks over, empties the buffer, and "
          "new ticks arrive alone; copy path untouched")


class _DrainBufferSession(FakeSession):
    """Ticks arrive into a real buffer between polls; drain pops it.
    generated_ticks() raises — if the poll loop used the copy path,
    this test fails loudly instead of silently passing."""

    def __init__(self, clock):
        super().__init__(event_from_poll=999, tail_candles=[])
        self.clock = clock
        self.buf = defaultdict(list)
        self.drains = 0

    def drain_generated_ticks(self):
        self.drains += 1
        now = int(self.clock.time())
        cur_min = now - (now % 60)
        self.buf["BTCUSD_otc"].append({"time": cur_min + 5, "price": 100.0})
        out = {a: list(v) for a, v in self.buf.items() if v}
        for a in out:
            self.buf[a] = []
        return out

    def generated_ticks(self):
        raise AssertionError("poll must drain, not copy")


def test_c2_poll_stores_each_minute_once_via_drain():
    db, tmp = _tmp_db()
    clock = _FakeClock(1_700_000_000)
    session = _DrainBufferSession(clock)
    real_time = live_stream.time
    live_stream.time = clock
    try:
        asyncio.run(live_stream.live_stream_loop(
            db=db, session_factory=lambda: session,
            sleep=_ClockSleep(clock, max_calls=200)))
    except _StopLoop:
        pass
    finally:
        live_stream.time = real_time
    # 200 polls at 1 s from :20 into a minute -> 3 closed minutes.
    assert session.drains == 200, session.drains
    assert all(not v for v in session.buf.values()), dict(session.buf)
    date_str = datetime.fromtimestamp(
        1_700_000_000, tz=timezone.utc).astimezone(
            timezone(timedelta(hours=6))).strftime("%Y-%m-%d")
    rows = db.get_candles("BTCUSD_otc", date_str)
    assert len(rows) == 3, [(r["time"], r["C"]) for r in rows]
    assert all(r["C"] == 100.0 for r in rows), rows
    print("PASS (c2) poll loop drains (200 drains, empty buffer) and "
          "stores each closed minute exactly once")


def test_c3_late_tick_still_updates_after_drain():
    db, tmp = _tmp_db()
    buckets, built_until = {}, {}
    base = 1_700_000_000 - (1_700_000_000 % 60)
    now_s = base + 120  # two minutes later: minute `base` closed
    ticks = {"BTCUSD_otc": [
        {"time": base + 5, "price": 100.0},
        {"time": base + 30, "price": 101.0},
    ]}
    n, _, _ = live_stream._store_tick_candles(
        db, ticks, 60, buckets, built_until, now_s)
    assert n == 1, n
    # A later poll (after a drain) brings a late tick for the built
    # minute, inside the 10-min Fix 80 window: close must update.
    late = {"BTCUSD_otc": [{"time": base + 55, "price": 105.0}]}
    n2, _, _ = live_stream._store_tick_candles(
        db, late, 60, buckets, built_until, now_s)
    assert n2 == 0, n2  # no new minute built
    date_str = datetime.fromtimestamp(
        base, tz=timezone.utc).astimezone(
            timezone(timedelta(hours=6))).strftime("%Y-%m-%d")
    rows = db.get_candles("BTCUSD_otc", date_str)
    assert len(rows) == 1 and rows[0]["C"] == 105.0, rows
    print("PASS (c3) late tick in a later poll still updates the "
          "tick-built minute (Fix 80 intact under drain)")


# ---- (d) heartbeat ----------------------------------------------------

class _FakeWSClient:
    """Stand-in for WebsocketClient: .wss returns self, send is a no-op."""

    def __init__(self):
        self.sent = []
        self.closed = 0

    @property
    def wss(self):
        return self

    async def send(self, data):
        self.sent.append(data)

    async def close(self):
        self.closed += 1


async def _d_on_open_cancels_old():
    api = QuotexAPI("market-qx.info", "u", "p", "en")
    api.websocket_client = _FakeWSClient()
    await api._on_open()
    first = api.heartbeat_task
    assert first is not None and not first.done(), first
    await api._on_open()
    second = api.heartbeat_task
    assert second is not None and second is not first, second
    await asyncio.sleep(0)
    assert first.done() and first.cancelled(), first
    assert not second.done(), second
    api._on_close(1000, "test")
    assert api.heartbeat_task is None
    assert api.state.status == WebsocketStatus.DISCONNECTED
    print("PASS (d1) second _on_open cancels the first heartbeat; "
          "_on_close clears it")


class _FakeWS:
    """A socket that is already closed and yields one empty recv."""

    def __init__(self):
        self.closed = True
        self.sent = []

    async def recv(self):
        return (b"", 0)

    async def send(self, data, flags=None):
        self.sent.append(data)

    async def close(self):
        self.closed = True


class _FakeWSSession:
    def __init__(self, ws):
        self.ws = ws
        self._closed = False

    async def ws_connect(self, url, headers=None, impersonate=None):
        return self.ws


class _FakeBrowser:
    def __init__(self, session):
        self._client = session

    async def ensure_client(self):
        return self._client


async def _d_clean_close_runs_on_close():
    api = QuotexAPI("market-qx.info", "u", "p", "en")
    ws = _FakeWS()
    api.browser = _FakeBrowser(_FakeWSSession(ws))
    client = WebsocketClient(
        api, reconnect_policy=ReconnectPolicy(
            enabled=True, base_delay=30, max_delay=30, stale_timeout=0))
    api.websocket_client = client
    await client._connect_once("ws://x", {}, None)
    assert client._open_count == 1, client._open_count
    assert api.state.status == WebsocketStatus.DISCONNECTED, api.state.status
    assert api.heartbeat_task is None, api.heartbeat_task


def test_d_heartbeat():
    asyncio.run(_d_on_open_cancels_old())
    asyncio.run(_d_clean_close_runs_on_close())
    print("PASS (d2) clean WS close runs _on_close (DISCONNECTED, "
          "heartbeat gone) — no orphaned task")


# ---- (e) close() ------------------------------------------------------

async def _e_run_forever_stops_when_closing():
    api = SimpleNamespace(
        state=SimpleNamespace(status=None),
        _on_error=lambda e: None)
    client = WebsocketClient(
        api, reconnect_policy=ReconnectPolicy(
            enabled=True, base_delay=30, max_delay=30, stale_timeout=0))
    calls = []

    async def _boom(url, headers, ssl):
        calls.append(1)
        raise RuntimeError("boom")

    client._connect_once = _boom
    # Already closing before the first iteration: no connect at all.
    client._closing = True
    await asyncio.wait_for(client.run_forever("ws://x"), timeout=2)
    assert calls == [], calls
    # Live cycle: connects fail, backoff is short, then close()
    # stops it — the connect count freezes after close.
    client._closing = False
    client.policy = ReconnectPolicy(
        enabled=True, base_delay=0.05, max_delay=0.05, stale_timeout=0)
    task = asyncio.create_task(client.run_forever("ws://x"))
    await asyncio.sleep(0.3)
    assert len(calls) >= 2, calls
    await client.close()
    frozen = len(calls)
    await asyncio.wait_for(task, timeout=2)
    await asyncio.sleep(0.3)
    assert len(calls) == frozen, (frozen, len(calls))
    print("PASS (e1) run_forever makes no connect once closing, and "
          "stops after close() (no spurious reconnect cycle)")


class _FakeBrowserClose:
    def __init__(self):
        self.closed = 0

    async def close(self):
        self.closed += 1


class _FakeWSClientClose:
    def __init__(self):
        self.closed = 0

    async def close(self):
        self.closed += 1


async def _e_api_close_cancels_task():
    api = QuotexAPI("market-qx.info", "u", "p", "en")
    browser = _FakeBrowserClose()
    ws_client = _FakeWSClientClose()
    api.browser = browser
    api.websocket_client = ws_client
    task = asyncio.create_task(asyncio.sleep(30))
    api._websocket_task = task
    await asyncio.wait_for(api.close(), timeout=5)
    assert task.done() and task.cancelled(), task
    assert browser.closed == 1 and ws_client.closed == 1
    print("PASS (e2) api.close() cancels + awaits its websocket task "
          "instead of letting it linger in backoff")


def test_e_close():
    asyncio.run(_e_run_forever_stops_when_closing())
    asyncio.run(_e_api_close_cancels_task())


# ---- (f) _mem_cache bound ---------------------------------------------

def test_f_mem_cache_bounded():
    quotex_client._mem_cache.clear()
    for i in range(70):
        quotex_client._mem_cache_put((f"A{i}", "2026-01-01"), [i])
    assert len(quotex_client._mem_cache) == quotex_client._MEM_CACHE_MAX
    assert ("A0", "2026-01-01") not in quotex_client._mem_cache
    assert ("A69", "2026-01-01") in quotex_client._mem_cache
    quotex_client._mem_cache.clear()
    print("PASS (f) _mem_cache capped at 64 entries, oldest evicted")


# ---- runner -----------------------------------------------------------

def main():
    tests = [
        ("(a) registry bounded", test_a_registry_bounded),
        ("(b) batch removes one-shot key", test_b_batch_removes_key),
        ("(c1) drain hands over + empties", test_c1_drain_hands_over_and_empties),
        ("(c2) poll stores once via drain", test_c2_poll_stores_each_minute_once_via_drain),
        ("(c3) late tick updates after drain", test_c3_late_tick_still_updates_after_drain),
        ("(d) heartbeat", test_d_heartbeat),
        ("(e) close()", test_e_close),
        ("(f) _mem_cache bounded", test_f_mem_cache_bounded),
    ]
    failed = 0
    for name, fn in tests:
        print(f"Fix 82 {name} ...")
        try:
            fn()
        except AssertionError as exc:
            failed += 1
            print(f"  FAIL: {exc}")
    print(f"\nFix 82: {len(tests) - failed}/{len(tests)} passed")
    return 1 if failed else 0


if __name__ == "__main__":
    raise SystemExit(main())
