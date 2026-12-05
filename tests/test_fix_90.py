"""Fix 90 (the owner, 2026-12-05): the 429 reconnect-STORM fix.

On 2026-12-05 the live stream died ~18:38 and the vendored WS
client reconnected ~28 times ~2s apart (the server closed the
socket ~0.65s after every connect) until Quotex answered 429.
The stream's "resting 10 minutes" warning fired — but the
client's OWN background retry loop kept retrying upgrades in
the background, extending the throttle (the known Fix 84
limitation). Then a Worker restart forced a new login with an
expired SSID -> 403 loop.

Fix 90:
(a) on a 429, DESTROY the WS client first (kills its background
    retry loop — no logout, SSID kept), then hard-rest 10 min
    with ZERO connection attempts, then exactly ONE retry;
(b) consecutive 429s escalate the rest: 10 -> 20 -> 30 min (cap);
(c) non-429 disconnects back off on the ladder
    10 -> 30 -> 60 -> 120 -> 300s (cap) — no more ~2s bursts;
(d) a WS-upgrade 429 (plain RuntimeError) destroys + rests like
    a QuotexRateLimited 429;
(e) a long clean run (>300s) resets the 429 streak to 10 min;
(f) destroy_websocket() on the shared session closes the client,
    drops it, and NEVER wipes the SSID (a 429 is not a dead SSID);
(g) the shared session builds its pyquotex client with the
    vendored auto-reconnect DISABLED — the live-stream loop is
    the single reconnect authority.

Run: .venv-test/bin/python tests/test_fix_90.py
"""
from __future__ import annotations

import asyncio
import sys
from datetime import datetime
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
sys.path.insert(0, str(Path(__file__).resolve().parent))

from tests.test_live_stream import (  # noqa: E402
    _ClockSleep,
    _FakeClock,
    _StopLoop,
    _TickScriptSession,
    _tmp_db,
)

from bot import collector, live_stream  # noqa: E402
from bot.quotex_client import QuotexRateLimited  # noqa: E402


class _RecordingSleep:
    """Fake sleep that records durations and raises _StopLoop after
    max_calls (same shape as test_fix_84's)."""

    def __init__(self, max_calls):
        self.sleeps = []
        self.max_calls = max_calls

    async def __call__(self, seconds):
        self.sleeps.append(seconds)
        if len(self.sleeps) > self.max_calls:
            raise _StopLoop


class _FailConnectSession:
    """Fake session whose connect() always raises `error`, and
    which records destroy_websocket() calls."""

    def __init__(self, error, calls, destroys):
        self.error = error
        self.calls = calls
        self.destroys = destroys

    async def connect(self):
        self.calls["connects"] += 1
        raise self.error

    async def destroy_websocket(self):
        self.destroys["n"] += 1

    async def get_open_assets(self):
        return ["BTCUSD_otc"]

    async def start_asset_streams(self, assets, period=60):
        return None

    def generated_candles(self):
        return {}

    def generated_ticks(self):
        return {}

    async def is_connected(self):
        return True

    async def fetch_asset_span(self, asset, seconds_back):
        return []

    async def close(self):
        return None


def _run_loop(db, factory, sleep):
    """Run live_stream_loop until the fake sleep stops it."""
    try:
        asyncio.run(live_stream.live_stream_loop(
            db=db, session_factory=factory, sleep=sleep))
    except _StopLoop:
        pass
    finally:
        collector.clear_login_throttle()


def test_fix90_429_destroys_then_one_retry():
    """a) A 429 destroys the WS client, rests 600s, then makes
    exactly ONE retry — zero connection attempts during the rest
    (the loop is single-threaded: connects == 2 with exactly one
    600s sleep between them)."""
    db, tmp = _tmp_db()
    calls = {"connects": 0}
    destroys = {"n": 0}

    def factory():
        return _FailConnectSession(
            QuotexRateLimited("Quotex temporarily blocked us (429)."),
            calls, destroys)

    sleep = _RecordingSleep(1)
    _run_loop(db, factory, sleep)
    # sleeps: [600 (streak 1), 1200 (streak 2 — the retry 429ed
    # again)]. The first rest is 600 and exactly one connect (the
    # retry) happened after it.
    assert sleep.sleeps == [600, 1200], sleep.sleeps
    assert calls["connects"] == 2, calls
    assert destroys["n"] == 2, destroys
    print("PASS Fix 90a) 429 destroys WS client, rests 600s, exactly "
          "one retry after the rest (0 attempts during the rest)")


def test_fix90_429_rest_escalates_and_caps():
    """b) Consecutive 429s escalate the rest 600 -> 1200 -> 1800
    and CAP at 1800 (the 4th 429 rests 1800 again, not 2400)."""
    db, tmp = _tmp_db()
    calls = {"connects": 0}
    destroys = {"n": 0}

    def factory():
        return _FailConnectSession(
            QuotexRateLimited("Quotex temporarily blocked us (429)."),
            calls, destroys)

    sleep = _RecordingSleep(3)
    _run_loop(db, factory, sleep)
    assert sleep.sleeps == [600, 1200, 1800, 1800], sleep.sleeps
    assert calls["connects"] == 4, calls
    assert destroys["n"] == 4, destroys
    print("PASS Fix 90b) 429 rest escalates 600 -> 1200 -> 1800s "
          "and caps at 1800s")


def test_fix90_transient_backoff_ladder_caps():
    """c) Non-429 disconnects climb the ladder 10 -> 30 -> 60 ->
    120 -> 300 and CAP at 300 — no more ~2s bursts, no doubling."""
    db, tmp = _tmp_db()
    calls = {"connects": 0}
    destroys = {"n": 0}

    def factory():
        return _FailConnectSession(RuntimeError("boom"), calls, destroys)

    sleep = _RecordingSleep(5)
    _run_loop(db, factory, sleep)
    assert sleep.sleeps == [10, 30, 60, 120, 300, 300], sleep.sleeps
    assert calls["connects"] == 6, calls
    assert destroys["n"] == 0, destroys  # no destroy on transient
    print("PASS Fix 90c) transient backoff ladder 10 -> 30 -> 60 -> "
          "120 -> 300s, capped at 300s")


def test_fix90_ws_upgrade_429_destroys_and_rests():
    """d) A WS-upgrade 429 (plain RuntimeError, not
    QuotexRateLimited) destroys + rests exactly like a 429."""
    db, tmp = _tmp_db()
    calls = {"connects": 0}
    destroys = {"n": 0}
    error = RuntimeError(
        "Quotex login failed: Failed to perform, curl: (22) Refused "
        "WebSocket upgrade: 429")

    def factory():
        return _FailConnectSession(error, calls, destroys)

    sleep = _RecordingSleep(1)
    _run_loop(db, factory, sleep)
    assert sleep.sleeps == [600, 1200], sleep.sleeps
    assert calls["connects"] == 2, calls
    assert destroys["n"] == 2, destroys
    print("PASS Fix 90d) WS-upgrade 429 destroys WS client and rests "
          "600s like a QuotexRateLimited 429")


class _RecordingClockSleep:
    """Fake sleep that records durations AND advances the fake
    clock — so the loop's fake-time behaviour (long clean run)
    can be driven while the sleep durations stay assertable."""

    def __init__(self, clock, max_calls):
        self.clock = clock
        self.sleeps = []
        self.calls = 0
        self.max_calls = max_calls

    async def __call__(self, seconds):
        self.calls += 1
        self.sleeps.append(seconds)
        if self.calls > self.max_calls:
            raise _StopLoop
        self.clock.advance(seconds)


class _Scripted429Session(_TickScriptSession):
    """connect #1 and #3 raise 429; connect #2 succeeds and the
    run lasts >300 fake seconds (connected_polls=305) before the
    socket drops."""

    def __init__(self, clock, eth_stop):
        super().__init__(clock, eth_stop)
        self.connect_calls = 0
        self.destroys = 0
        self.connected_polls = 305

    async def connect(self):
        self.connect_calls += 1
        if self.connect_calls in (1, 3):
            raise QuotexRateLimited(
                "Quotex temporarily blocked us (429).")
        return await super().connect()

    async def destroy_websocket(self):
        self.destroys += 1


def test_fix90_clean_run_resets_429_streak():
    """e) A long clean run (>300 fake seconds) resets the 429
    streak: the 429 after it rests 600s again, not 1200s."""
    start = int(datetime(2026, 12, 5, 12, 0).timestamp())
    db, tmp = _tmp_db()
    clock = _FakeClock(start)
    session = _Scripted429Session(clock, start + 100000)
    sleep = _RecordingClockSleep(clock, 308)
    real_time = live_stream.time
    live_stream.time = clock
    try:
        _run_loop(db, lambda: session, sleep)
    finally:
        live_stream.time = real_time
    # sleeps: [600 (first 429 rest)] + ~306 x 1s polls + [10
    # (backoff after the clean run), 600 (second 429 rest)].
    assert sleep.sleeps[0] == 600, sleep.sleeps[:3]
    assert sleep.sleeps[-2:] == [10, 600], sleep.sleeps[-4:]
    assert sum(1 for s in sleep.sleeps if s == 1) >= 300, sleep.sleeps
    assert session.connect_calls == 3, session.connect_calls
    assert session.destroys == 2, session.destroys
    print("PASS Fix 90e) long clean run resets the 429 streak: "
          "429 after it rests 600s again")


class _FakeWsClient:
    """Minimal fake pyquotex client for destroy_websocket()."""

    def __init__(self, *args, **kwargs):
        self.closed = 0
        self.session_data = {"token": "FAKE-TOKEN",
                             "cookies": "c", "user_agent": "ua"}

    async def close(self):
        self.closed += 1


class _RecordingSsidStore:
    """Fake SSID store: records clears, keeps the saved token."""

    def __init__(self):
        self.saved = {"token": "FAKE-TOKEN",
                      "cookies": "c", "user_agent": "ua"}
        self.clears = 0

    def load(self):
        return dict(self.saved)

    def save(self, data):
        self.saved = dict(data)

    def clear(self):
        self.clears += 1
        self.saved = {}


def test_fix90_destroy_keeps_ssid():
    """f) destroy_websocket() closes + drops the client but NEVER
    wipes the SSID (a 429 is a rate limit, not a dead SSID)."""
    store = _RecordingSsidStore()
    session = collector.SharedQuotexSession(
        ssid_store=store, client_factory=_FakeWsClient)
    client = _FakeWsClient()
    session.client = client
    session.connected = True
    asyncio.run(session.destroy_websocket())
    assert client.closed == 1, client.closed
    assert session.client is None
    assert session.connected is False
    assert store.clears == 0, store.clears
    assert store.saved.get("token") == "FAKE-TOKEN", store.saved
    print("PASS Fix 90f) destroy_websocket closes + drops the client, "
          "SSID store untouched (no wipe on 429)")


class _PolicyClient:
    """Fake pyquotex client that records its reconnect policy."""

    def __init__(self, *args, **kwargs):
        self.reconnect_policy = None


def test_fix90_shared_client_disables_auto_reconnect():
    """g) _build_client() sets ReconnectPolicy(enabled=False) on
    the built client — the vendored WS loop never retries on its
    own; the live-stream loop is the single reconnect authority."""
    session = collector.SharedQuotexSession(
        client_factory=_PolicyClient)
    built = session._build_client()
    assert built.reconnect_policy is not None
    assert built.reconnect_policy.enabled is False, \
        built.reconnect_policy
    print("PASS Fix 90g) shared client built with auto-reconnect "
          "disabled (ReconnectPolicy enabled=False)")


def main():
    tests = [
        ("(a) 429 destroys, rests 600s, one retry",
         test_fix90_429_destroys_then_one_retry),
        ("(b) 429 rest escalates 600 -> 1200 -> 1800 (cap)",
         test_fix90_429_rest_escalates_and_caps),
        ("(c) transient backoff ladder 10->30->60->120->300 (cap)",
         test_fix90_transient_backoff_ladder_caps),
        ("(d) WS-upgrade 429 destroys + rests 600s",
         test_fix90_ws_upgrade_429_destroys_and_rests),
        ("(e) long clean run resets the 429 streak",
         test_fix90_clean_run_resets_429_streak),
        ("(f) destroy_websocket keeps the SSID",
         test_fix90_destroy_keeps_ssid),
        ("(g) shared client disables auto-reconnect",
         test_fix90_shared_client_disables_auto_reconnect),
    ]
    failed = 0
    for name, fn in tests:
        print(f"Fix 90 {name} ...")
        try:
            fn()
        except AssertionError as exc:
            failed += 1
            print(f"  FAIL: {exc}")
    print(f"\nFix 90: {len(tests) - failed}/{len(tests)} passed")
    return 1 if failed else 0


if __name__ == "__main__":
    raise SystemExit(main())
