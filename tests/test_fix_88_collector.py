"""Fix 88 (split Part 1) — ONE shared Quotex session for the
Collector Worker, DB-flag triggers, and the asset-list refresh.

Run: python tests/test_fix_88_collector.py

Tests (mock-based — NO real login, NO real credentials, NO bot
run, NO Render deploy):
a) connect() on an already-connected session does NOT build a new
   client or log in (prefers the live session); a dead socket
   falls through to a rebuild.
b) get_shared_session() returns the SAME instance across calls,
   and collector_loop / live_stream_loop use it by default.
c) A pending gapfill_request flag is picked up and fill_gaps runs
   on the shared session, then the flag becomes "done".
d) A pending catchup_request flag is picked up and run_catch_up
   runs on the shared session (no session closed), then "done".
e) A "done" flag is NOT re-run; a new pending request_id runs.
f) Asset-list refresh subscribes a NEW asset to the stream (and
   is a no-op when there is nothing new), and the poll loop sees
   an asset added mid-run.
g) close() on a shared session is a no-op (nobody logs out);
   close(force=True) still closes (process shutdown).
h) collector_main.py --check prints OK + config summary without
   connecting (subprocess).
"""
from __future__ import annotations

import asyncio
import json
import logging
import subprocess
import sys
import tempfile
from datetime import datetime
from pathlib import Path
from types import SimpleNamespace

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
sys.path.insert(0, str(Path(__file__).resolve().parent))

from tests.test_live_stream import (  # noqa: E402
    _CaptureHandler,
    _CountingSleep,
    _StopLoop,
    _tmp_db,
    FakeSession as _StreamFakeSession,
)
from tests.test_fix_56 import (  # noqa: E402
    _load_today_with_gaps,
    _range_hhmms,
    _tmp_collector_db,
)
from tests.test_fix_84 import _RecordingSleep  # noqa: E402
from tests.test_fix_85 import _FakeSsidStore  # noqa: E402
from tests.synthetic_data import make_day, to_raw  # noqa: E402

from bot import collector, config, live_stream  # noqa: E402
from bot.candles_db import DHAKA  # noqa: E402
from pyquotex.global_value import AuthStatus  # noqa: E402


# ---------------------------------------------------------------------------
# Fakes
# ---------------------------------------------------------------------------
class _LiveClient:
    """Scripted Quotex client WITH check_connect, so the prefer-live
    path can be tested both ways (live socket / dead socket)."""

    def __init__(self, results, check_connect=True):
        self.session_data = {"token": None, "cookies": None,
                             "user_agent": "UA"}
        self.results = results
        self.check_connect_result = check_connect
        self.connects = 0
        self.closed = 0
        self.subscribed = []
        self.api = SimpleNamespace(
            state=SimpleNamespace(
                auth_status=AuthStatus.NOT_AUTHENTICATED,
                websocket_error_reason=None))

    async def connect(self):
        self.connects += 1
        if self.results:
            ok, message, auth, new_token = self.results.pop(0)
        else:
            ok, message, auth = True, "ok", AuthStatus.AUTHENTICATED
            new_token = None
        self.api.state.auth_status = auth
        if new_token is not None:
            self.session_data["token"] = new_token
        return ok, message

    async def check_connect(self):
        return self.check_connect_result

    async def start_candles_stream(self, asset, period=60):
        self.subscribed.append(asset)

    async def close(self):
        self.closed += 1


def _live_session(store, results, check_connect=True):
    """A SharedQuotexSession wired to scripted live clients."""
    clients = []

    def factory(**kwargs):
        client = _LiveClient(results, check_connect)
        clients.append(client)
        return client

    session = collector.SharedQuotexSession(
        ssid_store=store, client_factory=factory)
    return session, clients


class _JobSession:
    """Fake session for the flag jobs: connects, fetches a full day
    of candles for any asset, records subscribes/closes. Marked
    shared=True like the real shared session."""

    def __init__(self, date_str):
        self.date_str = date_str
        self.connects = 0
        self.closed = 0
        self.subscribed = []
        self.shared = True

    async def connect(self):
        self.connects += 1
        return True

    async def get_open_assets(self):
        return ["USDMXN_otc"]

    async def fetch_asset_span(self, asset, seconds_back):
        return to_raw(make_day(asset, self.date_str, seed=100))

    async def start_asset_streams(self, assets, period=60):
        self.subscribed.append(list(assets))

    async def close(self):
        self.closed += 1
        return None


def _reset_fix88_state():
    """Clear the module-level Fix 88 state between tests."""
    collector.reset_shared_session()
    collector._STREAM_ASSETS.clear()
    collector._FLAG_PROCESSING.clear()
    collector._FLAG_POLL_TASK = None
    collector.clear_login_throttle()


# ---------------------------------------------------------------------------
# a) connect() prefers the live session
# ---------------------------------------------------------------------------
def test_connect_prefers_live_session():
    """a) A second connect() on an already-connected session builds
    NO new client and performs NO login — the live session is
    reused. When the socket is dead (check_connect False) it falls
    through and rebuilds (one new client, old one closed)."""
    _reset_fix88_state()
    try:
        store = _FakeSsidStore(
            db={"token": "SAVED-SSID", "cookies": "c=1",
                "user_agent": "UA"})
        session, clients = _live_session(
            store, [(True, "ok", AuthStatus.AUTHENTICATED, None)],
            check_connect=True)
        assert asyncio.run(session.connect()) is True
        assert len(clients) == 1 and clients[0].connects == 1
        # Second connect: live session preferred, no new client.
        assert asyncio.run(session.connect()) is True
        assert len(clients) == 1, \
            f"a live session must not build a new client, got {len(clients)}"
        assert clients[0].connects == 1, \
            f"a live session must not log in again, got {clients[0].connects}"
        # Dead socket: falls through to a rebuild (old client closed).
        clients[0].check_connect_result = False
        assert asyncio.run(session.connect()) is True
        assert len(clients) == 2, \
            f"a dead socket must rebuild the client, got {len(clients)}"
        assert clients[0].closed == 1, \
            "the dead client must be closed before the rebuild"
        assert clients[1].connects == 1
        print("PASS a) connect() prefers the live session (no new "
              "client, no login); dead socket rebuilds once")
    finally:
        _reset_fix88_state()


# ---------------------------------------------------------------------------
# b) the shared accessor + both loops use it
# ---------------------------------------------------------------------------
def test_shared_session_accessor_and_loop_defaults():
    """b) get_shared_session() returns the SAME instance across
    calls, and collector_loop / live_stream_loop use it when no
    session_factory is passed (the default factory IS the
    accessor)."""
    _reset_fix88_state()
    try:
        one = collector.get_shared_session()
        two = collector.get_shared_session()
        assert one is two, "the accessor must return one instance"
        assert one.shared is True, "the shared session must be marked shared"
        # collector_loop with the default factory (patched accessor
        # returns our fake, so no real login is attempted).
        db, tmpdb = _tmp_db()
        fake = _JobSession("2026-12-01")
        fake.connects = 0
        real_accessor = collector.get_shared_session
        collector.get_shared_session = lambda: fake
        try:
            sleep = _RecordingSleep(max_calls=2)
            try:
                asyncio.run(collector.collector_loop(db=db, sleep=sleep))
            except _StopLoop:
                pass
        finally:
            collector.get_shared_session = real_accessor
        assert fake.connects >= 1, \
            f"collector_loop must use the shared session, got {fake.connects} connects"
        # live_stream_loop with the default factory: one fake
        # instance, reused across a disconnect + reconnect.
        db2, tmpdb2 = _tmp_db()
        stream_fake = _StreamFakeSession(connected_polls=2)
        factory_calls = []

        def factory():
            factory_calls.append(stream_fake)
            return stream_fake

        real_stream_accessor = live_stream.get_shared_session
        live_stream.get_shared_session = factory
        try:
            sleep2 = _CountingSleep(max_calls=4)
            try:
                asyncio.run(live_stream.live_stream_loop(
                    db=db2, sleep=sleep2))
            except _StopLoop:
                pass
        finally:
            live_stream.get_shared_session = real_stream_accessor
        assert stream_fake.connects == 2, \
            f"stream must reconnect on the SAME session, got {stream_fake.connects} connects"
        assert all(s is stream_fake for s in factory_calls), \
            "every stream (re)connect must use the same instance"
        print("PASS b) get_shared_session() is one instance; "
              "collector_loop + live_stream_loop use it by default")
    finally:
        _reset_fix88_state()


# ---------------------------------------------------------------------------
# c) gapfill_request flag
# ---------------------------------------------------------------------------
def test_gapfill_request_flag():
    """c) A pending gapfill_request flag is picked up, fill_gaps
    runs on the shared session (which is NOT closed), the gap
    minutes land in the DB, and the flag becomes "done" with a
    result summary."""
    _reset_fix88_state()
    try:
        db = _tmp_collector_db()
        date = "2026-12-01"
        gap = _range_hhmms(3, 0, 180)  # 03:00-05:59 missing
        _load_today_with_gaps(db, "USDMXN_otc", date, gap,
                              seed_base=100, up_to="12:00")
        assert db.count_candles("USDMXN_otc", date) == 721 - 180
        session = _JobSession(date)
        db.set_state("gapfill_request", json.dumps({
            "request_id": "req-gap-1", "date": date,
            "assets": ["USDMXN_otc"],
            "requested_at": "2026-12-01T12:00:00+00:00",
            "requested_by": 1, "status": "pending"}))
        processed = asyncio.run(
            collector._process_request_flags(db, lambda: session))
        assert processed == ["req-gap-1"], processed
        assert session.connects == 1, \
            f"fill_gaps must run on the shared session, got {session.connects}"
        assert session.closed == 0, \
            "the shared session must NOT be closed by the flag job"
        assert db.count_candles("USDMXN_otc", date) == 1440, \
            "the gap minutes must be filled (the fake returns a full day)"
        flag = json.loads(db.get_state("gapfill_request"))
        assert flag["status"] == "done", flag
        assert flag["request_id"] == "req-gap-1", flag
        assert "filled 899 candles" in flag["result"], flag
        assert "(2 gap(s))" in flag["result"], flag
        assert flag.get("finished_at"), flag
        print("PASS c) pending gapfill_request runs fill_gaps on the "
              "shared session, flag becomes done (filled 899 candles)")
    finally:
        _reset_fix88_state()


# ---------------------------------------------------------------------------
# d) catchup_request flag
# ---------------------------------------------------------------------------
def test_catchup_request_flag():
    """d) A pending catchup_request flag is picked up, run_catch_up
    runs on the shared session (its three 'sessions' are the one
    shared instance and NONE is closed), and the flag becomes
    "done" with a result summary."""
    _reset_fix88_state()
    try:
        db = _tmp_collector_db()
        date = "2026-12-01"
        now = datetime(2026, 12, 1, 12, 0, tzinfo=DHAKA)
        gap = _range_hhmms(3, 0, 180)  # 180 missing min > threshold 120
        _load_today_with_gaps(db, "USDMXN_otc", date, gap,
                              seed_base=100, up_to="12:00")
        assert collector.catch_up_needed(db, now)[0] is True
        session = _JobSession(date)
        db.set_state("catchup_request", json.dumps({
            "request_id": "req-catchup-1",
            "requested_at": "2026-12-01T12:00:00+00:00",
            "requested_by": 1, "status": "pending"}))
        real_now = collector.dhaka_now
        collector.dhaka_now = lambda: now
        try:
            processed = asyncio.run(
                collector._process_request_flags(db, lambda: session))
        finally:
            collector.dhaka_now = real_now
        assert processed == ["req-catchup-1"], processed
        assert session.connects == 3, \
            f"catch-up must connect its 3 roles on the shared session, got {session.connects}"
        assert session.closed == 0, \
            "run_catch_up must NOT close the shared session"
        flag = json.loads(db.get_state("catchup_request"))
        assert flag["status"] == "done", flag
        assert "pass(es)" in flag["result"], flag
        assert flag.get("finished_at"), flag
        print("PASS d) pending catchup_request runs run_catch_up on "
              "the shared session (3 connects, 0 closes), flag done")
    finally:
        _reset_fix88_state()


# ---------------------------------------------------------------------------
# e) a "done" flag is NOT re-run
# ---------------------------------------------------------------------------
def test_done_flag_not_rerun():
    """e) A flag with status "done" is never run again — the
    session is not even connected. A NEW pending request_id runs
    normally."""
    _reset_fix88_state()
    try:
        db = _tmp_collector_db()
        date = "2026-12-01"
        _load_today_with_gaps(db, "USDMXN_otc", date, frozenset(),
                              seed_base=100, up_to="12:00")
        session = _JobSession(date)
        db.set_state("gapfill_request", json.dumps({
            "request_id": "req-done-1", "date": date,
            "assets": ["USDMXN_otc"],
            "requested_at": "2026-12-01T12:00:00+00:00",
            "requested_by": 1, "status": "done",
            "finished_at": "2026-12-01 12:00:00",
            "result": "filled 0 candles for 0 asset(s) (0 gap(s))"}))
        processed = asyncio.run(
            collector._process_request_flags(db, lambda: session))
        assert processed == [], processed
        assert session.connects == 0, \
            "a done flag must not connect at all"
        flag = json.loads(db.get_state("gapfill_request"))
        assert flag["result"] == ("filled 0 candles for 0 asset(s) "
                                  "(0 gap(s))"), flag
        # A new request (new request_id, pending) DOES run.
        db.set_state("gapfill_request", json.dumps({
            "request_id": "req-gap-2", "date": date,
            "assets": ["USDMXN_otc"],
            "requested_at": "2026-12-01T12:05:00+00:00",
            "requested_by": 1, "status": "pending"}))
        processed = asyncio.run(
            collector._process_request_flags(db, lambda: session))
        assert processed == ["req-gap-2"], processed
        assert session.connects == 1, session.connects
        print("PASS e) done flag is not re-run; a new pending "
              "request_id runs")
    finally:
        _reset_fix88_state()


# ---------------------------------------------------------------------------
# f) asset-list refresh + poll loop sees the new asset
# ---------------------------------------------------------------------------
def test_asset_refresh_and_poll_loop_sees_new_asset():
    """f) refresh_stream_subscriptions subscribes ONLY the asset
    the stream does not have yet (no-op when nothing is new), and
    the poll loop sees an asset added to the shared set mid-run
    (it logs the join and seeds it)."""
    _reset_fix88_state()
    try:
        collector.register_stream_assets(["BTCUSD_otc"])
        session = _JobSession("2026-12-01")
        new = asyncio.run(collector.refresh_stream_subscriptions(
            session, ["BTCUSD_otc", "ETHUSD_otc"]))
        assert new == ["ETHUSD_otc"], new
        assert session.subscribed == [["ETHUSD_otc"]], session.subscribed
        assert collector.get_stream_assets() == {"BTCUSD_otc",
                                                 "ETHUSD_otc"}
        # No-op when there is nothing new.
        new2 = asyncio.run(collector.refresh_stream_subscriptions(
            session, ["BTCUSD_otc", "ETHUSD_otc"]))
        assert new2 == [], new2
        assert len(session.subscribed) == 1, session.subscribed
        # The poll loop sees an asset added mid-run: the injected
        # sleep adds XRPUSD_otc to the shared set on its 2nd call,
        # the next poll logs the join.
        db, tmpdb = _tmp_db()
        stream_session = _StreamFakeSession(
            event_from_poll=999, tail_candles=[])
        cap = _CaptureHandler(level=logging.INFO)
        logger = logging.getLogger("littlematrix.live_stream")
        logger.addHandler(cap)
        logger.setLevel(logging.INFO)

        class _AddAssetSleep:
            """Fake sleep: adds XRPUSD_otc to the stream set on the
            2nd call (the collector's mid-run refresh), then stops
            the loop on the 4th."""

            def __init__(self):
                self.calls = 0

            async def __call__(self, seconds):
                self.calls += 1
                if self.calls == 2:
                    collector.register_stream_assets(["XRPUSD_otc"])
                if self.calls > 3:
                    raise _StopLoop

        try:
            asyncio.run(live_stream._poll_loop(
                db, stream_session, _AddAssetSleep(),
                assets=collector.stream_subscriptions()))
        except _StopLoop:
            pass
        finally:
            logger.removeHandler(cap)
        assert any("XRPUSD_otc" in line and "joined the poll loop" in line
                   for line in cap.records), cap.records
        print("PASS f) refresh subscribes only the NEW asset (no-op "
              "otherwise); poll loop sees a mid-run addition")
    finally:
        _reset_fix88_state()


# ---------------------------------------------------------------------------
# g) close() on a shared session is a no-op
# ---------------------------------------------------------------------------
def test_shared_session_close_is_noop():
    """g) close() on the shared session does NOT close the client
    (nobody logs out during normal operation); close(force=True)
    still closes it (process shutdown). A non-shared session
    closes exactly as before."""
    _reset_fix88_state()
    try:
        store = _FakeSsidStore(
            db={"token": "SAVED-SSID", "cookies": "c=1",
                "user_agent": "UA"})
        session, clients = _live_session(
            store, [(True, "ok", AuthStatus.AUTHENTICATED, None)],
            check_connect=True)
        assert asyncio.run(session.connect()) is True
        assert session.client is clients[0]
        session.shared = True
        asyncio.run(session.close())
        assert session.client is clients[0], \
            "close() on a shared session must not drop the client"
        assert session.connected is True, \
            "close() on a shared session must not mark it disconnected"
        assert clients[0].closed == 0
        asyncio.run(session.close(force=True))
        assert session.client is None, \
            "close(force=True) must close the shared session"
        assert clients[0].closed == 1
        # Non-shared control: close() works as before.
        session2, clients2 = _live_session(
            store, [(True, "ok", AuthStatus.AUTHENTICATED, None)],
            check_connect=True)
        assert asyncio.run(session2.connect()) is True
        asyncio.run(session2.close())
        assert session2.client is None and clients2[0].closed == 1
        print("PASS g) shared close() is a no-op; close(force=True) "
              "closes; non-shared close() unchanged")
    finally:
        _reset_fix88_state()


# ---------------------------------------------------------------------------
# h) collector_main.py --check
# ---------------------------------------------------------------------------
def test_collector_main_check():
    """h) `python collector_main.py --check` prints OK + a config
    summary without connecting to Quotex or the DB (subprocess,
    no network)."""
    root = Path(__file__).resolve().parent.parent
    proc = subprocess.run(
        [sys.executable, str(root / "collector_main.py"), "--check"],
        cwd=str(root), capture_output=True, text=True, timeout=60)
    assert proc.returncode == 0, proc.stderr
    assert "OK: collector worker imports work" in proc.stdout, proc.stdout
    assert "MODE: collector worker (Fix 88 Part 1)" in proc.stdout, \
        proc.stdout
    assert "DATA_MODE:" in proc.stdout and "COLLECTOR_ENABLED:" in proc.stdout
    print("PASS h) collector_main.py --check prints OK + config "
          "summary (no connection)")


if __name__ == "__main__":
    test_connect_prefers_live_session()
    test_shared_session_accessor_and_loop_defaults()
    test_gapfill_request_flag()
    test_catchup_request_flag()
    test_done_flag_not_rerun()
    test_asset_refresh_and_poll_loop_sees_new_asset()
    test_shared_session_close_is_noop()
    test_collector_main_check()
    print("FIX 88 OK — 8/8")
