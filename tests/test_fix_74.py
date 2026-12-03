"""Fix 74 — Binance Pay auto-verify premium (the owner, 2026-12-03
16:36; CONFIRMED 16:43 on the research-update route).

Route (Saiful's research update, 16:41): NO merchant API — it
only sees the merchant's own created orders. The Spot API
GET /sapi/v1/pay/transactions with the owner's READ-ONLY key
(env BINANCE_API_KEY / BINANCE_API_SECRET) reads his own Pay
history. Matching: (1) direct on transactionId / Order ID;
(2) fallback on amount + currency + time window + payer.
One Order ID grants premium once (DB-stored); keys missing ->
manual approval flow, auto-verify inert.

Run: .venv-test/bin/python tests/test_fix_74.py

Handler tests drive text_message end-to-end (flow premium_txn)
with binance_pay.fetch_pay_transactions monkeypatched to canned
rows — the real verify logic runs; only the network is faked.
Unit tests call verify_payment directly with rows + a fixed now.

(a) success (direct orderId match) -> premium granted for
    exactly the plan days; used order recorded; admin notified.
(b) wrong amount -> rejected with reason, no grant.
(c) wrong recipient -> rejected, no grant.
(d) failed status -> mock returns no rows (payment never
    arrived) -> rejected not_found, no grant.
(e) already-used Order ID -> second use rejected, premium_until
    unchanged.
(f) keys missing -> manual approval flow exactly (request saved,
    admin notified, the Binance fetch never called).
(g) direct transactionId match grants premium.
(h) fallback amount + currency + time + payer match grants
    premium (pasted ID matches no row).
(i) same amount but different payer -> rejected: the only
    same-amount row is already claimed by another payer, so the
    fallback must not grant it (the transactionId guard).
(j) unit: HMAC signing (URL, X-MBX-APIKEY header, signature).
(k) unit: orderId / transactionId matching variants + wrong_type
    (PAY row) + wrong_direction (outgoing) + check_failed.
"""
from __future__ import annotations

import hashlib
import hmac
import sys
import time
import urllib.parse
from datetime import datetime, timedelta
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
sys.path.insert(0, str(Path(__file__).resolve().parent))

from test_auto_live import _setup_users as _setup_users_al  # noqa: E402
from test_multiselect import FakeContext, _send_text  # noqa: E402

from bot import binance_pay, config, database  # noqa: E402

USER = 999
ADMIN = 123
PAY_ID = "968213178"
ORDER_ID = "468352068318306304"
TX_ID = "M_P_71505104267788288"
NOW_MS = 1764768000000  # fixed "now" for unit tests (2026-12-03)
PLAN_DAYS = 1
PLAN_PRICE = 2


def _row(**kw):
    """One canned Pay-history row: a $2 C2C USDT payment to the
    owner, 5 minutes ago, from payer 1001 — unless overridden."""
    row = {
        "orderId": ORDER_ID,
        "transactionId": TX_ID,
        "orderType": "C2C",
        "amount": "2",
        "currency": "USDT",
        "transactionTime": NOW_MS - 5 * 60 * 1000,
        "payerInfo": {"binanceId": "1001"},
        "receiverInfo": {"accountId": PAY_ID},
    }
    row.update(kw)
    return row


def _live_row(**kw):
    """Same, but timed against the REAL clock — the handler path
    calls verify_payment without now_ms, so fallback rows must
    be within 120 minutes of real now."""
    now_ms = int(time.time() * 1000)
    return _row(transactionTime=now_ms - 10 * 60 * 1000, **kw)


class _Keys:
    """Set the Binance Spot API keys on config; restore after."""

    def __enter__(self):
        self.old = (config.BINANCE_API_KEY, config.BINANCE_API_SECRET,
                    config.ADMIN_USER_IDS, config.BINANCE_PAY_ID)
        config.BINANCE_API_KEY = "test-key"
        config.BINANCE_API_SECRET = "test-secret"
        config.ADMIN_USER_IDS = {ADMIN}
        # The recipient check only runs when BINANCE_PAY_ID is
        # configured (in production Render it is 968213178).
        config.BINANCE_PAY_ID = PAY_ID
        return self

    def __exit__(self, *exc):
        (config.BINANCE_API_KEY, config.BINANCE_API_SECRET,
         config.ADMIN_USER_IDS, config.BINANCE_PAY_ID) = self.old
        return False


class _Fetch:
    """Monkeypatch binance_pay.fetch_pay_transactions to return
    canned rows (or raise, for the check_failed path)."""

    def __init__(self, rows=None, exc=None):
        self.rows = rows
        self.exc = exc
        self.calls = 0

    def __enter__(self):
        self.old = binance_pay.fetch_pay_transactions
        fetch = self

        def _fake(api_key, api_secret, start_ms, end_ms, limit=100):
            fetch.calls += 1
            if fetch.exc is not None:
                raise fetch.exc
            return fetch.rows

        binance_pay.fetch_pay_transactions = _fake
        return self

    def __exit__(self, *exc):
        binance_pay.fetch_pay_transactions = self.old
        return False


def _premium_ctx(plan_days=PLAN_DAYS, plan_price=PLAN_PRICE):
    ctx = FakeContext()
    ctx.user_data["flow"] = "premium_txn"
    ctx.user_data["premium_plan_days"] = plan_days
    ctx.user_data["premium_plan_price"] = plan_price
    return ctx


def _paste(ctx, text):
    return _send_text(ctx, text)


def _until():
    return database.get_or_create_user(USER).get("premium_until")


def _days_until(until):
    if not until:
        return None
    return (datetime.fromisoformat(until) - datetime.now()
            ).total_seconds() / 86400.0


def test_a_success_direct_grants_exact_days():
    """(a) Direct orderId match -> premium for exactly the plan
    days, order recorded, admin notified."""
    restore = _setup_users_al()
    try:
        assert _until() is None
        with _Keys(), _Fetch(rows=[_live_row()]):
            ctx = _premium_ctx()
            upd = _paste(ctx, ORDER_ID)
        # The grant lands on the edited working message.
        joined = " ".join(upd.message.working.texts)
        assert "active for 1 day" in joined, joined
        assert "Payment verified" in joined, joined
        days = _days_until(_until())
        assert days is not None and 0.9 < days <= 1.0, days
        assert database.is_binance_order_used(ORDER_ID)
        assert ctx.user_data.get("flow") is None
        admin_texts = [t for cid, t in ctx.bot.messages if cid == ADMIN]
        assert admin_texts and "Auto-verified" in admin_texts[0], admin_texts
        assert ORDER_ID in admin_texts[0]
    finally:
        restore()


def test_b_wrong_amount_rejected():
    """(b) Payment of $3 for a $2 plan -> rejected with the reason,
    no grant, order NOT marked used (the user may re-pick the
    $3 plan and re-paste the same ID)."""
    restore = _setup_users_al()
    try:
        with _Keys(), _Fetch(rows=[_live_row(amount="3")]):
            ctx = _premium_ctx()
            upd = _paste(ctx, ORDER_ID)
        joined = " ".join(upd.message.working.texts)
        assert "was $3" in joined and "costs $2" in joined, joined
        assert _until() is None
        assert not database.is_binance_order_used(ORDER_ID)
        assert ctx.user_data.get("flow") == "premium_txn"
    finally:
        restore()


def test_c_wrong_recipient_rejected():
    """(c) Payment to a different Pay ID -> rejected, no grant."""
    restore = _setup_users_al()
    try:
        with _Keys(), _Fetch(rows=[_live_row(
                receiverInfo={"accountId": "111111111"})]):
            ctx = _premium_ctx()
            upd = _paste(ctx, ORDER_ID)
        joined = " ".join(upd.message.working.texts)
        assert "different Binance Pay ID" in joined, joined
        assert _until() is None
        assert not database.is_binance_order_used(ORDER_ID)
    finally:
        restore()


def test_d_failed_status_rejected():
    """(d) The payment never arrived (empty history / no matching
    row) -> not_found, no grant. The Spot history endpoint has
    no per-row status field — a failed transfer never lands in
    the history, so absence IS the failed-status signal."""
    restore = _setup_users_al()
    try:
        with _Keys(), _Fetch(rows=[]):
            ctx = _premium_ctx()
            upd = _paste(ctx, ORDER_ID)
        joined = " ".join(upd.message.working.texts)
        assert "No payment with this Order ID" in joined, joined
        assert _until() is None
    finally:
        restore()


def test_e_already_used_rejected():
    """(e) The same Order ID twice: the first paste grants, the
    second is rejected and premium_until does not move."""
    restore = _setup_users_al()
    try:
        with _Keys(), _Fetch(rows=[_live_row()]):
            ctx = _premium_ctx()
            _paste(ctx, ORDER_ID)
        first_until = _until()
        assert first_until is not None
        with _Keys(), _Fetch(rows=[_live_row()]):
            ctx = _premium_ctx()
            upd = _paste(ctx, ORDER_ID)
        joined = " ".join(upd.message.texts)
        assert "already used" in joined, joined
        assert _until() == first_until
    finally:
        restore()


def test_f_keys_missing_manual_flow():
    """(f) No Binance keys -> the manual flow runs EXACTLY as
    before: request saved, admin notified, the Binance fetch
    never called (a raising stub proves it)."""
    restore = _setup_users_al()
    try:
        old_key, old_secret = config.BINANCE_API_KEY, config.BINANCE_API_SECRET
        old_admins = config.ADMIN_USER_IDS
        config.BINANCE_API_KEY = ""
        config.BINANCE_API_SECRET = ""
        config.ADMIN_USER_IDS = {ADMIN}
        try:
            with _Fetch(exc=AssertionError("fetch must not run")) as fetch:
                ctx = _premium_ctx()
                upd = _paste(ctx, ORDER_ID)
            assert fetch.calls == 0
            joined = " ".join(upd.message.texts)
            assert "Transaction ID saved" in joined, joined
            assert _until() is None
            assert not database.is_binance_order_used(ORDER_ID)
            rows = database._execute(
                "SELECT txn_hash, days FROM premium_requests "
                "WHERE telegram_id=?", (USER,)).fetchall()
            assert rows and rows[0][0] == ORDER_ID and rows[0][1] == 1, rows
            admin_texts = [t for cid, t in ctx.bot.messages]
            assert admin_texts and "Premium request" in admin_texts[0], admin_texts
            assert ctx.user_data.get("flow") is None
        finally:
            config.BINANCE_API_KEY, config.BINANCE_API_SECRET = \
                old_key, old_secret
            config.ADMIN_USER_IDS = old_admins
    finally:
        restore()


def test_g_direct_transaction_id_match_grants():
    """(g) The pasted ID is the transactionId (M_P_... form) and
    the row's orderId is different — direct match on the
    transactionId still grants."""
    restore = _setup_users_al()
    try:
        row = _live_row(orderId="999999999999999999")
        with _Keys(), _Fetch(rows=[row]):
            ctx = _premium_ctx()
            upd = _paste(ctx, TX_ID)
        joined = " ".join(upd.message.working.texts)
        assert "active for 1 day" in joined, joined
        assert _until() is not None
        assert database.is_binance_order_used(TX_ID)
    finally:
        restore()


def test_h_fallback_match_grants():
    """(h) The pasted Order ID matches NO row (app ID differs
    from the API's transactionId) — the fallback (exact $2 USDT
    C2C payment, 10 min ago, identified payer) grants."""
    restore = _setup_users_al()
    try:
        row = _live_row(orderId="111111111111111111",
                        transactionId="M_P_22222222222222222")
        with _Keys(), _Fetch(rows=[row]):
            ctx = _premium_ctx()
            upd = _paste(ctx, ORDER_ID)
        joined = " ".join(upd.message.working.texts)
        assert "active for 1 day" in joined, joined
        assert _until() is not None
        # The fallback row's transaction is now spent too.
        assert database.is_binance_tx_used("M_P_22222222222222222")
    finally:
        restore()


def test_i_same_amount_different_payer_rejected():
    """(i) Same amount, different payer: the only $2 row in the
    history is another payer's payment, already claimed (its
    transactionId is spent). The fallback must NOT grant it to
    this user — the paste is rejected and nothing moves."""
    restore = _setup_users_al()
    try:
        # Another payer's $2 payment, already claimed by them.
        assert database.mark_binance_order_used(
            "555555555555555555", 777, 2, 1, amount="2",
            currency="USDT", transaction_id="M_P_33333333333333333")
        row = _live_row(orderId="444444444444444444",
                        transactionId="M_P_33333333333333333",
                        payerInfo={"binanceId": "2002"})
        with _Keys(), _Fetch(rows=[row]):
            ctx = _premium_ctx()
            upd = _paste(ctx, ORDER_ID)
        joined = " ".join(upd.message.working.texts)
        assert "already used" in joined, joined
        assert _until() is None
    finally:
        restore()


def test_j_signing():
    """(j) The signed request: URL is the real Spot endpoint,
    the X-MBX-APIKEY header carries the key, and the signature
    is HMAC-SHA256 of the query string."""
    import urllib.request

    seen = {}

    class _Resp:
        def __enter__(self):
            return self

        def __exit__(self, *exc):
            return False

        def read(self):
            return b'{"data": []}'

    old_urlopen = urllib.request.urlopen

    def _fake_urlopen(req, timeout=None):
        seen["url"] = req.full_url
        seen["key"] = req.get_header("X-mbx-apikey")
        return _Resp()

    urllib.request.urlopen = _fake_urlopen
    try:
        rows = binance_pay.fetch_pay_transactions(
            "test-key", "test-secret", 1000, 2000)
    finally:
        urllib.request.urlopen = old_urlopen
    assert rows == []
    assert seen["url"].startswith(
        "https://api.binance.com/sapi/v1/pay/transactions?"), seen["url"]
    assert seen["key"] == "test-key"
    query = urllib.parse.urlparse(seen["url"]).query
    params = dict(urllib.parse.parse_qsl(query))
    sig = params.pop("signature")
    expect = hmac.new(b"test-secret",
                      urllib.parse.urlencode(params).encode(),
                      hashlib.sha256).hexdigest()
    assert sig == expect, (sig, expect)
    assert params["startTime"] == "1000" and params["endTime"] == "2000"


def test_k_unit_matching_variants():
    """(k) Unit-level: direct match via orderId, via the
    transactionId numeric part, via the pasted M_P_ form;
    wrong_type (a PAY merchant row), wrong_direction (an
    outgoing payment), check_failed (Binance unreachable),
    and the fallback window (a 3-hour-old payment does not
    match)."""
    # Direct via orderId.
    r = binance_pay.verify_payment(ORDER_ID, 2, rows=[_row()],
                                   pay_id=PAY_ID, now_ms=NOW_MS)
    assert r["ok"] and r["matched"] == "direct", r
    # Direct via the transactionId numeric part.
    r = binance_pay.verify_payment("71505104267788288", 2, rows=[_row()],
                                   pay_id=PAY_ID, now_ms=NOW_MS)
    assert r["ok"] and r["matched"] == "direct", r
    # Direct via the pasted M_P_ form.
    r = binance_pay.verify_payment(TX_ID, 2, rows=[_row()],
                                   pay_id=PAY_ID, now_ms=NOW_MS)
    assert r["ok"] and r["matched"] == "direct", r
    # A PAY (merchant) row with the right ID is not this flow.
    r = binance_pay.verify_payment(ORDER_ID, 2,
                                   rows=[_row(orderType="PAY")],
                                   pay_id=PAY_ID, now_ms=NOW_MS)
    assert not r["ok"] and r["reason"] == "wrong_type", r
    # An outgoing payment (negative amount) is not income.
    r = binance_pay.verify_payment(ORDER_ID, 2,
                                   rows=[_row(amount="-2")],
                                   pay_id=PAY_ID, now_ms=NOW_MS)
    assert not r["ok"] and r["reason"] == "wrong_direction", r
    # Binance unreachable -> transient check_failed, nothing
    # consumed, the user can paste again.
    with _Fetch(exc=RuntimeError("boom")):
        r = binance_pay.verify_payment(ORDER_ID, 2, pay_id=PAY_ID,
                                       now_ms=NOW_MS)
    assert not r["ok"] and r["reason"] == "check_failed", r
    # Fallback: a 3-hour-old payment is outside the 120-min
    # window, so a bogus ID finds nothing.
    old = _row(orderId="111111111111111111",
               transactionId="M_P_22222222222222222",
               transactionTime=NOW_MS - 3 * 60 * 60 * 1000)
    r = binance_pay.verify_payment(ORDER_ID, 2, rows=[old],
                                   pay_id=PAY_ID, now_ms=NOW_MS)
    assert not r["ok"] and r["reason"] == "not_found", r
    # Fallback: a fresh row, exact amount, identified payer.
    fresh = _row(orderId="111111111111111111",
                 transactionId="M_P_22222222222222222")
    r = binance_pay.verify_payment(ORDER_ID, 2, rows=[fresh],
                                   pay_id=PAY_ID, now_ms=NOW_MS)
    assert r["ok"] and r["matched"] == "fallback", r
    # Shape check: a sentence is not an Order ID.
    assert binance_pay.looks_like_order_id(ORDER_ID)
    assert binance_pay.looks_like_order_id(TX_ID)
    assert not binance_pay.looks_like_order_id("hello world")
    assert not binance_pay.looks_like_order_id("")


def main():
    tests = [
        test_a_success_direct_grants_exact_days,
        test_b_wrong_amount_rejected,
        test_c_wrong_recipient_rejected,
        test_d_failed_status_rejected,
        test_e_already_used_rejected,
        test_f_keys_missing_manual_flow,
        test_g_direct_transaction_id_match_grants,
        test_h_fallback_match_grants,
        test_i_same_amount_different_payer_rejected,
        test_j_signing,
        test_k_unit_matching_variants,
    ]
    failed = 0
    for fn in tests:
        try:
            fn()
            print(f"PASS {fn.__name__}")
        except Exception as exc:
            failed += 1
            print(f"FAIL {fn.__name__}: {exc!r}")
    print(f"{len(tests) - failed}/{len(tests)} passed")
    return 1 if failed else 0


if __name__ == "__main__":
    raise SystemExit(main())
