"""Binance Pay auto-verify for Get Premium (Fix 74, the owner,
2026-12-03).

RESEARCH VERDICT (2026-12-03, Binance docs + Saiful's 16:41
research update): a P2P transfer to a Pay ID can be verified,
but NOT through the Binance Pay *merchant* API. The merchant
Query Order endpoint (POST /binancepay/openapi/v2/order/query on
bpay.binanceapi.com) only sees orders the merchant created itself
via Create Order (merchantTradeNo / prepayId). Saiful has no
merchant account and his users pay by sending USDT straight to
his Pay ID in the Binance app — those are C2C transfers, not
merchant orders. Do NOT use the merchant API.

The endpoint that CAN verify them is the Binance Spot API
**GET /sapi/v1/pay/transactions** ("Get Pay Trade History",
developers.binance.com/docs/pay/rest-api) with the owner's own
READ-ONLY API key (personal account — no merchant account
needed, no trading / withdrawal permission). It returns the
owner's own Pay history; each row carries:

- ``orderId`` — the 18-digit Order ID Binance shows the sender
  (e.g. 468352068318306304) — this is what the user pastes.
- ``transactionId`` — e.g. "M_P_71505104267788288".
- ``orderType`` — "C2C" is the P2P Pay ID transfer; "PAY" is a
  merchant payment.
- ``amount`` — string, positive = income, negative = expenditure.
- ``currency`` — e.g. "USDT".
- ``transactionTime`` — ms epoch.
- ``payerInfo.binanceId`` — the payer's Binance ID.
- ``receiverInfo.accountId`` — the receiver's Binance Pay ID
  (when the row carries it; C2C receiver rows may only carry
  binanceId — see the field-variance notes in the docs).

MATCHING (the app's Order ID and the API's transactionId MAY
DIFFER — Saiful 2026-12-03 16:41):
1. DIRECT: the pasted ID equals the row's ``orderId`` or the
   numeric part of its ``transactionId``.
2. FALLBACK: no direct row — the newest row that is C2C,
   incoming, USDT, EXACTLY the plan amount, paid within the
   last FALLBACK_WINDOW_MINUTES (120 min), with an identified
   payer (``payerInfo.binanceId`` present). The user pays and
   pastes in the same session (minutes), so a 2-hour window is
   generous; the exact-amount + tight-window + C2C + unused
   checks together make a wrong-payment match unlikely.
   HONEST LIMIT: the bot cannot know the payer's Binance ID from
   an Order ID alone (the user pastes only the ID), so the
   fallback cannot prove the row is THIS user's payment — it
   proves a fresh, unclaimed, exact-amount C2C payment exists.
   The handler's transactionId double-spend guard (a claimed
   transaction can never be granted twice, under any pasted ID)
   is what stops one payment buying premium twice. A live test
   with a real payment is still owed after deploy.

Checks on the matched row (all must hold, in this order):
1. ``orderType`` is "C2C" when the field is present (a "PAY"
   row is a merchant payment, not this flow).
2. ``currency == "USDT"``.
3. ``amount > 0`` — the money came IN to the owner's account.
4. ``amount ==`` the chosen plan's price, exactly (Decimal).
5. ``receiverInfo.accountId == BINANCE_PAY_ID`` when the field
   is present — the key already belongs to the owner's account,
   so an incoming row is a payment to him by construction; the
   field check is defence in depth, never a false reject.
6. Presence in the history IS the "status = SUCCESS" signal —
   this endpoint has no per-row status field; a failed transfer
   never lands in the history (that is a property of the API,
   not a gap in the check).

Keys (``BINANCE_API_KEY`` / ``BINANCE_API_SECRET`` — Spot API
key, NOT the merchant Pay key) come from Render env ONLY —
never hardcoded, never logged. Without them the auto-verify
path is fully inert and Get Premium runs exactly as before
(manual admin approval). The key needs "Enable Reading" ONLY —
it cannot move funds even if it leaks.
"""
from __future__ import annotations

import hashlib
import hmac
import json
import logging
import re
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation

from . import config

logger = logging.getLogger("littlematrix.binance_pay")

BASE_URL = "https://api.binance.com"
PAY_TX_PATH = "/sapi/v1/pay/transactions"
# How far back to look for the payment: the user pays, then pastes
# the Order ID in the same session (minutes). 7 days is generous
# without paging through months of history; Binance returns the
# newest rows first, limit 100.
WINDOW_DAYS = 7
LIMIT = 100
# Fallback match (no direct Order ID row): the payment must be
# this fresh — the user pays and pastes in one session.
FALLBACK_WINDOW_MINUTES = 120
RECV_WINDOW_MS = 5000
HTTP_TIMEOUT_S = 15
EXPECTED_CURRENCY = "USDT"
# The Order ID Binance shows the sender is 18 digits; the
# transactionId form is "M_P_" + digits (or "P_" + digits).
_ORDER_ID_RE = re.compile(r"^(M_P_|P_)?[0-9]+$")


def auto_verify_configured():
    """True only when BOTH Binance Spot API env keys are set."""
    return bool((config.BINANCE_API_KEY or "").strip()
                and (config.BINANCE_API_SECRET or "").strip())


def looks_like_order_id(text):
    """Rough shape check for a pasted Binance Order ID: digits,
    optionally with the M_P_ / P_ transactionId prefix. Anything
    else (a sentence, a tx hash) is a paste mistake, not an ID."""
    return bool(text) and bool(_ORDER_ID_RE.match(text.strip()))


def _signed_query(params, secret):
    """Binance SAPI signing: HMAC-SHA256 of the query string."""
    query = urllib.parse.urlencode(params)
    sig = hmac.new(secret.encode(), query.encode(),
                   hashlib.sha256).hexdigest()
    return f"{query}&signature={sig}"


def fetch_pay_transactions(api_key, api_secret, start_ms, end_ms,
                           limit=LIMIT):
    """GET /sapi/v1/pay/transactions (signed). Returns the parsed
    ``data`` list. Raises on network / HTTP / bad-JSON errors —
    the caller turns those into a retryable 'check_failed'."""
    params = {"startTime": start_ms, "endTime": end_ms, "limit": limit,
              "recvWindow": RECV_WINDOW_MS,
              "timestamp": int(time.time() * 1000)}
    url = BASE_URL + PAY_TX_PATH + "?" + _signed_query(params, api_secret)
    req = urllib.request.Request(url, headers={"X-MBX-APIKEY": api_key})
    try:
        with urllib.request.urlopen(req, timeout=HTTP_TIMEOUT_S) as resp:
            payload = json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as exc:
        body = exc.read().decode("utf-8", "replace")[:300]
        raise RuntimeError(f"Binance HTTP {exc.code}: {body}") from exc
    if not isinstance(payload, dict) or "data" not in payload:
        raise RuntimeError(f"Binance bad response: {str(payload)[:300]}")
    rows = payload["data"]
    if not isinstance(rows, list):
        raise RuntimeError("Binance bad response: data is not a list")
    return rows


def _norm_order_id(value):
    """Compare Order IDs tolerantly: the user pastes the bare
    18 digits, a row may carry them as orderId or as the numeric
    part of transactionId ("M_P_<digits>")."""
    if value is None:
        return ""
    text = str(value).strip()
    for prefix in ("M_P_", "P_"):
        if text.startswith(prefix):
            return text[len(prefix):]
    return text


def _row_order_ids(row):
    """All IDs one Pay row can be matched by (bare digits)."""
    ids = set()
    for key in ("orderId", "transactionId"):
        norm = _norm_order_id(row.get(key))
        if norm:
            ids.add(norm)
    return ids


def _row_time_ms(row):
    """transactionTime as int ms; 0 when absent / unreadable."""
    try:
        return int(row.get("transactionTime") or 0)
    except (TypeError, ValueError):
        return 0


def _row_amount(row):
    """amount as Decimal, or None when unreadable."""
    try:
        return Decimal(str(row.get("amount")))
    except (InvalidOperation, ValueError, TypeError):
        return None


def _check_row(row, expected, pay_id):
    """The checks on one matched row. Returns
    (ok, reason, detail); ok True means a completed payment:
    C2C, USDT, incoming, exact amount, right recipient."""
    order_type = str(row.get("orderType") or "").strip().upper()
    if order_type and order_type != "C2C":
        return (False, "wrong_type",
                "This Order ID is not a P2P transfer to a Pay ID "
                f"(it is a {order_type} payment).")
    currency = str(row.get("currency") or "").strip().upper()
    if currency != EXPECTED_CURRENCY:
        return (False, "wrong_currency",
                f"This payment was in {currency or '?'}, "
                f"not {EXPECTED_CURRENCY}.")
    amount = _row_amount(row)
    if amount is None:
        return (False, "wrong_amount",
                "Binance returned an unreadable amount.")
    if amount <= 0:
        return (False, "wrong_direction",
                "This Order ID is a payment FROM the owner's "
                "account, not a payment TO it.")
    if amount != expected:
        return (False, "wrong_amount",
                f"This payment was ${amount} but the plan costs "
                f"${expected}.")
    receiver_pay_id = ""
    receiver = row.get("receiverInfo") or {}
    if isinstance(receiver, dict):
        receiver_pay_id = str(receiver.get("accountId") or "").strip()
    if receiver_pay_id and pay_id and receiver_pay_id != pay_id:
        return (False, "wrong_recipient",
                "This payment went to a different Binance Pay ID.")
    return (True, "ok",
            f"Payment ${amount} {currency} verified.")


def _fallback_candidates(rows, expected, now_ms, window_minutes):
    """Rows that could be the payment when no direct Order ID
    row exists: C2C (when the field is present), USDT, exact
    amount, incoming, paid within the window, with an identified
    payer. Newest first."""
    earliest = now_ms - int(window_minutes * 60 * 1000)
    out = []
    for row in rows:
        if not isinstance(row, dict):
            continue
        order_type = str(row.get("orderType") or "").strip().upper()
        if order_type and order_type != "C2C":
            continue
        if str(row.get("currency") or "").strip().upper() \
                != EXPECTED_CURRENCY:
            continue
        amount = _row_amount(row)
        if amount is None or amount <= 0 or amount != expected:
            continue
        if _row_time_ms(row) < earliest:
            continue
        payer = row.get("payerInfo") or {}
        payer_id = ""
        if isinstance(payer, dict):
            payer_id = str(payer.get("binanceId") or "").strip()
        if not payer_id:
            continue
        out.append(row)
    out.sort(key=_row_time_ms, reverse=True)
    return out


def verify_payment(order_id, expected_amount, rows=None, pay_id=None,
                   now_ms=None, fallback_window_minutes=None):
    """Verify one pasted Order ID against the owner's Pay history.

    ``expected_amount`` is the plan price as Decimal / int / str
    (exact USDT). ``rows`` is the /sapi/v1/pay/transactions data
    list — pass it in tests; live it is fetched here. Returns
    ``{"ok": bool, "reason": str, "detail": str, "tx": dict|None,
    "matched": "direct"|"fallback"|None}`` where reason is one
    of: ok, not_found, wrong_type, wrong_currency,
    wrong_direction, wrong_amount, wrong_recipient, check_failed.
    ``check_failed`` (Binance unreachable / bad key) is transient:
    nothing is consumed and the user can paste again. Every other
    failure is a rejection with a plain-words reason.
    """
    order_id = (order_id or "").strip()
    pay_id = (pay_id if pay_id is not None
              else (config.BINANCE_PAY_ID or "").strip())
    if now_ms is None:
        now_ms = int(time.time() * 1000)
    if fallback_window_minutes is None:
        fallback_window_minutes = FALLBACK_WINDOW_MINUTES
    try:
        expected = Decimal(str(expected_amount))
    except (InvalidOperation, ValueError):
        return {"ok": False, "reason": "wrong_amount",
                "detail": "The plan price is not a number.",
                "tx": None, "matched": None}
    if rows is None:
        try:
            start_ms = now_ms - int(
                timedelta(days=WINDOW_DAYS).total_seconds() * 1000)
            rows = fetch_pay_transactions(
                (config.BINANCE_API_KEY or "").strip(),
                (config.BINANCE_API_SECRET or "").strip(),
                start_ms, now_ms)
        except Exception as exc:
            logger.warning("binance pay: history fetch failed: %s", exc)
            return {"ok": False, "reason": "check_failed",
                    "detail": "Binance did not answer — try again in "
                              "a minute.",
                    "tx": None, "matched": None}
    want = _norm_order_id(order_id)
    # 1) DIRECT: the pasted ID is the row's orderId or its
    # transactionId (numeric part). Newest wins if several match.
    direct = [row for row in rows
              if isinstance(row, dict) and want and want in _row_order_ids(row)]
    if direct:
        direct.sort(key=_row_time_ms, reverse=True)
        row = direct[0]
        ok, reason, detail = _check_row(row, expected, pay_id)
        return {"ok": ok, "reason": reason, "detail": detail,
                "tx": row, "matched": "direct"}
    # 2) FALLBACK: the app's Order ID and the API's transactionId
    # may differ, so no row carries the pasted ID — match a fresh,
    # exact-amount C2C payment instead (see module docstring for
    # the honest limit: the payer's identity cannot be proven
    # from an Order ID alone).
    candidates = _fallback_candidates(rows, expected, now_ms,
                                      fallback_window_minutes)
    if candidates:
        row = candidates[0]
        ok, reason, detail = _check_row(row, expected, pay_id)
        if ok:
            detail = ("No row carried this Order ID, but a matching "
                      f"recent payment of ${expected} USDT was found — "
                      "verified by amount + time.")
        return {"ok": ok, "reason": reason, "detail": detail,
                "tx": row, "matched": "fallback"}
    return {"ok": False, "reason": "not_found",
            "detail": "No payment with this Order ID was found in "
                      f"the last {WINDOW_DAYS} days, and no matching "
                      "recent payment of the plan amount was found "
                      "either — it may not have arrived yet, or the "
                      "ID is mistyped.",
            "tx": None, "matched": None}
