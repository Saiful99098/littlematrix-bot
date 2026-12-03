# Binance Pay auto-verify — setup (Fix 74, 2026-12-03)

When these keys are set, a user who pays via Binance Pay and pastes
the Order ID gets Premium **automatically** — no admin approval.
Without them, Get Premium works exactly as before (manual approval).

## 1. Create a READ-ONLY Binance API key (owner's own account)

1. Binance app or website → **Account → API Management → Create API**
   → **System generated**.
2. Name it, e.g. `blue-fish-pay-checker`. Confirm with 2FA.
3. **Edit restrictions** and set ONLY:
   - ✅ **Enable Reading**
   - ❌ Enable Spot & Margin Trading
   - ❌ Enable Futures
   - ❌ Enable Withdrawals
   - ❌ Enable Internal Transfer / Universal Transfer
4. **Restrict access to trusted IPs** if Render gives this service
   static outbound IPs — otherwise skip this step. A read-only key
   **cannot move funds** even if it leaks; the worst it can do is
   read Pay history.
5. Copy the **API Key** and **Secret Key** (the secret is shown once).

## 2. Add the keys to Render (bot service only)

Render → `blue-fish-prime-bot` → **Environment** → add:

- `BINANCE_API_KEY` = the API Key
- `BINANCE_API_SECRET` = the Secret Key

Never put real keys in git, in the zip, or in chat — Render env only.

## 3. Deploy order (counts as deploys — max 2–3/day, 30 min apart)

Each Render change is a bot deploy (a new Quotex login), so:

1. **Push this zip first** (deploy 1). With no keys yet the bot runs
   exactly as before — manual approval, nothing changes.
2. Wait **30+ minutes**, check the bot answers and signals flow.
3. Add the two env vars in Render (deploy 2). Auto-verify goes live.
   Paste a real Order ID from a test payment to confirm it grants.

## How verification works (what the bot checks)

Endpoint: `GET https://api.binance.com/sapi/v1/pay/transactions`
("Get Pay Trade History") with the read-only key. The bot looks in
the owner's own Pay history (last 7 days, newest first) and matches
the pasted Order ID in two steps:

1. **Direct match** — the pasted ID equals the row's `orderId` or
   the numeric part of its `transactionId` (`M_P_...`).
2. **Fallback match** — the app's Order ID and the API's
   transactionId MAY DIFFER, so if no row carries the pasted ID,
   the bot takes the newest row that is a C2C P2P transfer,
   incoming, USDT, EXACTLY the plan amount, paid within the last
   2 hours, with an identified payer (`payerInfo.binanceId`).

On the matched row it requires ALL of:

- `orderType` is **C2C** (a P2P Pay ID transfer; a "PAY" row is a
  merchant payment, not this flow),
- currency is **USDT**,
- amount is **positive** (money came IN to the owner's account),
- amount **exactly equals** the chosen plan price ($2 / $3 / $15 / $20),
- the receiver's Pay ID is **968213178** when Binance reports it
  (the key already belongs to the owner's account, so an incoming
  row is a payment to him by construction),
- presence in the history IS the "SUCCESS" signal — this endpoint
  has no per-row status field; a failed transfer never lands in
  the history.

Then the Order ID (and the row's transactionId) are stored in
`used_binance_orders` (one use ever) and premium is granted for
exactly the plan days.

**Honest limit of the fallback:** the bot cannot know the payer's
Binance ID from an Order ID alone (the user pastes only the ID),
so a fallback match proves a fresh, unclaimed, exact-amount C2C
payment exists — not that it is certainly this user's. The tight
2-hour window + exact amount + the one-use-per-transaction guard
make a wrong match unlikely, and the direct match covers the
normal case. The first live check must use a REAL Order ID after
deploy — unit tests mock Binance, they cannot prove the live
key or the live match.

## What it CANNOT verify (honest limits)

- The Binance Pay **merchant** API (`/binancepay/openapi/v2/order/query`)
  cannot see these payments at all — it only covers orders a merchant
  created itself. That is why Fix 74 uses the Spot Pay-history API.
- A payment older than 7 days is not found — the user must contact
  @LittleMatrix (manual approval still exists for that).
- If Binance does not answer (network / bad key), the bot says so and
  the user pastes again — nothing is granted or consumed.
- The first live check must use a REAL Order ID after deploy — the
  unit tests mock Binance, they cannot prove the live key works.
