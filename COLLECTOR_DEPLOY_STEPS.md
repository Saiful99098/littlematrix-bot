# Separate Backfill Collector — Render Cron Job Deploy Steps (Fix 58)

Why: the 30-day backfill used to run INSIDE the main bot and kept
freezing it (2026-12-01: 15:00, 15:55, 17:01). Fix 58 moves it OUT
of the bot into this worker (`bot/backfill_worker.py`). The bot now
only runs the 30-min incremental collector + live stream + Telegram.
This worker runs ONE backfill pass (last 30 days, only missing data)
and exits — a Render Cron Job runs it on a schedule.

Deploy order (important):
1. Push Fix 58 to GitHub FIRST (bot redeploys WITHOUT the in-bot
   backfill). Do NOT create this cron job before the Fix 58 bot is
   live — otherwise two backfills would run at once.
2. Then create the cron job below.

## Create the Cron Job (Render Dashboard)

1. Render Dashboard → **New +** → **Cron Job**.
2. Pick the repo **Saiful99098/littlematrix-bot**, branch **main**.
3. **Name:** `blue-fish-backfill` (any name is fine).
4. **Region:** **Singapore** (same as the bot + the database).
5. **Build Command:** `pip install -r requirements.txt`
6. **Run Command:** `python -m bot.backfill_worker`
7. **Schedule (UTC!):** `0 18 * * *` — every day at 18:00 UTC
   (= 00:00 midnight Dhaka). One run a day is enough: each run
   only fetches what is missing, so later runs are fast.
8. **Instance Type:** the smallest one (0.5 CPU / 512 MB).
   Cost: billed per second while it runs, $1/month minimum —
   roughly $1/month for one run a day. There is NO free tier for
   cron jobs on Render.

## Environment Variables (names only — never paste values here)

Set these in the cron job's **Environment** tab (Dashboard):

| Variable | Value |
|---|---|
| `DATABASE_URL` | Link it from the database **littlematrix-db** (Render: add from database — same DB the bot uses) |
| `QUOTEX_EMAIL` | Same Quotex login as the bot |
| `QUOTEX_PASSWORD` | Same Quotex login as the bot (secret) |
| `QUOTEX_PROXY` | A **NEW** QuanticData session URL — **different** from the bot's `QUOTEX_PROXY` (the worker logs in separately, so it needs its own session/IP — never reuse the bot's session URL) |
| `BACKFILL_DAYS` | `30` |
| `PYTHON_VERSION` | `3.12.7` (same pin as the bot) |

NOT needed here: `BOT_TOKEN`, `WEBHOOK_URL`, `DATA_MODE`,
`COLLECTOR_ENABLED`, `ADMIN_USER_IDS`, `BINANCE_PAY_ID`,
channel IDs/links — the worker has no Telegram, it only collects.

Note: changing an env var triggers a rebuild — it applies to the
next run, not the one already running.

## First run + verify

1. After creating the job, press **Trigger Run** (manual run) once
   to test it — do not wait for tomorrow's schedule.
2. Watch **Logs**. You should see:
   - `backfill-worker: starting — 30 days, backend=postgres`
   - `backfill-worker: today gap-fill 2026-12-01 — N asset(s), M gap(s), K new candles` (today's gaps first)
   - `collector: backfill starting — 91 assets, 30 days (2026-11-01..2026-11-30), span ... seconds back`
   - per-asset lines: `collector: backfill <ASSET> — N candles in window, M new in DB`
   - `backfill-worker: done — N assets, M new candles`
3. Exit code **0** = success. The first run takes hours (30 days ×
   ~90 assets, throttled on purpose); later runs are fast because
   only missing data is fetched.
4. Check the bot's **Bot Status** after the run: `last_backfill`
   updates and old dates (e.g. 2026-11-01) show full candles in the
   candle viewer.

## If a run fails (exit code 1)

- **429** in the log: the worker rested 10 minutes, retried once,
  then stopped. Do nothing — the next scheduled run retries it.
- **403** in the log: the worker's proxy session is dead. Generate
  a NEW QuanticData session, update this job's `QUOTEX_PROXY`, and
  trigger a run again (same as the bot's proxy fix on 2026-12-01).
- Do NOT run the worker at the same minute as a manual PC
  collection or the bot's Catch-Up Mode — two logins at once risk
  429. The daily schedule normally avoids this; Catch-Up is manual
  and rare.

## Rules (same as the bot)

- Never put `.env` or `session.json` in the repo.
- Never rotate IPs to evade a Quotex 429 — wait it out.
- The worker and the bot share ONE Quotex account: the worker's
  login is separate (own proxy session), but it is still one
  account, so keep total logins low (one scheduled run a day).
