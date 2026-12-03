# Self-Learning Worker — Render Cron Job Deploy Steps (Fix 71)

Why: the bot learns by itself which asset's which signal (HH:MM +
direction) wins how often on past data, and Futures Signals then
use those learned scores together with the past-data analysis.
Statistics only (counting + scoring) — NO ML model, NO PC
training. The learning runs OUTSIDE the main bot in this worker
(`bot/learning_worker.py`), once a day after midnight Dhaka, so
the bot itself feels zero extra load. The worker NEVER logs into
Quotex — it only reads candles from littlematrix-db and writes
scores into it. Zero 429 risk.

Deploy order (important):
1. Push Fix 70+71 to GitHub FIRST (the bot redeploys WITH the
   score-reading FS code, the admin Learning toggle and the Bot
   Status learning line — but learning is NOT ready yet, so FS
   runs exactly as before until the first worker run finishes).
2. Then create the cron job below.
3. Trigger the FIRST run manually ("Run now") — Day 1 learning
   runs on November's existing 30 days of data, so scores exist
   the same day. No cold start.

## Create the Cron Job (Render Dashboard)

1. Render Dashboard → **New +** → **Cron Job**.
2. Pick the repo **Saiful99098/littlematrix-bot**, branch **main**.
3. **Name:** `blue-fish-learning` (any name is fine).
4. **Region:** **Singapore** (same as the bot + the database).
5. **Build Command:** `pip install -r requirements.txt`
6. **Run Command:** `python -m bot.learning_worker`
7. **Schedule (UTC!):** `0 18 * * *` — every day at 18:00 UTC
   (= 00:00 midnight Dhaka). One run a day is enough: each run
   re-learns the last 30 days, verifies yesterday's generated
   lists, and deletes candles older than 60 days.
8. **Instance Type:** **1 CPU / 2 GB RAM**. Memory MUST be 2 GB —
   512 MB OOMs (the backfill worker proved that) and 1 GB is
   risky for a 30-day × 90-asset aggregation. Cost: billed per
   second while it runs, $1/month minimum — roughly $1-2/month
   for one run a day. There is NO free tier for cron jobs on
   Render.

## Environment Variables (names only — never paste values here)

Set these in the cron job's **Environment** tab (Dashboard):

| Variable | Value |
|---|---|
| `DATABASE_URL` | Link it from the database **littlematrix-db** (Render: add from database — same DB the bot uses) |
| `PYTHON_VERSION` | `3.12.7` (same pin as the bot) |

NOT needed here: `BOT_TOKEN`, `WEBHOOK_URL`, `DATA_MODE`,
`COLLECTOR_ENABLED`, `ADMIN_USER_IDS`, `BINANCE_PAY_ID`,
channel IDs/links, `QUOTEX_EMAIL`, `QUOTEX_PASSWORD`,
`QUOTEX_PROXY`, `BACKFILL_DAYS` — the worker has no Telegram
and NEVER logs into Quotex, it only reads/writes the database.

Note: changing an env var triggers a rebuild — it applies to the
next run, not the one already running.

## First run + verify

1. After creating the job, press **Trigger Run** (manual run) once
   to test it — do not wait for tomorrow's schedule.
2. Watch **Logs**. You should see:
   - `learning-worker: starting — backend=postgres, today=2026-12-03`
   - `learning-worker: 60-day cleanup — N candles older than 2026-10-04 deleted, M old generated/sent rows pruned`
   - `learning-worker: feedback for 2026-12-02 — FS N checked (W win / L loss), Auto Live N checked (W win / L loss), X slots updated, Y dropped`
   - `learning-worker: done — N slots learned, M assets processed, K candles deleted, feedback {...}`
   - `learning-worker: done — N slots`
3. Exit code **0** = success. The first run takes a while (30 days
   × ~90 assets × 5 day-windows, one SQL aggregation per window);
   later runs are similar (the learn is a full re-learn every
   night, by design — scores must reflect the newest data).
4. Check the bot after the run:
   - **Bot Status** shows `Learning: last run 2026-12-03 HH:MM:SS, N slots learned`.
   - The **admin (you) get ONE Telegram message**: "Learning
     complete — N slots learned, overall win rate X%. Last run: ..."
     (sent by the bot's collector loop, at most once per run —
     if it does not arrive within 30 minutes, check the bot logs,
     not the worker logs).
   - Generate a Futures Signal list (15 assets, 30 days, 80%) —
     learned slots now rank first in the list.
5. Day 2: the second night's run + the first live auto-verify
   feedback stabilise the scores. Quality keeps improving over
   the first week as live verifications accumulate.

## If a run fails (exit code 1)

- The worker saves a checkpoint after EACH (setting, asset)
  finishes, so the NEXT run resumes FROM where it failed —
  never from scratch. Just trigger another run (or wait for
  tomorrow's schedule). Do NOT delete anything.
- A day with NO data for an asset is NOT a failure — the asset
  was off then (e.g. real-market assets closed on weekends);
  that asset is skipped and learning continues.
- Exit code **2** = config error (no `DATABASE_URL`) — check the
  cron job's Environment tab.

## Admin controls (in the bot, no redeploy needed)

- **Admin Dashboard → Learning: ON/OFF** — OFF makes FS ignore
  the learned scores and run the old Fix 61/65/66 logic (the
  revert switch). Default ON. Toggling it does NOT delete any
  scores; turning it back ON uses them again.
- If learning fails or is stale, FS falls back to the old logic
  automatically (flag OFF = old logic, no score read).

## Rules (same as the bot)

- Never put `.env` or `session.json` in the repo.
- The worker deletes candles older than 60 days every run — win
  AND loss candles alike when old. Nothing inside 60 days is
  ever deleted, so win% can never be faked by deleting losses.
  Only bad slots' SCORES are dropped, never their candles.
- CHECKER / Backtest Lab results are NOT part of the feedback
  loop — the bot stores no record of them today. FS lists and
  Auto Live signals ARE verified every morning.
