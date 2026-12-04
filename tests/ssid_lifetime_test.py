"""SSID lifetime test — Fix 85 research (2026-12-04).

PURPOSE
-------
Prove how long a saved Quotex SSID session token stays valid. The bot
never persists the SSID, so every connect is a full HTTP login
(~50-60/day on a healthy day) and the 403 hits the very first request
of that login (the access-page GET). If a saved SSID still authorizes
a fresh WebSocket open 24h later, Fix 85 Lever 1 (persist + reuse the
SSID) is a near-complete fix for the 403. If it fails after minutes,
Lever 1 gains nothing. This script is the decisive test.

TWO STAGES — run hours apart (a single process waiting 24h is fragile;
the PC may sleep or restart):

    Stage 1:  python tests/ssid_lifetime_test.py login
              One full login (exactly 1 login), save the SSID token +
              cookies + user_agent to tests/ssid_test_session.json,
              then close cleanly. Uses the bot's .env account.

              python tests/ssid_lifetime_test.py login --email other@example.com
              Same, but test ANOTHER Quotex account instead of the
              bot's .env account. The script prompts for that
              account's password (hidden input, never echoed) — never
              type a password in chat, never put one in a file.

    Stage 2:  python tests/ssid_lifetime_test.py check
              Load the saved token, inject it into a fresh Quotex
              client, and open a WebSocket with it. Reports clearly:
              "SSID ACCEPTED" (no HTTP login happened) or
              "SSID REJECTED" (the saved token is dead).
              Run it after 1h, then 6h, then 24h — the same saved
              token can be checked repeatedly until it is rejected
              (checking does NOT consume or invalidate the token).

              python tests/ssid_lifetime_test.py check --clear
              Same check, but if the token is rejected, also deletes
              the saved test file so a dead token is never left behind
              as the only saved state.

              With no --email, check uses the account saved in the
              test file and prompts for that account's password. With
              --email it uses that account instead:

              python tests/ssid_lifetime_test.py check --email other@example.com

HOW "REUSED" IS DETECTED (no timing games)
--------------------------------------------
``QuotexAPI.authenticate()`` is the ONLY place that performs the full
HTTP login, and it is the ONLY place that sets ``api.is_logged = True``
(pyquotex/api.py). ``AccountMixin.connect()`` skips authenticate()
entirely when a token is present (pyquotex/_api/account.py:52), and
``start_websocket()`` skips it when an SSID is present
(pyquotex/api.py:830). So after connect():
  * connect() True  + api.is_logged False + api.state.SSID == saved
    token  => the SSID was reused, NO HTTP login happened. ACCEPTED.
  * connect() True  + api.is_logged True  => a full HTTP login ran
    instead (fallback). NOT REUSED.
  * connect() False => the WebSocket rejected the saved SSID. REJECTED.

SAFETY (absolute)
-----------------
* NEVER prints the full token, the password, or any credential — only
  the token length and its last 4 characters.
* NEVER hardcodes credentials and NEVER stores a password on disk.
  Without --email it reads QUOTEX_EMAIL / QUOTEX_PASSWORD /
  QUOTEX_PROXY from the project's local .env, exactly like the bot
  (bot/config.py). With --email it reads the password interactively
  with getpass.getpass() (hidden prompt) — the password lives only
  in memory for that one run, never printed, never logged, never
  written to any file. Never type a password in chat; never put one
  in a file.
* NEVER writes to the project's session.json: before constructing any
  Quotex client, pyquotex's session-file directory is redirected to a
  fresh scratch temp dir, so the lib's load_session/update_session can
  only ever touch the scratch copy. The saved token is injected by
  direct attribute assignment (client.session_data = {...}), NOT via
  set_session() (which would persist it to session.json).
* NEVER imports any Telegram/bot code — this is a standalone Quotex
  test (only bot.config, for the env vars).
* The saved file tests/ssid_test_session.json holds a LIVE session
  token: it lives only on the owner's PC and must NEVER be added to
  the bot zip or pushed to GitHub (add it to the zip exclusion list).

COST: the login stage costs exactly 1 full Quotex login. Run it only
when the throttle is clear (no 403 cluster in progress).

Run from the project folder. No deploy needed.
"""

from __future__ import annotations

import argparse
import asyncio
import getpass
import json
import os
import sys
import tempfile
from datetime import datetime, timezone
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(PROJECT_ROOT))

SAVED_SESSION_FILE = PROJECT_ROOT / "tests" / "ssid_test_session.json"
CONNECT_TIMEOUT_SECONDS = 120


# ---------------------------------------------------------------------------
# Small helpers
# ---------------------------------------------------------------------------
def _mask_token(token: str) -> str:
    """Last 4 chars only — never print a full token."""
    if not token:
        return "(none)"
    return f"...{token[-4:]}" if len(token) > 4 else "..."


def _fmt_age(seconds: float) -> str:
    if seconds < 60:
        return f"{seconds:.0f}s"
    if seconds < 3600:
        return f"{seconds / 60:.1f} min"
    return f"{seconds / 3600:.1f}h"


def _load_quotex_settings():
    """Read the Quotex login settings exactly like the bot does.

    Returns (email, password, proxies_dict, host) or None when the
    credentials are missing. Never prints or returns secrets to the
    caller beyond the tuple itself (the caller never prints them).
    """
    from bot import config as bot_config  # loads .env, no Telegram imports

    email = bot_config.QUOTEX_EMAIL
    password = bot_config.QUOTEX_PASSWORD
    if not email or not password:
        return None
    return (email, password, bot_config.quotex_proxies_dict(), bot_config.QUOTEX_HOST)


def _proxy_and_host():
    """Proxy + host from the bot's config (.env), same as the bot.

    Falls back to (None, None) when the bot config cannot be read —
    the lib then uses its own defaults (no proxy, default host).
    """
    try:
        from bot import config as bot_config  # loads .env, no Telegram imports

        return bot_config.quotex_proxies_dict(), bot_config.QUOTEX_HOST
    except Exception:
        return None, None


def _prompt_password(email: str) -> str | None:
    """Ask for an account's password interactively (hidden input).

    Returns the password, or None if the user aborts (Ctrl+C / EOF)
    or enters an empty password. The password is never printed,
    logged, or written anywhere — it lives only in memory for this
    one run.
    """
    try:
        password = getpass.getpass(f"Password for {email}: ")
    except (KeyboardInterrupt, EOFError):
        print("\nPassword prompt aborted.")
        return None
    if not password:
        print("Empty password — aborting.")
        return None
    return password


def _settings_for_email(email: str, password: str):
    """Build (email, password, proxies, host) for a given account.

    Proxies/host still come from the bot's config (.env), exactly like
    the bot — only the account changes.
    """
    proxies, host = _proxy_and_host()
    return (email, password, proxies, host)


def _redirect_pyquotex_session_file() -> Path:
    """Point pyquotex's session.json at a fresh scratch dir.

    pyquotex resolves session.json via resource_path(), which reads the
    module-global base_dir in pyquotex/config.py at call time. Patching
    it here — before any Quotex client is constructed — means the lib's
    load_session()/update_session() can only ever touch the scratch
    copy, never the project's real session.json. settings/config.ini
    is resolved at import time from the original CWD, so the broker
    host is unaffected.
    """
    import pyquotex.config as pq_config

    scratch = Path(tempfile.mkdtemp(prefix="ssid-test-"))
    pq_config.base_dir = scratch
    return scratch


def _build_client(settings, quotex_cls=None):
    """Construct Quotex exactly the way the bot does
    (bot/collector.py SharedQuotexSession.connect)."""
    if quotex_cls is None:
        from pyquotex.stable_api import Quotex as quotex_cls

    email, password, proxies, host = settings
    return quotex_cls(
        email=email,
        password=password,
        proxies=proxies,
        host=host,
    )


async def _connect_with_timeout(client) -> tuple[bool, str]:
    """connect() with a hard timeout so a hung login cannot hang forever."""
    try:
        return await asyncio.wait_for(
            client.connect(), timeout=CONNECT_TIMEOUT_SECONDS
        )
    except asyncio.TimeoutError:
        return False, f"connect timed out after {CONNECT_TIMEOUT_SECONDS}s"


async def _close_quietly(client) -> None:
    try:
        await client.close()
    except Exception:
        pass


# ---------------------------------------------------------------------------
# Stage 1 — one full login, save the SSID
# ---------------------------------------------------------------------------
async def _do_login(settings, quotex_cls=None) -> dict:
    """Do ONE full login and return the session dict to save.

    Raises RuntimeError with a safe message on any failure (never
    saves anything on failure).
    """
    client = _build_client(settings, quotex_cls=quotex_cls)
    try:
        ok, reason = await _connect_with_timeout(client)
        if not ok:
            raise RuntimeError(f"login failed: {reason}")
        # get_profile() stored the token in session_data["token"]
        # (pyquotex/network/login.py:155); the api holds the same value
        # as state.SSID (pyquotex/api.py:623).
        token = (client.session_data or {}).get("token")
        if not token and getattr(client, "api", None) is not None:
            token = getattr(client.api.state, "SSID", None)
        if not token:
            raise RuntimeError(
                "connected but no SSID token was captured — "
                "cannot test reuse without one"
            )
        saved = {
            "email": settings[0],
            "token": token,
            "cookies": (client.session_data or {}).get("cookies"),
            "user_agent": (client.session_data or {}).get("user_agent"),
            "saved_at": datetime.now(timezone.utc).isoformat(),
            "saved_at_epoch": datetime.now(timezone.utc).timestamp(),
        }
        return saved
    finally:
        await _close_quietly(client)


def _save_session_file(saved: dict) -> None:
    SAVED_SESSION_FILE.parent.mkdir(parents=True, exist_ok=True)
    SAVED_SESSION_FILE.write_text(json.dumps(saved, indent=2))
    try:
        os.chmod(SAVED_SESSION_FILE, 0o600)
    except Exception:
        pass  # best effort (e.g. Windows has no POSIX perms)


def cmd_login(settings, quotex_cls=None) -> int:
    print("SSID lifetime test — stage 1: login")
    print(f"  account: {settings[0]}")
    print(f"  proxy: {'set' if settings[2] else 'none'} "
          f"(value never printed)")
    print(f"  host: {settings[3] or 'market-qx.info (default)'}")
    try:
        saved = asyncio.run(_do_login(settings, quotex_cls=quotex_cls))
    except RuntimeError as exc:
        print(f"LOGIN FAILED: {exc}")
        print("Nothing was saved. Do not retry in a tight loop — "
              "a 403 means Quotex is throttling logins; wait it out.")
        return 1
    _save_session_file(saved)
    print("LOGIN OK — SSID saved to tests/ssid_test_session.json")
    print(f"  token length: {len(saved['token'])}, "
          f"ends with: {_mask_token(saved['token'])}")
    print(f"  saved at (UTC): {saved['saved_at']}")
    print("Next: wait, then run  python tests/ssid_lifetime_test.py check")
    print("      (after 1h, then 6h, then 24h — same saved token).")
    return 0


# ---------------------------------------------------------------------------
# Stage 2 — try the saved SSID on a fresh WS open
# ---------------------------------------------------------------------------
def _load_saved_session() -> dict | None:
    if not SAVED_SESSION_FILE.exists():
        return None
    try:
        data = json.loads(SAVED_SESSION_FILE.read_text())
    except (json.JSONDecodeError, OSError):
        return None
    if not isinstance(data, dict) or not data.get("token"):
        return None
    return data


async def _do_check(saved: dict, settings, quotex_cls=None) -> tuple[str, dict]:
    """Try the saved SSID on a fresh client.

    ``settings`` is (email, password, proxies, host) for the account
    being tested — the saved SSID's own account. The password is
    needed even though the SSID is injected: if the SSID is dead and
    the code falls back to a full login, it must use the real password
    so the verdict is accurate.

    Returns (verdict, details) where verdict is one of:
      "accepted" — WS authenticated with the saved SSID, no HTTP login.
      "rejected" — WS connection rejected; the saved token is dead.
      "fallback" — connected, but a full HTTP login ran instead.
    """
    client = _build_client(settings, quotex_cls=quotex_cls)
    # Inject the saved session by direct assignment — NOT set_session(),
    # which would persist it to session.json.
    client.session_data = {
        "cookies": saved.get("cookies"),
        "token": saved.get("token"),
        "user_agent": saved.get("user_agent"),
    }
    try:
        ok, reason = await _connect_with_timeout(client)
        if not ok:
            return "rejected", {"reason": reason}
        # connect() itself waits for AUTHENTICATED; confirm explicitly.
        authenticated = await client.check_connect()
        if not authenticated:
            return "rejected", {"reason": "connect returned ok but the "
                                          "WebSocket never authenticated"}
        api = getattr(client, "api", None)
        http_login_ran = bool(api is not None
                              and getattr(api, "is_logged", False))
        used_ssid = None
        if api is not None and getattr(api, "state", None) is not None:
            used_ssid = getattr(api.state, "SSID", None)
        if http_login_ran:
            return "fallback", {
                "reason": "connected, but api.is_logged is True — "
                          "a full HTTP login ran instead of SSID reuse",
                "used_ssid_matches_saved": used_ssid == saved.get("token"),
            }
        if used_ssid != saved.get("token"):
            return "fallback", {
                "reason": "connected without a full login, but the SSID "
                          "in use is not the saved one",
                "used_ssid_matches_saved": False,
            }
        return "accepted", {"reason": "WebSocket authenticated with the "
                                      "saved SSID; no HTTP login ran"}
    finally:
        await _close_quietly(client)


def cmd_check(clear: bool, email_arg: str | None = None,
              quotex_cls=None) -> int:
    print("SSID lifetime test — stage 2: check")
    saved = _load_saved_session()
    if saved is None:
        print("ERROR: no saved test session found at "
              "tests/ssid_test_session.json")
        print("Run the login stage first: "
              "python tests/ssid_lifetime_test.py login")
        return 2
    # The account being tested: --email wins, otherwise the account
    # saved in the test file (the one the login stage used).
    saved_email = saved.get("email")
    email = email_arg or saved_email
    if not email:
        print("ERROR: no account to check with — the saved file has no "
              "email. Re-run the login stage, or pass --email.")
        return 2
    if email_arg and saved_email and email_arg != saved_email:
        print(f"WARNING: --email {email_arg} differs from the account "
              f"in the saved file ({saved_email}). The saved SSID "
              "belongs to the saved account; checking with a different "
              "account will not test that token.")
    password = _prompt_password(email)
    if password is None:
        return 2
    settings = _settings_for_email(email, password)
    age = datetime.now(timezone.utc).timestamp() - float(
        saved.get("saved_at_epoch", 0)
    )
    print(f"  account: {email}")
    print(f"  saved token age: {_fmt_age(age)} "
          f"(saved {saved.get('saved_at')})")
    print(f"  token length: {len(saved['token'])}, "
          f"ends with: {_mask_token(saved['token'])}")
    try:
        verdict, details = asyncio.run(
            _do_check(saved, settings, quotex_cls=quotex_cls)
        )
    except RuntimeError as exc:
        print(f"CHECK FAILED: {exc}")
        return 1

    if verdict == "accepted":
        print("SSID ACCEPTED — the saved token still authorizes a fresh "
              "WebSocket open. No HTTP login happened.")
        print(f"  (token age {_fmt_age(age)})")
        print("Meaning: Fix 85 Lever 1 (persist + reuse the SSID) would "
              "work — full logins could drop to ~1-2/day and the 403 "
              "could then only hit on those rare logins.")
        print("You can check the SAME saved token again later "
              "(6h, 24h) — checking does not consume it.")
        return 0

    if verdict == "fallback":
        print("SSID NOT REUSED — connected, but a full HTTP login ran "
              "instead of SSID reuse.")
        print(f"  detail: {details.get('reason')}")
        print("Meaning: reusing the token did not take effect — report "
              "this; do not build Fix 85 Lever 1 on this evidence.")
        return 1

    # rejected
    print("SSID REJECTED — the WebSocket refused the saved token. "
          "The saved token is DEAD.")
    print(f"  detail: {details.get('reason')}")
    print(f"  (token age {_fmt_age(age)})")
    print("Meaning: the SSID does not survive this long. Fix 85 Lever 1 "
          "would gain nothing at this age — try a shorter gap next "
          "time (re-run the login stage, then check after 1h).")
    if clear:
        try:
            SAVED_SESSION_FILE.unlink()
            print("  --clear: deleted the saved test file "
                  "(tests/ssid_test_session.json).")
        except OSError as exc:
            print(f"  --clear: could not delete the saved file: {exc}")
    else:
        print("  The saved file was left in place (it is only a test "
              "file, not the bot's session.json). Re-run with --clear "
              "to delete it.")
    return 1


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------
def main(argv=None) -> int:
    parser = argparse.ArgumentParser(
        prog="ssid_lifetime_test.py",
        description="Fix 85 research: how long does a saved Quotex SSID "
                    "stay valid? Two stages, run hours apart. "
                    "Costs exactly 1 full login (the login stage). "
                    "Use --email to test another account; the script "
                    "prompts for its password (hidden input — never "
                    "stored, never printed).",
    )
    sub = parser.add_subparsers(dest="command", required=True)
    login_p = sub.add_parser(
        "login",
        help="One full login; save the SSID to "
             "tests/ssid_test_session.json.",
    )
    login_p.add_argument(
        "--email",
        default=None,
        metavar="EMAIL",
        help="Test another Quotex account instead of the bot's .env "
             "account. The script prompts for that account's password "
             "(hidden input); it is never stored or printed.",
    )
    check_p = sub.add_parser(
        "check",
        help="Try the saved SSID on a fresh WebSocket open and report "
             "ACCEPTED / REJECTED.",
    )
    check_p.add_argument(
        "--email",
        default=None,
        metavar="EMAIL",
        help="Check with this account instead of the account saved in "
             "tests/ssid_test_session.json. The script prompts for the "
             "password (hidden input).",
    )
    check_p.add_argument(
        "--clear",
        action="store_true",
        help="If the saved token is rejected, also delete the saved "
             "test file.",
    )
    args = parser.parse_args(argv)

    if args.command == "login":
        if args.email:
            print(f"Testing another account: {args.email} "
                  "(the bot's .env account is NOT used).")
            password = _prompt_password(args.email)
            if password is None:
                return 2
            settings = _settings_for_email(args.email, password)
        else:
            settings = _load_quotex_settings()
            if settings is None:
                print("ERROR: QUOTEX_EMAIL / QUOTEX_PASSWORD not found.")
                print("The project's local .env must contain them (same "
                      ".env the bot uses). Or pass --email to test "
                      "another account — the script will prompt for its "
                      "password (hidden input).")
                return 2
        _redirect_pyquotex_session_file()
        return cmd_login(settings)

    # check
    _redirect_pyquotex_session_file()
    return cmd_check(clear=args.clear, email_arg=args.email)


if __name__ == "__main__":
    raise SystemExit(main())
