"""Inject the PC-obtained Quotex SSID into Render Postgres.

Reads tests/ssid_test_session.json (saved by the SSID lifetime test)
and writes it to the collector_state table (key 'quotex_ssid') in the
Render Postgres DB, so the bot's Fix 85 checker can try a WS-only
open with it instead of doing a full HTTP login (which 403s via proxy).

Usage (PowerShell, from the project folder):
    $env:DATABASE_URL = "paste the External Database URL from Render here"
    python tests\\inject_ssid.py

The DATABASE_URL is never printed. The SSID token is never printed.
"""
import json
import os
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent.parent
SSID_FILE = HERE / "tests" / "ssid_test_session.json"
KEY = "quotex_ssid"


def main():
    if not SSID_FILE.exists():
        print(f"SSID file not found: {SSID_FILE}")
        print("Run the SSID lifetime test login first:")
        print("  python tests/ssid_lifetime_test.py login --email pcloss774574@gmail.com")
        return 1
    try:
        data = json.loads(SSID_FILE.read_text())
    except Exception as e:
        print(f"Could not read SSID file: {e}")
        return 1
    if not isinstance(data, dict) or not data.get("token"):
        print("SSID file has no token - run the login test again.")
        return 1
    db_url = os.environ.get("DATABASE_URL", "").strip()
    if not db_url:
        print("DATABASE_URL is not set.")
        print("In PowerShell, from the project folder, run:")
        print('  $env:DATABASE_URL = "paste the External Database URL from Render here"')
        print("(Copy it from Render dashboard -> littlematrix-db -> Info.)")
        print("Then run this script again.")
        return 1
    try:
        import psycopg2
    except ImportError:
        print("psycopg2 is not installed for this Python.")
        print("Install it first:")
        print("  pip install psycopg2-binary")
        print("Then run this script again.")
        return 1
    payload = json.dumps({
        "token": data.get("token"),
        "cookies": data.get("cookies"),
        "user_agent": data.get("user_agent"),
    })
    conn = psycopg2.connect(db_url)
    try:
        with conn.cursor() as cur:
            cur.execute(
                "INSERT INTO collector_state (key, value) VALUES (%s, %s) "
                "ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value",
                (KEY, payload),
            )
        conn.commit()
    finally:
        conn.close()
    print(f"OK: SSID injected into collector_state key '{KEY}'.")
    print(f"Token length: {len(data['token'])} chars.")
    print("The bot will try a WS-only open with it at its next retry (after the throttle clears).")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
