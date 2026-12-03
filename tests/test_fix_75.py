"""Fix 75 (the owner, 2026-12-03 18:31): My Status rows are
PLAIN TEXT — the Fix 72 monospace <code> pills are gone.

Why: the owner disliked the monospace look (live screenshot
2026-12-03 17:26: TODAY'S USAGE rows show mono font). The
<code> segment was the ONLY way the Fix 72 vertical │ column
could align (Telegram text is proportional; space-padding
zigzags) — so the │ column goes WITH the monospace, not
instead of it. Do NOT try to fake the alignment with spaces.

Design (owner's own, 2026-12-03 18:31): the TWO quotes STAY
(one <blockquote> for MY PROFILE, one for TODAY'S USAGE);
row divider lines STAY inside each quote; premium emoji in
EVERY row STAYS (non-negotiable); rows become plain text —
`{pe} <b>Label</b>: value` (the Fix 69 style) — so labels
are BOLD again. Admin: ONE quote only, same plain rows.
Content UNCHANGED: same 8 profile rows, same 10 usage rows,
same values, same header, same Back to Menu keyboard, same
edit_message_text flow.

Per the verify-on-target-clients skill: unit tests + one
screenshot CANNOT prove the layout on Desktop + iPhone +
Nicegram — the owner must eyeball the plain-text look live
on all three clients after deploy.

Run: .venv-test/bin/python tests/test_fix_75.py
"""
import re
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
sys.path.insert(0, str(Path(__file__).resolve().parent))

from test_limits_premium import _setup_users
from bot import config as config_mod
from bot import database
from bot import handlers
from bot.premium_emoji import PREMIUM_EMOJI

_BOX_RE = re.compile(r"[\u2500-\u257f]")
_TAG_RE = re.compile(r'<tg-emoji emoji-id="(\d+)">(.+?)</tg-emoji>')
_BLOCK_RE = re.compile(r"<blockquote>(.*?)</blockquote>", re.DOTALL)
_ROW_RE = re.compile(r"^<tg-emoji emoji-id=\"\d+\">.+?</tg-emoji> "
                     r"<b>([^<]+)</b>: (.+)$")
_DIVIDER = "————————————————"


def _quote_rows(inner):
    """The content lines of one section quote: header + rows,
    with the divider lines filtered out."""
    return [ln for ln in inner.split("\n") if ln and ln != _DIVIDER]


def test_a_two_quotes_stay():
    """(a) The TWO quotes STAY: exactly 2 <blockquote> for a
    free user (profile + usage), 1 for the admin."""
    restore = _setup_users()
    try:
        text = handlers._my_status_text(123, "Saiful")
        assert text.count("<blockquote>") == 2, text
        assert text.count("</blockquote>") == 2, text
        blocks = _BLOCK_RE.findall(text)
        assert "MY PROFILE — SAIFUL" in blocks[0], blocks[0]
        assert "TODAY'S USAGE" in blocks[1], blocks[1]
        old_admins = config_mod.ADMIN_USER_IDS
        try:
            config_mod.ADMIN_USER_IDS = {999}
            atext = handlers._my_status_text(999, "owner")
            assert atext.count("<blockquote>") == 1, atext
            assert "TODAY'S USAGE" not in atext, atext
        finally:
            config_mod.ADMIN_USER_IDS = old_admins
        print("  2 quotes free / 1 quote admin — unchanged from Fix 72")
        print("  (a) PASS")
    finally:
        restore()


def test_b_no_code_no_vertical_bar():
    """(b) NO <code> ANYWHERE in the output and NO │ anywhere
    — not in rows, not in headers, not in dividers. No
    box-drawing char from U+2500–U+257F at all."""
    restore = _setup_users()
    try:
        text = handlers._my_status_text(123, "Saiful")
        assert "<code>" not in text, text
        assert "</code>" not in text, text
        assert "│" not in text, text
        assert not _BOX_RE.search(text), _BOX_RE.search(text).group(0)
        old_admins = config_mod.ADMIN_USER_IDS
        try:
            config_mod.ADMIN_USER_IDS = {999}
            atext = handlers._my_status_text(999, "owner")
            assert "<code>" not in atext, atext
            assert "│" not in atext, atext
        finally:
            config_mod.ADMIN_USER_IDS = old_admins
        print("  no <code>, no │, no box-drawing chars (free + admin)")
        print("  (b) PASS")
    finally:
        restore()


def test_c_labels_bold_plain_rows():
    """(c) EVERY row is plain text with a BOLD label: the line
    is `{pe} <b>Label</b>: value` — premium tag, one space,
    bold label, colon, value. All 18 rows match, in both
    quotes; the admin's 8 rows match too."""
    restore = _setup_users()
    try:
        text = handlers._my_status_text(123, "Saiful")
        blocks = _BLOCK_RE.findall(text)
        assert len(blocks) == 2, (len(blocks), text)
        seen = []
        for inner in blocks:
            for line in _quote_rows(inner)[1:]:
                m = _ROW_RE.match(line)
                assert m, f"row is not plain bold-label text: {line!r}"
                seen.append(m.group(1))
        assert len(seen) == 18, (len(seen), text)
        assert seen[:8] == ["User ID", "Account Status", "Plan",
                            "All-time", "Win rate", "Bonus credits",
                            "Referrals", "Contact"], seen
        assert seen[8:] == ["AI Signal", "Market Live", "Payouts",
                            "Candle Scan", "Trend Scan", "Backtest Lab",
                            "Signal Formatter", "Auto Live",
                            "Futures Signal OTC", "Checker"], seen
        old_admins = config_mod.ADMIN_USER_IDS
        try:
            config_mod.ADMIN_USER_IDS = {999}
            atext = handlers._my_status_text(999, "owner")
            ablocks = _BLOCK_RE.findall(atext)
            for line in _quote_rows(ablocks[0])[1:]:
                assert _ROW_RE.match(line), f"admin row not plain: {line!r}"
        finally:
            config_mod.ADMIN_USER_IDS = old_admins
        print("  all 18 rows + admin 8 rows are `{pe} <b>Label</b>: value`")
        print("  (c) PASS")
    finally:
        restore()


def test_d_premium_emoji_every_row():
    """(d) Premium emoji in EVERY row STAYS: each row line
    carries a REAL <tg-emoji> tag with a valid ID from
    PREMIUM_EMOJI, inside its section quote — headers too."""
    restore = _setup_users()
    try:
        text = handlers._my_status_text(123, "Saiful")
        real_ids = {v[0] for v in PREMIUM_EMOJI.values()}
        blocks = _BLOCK_RE.findall(text)
        assert len(blocks) == 2, (len(blocks), text)
        for inner in blocks:
            for line in _quote_rows(inner):
                tags = _TAG_RE.findall(line)
                assert tags, f"line without a premium emoji tag: {line!r}"
                for emoji_id, _fb in tags:
                    assert emoji_id in real_ids, f"unknown emoji id {emoji_id}"
        print("  all 18 rows + 2 headers carry real premium tags")
        print("  (d) PASS")
    finally:
        restore()


def test_e_dividers_and_values_unchanged():
    """(e) Divider lines STAY (8 in profile, 10 in usage) and
    the VALUES are unchanged from Fix 72: fresh user 0/3,
    0/30 min, 0/∞, All-time ✅ 0 · ❌ 0 · ➖ 0, Win rate —."""
    restore = _setup_users()
    try:
        text = handlers._my_status_text(123, "freeuser")
        blocks = _BLOCK_RE.findall(text)
        assert len(blocks) == 2, (len(blocks), text)
        assert blocks[0].count(_DIVIDER) == 8, blocks[0].count(_DIVIDER)
        assert blocks[1].count(_DIVIDER) == 10, blocks[1].count(_DIVIDER)
        for label, want in (
                ("AI Signal", "0 / 3"), ("Auto Live", "0 / 30 min"),
                ("Futures Signal OTC", "0 / ∞"), ("Checker", "0 / ∞"),
                ("All-time", "✅ 0 · ❌ 0 · ➖ 0"),
                ("Win rate", "—")):
            row = None
            for line in text.split("\n"):
                if label in line:
                    row = line
            assert row is not None and want in row, (label, want, row)
        print("  8 + 10 dividers; values identical to Fix 72")
        print("  (e) PASS")
    finally:
        restore()


def test_f_no_code_pill_helpers_left():
    """(f) The Fix 72 code-pill machinery is GONE: no
    _status_row helper, no shared-width computation in the
    module — a grep of the handler source finds no
    '<code>{label' row builder and no '│' in the renderer
    (the only │ left in the file is prose in the Fix 75
    docstring, never in output)."""
    import inspect
    assert not hasattr(handlers, "_status_row"), \
        "_status_row still exists"
    src = inspect.getsource(handlers._my_status_text)
    # The docstring mentions <code> in prose ("NO <code>
    # anywhere") — assert on the BUILDER pattern instead: no
    # <code>{...} segment is ever constructed.
    assert "<code>{" not in src, "renderer still builds <code> rows"
    assert "width" not in src, "renderer still computes a shared width"
    print("  _status_row deleted; renderer builds no <code>, no width")
    print("  (f) PASS")


def main():
    tests = [
        ("(a) two quotes stay", test_a_two_quotes_stay),
        ("(b) no <code>, no │", test_b_no_code_no_vertical_bar),
        ("(c) labels bold, plain rows", test_c_labels_bold_plain_rows),
        ("(d) premium emoji every row", test_d_premium_emoji_every_row),
        ("(e) dividers + values unchanged", test_e_dividers_and_values_unchanged),
        ("(f) code-pill machinery gone", test_f_no_code_pill_helpers_left),
    ]
    failed = 0
    for name, fn in tests:
        print(f"Fix 75 {name} ...")
        try:
            fn()
        except AssertionError as exc:
            failed += 1
            print(f"  FAIL: {exc}")
    print(f"\nFix 75: {len(tests) - failed}/{len(tests)} passed")
    return 1 if failed else 0


if __name__ == "__main__":
    raise SystemExit(main())
