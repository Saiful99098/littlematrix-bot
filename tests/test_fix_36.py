"""Fix 36 (the owner, 2026-11-30).

Run: python tests/test_fix_36.py

The FS (Future Signals) result is split into chunks and sent by
_send_futures_chunks. BUG: the Refresh + Back to Menu keyboard was
attached to the FIRST chunk, so it sat on the first message in the
MIDDLE of the list, with more signals arriving after it (the
owner's screenshot, 2026-11-30 11:28). Fix 36 attaches the
keyboard to the LAST chunk instead, and _send_futures_chunks
returns the message id of the message that ends up carrying the
keyboard (None for the single-chunk case, where the keyboard is
on the edited first message), so both callers store the refresh
spec under the right id.

Covered here:
a) single chunk -> editor called WITH the keyboard, returns None.
b) three chunks -> editor called WITHOUT a keyboard, middle chunk
   sent without a keyboard, LAST chunk sent WITH the keyboard,
   returns the last message's id.
c) refresh spec id: with a multi-chunk result the spec id equals
   the returned last message id; with a single chunk it equals
   the original message id.
d) last chunk send failure -> returns None (callers fall back to
   the original id); earlier chunks still went out.
e) editor failure -> returns None and nothing is sent.
f) two chunks (first + last, no middle) -> editor without a
   keyboard, last chunk WITH the keyboard, returns its id.
g) chat_id None with multiple chunks -> keyboard stays on the
   first edit (no follow-up message can be sent), returns None.
"""

from __future__ import annotations

import asyncio
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
sys.path.insert(0, str(Path(__file__).resolve().parent))

from bot import handlers  # noqa: E402


class FakeMessage:
    def __init__(self, message_id):
        self.message_id = message_id


class FakeEditor:
    """Bound edit method stand-in: records (text, reply_markup)."""

    def __init__(self, fail=False):
        self.calls = []
        self.fail = fail

    async def edit_message_text(self, text, reply_markup=None, parse_mode=None):
        if self.fail:
            raise RuntimeError("edit failed")
        self.calls.append((text, reply_markup))


class FakeBot:
    """send_message stand-in: returns messages with rising ids."""

    def __init__(self, fail_on_call=None):
        self.calls = []
        self.next_id = 100
        self.fail_on_call = fail_on_call  # 1-based send index to fail

    async def send_message(self, chat_id, text, reply_markup=None,
                           parse_mode=None):
        self.calls.append((chat_id, text, reply_markup))
        if self.fail_on_call is not None and len(self.calls) == self.fail_on_call:
            raise RuntimeError("send failed")
        msg = FakeMessage(self.next_id)
        self.next_id += 1
        return msg


class FakeContext:
    def __init__(self, bot):
        self.bot = bot
        self.user_data = {}


def _kb():
    return handlers._refresh_keyboard()


def _run(editor, chat_id, ctx, texts):
    return asyncio.run(
        handlers._send_futures_chunks(editor.edit_message_text, chat_id,
                                      ctx, texts, _kb()))


def test_single_chunk_keyboard_on_edit_returns_none():
    """a) Single chunk: the editor is called WITH the keyboard and
    the function returns None (keyboard on the original message)."""
    bot = FakeBot()
    ctx = FakeContext(bot)
    editor = FakeEditor()
    mid = _run(editor, 7, ctx, ["<code>ONE</code>"])
    assert mid is None, mid
    assert len(editor.calls) == 1, editor.calls
    assert editor.calls[0][1] is not None, "keyboard missing on the edit"
    assert bot.calls == [], bot.calls
    print("PASS a) single chunk: editor WITH keyboard, returns None")


def test_multi_chunk_keyboard_on_last():
    """b) Three chunks: editor WITHOUT a keyboard, middle chunk
    sent without one, LAST chunk sent WITH the keyboard, and the
    function returns the last message's id."""
    bot = FakeBot()
    ctx = FakeContext(bot)
    editor = FakeEditor()
    texts = ["<code>CHUNK1</code>", "<code>CHUNK2</code>", "<code>CHUNK3</code>"]
    mid = _run(editor, 7, ctx, texts)
    assert mid == 101, mid  # first send -> id 100, last send -> id 101
    assert len(editor.calls) == 1, editor.calls
    assert editor.calls[0][1] is None, "keyboard must NOT be on the first edit"
    assert len(bot.calls) == 2, bot.calls
    assert bot.calls[0][1] == "<code>CHUNK2</code>", bot.calls
    assert bot.calls[0][2] is None, "keyboard must NOT be on a middle chunk"
    assert bot.calls[1][1] == "<code>CHUNK3</code>", bot.calls
    assert bot.calls[1][2] is not None, "keyboard missing on the LAST chunk"
    print("PASS b) 3 chunks: keyboard only on the LAST chunk, "
          "returns its message id (101)")


def test_refresh_spec_id_follows_keyboard():
    """c) The caller logic: the refresh spec is stored under the
    message that carries the keyboard — the returned last id for
    multi-chunk, the original message id for a single chunk."""
    # Multi-chunk: spec under the returned last message id.
    bot = FakeBot()
    ctx = FakeContext(bot)
    editor = FakeEditor()
    mid = _run(editor, 7, ctx,
               ["<code>A</code>", "<code>B</code>", "<code>C</code>"])
    spec_mid = mid if mid is not None else 42
    handlers._store_result_spec(ctx, spec_mid, ("fs", "X", 1, "OTC FS", 80, "09:00", "12:00"))
    assert spec_mid == 101, spec_mid
    assert 101 in ctx.user_data["result_specs"], ctx.user_data["result_specs"]
    assert 42 not in ctx.user_data["result_specs"], ctx.user_data["result_specs"]

    # Single chunk: spec under the original message id.
    bot2 = FakeBot()
    ctx2 = FakeContext(bot2)
    editor2 = FakeEditor()
    mid2 = _run(editor2, 7, ctx2, ["<code>ONLY</code>"])
    spec_mid2 = mid2 if mid2 is not None else 42
    handlers._store_result_spec(ctx2, spec_mid2, ("fs", "X", 1, "OTC FS", 80, "09:00", "12:00"))
    assert spec_mid2 == 42, spec_mid2
    assert 42 in ctx2.user_data["result_specs"], ctx2.user_data["result_specs"]
    print("PASS c) refresh spec id: multi-chunk -> last message id "
          "(101); single chunk -> original message id (42)")


def test_last_chunk_send_failure_returns_none():
    """d) The last chunk failing to send returns None (callers fall
    back to the original message id); the first edit and the
    middle chunk still went out."""
    bot = FakeBot(fail_on_call=2)  # fail the LAST send (2nd send)
    ctx = FakeContext(bot)
    editor = FakeEditor()
    texts = ["<code>A</code>", "<code>B</code>", "<code>C</code>"]
    mid = _run(editor, 7, ctx, texts)
    assert mid is None, mid
    assert len(editor.calls) == 1, editor.calls
    assert len(bot.calls) == 2, bot.calls  # middle sent, last attempted
    print("PASS d) last chunk send failure -> None, earlier chunks "
          "still sent")


def test_editor_failure_returns_none_no_sends():
    """e) The first edit failing returns None and nothing is sent."""
    bot = FakeBot()
    ctx = FakeContext(bot)
    editor = FakeEditor(fail=True)
    mid = _run(editor, 7, ctx, ["<code>A</code>", "<code>B</code>"])
    assert mid is None, mid
    assert bot.calls == [], bot.calls
    print("PASS e) editor failure -> None, no messages sent")


def test_two_chunks_keyboard_on_last():
    """f) Two chunks (first + last, no middle): editor without a
    keyboard, last chunk WITH the keyboard, returns its id."""
    bot = FakeBot()
    ctx = FakeContext(bot)
    editor = FakeEditor()
    mid = _run(editor, 7, ctx, ["<code>FIRST</code>", "<code>LAST</code>"])
    assert mid == 100, mid
    assert editor.calls[0][1] is None, "keyboard must NOT be on the first edit"
    assert len(bot.calls) == 1, bot.calls
    assert bot.calls[0][2] is not None, "keyboard missing on the LAST chunk"
    print("PASS f) 2 chunks: keyboard only on the LAST chunk, "
          "returns its message id (100)")


def test_no_chat_id_keyboard_stays_on_first():
    """g) chat_id None with multiple chunks: no follow-up message
    can be sent, so the keyboard stays on the first edit and the
    function returns None."""
    bot = FakeBot()
    ctx = FakeContext(bot)
    editor = FakeEditor()
    mid = _run(editor, None, ctx, ["<code>A</code>", "<code>B</code>"])
    assert mid is None, mid
    assert len(editor.calls) == 1, editor.calls
    assert editor.calls[0][1] is not None, "keyboard must stay on the first edit"
    assert bot.calls == [], bot.calls
    print("PASS g) chat_id None: keyboard stays on the first edit, "
          "returns None")


def main():
    test_single_chunk_keyboard_on_edit_returns_none()
    test_multi_chunk_keyboard_on_last()
    test_refresh_spec_id_follows_keyboard()
    test_last_chunk_send_failure_returns_none()
    test_editor_failure_returns_none_no_sends()
    test_two_chunks_keyboard_on_last()
    test_no_chat_id_keyboard_stays_on_first()
    print("ALL FIX 36 TESTS PASSED")


if __name__ == "__main__":
    main()
