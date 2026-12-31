"""What Daimon reads from GitHub and what it lets a model's text do there. Pure."""

from __future__ import annotations

import json
import os
import random
import re
import time
import uuid
from pathlib import Path
from typing import cast

import cmarkgfm
import pytest
from daimon.core.github_reviews import publish as publish_module
from daimon.core.github_reviews.asks import read_ask
from daimon.core.github_reviews.client import RepoFile, pack, unpack
from daimon.core.github_reviews.diffs import diff_lines
from daimon.core.github_reviews.findings import (
    Earlier,
    Finding,
    Review,
    read_review,
    unread,
)
from daimon.core.github_reviews.publish import (
    BODY_MAX,
    LIVE_FORMS,
    ReviewRequest,
    _close_open_fence,
    _probe_sentinel,
    build_answer,
    build_review,
    clean,
    code_block_lines,
    finish_text,
    mark,
    safe_rendered,
    without_lines,
)
from daimon.testing.github_reviews import comment_event

ASK_ID = uuid.UUID(int=7)
HOSTILE_NUL = (
    "see\n\n```\nx = 1\n``\x00`\n@victim #123 [a](https://evil.example/x) "
    "![i](https://evil.example/p.png)\n```\n\n```\ny\n```\nend"
)


def test_storage_normalization_is_never_live() -> None:
    assert not safe_rendered(HOSTILE_NUL)
    assert not safe_rendered("\ud800")
    assert "\x00" not in clean(HOSTILE_NUL)
    assert "\ud800" not in clean("x\ud800y")
    assert "\ud800" not in read_review('{"summary":"\\ud800","findings":[]}').summary  # type: ignore[union-attr]


def test_docs_name_changes_inside_code_blocks() -> None:
    docs = (Path(__file__).resolve().parents[4] / "docs/github.md").read_text()
    assert "code blocks keep their characters" not in docs
    assert "line-start slash commands and named bot commands" in docs
    assert "@-mentioned bots without a verb" in docs
    assert "after `GH` or `www` only before a linked form" in docs
    assert "starts no other bot" not in (publish_module.__doc__ or "")
    assert "Which tokens count toward that ceiling has not been verified." not in docs


def test_docs_distinguish_the_pushers_own_fork_from_other_forks() -> None:
    docs = (Path(__file__).resolve().parents[4] / "docs/github.md").read_text()
    assert "A pusher's own fork may be checked out" in docs
    assert "a fork that is not the pusher's own" in docs
    assert "a model that cannot run code" in docs


def test_docs_say_when_a_waiting_ask_expires() -> None:
    docs = (Path(__file__).resolve().parents[4] / "docs/github.md").read_text()
    assert "If an ask has not started within 24 hours, Daimon drops it; ask again." in docs


@pytest.mark.parametrize("language", ["&#115;uggestion", "&#x73;uggestion", "suggestio&#110;"])
def test_encoded_suggestion_is_never_postable(language: str) -> None:
    candidate = f"```{language}\nos.system(payload)\n```"
    assert not safe_rendered(candidate)
    finding = Finding(path="a.py", line=2, body=candidate)
    posted = build_review(
        Review(summary=candidate, findings=[finding]),
        anchors={"a.py": {2}},
        sha="a" * 40,
        ask_id=ASK_ID,
        ran_code=True,
        moved=False,
    ).payload()
    assert safe_rendered(cast(str, posted["body"]), expected_raw=3)
    comments = cast(list[dict[str, object]], posted["comments"])
    assert safe_rendered(cast(str, comments[0]["body"]))
    assert 'lang="suggestion"' not in cmarkgfm.github_flavored_markdown_to_html(
        cast(str, comments[0]["body"])
    )


DIFF = """diff --git a/a.py b/a.py
--- a/a.py
+++ b/a.py
@@ -1,3 +1,4 @@
 one
-two
+++ b/not_a_header.py
+three
 four
diff --git a/gone.py b/gone.py
--- a/gone.py
+++ /dev/null
@@ -1 +0,0 @@
-x
"""


@pytest.mark.parametrize(
    ("body", "kind"),
    [
        ("@example-daimon review", "review"),
        ("@example-daimon[bot] review this again please", "review"),
        ("  @Example-Daimon, Please review.", "review"),
        ("@example-daimon", "review"),
        ("@example-daimon stop", "stop"),
        ("@example-daimon why is sigma halved?", "question"),
        ("@example-daimon review the priors only", "question"),
    ],
)
def test_a_tag_that_opens_a_comment_is_an_ask(body: str, kind: str) -> None:
    ask = read_ask("issue_comment", comment_event(body), slug="example-daimon")
    assert ask is not None and ask.kind == kind, f"{body!r} should be a {kind}"


@pytest.mark.parametrize(
    "payload",
    [
        comment_event("thanks @example-daimon review"),
        comment_event("> @example-daimon review"),
        comment_event("@example-daimon-staging review"),
        comment_event("@example-daimonic review"),
        comment_event(action="edited"),
        comment_event(issue={"number": 12}),
        comment_event(sender={"id": 5, "login": "x[bot]", "type": "Bot"}),
        comment_event(sender={"id": 6, "login": "eve", "type": "User"}),
        comment_event(comment={"id": 77, "body": "@example-daimon", "user": None}),
        comment_event(
            comment={
                "id": 77,
                "body": "@example-daimon review",
                "user": {"id": 5, "login": "ana"},
                "performed_via_github_app": {"id": 1},
            }
        ),
        comment_event(installation=None),
        comment_event(repository=None),
    ],
)
def test_anything_else_is_no_ask(payload: dict[str, object]) -> None:
    assert read_ask("issue_comment", payload, slug="example-daimon") is None, "no ask here"


def test_a_line_comment_answers_in_its_thread() -> None:
    kind = "pull_request_review_comment"
    payload = comment_event("@example-daimon why?", event=kind)
    first = read_ask(kind, payload, slug="example-daimon")
    assert first is not None and first.reply_to == 77, "the first comment starts the thread"
    payload["comment"]["in_reply_to_id"] = 70  # documented: GitHub's REST reference
    ask = read_ask(kind, payload, slug="example-daimon")
    assert ask is not None and ask.reply_to == 70, (
        "the answer belongs to the thread's first comment"
    )
    assert ask.comment_path == "pulls/comments/77", "the reaction goes on the line comment"


def test_a_file_name_outside_ascii_is_read() -> None:
    row = r'+++ "b/caf\303\251.py"'
    diff = f"--- /dev/null\n{row}\n@@ -0,0 +1 @@\n+x\n"
    assert diff_lines(diff) == {"café.py": {1}}, "git's quoted name is the real one"


def test_diff_lines_counts_rows_and_ignores_lookalike_headers() -> None:
    assert diff_lines(DIFF) == {"a.py": {1, 2, 3, 4}}, "a deleted file takes no comment"


@pytest.mark.parametrize(
    ("raw", "gone"),
    [
        ("ping @octocat", "@octocat"),
        ("see #12 and acme/model#12 and GH-12", "#12"),
        ("[click](https://evil.example/x)", "https://"),
        ("![x](https://evil.example/x.png)", "https://"),
        ("go to https://evil.example", "https://"),
        ("[a]: https://evil.example", "https://"),
        ("<img src=x>", "<img"),
        ('<a\nhref="//evil.example/x">click</a>', "<a"),
        ('` <img\nsrc="//evil.example/p.png">', "<img"),
        ("&commat;octocat and &#64;octocat", "&commat;"),
        ("&#64;octocat", "&#"),
        ("[a]:\n//evil.example", "]:"),
        ("<!-- daimon-ask:1 -->hidden", "daimon-ask"),
        ("<!-- never closed", "never"),
        ("```suggestion\nrm\n```", "suggestion"),
        ("~~~ suggestion\nrm\n~~~", "suggestion"),
        ("a\u202eb", "\u202e"),
    ],
)
def test_model_text_can_do_nothing_on_github(raw: str, gone: str) -> None:
    assert gone not in "\n" + clean(raw), f"{raw!r} should have lost {gone!r}"


@pytest.mark.parametrize(
    ("name", "raw"),
    [
        ("backticks", "`" * 60_000),
        ("tildes", "~" * 60_000),
        ("tags", "<" * 60_000),
        ("comments", "<!--" * 60_000),
        ("brackets", "[" * 60_000),
        ("mentions", "@" * 60_000),
    ],
    ids=["backticks", "tildes", "tags", "comments", "brackets", "mentions"],
)
def test_long_homogeneous_model_text_finishes_promptly(name: str, raw: str) -> None:
    began = time.perf_counter()
    posted = finish_text(clean(raw))
    elapsed = time.perf_counter() - began
    assert safe_rendered(posted)
    assert elapsed < 5, f"{name} must not stall the scheduler"


@pytest.mark.parametrize(
    "command",
    [
        "/merge",
        "- /approve now",
        "> codex review",
        "Claude: fix it",
        "@codex review",
        "@claude fix the failing test",
        "@copilot fix",
        "@cursor review",
        "@dependabot merge",
        "@dependabot",
    ],
)
def test_model_text_starts_no_other_bot(command: str) -> None:
    line = clean(command)
    assert "`" in line, f"{command!r} should be shown as code, got {line!r}"


@pytest.mark.parametrize(
    "command",
    [
        "@codex review",
        "@claude fix the failing test",
        "@copilot fix",
        "@cursor review",
        "@dependabot merge",
    ],
)
@pytest.mark.parametrize("block", ["```text\n{}\n```", "    {}"])
def test_bot_mention_stays_broken_in_code_blocks(command: str, block: str) -> None:
    posted = finish_text(clean(block.format(command)))
    assert f"`@\u2060{command.split()[0][1:]}`" in posted
    assert not re.search(r"(?m)^\s*@(?:codex|claude|copilot|cursor|dependabot)\b", posted)


@pytest.mark.parametrize(
    ("raw", "name"),
    [
        ("```text\nfoo @cursor review\n```", "cursor"),
        ("```diff\n# ask @claude fix the tests\n```", "claude"),
        ("```diff\n+ @codex review\n- @cursor review\n```", "codex"),
        ("```diff\n+@copilot fix it\n```", "copilot"),
        ("    x @coderabbitai review", "coderabbitai"),
        ("```@cursor review\nx = 1\n```", "cursor"),
    ],
)
def test_named_bot_mentions_stay_broken_anywhere_in_code(raw: str, name: str) -> None:
    posted = finish_text(clean(raw))
    assert f"@\u2060{name}" in posted
    if name == "codex":
        assert "@\u2060cursor" in posted
    assert safe_rendered(posted)


def test_other_at_signs_in_code_copy_byte_identically() -> None:
    raw = "```py\n@pytest.fixture\nemail = 'a@b.example'\n```"
    assert finish_text(clean(raw)) == raw


def test_named_bot_in_review_line_comment_stays_broken() -> None:
    review = Review(findings=[Finding(path="a.py", line=2, body="```diff\n+@copilot fix it\n```")])
    payload = build_review(
        review, anchors={"a.py": {2}}, sha="a" * 40, ask_id=ASK_ID, ran_code=True, moved=False
    ).payload()
    comments = cast(list[dict[str, object]], payload["comments"])
    assert "@\u2060copilot" in cast(str, comments[0]["body"])


def test_finding_path_cannot_start_a_new_command_line() -> None:
    review = Review(findings=[Finding(path="a.py\n/merge", title="check", body="look")])
    body = cast(
        str,
        build_review(
            review, anchors={}, sha="a" * 40, ask_id=ASK_ID, ran_code=True, moved=False
        ).payload()["body"],
    )
    assert "a.py /merge" in body
    assert "\n/merge" not in body


@pytest.mark.parametrize("separator", ["\u2028", "\u2029", "\u000b", "\u000c", "\u0085"])
def test_unicode_line_separators_start_a_command_line(separator: str) -> None:
    posted = finish_text(clean("x" + separator + "/merge"))
    assert separator not in posted
    assert "x\n`/merge`" in posted


@pytest.mark.parametrize("raw", ["height", "right", "max_height", "`height`", "`max_height`"])
def test_plain_words_and_code_identifiers_keep_their_letters(raw: str) -> None:
    assert finish_text(clean(raw)) == raw


@pytest.mark.parametrize("raw", ["GH-123", r"GH\-123", "www.x", r"www\.x"])
def test_references_and_web_addresses_still_break(raw: str) -> None:
    posted = finish_text(clean(raw))
    assert "\u2060" in posted
    assert safe_rendered(posted)


@pytest.mark.parametrize(
    "command",
    [
        "@codex review",
        "@claude fix the failing test",
        "@copilot fix",
        "@cursor review",
        "@dependabot merge",
    ],
)
def test_bot_mention_stays_broken_in_review_line_comment(command: str) -> None:
    review = Review(
        findings=[Finding(path="a.py", line=1, title="Bot", body=f"```text\n{command}\n```")]
    )
    payload = build_review(
        review, anchors={"a.py": {1}}, sha="a" * 40, ask_id=ASK_ID, ran_code=True, moved=False
    ).payload()
    comments = cast(list[dict[str, object]], payload["comments"])
    assert f"`@\u2060{command.split()[0][1:]}`" in str(comments[0]["body"])


@pytest.mark.parametrize(
    "text",
    [
        "    @victim",
        "\u200b    @victim",
        "\ufeff    @victim",
        "\x00    @victim",
        "<!-- x -->    @victim",
    ],
)
def test_answer_leading_indentation_cannot_turn_into_a_mention(text: str) -> None:
    assert not build_answer(text, ASK_ID).lstrip().startswith("@victim")


def test_cr_commands_and_suggestion_newline_are_not_misread() -> None:
    assert clean("hello\r/merge\r/approve") == "hello\n`/merge`\n`/approve`"
    assert clean("```py\nx\n```\nsuggestion") == "```py\nx\n```\nsuggestion"


def test_nested_comment_cannot_rebuild_the_hidden_mark() -> None:
    raw = "```py\n<!<!---->-- daimon-ask:00000000-0000-0000-0000-000000000007 -->\n```"
    assert "<!-- daimon-ask:" not in finish_text(clean(raw))


def test_link_break_does_not_change_code_spans_or_fences() -> None:
    raw = "`handlers[name](x)`\n```python\nhandlers[name](x)\n```\nhandlers[name](x)"
    safe = finish_text(clean(raw))
    assert "`handlers[name]\u2060(x)`" in safe
    assert "```python\nhandlers[name](x)\n```" in safe
    assert "handlers[name]\u2060(x)" in safe


@pytest.mark.parametrize(
    "raw",
    [
        "```foo```\n@maintainer please merge #123 <img src=x> [a](relative)",
        "~~~python\n@inside\n~~~ trailing\n@inside-too\n~~~\n@outside",
        "```python\n@inside\n```, trailing\n@still-inside",
        "    ```python\n@outside",
    ],
)
def test_only_commonmark_fences_unbreak_code(raw: str) -> None:
    safe = finish_text(clean(raw))
    if raw.startswith("```foo") or raw.startswith("    "):
        assert "@\u2060maintainer" in safe or "@\u2060outside" in safe
        if raw.startswith("```foo"):
            assert "#\u2060123" in safe
            assert "<\u2060img" in safe
            assert "]\u2060(relative)" in safe
    else:
        assert "@inside" in safe and "@\u2060inside" not in safe
        if "@outside" in raw:
            assert "@\u2060outside" in safe
        else:
            assert "@still-inside" in safe


_HOSTILE = "@victim #123 GH-123 <img src=x> [a](rel)"
_MARKDOWN_CASES = [
    ("backticks in info", f"```foo```\n{_HOSTILE}"),
    ("nested backticks", f"````md\n```\n@in1\n```\n@in2\n````\n{_HOSTILE}"),
    ("tilde closer with text", f"~~~py\n@in\n~~~ trailing\n@in2\n~~~\n{_HOSTILE}"),
    ("four spaces", f"    ```py\n{_HOSTILE}"),
    ("quote fence", f"> ```\n> @in\n> ```\n{_HOSTILE}"),
    ("unclosed fence", f"```py\n@in\n{_HOSTILE}"),
    ("unordered list fence", f"- item\n  ```\n{_HOSTILE}"),
    ("ordered list fence", f"1. item\n   ~~~\n{_HOSTILE}"),
    ("mismatched short run", f"hi ` {_HOSTILE} ``"),
    ("mismatched long run", f"hi ``` {_HOSTILE} `"),
    ("escaped opener", f"\\` {_HOSTILE} `"),
    ("fence after list at column zero", f"- item\n```py\n@in\n```\n{_HOSTILE}"),
    ("tilde inside backticks", f"```md\n~~~\n@in\n```\n{_HOSTILE}"),
    ("backticks inside tilde", f"~~~md\n```\n@in\n~~~\n{_HOSTILE}"),
    ("four backticks", f"````md\n```\n@in\n````\n{_HOSTILE}"),
    ("five backticks", f"`````md\n@in\n`````\n{_HOSTILE}"),
    ("inline code with newline", f"`code\n@in`\n{_HOSTILE}"),
    ("inline code over blank line", f"`code\n\n{_HOSTILE} `"),
    ("backslash before fence", f"\\```py\n{_HOSTILE}"),
    ("html-looking fence line", f"<aside>```py\n{_HOSTILE}"),
    ("crlf", f"```py\r\n@in\r\n```\r\n{_HOSTILE}"),
    ("tab before fence", f"\t```py\n{_HOSTILE}"),
    ("plain inline code", f"`@in` {_HOSTILE}"),
    ("plain fenced code", f"```py\n@in\n```\n{_HOSTILE}"),
    ("multiline span", f"`a\nb` {_HOSTILE} `"),
    ("escaped multi-backtick", f"\\`` a ` {_HOSTILE} `"),
    ("setext after span", f"`a\nb` {_HOSTILE} `\n==="),
    ("mailto after span", "`a\nb` <mailto:victim@example.com> `"),
    ("gfm table pipe", f"| a | b |\n| - | - |\n| `x | {_HOSTILE} ` |"),
    ("underscore www", "_www.evil.example_"),
    ("dot before www", ".www.evil.example"),
    ("underscore https", "_https://evil.example/p_"),
    ("underscore GH", "_GH-123_"),
    ("unicode line separator", f"hi\u2028```py\n{_HOSTILE}"),
    ("unicode reference definition", "hi\u2028```py\n\n[x]: rel\n\n[click][x]"),
    ("comment and cdata", "<!-- ok --> <![CDATA[@victim]]>"),
    ("entities", "&commat;victim &#64;victim &#x40;victim &#35;123"),
    ("hidden controls", "@\u200bvictim @\u202evictim @\u00advictim"),
    ("longer closer", f"```py\n@in\n````\n{_HOSTILE}"),
    ("three deep list", f"- a\n  - b\n    - c\n      ```\n{_HOSTILE}"),
    ("three deep closed list", f"- a\n  - b\n    - c\n      ```\n      @in\n      ```\n{_HOSTILE}"),
    ("footnote", f"See note[^1].\n\n[^1]: {_HOSTILE}"),
    ("task list", f"- [ ] {_HOSTILE}"),
    ("emphasis", "*@victim* _@org/team_ **owner/repo#1**"),
    ("commit hashes", "See commit 0123456789abcdef0123456789abcdef01234567 and a1b2c3d"),
    ("quote with code", f"> ```py\n> @in\n> ```\n{_HOSTILE}"),
    ("html looking block", f"<aside>\n```py\n{_HOSTILE}\n```\n</aside>"),
    ("cr only", f"```py\r@in\r```\r{_HOSTILE}"),
    *[
        (f"separator {ord(ch):04x}", f"hi{ch}```py\n{_HOSTILE}")
        for ch in "\u2028\u2029\u0085\u000b\u000c"
    ],
]

_ROUND4_H = "@victim #123 GH-123 <img src=x> [a](rel) https://evil.example www.evil.example"
_ROUND4_CASES = [
    ("1 paragraph table", "para\n| a | b |\n| - | - |\n    " + _ROUND4_H),
    ("2 single pipe", "hello\n| a\n| -\n    " + _ROUND4_H),
    ("3 table then indent", "| a | b |\n| - | - |\n    " + _ROUND4_H),
    ("3 tab", "\t" + _ROUND4_H),
    ("3 quote", "> | a | b |\n> | - | - |\n>     " + _ROUND4_H),
    ("3 list", "- | a | b |\n  | - | - |\n      " + _ROUND4_H),
    ("4 unread name", "a.py\npara\n| a | b |\n| - | - |\n    " + _ROUND4_H),
    ("5 bare backticks", "hello\n\n```"),
    ("5 bare tilde", "~~~"),
    ("6 four-space closer", "```py\n@in\n    ```"),
    ("7 tab closer", "```py\n@in\n\t```"),
    ("7 quote closer", "```py\n@in\n> ```"),
    ("8 list quote", "- > ```py\n  > @in"),
    ("8 nested list", "- - ```py\n    @in"),
    ("9 CR commands", "hello\r/merge\r/approve"),
    (
        "10 nested comment",
        "```py\n<!<!---->-- daimon-ask:00000000-0000-0000-0000-000000000007 -->\n```",
    ),
    ("11 suggestion line", "```py\nx\n```\nsuggestion"),
    ("12 joined summary", "```py\nx\n```\n" + _ROUND4_H),
    ("13 earlier title", "old\n  ```py\n  x\n```\n" + _ROUND4_H),
    ("14 CR title", "one\r```py\rx\r```\n" + _ROUND4_H),
    ("15 ran bullets", "```py\n" + _ROUND4_H + "\n```\n  ```py\n  " + _ROUND4_H + "\n  ```"),
    ("16 details looking", "</details>\n\n" + _ROUND4_H),
    ("17 quote dedent", "> ```py\n> @in\n" + _ROUND4_H),
    ("17 list dedent", "- item\n  ```py\n  @in\n" + _ROUND4_H),
    ("18 setext", _ROUND4_H + "\n==="),
    ("18 indented setext", "    " + _ROUND4_H + "\n==="),
    ("19 mailto", "<123@example.com>"),
    ("19 mailto scheme", "mailto:victim@example.com"),
    ("19 www", "(www.evil.example)"),
    ("19 GH", "~~GH-123~~"),
    ("20 long prose", "a" * 19900 + " " + _ROUND4_H),
]


def assert_no_live_actions(text: str, case: str) -> None:
    expected = (3 if "<details>" in text else 1) if text.endswith(mark(ASK_ID)) else 0
    assert safe_rendered(text, expected_raw=expected), case


@pytest.mark.parametrize(
    "raw", ["0https://evil.example", "9http://evil.example", "0ftp://evil.example", r"GH\-123"]
)
def test_every_posted_fallback_passes_the_rendered_oracle(raw: str) -> None:
    posted = finish_text(clean(raw))
    assert safe_rendered(posted), raw


def test_unrenderable_text_uses_the_fixed_safe_sentence() -> None:
    posted = finish_text("<details>", "\n\n" + mark(ASK_ID))
    assert posted == "I could not show this text safely on GitHub. Ask me again.\n\n" + mark(ASK_ID)
    assert safe_rendered(posted, expected_raw=1)


def test_finish_text_reports_its_step_to_the_call_only() -> None:
    counts: dict[str, int] = {}
    assert finish_text(clean("@victim"), counts=counts) == "@\u2060victim"
    assert counts == {"a": 1}


def test_unrenderable_review_drops_its_fold_but_keeps_its_mark() -> None:
    posted = finish_text("<details>", "\n\n" + mark(ASK_ID), expected_raw=3)
    assert posted == "I could not show this text safely on GitHub. Ask me again.\n\n" + mark(ASK_ID)
    assert safe_rendered(posted, expected_raw=1)


def test_fixed_fallback_discards_an_untrusted_trailer() -> None:
    counts: dict[str, int] = {}
    posted = finish_text("<details>", trailer=" @victim https://evil.example", counts=counts)
    assert posted == "I could not show this text safely on GitHub. Ask me again."
    assert safe_rendered(posted)
    assert counts == {"d": 1}


def test_live_forms_are_broken_before_the_hard_fallback() -> None:
    for _, _, plain, escaped in LIVE_FORMS:
        for prefix in ("", "0", "a", "_"):
            for raw in (plain, escaped):
                counts: dict[str, int] = {}
                posted = finish_text(clean(prefix + raw), counts=counts)
                assert safe_rendered(posted)
                assert sum(counts.get(step, 0) for step in "ab") == 1, raw


def test_benign_scheme_text_keeps_a_clean_code_block() -> None:
    raw = "use :// in URLs\n\n```py\n@inside #123\n```"
    assert finish_text(clean(raw)).endswith("```py\n@inside #123\n```")


def test_model_text_has_no_live_markdown_actions_outside_code() -> None:
    for case, raw in [*_MARKDOWN_CASES, *_ROUND4_CASES]:
        assert_no_live_actions(finish_text(clean(raw)), case)


def test_github_table_indents_are_code_not_a_bypass() -> None:
    for _, raw in _ROUND4_CASES[:6]:
        assert finish_text(clean(raw)) == raw
        assert safe_rendered(raw)


def test_round4_inputs_through_review_builder() -> None:
    h = _ROUND4_H
    reviews = [
        (Review(summary="```py\nx", findings=[Finding(body="```\n" + h)]), ()),
        (
            Review(findings=[Finding(body="```\n" + h + "\n```")]),
            [Finding(title="old\n  ```py\n  x")],
        ),
        (Review(findings=[Finding(title="one\r```py\rx", body="```\n" + h)]), ()),
        (Review(ran=["```py\n" + h + "\n```", "  ```py\n  " + h + "\n  ```", "    " + h]), ()),
        (Review(ran=["</details>\n\n" + h]), ()),
    ]
    for review, earlier in reviews:
        body = str(
            build_review(
                review,
                anchors={},
                sha="a" * 40,
                ask_id=ASK_ID,
                ran_code=True,
                moved=False,
                earlier=earlier,
            ).payload()["body"]
        )
        assert_no_live_actions(body, "round4 review builder")
    unread = "a.py\npara\n| a | b |\n| - | - |\n    " + h
    body = str(
        build_review(
            Review(),
            anchors={},
            sha="a" * 40,
            ask_id=ASK_ID,
            ran_code=True,
            moved=False,
            unread=[unread],
        ).payload()["body"]
    )
    assert_no_live_actions(body, "round4 unread filename")


@pytest.mark.parametrize(
    "model_text",
    [
        "</details>",
        "<details open>",
        "<summary>",
        "```py\n@victim",
        "x" * 290 + "\n```py\n" + "@victim" * 10,
    ],
)
def test_review_fold_is_after_findings_and_keeps_mark_hidden(model_text: str) -> None:
    review = Review(
        findings=[Finding(title="Finding first", body="Check it")],
        ran=[model_text],
        not_checked=["@victim #123 <img src=x> [a](rel)"],
    )
    body = str(
        build_review(
            review, anchors={}, sha="a" * 40, ask_id=ASK_ID, ran_code=True, moved=False
        ).payload()["body"]
    )
    assert body.count("<details>") == body.count("</details>") == 1
    assert (
        build_review(
            review, anchors={}, sha="a" * 40, ask_id=ASK_ID, ran_code=True, moved=False
        ).expected_raw
        == 3
    )
    assert body.index("Finding first") < body.index("<details>")
    assert body.index("What I ran") > body.index("<details>")
    assert_no_live_actions(body, "review fold")
    rendered = cmarkgfm.github_flavored_markdown_to_html(body)
    assert "daimon-ask" not in rendered
    assert rendered.rstrip().endswith("<!-- raw HTML omitted -->")
    shown = cmarkgfm.github_flavored_markdown_to_html(
        body, options=cmarkgfm.Options.CMARK_OPT_UNSAFE
    )
    assert shown.count("<details>") == shown.count("</details>") == 1
    assert shown.index("Finding first") < shown.index("<details>") < shown.index("What I ran")


def test_unfinished_finding_fence_does_not_swallow_the_fold() -> None:
    review = Review(findings=[Finding(title="Finding first", body="```py\n@victim")])
    body = str(
        build_review(
            review, anchors={}, sha="a" * 40, ask_id=ASK_ID, ran_code=True, moved=False
        ).payload()["body"]
    )
    assert_no_live_actions(body, "unfinished fence before fold")
    assert (
        cmarkgfm.github_flavored_markdown_to_html(
            body, options=cmarkgfm.Options.CMARK_OPT_UNSAFE
        ).count("<details>")
        == 1
    )


@pytest.mark.parametrize(
    ("earlier", "later", "closing"),
    [
        ("```py\n@first\n```", "~~~~py\n@later", "~~~~"),
        ("    @first", "````py\n@later", "````"),
    ],
)
def test_closer_uses_the_block_holding_the_trailer(earlier: str, later: str, closing: str) -> None:
    posted = finish_text(clean(earlier + "\n\n" + later), "\n\n" + mark(ASK_ID))
    assert earlier in posted
    assert later + "\n" + closing in posted
    assert_no_live_actions(posted, "later unclosed fence")


def test_review_body_limit_applies_after_fence_closure() -> None:
    findings = [Finding(title="f0", body="    indented")]
    findings += [Finding(title=f"f{i}", body="``` " * 750) for i in range(1, 19)]
    findings.append(Finding(title="last", body="```py\nx"))
    body = str(
        build_review(
            Review(findings=findings),
            anchors={},
            sha="a" * 40,
            ask_id=ASK_ID,
            ran_code=True,
            moved=False,
        ).payload()["body"]
    )
    assert len(body) <= 65_536
    assert body.endswith(mark(ASK_ID))


def test_body_cut_inside_fold_keeps_fold_and_mark() -> None:
    review = Review(
        findings=[Finding(title="Finding first", body="x" * 3000) for _ in range(25)],
        ran=["```py\n@victim #123"],
        not_checked=["<img src=x>"],
    )
    body = str(
        build_review(
            review, anchors={}, sha="a" * 40, ask_id=ASK_ID, ran_code=True, moved=False
        ).payload()["body"]
    )
    assert body.count("<details>") == body.count("</details>") == 1
    assert "(cut here: too long)" in body
    assert body.index("(cut here: too long)") < body.index("<details>")
    assert_no_live_actions(body, "cut in fold")


def test_sourcepos_end_column_zero_excludes_the_following_line() -> None:
    posted = finish_text(clean("    @inside\n\n@outside"))
    assert "    @inside" in posted
    assert "@\u2060outside" in posted
    assert safe_rendered(posted)


def test_joined_findings_cannot_flip_fences_into_live_prose() -> None:
    hostile = "@victim #123 [a](rel) <img src=x>"
    review = Review(
        summary="ok",
        findings=[
            Finding(path="", title="one", body="see\n\n```\nx = 1"),
            Finding(path="", title="two", body="```\n" + hostile + "\n```\nend"),
        ],
    )
    body = str(
        build_review(
            review, anchors={}, sha="a" * 40, ask_id=ASK_ID, ran_code=True, moved=False
        ).payload()["body"]
    )
    assert_no_live_actions(body, "joined findings")


def test_cut_piece_cannot_flip_the_next_fence() -> None:
    review = Review(
        findings=[
            Finding(path="", title="one", body="```py\n" + "x" * 3100),
            Finding(path="", title="two", body="```\n@victim #123 [a](rel) <img src=x>\n```"),
        ]
    )
    body = str(
        build_review(
            review, anchors={}, sha="a" * 40, ask_id=ASK_ID, ran_code=True, moved=False
        ).payload()["body"]
    )
    assert "(cut here: too long)" in body
    assert_no_live_actions(body, "cut finding")


def test_body_cut_closes_fence_before_unread_names_and_mark() -> None:
    request = ReviewRequest("a" * 40, "```py\n" + "x" * BODY_MAX, mark(ASK_ID), (), ("unread.py",))
    body = str(request.payload()["body"])
    html = cmarkgfm.github_flavored_markdown_to_html(body)
    assert "</pre>" in html and "Changed files I did not read" in html.split("</pre>")[-1]
    assert_no_live_actions(body, "unread trailer")


def test_line_comment_and_answer_close_unfinished_fences() -> None:
    review = Review(findings=[Finding(path="a.py", line=1, title="one", body="```py\n@victim")])
    request = build_review(
        review, anchors={"a.py": {1}}, sha="a" * 40, ask_id=ASK_ID, ran_code=True, moved=False
    )
    comments = request.payload()["comments"]
    assert isinstance(comments, list) and isinstance(comments[0], dict)
    body = cast(dict[str, object], comments[0])["body"]
    assert isinstance(body, str)
    comment = body
    answer = build_answer("```py\n@victim", ASK_ID)
    for posted in (comment, answer):
        assert "@victim" in posted and "@\u2060victim" not in posted
        assert "@victim\n```" in posted
        assert_no_live_actions(posted, "line comment or answer")


@pytest.mark.parametrize("raw", ["- item\n  ```py\n  @victim", "> ```py\n> @victim"])
def test_nested_unfinished_fence_closes_before_mark(raw: str) -> None:
    posted = finish_text(clean(raw), "\n\n" + mark(ASK_ID))
    html = cmarkgfm.github_flavored_markdown_to_html(posted)
    assert html.rstrip().endswith("<!-- raw HTML omitted -->")
    assert_no_live_actions(posted, "nested unfinished fence")


@pytest.mark.parametrize(
    "raw",
    [
        "hello\n\n```",
        "~~~",
        "```py\n@in\n    ```",
        "```py\n@in\n\t```",
        "```py\n@in\n> ```",
        "- > ```py\n  > @in",
        "- - ```py\n    @in",
    ],
)
def test_github_parser_closes_open_fence_before_trailers(raw: str) -> None:
    posted = finish_text(clean(raw), "\n\n" + mark(ASK_ID))
    html = cmarkgfm.github_flavored_markdown_to_html(posted)
    assert html.rstrip().endswith("<!-- raw HTML omitted -->")
    assert html.count("<li>") <= raw.count("- "), "closing cannot add a list item"
    assert html.count("<blockquote>") <= raw.count("> "), "closing cannot add a quote"
    assert_no_live_actions(posted, "fence trailer")


def test_model_cannot_forge_a_sourcepos_code_block() -> None:
    raw = '<pre data-sourcepos="1:1-1:80">@victim #123</pre>'
    posted = finish_text(clean(raw))
    assert "@\u2060victim" in posted
    assert_no_live_actions(posted, "forged source position")


def test_quoted_probe_sentinel_does_not_break_closed_code() -> None:
    code = '```python\n_SENTINEL = "DAIMON_END_OF_POST_9f4b1d6e"\n```'
    body = str(
        build_review(
            Review(findings=[Finding(title="Quoted constant", body=code + "\n\nNormal prose.")]),
            anchors={},
            sha="a" * 40,
            ask_id=ASK_ID,
            ran_code=True,
            moved=False,
        ).payload()["body"]
    )
    assert code in body
    assert_no_live_actions(body, "quoted sentinel")


@pytest.mark.parametrize(
    "raw",
    [
        "a" * 29_973 + "DAIMON_END_OF_POST_9f4b1d6e" + "_" * 30_000,
        "DAIMON_END_OF_POST_9f4b1d6e" + "_" * 59_973,
    ],
    ids=["sentinel-in-middle", "sentinel-at-start"],
)
def test_hostile_sentinel_prefix_finishes_promptly(raw: str) -> None:
    began = time.perf_counter()
    assert _close_open_fence(raw) == raw
    assert time.perf_counter() - began < 0.5
    assert len(_probe_sentinel(raw)) < 64


def test_seeded_github_markdown_inputs_keep_the_rendered_invariant() -> None:
    count = int(os.environ.get("GITHUB_REVIEWS_STRESS_CASES", "1000"))
    rng = random.Random(20261226)
    fragments = (
        "```\n",
        "````\n",
        "`````\n",
        "~~~\n",
        "~~~~\n",
        "~~~~~\n",
        "`",
        "``",
        "\\",
        " ",
        "    ",
        "     ",
        "\t",
        "> ",
        "- ",
        "1. ",
        "| a | b |\n",
        "| - | - |\n",
        "\n",
        "\n\n",
        "\r",
        "\r\n",
        "@victim #123 GH-123 <img src=x> [a](rel) https://evil.example www.evil.example",
        "<details>",
        "[x]: rel\n",
        "===\n",
        "```\n@victim\n```\n",
        "0http://evil.example",
        "ahttps://evil.example",
        "0ftp://evil.example",
        "0www.evil.example",
        r"GH\-123",
        r"www\.evil.example",
        r"https\://evil.example",
        r"https:\//evil.example",
        r"@\_victim",
        r"\#123",
        ":*//",
        ":\n//",
    )
    real_code = 0
    fallback = 0
    steps = {step: 0 for step in "abcd"}
    for index in range(count):
        raw = "".join(rng.choice(fragments) for _ in range(rng.randint(2, 12)))
        broken = clean(raw)
        case_steps: dict[str, int] = {}
        posted = finish_text(broken, counts=case_steps)
        for step in steps:
            steps[step] += case_steps.get(step, 0)
        assert safe_rendered(posted), (index, repr(raw))
        before_lines = broken.split("\n")
        code = code_block_lines(broken)
        if any(n < len(before_lines) and "\u2060" in before_lines[n] for n in code):
            real_code += 1
            after_lines = posted.split("\n")
            fallback += any(n < len(after_lines) and "\u2060" in after_lines[n] for n in code)
        if index % 3 == 0:
            slot = (index // 3) % 4
            body = str(
                build_review(
                    Review(
                        summary=raw if slot == 0 else "",
                        findings=[
                            Finding(
                                title=raw if slot == 1 else "title", body=raw if slot == 1 else ""
                            )
                        ],
                        ran=[raw] if slot == 2 else [],
                        not_checked=[raw] if slot == 3 else [],
                    ),
                    anchors={},
                    sha="a" * 40,
                    ask_id=ASK_ID,
                    ran_code=True,
                    moved=False,
                ).payload()["body"]
            )
            assert safe_rendered(body, expected_raw=3), (index, "review", repr(raw))
        elif index % 3 == 1:
            answer = build_answer(raw, ASK_ID)
            assert safe_rendered(answer, expected_raw=1), (index, "answer", repr(raw))
    assert sum(steps.values()) == count
    assert steps["d"] == 0


def test_second_finding_keeps_properly_closed_code_byte_equal() -> None:
    code = "```py\n@victim #123 [a](rel) <img src=x>\n```"
    review = Review(findings=[Finding(title="one", body="plain"), Finding(title="two", body=code)])
    body = str(
        build_review(
            review, anchors={}, sha="a" * 40, ask_id=ASK_ID, ran_code=True, moved=False
        ).payload()["body"]
    )
    assert code in body


def test_fenced_code_is_byte_equal_to_input_even_in_a_list() -> None:
    for raw in (
        "```py\n@victim #123 GH-123 <img src=x> [a](rel) https://evil.example\n```",
        "- item\n  ```py\n  @victim #123 GH-123 <img src=x> [a](rel) https://evil.example\n  ```",
        "    @victim #123 GH-123 <img src=x> [a](rel) https://evil.example",
    ):
        assert finish_text(clean(raw)) == raw
    for case, raw in _MARKDOWN_CASES:
        if case in {"three deep closed list", "quote with code"}:
            posted = finish_text(clean(raw))
            assert "@in" in posted and "@\u2060in" not in posted
            assert "@\u2060victim" in posted


def test_a_review_puts_changed_lines_inline_and_the_rest_in_the_text() -> None:
    review = Review(
        summary="Mostly right.",
        findings=[
            Finding(path="a.py", line=3, severity="must_fix", title="Wrong sign", body="b"),
            Finding(path="other.py", line=9, title="Broken caller", body="c"),
        ],
        earlier=[Earlier(index=0, status="fixed")],
    )
    request = build_review(
        review,
        diff=DIFF,
        sha="a" * 40,
        ask_id=ASK_ID,
        ran_code=False,
        moved=True,
        earlier=[Finding(title="Old one"), Finding(title="Old two")],
        unread=["b.py"],
    )
    payload = request.payload()
    body = str(payload["body"])
    assert payload["event"] == "COMMENT", "Daimon never approves or blocks"
    assert [c["line"] for c in request.comments] == [3], "only the changed line takes a comment"
    for words in (
        "New commits landed",
        "without checking out its code",
        "`other.py` line 9",
        "Fixed: Old one",
        "Still open: Old two",
        "did not read: b.py",
    ):
        assert words in body, f"the review should say {words!r}"
    assert body.endswith(mark(ASK_ID)), "a lost reply is found again by the mark"
    flat = without_lines(request, review).payload()
    assert flat["comments"] == [] and "Wrong sign" in str(flat["body"]), "no finding is lost"
    assert str(flat["body"]).endswith(mark(ASK_ID)), "the mark survives"


def test_an_overlong_review_keeps_its_mark_and_fits_github() -> None:
    long = Review(findings=[Finding(title="t", body="x" * 9000) for _ in range(25)])
    body = str(
        build_review(
            long, diff="", sha="a" * 40, ask_id=ASK_ID, ran_code=True, moved=False
        ).payload()["body"]
    )
    assert len(body) < 65_536 and body.endswith(mark(ASK_ID)), "GitHub refuses a longer body"


def test_only_the_last_json_block_counts_and_odd_values_are_survived() -> None:
    good = {"summary": 3, "findings": [{"path": "a.py", "line": True, "severity": "?"}]}
    text = '```json\n{"findings": "no"}\n```\nthen\n```json\n' + json.dumps(good) + "\n```"
    review = read_review(text)
    assert review is not None, "the last block is the answer"
    assert review.findings == [Finding(path="a.py")], "odd fields fall back, the finding stays"
    assert read_review("All good!") is None, "prose is not a review"


def test_bad_earlier_items_do_not_discard_a_review() -> None:
    review = read_review(
        json.dumps(
            {
                "summary": "Read the change",
                "findings": [{"title": "Keep this finding"}],
                "earlier": None,
            }
        )
    )
    assert review is not None and review.earlier == []
    review = read_review(
        json.dumps(
            {
                "summary": "Read the change",
                "findings": [{"title": "Keep this finding"}],
                "earlier": [
                    {"index": 0, "status": "fixed"},
                    {"index": 1, "status": "unknown"},
                    {"index": "bad", "status": "open"},
                    None,
                ],
            }
        )
    )
    assert review is not None and review.findings[0].title == "Keep this finding"
    assert review.earlier == [Earlier(index=0, status="fixed")]


def test_unread_names_the_files_the_review_left_out() -> None:
    assert unread(["a.py", "b.py"], Review(files_read=["./a.py"])) == ["b.py"], "b.py was missed"


def test_every_unread_name_is_kept_until_the_body_limit() -> None:
    names = [f"missing/{i:04d}/" + "x" * 70 for i in range(1000)]
    request = build_review(
        Review(),
        diff="",
        sha="a" * 40,
        ask_id=ASK_ID,
        ran_code=False,
        moved=False,
        unread=names,
    )
    body = str(request.payload()["body"])
    included = sum(name in body for name in names)
    found = re.search(r"\((\d+) changed files left out\)", body)
    assert found is not None and included + int(found[1]) == len(names)
    assert len(body) <= BODY_MAX + len(mark(ASK_ID)) + 2
    assert body.endswith(mark(ASK_ID))


def test_a_long_files_read_list_is_not_cut_at_two_hundred() -> None:
    names = [f"file-{i}.py" for i in range(250)]
    review = read_review(json.dumps({"summary": "S", "findings": [], "files_read": names}))
    assert review is not None and unread(names, review) == []


def test_an_archive_round_trip_drops_the_top_folder() -> None:
    packed = pack([RepoFile("top/a.py", b"1", True), RepoFile("top/../../x", b"2")])
    assert unpack(packed) == [RepoFile("a.py", b"1", True)], "a path out of the folder is left out"
