"""What Daimon reads from GitHub and what it lets a model's text do there. Pure."""

from __future__ import annotations

import json
import re
import uuid

import pytest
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
    ReviewRequest,
    build_answer,
    build_review,
    clean,
    finish_text,
    mark,
    without_lines,
)
from daimon.testing.github_reviews import comment_event
from markdown_it import MarkdownIt
from markdown_it.token import Token

ASK_ID = uuid.UUID(int=7)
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
        ("@pymc-daimon review", "review"),
        ("@pymc-daimon[bot] review this again please", "review"),
        ("  @PyMC-Daimon, Please review.", "review"),
        ("@pymc-daimon", "review"),
        ("@pymc-daimon stop", "stop"),
        ("@pymc-daimon why is sigma halved?", "question"),
        ("@pymc-daimon review the priors only", "question"),
    ],
)
def test_a_tag_that_opens_a_comment_is_an_ask(body: str, kind: str) -> None:
    ask = read_ask("issue_comment", comment_event(body), slug="pymc-daimon")
    assert ask is not None and ask.kind == kind, f"{body!r} should be a {kind}"


@pytest.mark.parametrize(
    "payload",
    [
        comment_event("thanks @pymc-daimon review"),
        comment_event("> @pymc-daimon review"),
        comment_event("@pymc-daimon-staging review"),
        comment_event("@pymc-daimonic review"),
        comment_event(action="edited"),
        comment_event(issue={"number": 12}),
        comment_event(sender={"id": 5, "login": "x[bot]", "type": "Bot"}),
        comment_event(sender={"id": 6, "login": "eve", "type": "User"}),
        comment_event(comment={"id": 77, "body": "@pymc-daimon", "user": None}),
        comment_event(
            comment={
                "id": 77,
                "body": "@pymc-daimon review",
                "user": {"id": 5, "login": "ana"},
                "performed_via_github_app": {"id": 1},
            }
        ),
        comment_event(installation=None),
        comment_event(repository=None),
    ],
)
def test_anything_else_is_no_ask(payload: dict[str, object]) -> None:
    assert read_ask("issue_comment", payload, slug="pymc-daimon") is None, "no ask here"


def test_a_line_comment_answers_in_its_thread() -> None:
    kind = "pull_request_review_comment"
    payload = comment_event("@pymc-daimon why?", event=kind)
    first = read_ask(kind, payload, slug="pymc-daimon")
    assert first is not None and first.reply_to == 77, "the first comment starts the thread"
    payload["comment"]["in_reply_to_id"] = 70  # documented: GitHub's REST reference
    ask = read_ask(kind, payload, slug="pymc-daimon")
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
    "command", ["/merge", "- /approve now", "> codex review", "Claude: fix it"]
)
def test_model_text_starts_no_other_bot(command: str) -> None:
    line = clean(command)
    assert "`" in line, f"{command!r} should be shown as code, got {line!r}"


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


def assert_no_live_actions(text: str, case: str) -> None:
    def check(tokens: list[Token]) -> None:
        for token in tokens:
            if token.type in {"fence", "code_block", "code_inline"}:
                continue
            if token.type in {"html_block", "html_inline"}:
                assert token.content.strip() == mark(ASK_ID) or not re.search(
                    r"<[a-zA-Z/!?]", token.content
                ), case
            if token.type == "link_open":
                raise AssertionError(f"{case}: a live link remained")
            if token.type == "text":
                assert not re.search(r"@\w|#\d|GH-\d|www\.|https?://", token.content), case
            if token.children:
                check(token.children)

    for parser in (MarkdownIt("commonmark"), MarkdownIt("gfm-like", {"linkify": False})):
        rendered = parser.render(text)
        assert "<img " not in rendered and 'href="rel"' not in rendered, case
        check(parser.parse(text))


def test_model_text_has_no_live_markdown_actions_outside_code() -> None:
    for case, raw in _MARKDOWN_CASES:
        assert_no_live_actions(finish_text(clean(raw)), case)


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
    for parser in (MarkdownIt("commonmark"), MarkdownIt("gfm-like", {"linkify": False})):
        tokens = parser.parse(body)
        assert any(
            t.type == "inline" and "Changed files I did not read" in t.content for t in tokens
        )
        assert any(t.type == "html_block" and t.content.strip() == mark(ASK_ID) for t in tokens)


def test_line_comment_and_answer_close_unfinished_fences() -> None:
    review = Review(findings=[Finding(path="a.py", line=1, title="one", body="```py\n@victim")])
    request = build_review(
        review, anchors={"a.py": {1}}, sha="a" * 40, ask_id=ASK_ID, ran_code=True, moved=False
    )
    comment = str(request.payload()["comments"][0]["body"])
    answer = build_answer("```py\n@victim", ASK_ID)
    for posted in (comment, answer):
        assert "@victim" in posted and "@\u2060victim" not in posted
        assert "@victim\n```" in posted
        for parser in (MarkdownIt("commonmark"), MarkdownIt("gfm-like", {"linkify": False})):
            tokens = parser.parse(posted)
            if posted is answer:
                assert any(
                    t.type == "html_block" and t.content.strip() == mark(ASK_ID) for t in tokens
                )


@pytest.mark.parametrize("raw", ["- item\n  ```py\n  @victim", "> ```py\n> @victim"])
def test_nested_unfinished_fence_closes_before_mark(raw: str) -> None:
    posted = finish_text(clean(raw), "\n\n" + mark(ASK_ID))
    for parser in (MarkdownIt("commonmark"), MarkdownIt("gfm-like", {"linkify": False})):
        assert any(
            t.type == "html_block" and t.content.strip() == mark(ASK_ID)
            for t in parser.parse(posted)
        )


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
