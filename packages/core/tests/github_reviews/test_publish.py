"""What Daimon reads from GitHub and what it lets a model's text do there. Pure."""

from __future__ import annotations

import json
import uuid

import pytest
from daimon.core.github_reviews.asks import read_ask
from daimon.core.github_reviews.client import RepoFile, pack, unpack
from daimon.core.github_reviews.diffs import diff_lines
from daimon.core.github_reviews.findings import (
    Earlier,
    Finding,
    Review,
    Verdict,
    drop_refuted,
    read_review,
    read_verdicts,
    unread,
)
from daimon.core.github_reviews.publish import build_review, clean, mark, without_lines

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


def event(body: str = "@pymc-daimon review", **changes: object) -> dict[str, object]:
    user = {"id": 5, "login": "ana", "type": "User"}
    payload: dict[str, object] = {
        "action": "created",
        "installation": {"id": 9},
        "repository": {"id": 3, "full_name": "acme/model"},
        "sender": user,
        "issue": {"number": 12, "pull_request": {}},
        "comment": {"id": 77, "body": body, "user": user},
    }
    return payload | changes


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
    ask = read_ask("issue_comment", event(body), slug="pymc-daimon")
    assert ask is not None and ask.kind == kind, f"{body!r} should be a {kind}"


@pytest.mark.parametrize(
    "payload",
    [
        event("thanks @pymc-daimon review"),
        event("> @pymc-daimon review"),
        event("@pymc-daimon-staging review"),
        event("@pymc-daimonic review"),
        event(action="edited"),
        event(issue={"number": 12}),
        event(sender={"id": 5, "login": "x[bot]", "type": "Bot"}),
        event(sender={"id": 6, "login": "eve", "type": "User"}),
        event(comment={"id": 77, "body": "@pymc-daimon", "user": None}),
        event(
            comment={
                "id": 77,
                "body": "@pymc-daimon review",
                "user": {"id": 5, "login": "ana"},
                "performed_via_github_app": {"id": 1},
            }
        ),
        event(installation=None),
        event(repository=None),
    ],
)
def test_anything_else_is_no_ask(payload: dict[str, object]) -> None:
    assert read_ask("issue_comment", payload, slug="pymc-daimon") is None, "no ask here"


def test_a_line_comment_answers_in_its_thread() -> None:
    payload = event("@pymc-daimon why?", pull_request={"number": 12})
    payload["comment"] = {**payload["comment"], "in_reply_to_id": 70}  # type: ignore[dict-item]
    ask = read_ask("pull_request_review_comment", payload, slug="pymc-daimon")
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
        ("[click](https://evil.example/x)", "evil.example"),
        ("![x](https://evil.example/x.png)", "evil.example"),
        ("go to https://evil.example", "evil.example"),
        ("[a]: https://evil.example", "evil.example"),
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
        checked=False,
        earlier=[Finding(title="Old one"), Finding(title="Old two")],
        unread=["b.py"],
    )
    payload = request.payload()
    body = str(payload["body"])
    assert payload["event"] == "COMMENT", "Daimon never approves or blocks"
    assert [c["line"] for c in request.comments] == [3], "only the changed line takes a comment"
    for words in (
        "New commits landed",
        "without running its code",
        "`other.py` line 9",
        "Fixed: Old one",
        "Still open: Old two",
        "did not read: b.py",
        "second check of these findings did not finish",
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
            long, diff="", sha="a" * 40, ask_id=ASK_ID, ran_code=True, moved=False, checked=True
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


def test_only_a_disproof_with_evidence_drops_a_finding() -> None:
    findings = [Finding(title=name) for name in "abc"]
    verdicts = [
        Verdict(index=0, refuted=True, evidence="a.py:3 guards it"),
        Verdict(index=1, refuted=True, evidence=" "),
        Verdict(index=2, refuted=False, evidence="holds"),
    ]
    assert [f.title for f in drop_refuted(findings, verdicts)] == ["b", "c"], "a doubt keeps it"
    assert read_verdicts('{"verdicts": [{"index": 0}]}') is None, "a broken answer drops nothing"


def test_unread_names_the_files_the_review_left_out() -> None:
    assert unread(["a.py", "b.py"], Review(files_read=["./a.py"])) == ["b.py"], "b.py was missed"


def test_an_archive_round_trip_drops_the_top_folder() -> None:
    packed = pack([RepoFile("top/a.py", b"1", True), RepoFile("top/../../x", b"2")])
    assert unpack(packed) == [RepoFile("a.py", b"1", True)], "a path out of the folder is left out"
