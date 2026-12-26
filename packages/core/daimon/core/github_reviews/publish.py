"""What Daimon posts on GitHub. Pure.

The model's text is data here, never a command: it notifies no one, links nowhere, loads
nothing, starts no other bot and cannot look like Daimon's own hidden mark."""

from __future__ import annotations

import re
from collections.abc import Collection, Mapping, Sequence
from dataclasses import dataclass, replace
from typing import Final
from uuid import UUID

from daimon.core.github_reviews.diffs import diff_lines
from daimon.core.github_reviews.findings import Finding, Review

_HIDDEN = re.compile(r"[\u200b-\u200f\u202a-\u202e\u2060-\u2069\ufeff\U000e0000-\U000e007f]")
_BOT_COMMAND = re.compile(
    r"^(\s*(?:[>*-]\s*)*)(/\w[\w-]*|(?:cursor|bugbot|codex|claude|coderabbit\w*|copilot|daimon)\b"
    r"[ :]+(?:review|run|fix|resolve|approve|merge|apply)\b)",
    re.I | re.M,
)
_SEVERITY: Final = {"must_fix": "Must fix", "should_fix": "Should fix", "nit": "Nice to have"}
_STANDING: Final = {"fixed": "Fixed", "open": "Still open", "withdrawn": "Withdrawn"}
_BREAK = "\u2060"
BODY_MAX: Final = 60_000
"""GitHub refuses a body over 65,536 characters."""


@dataclass(frozen=True)
class ReviewRequest:
    sha: str
    text: str
    mark: str
    comments: tuple[Mapping[str, object], ...]
    unread: tuple[str, ...] = ()

    def payload(self) -> dict[str, object]:
        """The body of `POST /pulls/{n}/reviews`: a comment, never an approval."""
        reserve = 80 if self.unread else 0
        budget = BODY_MAX - len(self.mark) - 2 - reserve
        text = self.text
        if len(text) > budget:
            cut = "\n\n(cut here: too long)"
            text = text[: budget - len(cut)] + cut
        if self.unread:
            prefix = "\n\nChanged files I did not read: "
            names = ""
            included = 0
            for path in self.unread:
                name = clean(path, len(path) * 2 + 100)
                candidate = names + (", " if names else "") + name
                left = len(self.unread) - included - 1
                suffix = f" ({left} changed files left out)" if left else ""
                if len(text + prefix + candidate + suffix + "\n\n" + self.mark) > BODY_MAX:
                    break
                names, included = candidate, included + 1
            left = len(self.unread) - included
            if left:
                names += f" ({left} changed files left out)"
            text += prefix + names
        return {
            "commit_id": self.sha,
            "event": "COMMENT",
            "body": f"{text}\n\n{self.mark}",
            "comments": [dict(comment) for comment in self.comments],
        }


def clean(text: str, limit: int = 6000) -> str:
    text = _HIDDEN.sub("", text)
    text = re.sub(r"<!--.*?(-->|$)", "", text, flags=re.S)
    # Broken, not cut out: `handlers[name](x)` in code reads as a link too.
    text = text.replace("](", "]" + _BREAK + "(")
    text = text.replace("]:", "]" + _BREAK + ":")
    # Up to a backtick, so the code span around an address stays closed.
    text = re.sub(r"\b[a-z][a-z0-9+.-]*://[^\s`]+", "[link removed]", text, flags=re.I)
    text = re.sub(r"\bwww\.[^\s`]+", "[link removed]", text, flags=re.I)
    # A tag or an entity ends at the break. Escaping would show as text inside code.
    text = re.sub(r"<(?=[a-zA-Z/!?])", "<" + _BREAK, text)
    text = re.sub(r"&(?=[a-zA-Z#])", "&" + _BREAK, text)
    text = re.sub(r"(```+|~~~+)\s*suggestion", r"\1text", text, flags=re.I)
    text = re.sub(r"@(?=\w)", "@" + _BREAK, text)
    text = re.sub(r"#(?=\d)", "#" + _BREAK, text)
    text = re.sub(r"\bGH-(?=\d)", "GH-" + _BREAK, text, flags=re.I)
    text = _BOT_COMMAND.sub(lambda m: f"{m[1]}`{m[2].strip()}`", text)
    text = _unbreak_code(text)
    return text if len(text) <= limit else text[:limit] + "\n\n(cut here: too long)"


def _unbreak_code(text: str) -> str:
    """Restore breaks only where a top-level fence or complete inline span is certain."""
    lines: list[str] = []
    fence: str | None = None
    for line in text.splitlines(keepends=True):
        body = line.rstrip("\r\n")
        if fence is not None:
            closer = re.fullmatch(r" {0,3}(`{3,}|~{3,})[ \t]*", body)
            if closer and closer[1][0] == fence[0] and len(closer[1]) >= len(fence):
                fence = None
            lines.append(line.replace(_BREAK, ""))
            continue
        opener = re.match(r"^(`{3,}|~{3,})([^\r\n]*)", body)
        if opener and (opener[1][0] == "~" or "`" not in opener[2]):
            fence = opener[1]
            lines.append(line.replace(_BREAK, ""))
            continue
        lines.append(_unbreak_inline(line))
    return "".join(lines)


def _unbreak_inline(line: str) -> str:
    """Match whole, equally long backtick runs. Multiline spans keep their breaks."""
    result: list[str] = []
    i = 0
    while i < len(line):
        if line[i] != "`":
            result.append(line[i])
            i += 1
            continue
        end = i
        while end < len(line) and line[end] == "`":
            end += 1
        slashes = 0
        before = i - 1
        while before >= 0 and line[before] == "\\":
            slashes += 1
            before -= 1
        if slashes % 2:
            result.append(line[i:end])
            i = end
            continue
        close = end
        matched = False
        while close < len(line) and line[close] not in "\r\n":
            if line[close] != "`":
                close += 1
                continue
            after = close
            while after < len(line) and line[after] == "`":
                after += 1
            if after - close == end - i:
                result.append(line[i:after].replace(_BREAK, ""))
                i = after
                matched = True
                break
            close = after
        if not matched:
            result.append(line[i:end])
            i = end
    return "".join(result)


def mark(ask_id: UUID) -> str:
    """Hidden in each post, so a lost reply is found again before anything is sent twice."""
    return f"<!-- daimon-ask:{ask_id} -->"


def _path(path: str) -> str:
    return f"`{clean(path, 300).replace('`', '')}`"


def _finding(finding: Finding) -> str:
    title = clean(finding.title, 200).replace("\n", " ")
    return f"**{_SEVERITY[finding.severity]}: {title}**\n\n{clean(finding.body, 3000)}"


def _loose(finding: Finding) -> str:
    where = _path(finding.path) + (f" line {finding.line}" if finding.line else "")
    return f"{_finding(finding)}\n\n({where})" if finding.path else _finding(finding)


def _bullets(items: Sequence[str]) -> str:
    return "\n".join(f"- {clean(item, 300)}" for item in items[:12]) or "- Nothing"


def _since(review: Review, earlier: Sequence[Finding]) -> str:
    standing = {item.index: item.status for item in review.earlier}
    # One the model does not mention is still open: silence is not a fix.
    rows = [
        f"- {_STANDING[standing.get(index, 'open')]}: {clean(finding.title, 200)}"
        for index, finding in enumerate(earlier)
    ]
    return "### Since the last review\n\n" + "\n".join(rows)


def build_review(
    review: Review,
    *,
    diff: str | None = None,
    anchors: Mapping[str, Collection[int]] | None = None,
    sha: str,
    ask_id: UUID,
    ran_code: bool,
    moved: bool,
    earlier: Sequence[Finding] = (),
    unread: Sequence[str] = (),
) -> ReviewRequest:
    """GitHub's review request. A finding on a changed line is a comment there; the rest
    go in the text. It is always a comment, never an approval or a request for changes."""
    if anchors is None:
        if diff is None:
            raise ValueError("a review needs changed-line anchors")
        anchors = diff_lines(diff)
    lines, comments, loose = anchors, list[dict[str, object]](), list[str]()
    for finding in review.findings:
        if finding.line in lines.get(finding.path, ()):
            comments.append(
                {
                    "path": finding.path,
                    "line": finding.line,
                    "side": "RIGHT",
                    "body": _finding(finding),
                }
            )
        else:
            loose.append(_loose(finding))
    count = len(review.findings)
    how = "" if ran_code else " without checking out its code"
    said = f"{count or 'No'} finding{'' if count == 1 else 's'}."
    parts = [f"I read this pull request at `{sha[:8]}`{how}. {said}", clean(review.summary, 2500)]
    if moved:
        parts.insert(0, f"**New commits landed while I was reading. This is about `{sha[:8]}`.**")
    if earlier:
        parts.append(_since(review, earlier))
    if loose:
        parts.append("### Not tied to a changed line\n\n" + "\n\n".join(loose))
    # Folded: on a phone the findings come first.
    details = f"**What I ran**\n\n{_bullets(review.ran)}"
    if review.not_checked:
        details += f"\n\n**Not checked**\n\n{_bullets(review.not_checked)}"
    parts.append(
        f"<details>\n<summary>What I ran and did not check</summary>\n\n{details}\n\n</details>"
    )
    return ReviewRequest(
        sha=sha,
        text="\n\n".join(part for part in parts if part),
        mark=mark(ask_id),
        comments=tuple(comments),
        unread=tuple(unread),
    )


def without_lines(request: ReviewRequest, review: Review) -> ReviewRequest:
    """The same review with every finding in its text, for when GitHub refuses a line."""
    inline = {(comment["path"], comment["line"]) for comment in request.comments}
    moved = [_loose(f) for f in review.findings if (f.path, f.line) in inline]
    return replace(request, text="\n\n".join([request.text, *moved]), comments=())


def build_answer(text: str, ask_id: UUID) -> str:
    return f"{clean(text, 20_000)}\n\n{mark(ask_id)}"
