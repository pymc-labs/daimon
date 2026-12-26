"""What Daimon posts on GitHub. Pure.

The model's text is data here, never a command: it notifies no one, links only
repository commit hashes, loads nothing, starts no other bot and cannot look like
Daimon's own hidden mark."""

from __future__ import annotations

import re
from collections.abc import Collection, Mapping, Sequence
from dataclasses import dataclass, replace
from typing import Final
from uuid import UUID

from daimon.core.github_reviews.diffs import diff_lines
from daimon.core.github_reviews.findings import Finding, Review
from markdown_it import MarkdownIt

_HIDDEN = re.compile(r"[\u200b-\u200f\u202a-\u202e\u2060-\u2069\ufeff\U000e0000-\U000e007f]")
_BOT_COMMAND = re.compile(
    r"^(\s*(?:[>*-]\s*)*)(/\w[\w-]*|(?:cursor|bugbot|codex|claude|coderabbit\w*|copilot|daimon)\b"
    r"[ :]+(?:review|run|fix|resolve|approve|merge|apply)\b)",
    re.I | re.M,
)
_SEVERITY: Final = {"must_fix": "Must fix", "should_fix": "Should fix", "nit": "Nice to have"}
_STANDING: Final = {"fixed": "Fixed", "open": "Still open", "withdrawn": "Withdrawn"}
_BREAK = "\u2060"
_BLOCK_PARSER = MarkdownIt("gfm-like", {"linkify": False})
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
        text = _close_open_fence(text)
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
        comments: list[dict[str, object]] = []
        for comment in self.comments:
            body = comment["body"]
            if not isinstance(body, str):
                raise ValueError("a line comment needs text")
            comments.append({**comment, "body": finish_text(body)})
        return {
            "commit_id": self.sha,
            "event": "COMMENT",
            "body": finish_text(text, "\n\n" + self.mark),
            "comments": comments,
        }


def clean(text: str, limit: int = 6000) -> str:
    """Break live GitHub syntax in one piece, then cut it. Full repository commit
    hashes stay linkable because they notify nobody."""
    text = _HIDDEN.sub("", text)
    text = re.sub(r"<!--.*?(-->|$)", "", text, flags=re.S)
    # Broken, not cut out: `handlers[name](x)` in code reads as a link too.
    text = text.replace("](", "]" + _BREAK + "(")
    text = text.replace("]:", "]" + _BREAK + ":")
    text = re.sub(
        r"(?<![a-zA-Z0-9])([a-z][a-z0-9+.-]*)(://)",
        lambda m: m[1] + _BREAK + m[2],
        text,
        flags=re.I,
    )
    text = re.sub(r"(?<![a-zA-Z0-9])www\.", "www" + _BREAK + ".", text, flags=re.I)
    # A tag or an entity ends at the break. Escaping would show as text inside code.
    text = re.sub(r"<(?=[a-zA-Z/!?])", "<" + _BREAK, text)
    text = re.sub(r"&(?=[a-zA-Z#])", "&" + _BREAK, text)
    text = re.sub(r"(```+|~~~+)\s*suggestion", r"\1text", text, flags=re.I)
    text = re.sub(r"@(?=\w)", "@" + _BREAK, text)
    text = re.sub(r"#(?=\d)", "#" + _BREAK, text)
    text = re.sub(r"(?<![a-zA-Z0-9])GH-(?=\d)", "GH-" + _BREAK, text, flags=re.I)
    text = _BOT_COMMAND.sub(lambda m: f"{m[1]}`{m[2].strip()}`", text)
    return text if len(text) <= limit else text[:limit] + "\n\n(cut here: too long)"


def finish_text(text: str, trailer: str = "") -> str:
    """Finish one posted text after all joins and cuts. Inline code keeps its breaks."""
    return _unbreak_code(_close_open_fence(text) + trailer)


def _close_open_fence(text: str) -> str:
    """Close a parser-confirmed unfinished fence before a mark or other trailer."""
    try:
        lines = [m[0] for m in re.finditer(r"[^\r\n]*(?:\r\n|\r|\n|$)", text) if m[0]]
        for token in reversed(_BLOCK_PARSER.parse(text)):
            if token.type != "fence" or token.map is None or token.map[1] != len(lines):
                continue
            marker = token.markup
            closer = rf"[ \t]*(?:>[ \t]*)*{re.escape(marker[0])}{{{len(marker)},}}[ \t]*"
            if re.fullmatch(closer, lines[-1].rstrip("\r\n")):
                return text
            opening = lines[token.map[0]].partition(marker)[0]
            prefix = re.sub(r"(?:[-+*]|\d+[.)])(?=[ \t]+$)", lambda m: " " * len(m[0]), opening)
            newline = "" if text.endswith(("\r", "\n")) else "\n"
            return text + newline + prefix + marker
    except Exception:
        return text
    return text


def _unbreak_code(text: str) -> str:
    """Restore only code-block lines whose CommonMark ranges remain stable."""

    def ranges(value: str) -> set[int]:
        return {
            line
            for token in _BLOCK_PARSER.parse(value)
            if token.type in {"fence", "code_block"} and token.map is not None
            for line in range(*token.map)
        }

    try:
        code = ranges(text)
        lines = [m[0] for m in re.finditer(r"[^\r\n]*(?:\r\n|\r|\n|$)", text) if m[0]]
        restored = "".join(
            line.replace(_BREAK, "") if n in code else line for n, line in enumerate(lines)
        )
        return restored if ranges(restored) == code else text
    except Exception:
        return text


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
    return finish_text(clean(text, 20_000), "\n\n" + mark(ask_id))
