"""What Daimon posts on GitHub. Pure.

The model's text is data here, never a command: it notifies no one, links only
repository commit hashes, loads nothing, does not call the named bots below and
cannot look like Daimon's own hidden mark."""

from __future__ import annotations

import re
import string
from collections.abc import Collection, Mapping, MutableMapping, Sequence
from dataclasses import dataclass, replace
from html.parser import HTMLParser
from typing import Final
from uuid import UUID

import cmarkgfm
from daimon.core.github_reviews.diffs import diff_lines
from daimon.core.github_reviews.findings import Finding, Review, storable_text

_HIDDEN = re.compile(r"[\u200b-\u200f\u202a-\u202e\u2060-\u2069\ufeff\U000e0000-\U000e007f]")
_LINE_SEPARATORS = str.maketrans({ord(char): "\n" for char in "\u2028\u2029\u000b\u000c\u0085"})
_BOT_NAMES: Final = (
    "cursor",
    "bugbot",
    "codex",
    "claude",
    r"coderabbit\w*",
    "copilot",
    "daimon",
    "dependabot",
)
_BOT_PATTERN = "(?:" + "|".join(_BOT_NAMES) + ")"
_BOT_MENTION = re.compile(rf"@(?={_BOT_PATTERN}\b)", re.I)
_BOT_COMMAND = re.compile(
    rf"^([ \t]*(?:[>*-][ \t]*)*)(/\w[\w-]*|@{_BOT_PATTERN}\b|{_BOT_PATTERN}\b"
    r"[ :]+(?:review|run|fix|resolve|approve|merge|apply)\b)",
    re.I | re.M,
)
_SEVERITY: Final = {"must_fix": "Must fix", "should_fix": "Should fix", "nit": "Nice to have"}
_STANDING: Final = {"fixed": "Fixed", "open": "Still open", "withdrawn": "Withdrawn"}
_BREAK = "\u2060"
_SOURCEPOS = cmarkgfm.Options.CMARK_OPT_SOURCEPOS
_SENTINEL = "DAIMON_END_OF_POST_9f4b1d6e"
LIVE_FORMS: Final = (
    (r"@", r"@\w", "@name", r"@\_name"),
    (r"#", r"#\d", "#123", r"\#123"),
    (r"GH(?=\\*-)", r"GH-\d", "GH-123", r"GH\-123"),
    (r":", r"://", "https://x.example", r"https\://x.example"),
    (r"www(?=\\*\.)", r"www\.", "www.x.example", r"www\.x.example"),
)
"""Break triggers and their rendered form, with plain and escaped test examples."""
_ACTIVE = re.compile("|".join(f"(?:{form[1]})" for form in LIVE_FORMS), re.I)
_SOURCE = re.compile(r"(\d+):\d+-(\d+):(\d+)")
_ESCAPED_PUNCTUATION = re.compile(r"\\(?=[" + re.escape(string.punctuation) + r"])")
_FIXED_SAFE = "I could not show this text safely on GitHub. Ask me again."
BODY_MAX: Final = 60_000
"""Leave room for fence closure and final safety breaks below GitHub's 65,536 limit."""
GITHUB_BODY_LIMIT: Final = 65_536


@dataclass(frozen=True)
class ReviewRequest:
    sha: str
    text: str
    mark: str
    comments: tuple[Mapping[str, object], ...]
    unread: tuple[str, ...] = ()
    fold: str = ""
    expected_raw: int = 1

    def payload(self, *, counts: MutableMapping[str, int] | None = None) -> dict[str, object]:
        """The body of `POST /pulls/{n}/reviews`: a comment, never an approval."""
        reserve = 80 if self.unread else 0
        folded = ""
        if self.fold:
            contents = _close_open_fence(self.fold)
            folded = (
                "\n\n<details>\n<summary>What I ran and did not check</summary>\n\n"
                + contents
                + "\n\n</details>"
            )

        def body_at(target: int) -> str:
            budget = max(0, target - len(self.mark) - 2 - reserve - len(folded))
            text = self.text
            if len(text) > budget:
                cut = "\n\n(cut here: too long)"
                text = text[: max(0, budget - len(cut))] + cut
            if self.unread or folded:
                text = _close_open_fence(text)
            text += folded
            if self.unread:
                prefix = "\n\nChanged files I did not read: "
                names = ""
                included = 0
                for path in self.unread:
                    name = clean(path, len(path) * 2 + 100)
                    candidate = names + (", " if names else "") + name
                    left = len(self.unread) - included - 1
                    suffix = f" ({left} changed files left out)" if left else ""
                    if len(text + prefix + candidate + suffix + "\n\n" + self.mark) > target:
                        break
                    names, included = candidate, included + 1
                left = len(self.unread) - included
                if left:
                    names += f" ({left} changed files left out)"
                text += prefix + names
            return finish_text(
                text, "\n\n" + self.mark, expected_raw=self.expected_raw, counts=counts
            )

        target = BODY_MAX
        for _ in range(3):
            body = body_at(target)
            if len(body) <= GITHUB_BODY_LIMIT:
                break
            target = max(0, target - (len(body) - GITHUB_BODY_LIMIT) - 128)
        else:
            body = finish_text("", "\n\n" + self.mark, fixed_only=True, counts=counts)
        comments: list[dict[str, object]] = []
        for comment in self.comments:
            comment_body = comment["body"]
            if not isinstance(comment_body, str):
                raise ValueError("a line comment needs text")
            comments.append(
                {**comment, "body": finish_text(comment_body, close_fence=True, counts=counts)}
            )
        return {
            "commit_id": self.sha,
            "event": "COMMENT",
            "body": body,
            "comments": comments,
        }


def clean(text: str, limit: int = 6000) -> str:
    """Break live GitHub syntax in one piece, then cut it.

    The command rule catches a line-start slash command, an @-mention of a bot
    in _BOT_NAMES, or one of those names followed by review, run, fix, resolve,
    approve, merge, or apply. It acts inside code because bots read raw comments.
    Hidden controls and HTML comments are also removed inside code. Inline code
    may retain a break after @, #, or :, after GH or www only before linked forms,
    and after <, &, or ] before a tag, entity, or link. Full repository commit
    hashes stay linkable because they notify nobody.
    """
    text = storable_text(text).translate(_LINE_SEPARATORS)
    raw_cut = len(text) > limit
    text = text[:limit]
    text = _HIDDEN.sub("", text.replace("\r\n", "\n").replace("\r", "\n"))
    while True:
        stripped = re.sub(r"<!--.*?(-->|$)", "", text, flags=re.S)
        if stripped == text:
            break
        text = stripped
    # Broken, not cut out: `handlers[name](x)` in code reads as a link too.
    text = text.replace("](", "]" + _BREAK + "(")
    text = text.replace("]:", "]" + _BREAK + ":")
    # A tag or an entity ends at the break. Escaping would show as text inside code.
    text = re.sub(r"<(?=[a-zA-Z/!?])", "<" + _BREAK, text)
    text = re.sub(r"&(?=[a-zA-Z#])", "&" + _BREAK, text)
    text = re.sub(r"((?<!`)`{3,}|(?<!~)~{3,})[ \t]*suggestion", r"\1text", text, flags=re.I)
    text = _BOT_COMMAND.sub(lambda m: f"{m[1]}`{m[2].strip()}`", text)
    text = _break_live_forms(text)
    return text if len(text) <= limit and not raw_cut else text[:limit] + "\n\n(cut here: too long)"


def _break_live_forms(text: str) -> str:
    for trigger, _, _, _ in LIVE_FORMS:
        text = re.sub(trigger, lambda match: match[0] + _BREAK, text, flags=re.I)
    return text


def _fixed_post(mark: str | None) -> str:
    return _FIXED_SAFE + ("\n\n" + mark if mark else "")


def finish_text(
    text: str,
    trailer: str = "",
    *,
    close_fence: bool = False,
    expected_raw: int | None = None,
    fixed_only: bool = False,
    counts: MutableMapping[str, int] | None = None,
) -> str:
    """Return only text checked against GitHub's render, or our fixed safe sentence.

    Inline code keeps its invisible breaks. A caller may count the accepted form.
    """

    def accepted(step: str, result: str) -> str:
        if counts is not None:
            counts[step] = counts.get(step, 0) + 1
        return result

    trusted = trailer.strip()
    mark = trusted if re.fullmatch(r"<!-- daimon-ask:[0-9a-f-]{36} -->", trusted) else None
    if fixed_only:
        return accepted("d", _fixed_post(mark))
    allowed = expected_raw if expected_raw is not None else int(mark is not None)
    ready = _close_open_fence(text) if trailer or close_fence else text
    broken = ready + trailer
    restored = _unbreak_code(broken)
    if restored is not None and safe_rendered(restored, expected_raw=allowed):
        return accepted("a", restored)
    if safe_rendered(broken, expected_raw=allowed):
        return accepted("b", broken)
    hard = _hard_form(ready) + trailer
    if safe_rendered(hard, expected_raw=allowed):
        return accepted("c", hard)
    return accepted("d", _fixed_post(mark))


def _render(text: str) -> str:
    return cmarkgfm.github_flavored_markdown_to_html(text, options=_SOURCEPOS)


class _Rendered(HTMLParser):
    def __init__(self, sentinel: str = _SENTINEL) -> None:
        super().__init__(convert_charrefs=True)
        self.sentinel = sentinel
        self.code = 0
        self.ranges: set[int] = set()
        self.bad = False
        self.raw = 0
        self.sentinel_in_code = False
        self.pre_start: int | None = None
        self.sentinel_start: int | None = None

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        if tag in {"a", "img"}:
            self.bad = True
        if tag == "pre":
            properties = dict(attrs)
            if (properties.get("lang") or "").lower().startswith("suggestion"):
                self.bad = True
            pos = properties.get("data-sourcepos") or ""
            found = _SOURCE.fullmatch(pos)
            if found is None:
                self.bad = True
            else:
                start, end, column = (int(value) for value in found.groups())
                self.pre_start = start - 1
                self.ranges.update(range(start - 1, end - (column == 0)))
        if tag in {"pre", "code"}:
            self.code += 1

    def handle_endtag(self, tag: str) -> None:
        if tag == "pre":
            self.pre_start = None
        if tag in {"pre", "code"}:
            self.code -= 1

    def handle_data(self, data: str) -> None:
        if self.code:
            if self.sentinel in data:
                self.sentinel_in_code = True
                self.sentinel_start = self.pre_start
        elif _ACTIVE.search(data):
            self.bad = True

    def handle_comment(self, data: str) -> None:
        if data.strip() == "raw HTML omitted":
            self.raw += 1


def _parsed(text: str, *, sentinel: str = _SENTINEL) -> tuple[str, _Rendered]:
    html = _render(text)
    parsed = _Rendered(sentinel)
    parsed.feed(html)
    return html, parsed


def safe_rendered(text: str, *, expected_raw: int = 0) -> bool:
    """The one oracle for what GitHub's parser shows outside code."""
    try:
        if storable_text(text) != text:
            return False
        html, parsed = _parsed(text)
        if expected_raw and (
            re.search(r"<!-- daimon-ask:[0-9a-f-]{36} -->$", text) is None
            or not html.rstrip().endswith("<!-- raw HTML omitted -->")
        ):
            return False
        return not parsed.bad and parsed.raw == expected_raw
    except Exception:
        return False


def code_block_lines(text: str) -> set[int]:
    """Zero-based lines GitHub's parser puts in code blocks."""
    return _parsed(text)[1].ranges


def _broken_fences(text: str) -> str:
    return re.sub(r"(`{3,}|~{3,})", lambda m: m[0][0] + _BREAK + m[0][1:], text)


def _probe_sentinel(text: str) -> str:
    sentinel = _SENTINEL
    suffix = 0
    while sentinel in text:
        suffix += 1
        sentinel = f"{_SENTINEL}_{suffix}"
    return sentinel


def _close_open_fence(text: str) -> str:
    """Ask GitHub's parser whether an appended paragraph stays inside code."""
    try:
        sentinel = _probe_sentinel(text)
        _, probe = _parsed(text + "\n\n" + sentinel, sentinel=sentinel)
        if not probe.sentinel_in_code:
            return text
        lines = [m[0] for m in re.finditer(r"[^\r\n]*(?:\r\n|\r|\n|$)", text) if m[0]]
        opening = lines[probe.sentinel_start] if probe.sentinel_start is not None else ""
        marker = re.search(r"`{3,}|~{3,}", opening)
        if marker is not None:
            prefix = re.sub(
                r"(?<!\S)(?:[-+*]|\d+[.)])(?=[ \t])",
                lambda m: " " * len(m[0]),
                opening[: marker.start()],
            )
            candidate = text + ("" if text.endswith("\n") else "\n") + prefix + marker[0]
            _, checked = _parsed(candidate + "\n\n" + sentinel, sentinel=sentinel)
            if not checked.sentinel_in_code:
                return candidate
    except Exception:
        pass
    return _broken_fences(text)


def _hard_form(text: str) -> str:
    """Break every possible action after removing prose escapes and fence markers."""
    code: set[int]
    try:
        code = code_block_lines(text)
    except Exception:
        code = set()
    lines = [m[0] for m in re.finditer(r"[^\r\n]*(?:\r\n|\r|\n|$)", text) if m[0]]
    stripped = "".join(
        line if index in code else _ESCAPED_PUNCTUATION.sub("", line)
        for index, line in enumerate(lines)
    )
    stripped = _broken_fences(stripped)
    return _break_live_forms(stripped)


def _unbreak_code(text: str) -> str | None:
    """Propose restoring GitHub-rendered code blocks; caller checks the proposal."""

    try:
        _, before = _parsed(text)
        lines = [m[0] for m in re.finditer(r"[^\r\n]*(?:\r\n|\r|\n|$)", text) if m[0]]
        restored = "".join(
            _BOT_MENTION.sub("@" + _BREAK, line.replace(_BREAK, "")) if n in before.ranges else line
            for n, line in enumerate(lines)
        )
        _, after = _parsed(restored)
        return restored if before.ranges == after.ranges else None
    except Exception:
        return None


def mark(ask_id: UUID) -> str:
    """Hidden in each post, so a lost reply is found again before anything is sent twice."""
    return f"<!-- daimon-ask:{ask_id} -->"


def _path(path: str) -> str:
    safe = clean(path, 300).replace("`", "").replace("\n", " ")
    return f"`{safe}`"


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
    _empty_model: bool = False,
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
    details = f"**What I ran**\n\n{_bullets(review.ran)}"
    if review.not_checked:
        details += f"\n\n**Not checked**\n\n{_bullets(review.not_checked)}"
    request = ReviewRequest(
        sha=sha,
        text="\n\n".join(part for part in parts if part),
        mark=mark(ask_id),
        comments=tuple(comments),
        unread=tuple(unread),
        fold=details,
    )
    if _empty_model:
        return request
    empty = review.model_copy(
        update={
            "summary": "",
            "findings": [
                finding.model_copy(update={"path": "", "title": "", "body": ""})
                for finding in review.findings
            ],
            "ran": ["" for _ in review.ran],
            "not_checked": ["" for _ in review.not_checked],
        }
    )
    baseline = build_review(
        empty,
        anchors=anchors,
        sha=sha,
        ask_id=ask_id,
        ran_code=ran_code,
        moved=moved,
        earlier=[item.model_copy(update={"title": "", "body": "", "path": ""}) for item in earlier],
        unread=["" for _ in unread],
        _empty_model=True,
    )
    expected_raw = _parsed(str(replace(baseline, expected_raw=3).payload()["body"]))[1].raw
    return replace(request, expected_raw=expected_raw)


def without_lines(request: ReviewRequest, review: Review) -> ReviewRequest:
    """The same review with every finding in its text, for when GitHub refuses a line."""
    inline = {(comment["path"], comment["line"]) for comment in request.comments}
    moved = [_loose(f) for f in review.findings if (f.path, f.line) in inline]
    return replace(request, text="\n\n".join([request.text, *moved]), comments=())


def build_answer(text: str, ask_id: UUID, *, counts: MutableMapping[str, int] | None = None) -> str:
    return finish_text(clean(text.lstrip(), 20_000).lstrip(), "\n\n" + mark(ask_id), counts=counts)
