"""What a review worker answers, read from its last message. Pure.

The answer is always the model's own message and never a file: code from the pull request
runs in the worker and can write files."""

from __future__ import annotations

import json
import re
from typing import Annotated, Literal, cast

from pydantic import BaseModel, BeforeValidator, Field, ValidationError

MAX_FINDINGS = 25


def _text(value: object) -> str:
    return value if isinstance(value, str) else "" if value is None else str(value)


def _texts(value: object) -> list[str]:
    return (
        [_text(item) for item in cast(list[object], value)[:200]] if isinstance(value, list) else []
    )


type Text = Annotated[str, BeforeValidator(_text)]
type Texts = Annotated[list[str], BeforeValidator(_texts)]
type Severity = Annotated[
    Literal["must_fix", "should_fix", "nit"],
    BeforeValidator(lambda v: v if v in ("must_fix", "should_fix", "nit") else "should_fix"),
]
type Line = Annotated[
    int | None,
    BeforeValidator(lambda v: v if isinstance(v, int) and not isinstance(v, bool) else None),
]
type Standing = Literal["fixed", "open", "withdrawn"]


class Finding(BaseModel):
    path: Text = ""
    line: Line = None
    severity: Severity = "should_fix"
    title: Text = ""
    body: Text = ""


class Earlier(BaseModel):
    """How a finding of the last review stands now."""

    index: int
    status: Standing


class Review(BaseModel):
    summary: Text = ""
    findings: list[Finding] = Field(default_factory=list[Finding])
    earlier: list[Earlier] = Field(default_factory=list[Earlier])
    files_read: Texts = Field(default_factory=list[str])
    ran: Texts = Field(default_factory=list[str])
    not_checked: Texts = Field(default_factory=list[str])


class Verdict(BaseModel):
    index: int
    refuted: bool
    evidence: Text = ""


class _Verdicts(BaseModel):
    verdicts: list[Verdict]


def _last_object(text: str) -> object:
    blocks = re.findall(r"```json\s*\n(.*?)\n\s*```", text, re.S)
    raw = blocks[-1] if blocks else text[text.find("{") : text.rfind("}") + 1]
    try:
        return json.loads(raw, strict=False)
    except ValueError:
        return None


def read_review(text: str) -> Review | None:
    """The review in the worker's last message, or None when it holds none."""
    found = _last_object(text)
    if not isinstance(found, dict) or not isinstance(found.get("findings"), list):  # pyright: ignore[reportUnknownMemberType]
        return None
    try:
        review = Review.model_validate(found)
    except ValidationError:
        return None
    return review.model_copy(update={"findings": review.findings[:MAX_FINDINGS]})


def read_verdicts(text: str) -> list[Verdict] | None:
    try:
        return _Verdicts.model_validate(_last_object(text)).verdicts
    except ValidationError:
        return None


def drop_refuted(findings: list[Finding], verdicts: list[Verdict]) -> list[Finding]:
    """Drop only what the second check disproved with evidence; a doubt keeps the finding."""
    gone = {v.index for v in verdicts if v.refuted and v.evidence.strip()}
    return [finding for index, finding in enumerate(findings) if index not in gone]


def unread(changed: list[str], review: Review) -> list[str]:
    """The changed files the review does not say it read."""
    read = {path.strip().removeprefix("./") for path in review.files_read}
    return [path for path in changed if path not in read]
