"""What a review worker answers, read from its last message. Pure.

The answer is always the model's own message and never a file. When repository files are
checked out, code run in the worker can write files."""

from __future__ import annotations

import json
import re
from typing import Annotated, Literal, cast

from pydantic import BaseModel, BeforeValidator, Field, ValidationError

MAX_FINDINGS = 25
_UNSTORABLE = re.compile("[\\x00\\ud800-\\udfff]")


def storable_text(value: str) -> str:
    """Remove characters PostgreSQL JSON cannot keep unchanged."""
    return _UNSTORABLE.sub("", value)


def _text(value: object) -> str:
    return storable_text(value if isinstance(value, str) else "" if value is None else str(value))


def _texts(value: object) -> list[str]:
    return (
        [_text(item) for item in cast(list[object], value)[:200]] if isinstance(value, list) else []
    )


def _paths(value: object) -> list[str]:
    return [_text(item) for item in cast(list[object], value)] if isinstance(value, list) else []


type Text = Annotated[str, BeforeValidator(_text)]
type Texts = Annotated[list[str], BeforeValidator(_texts)]
type Paths = Annotated[list[str], BeforeValidator(_paths)]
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


def _earlier(value: object) -> list[Earlier]:
    if not isinstance(value, list):
        return []
    items: list[Earlier] = []
    for item in cast(list[object], value):
        try:
            items.append(Earlier.model_validate(item))
        except ValidationError:
            continue
    return items


type EarlierItems = Annotated[list[Earlier], BeforeValidator(_earlier)]


class Review(BaseModel):
    summary: Text = ""
    findings: list[Finding] = Field(default_factory=list[Finding])
    earlier: EarlierItems = Field(default_factory=list[Earlier])
    files_read: Paths = Field(default_factory=list[str])
    ran: Texts = Field(default_factory=list[str])
    not_checked: Texts = Field(default_factory=list[str])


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


def unread(changed: list[str], review: Review) -> list[str]:
    """The changed files the review does not say it read."""
    read = {path.strip().removeprefix("./") for path in review.files_read}
    return [path for path in changed if path not in read]
