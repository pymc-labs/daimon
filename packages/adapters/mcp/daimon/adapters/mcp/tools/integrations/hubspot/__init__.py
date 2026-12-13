"""HubSpot: find contacts, companies, deals and tickets, and change a record's fields.

Fields are shown by their labels, with each one's internal name in `fields`; a choice shows
as its label (several as a list, a deal's or ticket's stage with its pipeline beside it) and
an owner as their email, so a person reads what HubSpot shows them. A change takes the same
words back. A label two of a record type's fields share is shown with the field's group
beside it; a field that still can't be told apart, or whose choices HubSpot keeps elsewhere,
says so in `fields` (`cannot_change`), so the agent tells the person before any card.

A change (`hubspot_change`) waits for a person's press on its card in a conversation; a
routine a person approved with that change in it may run it unattended (`_host.begin`). The
card shows the record by its name, never its id, and under each field's label its value now
and the new one, each whole and in quotes, one choice a line, and the change sends exactly
those. Before anything is sent the tool reads the record and checks the name, each field's
label and each value now against HubSpot's own values, exactly: any difference, or a value
a card can't show exactly as HubSpot has it, changes nothing. A change can start HubSpot's
automations and emails, which changing it back does not undo, so it is marked as one that
can't be undone.

Daimon never sends a change again on its own: after an answer that doesn't say whether it
was saved, the person hears that, and the agent is told to look first (`api.CHECK`).
"""

from __future__ import annotations

import re
from collections.abc import Mapping, Sequence
from typing import Annotated, Final, Literal

from daimon.adapters.mcp.runtime import McpRuntime
from daimon.adapters.mcp.tools.integrations import _host, _vendor
from daimon.adapters.mcp.tools.integrations._host import Table
from daimon.adapters.mcp.tools.integrations.hubspot import api
from daimon.adapters.mcp.tools.integrations.hubspot.api import faithful
from fastmcp import Context, FastMCP
from fastmcp.exceptions import ToolError
from pydantic import BaseModel, ConfigDict, Field, JsonValue

HUBSPOT: Final = _host.Family("hubspot", "HubSpot")
ObjectType = Literal["contacts", "companies", "deals", "tickets"]
ONE: Final[Mapping[str, str]] = {
    "contacts": "a contact", "companies": "a company", "deals": "a deal", "tickets": "a ticket",
}  # fmt: skip
NAMED_BY: Final[Mapping[str, tuple[str, ...]]] = {
    "contacts": ("firstname", "lastname", "email"),
    "companies": ("name",),
    "deals": ("dealname",),
    "tickets": ("subject",),
}
"""The fields a record's name is made of: a contact's first and last name, else its email."""
SHOWN: Final[Mapping[str, tuple[str, ...]]] = {
    "contacts": ("email", "phone", "company", "jobtitle", "lifecyclestage", "hubspot_owner_id",
                 "lastmodifieddate"),
    "companies": ("domain", "industry", "city", "country", "lifecyclestage", "hubspot_owner_id",
                  "hs_lastmodifieddate"),
    "deals": ("amount", "dealstage", "pipeline", "closedate", "hubspot_owner_id",
              "hs_lastmodifieddate"),
    "tickets": ("hs_pipeline", "hs_pipeline_stage", "hs_ticket_priority", "hubspot_owner_id",
                "hs_lastmodifieddate"),
}  # fmt: skip
"""The fields a search shows besides the name, before any the agent asks for."""
PAGE: Final = 100
"""The most records one answer holds: other people's details, so a page stays small."""
REACH: Final = 10_000
"""HubSpot's search pages through at most 10,000 records."""
MAX_FIELDS: Final = 20
MAX_FILTERS: Final = 6
MAX_CHANGES: Final = 10
MAX_CHOICES: Final = 50
QUERY: Final = 3000
NAME_PATTERN: Final = r"^[A-Za-z0-9_]{1,100}$"
EMAIL: Final = re.compile(r"[^@\s]+@[^@\s]+\.[^@\s]+")
UNNAMED_OWNER: Final = "an owner Daimon couldn't look up"
NO_NAME: Final[Mapping[str, str]] = {
    "contacts": "a contact with no name or email", "companies": "a company with no name",
    "deals": "a deal with no name", "tickets": "a ticket with no name",
}  # fmt: skip
INCOMPLETE: Final = "HubSpot has more than this page, so this list is incomplete."
CANNOT_CHANGE_AGENT: Final = "tell the person this, and don't ask for this change again."
BEYOND: Final = (
    "HubSpot's search reaches only the first 10,000 of these; narrow the search for the rest."
)

Operator = Literal[
    "EQ", "NEQ", "LT", "LTE", "GT", "GTE", "BETWEEN", "IN", "NOT_IN", "HAS_PROPERTY",
    "NOT_HAS_PROPERTY", "CONTAINS_TOKEN", "NOT_CONTAINS_TOKEN",
]  # fmt: skip


class Filter(BaseModel):
    """One condition of a search, as HubSpot takes it."""

    model_config = ConfigDict(extra="forbid")

    field: str = Field(pattern=NAME_PATTERN, description="The field's internal name.")
    operator: Operator
    value: str | None = Field(
        default=None,
        max_length=1000,
        description="The value; for BETWEEN the low end. A choice by its label, an owner by "
        "their email.",
    )
    values: list[str] | None = Field(
        default=None, max_length=100, description="For IN and NOT_IN: the values."
    )
    high_value: str | None = Field(
        default=None, max_length=1000, description="For BETWEEN: the high end."
    )


class Change(BaseModel):
    """One field to change: what the card shows and what is sent."""

    model_config = ConfigDict(extra="forbid")

    field: str = Field(description="The field's internal name, from fields in hubspot_find.")
    label: str = Field(
        description="The field's label, exactly as the column in hubspot_find names it."
    )
    now: str | list[str] = Field(
        default="",
        description="The value now, exactly as hubspot_find shows it: for a field that takes "
        "several choices, the list it shows; empty when blank.",
    )
    new: str | list[str] = Field(
        description="The new value, exactly as it should read: a choice by its label, an "
        "owner by their email, and for a field that takes several choices, the list of their "
        "labels. Empty text, or an empty list, clears it."
    )


class FieldInfo(BaseModel):
    """A column's field: its internal name, for filters and changes."""

    column: str
    name: str
    owner: bool = False
    """Shown, filtered and changed as an owner's email."""
    choices: list[str] | None = None
    """The labels it may take, when it is a choice."""
    cannot_change: str | None = None
    """Why it can't be changed here, in the person's words; None when it can."""


class HubSpotRecords(Table):
    """A page of records, one row each, its columns the fields' labels."""

    fields: list[FieldInfo]
    next_after: str | None = None
    """Pass as `after` for the next page; None on the last."""


class HubSpotDone(_host.Answer):
    """What a change did, for the person, and the record it was done to."""

    done: str
    record_id: str


def name_of(object_type: str, found: Mapping[str, str | None]) -> str:
    """A record's name as a person knows it, never its id: exactly as HubSpot has it where a
    card can show that (`exact_name`), else trimmed to read."""
    exact = exact_name(object_type, found)
    if exact is not None:
        return exact
    keys = ("firstname", "lastname") if object_type == "contacts" else NAMED_BY[object_type][:1]
    named = " ".join(" ".join((found.get(k) or "").split()) for k in keys).strip()
    if not named and object_type == "contacts":
        named = " ".join((found.get("email") or "").split())
    return named or NO_NAME[object_type]


def exact_name(object_type: str, found: Mapping[str, str | None]) -> str | None:
    """A record's name from HubSpot's values exactly: a contact's first and last name, else
    its email; a record with none reads as `NO_NAME`. None when a card can't show it exactly
    as HubSpot has it: a space at an end, a run of spaces, a hidden character, or a name that
    reads as no name."""
    keys = ("firstname", "lastname") if object_type == "contacts" else NAMED_BY[object_type][:1]
    parts = [found.get(k) or "" for k in keys]
    if object_type == "contacts" and not any(parts):
        parts = [found.get("email") or ""]
    if any(p and not faithful(p) for p in parts):
        return None
    named = " ".join(p for p in parts if p)
    if named in NO_NAME.values():
        return None
    return named or NO_NAME[object_type]


def _one(field: api.Field, label: str) -> bool:
    """`label` is one choice's, and a card shows it exactly."""
    return faithful(label) and sum(1 for v in field.choices.values() if v == label) == 1


def read_as(
    field: api.Field | None, raw: str | None, owners: Mapping[str, str]
) -> tuple[str | list[str], bool]:
    """A value as a person reads it, and whether that is exactly what HubSpot has: a choice
    by its label (several as a list), an owner by their email, else as stored. Not exact: an
    owner not in `owners`, or whose email another owner there has too (a change passes only
    owners proved theirs alone, `api.owner_shown`); a choice HubSpot
    doesn't list, whose label a card can't show or another choice has too; a choice field
    whose choices HubSpot keeps elsewhere."""
    several = field is not None and field.multiple and bool(field.choices)
    if raw is None or raw == "":
        return ([] if several else ""), True
    if field is None:
        return raw, True
    if field.owner:
        email = owners.get(raw)
        if email is None:
            return UNNAMED_OWNER, False
        alike = sum(1 for e in owners.values() if e.casefold() == email.casefold())
        return email, alike == 1
    if field.choices:
        parts = raw.split(";") if several else [raw]
        labels = [field.choices.get(p) for p in parts]
        exact = all(label is not None and _one(field, label) for label in labels)
        read = [label or p for label, p in zip(labels, parts, strict=True)]
        return (read if several else read[0]), exact
    return raw, field.listed


def _labels(field: api.Field) -> list[str]:
    """The labels a change may give, at most `MAX_CHOICES`."""
    return [
        label for v, label in field.choices.items() if v not in field.retired and _one(field, label)
    ][:MAX_CHOICES]


def _choice(field: api.Field, label: str) -> str:
    """A choice's stored value from its label; refused unless exactly one choice has it,
    a card shows it exactly, and HubSpot still offers it."""
    found = [v for v, shown_as in field.choices.items() if shown_as == label]
    if len(found) == 1 and _one(field, label) and found[0] not in field.retired:
        return found[0]
    if len(found) == 1 and _one(field, label):
        person = f'HubSpot no longer offers "{label}" for {field.shown}, so nothing was done.'
    elif found:
        person = (
            f'HubSpot has more than one choice that reads "{label}" for {field.shown}, so '
            "nothing was done."
        )
    else:
        person = f'"{label}" isn\'t one of the choices for {field.shown}, so nothing was done.'
    some = ", ".join(_labels(field))
    raise ToolError(_host.refusal(person, agent=f"use one of these labels exactly: {some}."))


async def stored(key: api.Key, field: api.Field, value: str | list[str]) -> str:
    """What HubSpot stores for a value given as a person reads it (`read_as`), each part as
    the card shows it: a choice's label, each of several choices, or an owner's email."""
    if isinstance(value, list):
        if not field.multiple or not field.choices:
            raise ToolError(f"{field.label} takes one value, not a list. Nothing was done.")
        return ";".join(_choice(field, label) for label in value)
    if value == "":
        return ""
    if field.owner:
        if not EMAIL.fullmatch(value):
            raise ToolError(f"{field.label} takes an owner's email. Nothing was done.")
        owner = await api.owner_with(key, value)
        if owner is None:
            raise ToolError(
                f"HubSpot has no single active user with the email {value}, so nothing was "
                "done. Check the email."
            )
        return owner
    if field.choices:
        return _choice(field, value)
    return value


def cannot_change(field: api.Field) -> str | None:
    """Why `field` can't be changed here, in the person's words; None when it can."""
    label = _vendor.plain(field.label, (), 200)
    if not field.writable:
        return f"HubSpot doesn't let anyone change {label}."
    if field.shown is None and faithful(field.label):
        return (
            f'HubSpot has more than one field called "{label}", and their groups don\'t tell '
            "them apart, so Daimon can't change it. Renaming one of them in HubSpot fixes this."
        )
    if field.shown is None:
        return (
            f"HubSpot's name for the field \"{label}\" has spacing or characters a card can't "
            "show, so Daimon can't change it. Renaming it in HubSpot fixes this."
        )
    if not field.listed:
        return (
            f"HubSpot keeps the choices for {field.shown} where Daimon can't read them, so "
            "Daimon can't change it."
        )
    return None


def _same_pipeline(
    object_type: str,
    known: Mapping[str, api.Field],
    values: Mapping[str, str | None],
    sent: Mapping[str, str],
) -> None:
    """A deal's or ticket's stage, after the change, is one of its pipeline's after it."""
    pipeline_field, stage_field = api.PIPELINES[object_type]
    pipeline = sent.get(pipeline_field, values.get(pipeline_field) or "")
    stage = sent.get(stage_field, values.get(stage_field) or "")
    stages = known.get(stage_field)
    if stages is None or not pipeline or stages.pipeline_of.get(stage) != pipeline:
        pipelines = known.get(pipeline_field)
        both = f"{pipelines.shown} and {stages.shown}" if pipelines and stages else "both fields"
        raise ToolError(
            _host.refusal(
                "That stage isn't in the pipeline the record would be in, so nothing was done.",
                agent=f"to move it to another pipeline, change {both} together in one "
                "request, each by a label hubspot_find shows.",
            )
        )


def _names(given: Sequence[str]) -> list[str]:
    for name in given:
        if not re.fullmatch(NAME_PATTERN, name):
            raise ToolError(f'"{name}" isn\'t a HubSpot field name. Nothing was looked up.')
    return list(dict.fromkeys(given))


async def _filter(key: api.Key, known: Mapping[str, api.Field], f: Filter) -> dict[str, object]:
    """One filter as HubSpot takes it, a choice's label and an owner's email made stored."""
    field = known.get(f.field)
    if field is None:
        raise ToolError(f"HubSpot has no field named {f.field} here. Nothing was looked up.")
    out: dict[str, object] = {"propertyName": f.field, "operator": f.operator}
    many = f.operator in ("IN", "NOT_IN")
    bare = f.operator in ("HAS_PROPERTY", "NOT_HAS_PROPERTY")
    ranged = f.operator == "BETWEEN"
    if many != (f.values is not None) or (bare or many) != (f.value is None):
        raise ToolError(
            f"The condition on {field.label} needs {_needs(many, bare)}. Nothing was looked up."
        )
    if ranged != (f.high_value is not None):
        raise ToolError("Only a BETWEEN condition takes a high end, and it needs one.")
    if f.value is not None:
        out["value"] = await stored(key, field, f.value) if not ranged else f.value
    if f.values is not None:
        out["values"] = [await stored(key, field, v) for v in f.values]
    if f.high_value is not None:
        out["highValue"] = f.high_value
    return out


def _needs(many: bool, bare: bool) -> str:
    return "values" if many else "no value" if bare else "a value"


def _cell(value: str | list[str]) -> JsonValue:
    return list[JsonValue](value) if isinstance(value, list) else value


def _column(field: api.Field) -> str:
    """A field's column: the label a change takes, else HubSpot's label to read."""
    return field.shown or _vendor.plain(field.label, (), 200)


def _columns(object_type: str, asked: Sequence[str]) -> list[str]:
    return list(dict.fromkeys((*SHOWN[object_type], *asked)))


def register(mcp: FastMCP, runtime: McpRuntime) -> None:
    @mcp.tool(annotations=_host.tool_annotations("hubspot_find"))
    async def hubspot_find(  # pyright: ignore[reportUnusedFunction]
        ctx: Context,
        object_type: Annotated[
            ObjectType, Field(description="contacts, companies, deals or tickets.")
        ],
        query: Annotated[
            str | None,
            Field(max_length=QUERY, description="Words to look for in the records' main fields."),
        ] = None,
        filters: Annotated[
            list[Filter] | None,
            Field(description="Conditions, all of which must hold; at most 6."),
        ] = None,
        fields: Annotated[
            list[str] | None,
            Field(description="More fields to show, by internal name; at most 20."),
        ] = None,
        sort_by: Annotated[
            str | None, Field(pattern=NAME_PATTERN, description="A field's internal name.")
        ] = None,
        descending: Annotated[bool, Field(description="Largest or newest first.")] = True,
        limit: Annotated[int, Field(ge=1, le=PAGE, description="Records to return, 1-100.")] = 20,
        after: Annotated[
            str | None, Field(description="next_after from the page before, for the next one.")
        ] = None,
    ) -> HubSpotRecords:
        """Find HubSpot contacts, companies, deals or tickets by words, by conditions on their
        fields, or both, newest changes first unless sorted. Each row is a record's id, its
        name and the fields shown, the columns named by the fields' labels; a choice shows
        as its label, several as a list, and an owner as their email. At most 100 a page;
        HubSpot's search reaches the first 10,000. For you, not to pass on: `fields` gives
        each column's internal name, which filters, sort_by, fields and hubspot_change take;
        a change takes the id, the name and each label and value exactly as shown here. A
        field with cannot_change can't be changed: tell the person that sentence instead of
        asking for the change. For more, call again with after set to next_after."""
        given = {"object_type": object_type, "query": query, "limit": limit, "after": after,
                 "fields": fields, "sort_by": sort_by, "descending": descending,
                 "filters": [f.model_dump() for f in filters or []]}  # fmt: skip
        use = await _host.begin(runtime, ctx, HUBSPOT, "hubspot_find", given)
        key = api.Key(runtime, use)
        if after is not None and not after.isdigit():
            raise ToolError(
                _host.refusal(
                    "That isn't where a HubSpot page starts. Nothing was looked up.",
                    agent="pass next_after exactly as the page before gave it.",
                )
            )
        if len(filters or []) > MAX_FILTERS or len(fields or []) > MAX_FIELDS:
            raise ToolError(
                f"Give at most {MAX_FILTERS} conditions and {MAX_FIELDS} more fields. Nothing "
                "was looked up."
            )
        if after is not None and int(after) + limit > REACH:
            raise ToolError(BEYOND)
        columns = _columns(object_type, _names(fields or []))
        known = await api.fields(key, object_type)
        request: dict[str, object] = {
            "filterGroups": (
                [{"filters": [await _filter(key, known, f) for f in filters]}]
                if filters else []
            ),
            "properties": list(dict.fromkeys((*NAMED_BY[object_type], *columns))),
            "sorts": [{"propertyName": sort_by or "hs_lastmodifieddate",
                       "direction": "DESCENDING" if descending else "ASCENDING"}],
            "limit": limit,
            **({"query": query} if query else {}),
            **({"after": after} if after else {}),
        }  # fmt: skip
        page = await api.search(key, object_type, request)
        shown_columns = [c for c in columns if c in known]
        owners = (
            await api.owners(key)
            if any(known[c].owner for c in shown_columns) and page.records
            else {}
        )
        rows: list[list[JsonValue]] = []
        for found in page.records:
            values = api.values(found)
            rows.append([
                str(found["id"]), name_of(object_type, values),
                *(_cell(read_as(known[c], values.get(c), owners)[0]) for c in shown_columns),
            ])  # fmt: skip
        info = [
            FieldInfo(
                column=_column(known[c]),
                name=c,
                owner=known[c].owner,
                choices=_labels(known[c]) or None,
                cannot_change=cannot_change(known[c]),
            )
            for c in shown_columns
        ]
        notes = [n for n, why in ((INCOMPLETE, page.after is not None),
                                  (BEYOND, page.total > REACH)) if why]  # fmt: skip
        return HubSpotRecords(
            title=f"HubSpot {object_type}",
            columns=["record_id", "Name", *(_column(known[c]) for c in shown_columns)],
            rows=rows,
            total=page.total,
            fields=info,
            next_after=page.after,
            note=" ".join(notes) or None,
        )

    @mcp.tool(
        annotations=_host.tool_annotations("hubspot_change"),
        description=_host.write_description(
            "Change fields of one HubSpot contact, company, deal or ticket. Each change waits "
            "for a person's approval first, and its card shows the record's name and, under "
            "each field's label, its value now and the new one, exactly as sent. It is "
            "refused if the record's name, a label or a value now isn't exactly what HubSpot "
            "has. A value with a line break can't be shown on the card, so it can't be "
            "changed here. A change can start HubSpot automations or emails, which changing "
            "it back will not undo, and a new owner may get an email from HubSpot.",
            "Take the record's id, its name, and each field's internal name, label and value "
            "now from hubspot_find, exactly as shown there, a value now of several choices as "
            "the list shown. Give a choice by its label, several choices as a list of labels, "
            "and an owner by their email; a stage of another pipeline with that pipeline in "
            "the same request. Never ask for a field whose cannot_change is set: tell the "
            "person that sentence. After an error that says Daimon can't tell whether it was "
            "done, look with hubspot_find before anything else and never send the change "
            "again before you have looked.",
        ),
    )
    async def hubspot_change(  # pyright: ignore[reportUnusedFunction]
        ctx: Context,
        object_type: Annotated[
            ObjectType, Field(description="contacts, companies, deals or tickets.")
        ],
        record_id: Annotated[str, Field(description="The record's id, from hubspot_find.")],
        record_name: Annotated[
            str, Field(description="The record's name, exactly as hubspot_find shows it.")
        ],
        changes: Annotated[list[Change], Field(description="The fields to change, 1-10.")],
    ) -> HubSpotDone:
        given = {"object_type": object_type, "record_id": record_id, "record_name": record_name,
                 "changes": [c.model_dump() for c in changes]}  # fmt: skip
        use = await _host.begin(runtime, ctx, HUBSPOT, "hubspot_change", given)
        key = api.Key(runtime, use)
        path = api.record_path(object_type, record_id)
        if not 1 <= len(changes) <= MAX_CHANGES:
            raise ToolError(f"Change 1 to {MAX_CHANGES} fields at once. Nothing was done.")
        names = _names([c.field for c in changes])
        if len(names) != len(changes):
            raise ToolError("Each field can change only once in one request. Nothing was done.")
        known = await api.fields(key, object_type)
        for c in changes:
            field = known.get(c.field)
            if field is None or not field.writable:
                raise ToolError(
                    f"HubSpot has no field named {c.field} that can be changed here, so nothing "
                    "was done."
                )
            if (why := cannot_change(field)) is not None:
                raise ToolError(
                    _host.refusal(f"{why} Nothing was done.", agent=CANNOT_CHANGE_AGENT)
                )
            if field.shown != c.label:
                raise ToolError(
                    _host.refusal(
                        f'The request named the field "{c.label}", but HubSpot calls it '
                        f'"{field.shown}", so nothing was done.',
                        agent="take each field's label from fields in hubspot_find, and ask again.",
                    )
                )
        pipeline = api.PIPELINES.get(object_type, ())
        moved = any(c.field in pipeline for c in changes)
        read = [*NAMED_BY[object_type], *names, *(pipeline if moved else ())]
        found = api.record(
            await api.call(key, "GET", path, params={"properties": ",".join(dict.fromkeys(read))})
        )
        values = api.values(found)
        exact = exact_name(object_type, values)
        if exact is None:
            raise ToolError(
                _host.refusal(
                    "That record's name in HubSpot has spacing or characters a card can't show "
                    "exactly, so nothing was done. Correcting the name in HubSpot fixes this.",
                    agent=CANNOT_CHANGE_AGENT,
                )
            )
        if exact != record_name:
            raise ToolError(
                _host.refusal(
                    "That record's name in HubSpot isn't the one the request showed, so nothing "
                    "was done.",
                    agent="read the record again with hubspot_find, pass its name as "
                    "record_name, and ask again.",
                )
            )
        owners: dict[str, str] = {}
        for c in changes:
            raw = values.get(c.field)
            if not (known[c.field].owner and raw) or raw in owners:
                continue
            if (email := await api.owner_shown(key, raw)) is not None:
                owners[raw] = email
        for c in changes:
            field = known[c.field]
            now, exactly = read_as(field, values.get(c.field), owners)
            if not exactly:
                raise ToolError(
                    _host.refusal(
                        f"Daimon can't show what {field.shown} is now exactly as HubSpot has "
                        "it, so nothing was done. It can be changed in HubSpot itself.",
                        agent=CANNOT_CHANGE_AGENT,
                    )
                )
            given = [] if isinstance(now, list) and c.now == "" else c.now
            if now != given:
                raise ToolError(
                    _host.refusal(
                        f"{field.shown} isn't what the request showed it is now, so "
                        "nothing was done. It may have changed since.",
                        agent="read the record again with hubspot_find, pass each value now "
                        "exactly as shown, and ask again.",
                    )
                )
        sent = {c.field: await stored(key, known[c.field], c.new) for c in changes}
        if moved:
            _same_pipeline(object_type, known, values, sent)
        done = api.record(
            await api.call(key, "PATCH", path, body={"properties": sent}, write=True),
            write=True,
        )
        if done["id"] != record_id:
            raise ToolError(
                _host.refusal(
                    "HubSpot answered about a different record, so Daimon can't tell whether "
                    "the change was saved.",
                    agent=api.CHECK,
                )
            )
        return HubSpotDone(done="The change was saved in HubSpot.", record_id=record_id)


__all__ = [
    "HUBSPOT",
    "HubSpotDone",
    "HubSpotRecords",
    "cannot_change",
    "exact_name",
    "name_of",
    "read_as",
    "register",
]
