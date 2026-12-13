"""HubSpot's CRM API with the key saved for the call's place, through the shared boundary
(`_vendor.send`): one call, sent again only after HubSpot refused a sign-in's token and
Daimon renewed it (a 401 changes nothing).

The saved key is checked whole before anything is sent (`auth.settings`). Every call goes
to one fixed host, each record id is one path segment, and an answer counts only with the
status HubSpot documents for it and the containers its answer documents; anything else is
refused as an answer Daimon couldn't read.

Endpoints are HubSpot's, API version 2026-09, read 2026-12-13
(https://developers.hubspot.com/docs/api-reference/latest/):

- search: `POST /crm/objects/2026-09/{objectType}/search` (crm/objects/objects/search),
  200 with `total`, `results` and `paging.next.after`; at most 200 a page and 10,000 in all;
  at most 5 filter groups of 6 filters; a query of at most 3,000 characters;
- one record: `GET /crm/objects/2026-09/{objectType}/{objectId}` (get-object), 200;
- a change: `PATCH /crm/objects/2026-09/{objectType}/{objectId}` (update-object), 200 with
  the record; a read-only or unknown property is refused;
- fields: `GET /crm/properties/2026-09/{objectType}` (crm/properties/get-properties), 200
  with `results`, each with `name`, `label`, `type`, `fieldType`, `groupName` and `options`
  (each with `value`, `label` and `hidden`), and `externalOptions` when its choices are kept
  elsewhere; all of a type's fields, so a label can be checked for being one field's;
- field groups: `GET /crm/properties/2026-09/{objectType}/groups`
  (crm/properties/property-groups/get-properties), 200 with `results`, each with `name` and
  `label`;
- pipelines: `GET /crm/pipelines/2026-09/{objectType}` (crm/pipelines/get-pipelines), 200
  with `results`, each with `id`, `label`, `archived` and `stages` (each with `id`, `label`
  and `archived`): the choices of a deal's or ticket's pipeline and stage;
- owners: `GET /crm/owners/2026-09` (crm/owners/get-owners), 200 with `results` and
  `paging.next.after`, filtered by `email`; one owner: `GET /crm/owners/2026-09/{ownerId}`
  (crm/owners/get-owner), 200 with `id` and `email`;
- limits: a 429 says in `policyName` which limit it hit, `DAILY` or a per-second one
  (developer-tooling/platform/usage-guidelines).
"""

from __future__ import annotations

import re
from collections import Counter
from collections.abc import Mapping
from dataclasses import dataclass, field, replace
from typing import Any, Final, cast
from urllib.parse import quote

from daimon.adapters.mcp.runtime import McpRuntime
from daimon.adapters.mcp.tools.integrations import _grant, _host, _vendor
from daimon.adapters.mcp.tools.integrations.hubspot import auth
from daimon.adapters.mcp.tools.integrations.hubspot.auth import NAME
from daimon.core.card_text import hidden_characters
from fastmcp.exceptions import ToolError

BASE: Final = "https://api.hubapi.com"
VERSION: Final = "2026-09"
CHECK: Final = (
    "look at the record with hubspot_find before anything else, and never send the change "
    "again before you have looked."
)
FIND: Final = "get the record's id from hubspot_find first."
NOT_AN_ID: Final = _host.refusal(
    "That isn't a HubSpot record's id, so nothing was done.",
    agent="pass the id exactly as hubspot_find gave it.",
)
RECORD_ID: Final = re.compile(r"[0-9]{1,20}")
OWNER_PAGES: Final = 5
"""Pages of owners read to name the owners on one page of records, for reading only: a
change looks each owner up by id and email instead (`owner`, `owners_with`)."""
EMAIL_PAGES: Final = 10
"""Pages of owners with one email read to prove there is one; more and it isn't proved."""
OWNERS_PAGE: Final = 100
_REASON_MAX: Final = 300
PIPELINES: Final[Mapping[str, tuple[str, str]]] = {
    "deals": ("pipeline", "dealstage"),
    "tickets": ("hs_pipeline", "hs_pipeline_stage"),
}
"""A record type's pipeline field and stage field, whose choices are its pipelines'."""


def faithful(text: str) -> bool:
    """`text` reads on a card exactly as HubSpot has it: not empty, no space at either end,
    no run of spaces, tab or line break, and no character a card can't show."""
    return bool(text) and " ".join(text.split()) == text and not hidden_characters(text)


@dataclass(frozen=True)
class Field:
    """One HubSpot field (a property) as Daimon shows and sets it. Labels are HubSpot's,
    exactly."""

    name: str
    label: str
    shown: str | None
    """The label a person reads: HubSpot's, or where another of the type's fields has the
    same label, it with its group's beside it ("Phone number (Billing)"); None when no
    faithful text tells this field from another."""
    type: str
    multiple: bool
    """Several choices at once, sent joined by `;`."""
    choices: Mapping[str, str]
    """Each choice's stored value and its label, exactly; a stage's label with its
    pipeline's beside it ("Closed won (Sales)")."""
    owner: bool
    """The value is an owner's id, which a person reads as the owner's email."""
    writable: bool
    listed: bool = True
    """Its choices are known: listed with it, or its type's pipelines. False for a choice
    field whose choices HubSpot keeps elsewhere."""
    retired: frozenset[str] = frozenset()
    """Choices HubSpot hides or archived: shown, never set."""
    pipeline_of: Mapping[str, str] = field(default_factory=dict[str, str])
    """A stage's pipeline (stored values both)."""


@dataclass(frozen=True)
class Page:
    """One page of records, and the cursor of the next (None on the last)."""

    total: int
    records: list[dict[str, object]]
    after: str | None


def record_path(object_type: str, record_id: str) -> str:
    """One record's address: its id as one path segment, and only an id HubSpot makes."""
    if not RECORD_ID.fullmatch(record_id):
        raise ToolError(NOT_AN_ID)
    return f"/crm/objects/{VERSION}/{object_type}/{quote(record_id, safe='')}"


@dataclass(frozen=True)
class Key:
    """What every HubSpot call of one tool call uses: where it is, and the key saved there."""

    runtime: McpRuntime
    use: _host.Use


async def call(
    key: Key,
    method: str,
    path: str,
    *,
    params: Mapping[str, str | int] | None = None,
    body: Mapping[str, object] | None = None,
    write: bool = False,
    missing: bool = False,
) -> dict[str, object]:
    """One HubSpot call: its answer as one object when HubSpot says 200, the status it
    documents for each call here, or a `ToolError` in plain words. `write` says the call
    changes something (a search is a POST that changes nothing); `missing`, that a 404 is
    an answer (an empty object), not a refusal."""
    saved, values = await auth.current(key.runtime, key.use)
    reply = await _send(values, method, path, params, body, write)
    if reply.status == 401 and _grant.renewable(values):
        _, values = await auth.renew(key.runtime, key.use, saved)
        reply = await _send(values, method, path, params, body, write)
    if reply.status == 200:
        found = _object(reply)
        if found is None:
            raise ToolError(_vendor.unreadable(NAME, write, CHECK))
        return found
    if reply.status < 400:
        raise ToolError(_vendor.unreadable(NAME, write, CHECK))
    if reply.status == 404 and missing:
        return {}
    said = _object(reply) or {}
    raise ToolError(
        _vendor.refused(
            NAME, reply.status, _reason(said, reply.secret), write=write, check=CHECK,
            signed_in=auth.signed_in(values), find=FIND,
            wait=_wait(said) if reply.status == 429 else None,
        )
    )  # fmt: skip


async def _send(
    values: Mapping[str, Any],
    method: str,
    path: str,
    params: Mapping[str, str | int] | None,
    body: Mapping[str, object] | None,
    write: bool,
) -> _vendor.Reply:
    return await _vendor.send(
        NAME, BASE, method, path,
        secret=auth.secrets(values), check=CHECK,
        headers={"Authorization": f"Bearer {auth.bearer(values)}"},
        params=params, body=body, write=write,
    )  # fmt: skip


def _object(reply: _vendor.Reply) -> dict[str, object] | None:
    try:
        data = reply.data()
    except _vendor.Unreadable:
        return None
    return cast(dict[str, object], data) if isinstance(data, dict) else None


def _reason(said: Mapping[str, object], secret: _vendor.Secret) -> str | None:
    """HubSpot's own `message`, the key hidden before it is clipped."""
    message = said.get("message")
    return _vendor.plain(message, secret, _REASON_MAX) if isinstance(message, str) else None


def _wait(said: Mapping[str, object]) -> str:
    """When to try again after a 429, from the limit HubSpot names."""
    if said.get("policyName") == "DAILY":
        return "Try again tomorrow."
    return "Try again in a few seconds."


def unreadable() -> ToolError:
    return ToolError(_vendor.unreadable(NAME, False, ""))


def _list(found: object) -> list[object]:
    if not isinstance(found, list):
        raise unreadable()
    return cast(list[object], found)


def _dict(found: object) -> dict[str, object]:
    if not isinstance(found, dict):
        raise unreadable()
    return cast(dict[str, object], found)


def _after(body: Mapping[str, object]) -> str | None:
    """`paging.next.after`, or None when HubSpot sent no next page."""
    paging = body.get("paging")
    if paging is None:
        return None
    following = _dict(paging).get("next")
    if following is None:
        return None
    after = _dict(following).get("after")
    if not isinstance(after, str) or not after:
        raise unreadable()
    return after


def record(found: object, *, write: bool = False) -> dict[str, object]:
    """One record: an `id` and its `properties`, as HubSpot documents every record. Missing
    from a change's answer, Daimon can't tell whether the change was saved."""
    body = cast(dict[str, object], found) if isinstance(found, dict) else None
    ok = (
        body is not None
        and isinstance(body.get("id"), str)
        and isinstance(body.get("properties"), dict)
    )
    if not ok:
        raise ToolError(_vendor.unreadable(NAME, write, CHECK))
    return cast(dict[str, object], body)


def values(found: Mapping[str, object]) -> dict[str, str | None]:
    """A record's properties: HubSpot sends each as text, or null when empty."""
    out: dict[str, str | None] = {}
    for name, value in _dict(found["properties"]).items():
        if value is not None and not isinstance(value, str):
            raise unreadable()
        out[name] = value
    return out


async def search(key: Key, object_type: str, request: Mapping[str, object]) -> Page:
    """One page of a search."""
    path = f"/crm/objects/{VERSION}/{object_type}/search"
    body = await call(key, "POST", path, body=request)
    total = body.get("total")
    if isinstance(total, bool) or not isinstance(total, int):
        raise unreadable()
    found = [record(r) for r in _list(body.get("results"))]
    return Page(total, found, _after(body))


async def fields(key: Key, object_type: str) -> dict[str, Field]:
    """Every field HubSpot has for the record type, by name, each label checked for being
    one field's (`Field.shown`), a pipeline's and a stage's choices read from the type's
    pipelines."""
    body = await call(key, "GET", f"/crm/properties/{VERSION}/{object_type}")
    read = [_property(_dict(item)) for item in _list(body.get("results"))]
    count = Counter(f.label for f, _ in read)
    groups = await _groups(key, object_type) if any(n > 1 for n in count.values()) else {}
    beside = {
        f.name: f"{f.label} ({group})"
        for f, name in read
        if count[f.label] > 1 and (group := groups.get(name)) is not None and faithful(group)
    }
    told = Counter([*(f.label for f, _ in read if count[f.label] == 1), *beside.values()])
    pipelines = (
        await _pipelines(key, object_type)
        if any(f.name in PIPELINES.get(object_type, ()) for f, _ in read)
        else None
    )
    out: dict[str, Field] = {}
    for f, _ in read:
        label = f.label if count[f.label] == 1 else beside.get(f.name)
        shown = label if label is not None and told[label] == 1 and faithful(f.label) else None
        f = replace(f, shown=shown)
        if pipelines is not None and f.name in PIPELINES[object_type]:
            f = pipelines.field(f, stage=f.name == PIPELINES[object_type][1])
        out[f.name] = f
    return out


def _property(p: dict[str, object]) -> tuple[Field, str]:
    """One field as HubSpot sends it, and its group's name."""
    name, label, kind = p.get("name"), p.get("label"), p.get("type")
    group = p.get("groupName")
    if not (isinstance(name, str) and isinstance(label, str) and isinstance(kind, str)):
        raise unreadable()
    choices: dict[str, str] = {}
    hidden: set[str] = set()
    for option in _list(p.get("options")):
        o = _dict(option)
        value, shown = o.get("value"), o.get("label")
        if not isinstance(value, str) or not isinstance(shown, str):
            raise unreadable()
        choices[value] = shown
        if o.get("hidden") is True:
            hidden.add(value)
    meta = p.get("modificationMetadata")
    locked = isinstance(meta, dict) and cast(dict[str, object], meta).get("readOnlyValue")
    owner = p.get("referencedObjectType") == "OWNER"
    listed = (
        owner or kind != "enumeration" or (bool(choices) and p.get("externalOptions") is not True)
    )
    found = Field(
        name=name,
        label=label,
        shown=None,
        type=kind,
        multiple=p.get("fieldType") == "checkbox",
        choices=choices if listed else {},
        owner=owner,
        writable=not locked and p.get("calculated") is not True,
        listed=listed,
        retired=frozenset(hidden),
    )
    return found, group if isinstance(group, str) else ""


async def _groups(key: Key, object_type: str) -> dict[str, str]:
    """Each field group's name and its label, as HubSpot shows it."""
    body = await call(key, "GET", f"/crm/properties/{VERSION}/{object_type}/groups")
    out: dict[str, str] = {}
    for item in _list(body.get("results")):
        g = _dict(item)
        name, label = g.get("name"), g.get("label")
        if not isinstance(name, str) or not isinstance(label, str):
            raise unreadable()
        out[name] = label
    return out


@dataclass(frozen=True)
class Pipelines:
    """A record type's pipelines and their stages, as choices."""

    pipelines: dict[str, str]
    stages: dict[str, str]
    """Each stage's label with its pipeline's beside it."""
    archived: frozenset[str]
    pipeline_of: dict[str, str]

    def field(self, found: Field, *, stage: bool) -> Field:
        """`found` (the pipeline or the stage field) with these as its choices."""
        choices = self.stages if stage else self.pipelines
        return replace(
            found, choices=choices, listed=True, multiple=False,
            retired=self.archived & choices.keys(),
            pipeline_of=self.pipeline_of if stage else {},
        )  # fmt: skip


async def _pipelines(key: Key, object_type: str) -> Pipelines:
    body = await call(key, "GET", f"/crm/pipelines/{VERSION}/{object_type}")
    pipelines: dict[str, str] = {}
    stages: dict[str, str] = {}
    archived: set[str] = set()
    pipeline_of: dict[str, str] = {}
    twice: set[str] = set()
    for item in _list(body.get("results")):
        p = _dict(item)
        pid, label = p.get("id"), p.get("label")
        if not isinstance(pid, str) or not isinstance(label, str):
            raise unreadable()
        pipelines[pid] = label
        if p.get("archived") is True:
            archived.add(pid)
        for each in _list(p.get("stages")):
            st = _dict(each)
            sid, slabel = st.get("id"), st.get("label")
            if not isinstance(sid, str) or not isinstance(slabel, str):
                raise unreadable()
            if sid in stages:
                twice.add(sid)
            # A stage reads with its pipeline; "" where either label can't be shown.
            stages[sid] = f"{slabel} ({label})" if faithful(slabel) and faithful(label) else ""
            pipeline_of[sid] = pid
            if p.get("archived") is True or st.get("archived") is True:
                archived.add(sid)
    for sid in twice:  # one id in two pipelines: neither can be told apart
        stages[sid] = ""
    return Pipelines(pipelines, stages, frozenset(archived), pipeline_of)


async def owners(key: Key) -> dict[str, str]:
    """Each active owner's id and email, at most `OWNER_PAGES` pages of them: to show the
    owners on a page of records, and never to prove which owner an email is (`owners_with`)."""
    out: dict[str, str] = {}
    after: str | None = None
    for _ in range(OWNER_PAGES):
        params: dict[str, str | int] = {"limit": OWNERS_PAGE, **({"after": after} if after else {})}
        body = await call(key, "GET", f"/crm/owners/{VERSION}", params=params)
        for item in _list(body.get("results")):
            o = _dict(item)
            if isinstance(o.get("id"), str) and isinstance(o.get("email"), str):
                out[cast(str, o["id"])] = cast(str, o["email"])
        if (after := _after(body)) is None:
            break
    return out


async def owner(key: Key, owner_id: str) -> str | None:
    """The email of the active owner `owner_id`; None when HubSpot has none by that id, or
    it has no email."""
    if not RECORD_ID.fullmatch(owner_id):
        return None
    body = await call(key, "GET", f"/crm/owners/{VERSION}/{owner_id}", missing=True)
    email = body.get("email")
    if body and (body.get("id") != owner_id or body.get("archived") not in (None, False)):
        raise unreadable()
    return email if isinstance(email, str) and email else None


async def owners_with(key: Key, email: str) -> frozenset[str] | None:
    """The ids of every active owner whose email is `email` (case aside), read to HubSpot's
    last page; None when there are more than `EMAIL_PAGES` pages of them."""
    ids: set[str] = set()
    after: str | None = None
    for _ in range(EMAIL_PAGES):
        params: dict[str, str | int] = {
            "email": email, "limit": OWNERS_PAGE, **({"after": after} if after else {})
        }  # fmt: skip
        body = await call(key, "GET", f"/crm/owners/{VERSION}", params=params)
        for item in _list(body.get("results")):
            o = _dict(item)
            found, found_id = o.get("email"), o.get("id")
            if isinstance(found, str) and found.casefold() == email.casefold():
                if not isinstance(found_id, str):
                    raise unreadable()
                ids.add(found_id)
        if (after := _after(body)) is None:
            return frozenset(ids)
    return None


async def owner_with(key: Key, email: str) -> str | None:
    """The id of the one active owner with `email`, proved one to HubSpot's last page; None
    when there is none, more than one, or it can't be proved."""
    ids = await owners_with(key, email)
    return next(iter(ids)) if ids is not None and len(ids) == 1 else None


async def owner_shown(key: Key, owner_id: str) -> str | None:
    """`owner_id` as a person reads it, its email, only when that email is that owner's
    alone, proved to HubSpot's last page; None otherwise."""
    email = await owner(key, owner_id)
    if email is None:
        return None
    return email if await owners_with(key, email) == frozenset({owner_id}) else None


__all__ = [
    "BASE",
    "CHECK",
    "NAME",
    "NOT_AN_ID",
    "PIPELINES",
    "VERSION",
    "Field",
    "Key",
    "Page",
    "call",
    "faithful",
    "fields",
    "owner",
    "owner_shown",
    "owner_with",
    "owners_with",
    "owners",
    "record",
    "record_path",
    "search",
    "unreadable",
    "values",
]
