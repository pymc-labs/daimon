"""What a person approves is exactly what is sent: for every built-in integration write, the
whole request its vendor fake receives (method, address, query, body and headers) is what the
card's values produce, and a value a card can't show as it will appear is refused before any
card and before the vendor.

The contract closes over both ends. Every input of every write in
`integration_registry.CARDS`, and every input of each item of a list of items
(`changes[].new`), is a card fact (an item's, for a `Fact.each`) or listed in `NOT_A_FACT`
with its reason; every fact is sent (`Write.sends`, which builds its part of the request from
the value the card shows) or only checked against the vendor (`CHECKED`); and every part of
the request is a fact's or a fixed part of the vendor's protocol listed with its reason
(`Write.protocol`). A new input, or a new part of the request, fails until it is shown on the
card or listed with a reason (`test_an_unlisted_input_or_request_part_fails_the_contract`).
"""

from __future__ import annotations

import json
from collections import Counter
from collections.abc import Callable
from dataclasses import dataclass, field
from decimal import Decimal
from types import SimpleNamespace
from typing import Any, cast
from urllib.parse import quote, unquote

import httpx
import pytest
from daimon.adapters.mcp.runtime import McpRuntime
from daimon.adapters.mcp.tools import integrations
from daimon.adapters.mcp.tools.integrations.linkedin import little
from daimon.core import space_access
from daimon.core.confirmation import (
    HIDDEN_ON_CARD,
    VALUE_LINE,
    CardRefusal,
    IntegrationCard,
    integration_card,
)
from daimon.core.integration_registry import CARDS, Fact
from daimon.core.key_home import SavedKey
from fastmcp import FastMCP
from fastmcp.exceptions import ToolError

from .conftest import Rig, fake_vendor, save_key
from .test_dub import SECRET as DUB_SECRET
from .test_dub import _dub  # pyright: ignore[reportPrivateUsage]
from .test_hubspot import CHANGE as HUBSPOT_CHANGE
from .test_hubspot import FIELDS as HUBSPOT_FIELDS
from .test_hubspot import GROUPS as HUBSPOT_GROUPS
from .test_hubspot import KEY as HUBSPOT_KEY
from .test_hubspot import OWNERS as HUBSPOT_OWNERS
from .test_hubspot import HubSpot
from .test_linkedin import COMPANY, ORG, SAID, TOKEN, LinkedIn
from .test_notion import ADD as NOTION_ADD
from .test_notion import ADD_ROW as NOTION_ADD_ROW
from .test_notion import CHANGE as NOTION_CHANGE
from .test_notion import SCHEMA as NOTION_SCHEMA
from .test_notion import TABLE as NOTION_TABLE
from .test_notion import TOKEN as NOTION_TOKEN
from .test_notion import Notion

#: Text a person may write, with what a card could change: runs of spaces, a tab, a blank
#: line and an edge line break, Markdown and mention syntax, emoji joined by joiners, a
#: flag spelled with tags, a word with a non-joiner, and an emoji's variation selector.
WRITTEN = (
    "  Spring  launch\t*now* <@1> @everyone [x](https://e.example) #news\n\n"
    "\U0001f469‍\U0001f469‍\U0001f467 "
    "\U0001f3f4\U000e0067\U000e0062\U000e0065\U000e006e\U000e0067\U000e007f "
    "می‌خواهم ❤️\n"
)

type Flat = dict[str, object]
"""A request as its parts: `method`, `path`, `query.<name>`, `body.<a.b>` (a list whole),
`header.<name>`."""
type Sends = Callable[[str], Flat]
"""A fact's part of the request, from the value the card shows."""

#: Headers httpx sets on every request, whatever the integration sends.
TRANSPORT_HEADERS = frozenset(
    {"host", "accept", "accept-encoding", "connection", "user-agent", "content-length",
     "content-type"}
)  # fmt: skip


def _post_path(link: str) -> Flat:
    """A post's address from the link the card shows (`/feed/update/<urn>/`)."""
    urn = unquote(link.rstrip("/").rsplit("/", 1)[-1])
    return {"path": f"/rest/posts/{quote(urn, safe='')}"}


def _hubspot_labels(fields: list[dict[str, Any]]) -> dict[str, list[dict[str, Any]]]:
    """Each label a card can show for a field, and the fields it names: HubSpot's label, or
    where two fields share it, it with the field's group beside it ("Phone number (Billing)"),
    as HubSpot shows a group."""
    groups = {g["name"]: g["label"] for g in HUBSPOT_GROUPS}
    shared = Counter(f["label"] for f in fields)
    out: dict[str, list[dict[str, Any]]] = {}
    for f in fields:
        label = (
            f["label"] if shared[f["label"]] == 1 else f"{f['label']} ({groups[f['groupName']]})"
        )
        out.setdefault(label, []).append(f)
    return out


def _hubspot_values(shown: str) -> Flat:
    """Each field's new value from the lines the card shows (`Fact.each`): the field by its
    label, which must name one field, a choice by its label, an owner by their email, each
    turned into what the fake HubSpot stores, as HubSpot documents them."""
    by_label = _hubspot_labels(HUBSPOT_FIELDS)
    owners = {o["email"]: o["id"] for o in HUBSPOT_OWNERS}
    news: dict[str, list[str]] = {}
    for line in shown.split("\n"):
        if not line.startswith(" "):
            news[line] = []
        elif line.startswith("  New: ") and line != "  New: blank":
            news[list(news)[-1]].append(line.removeprefix('  New: "').removesuffix('"'))
    out: Flat = {}
    for label, values in news.items():
        [field] = by_label[label]  # one field, or the card's label doesn't say which
        choices = {o["label"]: o["value"] for o in field["options"]}
        stored = [owners[v] if field.get("referencedObjectType") == "OWNER"
                  else choices.get(v, v) for v in values]  # fmt: skip
        out[f"body.properties.{field['name']}"] = ";".join(stored)
    return out


def _notion_values(shown: str, label: str = "New") -> Flat:
    """Each column's new value from the lines the card shows (`Fact.each`, the value under
    `label`): the column by its name, the value as Notion documents it for the column's
    kind, a choice by its name, a checkbox's Yes as true, a number as a number."""
    news: dict[str, list[str]] = {}
    for line in shown.split("\n"):
        if not line.startswith(" "):
            news[line] = []
        elif line.startswith(f"  {label}: ") and line != f"  {label}: blank":
            news[list(news)[-1]].append(line.removeprefix(f'  {label}: "').removesuffix('"'))
    out: Flat = {}
    for column, values in news.items():
        kind = NOTION_SCHEMA[column]["type"]
        at = f"body.properties.{column}.{kind}"
        [first, *_] = [*values, ""]
        if kind == "multi_select":
            out[at] = [{"name": v} for v in values]
        elif kind in ("select", "status"):
            out[f"{at}.name"] = first
        elif kind in ("title", "rich_text"):
            out[at] = [{"type": "text", "text": {"content": first}}]
        elif kind == "checkbox":
            out[at] = first == "Yes"
        elif kind == "date":
            out[f"{at}.start"] = first
        elif kind == "number":
            # As decimal text, both sides (`flat`): never the conversion the tool makes.
            out[at] = Decimal(first)
        else:
            out[at] = first
    return out


def _notion_lines(shown: str) -> Flat:
    """Each line the card shows as the block Notion documents for it: one shown starting
    `[ ] ` or `[x] ` a to-do, not done or done, as the page reads back; any other a
    paragraph."""
    out: list[dict[str, object]] = []
    for line in shown.split("\n"):
        box = line[:4]
        if box in ("[ ] ", "[x] "):
            rich = [{"type": "text", "text": {"content": line[4:]}}]
            out.append({"type": "to_do", "to_do": {"rich_text": rich, "checked": box == "[x] "}})
        else:
            rich = [{"type": "text", "text": {"content": line}}]
            out.append({"type": "paragraph", "paragraph": {"rich_text": rich}})
    return {"body.children": out}


_HUBSPOT_ID = HUBSPOT_CHANGE["record_id"]
_LINKEDIN_HEADERS: Flat = {
    "header.authorization": f"Bearer {TOKEN}",
    "header.linkedin-version": "202611",
    "header.x-restli-protocol-version": "2.0.0",
}


@dataclass(frozen=True)
class Write:
    """One write: a call, how each sent fact becomes part of the request, and the fixed parts
    of the vendor's protocol, each with why it is not on the card."""

    args: dict[str, Any]
    sends: dict[str, Sends]
    protocol: dict[str, tuple[object, str]] = field(default_factory=dict[str, tuple[object, str]])


WRITES: dict[str, Write] = {
    "dub_create": Write(
        # Spaces around commas, an empty item and a trailing comma: the card lists the tags
        # as they are sent.
        {"url": "https://www.example.com/a_(b)*c", "key": WRITTEN, "domain": WRITTEN,
         "tag_names": " Spring, Launch ,, Email,", "comments": WRITTEN, "utm_source": WRITTEN,
         "utm_medium": WRITTEN, "utm_campaign": WRITTEN, "utm_term": WRITTEN,
         "utm_content": WRITTEN},
        {"url": lambda v: {"body.url": v}, "key": lambda v: {"body.key": v},
         "domain": lambda v: {"body.domain": v},
         "tag_names": lambda v: {"body.tagNames": v.split("\n")},
         "comments": lambda v: {"body.comments": v},
         **{f: (lambda v, f=f: {f"body.{f}": v}) for f in
            ("utm_source", "utm_medium", "utm_campaign", "utm_term", "utm_content")}},
        {"method": ("POST", "Dub's create-a-link call"), "path": ("/links", "the same"),
         "header.authorization": (f"Bearer {DUB_SECRET}", "the saved key, never shown")},
    ),
    "linkedin_create": Write(
        {"page_name": COMPANY, "commentary": WRITTEN, "visibility": "CONNECTIONS",
         "article_url": "https://www.example.com/a_(b)", "article_title": WRITTEN,
         "article_description": WRITTEN},
        # LinkedIn takes post text with its reserved characters escaped (`little`).
        {"commentary": lambda v: {"body.commentary": little(v)},
         "visibility": lambda v: {"body.visibility": v},
         "article_url": lambda v: {"body.content.article.source": v},
         "article_title": lambda v: {"body.content.article.title": v},
         "article_description": lambda v: {"body.content.article.description": v}},
        {"method": ("POST", "LinkedIn's create-a-post call"),
         "path": ("/rest/posts", "the same"),
         "body.author": (ORG, "the connected page, checked by name against Posted as"),
         "body.distribution.feedDistribution": ("MAIN_FEED", "a post for the page's feed"),
         "body.distribution.targetEntities": ([], "no audience targeting"),
         "body.distribution.thirdPartyDistributionChannels": ([], "no other channel"),
         "body.lifecycleState": ("PUBLISHED", "the card says it goes out at once"),
         "body.isReshareDisabledByAuthor": (False, "people may share it, as by default"),
         **{k: (v, "LinkedIn's protocol and the page's sign-in") for k, v in
            _LINKEDIN_HEADERS.items()}},
    ),
    "linkedin_update": Write(
        {"post_urn": "urn:li:ugcPost:5", "page_name": COMPANY, "current_text": SAID,
         "commentary": WRITTEN},
        {"post_urn": _post_path,
         "commentary": lambda v: {"body.patch.$set.commentary": little(v)}},
        {"method": ("POST", "LinkedIn's partial update call"),
         "header.x-restli-method": ("PARTIAL_UPDATE", "the same"),
         **{k: (v, "LinkedIn's protocol and the page's sign-in") for k, v in
            _LINKEDIN_HEADERS.items()}},
    ),
    "linkedin_delete": Write(
        {"post_urn": "urn:li:share:5", "page_name": COMPANY, "current_text": SAID},
        {"post_urn": _post_path},
        {"method": ("DELETE", "LinkedIn's delete call"),
         "header.x-restli-method": ("DELETE", "the same"),
         **{k: (v, "LinkedIn's protocol and the page's sign-in") for k, v in
            _LINKEDIN_HEADERS.items()}},
    ),
    "hubspot_change": Write(
        HUBSPOT_CHANGE,
        {"object_type": lambda v: {"path": f"/crm/objects/2026-09/{v}/{_HUBSPOT_ID}"},
         "changes": _hubspot_values},
        {"method": ("PATCH", "HubSpot's update-a-record call"),
         "header.authorization": (f"Bearer {HUBSPOT_KEY['token']}",
                                  "the saved key, never shown")},
    ),
    "notion_change": Write(
        NOTION_CHANGE,
        # The row's link opens the row the change is sent to.
        {"row_id": lambda v: {"path": f"/v1/pages/{v.rsplit('/', 1)[-1]}"},
         "changes": _notion_values},
        {"method": ("PATCH", "Notion's update-a-page call"),
         "header.authorization": (f"Bearer {NOTION_TOKEN}", "the saved key, never shown"),
         "header.notion-version": ("2026-03-11", "the API version Daimon reads Notion at")},
    ),
    "notion_add": Write(
        NOTION_ADD,
        # The page's link opens the page the lines are added to.
        {"page_id": lambda v: {"path": f"/v1/blocks/{v.rsplit('/', 1)[-1]}/children"},
         "lines_to_add": _notion_lines},
        {"method": ("PATCH", "Notion's append-block-children call"),
         "header.authorization": (f"Bearer {NOTION_TOKEN}", "the saved key, never shown"),
         "header.notion-version": ("2026-03-11", "the API version Daimon reads Notion at")},
    ),
    "notion_add_row": Write(
        NOTION_ADD_ROW,
        {"new_values": lambda v: _notion_values(v, "Value")},
        {"method": ("POST", "Notion's create-a-page call"),
         "path": ("/v1/pages", "Notion's create-a-page call"),
         "body.parent.type": ("data_source_id", "a row's parent is its table, by Notion's "
                              "protocol"),
         "body.parent.data_source_id": (NOTION_TABLE, "the one table of the database the "
                                        "card's link opens, read from Notion just before"),
         "header.authorization": (f"Bearer {NOTION_TOKEN}", "the saved key, never shown"),
         "header.notion-version": ("2026-03-11", "the API version Daimon reads Notion at")},
    ),
}  # fmt: skip
#: Facts a write checks against the vendor before it sends, and never sends.
CHECKED: dict[str, frozenset[str]] = {
    "hubspot_change": frozenset({"record_name"}),
    "linkedin_create": frozenset({"page_name"}),
    "linkedin_update": frozenset({"page_name", "current_text"}),
    "linkedin_delete": frozenset({"page_name", "current_text"}),
    "notion_change": frozenset({"workspace_name", "table_name", "row_name"}),
    "notion_add": frozenset({"workspace_name", "page_name"}),
    # The database is read, and the row goes to its one table (`body.parent`).
    "notion_add_row": frozenset({"workspace_name", "table_name", "database_id"}),
}
#: Inputs of a write that are not on its card, each with why.
NOT_A_FACT: dict[str, dict[str, str]] = {
    "hubspot_change": {
        "record_id": "the record's id, never shown: it names the record in the address, and "
        "the tool reads that record first and sends nothing unless its name is the Record shown",
        "changes[].field": "a field's internal name, never shown: it names the field the "
        "label on the card stands for, and the tool sends nothing unless HubSpot gives that "
        "field exactly that label and no other field of the record type reads the same "
        "(a shared label is shown with the field's group)",
    },
}


def _schema_inputs(schema: dict[str, Any]) -> frozenset[str]:
    """A tool's input parameters, and for a list of items each item's (`changes[].new`)."""
    defs: dict[str, Any] = schema.get("$defs", {})
    out: set[str] = set()
    for name, prop in cast(dict[str, Any], schema.get("properties", {})).items():
        out.add(name)
        ref = cast(dict[str, Any], prop.get("items", {})).get("$ref", "")
        if ref:
            item = defs[ref.rsplit("/", 1)[-1]]
            out |= {f"{name}[].{part}" for part in item.get("properties", {})}
    return frozenset(out)


async def _inputs() -> dict[str, frozenset[str]]:
    """Each write's inputs, from the schema the pack registers."""
    mcp = FastMCP("pack")
    integrations.register_tools(mcp, cast(McpRuntime, SimpleNamespace(session_factory=None)))
    tools = {t.name: t for t in await mcp.local_provider.list_tools()}
    return {w: _schema_inputs(tools[w].parameters) for w in CARDS}


def input_gaps(tool: str, inputs: frozenset[str]) -> list[str]:
    """The inputs of `tool` neither on its card nor listed, and the facts neither sent nor
    checked."""
    facts = {f.field for f in CARDS[tool].facts}
    facts |= {
        f"{f.field}[].{key}"
        for f in CARDS[tool].facts if f.each is not None
        for key in (f.each.title, *(k for _, k in f.each.lines))
    }  # fmt: skip
    listed = set(NOT_A_FACT.get(tool, {}))
    sent, checked = set(WRITES[tool].sends), CHECKED.get(tool, frozenset())
    gaps = [f"input {i} is not on the card" for i in sorted(inputs - facts - listed)]
    whole = {f for f in facts if "[]." not in f}
    gaps += [f"fact {f} is neither sent nor checked" for f in sorted(whole - sent - checked)]
    gaps += [f"{f} is listed but is no input" for f in sorted((sent | checked | listed) - inputs)]
    return gaps


def _leaves(prefix: str, value: object, out: Flat) -> None:
    if isinstance(value, dict) and value:
        for k, v in cast(dict[str, object], value).items():
            _leaves(f"{prefix}.{k}", v, out)
    else:
        out[prefix] = value


def flat(request: httpx.Request) -> Flat:
    """Every part of `request` the integration chose."""
    out: Flat = {"method": request.method, "path": request.url.raw_path.decode().split("?")[0]}
    out |= {f"query.{k}": v for k, v in request.url.params.multi_items()}
    if request.content:
        # Numbers as the decimal text sent, so a float that rounds shows as a difference.
        _leaves("body", json.loads(request.content, parse_float=Decimal), out)
    out |= {f"header.{k}": v for k, v in request.headers.items() if k not in TRANSPORT_HEADERS}
    return out


def card_values(tool: str, card: IntegrationCard) -> dict[str, str]:
    """Each fact's value as the card's Details show it, read back from the lines drawn."""
    out: dict[str, str] = {}
    for fact in CARDS[tool].facts:
        for line in card.details:
            if line.startswith(f"{fact.label}: "):
                out[fact.field] = line.removeprefix(f"{fact.label}: ")
            elif line.startswith(f"{fact.label}:\n"):
                rows = line.split("\n")[1:]
                out[fact.field] = "\n".join(r.removeprefix(VALUE_LINE.rstrip()).removeprefix(" ")
                                            for r in rows)  # fmt: skip
        if fact.field in out and fact.words:
            back = {shown: code for code, shown in fact.words.items()}
            out[fact.field] = back.get(out[fact.field], out[fact.field])
    return out


def request_gaps(tool: str, card: IntegrationCard, sent: Flat) -> list[str]:
    """Each part of `sent` that the card's values and the listed protocol don't produce, and
    each they produce that wasn't sent."""
    write = WRITES[tool]
    expected: Flat = {k: v for k, (v, _) in write.protocol.items()}
    for name, value in card_values(tool, card).items():
        if name in write.sends:
            expected |= write.sends[name](value)
    gaps = [
        f"{k} sent as {sent[k]!r}, not on the card or listed"
        for k in sorted(set(sent) - set(expected))
    ]
    gaps += [f"{k} not sent" for k in sorted(set(expected) - set(sent))]
    gaps += [f"{k}: sent {sent[k]!r}, the card makes {expected[k]!r}"
             for k in sorted(set(sent) & set(expected)) if sent[k] != expected[k]]  # fmt: skip
    return gaps


async def test_every_input_of_every_write_is_on_its_card_or_listed() -> None:
    assert set(WRITES) == set(CARDS), "every write is listed"
    for tool, inputs in (await _inputs()).items():
        assert input_gaps(tool, inputs) == [], tool
    assert all(reason for reasons in NOT_A_FACT.values() for reason in reasons.values())


async def _vendor(tool: str, rig: Rig, monkeypatch: pytest.MonkeyPatch) -> Callable[[], list[httpx.Request]]:  # fmt: skip
    """The tool's vendor fake: the requests it was sent. HubSpot's key is saved only where
    the rig reads the real key home (`home_rig`)."""
    if tool.startswith("hubspot_"):
        if rig.home is not space_access.KEY_HOME:
            await save_key(rig, "hubspot", HUBSPOT_KEY)
        hubspot = HubSpot(monkeypatch)
        return lambda: hubspot.calls
    if tool.startswith("notion_"):
        rig.home.keys["notion"] = SavedKey({"token": NOTION_TOKEN}, "shared", "v1")
        notion = Notion(monkeypatch)
        return lambda: notion.calls
    if tool.startswith("dub_"):
        rig.home.keys["dub"] = SavedKey({"api_key": DUB_SECRET}, "shared", "v1")
        dub = fake_vendor(monkeypatch, "api.dub.co", _dub)
        return lambda: dub.calls
    rig.home.keys["linkedin"] = SavedKey(
        {"organization": "42", "access_token": TOKEN}, "shared", "v1"
    )
    linkedin = LinkedIn(monkeypatch)
    return lambda: linkedin.calls


def _write(calls: list[httpx.Request]) -> httpx.Request:
    return next(r for r in reversed(calls) if r.method in ("POST", "PATCH", "PUT", "DELETE"))


@pytest.fixture
def write_rig(request: pytest.FixtureRequest, tool: str) -> Rig:
    """The rig for `tool`: HubSpot's reads its key through the real key home (`home_rig`)."""
    return request.getfixturevalue("home_rig" if tool.startswith("hubspot_") else "rig")


@pytest.mark.parametrize("tool", sorted(WRITES))
async def test_the_whole_request_is_what_the_card_shows(
    write_rig: Rig, monkeypatch: pytest.MonkeyPatch, tool: str
) -> None:
    rig = write_rig
    args = WRITES[tool].args
    calls = await _vendor(tool, rig, monkeypatch)
    card = integration_card(tool, args)
    assert card is not None
    await rig.call(tool, args)
    assert request_gaps(tool, card, flat(_write(calls()))) == [], tool
    assert all(reason for _, reason in WRITES[tool].protocol.values()), tool


async def test_a_hubspot_label_names_one_field_or_nothing_is_sent(
    home_rig: Rig, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The contract reads a field from its label on the card, so a label must name one field:
    the fixture's shared "Phone number" does with its group; "Region", shared in one group,
    names two, and the write refuses it before HubSpot hears anything."""
    labels = _hubspot_labels(HUBSPOT_FIELDS)
    assert [f["name"] for f in labels["Phone number (Contact information)"]] == ["phone"]
    assert [f["name"] for f in labels["Region (Contact information)"]] == ["region", "region_2"]
    calls = await _vendor("hubspot_change", home_rig, monkeypatch)
    region = {"field": "region_2", "label": "Region", "now": "", "new": "North"}
    with pytest.raises(ToolError) as caught:
        await home_rig.call("hubspot_change", {**HUBSPOT_CHANGE, "changes": [region]})
    assert 'more than one field called "Region"' in str(caught.value)
    assert _write_or_none(calls()) is None


def _write_or_none(calls: list[httpx.Request]) -> httpx.Request | None:
    return next((r for r in calls if r.method in ("POST", "PATCH", "PUT", "DELETE")), None)


async def test_an_unlisted_input_or_request_part_fails_the_contract(
    rig: Rig, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The negative case: an input with no card fact, a request part with no fact or listed
    reason, or a value changed on the way, each fails."""
    tool = "linkedin_create"
    inputs = (await _inputs())[tool]
    assert input_gaps(tool, inputs | {"schedule_at"}) == ["input schedule_at is not on the card"]
    nested = (await _inputs())["hubspot_change"] | {"changes[].note"}
    assert input_gaps("hubspot_change", nested) == ["input changes[].note is not on the card"]
    calls = await _vendor(tool, rig, monkeypatch)
    args = WRITES[tool].args
    card = integration_card(tool, args)
    assert card is not None
    await rig.call(tool, args)
    sent = flat(_write(calls()))
    assert request_gaps(tool, card, {**sent, "body.extra": "x"}) == [
        "body.extra sent as 'x', not on the card or listed"
    ]
    assert request_gaps(tool, card, {**sent, "header.x-other": "1"}) == [
        "header.x-other sent as '1', not on the card or listed"
    ]
    trimmed = {**sent, "body.commentary": little(WRITTEN.strip())}
    assert [g.split(":")[0] for g in request_gaps(tool, card, trimmed)] == ["body.commentary"]
    dub = integration_card("dub_create", {"url": "https://e.example", "tag_names": " A, B ,"})
    assert dub is not None and "Tags:\n  │ A\n  │ B" in dub.details, "each tag as it is sent"


#: Each class of character a card can't show as it will appear.
HIDDEN = {
    "direction-override": "a‮b",
    "direction-isolate": "a⁧b⁩",
    "direction-mark": "a‏b",
    "zero-width-space": "a​b",
    "control": "a\x07b",
    "carriage-return": "a\r\nb",
    "line-separator": "a b",
}


def _with(tool: str, fact: Fact, text: str) -> list[dict[str, Any]]:
    """The write's call with `text` in the fact: in place of its value, and for a list of
    items, in each value the card shows of its first item."""
    args = WRITES[tool].args
    calls = [{**args, fact.field: text}]
    if fact.each is not None:
        items: list[dict[str, Any]] = args[fact.field]
        for key in (fact.each.title, *(k for _, k in fact.each.lines)):
            calls.append({**args, fact.field: [{**items[0], key: text}, *items[1:]]})
    return calls


@pytest.mark.parametrize("text", HIDDEN.values(), ids=list(HIDDEN))
def test_every_write_refuses_hidden_characters_in_any_fact_before_any_card(text: str) -> None:
    for tool, card in CARDS.items():
        for fact in card.facts:
            for call in _with(tool, fact, text):
                with pytest.raises(CardRefusal) as caught:
                    integration_card(tool, call)
                assert str(caught.value) == HIDDEN_ON_CARD.format(label=fact.label)


async def test_a_write_with_hidden_characters_never_reaches_the_vendor(
    rig: Rig, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Refused by the write itself too, so a routine's write, which has no card, sends none."""
    for tool in sorted(WRITES):
        calls = await _vendor(tool, rig, monkeypatch)
        fact = next(f for f in CARDS[tool].facts if f.field in WRITES[tool].sends and not f.words)
        with pytest.raises(ToolError) as caught:
            await rig.call(tool, _with(tool, fact, "a‮b")[-1])
        assert "hidden characters" in str(caught.value)
        assert calls() == [], tool


def test_emoji_joiners_tags_and_selectors_are_shown_as_written() -> None:
    made = integration_card("linkedin_create", {"page_name": COMPANY, "commentary": WRITTEN})
    assert made is not None and made.details[1] == "\n".join(
        ("Post:", *(f"  │ {line}" if line else "  │" for line in WRITTEN.split("\n")))
    ), "spaces, a tab, a blank line and the last line break kept; nothing dropped"
