"""Notion's tools against a fake api.notion.com: what each sends, what it shows, how a title
names one page or table, and how a change checks everything it shows before it sends once."""

from __future__ import annotations

import copy
import json
from collections.abc import Callable
from decimal import Decimal
from typing import Any, cast

import httpx
import pytest
from daimon.adapters.mcp.tools.integrations import _host
from daimon.adapters.mcp.tools.integrations.notion import NOTHING_FOUND, api
from daimon.core.confirmation import CardRefusal, integration_card
from daimon.core.key_home import SavedKey
from daimon.core.token_renewal import REMOVED, UNCHECKED
from fastmcp.exceptions import ToolError

from .conftest import Rig, Vendor, after_reads, fake_vendor

# A made-up value in a shape the code accepts; not Notion's real token shape.
TOKEN = "made_up_notion_key_0123456789"
WORKSPACE = "Example Workspace"
TABLE, DATABASE = "1" * 32, "2" * 32
ROW, OTHER_ROW, PAGE_ID = "3" * 32, "4" * 32, "5" * 32
NEW_ROW = "7" * 32
CHILD = "6" * 32


def dashed(i: str) -> str:
    return f"{i[:8]}-{i[8:12]}-{i[12:16]}-{i[16:20]}-{i[20:]}"


def rt(text: str, **look: Any) -> dict[str, Any]:
    """One piece of Notion rich text, plain unless `look` says otherwise."""
    plain = {"bold": False, "italic": False, "strikethrough": False, "underline": False,
             "code": False, "color": "default"}  # fmt: skip
    return {"type": "text", "text": {"content": text, "link": None},
            "annotations": {**plain, **look}, "plain_text": text, "href": None}  # fmt: skip


def _options(*names: str) -> dict[str, Any]:
    return {"options": [{"id": f"o{n}", "name": name} for n, name in enumerate(names)]}


SCHEMA: dict[str, Any] = {
    "Status": {"id": "s", "type": "status", "status": _options("Not started", "In progress", "Done")},
    "Name": {"id": "title", "type": "title", "title": {}},
    "Priority": {"id": "p", "type": "select", "select": _options("High", "Low")},
    "Tags": {"id": "t", "type": "multi_select", "multi_select": _options("Design", "Research", "Ops")},
    "Ready": {"id": "r", "type": "checkbox", "checkbox": {}},
    "Due": {"id": "d", "type": "date", "date": {}},
    "Points": {"id": "n", "type": "number", "number": {"format": "number"}},
    "Budget": {"id": "b", "type": "number", "number": {"format": "dollar"}},
    "Notes": {"id": "x", "type": "rich_text", "rich_text": {}},
    "Owner": {"id": "o", "type": "people", "people": {}},
    "Site": {"id": "u", "type": "url", "url": {}},
}  # fmt: skip


def _row(row_id: str, name: str, **values: Any) -> dict[str, Any]:
    props: dict[str, Any] = {
        "Name": {"type": "title", "title": [rt(name)]},
        "Status": {"type": "status", "status": {"name": "In progress"}},
        "Priority": {"type": "select", "select": {"name": "High"}},
        "Tags": {"type": "multi_select", "multi_select": [{"name": "Design"}, {"name": "Research"}]},
        "Ready": {"type": "checkbox", "checkbox": False},
        "Due": {"type": "date", "date": {"start": "2026-12-20", "end": None, "time_zone": None}},
        "Points": {"type": "number", "number": 3},
        "Budget": {"type": "number", "number": 100},
        "Notes": {"type": "rich_text", "rich_text": [rt("Draft first")]},
        "Owner": {"type": "people", "people": [{"object": "user", "name": "Ana"}]},
        "Site": {"type": "url", "url": None},
    }  # fmt: skip
    for column, value in values.items():
        props[column] = {"type": props[column]["type"], props[column]["type"]: value}
    return {"object": "page", "id": dashed(row_id), "url": f"https://www.notion.so/{row_id}",
            "in_trash": False, "properties": props,
            "parent": {"type": "data_source_id", "data_source_id": dashed(TABLE),
                       "database_id": dashed(DATABASE)}}  # fmt: skip


def _source(title: str = "Tasks", table: str = TABLE) -> dict[str, Any]:
    return {"object": "data_source", "id": dashed(table), "title": [rt(title)],
            "url": f"https://www.notion.so/{DATABASE}", "properties": SCHEMA,
            "parent": {"type": "database_id", "database_id": dashed(DATABASE)}}  # fmt: skip


HANDBOOK: dict[str, Any] = {
    "object": "page", "id": dashed(PAGE_ID), "url": f"https://www.notion.so/Team-Handbook-{PAGE_ID}",
    "in_trash": False, "parent": {"type": "workspace", "workspace": True},
    "properties": {"title": {"type": "title", "title": [rt("Team Handbook")]}},
}  # fmt: skip
BLOCKS: list[dict[str, Any]] = [
    {"object": "block", "id": dashed("7" * 32), "type": "heading_1",
     "heading_1": {"rich_text": [rt("Welcome")]}},
    {"object": "block", "id": dashed("8" * 32), "type": "to_do",
     "to_do": {"rich_text": [rt("Ship it")], "checked": True}},
    {"object": "block", "id": dashed(CHILD), "type": "child_page",
     "child_page": {"title": "Onboarding"}},
    {"object": "block", "id": dashed("9" * 32), "type": "image",
     "image": {"type": "file", "file": {"url": "https://files.example/signed?x=1"},
               "caption": [rt("Team photo")]}},
]  # fmt: skip
CHANGE: dict[str, Any] = {
    "workspace_name": WORKSPACE,
    "table_name": "Tasks",
    "row_id": ROW,
    "row_name": "Write the report",
    "changes": [
        {"column": "Status", "now": "In progress", "new": "Done"},
        {"column": "Tags", "now": ["Design", "Research"], "new": ["Ops"]},
        {"column": "Ready", "now": "No", "new": "Yes"},
        {"column": "Due", "now": "2026-12-20", "new": "2027-01-05"},
        {"column": "Points", "now": "3", "new": "5.5"},
        {"column": "Notes", "now": "Draft first", "new": "Final  draft, sent"},
        {"column": "Site", "now": "", "new": "https://www.example.com/report"},
    ],
}


class Notion:
    """The fake Notion: a workspace with one page and one table of two rows."""

    def __init__(self, monkeypatch: pytest.MonkeyPatch) -> None:
        self.vendor: Vendor = fake_vendor(monkeypatch, "api.notion.com", self.handle)
        self.rows = {ROW: _row(ROW, "Write the report"), OTHER_ROW: _row(OTHER_ROW, "Plan launch")}
        self.sources = {TABLE: _source()}
        self.searched: list[dict[str, Any]] = [HANDBOOK, _source()]
        self.workspace = WORKSPACE
        self.patch: httpx.Response | None = None
        """Notion's answer to any write, in place of its own."""
        self.databases: dict[str, list[str]] = {DATABASE: [TABLE]}
        self.trashed_databases: set[str] = set()
        self.before: Callable[[httpx.Request], None] | None = None
        """Run as each request arrives, before Notion answers: what happens meanwhile."""

    @property
    def calls(self) -> list[httpx.Request]:
        return self.vendor.calls

    def sent(self) -> list[tuple[str, str]]:
        return [(r.method, r.url.path) for r in self.calls]

    def handle(self, request: httpx.Request) -> httpx.Response:
        if self.before is not None:
            self.before(request)
        assert request.headers["authorization"] == f"Bearer {TOKEN}"
        assert request.headers["notion-version"] == "2026-03-11"
        parts = request.url.path.split("/")[2:]
        body: dict[str, Any] = json.loads(request.content) if request.content else {}
        if parts == ["search"]:
            kind = cast(dict[str, Any], body.get("filter") or {}).get("value")
            words = str(body.get("query", "")).casefold().split()
            found = [
                x for x in self.searched
                if (kind is None or x["object"] == kind)
                and all(w in _title(x).casefold() for w in words)
            ]  # fmt: skip
            return httpx.Response(
                200, json={"results": found, "has_more": False, "next_cursor": None}
            )
        if parts == ["users", "me"]:
            return httpx.Response(200, json={"object": "user", "type": "bot",
                                             "bot": {"workspace_name": self.workspace}})  # fmt: skip
        if parts[0] == "data_sources" and parts[1] in self.sources:
            if parts[2:] == ["query"]:
                return httpx.Response(200, json={"results": list(self.rows.values()),
                                                 "has_more": False, "next_cursor": None})  # fmt: skip
            return httpx.Response(200, json=self.sources[parts[1]])
        if parts[0] == "databases" and parts[1] in self.databases:
            sources = [{"id": dashed(t), "name": "Tasks"} for t in self.databases[parts[1]]]
            trashed = parts[1] in self.trashed_databases
            return httpx.Response(200, json={"object": "database", "id": dashed(parts[1]),
                                             "in_trash": trashed, "data_sources": sources})  # fmt: skip
        writes = request.method == "PATCH" or parts == ["pages"]
        if writes and self.patch is not None:
            return self.patch
        if parts == ["pages"] and request.method == "POST":
            return httpx.Response(200, json={
                "object": "page", "id": dashed(NEW_ROW), "url": f"https://www.notion.so/{NEW_ROW}",
                "parent": body["parent"], "properties": body["properties"],
            })  # fmt: skip
        if parts == ["blocks", PAGE_ID, "children"] and request.method == "PATCH":
            made = [{"object": "block", "id": dashed(f"{n:032x}"), "type": c["type"]}
                    for n, c in enumerate(body["children"])]  # fmt: skip
            return httpx.Response(200, json={"object": "list", "results": made})
        if parts[0] == "pages" and request.method == "PATCH":
            return httpx.Response(
                200, json={**self.rows[parts[1]], "properties": body["properties"]}
            )
        if parts[0] == "pages" and parts[1] in self.rows:
            return httpx.Response(200, json=self.rows[parts[1]])
        if parts == ["pages", PAGE_ID]:
            return httpx.Response(200, json=HANDBOOK)
        if parts == ["blocks", PAGE_ID, "children"]:
            return httpx.Response(
                200, json={"results": BLOCKS, "has_more": False, "next_cursor": None}
            )
        return httpx.Response(404, json={"object": "error", "status": 404, "code": "object_not_found",
                                         "message": "Could not find that."})  # fmt: skip


def _title(x: dict[str, Any]) -> str:
    if isinstance(x.get("title"), list):
        return "".join(t["plain_text"] for t in x["title"])
    return "".join(t["plain_text"] for t in x["properties"]["title"]["title"])


@pytest.fixture
def notion(rig: Rig, monkeypatch: pytest.MonkeyPatch) -> Notion:
    rig.home.keys["notion"] = SavedKey({"token": TOKEN}, "shared", "v1")
    return Notion(monkeypatch)


async def _refused(rig: Rig, tool: str, args: dict[str, Any]) -> str:
    with pytest.raises(ToolError) as caught:
        await rig.call(tool, args)
    return str(caught.value)


def _patches(notion: Notion) -> list[httpx.Request]:
    return [r for r in notion.calls if r.method == "PATCH"]


async def test_find_lists_pages_and_tables_by_words_newest_first(rig: Rig, notion: Notion) -> None:
    found = await rig.call("notion_find", {"query": "tasks", "kind": "table", "limit": 5})
    sent = json.loads(notion.calls[-1].content)
    assert sent == {"page_size": 5, "query": "tasks",
                    "sort": {"direction": "descending", "timestamp": "last_edited_time"},
                    "filter": {"property": "object", "value": "data_source"}}  # fmt: skip
    assert found["columns"] == ["id", "Type", "Title", "Link"]
    assert found["rows"] == [[TABLE, "Table", "Tasks", f"https://www.notion.so/{DATABASE}"]]
    nothing = await rig.call("notion_find", {"query": "budget"})
    assert nothing["rows"] == [] and nothing["note"] == NOTHING_FOUND


async def test_a_page_is_read_by_its_title_link_or_id(rig: Rig, notion: Notion) -> None:
    """A title in any case or spacing names the page; its blocks show their words, a to-do
    whether it is done, and never a hosted file's address. A link is used as it is."""
    page = await rig.call("notion_page", {"page": " team   HANDBOOK "})
    assert page["title"] == "Team Handbook" and page["page_id"] == PAGE_ID
    assert [r[1:] for r in page["rows"]] == [
        ["heading_1", "Welcome"], ["to_do", "[x] Ship it"], ["child_page", "Onboarding"],
        ["image", "Team photo"],
    ]  # fmt: skip
    assert "files.example" not in json.dumps(page)
    before = len(notion.calls)
    await rig.call("notion_page", {"page": f"https://www.notion.so/Team-Handbook-{PAGE_ID}?v=1"})
    assert [p for _, p in notion.sent()[before:]] == [
        f"/v1/pages/{PAGE_ID}",
        f"/v1/blocks/{PAGE_ID}/children",
        "/v1/users/me",
    ], "no search for a link; the Notion workspace is read for an addition"
    assert page["workspace"] == WORKSPACE


async def test_a_title_several_share_or_none_has_is_refused_with_the_choices(
    rig: Rig, notion: Notion
) -> None:
    notion.searched = [_source(), _source("tasks", "a" * 32)]
    said = await _refused(rig, "notion_rows", {"table_name": "Tasks"})
    assert 'more than one table called "Tasks"' in said and "a" * 32 in said
    assert notion.sent() == [("POST", "/v1/search")], "nothing else is read"
    said = await _refused(rig, "notion_rows", {"table_name": "Roadmap"})
    assert 'No Notion table shared with Daimon\'s integration is called "Roadmap"' in said


async def test_rows_show_values_as_notion_shows_them_and_which_columns_can_change(
    rig: Rig, notion: Notion
) -> None:
    where = {"property": "Status", "status": {"equals": "In progress"}}
    found = await rig.call("notion_rows", {"table_name": "Tasks", "filter": where,
                                           "sorts": [{"property": "Due", "direction": "ascending"}]})  # fmt: skip
    assert json.loads(notion.calls[-2].content) == {
        "page_size": 25, "filter": where, "sorts": [{"property": "Due", "direction": "ascending"}]
    }  # fmt: skip
    assert found["workspace"] == WORKSPACE and found["title"] == "Tasks"
    assert found["columns"][:3] == ["row_id", "Name", "Status"]
    row = dict(zip(found["columns"], found["rows"][0], strict=True))
    assert row == {"row_id": ROW, "Name": "Write the report", "Status": "In progress",
                   "Priority": "High", "Tags": ["Design", "Research"], "Ready": "No",
                   "Due": "2026-12-20", "Points": "3", "Budget": "100", "Notes": "Draft first",
                   "Owner": "Ana", "Site": ""}  # fmt: skip
    why = {f["column"]: f["cannot_change"] for f in found["fields"]}
    assert why["Status"] is None and why["Tags"] is None
    assert why["Owner"] == "Owner is a people column, which Daimon can't change. It can be changed in Notion."  # fmt: skip
    assert why["Budget"] is not None and "number format" in why["Budget"]


async def test_a_filter_naming_no_column_reads_nothing(rig: Rig, notion: Notion) -> None:
    where = {"and": [{"property": "Stage", "select": {"equals": "x"}}]}
    said = await _refused(rig, "notion_rows", {"table_name": TABLE, "filter": where})
    assert 'no column called "Stage"' in said
    assert not any(p.endswith("/query") for _, p in notion.sent())


async def test_a_change_checks_what_its_card_showed_then_sends_it_once(
    rig: Rig, notion: Notion
) -> None:
    done = await rig.call("notion_change", CHANGE)
    assert done["done"] == "The change was saved in Notion." and done["row_id"] == ROW
    assert notion.sent() == [
        ("GET", "/v1/users/me"), ("GET", f"/v1/pages/{ROW}"), ("GET", f"/v1/data_sources/{TABLE}"),
        ("GET", f"/v1/databases/{DATABASE}"), ("GET", f"/v1/pages/{ROW}"),
        ("PATCH", f"/v1/pages/{ROW}"),
    ], "the row is read again last, just before the change"  # fmt: skip
    assert json.loads(notion.calls[-1].content) == {"properties": {
        "Status": {"status": {"name": "Done"}},
        "Tags": {"multi_select": [{"name": "Ops"}]},
        "Ready": {"checkbox": True},
        "Due": {"date": {"start": "2027-01-05"}},
        "Points": {"number": 5.5},
        "Notes": {"rich_text": [{"type": "text", "text": {"content": "Final  draft, sent"}}]},
        "Site": {"url": "https://www.example.com/report"},
    }}  # fmt: skip
    assert rig.gaps == ["notion_change"], "it waited for the card"


def _on(method: str, path: str, then: Callable[[], None], nth: int = 1) -> Callable[[httpx.Request], None]:  # fmt: skip
    """Runs `then` as the `nth` request with `method` to `path` arrives."""
    seen = 0

    def before(request: httpx.Request) -> None:
        nonlocal seen
        if (request.method, request.url.path) == (method, path):
            seen += 1
            if seen == nth:
                then()

    return before


async def test_an_edit_before_the_last_read_is_caught_and_one_in_the_last_instant_is_not(
    rig: Rig, notion: Notion
) -> None:
    """The check is a read just before sending, not a lock. Another person's edit made while
    the table is read shows in the row's last read, and nothing is sent. Notion has no write
    that applies only while a value is still the one read, so an edit made after that last
    read and before the change arrives is overwritten: the limit the docs state."""

    def edited() -> None:
        notion.rows[ROW] = _row(ROW, "Write the report", Status={"name": "Done"})

    notion.before = _on("GET", f"/v1/data_sources/{TABLE}", edited)
    said = await _refused(rig, "notion_change", _one({"column": "Status", "now": "In progress", "new": "Done"}))  # fmt: skip
    assert "isn't what the request showed" in said and _patches(notion) == []

    notion.rows[ROW] = _row(ROW, "Write the report")
    notion.before = _on("PATCH", f"/v1/pages/{ROW}", edited)
    change = {"column": "Priority", "now": "High", "new": "Low"}
    assert (await rig.call("notion_change", _one(change)))["row_id"] == ROW
    assert len(_patches(notion)) == 1, "the edit made in the last instant was not seen"


async def test_a_key_replaced_while_a_tool_runs_stops_it_before_its_next_call(
    rig: Rig, notion: Notion
) -> None:
    """The saved key is read again before every call, by core's rule (`token_renewal`):
    replaced by another token after the row's last read, the change is never sent; a read
    stops the same way. Saved again with the same token, it goes on."""

    def replaced() -> None:
        other = TOKEN.replace("0123456789", "9876543210")
        rig.home.keys["notion"] = SavedKey({"token": other}, "shared", "v2")

    notion.before = _on("GET", f"/v1/pages/{ROW}", replaced, nth=2)
    assert await _refused(rig, "notion_change", CHANGE) == api.CHANGED
    assert _patches(notion) == [] and notion.sent()[-1] == ("GET", f"/v1/pages/{ROW}")

    rig.home.keys["notion"] = SavedKey({"token": TOKEN}, "shared", "v1")
    notion.before = _on("POST", "/v1/search", replaced)
    assert await _refused(rig, "notion_page", {"page": "Team Handbook"}) == api.CHANGED
    assert notion.sent()[-1] == ("POST", "/v1/search")

    rig.home.keys["notion"] = SavedKey({"token": TOKEN}, "shared", "v1")
    resaved = lambda: rig.home.keys.update(notion=SavedKey({"token": TOKEN}, "shared", "v3"))  # noqa: E731
    notion.before = _on("GET", f"/v1/pages/{ROW}", resaved, nth=2)
    assert (await rig.call("notion_change", CHANGE))["row_id"] == ROW


@pytest.mark.parametrize(
    ("failing", "said"), [(False, REMOVED), (True, UNCHECKED)], ids=["removed", "unreadable"]
)
async def test_a_key_removed_or_unreadable_after_the_row_s_last_read_sends_no_change(
    rig: Rig, notion: Notion, monkeypatch: pytest.MonkeyPatch, failing: bool, said: str
) -> None:
    """Removed after the row's last read, the change is never sent: the key in hand isn't
    used once its saved copy is gone. The key store failing at the recheck is no removal,
    but the key in hand isn't used for the change either."""

    def at_last_read() -> None:
        so_far = sum(1 for _, name in rig.home.asks if name == "notion")
        after_reads(monkeypatch, rig.home, "notion", so_far, failing=failing)

    notion.before = _on("GET", f"/v1/pages/{ROW}", at_last_read, nth=2)
    assert await _refused(rig, "notion_change", CHANGE) == said.format(name="Notion")
    assert _patches(notion) == [] and notion.sent()[-1] == ("GET", f"/v1/pages/{ROW}")


async def test_a_number_is_sent_as_the_card_writes_it_or_not_at_all(
    rig: Rig, notion: Notion
) -> None:
    """Read as decimal text, so the check doesn't repeat the conversion it checks: what
    Notion gets is the number the card shows, digit for digit. One a float can't keep
    (it would arrive as 1000000000000000.0), or one JSON writes with an exponent, is
    refused before anything is sent."""
    for new in ("0.1", "-3.5", "123456789012345", "12345678901234.5"):
        await rig.call("notion_change", _one({"column": "Points", "now": "3", "new": new}))
        sent = json.loads(notion.calls[-1].content, parse_float=Decimal, parse_int=Decimal)
        assert sent["properties"]["Points"]["number"] == Decimal(new), new
    for new in ("999999999999999.99", "0.0000001"):
        change = {"column": "Points", "now": "3", "new": new}
        said = await _refused(rig, "notion_change", _one(change))
        assert f"Notion would get a different number than {new}" in said
    assert len(_patches(notion)) == 4


def _with(**given: Any) -> dict[str, Any]:
    return {**CHANGE, **given}


def _one(change: dict[str, Any]) -> dict[str, Any]:
    return _with(changes=[change])


@pytest.mark.parametrize(
    ("args", "said"),
    [
        (_with(workspace_name="Other Workspace"), "another Notion workspace"),
        (_with(table_name="Task list"), "table's title in Notion isn't the one"),
        (_with(row_name="Write the reports"), "row's title in Notion isn't the one"),
        (_one({"column": "Status", "now": "Done", "new": "In progress"}), "isn't what the request showed"),  # fmt: skip
        (_one({"column": "Tags", "now": ["Research", "Design"], "new": []}), "isn't what the request showed"),  # fmt: skip
        (_one({"column": "Stage", "now": "", "new": "x"}), 'no column called "Stage"'),
        (_one({"column": "Owner", "now": "Ana", "new": "Bo"}), "people column"),
        (_one({"column": "Budget", "now": "100", "new": "200"}), "number format"),
        (_one({"column": "Priority", "now": "High", "new": "Urgent"}), '"Urgent" isn\'t one of the choices'),  # fmt: skip
        (_one({"column": "Status", "now": "In progress", "new": ""}), "can't be left blank"),
        (_one({"column": "Due", "now": "2026-12-20", "new": "2027-02-30"}), "isn't a date"),
        (_one({"column": "Points", "now": "3", "new": "1e3"}), "isn't a number"),
        (_one({"column": "Ready", "now": "No", "new": "true"}), "Yes or No"),
    ],
    ids=["workspace", "table", "row", "value", "order", "column", "people", "dollar", "option",
         "status-blank", "date", "number", "checkbox"],
)  # fmt: skip
async def test_a_change_that_isn_t_exactly_what_notion_has_sends_nothing(
    rig: Rig, notion: Notion, args: dict[str, Any], said: str
) -> None:
    assert said in await _refused(rig, "notion_change", args)
    assert _patches(notion) == [], "nothing was sent"


@pytest.mark.parametrize(
    ("column", "value", "now"),
    [
        ("Notes", [rt("Big "), rt("day", bold=True)], "Big day"),
        ("Notes", [{**rt("see "), "type": "mention"}], "see "),
        ("Notes", [rt("two\nlines")], "two\nlines"),
        ("Due", {"start": "2026-12-21T10:00:00.000+00:00", "end": None, "time_zone": None},
         "2026-12-21T10:00:00.000+00:00"),
    ],
    ids=["formatted", "mention", "line-break", "time"],
)  # fmt: skip
async def test_a_value_a_card_can_t_show_exactly_is_changed_only_in_notion(
    rig: Rig, notion: Notion, column: str, value: Any, now: str
) -> None:
    notion.rows[ROW] = _row(ROW, "Write the report", **{column: value})
    said = await _refused(rig, "notion_change", _one({"column": column, "now": now, "new": "x"}))
    assert f"can't show what {column} is now exactly" in said or "line" in said
    assert _patches(notion) == []


async def test_a_column_or_row_name_a_card_can_t_show_changes_nothing(
    rig: Rig, notion: Notion
) -> None:
    """A hidden or direction-control character, or two names that read alike, never reach
    a card: the change is refused before Notion hears of it."""
    schema = copy.deepcopy(SCHEMA)
    schema["status"] = schema["Status"]
    notion.sources[TABLE] = {**_source(), "properties": schema}
    said = await _refused(rig, "notion_change", _one({"column": "Status", "now": "In progress", "new": "Done"}))  # fmt: skip
    assert 'more than one column that reads "Status"' in said
    notion.sources[TABLE] = _source()
    notion.rows[ROW] = _row(ROW, "Write the‮report")
    said = await _refused(rig, "notion_change", _with(row_name="Write the‮report"))
    assert "can't" in said
    assert _patches(notion) == []


async def test_a_change_s_outcome_is_said_plainly_and_never_sent_again(
    rig: Rig, notion: Notion
) -> None:
    notion.patch = httpx.Response(500, json={"message": "Internal error"})
    said = await _refused(rig, "notion_change", CHANGE)
    assert "can't tell whether it was done" in said and "notion_rows" in said
    assert len(_patches(notion)) == 1
    notion.patch = httpx.Response(429, headers={"Retry-After": "7"}, json={"message": "slow"})
    said = await _refused(rig, "notion_change", CHANGE)
    assert "Nothing was changed." in said and "Try again in 7 seconds." in said
    assert len(_patches(notion)) == 2
    notion.patch = httpx.Response(200, json=_row(OTHER_ROW, "Plan launch"))
    said = await _refused(rig, "notion_change", CHANGE)
    assert "different row" in said and len(_patches(notion)) == 3


async def test_a_key_or_id_not_in_its_shape_sends_nothing(rig: Rig, notion: Notion) -> None:
    rig.home.keys["notion"] = SavedKey({"token": "has a space"}, "shared", "v1")
    assert await _refused(rig, "notion_find", {}) == api.NOT_SET
    rig.home.keys["notion"] = SavedKey({"token": TOKEN}, "shared", "v1")
    said = await _refused(rig, "notion_change", _with(row_id="../users/me"))
    assert "isn't a Notion id" in said
    assert notion.calls == []


async def test_a_page_notion_doesn_t_share_says_how_to_share_it(rig: Rig, notion: Notion) -> None:
    said = await _refused(rig, "notion_page", {"page": "f" * 32})
    assert said == api.NOT_SHARED


def test_the_card_shows_the_row_by_name_with_its_link_and_each_value_whole() -> None:
    card = integration_card("notion_change", CHANGE)
    assert card is not None and card.title == "Change a row in a Notion table?"
    assert card.details[:4] == (
        f"Notion workspace: {WORKSPACE}", "Table: Tasks", "Row: Write the report",
        f"The row in Notion: https://www.notion.so/{ROW}",
    )  # fmt: skip
    values = card.details[4]
    assert values.startswith("Values:\n") and '"Final  draft, sent"' in values
    assert [link.url for link in card.links] == [f"https://www.notion.so/{ROW}"]
    assert card.consequence.endswith(
        "This can start Notion automations set on this table. Changing it back will not undo them."
    )
    with pytest.raises(CardRefusal):
        integration_card("notion_change", _one({"column": "Notes", "now": "", "new": "a‮b"}))


ADD: dict[str, Any] = {
    "workspace_name": WORKSPACE,
    "page_name": "Team Handbook",
    "page_id": PAGE_ID,
    "lines_to_add": "Agenda for Monday\n[ ] Book the room\n[x] Send the invite",
}
ADD_ROW: dict[str, Any] = {
    "workspace_name": WORKSPACE,
    "table_name": "Tasks",
    "database_id": DATABASE,
    "new_values": [
        {"column": "Name", "new": "Plan the offsite"},
        {"column": "Status", "new": "Not started"},
        {"column": "Tags", "new": ["Ops"]},
        {"column": "Points", "new": "2"},
    ],
}


def _writes(notion: Notion) -> list[httpx.Request]:
    return [r for r in notion.calls if r.method in ("PATCH", "POST") and r.url.path != "/v1/search"]


async def test_an_addition_checks_the_page_then_adds_each_line_as_its_card_shows_it(
    rig: Rig, notion: Notion
) -> None:
    done = await rig.call("notion_add", ADD)
    assert done == {**done, "page_id": PAGE_ID, "done": "3 lines were added at the end of the page in Notion."}  # fmt: skip
    assert notion.sent() == [
        ("GET", "/v1/users/me"), ("GET", f"/v1/pages/{PAGE_ID}"),
        ("PATCH", f"/v1/blocks/{PAGE_ID}/children"),
    ]  # fmt: skip
    assert json.loads(notion.calls[-1].content) == {"children": [
        {"type": "paragraph", "paragraph": {"rich_text": [{"type": "text", "text": {"content": "Agenda for Monday"}}]}},
        {"type": "to_do", "to_do": {"rich_text": [{"type": "text", "text": {"content": "Book the room"}}], "checked": False}},
        {"type": "to_do", "to_do": {"rich_text": [{"type": "text", "text": {"content": "Send the invite"}}], "checked": True}},
    ]}  # fmt: skip
    assert rig.gaps == ["notion_add"], "it waited for the card"


@pytest.mark.parametrize(
    ("args", "said"),
    [
        ({**ADD, "workspace_name": "Other Workspace"}, "another Notion workspace"),
        ({**ADD, "page_name": "Team handbook"}, "page's title in Notion isn't the one"),
        ({**ADD, "lines_to_add": "\n".join(f"Line {n}" for n in range(21))}, "Add 1 to 20 lines"),
        ({**ADD, "lines_to_add": " \n "}, "Add 1 to 20 lines"),
        ({**ADD, "lines_to_add": "[ ]   "}, "needs words after its box"),
        ({**ADD, "lines_to_add": "Fine\n[ ]  "}, "needs words after its box"),
        ({**ADD, "lines_to_add": "x" * 2001}, "at most 2000 characters"),
        ({**ADD, "page_id": "../users/me"}, "isn't a Notion id"),
    ],
    ids=["workspace", "title", "too-many", "none", "empty-to-do-alone", "empty-to-do", "too-long", "id"],
)  # fmt: skip
async def test_an_addition_that_isn_t_exactly_what_its_card_showed_adds_nothing(
    rig: Rig, notion: Notion, args: dict[str, Any], said: str
) -> None:
    assert said in await _refused(rig, "notion_add", args)
    assert _writes(notion) == []


async def test_an_addition_to_a_page_in_the_trash_adds_nothing(rig: Rig, notion: Notion) -> None:
    trashed = {**HANDBOOK, "in_trash": True}
    notion.before = _on("GET", f"/v1/pages/{PAGE_ID}", lambda: HANDBOOK.update(trashed))
    try:
        assert "trash" in await _refused(rig, "notion_add", ADD)
    finally:
        HANDBOOK["in_trash"] = False
    assert _writes(notion) == []


@pytest.mark.parametrize("tool", ["notion_add", "notion_add_row"])
async def test_an_add_s_unknown_outcome_is_said_and_never_sent_again(
    rig: Rig, notion: Notion, tool: str
) -> None:
    """A 5xx, or an answer that doesn't show what was sent (another table's row, fewer
    blocks), says Daimon can't tell whether it was added, and how to look first."""
    args, look = (ADD, api.PAGE_CHECK) if tool == "notion_add" else (ADD_ROW, api.ROWS_CHECK)
    notion.patch = httpx.Response(500, json={"message": "Internal error"})
    said = await _refused(rig, tool, args)
    assert "can't tell whether" in said and look in said
    other = {"object": "page", "id": dashed(NEW_ROW), "parent": {"type": "data_source_id", "data_source_id": dashed("a" * 32)}}  # fmt: skip
    fewer = {"object": "list", "results": [{"object": "block", "type": "paragraph"}]}
    notion.patch = httpx.Response(200, json=fewer if tool == "notion_add" else other)
    said = await _refused(rig, tool, args)
    assert "can't tell whether" in said and look in said
    assert len(_writes(notion)) == 2, "each sent once"


async def test_a_row_is_added_to_the_one_table_its_card_links_with_only_its_values(
    rig: Rig, notion: Notion
) -> None:
    done = await rig.call("notion_add_row", ADD_ROW)
    assert done == {**done, "row_id": NEW_ROW, "done": "The row was added in Notion."}
    assert notion.sent() == [
        ("GET", "/v1/users/me"), ("GET", f"/v1/databases/{DATABASE}"),
        ("GET", f"/v1/data_sources/{TABLE}"), ("POST", "/v1/pages"),
    ]  # fmt: skip
    assert json.loads(notion.calls[-1].content) == {
        "parent": {"type": "data_source_id", "data_source_id": TABLE},
        "properties": {
            "Name": {"title": [{"type": "text", "text": {"content": "Plan the offsite"}}]},
            "Status": {"status": {"name": "Not started"}},
            "Tags": {"multi_select": [{"name": "Ops"}]},
            "Points": {"number": 2},
        },
    }  # fmt: skip
    assert rig.gaps == ["notion_add_row"], "it waited for the card"


def _values(*pairs: tuple[str, Any]) -> dict[str, Any]:
    return {**ADD_ROW, "new_values": [{"column": c, "new": v} for c, v in pairs]}


@pytest.mark.parametrize(
    ("args", "said"),
    [
        ({**ADD_ROW, "workspace_name": "Other Workspace"}, "another Notion workspace"),
        ({**ADD_ROW, "table_name": "Task list"}, "table's title in Notion isn't the one"),
        (_values(("Status", "Done")), "needs its title"),
        (_values(("Name", "A"), ("Notes", "")), "is blank"),
        (_values(("Name", "A"), ("Owner", "Ana")), "people column"),
        (_values(("Name", "A"), ("Stage", "x")), 'no column called "Stage"'),
        (_values(("Name", "A"), ("Priority", "Urgent")), "isn't one of the choices"),
        (_values(("Name", "A"), ("Points", "999999999999999.99")), "a different number"),
        (_values(("Name", "A"), ("Name", "B")), "each column once"),
        ({**ADD_ROW, "database_id": TABLE}, "nobody shared it"),
    ],
    ids=["workspace", "table", "no-title", "blank", "people", "column", "choice", "number",
         "twice", "not-a-database"],
)  # fmt: skip
async def test_a_row_that_isn_t_exactly_what_its_card_showed_is_not_added(
    rig: Rig, notion: Notion, args: dict[str, Any], said: str
) -> None:
    assert said in await _refused(rig, "notion_add_row", args)
    assert _writes(notion) == []


@pytest.mark.parametrize("where", ["database", "table"])
@pytest.mark.parametrize(
    ("tool", "args", "nothing"),
    [("notion_add_row", ADD_ROW, "nothing was added"), ("notion_change", CHANGE, "nothing was done")],
    ids=["add-row", "change"],
)  # fmt: skip
async def test_a_write_to_a_table_in_the_trash_or_its_database_s_sends_nothing(
    rig: Rig, notion: Notion, where: str, tool: str, args: dict[str, Any], nothing: str
) -> None:
    """Notion keeps a trash flag on the database and a separate one on its table: either
    refuses a new row or a change before anything is sent (`_live_table`, one check for
    both)."""
    if where == "table":
        notion.sources[TABLE] = {**notion.sources[TABLE], "in_trash": True}
    else:
        notion.trashed_databases = {DATABASE}
    assert await _refused(rig, tool, args) == f"That table is in Notion's trash, so {nothing}."
    assert _writes(notion) == []


async def test_eleven_values_with_the_title_are_too_many(rig: Rig, notion: Notion) -> None:
    """At most 10 values, the title among them."""
    many = [{"column": "Name", "new": "A"}, *({"column": f"C{n}", "new": "x"} for n in range(10))]
    said = await _refused(rig, "notion_add_row", {**ADD_ROW, "new_values": many})
    assert said.startswith("Give 1 to 10 values, including the title.")
    assert _writes(notion) == []


async def test_a_database_with_several_tables_gets_no_row(rig: Rig, notion: Notion) -> None:
    """The card's link opens the database, so Daimon adds only where it holds one table."""
    notion.databases[DATABASE] = [TABLE, "a" * 32]
    said = await _refused(rig, "notion_add_row", ADD_ROW)
    assert "holds 2 tables" in said and "can be added in Notion" in said
    assert _writes(notion) == []


def test_the_add_cards_show_where_each_line_or_value_goes_and_what_can_t_be_undone() -> None:
    add = integration_card("notion_add", ADD)
    assert add is not None and add.title == "Add to the end of a Notion page?"
    assert add.details == (
        f"Notion workspace: {WORKSPACE}", "Page: Team Handbook",
        f"The page in Notion: https://www.notion.so/{PAGE_ID}",
        "Added at the end:\n  │ Agenda for Monday\n  │ [ ] Book the room\n  │ [x] Send the invite",
    )  # fmt: skip
    assert add.consequence.endswith("Daimon can't remove them; they can be deleted in Notion.")
    row = integration_card("notion_add_row", ADD_ROW)
    assert row is not None and row.title == "Add a row to a Notion table?"
    assert row.details[:3] == (
        f"Notion workspace: {WORKSPACE}", "Table: Tasks",
        f"The table in Notion: https://www.notion.so/{DATABASE}",
    )  # fmt: skip
    assert '  Value: "Plan the offsite"' in row.details[3]
    assert row.consequence.endswith(
        "This can start Notion automations set on this table, which deleting the row will not "
        "undo. Daimon can't remove the row; it can be deleted in Notion."
    )
    assert (_host.tool_annotations("notion_add").destructiveHint, _host.tool_annotations("notion_add_row").destructiveHint) == (False, True)  # fmt: skip
