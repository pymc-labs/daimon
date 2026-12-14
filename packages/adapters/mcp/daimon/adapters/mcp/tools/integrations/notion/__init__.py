"""Notion: find pages and tables, read a page or a table's rows, change a row's values,
add lines to the end of a page, and add a row to a table.

Everything is read and changed as the workspace's Notion integration, which sees only the
pages and tables an admin shared with it, whoever asks. Pages and tables are given by
title, link or id; a title must be one page's or table's whole title (any case or spacing),
and a title several share, or one Notion's search cut short, is refused with the choices.

A change (`notion_change`) sets up to 10 values of one row of a table and waits for a
person's press on its card in a conversation; a routine a person approved with that change
in it may run it unattended (`_host.begin`). The card shows the Notion workspace, the table
and the row by their names, a link that opens the row, and under each column's name its
value now and the new one, each whole and in quotes. Before anything is sent the tool reads
which workspace the saved key is for, the row's table and its database (either in the
trash, or the row, changes nothing: `_live_table`, which adding a row uses too), and then
the row itself last, and checks each name and each value now against Notion's own,
exactly: any difference, or a
value a card can't show exactly as Notion has it (text with formatting, a link or a
mention, a date with a time), changes nothing. That is a check just before sending, not a
lock: Notion has no write that applies only while a value is still the one read, so an
edit made in Notion in the same instant can still be overwritten. Columns Notion sets
itself, or that name people, pages or files, can't be changed here
(`values.cannot_change`). A change can start automations set on the table in Notion, which
changing the value back doesn't undo, so it is marked destructive and its card says so.

Two writes only add, on the same card and the same checks: the Notion workspace the saved
key is for, then the page or the table by its title and a link that opens it, then each line
or value exactly as it is sent. `notion_add` adds at most `MOST_LINES` lines to the end of
one page, a line shown `[ ] ` or `[x] ` as a to-do (as `notion_page` reads one) and any
other as a paragraph; nothing already on the page changes. It isn't marked destructive: it
only adds, and Notion's automations run on a table's rows, not a page's text. Daimon has
no way to remove the lines, which can be deleted in Notion, and its card says so.
`notion_add_row` adds one row, with at most `MAX_CHANGES` values including its title, only to a
database that holds one table, so the link the card shows opens the table it goes to. It is
marked destructive, as a change is: a new row can start automations set on the table,
which deleting the row doesn't undo; its card says that, and that the row can be deleted
only in Notion.

Daimon never sends a write again on its own: after an answer that doesn't say whether it was
done, the person hears that, and the agent is told to look first (`api.CHECK`,
`api.PAGE_CHECK`, `api.ROWS_CHECK`).
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import Annotated, Any, Final, Literal, cast

from daimon.adapters.mcp.runtime import McpRuntime
from daimon.adapters.mcp.tools.integrations import _host, _vendor
from daimon.adapters.mcp.tools.integrations._host import Table
from daimon.adapters.mcp.tools.integrations.notion import api, values
from daimon.adapters.mcp.tools.integrations.notion.api import faithful, objects, one
from daimon.core.integration_registry import listed_items
from fastmcp import Context, FastMCP
from fastmcp.exceptions import ToolError
from pydantic import BaseModel, ConfigDict, Field, JsonValue

NOTION: Final = _host.Family("notion", "Notion")
Kind = Literal["page", "table"]
SEARCHED: Final[Mapping[str, str]] = {"page": "page", "table": "data_source"}
"""What Notion's search calls each kind: a table's rows live in its data source."""
WORD: Final[Mapping[str, str]] = {"page": "page", "table": "table"}
SEARCH_PAGES: Final = 3
"""Pages of 100 search results read to match one title; more and a match may not be one."""
NEAR: Final = 5
MOST_BLOCKS: Final = 300
MAX_CHANGES: Final = 10
MOST_LINES: Final = 20
"""The most lines one addition adds to a page."""
TO_DO: Final[Mapping[str, bool]] = {"[ ] ": False, "[x] ": True}
"""How a line starts to be a to-do, and whether it is done: as `notion_page` shows one."""
MAX_COLUMNS: Final = 25
QUERY: Final = 500
UNTITLED: Final = "Untitled"
NOTHING_FOUND: Final = (
    "Notion's search found nothing. It sees only pages and tables shared with Daimon's "
    "integration, and matches words in titles, so this doesn't show that none exists."
)
CANNOT_CHANGE_AGENT: Final = "tell the person this, and don't ask for this change again."
AGAIN_ROWS: Final = (
    "read the table again with notion_rows, pass the names exactly as shown, and ask again."
)
AGAIN_PAGE: Final = (
    "read the page again with notion_page, pass the names exactly as shown, and ask again."
)


class Change(BaseModel):
    """One value to change: what the card shows and what is sent."""

    model_config = ConfigDict(extra="forbid")

    column: str = Field(description="The column's name, exactly as notion_rows names it.")
    now: str | list[str] = Field(
        default="",
        description="The value now, exactly as notion_rows shows it: for a column of several "
        "choices, the list it shows; empty when blank.",
    )
    new: str | list[str] = Field(
        description="The new value, exactly as it should read: a choice by its name, several "
        "choices as a list of names, a checkbox as Yes or No, a date as YYYY-MM-DD. Empty "
        "text, or an empty list, clears it."
    )


class NewValue(BaseModel):
    """One value of a new row: what the card shows and what is sent."""

    model_config = ConfigDict(extra="forbid")

    column: str = Field(description="The column's name, exactly as notion_rows names it.")
    new: str | list[str] = Field(
        description="The value, exactly as it should read: a choice by its name, several "
        "choices as a list of names, a checkbox as Yes or No, a date as YYYY-MM-DD."
    )


class ColumnInfo(BaseModel):
    """A table's column: its kind, its choices, and whether a change may set it."""

    column: str
    kind: str
    choices: list[str] | None = None
    cannot_change: str | None = None
    """Why it can't be changed here, in the person's words; None when it can."""


class NotionFound(Table):
    """Pages and tables, one row each."""

    next_cursor: str | None = None
    """Pass as `cursor` for more; None on the last."""


class NotionPage(Table):
    """A page's top-level blocks, one row each: its id, its kind and its words."""

    page_id: str
    link: str
    workspace: str
    """The Notion workspace, as an addition takes it."""


class NotionRows(Table):
    """A page of a table's rows, one row each, the columns named as in Notion."""

    workspace: str
    """The Notion workspace, as a change takes it."""
    table_id: str
    database_id: str
    """The table's database, as adding a row takes it."""
    fields: list[ColumnInfo]
    next_cursor: str | None = None


class NotionDone(_host.Answer):
    """What a change or a new row did, for the person, and the row it was done to."""

    done: str
    row_id: str


class NotionAdded(_host.Answer):
    """What an addition to a page did, for the person, and the page."""

    done: str
    page_id: str


def _fold(text: str) -> str:
    return " ".join(text.split()).casefold()


def _texts(value: object) -> str:
    return "".join(str(p.get("plain_text", "")) for p in objects(value))


def title_of(found: Mapping[str, Any]) -> str:
    """A page's or a table's title: a table (a data source) has it as text, a page in its
    title column."""
    if isinstance(found.get("title"), list):
        return _texts(found.get("title"))
    for prop in one(found.get("properties")).values():
        if one(prop).get("type") == "title":
            return _texts(one(prop).get("title"))
    return ""


def _shown(found: Mapping[str, Any]) -> str:
    """A choice as a person and the agent tell it from the rest: its title, its link and its
    id (two tables of one database share the database's link)."""
    title = _vendor.plain(title_of(found) or UNTITLED, (), 120)
    link = found.get("url")
    named = api.compact(found.get("id"))
    return f'"{title}" ({link}, id {named})' if link else f'"{title}" (id {named})'


async def _search(use: api.Call, query: str, kind: str) -> tuple[list[dict[str, Any]], bool]:
    """Every result for `query` of one kind, not trashed, up to `SEARCH_PAGES` pages; and
    whether Notion had more."""
    body: dict[str, object] = {
        "query": query,
        "page_size": api.PAGE,
        "filter": {"property": "object", "value": SEARCHED[kind]},
    }
    found: dict[str, dict[str, Any]] = {}
    for _ in range(SEARCH_PAGES):
        data = await api.read(use, "POST", "/v1/search", body=body, write=False)
        for x in objects(data.get("results")):
            if not x.get("in_trash") and not x.get("archived"):
                found.setdefault(str(x.get("id")), x)
        cursor = data.get("next_cursor")
        if data.get("has_more") is not True or not isinstance(cursor, str) or not cursor:
            return list(found.values()), False
        body["start_cursor"] = cursor
    return list(found.values()), True


async def named(use: api.Call, given: str, kind: Kind) -> tuple[str, str | None]:
    """The id of the page or table `given` names, and the title it matched (None for an id
    or a link, used as it is)."""
    found_id = api.normalize(given)
    if found_id is not None:
        return found_id, None
    word = WORD[kind]
    if not given.strip():
        raise ToolError(f"Name the {word}: its title, its link or its id. Nothing was read.")
    results, cut = await _search(use, given.strip(), kind)
    exact = [x for x in results if _fold(title_of(x)) == _fold(given)]
    if len(exact) > 1:
        raise ToolError(
            _host.refusal(
                f'Notion has more than one {word} called "{_vendor.plain(given, (), 120)}": '
                + "; ".join(_shown(x) for x in exact[:NEAR])
                + ". Nothing was read.",
                agent="ask the person which one, and pass its link or id instead.",
            )
        )
    if exact and cut:
        raise ToolError(
            _host.refusal(
                f"Notion's search found too much to tell whether only one {word} is called "
                f'"{_vendor.plain(given, (), 120)}". Nothing was read.',
                agent=f"pass the {word}'s link or id instead.",
            )
        )
    if exact:
        return api.compact(exact[0].get("id")), title_of(exact[0])
    near = "; ".join(_shown(x) for x in results[:NEAR])
    raise ToolError(
        _host.refusal(
            f"No Notion {word} shared with Daimon's integration is called "
            f'"{_vendor.plain(given, (), 120)}". Nothing was read.'
            + (f" Some near it: {near}." if near else ""),
            agent=f"pass the {word}'s whole title as Notion shows it, or its link.",
        )
    )


async def _table(use: api.Call, table_id: str) -> dict[str, Any]:
    """The data source for a table's id: its own, or its database's when it has one."""
    found = await api.call(use, "GET", api.path("data_sources", table_id), missing=True)
    if found is not None:
        return found
    database = await api.read(use, "GET", api.path("databases", table_id))
    sources = objects(database.get("data_sources"))
    if len(sources) != 1:
        listed = "; ".join(
            f'"{_vendor.plain(s.get("name") or UNTITLED, (), 120)}" ({api.compact(s.get("id"))})'
            for s in sources
        )
        raise ToolError(
            _host.refusal(
                f"That Notion database holds {len(sources)} tables"
                + (f": {listed}" if listed else "")
                + ". Nothing was read.",
                agent="pass the id of the one meant as table.",
            )
        )
    return await api.read(use, "GET", api.path("data_sources", api.compact(sources[0].get("id"))))


def _named_columns(where: object) -> list[str]:
    """Every column a Notion filter or sort names, compound ones included."""
    if isinstance(where, list):
        return [c for x in cast(list[object], where) for c in _named_columns(x)]
    if not isinstance(where, dict):
        return []
    found = cast(dict[str, object], where)
    own = [str(found["property"])] if "property" in found else []
    return own + [c for k in ("and", "or") for c in _named_columns(found.get(k))]


def _block_text(block: Mapping[str, Any]) -> str:
    """A block's words: a to-do with whether it is done, never a hosted file's address."""
    kind = str(block.get("type", ""))
    data = one(block.get(kind))
    if kind in ("child_page", "child_database"):
        return str(data.get("title", ""))
    if kind == "to_do":
        return ("[x] " if data.get("checked") else "[ ] ") + _texts(data.get("rich_text"))
    if kind == "equation":
        return str(data.get("expression", ""))
    if data.get("rich_text"):
        return _texts(data.get("rich_text"))
    return str(
        data.get("url") or one(data.get("external")).get("url") or _texts(data.get("caption"))
    )


def _ordered(schema: Mapping[str, Any]) -> list[str]:
    """A table's columns, its title column first."""
    names = list(schema)
    return sorted(names, key=lambda n: one(schema[n]).get("type") != "title")


def _info(name: str, column: Mapping[str, Any], names: Sequence[str]) -> ColumnInfo:
    kind = str(column.get("type", ""))
    choices = values.options(column) if kind in ("select", "multi_select", "status") else None
    return ColumnInfo(
        column=name,
        kind=kind,
        choices=choices[:50] if choices else None,
        cannot_change=values.cannot_change(name, column, names),
    )


def _table_of(row: Mapping[str, Any]) -> str:
    """The id of the table `row` is in; refused for a page that isn't a row, or one in the
    trash."""
    parent = one(row.get("parent"))
    source_id = api.compact(parent.get("data_source_id"))
    if parent.get("type") != "data_source_id" or not source_id:
        raise ToolError(
            _host.refusal(
                "That Notion page isn't a row of a table, so nothing was done.",
                agent="pass a row_id from notion_rows.",
            )
        )
    if row.get("in_trash") or row.get("archived"):
        raise ToolError("That row is in Notion's trash, so nothing was done.")
    return source_id


async def _live_table(
    use: api.Call,
    source_id: str,
    nothing: str,
    *,
    check: str = api.CHECK,
    database: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """The table `source_id`, read now, for a write to its rows: refused, with `nothing`
    ("nothing was done"), when the table's own trash flag or its database's is set. Notion
    keeps the two flags apart. `database` is the table's database when already read."""
    source = await api.read(use, "GET", api.path("data_sources", source_id), check=check)
    if database is None:
        database_id = api.compact(one(source.get("parent")).get("database_id"))
        if not database_id:
            raise ToolError(_vendor.unreadable(api.NAME, False, check))
        database = await api.read(use, "GET", api.path("databases", database_id), check=check)
    for found in (database, source):
        if found.get("in_trash") or found.get("archived"):
            raise ToolError(f"That table is in Notion's trash, so {nothing}.")
    return source


async def _same_workspace(use: api.Call, given: str, again: str) -> None:
    """The account check: the saved key is for the Notion workspace the card shows."""
    if await api.workspace(use) != given:
        raise ToolError(
            _host.refusal(
                "Daimon's Notion key is for another Notion workspace than the one the "
                "request showed, so nothing was done.",
                agent=again,
            )
        )


def _same_title(wanted: str, now: str, what: str, again: str) -> None:
    """`now`, a title in Notion, is the one the card shows, and shows exactly."""
    if not faithful(now):
        raise ToolError(
            _host.refusal(
                f"The {what} in Notion has spacing or characters a card can't show exactly, "
                "so nothing was done. Correcting it in Notion fixes this.",
                agent=CANNOT_CHANGE_AGENT,
            )
        )
    if now != wanted:
        raise ToolError(
            _host.refusal(
                f"The {what} in Notion isn't the one the request showed, so nothing was done. "
                "It may have changed since.",
                agent=again,
            )
        )


def _column(schema: Mapping[str, Any], name: str, names: Sequence[str]) -> dict[str, Any]:
    """The column `name` of a table, one a write may set."""
    column = schema.get(name)
    if not isinstance(column, dict):
        raise ToolError(
            _host.refusal(
                f'The table has no column called "{_vendor.plain(name, (), 120)}", so nothing '
                "was done.",
                agent="take each column's name from notion_rows, and ask again.",
            )
        )
    found = cast(dict[str, Any], column)
    if (why := values.cannot_change(name, found, names)) is not None:
        raise ToolError(_host.refusal(f"{why} Nothing was done.", agent=CANNOT_CHANGE_AGENT))
    return found


def _rich(text: str) -> list[JsonValue]:
    return [{"type": "text", "text": {"content": text}}]


def blocks(lines: str) -> list[dict[str, JsonValue]]:
    """The blocks an addition sends for `lines`, each line as its card shows it
    (`listed_items`): a to-do for a line that starts as one (`TO_DO`), else a paragraph."""
    items = listed_items(lines, "\n")
    if not 1 <= len(items) <= MOST_LINES:
        raise ToolError(f"Add 1 to {MOST_LINES} lines at once. Nothing was added.")
    out: list[dict[str, JsonValue]] = []
    for item in items:
        if item in (m.strip() for m in TO_DO):  # a box alone, its space trimmed as listed
            raise ToolError("A to-do needs words after its box. Nothing was added.")
        mark = next((m for m in TO_DO if item.startswith(m)), None)
        text = item.removeprefix(mark) if mark else item
        if not text.strip():
            raise ToolError("A to-do needs words after its box. Nothing was added.")
        if len(text) > values.TEXT_MOST:
            raise ToolError(
                f"Notion keeps at most {values.TEXT_MOST} characters in a line. Nothing was added."
            )
        if mark is None:
            out.append({"type": "paragraph", "paragraph": {"rich_text": _rich(text)}})
        else:
            done: dict[str, JsonValue] = {"rich_text": _rich(text), "checked": TO_DO[mark]}
            out.append({"type": "to_do", "to_do": done})
    return out


def register(mcp: FastMCP, runtime: McpRuntime) -> None:
    @mcp.tool(annotations=_host.tool_annotations("notion_find"))
    async def notion_find(  # pyright: ignore[reportUnusedFunction]
        ctx: Context,
        query: Annotated[
            str | None,
            Field(max_length=QUERY, description="Words to look for in titles; none lists them."),
        ] = None,
        kind: Annotated[Kind | None, Field(description="Only pages, or only tables.")] = None,
        limit: Annotated[int, Field(ge=1, le=100, description="Results to return, 1-100.")] = 20,
        cursor: Annotated[
            str | None, Field(max_length=200, description="next_cursor from the answer before.")
        ] = None,
    ) -> NotionFound:
        """Find Notion pages and tables shared with Daimon's integration, by words in their
        titles, newest first. Each row is an id, whether it is a page or a table, its title
        and its link. For you, not to pass on: notion_page and notion_rows take a title, so
        call this only to see what exists; for what was said or decided, search the history
        instead. For more, call again with cursor set to next_cursor."""
        given = {"query": query, "kind": kind, "limit": limit, "cursor": cursor}
        use = api.Call(runtime, await _host.begin(runtime, ctx, NOTION, "notion_find", given))
        body: dict[str, object] = {
            "page_size": limit,
            "sort": {"direction": "descending", "timestamp": "last_edited_time"},
            **({"query": query} if query else {}),
            **({"start_cursor": cursor} if cursor else {}),
            **({"filter": {"property": "object", "value": SEARCHED[kind]}} if kind else {}),
        }
        data = await api.read(use, "POST", "/v1/search", body=body, write=False)
        found = [
            x for x in objects(data.get("results"))
            if not x.get("in_trash") and not x.get("archived")
        ]  # fmt: skip
        rows: list[list[JsonValue]] = [
            [api.compact(x.get("id")),
             "Table" if x.get("object") == "data_source" else "Page",
             title_of(x) or UNTITLED, str(x.get("url") or "")]
            for x in found
        ]  # fmt: skip
        more = data.get("next_cursor") if data.get("has_more") is True else None
        return NotionFound(
            title="Notion pages and tables",
            columns=["id", "Type", "Title", "Link"],
            rows=rows,
            next_cursor=more if isinstance(more, str) and more else None,
            note=None if rows else NOTHING_FOUND,
        )

    @mcp.tool(annotations=_host.tool_annotations("notion_page"))
    async def notion_page(  # pyright: ignore[reportUnusedFunction]
        ctx: Context,
        page: Annotated[
            str, Field(max_length=QUERY, description="The page: its title, its link or its id.")
        ],
    ) -> NotionPage:
        """Read a Notion page shared with Daimon's integration: its title, its link and its
        top-level blocks, each with its id, its kind and its words; a to-do shows whether it
        is done, and a child page or table its title. At most 300 blocks. Give the page by
        its title, link or id: a title several pages share is answered with their links.
        For you, not to pass on: notion_add takes the Notion workspace, the page's title
        and page_id exactly as shown here."""
        given = {"page": page}
        use = api.Call(runtime, await _host.begin(runtime, ctx, NOTION, "notion_page", given))
        page_id, _ = await named(use, page, "page")
        found = await api.read(use, "GET", api.path("pages", page_id))
        blocks, cut = await api.listed(
            use, api.path("blocks", page_id, "/children"), most=MOST_BLOCKS
        )
        rows: list[list[JsonValue]] = [
            [api.compact(b.get("id")), str(b.get("type", "")), _block_text(b)] for b in blocks
        ]
        notes = [
            n for n, why in (
                (f"Only the first {MOST_BLOCKS} blocks are shown.", cut),
                ("This page is in Notion's trash.", bool(found.get("in_trash"))),
            ) if why
        ]  # fmt: skip
        return NotionPage(
            title=title_of(found) or UNTITLED,
            columns=["block_id", "Type", "Text"],
            rows=rows,
            page_id=page_id,
            link=str(found.get("url") or ""),
            workspace=await api.workspace(use),
            note=" ".join(notes) or None,
        )

    @mcp.tool(annotations=_host.tool_annotations("notion_rows"))
    async def notion_rows(  # pyright: ignore[reportUnusedFunction]
        ctx: Context,
        table_name: Annotated[
            str, Field(max_length=QUERY, description="The table: its title, its link or its id.")
        ],
        filter: Annotated[
            dict[str, JsonValue] | None,
            Field(
                description='A Notion filter, with column names, as {"property": "Status", '
                '"status": {"equals": "Done"}}.'
            ),
        ] = None,
        sorts: Annotated[
            list[dict[str, JsonValue]] | None,
            Field(description='Notion sorts, as [{"property": "Due", "direction": "ascending"}].'),
        ] = None,
        columns: Annotated[
            list[str] | None,
            Field(description="Only these columns, by name; at most 25. None shows them all."),
        ] = None,
        limit: Annotated[int, Field(ge=1, le=100, description="Rows to return, 1-100.")] = 25,
        cursor: Annotated[
            str | None, Field(max_length=200, description="next_cursor from the answer before.")
        ] = None,
    ) -> NotionRows:
        """Read the rows of a Notion table shared with Daimon's integration, filtered and
        sorted by its columns. Each row is its id, then its values under the columns' names:
        a choice by its name, several as a list, a checkbox as Yes or No, a date as
        YYYY-MM-DD. For you, not to pass on: `fields` gives each column's kind and choices;
        notion_change takes the Notion workspace, the table's title, a row's id, its first value
        (its title) and each column's name and value exactly as shown here; notion_add_row
        takes the Notion workspace, the table's title, database_id and each column's name the
        same way. A column with
        cannot_change can't be changed: tell the person that sentence instead of asking for
        the change. For more, call again with cursor set to next_cursor."""
        given = {"table_name": table_name, "filter": filter, "sorts": sorts, "columns": columns,
                 "limit": limit, "cursor": cursor}  # fmt: skip
        use = api.Call(runtime, await _host.begin(runtime, ctx, NOTION, "notion_rows", given))
        if len(columns or []) > MAX_COLUMNS:
            raise ToolError(f"Ask for at most {MAX_COLUMNS} columns. Nothing was read.")
        table_id, _ = await named(use, table_name, "table")
        source = await _table(use, table_id)
        schema = one(source.get("properties"))
        names = _ordered(schema)
        asked = [*_named_columns(filter), *_named_columns(sorts), *(columns or [])]
        if unknown := [c for c in asked if c not in schema]:
            raise ToolError(
                _host.refusal(
                    f'The table has no column called "{_vendor.plain(unknown[0], (), 120)}". '
                    "Nothing was read.",
                    agent="use these column names exactly: " + ", ".join(names) + ".",
                )
            )
        shown = [n for n in names if columns is None or n in columns]
        body: dict[str, object] = {
            "page_size": limit,
            **({"filter": filter} if filter else {}),
            **({"sorts": sorts} if sorts else {}),
            **({"start_cursor": cursor} if cursor else {}),
        }
        source_id = api.compact(source.get("id"))
        data = await api.read(
            use, "POST", api.path("data_sources", source_id, "/query"), body=body, write=False
        )
        rows: list[list[JsonValue]] = []
        for row in objects(data.get("results")):
            props = one(row.get("properties"))
            rows.append([
                api.compact(row.get("id")),
                *(values.cell(values.read_as(one(schema[n]), one(props.get(n)))[0])
                  for n in shown),
            ])  # fmt: skip
        more = data.get("next_cursor") if data.get("has_more") is True else None
        return NotionRows(
            title=title_of(source) or UNTITLED,
            columns=["row_id", *shown],
            rows=rows,
            workspace=await api.workspace(use),
            table_id=source_id,
            database_id=api.compact(one(source.get("parent")).get("database_id")),
            fields=[_info(n, one(schema[n]), names) for n in shown],
            next_cursor=more if isinstance(more, str) and more else None,
            note="Notion has more rows than these." if more else None,
        )

    @mcp.tool(
        annotations=_host.tool_annotations("notion_change"),
        description=_host.write_description(
            "Change values of one row of a Notion table, as Daimon's Notion integration. Each "
            "change waits for a person's approval first, and its card shows the Notion "
            "workspace, the table, the row with a link to it and, under each column's name, "
            "its value now and the new one, exactly as sent. Just before sending, it reads "
            "the row again and sends nothing if any of them isn't exactly what Notion has; "
            "an edit made in Notion in that same instant can still be overwritten. It can "
            "start automations set on the table in Notion. A value with a line break can't "
            "be shown on the "
            "card, so it can't be set here, and text with formatting, a link or a mention can "
            "be changed only in Notion.",
            "Take the Notion workspace, the table's title, the row's id, its title and each "
            "column's "
            "name and value now from notion_rows, exactly as shown there, a value now of "
            "several choices as the list shown. Never ask for a column whose cannot_change is "
            "set: tell the person that sentence. After an error that says Daimon can't tell "
            "whether it was done, look with notion_rows before anything else and never send "
            "the change again before you have looked.",
        ),
    )
    async def notion_change(  # pyright: ignore[reportUnusedFunction]
        ctx: Context,
        workspace_name: Annotated[
            str, Field(description="The Notion workspace, exactly as notion_rows names it.")
        ],
        table_name: Annotated[
            str, Field(description="The table's title, exactly as notion_rows shows it.")
        ],
        row_id: Annotated[str, Field(description="The row's id, from notion_rows.")],
        row_name: Annotated[
            str, Field(description="The row's title, its first value in notion_rows, exactly.")
        ],
        changes: Annotated[list[Change], Field(description="The values to change, 1-10.")],
    ) -> NotionDone:
        given = {"workspace_name": workspace_name, "table_name": table_name, "row_id": row_id,
                 "row_name": row_name, "changes": [c.model_dump() for c in changes]}  # fmt: skip
        use = api.Call(runtime, await _host.begin(runtime, ctx, NOTION, "notion_change", given))
        address = api.path("pages", row_id)
        if not 1 <= len(changes) <= MAX_CHANGES:
            raise ToolError(f"Change 1 to {MAX_CHANGES} values at once. Nothing was done.")
        if len({c.column for c in changes}) != len(changes):
            raise ToolError("Each column can change only once in one request. Nothing was done.")
        await _same_workspace(use, workspace_name, AGAIN_ROWS)
        source_id = _table_of(await api.read(use, "GET", address))
        source = await _live_table(use, source_id, "nothing was done")
        schema = one(source.get("properties"))
        names = list(schema)
        # The row is read last, and nothing but the key's recheck (`api.call`) comes between
        # comparing it and sending: Notion has no write that applies only if a value is
        # still the one read, so this check can't stop an edit made in that instant.
        row = await api.read(use, "GET", address)
        if _table_of(row) != source_id:
            raise ToolError(
                _host.refusal(
                    "That row moved to another table while this ran, so nothing was done.",
                    agent="read the table again with notion_rows and ask again.",
                )
            )
        _same_title(table_name, title_of(source), "table's title", AGAIN_ROWS)
        _same_title(row_name, title_of(row), "row's title", AGAIN_ROWS)
        props = one(row.get("properties"))
        sent: dict[str, JsonValue] = {}
        for c in changes:
            col = _column(schema, c.column, names)
            now, exactly = values.read_as(col, one(props.get(c.column)))
            if not exactly:
                raise ToolError(
                    _host.refusal(
                        f"Daimon can't show what {c.column} is now exactly as Notion has it, "
                        "so nothing was done. It can be changed in Notion itself.",
                        agent=CANNOT_CHANGE_AGENT,
                    )
                )
            given_now = [] if isinstance(now, list) and c.now == "" else c.now
            if now != given_now:
                raise ToolError(
                    _host.refusal(
                        f"{c.column} isn't what the request showed it is now, so nothing was "
                        "done. It may have changed since.",
                        agent="read the row again with notion_rows, pass each value now "
                        "exactly as shown, and ask again.",
                    )
                )
            sent[c.column] = values.property_value(col, values.stored(c.column, col, c.new))
        done = await api.read(use, "PATCH", address, body={"properties": sent})
        if api.compact(done.get("id")) != row_id:
            raise ToolError(
                _host.refusal(
                    "Notion answered about a different row, so Daimon can't tell whether the "
                    "change was saved.",
                    agent=api.CHECK,
                )
            )
        return NotionDone(done="The change was saved in Notion.", row_id=row_id)

    @mcp.tool(
        annotations=_host.tool_annotations("notion_add"),
        description=_host.write_description(
            "Add lines to the end of a Notion page, as Daimon's Notion integration: each a "
            "paragraph, or a to-do when it starts with [ ] (or [x] for one already done), as "
            "the page reads back. Nothing already on the page changes. It waits for a "
            "person's approval first, and its card shows the Notion workspace, the page with "
            "a link to it and each line exactly as it is added. Daimon can't remove lines it "
            f"added; they can be deleted in Notion. At most {MOST_LINES} lines at once.",
            "Take the Notion workspace, the page's title and page_id from notion_page, exactly "
            "as shown there, and put each line on its own line of lines_to_add. The card "
            "shows every line whole and can't show a long addition, so add a long text in "
            "parts. After an "
            "error that "
            "says Daimon can't tell whether it was done, look with notion_page before "
            "anything else and never add the lines again before you have looked.",
        ),
    )
    async def notion_add(  # pyright: ignore[reportUnusedFunction]
        ctx: Context,
        workspace_name: Annotated[
            str, Field(description="The Notion workspace, exactly as notion_page names it.")
        ],
        page_name: Annotated[
            str, Field(description="The page's title, exactly as notion_page shows it.")
        ],
        page_id: Annotated[str, Field(description="The page's id, from notion_page.")],
        lines_to_add: Annotated[
            str,
            Field(
                max_length=MOST_LINES * (values.TEXT_MOST + 8),
                description=f"The lines to add, 1-{MOST_LINES}, one a line: a line that "
                "starts with [ ] is a to-do, [x] a done one, any other a paragraph.",
            ),
        ],
    ) -> NotionAdded:
        given = {"workspace_name": workspace_name, "page_name": page_name, "page_id": page_id,
                 "lines_to_add": lines_to_add}  # fmt: skip
        use = api.Call(runtime, await _host.begin(runtime, ctx, NOTION, "notion_add", given))
        address = api.path("blocks", page_id, "/children")
        children = blocks(lines_to_add)
        await _same_workspace(use, workspace_name, AGAIN_PAGE)
        page = await api.read(use, "GET", api.path("pages", page_id), check=api.PAGE_CHECK)
        if page.get("in_trash") or page.get("archived"):
            raise ToolError("That page is in Notion's trash, so nothing was added.")
        _same_title(page_name, title_of(page), "page's title", AGAIN_PAGE)
        done = await api.read(
            use, "PATCH", address, body={"children": children}, check=api.PAGE_CHECK
        )
        added = [b.get("type") for b in objects(done.get("results"))]
        if added != [c["type"] for c in children]:
            raise ToolError(
                _host.refusal(
                    "Notion's answer doesn't show the lines that were sent, so Daimon can't "
                    "tell whether they were added.",
                    agent=api.PAGE_CHECK,
                )
            )
        n = len(children)
        return NotionAdded(
            done=f"{n} line{'s were' if n != 1 else ' was'} added at the end of the page in "
            "Notion.",
            page_id=page_id,
        )

    @mcp.tool(
        annotations=_host.tool_annotations("notion_add_row"),
        description=_host.write_description(
            "Add a row to a Notion table, as Daimon's Notion integration, with its title. It "
            "waits for a person's approval first, and its card shows the Notion workspace, the "
            "table with a link to it and, under each column's name, the value exactly as "
            "sent. Only a table whose database holds one table, and only columns a change can "
            "set. A new row can start automations set on the table in Notion. Daimon can't "
            "remove a row it added; it can be deleted in Notion. At most "
            f"{MAX_CHANGES} values, including its title.",
            "Take the Notion workspace, the table's title, database_id and each column's name "
            "from notion_rows, exactly as shown there; leave out a column to leave it blank. "
            "Never ask for a column whose cannot_change is set: tell the person that "
            "sentence. After an error that says Daimon can't tell whether it was done, look "
            "with notion_rows before anything else and never add the row again before you "
            "have looked.",
        ),
    )
    async def notion_add_row(  # pyright: ignore[reportUnusedFunction]
        ctx: Context,
        workspace_name: Annotated[
            str, Field(description="The Notion workspace, exactly as notion_rows names it.")
        ],
        table_name: Annotated[
            str, Field(description="The table's title, exactly as notion_rows shows it.")
        ],
        database_id: Annotated[
            str, Field(description="The table's database_id, from notion_rows.")
        ],
        new_values: Annotated[
            list[NewValue],
            Field(description=f"The new row's values, 1-{MAX_CHANGES}, including its title."),
        ],
    ) -> NotionDone:
        given = {"workspace_name": workspace_name, "table_name": table_name,
                 "database_id": database_id,
                 "new_values": [v.model_dump() for v in new_values]}  # fmt: skip
        use = api.Call(runtime, await _host.begin(runtime, ctx, NOTION, "notion_add_row", given))
        address = api.path("databases", database_id)
        if not 1 <= len(new_values) <= MAX_CHANGES:
            raise ToolError(
                f"Give 1 to {MAX_CHANGES} values, including the title. Nothing was added."
            )
        if len({v.column for v in new_values}) != len(new_values):
            raise ToolError("Give each column once. Nothing was added.")
        if any(v.new in ("", []) for v in new_values):
            raise ToolError(
                _host.refusal(
                    "A value of the new row is blank. Nothing was added.",
                    agent="leave out a column to leave it blank.",
                )
            )
        await _same_workspace(use, workspace_name, AGAIN_ROWS)
        database = await api.read(use, "GET", address, check=api.ROWS_CHECK)
        sources = objects(database.get("data_sources"))
        if len(sources) != 1:
            raise ToolError(
                _host.refusal(
                    f"That Notion database holds {len(sources)} tables, and Daimon adds rows "
                    "only to a database that holds one, so nothing was added. The row can be "
                    "added in Notion.",
                    agent=CANNOT_CHANGE_AGENT,
                )
            )
        source_id = api.compact(sources[0].get("id"))
        source = await _live_table(
            use, source_id, "nothing was added", check=api.ROWS_CHECK, database=database
        )
        _same_title(table_name, title_of(source), "table's title", AGAIN_ROWS)
        schema = one(source.get("properties"))
        names = list(schema)
        title = next((n for n in names if one(schema[n]).get("type") == "title"), None)
        if title not in {v.column for v in new_values}:
            raise ToolError(
                _host.refusal(
                    "A new row needs its title, so a person can find it. Nothing was added.",
                    agent=f"give a value for {title or 'the title column'}.",
                )
            )
        sent: dict[str, JsonValue] = {}
        for v in new_values:
            col = _column(schema, v.column, names)
            sent[v.column] = values.property_value(col, values.stored(v.column, col, v.new))
        parent: dict[str, JsonValue] = {"type": "data_source_id", "data_source_id": source_id}
        made = await api.read(
            use, "POST", "/v1/pages", body={"parent": parent, "properties": sent},
            check=api.ROWS_CHECK,
        )  # fmt: skip
        row_id = api.compact(made.get("id"))
        if not row_id or api.compact(one(made.get("parent")).get("data_source_id")) != source_id:
            raise ToolError(
                _host.refusal(
                    "Notion's answer doesn't show the new row in that table, so Daimon can't "
                    "tell whether it was added.",
                    agent=api.ROWS_CHECK,
                )
            )
        return NotionDone(done="The row was added in Notion.", row_id=row_id)


__all__ = [
    "NOTION",
    "NotionAdded",
    "NotionDone",
    "NotionFound",
    "NotionPage",
    "NotionRows",
    "blocks",
    "named",
    "register",
]
