"""The line a person confirms names everything that decides the change, or there is no line."""

import json

import pytest
from daimon.core.company_data_line import LINE_CHARS, WHOLE_CHARS, NotShowable, change_words
from daimon.core.config import DoorCard


def _words(fields, arguments, *, question="Change this entry?", **given):
    card = DoorCard(
        question=question, button="Yes", done="Saved.", private=False, fields=tuple(fields.items())
    )
    return change_words(card, json.dumps(arguments), **{"permanent": False, **given})


ENTRY = {
    "team": "Team",
    "was.description": "Description now",
    "was.start": "Start now",
    "was.project": "Project now",
    "was.tags[]": "Tags now {n}",
    "description": "New description",
    "time_entry_id": "Time entry ID",
}
EDIT = {
    "team": "Research",
    "time_entry_id": 4127,
    "description": "Client call, Acme",
    "was": {"description": "Client call", "start": "2026-12-22T09:00:00Z", "project": "P" * 70},
}
MANY = {
    "team": "Team",
    "project": "New project",
    "entries[].description": "Entry {n}",
    "entries[].start": "Entry {n} start",
}


def _many(count):
    entries = [{"description": f"Call {n}", "start": f"2026-12-{n:02}"} for n in range(count)]
    return {"team": "Research", "project": "Alpha", "entries": entries}


def test_the_line_keeps_the_entry_s_own_labels_and_order() -> None:
    said = _words(ENTRY, EDIT)
    assert said.change == (
        "Change this entry. Team: [Research]. Description now: [Client call]. "
        f"Start now: [2026-12-22T09:00:00Z]. Project now: [{'P' * 70}]. "
        "New description: [Client call, Acme]. Time entry ID: 4127."
    )
    assert said.details is None


def test_the_head_says_what_cannot_be_undone_what_was_tried_and_where() -> None:
    fields, given = {"id": "ID"}, {"permanent": True, "workspace": "Acme", "before": "Again. "}
    assert _words(fields, {"id": 1}, **given).change == (
        "Again. Change this entry. This can't be undone. Workspace: [Acme]. ID: 1."
    )
    said = _words(fields, {"id": 1}, question="Share it, though it can't be undone?", **given)
    assert said.change.count("can't be undone") == 1


def test_a_long_list_is_counted_in_entries_and_whole_in_details() -> None:
    said = _words(MANY, _many(20))
    assert said.change == (
        "Change this entry. Team: [Research]. New project: [Alpha]. "
        "Entry 1 to 20: 20 entries, all in details."
    )
    assert said.details is not None
    assert all(f"Entry {n}: [Call {n - 1}]" in said.details for n in range(1, 21))


def test_a_bulk_change_takes_fifty_entries_at_most() -> None:
    assert "50 entries" in _words(MANY, _many(50)).change
    with pytest.raises(NotShowable, match="Split this into changes of 50 or fewer"):
        _words(MANY, _many(51))


def test_old_values_nobody_changes_go_first_but_the_entry_stays_named() -> None:
    old = {f"was.x{n}": f"Old {'abcdef'[n]}" for n in range(6)}
    fields = ENTRY | old | {"was.title": "Title now"}
    was = EDIT["was"] | {f"x{n}": "o" * 60 for n in range(6)} | {"title": "Team call"}
    said = _words(fields, EDIT | {"was": was})
    assert "Other old values are in details." in said.change and "Old b" not in said.change
    assert "Title now: [Team call]" in said.change, "an event or a task is known by its title"
    for pinned in ("Research", "Client call]", "09:00", "Client call, Acme", "4127"):
        assert pinned in said.change
    assert said.details is not None and "Old f" in said.details


def test_a_long_or_broken_text_is_marked_and_whole_in_details() -> None:
    for text in ("w" * 81, "one\ntwo"):
        said = _words({"text": "Text"}, {"text": text})
        assert f"Text: {len(text)} characters, starts [" in said.change
        assert "\n" not in said.change and said.details == f"Text: [{text}]"


def test_a_workspace_name_on_two_lines_is_whole_in_details() -> None:
    said = _words({"id": "ID"}, {"id": 1}, workspace="Two\nlines")
    assert said.details is not None and "Workspace: [Two\nlines]" in said.details


def test_a_long_workspace_name_is_whole_in_details() -> None:
    said = _words({"id": "ID"}, {"id": 1}, workspace="W" * 90)
    assert "90 characters" in said.change
    assert said.details == f"Workspace: [{'W' * 90}]\nID: 1"


def test_no_value_passes_for_another_field_or_for_nothing() -> None:
    said = _words({"a": "A", "b": "B"}, {"a": "x]. B: [y", "b": None})
    assert said.change == "Change this entry. A: [x\\]. B: \\[y]. B: null."
    shown = {_words({"a": "A", "a[]": "Item {n}"}, {"a": v}).change for v in (None, "", "none", [])}
    assert len(shown) == 4


@pytest.mark.parametrize("arguments", [{"a": "x\u3164y"}, {"a": 1, "other": 2}, {"a": "e\u0301"}])
def test_what_cannot_be_shown_exactly_is_refused(arguments) -> None:
    with pytest.raises(NotShowable):
        _words({"a": "A"}, arguments)


def test_what_stays_too_long_is_refused_and_never_cut() -> None:
    many = {f"a{n}": f"Label {letter * 2}" for n, letter in enumerate("abcdefghjkmn")}
    with pytest.raises(NotShowable, match="too long"):
        _words(many, {name: "v" * 70 for name in many})
    with pytest.raises(NotShowable, match="too long"):
        _words({"text": "Text"}, {"text": "w" * WHOLE_CHARS})
    said = _words({"text": "Text"}, {"text": "w" * (WHOLE_CHARS - 200)})
    assert len(said.change) <= LINE_CHARS


_TEAM = {"team": "Team whose connection is used"}
_ACCESS = "Access (a reader can only view, a writer can edit)"
_DRIVE = {"file_name": "File", "file": "Link or file ID"}
_POST = {"page_name": "Company page", "post_urn": "Post ID"}
_LOG = {"project": "Project", "task": "Task (blank means none)", "description": "Description"}
_LONG = "A long name for an example document or project " * 2
_ENTRIES = [{"description": "Call", "start": "09:00", "time_entry_id": n} for n in range(1, 51)]


# The approved argument paths and labels cover each kind of change. All values are invented.
@pytest.mark.parametrize(
    ("fields", "arguments", "facts"),
    [
        pytest.param(
            {
                "url": "Sends people to",
                "short_name": "Short name",
                "domain": "Short domain",
                "tag_names": "Tags",
                "comments": "Note",
                "utm_source": "Tracking source",
                "utm_medium": "Tracking medium",
                "utm_campaign": "Tracking campaign",
                "utm_term": "Tracking term",
                "utm_content": "Tracking content",
            },
            {"url": "https://example.org", "short_name": _LONG, "utm_content": None},
            ("Sends people to: [https://example.org]", "Short name: [", "Tracking content: null"),
            id="dub_create",
        ),
        pytest.param(
            _DRIVE
            | {
                "people": "People at the company",
                "people[]": "Named people at the company {n}",
                "everyone_at": "Domains where everyone gets access",
                "everyone_at[]": "Whole domains given access {n}",
                "role": _ACCESS,
            },
            {
                "file_name": _LONG,
                "file": "example-file",
                "people": ["rae@example.org"],
                "everyone_at": None,
                "role": "reader",
            },
            (
                "File: [",
                "Link or file ID: [example-file]",
                "Named people at the company 1: [rae@example.org]",
                "Domains where everyone gets access: null",
                f"{_ACCESS}: [reader]",
            ),
            id="google_drive_share",
        ),
        pytest.param(
            _DRIVE | {"people[]": "People outside the company {n}", "role": _ACCESS},
            {
                "file_name": _LONG,
                "file": "example-file",
                "people": ["rae@example.org"],
                "role": "writer",
            },
            (
                "File: [",
                "Link or file ID: [example-file]",
                "People outside the company 1: [rae@example.org]",
                f"{_ACCESS}: [writer]",
            ),
            id="google_drive_share_outside",
        ),
        pytest.param(
            {
                "record_name": "Record",
                "record_id": "Record ID",
                "object_type": "Kind of record",
                "changes[]": "Details of change {n}",
                "changes[].label": "Field {n}",
                "changes[].field": "Field {n} as HubSpot names it",
                "changes[].now": "Field {n} now",
                "changes[].now[]": "Field {n} now, as a list",
                "changes[].new": "Field {n} changes to",
                "changes[].new[]": "Field {n} changes to this full list",
            },
            {
                "record_name": _LONG,
                "record_id": 41,
                "object_type": "company",
                "changes": [
                    {"label": "Industry", "field": "industry", "now": None, "new": ["Travel"]}
                ],
            },
            (
                "Record: [",
                "Record ID: 41",
                "Kind of record: [company]",
                "Field 1: [Industry]",
                "Field 1 as HubSpot names it: [industry]",
                "Field 1 now: null",
                "Field 1 changes to this full list: [Travel]",
            ),
            id="hubspot_change",
        ),
        pytest.param(
            {
                "page_name": "Company page",
                "commentary": "Post text",
                "visibility": "Who can see it (PUBLIC means anyone)",
                "article_url": "Link",
                "article_title": "Link title",
                "article_description": "Link description",
            },
            {
                "page_name": _LONG,
                "commentary": "News",
                "visibility": "PUBLIC",
                "article_url": "https://example.org",
                "article_title": "Example",
                "article_description": None,
            },
            (
                "Company page: [",
                "Post text: [News]",
                "Who can see it (PUBLIC means anyone): [PUBLIC]",
                "Link: [https://example.org]",
                "Link title: [Example]",
                "Link description: null",
            ),
            id="linkedin_create",
        ),
        pytest.param(
            _POST | {"current_text": "Text of the post to delete"},
            {"page_name": _LONG, "post_urn": "post-21", "current_text": "News"},
            ("Company page: [", "Post ID: [post-21]", "Text of the post to delete: [News]"),
            id="linkedin_delete",
        ),
        pytest.param(
            _POST | {"current_text": "Current post text", "commentary": "New post text"},
            {
                "page_name": _LONG,
                "post_urn": "post-21",
                "current_text": "News",
                "commentary": "Correction",
            },
            (
                "Company page: [",
                "Post ID: [post-21]",
                "Current post text: [News]",
                "New post text: [Correction]",
            ),
            id="linkedin_update",
        ),
        pytest.param(
            {
                "page_name": "Page",
                "page_id": "Page ID",
                "lines_to_add": "Lines to add",
                "workspace_name": "Workspace",
            },
            {
                "page_name": _LONG,
                "page_id": "page-27",
                "lines_to_add": "The next line",
                "workspace_name": "Studio",
            },
            (
                "Page: [",
                "Page ID: [page-27]",
                "Lines to add: [The next line]",
                "Workspace: [Studio]",
            ),
            id="notion_add",
        ),
        pytest.param(
            {
                "table_name": "Table",
                "database_id": "Table ID",
                "new_values[]": "Details of value {n}",
                "new_values[].column": "Column {n}",
                "new_values[].new": "Value for column {n}",
                "new_values[].new[]": "Value for column {n}, as a list",
                "workspace_name": "Workspace",
            },
            {
                "table_name": _LONG,
                "database_id": "table-29",
                "new_values": [{"column": "Stage", "new": None}],
                "workspace_name": "Studio",
            },
            (
                "Table: [",
                "Table ID: [table-29]",
                "Column 1: [Stage]",
                "Value for column 1: null",
                "Workspace: [Studio]",
            ),
            id="notion_add_row",
        ),
        pytest.param(
            {
                "row_name": "Row",
                "row_id": "Row ID",
                "changes[]": "Details of change {n}",
                "changes[].column": "Column {n}",
                "changes[].now": "Column {n} now",
                "changes[].now[]": "Column {n} now, as a list",
                "changes[].new": "Column {n} changes to",
                "changes[].new[]": "Column {n} changes to this full list",
                "table_name": "Table",
                "workspace_name": "Workspace",
            },
            {
                "row_name": _LONG,
                "row_id": "row-31",
                "changes": [{"column": "Stage", "now": ["New"], "new": ["Done"]}],
                "table_name": "Projects",
                "workspace_name": "Studio",
            },
            (
                "Row: [",
                "Row ID: [row-31]",
                "Column 1: [Stage]",
                "Column 1 now, as a list: [New]",
                "Column 1 changes to this full list: [Done]",
                "Table: [Projects]",
                "Workspace: [Studio]",
            ),
            id="notion_change",
        ),
        pytest.param(
            _LOG
            | {
                "start": "Start",
                "stop": "End",
                "duration_seconds": "Length in seconds",
                "tags[]": "Tags {n}",
                "billable": "Billable",
            },
            {
                "project": _LONG,
                "task": None,
                "description": "Call",
                "start": "09:00",
                "stop": "09:30",
                "duration_seconds": 1800,
                "tags": ["Planning"],
                "billable": True,
            },
            (
                "Project: [",
                "Task (blank means none): null",
                "Description: [Call]",
                "Start: [09:00]",
                "End: [09:30]",
                "Length in seconds: 1800",
                "Tags 1: [Planning]",
                "Billable: true",
            ),
            id="toggl_add",
        ),
        pytest.param(
            {
                "was.project": "Project",
                "was.task": "Task",
                "was.description": "Description",
                "was.start": "Start",
                "was.stop": "End",
                "was.duration_seconds": "Length in seconds",
                "was.tags[]": "Tags {n}",
                "was.billable": "Billable",
                "time_entry_id": "Time entry ID",
            },
            {
                "was": {
                    "project": _LONG,
                    "task": None,
                    "description": "Call",
                    "start": "09:00",
                    "stop": "09:30",
                    "duration_seconds": 1800,
                    "tags": ["Planning"],
                    "billable": True,
                },
                "time_entry_id": 73,
            },
            (
                "Project: [",
                "Task: null",
                "Description: [Call]",
                "Start: [09:00]",
                "End: [09:30]",
                "Length in seconds: 1800",
                "Tags 1: [Planning]",
                "Billable: true",
                "Time entry ID: 73",
            ),
            id="toggl_delete",
        ),
        pytest.param(
            {
                "was.description": "Description now",
                "was.start": "Start now",
                "was.stop": "End now",
                "was.duration_seconds": "Length in seconds now",
                "was.project": "Project now",
                "was.task": "Task now",
                "was.tags[]": "Tags now {n}",
                "was.billable": "Billable now",
                "project": "New project",
                "task": "New task (blank means none)",
                "description": "New description",
                "start": "New start",
                "stop": "New end",
                "duration_seconds": "New length in seconds (moves the end)",
                "tags[]": "Tags after this change {n}",
                "billable": "Billable after this change",
                "time_entry_id": "Time entry ID",
            },
            {
                "was": {"project": _LONG, "description": "Call", "start": "09:00", "task": None},
                "project": "Planning",
                "description": "Team call",
                "time_entry_id": 73,
            },
            (
                "Project now: [",
                "Description now: [Call]",
                "Start now: [09:00]",
                "Task now: null",
                "New project: [Planning]",
                "New description: [Team call]",
                "Time entry ID: 73",
            ),
            id="toggl_edit",
        ),
        pytest.param(
            {
                "project": "New project",
                "task": "New task (blank means none)",
                "description": "New description",
                "tags[]": "Tags after this change {n}",
                "billable": "Billable after this change",
                "add_tags[]": "Tags to add {n}",
                "entries[]": "Details of entry {n}",
                "entries[].description": "Entry {n}",
                "entries[].start": "Entry {n} start",
                "entries[].time_entry_id": "Entry {n} ID",
            },
            {"project": _LONG, "task": None, "entries": _ENTRIES},
            (
                "New project: [",
                "New task (blank means none): null",
                *(
                    fact
                    for n in range(1, 51)
                    for fact in (
                        f"Entry {n}: [Call]",
                        f"Entry {n} start: [09:00]",
                        f"Entry {n} ID: {n}",
                    )
                ),
            ),
            id="toggl_edit_many",
        ),
        pytest.param(
            _LOG | {"tags[]": "Tags {n}", "billable": "Billable"},
            {
                "project": _LONG,
                "task": None,
                "description": "Call",
                "tags": ["Planning"],
                "billable": True,
            },
            (
                "Project: [",
                "Task (blank means none): null",
                "Description: [Call]",
                "Tags 1: [Planning]",
                "Billable: true",
            ),
            id="toggl_start",
        ),
        pytest.param(
            {
                "was.project": "Project",
                "was.task": "Task",
                "was.description": "Description",
                "was.start": "Running since",
                "time_entry_id": "Time entry ID",
                "code": "Code from starting this timer",
            },
            {
                "was": {"project": _LONG, "task": None, "description": "Call", "start": "09:00"},
                "time_entry_id": 73,
                "code": "timer-73",
            },
            (
                "Project: [",
                "Task: null",
                "Description: [Call]",
                "Running since: [09:00]",
                "Time entry ID: 73",
                "Code from starting this timer: [timer-73]",
            ),
            id="toggl_stop",
        ),
    ],
)
def test_reviewed_change_shapes_show_every_supplied_fact(fields, arguments, facts) -> None:
    said = _words(_TEAM | fields, {"team": "Example", **arguments})
    assert len(said.change) <= LINE_CHARS and len(said.change.splitlines()) == 1
    assert "Team whose connection is used: [Example]" in said.change
    assert f"{len(_LONG)} characters, starts [" in said.change
    assert said.details is not None and _LONG in said.details
    for fact in facts:
        assert fact in said.details, fact
    assert len(said.change) + len(said.details) <= WHOLE_CHARS
    if "entries" in arguments:
        assert "Entry 1 to 50: 50 entries, all in details" in said.change
