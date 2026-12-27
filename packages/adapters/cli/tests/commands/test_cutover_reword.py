"""`daimon cutover reword`: which names it changes, and a run recorded, written, carried on
after a stop, and dropped. Synthetic workspace."""

from __future__ import annotations

import json
import re
import uuid
from pathlib import Path

import pytest
from daimon.adapters.cli.commands.cutover import (
    cutover_app,
    run_drop,
    run_install,
    run_scan,
)
from daimon.adapters.cli.commands.cutover.names import NamesFileError, load_table, parse_table
from daimon.adapters.cli.commands.cutover.reword import (
    Reading,
    for_a_person,
    routine_place,
    watch_places,
)
from daimon.adapters.cli.main import app
from daimon.core.mcp_identity import routine_revision
from daimon.core.stores import prompt_backups, routine_approvals, routines
from daimon.core.stores.domain import RoutineRow
from daimon.testing.factories import (
    make_account,
    make_platform_principal,
    make_routine,
    make_tenant,
)
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from typer.testing import CliRunner

WORKSPACE = "900000000000000001"
OWNER = "730000000000000001"
ADMIN = "730000000000000002"
OWNER_ACCOUNT_ID = uuid.UUID(int=1)
ADMIN_ACCOUNT_ID = uuid.UUID(int=2)
BACKUP_WARNING = "No command can restore these backups."
TOOL = "acme_post"
NAMES: dict[str, object] = {
    "servers": {"old-tools": "the new tool server, each tool by the name in renames"},
    "renames": {
        "acme_read": "acme_fetch",
        "acme_send": "acme_post",
        "read": "acme_fetch",
        "stats_hits": "site_hits",
    },
    "gone": {
        "acme_purge": "nothing: purge is not built in",
        "lookup": "use the search tool",
        "query": "free queries are gone; use the search tool, which filters and counts",
        "make_agent": "the agent settings",
    },
    "after_server": ["lookup", "make_agent", "query", "read"],
}
TABLE = parse_table(NAMES)


def test_the_table_renames_in_place_and_leaves_the_rest_for_a_person() -> None:
    text = (
        "Use acme_read, then stats_hits; run acme_send.\n"
        "Not acme_reader, my-stats_hits or lookup alone."
    )
    assert TABLE.reword(text) == (
        "Use acme_fetch, then site_hits; run acme_post.\n"
        "Not acme_reader, my-stats_hits or lookup alone."
    )
    hits = TABLE.hits("routine r", "Ask old-tools/query, then make_agent and acme_purge.")
    assert [(h.old, h.new) for h in hits] == [
        ("old-tools/query", None),
        ("acme_purge", None),
    ], "a server's own tools count only after its name, as one name"
    assert [h.old for h in TABLE.hits("p", "Ask old-tools.")] == ["old-tools"]
    assert [h.old for h in TABLE.hits("p", "old-tools/unknown_tool")] == ["old-tools"]


@pytest.mark.parametrize(
    "text",
    [
        "See https://example.com/acme_send and https://example.com/old-tools/acme_send.",
        "See https://example.com/acme_read) now.",
        "Call other.acme_send, my-acme_send, acme_send.v2, acme_send-x or acme_sender.",
        "Use x/acme_send, a@acme_send, ?q=acme_send and #acme_send.",
        "I read the report yesterday; read it again.",
        "Run old-tools-x/acme_send or myold-tools/acme_send.",
    ],
)
def test_a_name_inside_another_reference_or_an_ordinary_word_stays(text: str) -> None:
    assert TABLE.reword(text) == text
    assert not [h for h in TABLE.hits("p", text) if h.new is not None]


@pytest.mark.parametrize(
    ("text", "expected"),
    [
        ("Mail acme_send+weekly@example.test", "Mail acme_send+weekly@example.test"),
        ("See https://example.test/a'acme_send now", "See https://example.test/a'acme_send now"),
        ("|https://example.test/a|acme_send|", "|https://example.test/a|new_send|"),
        (
            "Open 'https://example.test/acme_send' then acme_send",
            "Open 'https://example.test/acme_send' then new_send",
        ),
        ("['https://example.test/a','acme_send']", "['https://example.test/a','new_send']"),
        ("https://example.test/a,'acme_send'", "https://example.test/a,'new_send'"),
        ("`acme_send`=ops@example.test", "`new_send`=ops@example.test"),
        ("'acme_send'", "'new_send'"),
        (
            "Mail acme_send+weekly@example.test acme_send",
            "Mail acme_send+weekly@example.test new_send",
        ),
        (
            "See https://example.test/acme_send acme_send",
            "See https://example.test/acme_send new_send",
        ),
    ],
    ids=[
        "email",
        "apostrophe-in-url",
        "table-cells",
        "quoted-url",
        "quoted-list",
        "quoted-after-comma",
        "code-before-email",
        "quoted-tool",
        "after-email",
        "after-url",
    ],
)
def test_reword_masks_addresses_and_links(text: str, expected: str) -> None:
    table = parse_table(
        {
            "servers": {"acme": "new_acme"},
            "renames": {"acme_send": "new_send"},
            "gone": {},
            "after_server": [],
        }
    )
    assert table.reword(text) == expected
    expected_hits = [("acme_send", "new_send")] if expected != text else []
    assert [(hit.old, hit.new) for hit in table.hits("routine", text)] == expected_hits
    assert table.reword(expected) == expected


@pytest.mark.parametrize("separator", ["/", ".", ":", "__"])
@pytest.mark.parametrize("mcp", ["", "mcp__"])
def test_each_server_prefixed_form_is_one_reference(separator: str, mcp: str) -> None:
    for old, new in (("acme_send", "acme_post"), ("read", "acme_fetch")):
        ref = f"{mcp}old-tools{separator}{old}"
        assert TABLE.reword(f"Use {ref}, then stop.") == f"Use {new}, then stop."
        assert [(h.old, h.new) for h in TABLE.hits("p", f"({ref})")] == [(ref, new)]
    gone = f"{mcp}old-tools{separator}query"
    assert TABLE.reword(f"Ask {gone}.") == f"Ask {gone}."
    assert [h.old for h in TABLE.hits("p", f"Ask {gone}.")] == [gone]


def test_a_watch_is_left_to_its_owner_with_the_tool_it_checks() -> None:
    watch = uuid.uuid4()
    places = watch_places(watch, "Tell me when acme_read shows a row.", {"tool": "stats_hits"})
    hits = for_a_person(Reading(places), TABLE)
    assert [(h.place, h.old, h.new) for h in hits] == [
        (f"watch {watch}", "acme_read", "acme_fetch"),
        (f"watch {watch} checks", "stats_hits", "site_hits"),
    ]
    assert not any(p.writes for p in places)
    assert watch_places(watch, "x", {}) == [places[0].__class__(f"watch {watch}", "x")]


def test_text_that_names_a_tool_whose_off_setting_carries_is_left_for_a_person() -> None:
    table = parse_table({**NAMES, "off_to": {"acme_purge": "acme_wipe"}})
    assert table.reword("Run acme_purge.") == "Run acme_purge."
    assert [(h.old, h.new) for h in table.hits("p", "Run acme_purge.")] == [("acme_purge", None)]
    assert parse_table(table.document()).off_to == {"acme_purge": "acme_wipe"}
    assert "off_to" not in TABLE.document(), "a table recorded without the key reads the same"


def _with(**changes: object) -> dict[str, object]:
    return {**NAMES, **changes}


def _renames(**renames: str) -> dict[str, object]:
    return _with(renames=renames, after_server=["lookup", "make_agent", "query"])


@pytest.mark.parametrize(
    ("doc", "says"),
    [
        ([], "give a JSON object with the keys"),
        ({k: v for k, v in NAMES.items() if k != "after_server"}, "after_server: missing"),
        (_with(extra={}), "key 5: not a key of the names file"),
        ({**NAMES, "sk-live-4eC39HqLyjWDarjtT1zdp7dc": {}}, "key 5: not a key"),
        (_renames(acme_send=""), "renames: entry 1: give a non-empty text"),
        (_renames(acme_send="a b"), "renames: entry 1: the new name is not a tool name"),
        (_renames(acme_send="acme_purge"), "renames: entry 1: the new name is an old name"),
        (_renames(acme_send="acme_send_v2"), "renames: entry 1: the new name holds an old name"),
        (_renames(acme_send="acme_send.v2"), "renames: entry 1: the new name is not a tool name"),
        (
            _renames(acme_send="sk-live-4eC39HqLyjWDarjtT1zdp7dc"),
            "renames: entry 1: the new name is not",
        ),
        (
            _renames(acme_send="old-tools_post"),
            "renames: entry 1: the new name holds an old name or a server's name",
        ),
        (
            _renames(acme_send="acme_read", acme_read="x_read"),
            "renames: entry 1: the new name is an old name",
        ),
        (_renames(acme_send="acme_read", acme_read="acme_send"), "the new name is an old name"),
        (
            _renames(fetch="acme_fetch"),
            "renames: entry 1: an ordinary word; list it in after_server",
        ),
        (_with(renames={"acme_purge": "acme_wipe"}), "gone: entry 1: also in renames"),
        (_with(gone={"bad name": "x"}), "gone: entry 1: not a tool or server name"),
        (_with(after_server=["other_x"]), "after_server: entry 1: not a name in renames"),
        (_with(servers={}), "after_server: name the server its names follow in servers"),
        (_with(off_to=[]), "off_to: "),
        (_with(off_to={"acme_purge": "sk-live-4eC39HqLyjWDarjtT1zdp7dc"}), "off_to: entry 1: "),
        (_with(off_to={"acme_send": "acme_wipe"}), "off_to: entry 1: not a name in gone"),
        (_with(off_to={"acme_purge": "lookup"}), "off_to: entry 1: the new name is an old name"),
    ],
)
def test_a_bad_names_file_fails_naming_the_bad_entry(
    tmp_path: Path, doc: object, says: str
) -> None:
    path = tmp_path / "names.json"
    path.write_text(json.dumps(doc))
    with pytest.raises(NamesFileError, match=r"names\.json: ") as err:
        load_table(path)
    assert says in str(err.value)
    assert "sk-live" not in str(err.value) and "acme_send" not in str(err.value)


_POOL = (
    "acme_send", "acme_post", "acme_send.v2", "acme_send_v2", "read", "acme_fetch", "x-tool",
    "x-tool2", "query", "stats_hits", "site_hits", "old-tools", "legacy",
)  # fmt: skip
_BITS = (
    *_POOL, " ", "  ", ".", "/", ":", "__", "mcp__", "-", "_", "(", ")", "`", "\n", "?q=", "@",
    "https://example.com/", "I read it", "other.",
)  # fmt: skip


def test_any_accepted_table_applied_twice_changes_nothing_more() -> None:
    import random

    rng = random.Random(20261213)
    tables = 0
    for _ in range(400):
        servers = {s: "gone" for s in rng.sample(["old-tools", "legacy"], rng.randint(0, 2))}
        olds = rng.sample(_POOL, rng.randint(1, 5))
        renames = {o: rng.choice(_POOL) for o in olds if rng.random() < 0.7}
        gone = {o: "gone" for o in olds if o not in renames}
        after = [
            n for n in (*renames, *gone) if rng.random() < 0.4 or "_" not in n and "-" not in n
        ]
        doc = {"servers": servers, "renames": renames, "gone": gone, "after_server": after}
        try:
            table = parse_table(doc)
        except NamesFileError:
            continue
        tables += 1
        for _ in range(30):
            text = "".join(rng.choice(_BITS) for _ in range(rng.randint(1, 12)))
            once = table.reword(text)
            assert table.reword(once) == once, (doc, text)
    assert tables > 50, "the property ran on enough accepted tables"


def test_a_names_file_holds_the_whole_table(tmp_path: Path) -> None:
    path = tmp_path / "names.json"
    path.write_text(json.dumps(NAMES))
    assert load_table(path).document() == TABLE.document() == NAMES
    runner = CliRunner(env={"COLUMNS": "300", "NO_COLOR": "1", "TERM": "dumb"})
    tenant = str(uuid.uuid4())
    scan = runner.invoke(cutover_app, ["reword", "scan", "--tenant", tenant])
    assert scan.exit_code == 2 and "--names" in scan.output, "scan needs the names file"
    both = runner.invoke(
        cutover_app,
        ["reword", "install", "--tenant", tenant, "--run", tenant, "--names", str(path)],
    )
    assert both.exit_code == 2 and "planned with" in both.output, "a run uses its own table"
    path.write_text(json.dumps(_with(extra={})))
    bad = runner.invoke(cutover_app, ["reword", "scan", "--tenant", tenant, "--names", str(path)])
    assert bad.exit_code == 2 and "key 5: not a key" in bad.output


def test_reword_help_lists_the_commands_and_warns_about_backups() -> None:
    runner = CliRunner(env={"COLUMNS": "100", "NO_COLOR": "1", "TERM": "dumb"})
    help_output = runner.invoke(app, ["cutover", "reword", "--help"])
    assert help_output.exit_code == 0, help_output.output
    description, _, panels = help_output.output.partition("╭─ Options ")
    commands_panel = panels.partition("╭─ Commands ")[2].partition("╰")[0]
    assert set(re.findall(r"(?m)^│ (\S+)\s", commands_panel)) == {"scan", "install", "drop"}, (
        help_output.output
    )
    assert BACKUP_WARNING in " ".join(description.split()), help_output.output

    install_help = runner.invoke(app, ["cutover", "reword", "install", "--help"])
    assert install_help.exit_code == 0, install_help.output
    assert BACKUP_WARNING in " ".join(install_help.output.split()), install_help.output


class Lines(list[str]):
    def __call__(self, line: str) -> None:
        self.append(line)


async def _workspace(sessions: async_sessionmaker[AsyncSession]) -> dict[str, RoutineRow]:
    """A workspace with routines to reword and one only a person can fix."""
    async with sessions.begin() as db:
        tenant = await make_tenant(db, workspace_id=WORKSPACE)
        owner = await make_account(db, tenant=tenant, id=OWNER_ACCOUNT_ID)
        admin = await make_account(db, tenant=tenant, id=ADMIN_ACCOUNT_ID)
        await make_platform_principal(
            db, platform="discord", external_id=OWNER, tenant=tenant, account=owner
        )
        await make_platform_principal(
            db, platform="discord", external_id=ADMIN, tenant=tenant, account=admin
        )
        made = {
            name: await make_routine(
                db, tenant=tenant, created_by_user_id=creator, trigger_message=text
            )
            for name, creator, text in (
                ("approved", OWNER, "Each Monday read the sheet with acme_read."),
                ("edited", ADMIN, "Post stats_hits numbers."),
                ("person", OWNER, "Count with old-tools/query."),
            )
        }
        approved = made["approved"]
        await routine_approvals.approve(
            db,
            tenant_id=tenant.id,
            routine_id=approved.id,
            tool=TOOL,
            routine_revision=_revision(approved),
            approved_by_account_id=admin.id,
        )
    return made


async def _install(
    sessions: async_sessionmaker[AsyncSession],
    out: Lines,
    tenant_id: uuid.UUID,
    run_id: uuid.UUID | None,
    *,
    dry_run: bool = False,
) -> int:
    return await run_install(
        sessions, out, tenant_id=tenant_id, table=None if run_id else TABLE, operator="ops",
        run_id=run_id, dry_run=dry_run,
    )  # fmt: skip


def _revision(row: RoutineRow) -> str:
    return routine_revision(row, workspace=f"discord:{WORKSPACE}")


async def _routine(sessions: async_sessionmaker[AsyncSession], row: RoutineRow) -> RoutineRow:
    async with sessions() as db:
        found = await routines.get_routine(db, row.id, tenant_id=row.tenant_id)
    assert found is not None
    return found


async def _approved_at(
    sessions: async_sessionmaker[AsyncSession], row: RoutineRow, revision: str
) -> bool:
    async with sessions() as db:
        return (
            await routine_approvals.live_approval(
                db,
                tenant_id=row.tenant_id,
                routine_id=row.id,
                tool=TOOL,
                routine_revision=revision,
            )
            is not None
        )


async def test_a_run_rewords_routines_moves_their_approvals_and_drops_backups(
    schema_sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    sessions = schema_sessionmaker
    made = await _workspace(sessions)
    approved, edited = made["approved"], made["edited"]
    tenant_id = approved.tenant_id
    table = TABLE

    out = Lines()
    assert await run_scan(sessions, out, tenant_id=tenant_id, table=table) == 1
    assert f"{routine_place(approved.id)}: rewords acme_read" in out
    assert any(line.endswith("old-tools/query: for a person: free queries are gone; use the"
                             " search tool, which filters and counts") for line in out)  # fmt: skip
    assert out[-1] == "2 places to reword; 1 old names for a person."
    assert not any("Each Monday" in line for line in out), "no place's text is printed"

    out = Lines()
    assert await _install(sessions, out, tenant_id, None, dry_run=True) == 0
    assert out[-1] == "Would reword 2 places; nothing was written."
    assert (await _routine(sessions, approved)).trigger_message == approved.trigger_message

    out = Lines()
    assert await _install(sessions, out, tenant_id, None) == 0
    async with sessions() as db:
        run = await prompt_backups.latest_run(db, tenant_id=tenant_id)
        assert run is not None
        changes = await prompt_backups.load_run(db, tenant_id=tenant_id, run_id=run)
    assert {c.place: c.status for c in changes} == {
        routine_place(approved.id): "written",
        routine_place(edited.id): "written",
    }
    assert {c.place: c.owner_account_id for c in changes} == {
        routine_place(approved.id): OWNER_ACCOUNT_ID,
        routine_place(edited.id): ADMIN_ACCOUNT_ID,
    }, "each backup records the owner of its own routine"
    assert all(c.undo_facts["names"] == NAMES for c in changes), "the run keeps its table"
    assert f"{routine_place(approved.id)}: written; 1 routine approvals moved" in out
    assert BACKUP_WARNING in out, "installation warns that no command can restore the backups"
    now = await _routine(sessions, approved)
    assert now.trigger_message == "Each Monday read the sheet with acme_fetch."
    assert now.created_by_user_id == OWNER, "the owner stays"
    assert await _approved_at(sessions, now, _revision(now))
    assert not await _approved_at(sessions, now, _revision(approved))
    assert (
        await _routine(sessions, made["person"])
    ).trigger_message == "Count with old-tools/query."

    out = Lines()
    assert await _install(sessions, out, tenant_id, run) == 0
    assert out == [
        BACKUP_WARNING,
        f"Run {run}: 0 written, 0 skipped. Run install again with --run to finish a skipped place.",
    ], "a finished run writes nothing again"

    out = Lines()
    assert await run_drop(sessions, out, tenant_id=tenant_id, run_id=run) == 0
    assert out == [f"Dropped run {run}: 2 backed-up places."]
    assert await run_drop(sessions, Lines(), tenant_id=tenant_id, run_id=run) == 1


async def test_a_place_changed_after_the_plan_is_skipped_and_finished_on_the_next_install(
    schema_sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    sessions = schema_sessionmaker
    made = await _workspace(sessions)
    approved = made["approved"]
    tenant_id = approved.tenant_id
    table = TABLE
    from daimon.adapters.cli.commands.cutover import reword

    run = await reword.record(sessions, tenant_id, reword.plan(await reword.read(sessions, tenant_id), table), table)  # fmt: skip
    # The routine's owner changes it between the plan and the install, then changes it back.
    for text in ("Something else entirely.", approved.trigger_message):
        async with sessions.begin() as db:
            current = await routines.get_routine(db, approved.id, tenant_id=tenant_id)
            assert current is not None
            await routines.operator_reword_routine(
                db, approved.id, tenant_id=tenant_id, trigger_message=text,
                expected_sha256=routines.prompt_sha256(current.trigger_message),
                expected_updated_at=current.updated_at, operator="ops", reason="owner",
            )  # fmt: skip
        if text != approved.trigger_message:
            out = Lines()
            assert await _install(sessions, out, tenant_id, run) == 1
            assert (
                f"{routine_place(approved.id)}: skipped: it changed since the plan; scan again"
                in out
            )
    out = Lines()
    assert await _install(sessions, out, tenant_id, run) == 0
    assert f"{routine_place(approved.id)}: written; 1 routine approvals moved" in out
