"""A workspace's own file, on a database migrated only through the file's migration.

An operator plans a file (whom each name means now, each gain and loss, a digest) and applies
it as the next revision; a gain needs the digest confirmed, a loss does not; export writes
each person as their platform id. The world is the test world's server, its people each
named by their login as their username.
"""

from __future__ import annotations

import asyncio
from collections.abc import Iterable

import yaml
from daimon.core import _workspace_file_guard
from daimon.core.config import Settings
from daimon.core.ids import PlatformKey
from daimon.core.purge import purge_account
from daimon.core.stores import workspace_file_revisions as revisions
from daimon.core.workspace_file import (
    LEAVES_OUT,
    Plan,
    Refused,
    apply_file,
    plan_words,
    read_lines,
    unread_line,
)
from daimon.core.workspace_file.lines import MOVED, NOT_YET
from daimon.testing.migrations import load_migration
from daimon.testing.settings_mock import bare_settings
from daimon.testing.world import WORLD, world_file
from pydantic import JsonValue
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine

from ..shared_fakes import until_lock_wait
from .world import (
    KEPT,
    Main,
    groups,
    key_of,
    one_sentence_each,
    seed_world,
    whole,
    written,
)

FINANCE = {"finance": ["fiona"]}
NOTES: dict[str, JsonValue] = {"key": "notes", "connection": "notes-demo", "readers": {}}
WORKSPACE = PlatformKey.parse(WORLD.key)


def _demo_on() -> Settings:
    """A deployment with the data store set up and Demo chat on."""
    settings = bare_settings()
    return settings.model_copy(
        update={
            "features": {"demo_workspace": "on"},
            "data_store": settings.data_store.model_copy(update={"url": "postgresql://x"}),
        }
    )


def _gains(plan: Plan) -> list[str]:
    return [change.words for change in plan.gains]


def _losses(plan: Plan) -> list[str]:
    return [change.words for change in plan.changes if change.kind == "loss"]


async def _first(main: Main, **people: list[str]) -> Plan:
    """Revision 1: the world's file with `people` as its groups and no families."""
    return await main.applied(written(revision=1, groups=groups(**people), tool_families=[]))


async def test_a_plan_adding_bob_shows_his_gain_and_applies_only_with_its_digest(
    main: Main,
) -> None:
    file = written(revision=1, groups=groups(finance=["fiona", "bob"]), tool_families=[])
    plan = await main.planned(file)
    words = plan_words(plan)
    assert "bob gains finance" in words
    assert "bob is discord:1002" in words, "each username shows the platform id it means"
    assert words[-1] == f"digest {plan.digest}" and len(plan.digest) == 16

    refused = await main.apply(file)
    assert isinstance(refused, Refused) and refused.plan == plan, "a gain needs the digest"
    assert await main.head() is None, "an apply without the digest changes nothing"

    done = await main.apply(file, plan.digest)
    assert isinstance(done, Plan)
    head = await main.head()
    assert head is not None and head.revision == 1 and head.parent is None
    assert head.groups["finance"] == (main.accounts["fiona"], main.accounts["bob"])
    assert head.people["bob"] == main.accounts["bob"], "the revision pins bob's account"
    assert (head.digest, head.applied_by) == (plan.digest, "operator")


async def test_export_writes_each_person_as_their_platform_id_and_says_what_it_leaves_out(
    main: Main,
) -> None:
    await _first(main, finance=["bob"])
    exported = await main.export()
    assert exported.splitlines()[0] == LEAVES_OUT
    assert "channel rules, team rooms and roles are set elsewhere" in LEAVES_OUT
    assert f'      - "{key_of("bob")}"  # bob' in exported.splitlines()
    assert yaml.safe_load(exported) == {
        "workspace": "discord:100",
        "parent": 1,
        "groups": {"finance": {"people": [key_of("bob")]}},
        "tool_families": [],
    }


async def test_a_round_trip_after_a_rename_and_a_reused_username_keeps_the_member(
    main: Main,
) -> None:
    await _first(main, finance=["bob"])
    bob = main.accounts["bob"]
    kept = await main.export()  # an export kept on disk from before the rename
    await main.name(WORLD.people["bob"].discord_id, "bobby")
    newcomer = await main.newcomer("2001", "bob")

    still_bob = written(
        revision=2, parent=1, groups=groups(finance=["bob"], crew=["alice"]), tool_families=[]
    )
    plan = await main.planned(still_bob)
    assert _losses(plan) == ["bob (the old account) loses finance"]
    assert _gains(plan) == ["alice gains crew", "bob (the new account) gains finance"]
    assert isinstance(await main.apply(still_bob), Refused), "the gain needs its digest"

    for exported in (kept, await main.export()):
        lines = yaml.safe_load(exported)
        lines["groups"]["crew"] = {"people": ["alice"]}
        plan = await main.planned(yaml.safe_dump(lines))
        assert _gains(plan) == ["alice gains crew"], "bob is neither lost nor gained"
        assert _losses(plan) == []
    await main.applied(yaml.safe_dump(lines))
    head = await main.head()
    assert head is not None and head.revision == 2
    assert head.groups["finance"] == (bob,), "bob is still the member"
    assert newcomer not in head.groups["finance"]


async def test_a_plan_that_only_removes_bob_applies_without_its_digest(main: Main) -> None:
    await _first(main, finance=["fiona", "bob"])
    file = written(revision=2, parent=1, groups=groups(finance=["fiona"]), tool_families=[])
    done = await main.apply(file)
    assert isinstance(done, Plan), done
    assert _losses(done) == ["bob loses finance"] and done.gains == ()
    assert "bob loses finance" in plan_words(done)
    head = await main.head()
    assert head is not None and head.groups["finance"] == (main.accounts["fiona"],)


async def test_a_username_reused_between_plan_and_apply_refuses_the_old_digest(
    main: Main,
) -> None:
    file = written(revision=1, groups=groups(finance=["alice"]), tool_families=[])
    plan = await main.planned(file)
    await main.name(WORLD.people["alice"].discord_id, "alice-old")
    await main.newcomer("2002", "alice")

    refused = await main.apply(file, plan.digest)
    assert isinstance(refused, Refused) and refused.plan is not None
    assert refused.plan.digest != plan.digest
    assert any("not " + plan.digest in s for s in refused.sentences)
    assert await main.head() is None, "the head is unchanged"


def test_a_key_written_twice_or_text_that_is_not_yaml_is_refused_in_one_sentence() -> None:
    """PyYAML keeps the last of two equal keys, so a second `finance:` would hide the first
    group's people, and a group written again would hide its `roles` line; each is refused at
    every level, by its line. Broken YAML is one sentence naming where."""
    head = "workspace: discord:100\n"
    twice = {
        "a group": head + "groups:\n  finance:\n    roles: [x]\n  finance:\n    people: [a]\n",
        "a line": head + "groups: {}\ngroups:\n  finance:\n    people: [a]\n",
        "a group's line": head + "groups:\n  finance:\n    people: [a]\n    people: [b]\n",
        "a family's reader": head
        + "groups: {crew: {people: [a]}}\ntool_families:\n  - key: notes\n"
        + "    connection: c\n    readers:\n      deals: {groups: [crew], why: w}\n"
        + "      deals: {groups: [], why: w}\n",
    }
    for what, file in twice.items():
        refused = read_lines(file)
        assert isinstance(refused, Refused), what
        assert len(refused.sentences) == 1, (what, refused)
        assert " a second time in one mapping." in refused.sentences[0], what
        one_sentence_each(refused)
    refused = read_lines(head + "groups:\n  finance:\n    people: [a]\n  finance:\n")
    assert isinstance(refused, Refused)
    assert refused.sentences == ("Line 5 writes finance a second time in one mapping.",)
    broken = read_lines(head + "groups: [a\nparent: 1\n")
    assert isinstance(broken, Refused) and len(broken.sentences) == 1
    assert broken.sentences[0].startswith("Line 3 is not valid YAML: "), broken
    one_sentence_each(broken)


async def test_a_name_that_names_nobody_refuses_the_plan_in_a_sentence_naming_it(
    main: Main,
) -> None:
    await main.seen_only("2003", "ghost")
    await main.newcomer("2005", "twin")
    await main.newcomer("2006", "twin")
    file = written(
        revision=1,
        groups=groups(finance=["zed", "twin", "discord:999", "ghost", "discord:x1"]),
        tool_families=[],
    )
    refused = await main.plan(file)
    assert isinstance(refused, Refused)
    said = "\n".join(refused.sentences)
    assert "No one here has been seen with the username zed." in said
    assert "2 people here have been seen with the username twin" in said
    assert "discord:999 has no account here." in said
    assert "ghost has no account here." in said
    assert "discord:x1 is not a platform id" in said
    assert len(refused.sentences) == 5


async def test_a_username_several_people_hold_ignoring_case_is_refused_naming_each(
    main: Main,
) -> None:
    """Usernames match without regard to case, and a name more than one person holds that way
    is refused naming every one of them, even when one holds it in exactly that case."""
    await main.newcomer("2007", "Mia")
    await main.newcomer("2008", "mia")
    await main.seen_only("2009", "MIA")
    file = written(revision=1, groups=groups(finance=["mia"]), tool_families=[])
    refused = await main.plan(file)
    assert isinstance(refused, Refused)
    assert refused.sentences == (
        "3 people here have been seen with the username mia: discord:2007 (Mia), "
        "discord:2008 (mia), discord:2009 (MIA); write the one you mean as their platform id.",
    )
    await main.newcomer("2010", "Noor")
    plan = await main.planned(
        written(revision=1, groups=groups(finance=["NOOR"]), tool_families=[])
    )
    assert [(p.written, p.platform_id.key()) for p in plan.people] == [("NOOR", "discord:2010")]


def test_the_world_file_lines_this_piece_refuses_are_each_named_with_their_reason() -> None:
    """The other tests keep only `KEPT` of the test world's file and write their own groups and
    families; this is everything that filter hides, each line refused with its reason, so a
    line the filter drops is never one the file silently ignores."""
    moved = {f"{line}: {words}" for line, words in MOVED.items()}
    not_yet = {f"{line} is not supported yet." for line in NOT_YET}
    nested = {
        "groups.staff.roles is not supported yet.",
        "groups.contractors.roles is not supported yet.",
        "tool_families.notes.users is not supported yet.",
    }
    assert set(world_file()) - set(KEPT) == set(MOVED) | set(NOT_YET)
    everything = read_lines(whole())
    assert isinstance(everything, Refused)
    assert set(everything.sentences) == moved | not_yet | nested
    assert len(everything.sentences) == len(moved | not_yet | nested)
    kept_only = read_lines(written())
    assert isinstance(kept_only, Refused) and set(kept_only.sentences) == nested


async def test_lines_another_setting_holds_and_lines_not_built_are_refused(main: Main) -> None:
    sealed = whole(groups=groups(finance=["bob"]), tool_families=[])
    refused = await main.apply(sealed, "0" * 16)
    assert isinstance(refused, Refused)
    assert any("`daimon channels rule set`" in s for s in refused.sentences)
    assert "domains is not supported yet." in refused.sentences
    only_domains = written(groups=groups(finance=["bob"]), tool_families=[]) + "domains: []\n"
    refused = await main.apply(only_domains, "0" * 16)
    assert isinstance(refused, Refused) and refused.sentences == ("domains is not supported yet.",)
    assert await main.head() is None, "nothing is applied in either case"


async def test_a_parent_that_is_not_the_head_is_refused_naming_the_head(main: Main) -> None:
    first_with_parent = written(revision=1, parent=1, groups=groups(**FINANCE), tool_families=[])
    refused = await main.plan(first_with_parent)
    assert isinstance(refused, Refused)
    assert refused.sentences == ("discord:100 has no file yet: a first file has no parent.",)
    await _first(main, **FINANCE)
    no_parent = written(revision=2, groups=groups(**FINANCE), tool_families=[])
    for stale in (
        no_parent,
        written(revision=2, parent=3, groups=groups(**FINANCE), tool_families=[]),
    ):
        refused = await main.apply(stale)
        assert isinstance(refused, Refused)
        assert "The head of discord:100 is revision 1" in refused.sentences[0]
    head = await main.head()
    assert head is not None and head.revision == 1


async def test_a_file_naming_another_workspace_than_it_was_planned_for_is_refused(
    main: Main,
) -> None:
    # No people, whose accounts differ between servers: only the workspace line differs.
    file = written(revision=1, groups=groups(finance=[]), tool_families=[NOTES])
    plan = await main.planned(file)
    await seed_world(main.sessions, guild="101")
    try:
        other = file.replace("discord:100", "discord:101")
        theirs = await main.planned(other)
        assert theirs.digest != plan.digest
        refused = await main.apply(other, plan.digest)
        assert isinstance(refused, Refused) and refused.plan is not None
        assert refused.plan.digest == theirs.digest, "only the workspace differs"
        assert refused.sentences == (
            "Something the file names has changed, so its digest is "
            f"{theirs.digest}, not {plan.digest}: read the plan again, then confirm its digest.",
        )
        assert isinstance(await main.apply(other, theirs.digest), Plan), "nothing else refuses"
        unknown = await main.plan(file.replace("discord:100", "discord:404"))
        assert isinstance(unknown, Refused)
        assert unknown.sentences == ("Daimon is not installed in discord:404.",)
        assert await main.head() is None
    finally:
        async with main.sessions() as session, session.begin():
            await session.execute(
                text(
                    "DELETE FROM platform_principals WHERE tenant_id IN "
                    "(SELECT id FROM tenants WHERE external_id = '101')"
                )
            )
            await session.execute(text("DELETE FROM tenants WHERE external_id = '101'"))


async def test_turning_a_family_on_adding_a_reader_and_changing_a_connection_need_the_digest(
    main: Main,
) -> None:
    await _first(main, **FINANCE)
    on = written(revision=2, parent=1, groups=groups(**FINANCE), tool_families=[NOTES])
    plan = await main.planned(on)
    assert _gains(plan) == ["notes is turned on"]
    assert isinstance(await main.apply(on), Refused)
    await main.applied(on)

    reads = {**NOTES, "readers": {"deals": {"groups": ["finance"], "why": "deal sheets"}}}
    read = written(revision=3, parent=2, groups=groups(**FINANCE), tool_families=[reads])
    plan = await main.planned(read)
    assert _gains(plan) == ["deals in notes is read by finance"]
    assert isinstance(await main.apply(read), Refused)
    await main.applied(read)
    head = await main.head()
    assert head is not None and head.readers == {"notes:deals": ("finance",)}

    moved = {**reads, "connection": "notes-other"}
    move = written(revision=4, parent=3, groups=groups(**FINANCE), tool_families=[moved])
    plan = await main.planned(move)
    assert _gains(plan) == ["notes connects to notes-other (was notes-demo)"]
    assert isinstance(await main.apply(move), Refused)

    off = written(revision=4, parent=3, groups=groups(**FINANCE), tool_families=[])
    done = await main.apply(off)
    assert isinstance(done, Plan), "turning a family off only narrows who reads"
    assert _losses(done) == ["notes is turned off", "deals in notes is no longer read by finance"]


async def test_two_applies_racing_on_one_head_make_one_revision(
    main: Main, owner: AsyncEngine
) -> None:
    file = written(revision=1, groups=groups(**FINANCE), tool_families=[])
    plan = await main.planned(file)
    async with main.sessions() as first, main.sessions() as second:
        pid = int(await second.scalar(text("SELECT pg_backend_pid()")) or 0)
        async with first.begin():
            done = await apply_file(first, file, confirm=plan.digest, applied_by="first")
            assert isinstance(done, Plan)
            # The second plans on the same head, then waits on the first's new row.
            racing = asyncio.create_task(
                apply_file(second, file, confirm=plan.digest, applied_by="second")
            )
            await until_lock_wait(owner, pid)
        refused = await racing
        await second.rollback()
    assert isinstance(refused, Refused)
    assert refused.sentences == (
        "Another apply made revision 1 of discord:100 first: plan the file again.",
    )
    head = await main.head()
    assert head is not None and head.applied_by == "first"


async def _no_provider(_: Iterable[object]) -> int:
    """The purge's provider step: nothing upstream in these tests."""
    return 0


async def _until_someone_else_waits(owner: AsyncEngine, known: set[int]) -> int:
    """The backend, other than `known`, that waits on a lock in this database; polled at a
    short interval, a few seconds at most."""
    async with owner.connect() as probe:
        for _ in range(200):
            pid = await probe.scalar(
                text(
                    "SELECT pid FROM pg_stat_activity WHERE datname = current_database() "
                    "AND wait_event_type = 'Lock' AND NOT (pid = ANY(:known)) LIMIT 1"
                ),
                {"known": sorted(known)},
            )
            if pid is not None:
                return int(pid)
            await probe.rollback()
            await asyncio.sleep(0.025)
    raise AssertionError("nobody waited on a lock")


async def test_an_apply_that_overlaps_a_purge_never_keeps_the_erased_person(
    main: Main, owner: AsyncEngine
) -> None:
    """Apply takes each planned person's account lock, the one a purge holds, and checks the
    accounts still exist under it. Whichever commits first, no revision keeps bob."""
    bob = main.accounts["bob"]
    # The apply commits first: the purge waits for it, then erases bob from what it wrote.
    adds_bob = written(revision=1, groups=groups(finance=["fiona", "bob"]), tool_families=[])
    plan = await main.planned(adds_bob)
    async with main.sessions() as session, session.begin():
        mine = int(await session.scalar(text("SELECT pg_backend_pid()")) or 0)
        assert isinstance(
            await apply_file(session, adds_bob, confirm=plan.digest, applied_by="op"), Plan
        )
        purge = asyncio.create_task(
            purge_account(sm=main.sessions, account_id=bob, delete_provider=_no_provider)
        )
        await _until_someone_else_waits(owner, {mine})
    await purge
    head = await main.head()
    assert head is not None and head.revision == 1
    assert bob not in head.groups["finance"] and "bob" not in head.people
    assert head.redacted_at is not None, "the purge marked the revision it changed"

    # The purge commits first: the apply, planned while bob still had an account, waits for
    # the purge's lock and then refuses. A lock on the head holds the purge mid-way.
    hire = await main.newcomer("2020", "newhire")
    adds_hire = written(
        revision=2, parent=1, groups=groups(finance=["fiona", "newhire"]), tool_families=[]
    )
    plan = await main.planned(adds_hire)
    async with main.sessions() as gate, main.sessions() as session:
        applier = int(await session.scalar(text("SELECT pg_backend_pid()")) or 0)
        async with gate.begin():
            gated = int(await gate.scalar(text("SELECT pg_backend_pid()")) or 0)
            await gate.execute(
                text("SELECT 1 FROM workspace_file_revisions WHERE tenant_id = :t FOR UPDATE"),
                {"t": main.tenant_id},
            )
            purge = asyncio.create_task(
                purge_account(sm=main.sessions, account_id=hire, delete_provider=_no_provider)
            )
            await _until_someone_else_waits(owner, {gated, applier})
            racing = asyncio.create_task(
                apply_file(session, adds_hire, confirm=plan.digest, applied_by="op")
            )
            await until_lock_wait(owner, applier)
        await purge
        refused = await racing
        await session.rollback()
    assert isinstance(refused, Refused)
    assert refused.sentences == (
        "newhire's account was deleted after the file was planned: plan the file again.",
    )
    head = await main.head()
    assert head is not None and head.revision == 1, "nothing was applied"


async def test_deleting_the_workspace_deletes_its_revisions(main: Main) -> None:
    await _first(main, **FINANCE)
    await main.forget()
    async with main.sessions() as session:
        left = await session.scalar(
            text("SELECT count(*) FROM workspace_file_revisions WHERE tenant_id = :t"),
            {"t": main.tenant_id},
        )
    assert left == 0


async def test_the_chain_stays_linear_in_the_database(main: Main) -> None:
    """A revision names the one before it; the table refuses anything else."""
    await _first(main, **FINANCE)
    async with main.sessions() as session:
        refusals = (
            (3, 1, "ck_workspace_file_revisions_chain"),
            (2, None, "ck_workspace_file_revisions_chain"),
            # The right number, but no revision 4 to follow.
            (5, 4, "fk_workspace_file_revisions_parent"),
        )
        for revision, parent, rule in refusals:
            try:
                async with session.begin():
                    await session.execute(
                        text(
                            "INSERT INTO workspace_file_revisions (tenant_id, revision, parent, "
                            "body, digest, applied_by) VALUES (:t, :r, :p, '{}', 'x', 'x')"
                        ),
                        {"t": main.tenant_id, "r": revision, "p": parent},
                    )
            except Exception as exc:
                assert rule in str(exc), exc
            else:
                raise AssertionError(f"revision {revision} after {parent} was stored")


def test_the_migration_carries_the_guard_the_models_install() -> None:
    """A schema built from the models (the shared test schemas) and one built by the
    migration refuse the same changes."""
    module = load_migration("workspace_file_revisions")
    assert _workspace_file_guard.as_created() == module.ERASE_ONLY, "the guard drifted"


async def test_an_erased_revision_keeps_its_number_chains_plans_and_changes_no_other_way(
    main: Main,
) -> None:
    """Erasing a person changes every revision that held them in place: their account and
    their written names leave it, it keeps its number and parent and carries `redacted_at`.
    The next file still plans and applies after it. Any other change in place is refused."""
    bob = main.accounts["bob"]
    await _first(main, finance=["fiona", "bob"])
    await main.applied(
        written(
            revision=2,
            parent=1,
            groups=groups(finance=["fiona", "bob"], crew=["bob"]),
            tool_families=[],
        )
    )
    async with main.sessions() as session, session.begin():
        assert await revisions.erase_account(session, account_id=bob) == 2
    async with main.sessions() as session:
        rows = (
            await session.execute(
                text(
                    "SELECT revision, parent, redacted_at IS NOT NULL, groups::text, "
                    "people::text, body::text FROM workspace_file_revisions "
                    "WHERE tenant_id = :t ORDER BY revision"
                ),
                {"t": main.tenant_id},
            )
        ).all()
    assert [(r[0], r[1], r[2]) for r in rows] == [(1, None, True), (2, 1, True)]
    assert not any(str(bob) in r[3] + r[4] or "bob" in r[4] + r[5] for r in rows)

    exported = yaml.safe_load(await main.export())
    exported["groups"]["crew"] = {"people": ["alice"]}
    plan = await main.planned(yaml.safe_dump(exported))
    assert (plan.parent, plan.revision) == (2, 3), "the erased revision is still the head"
    assert _gains(plan) == ["alice gains crew"] and _losses(plan) == []
    await main.applied(yaml.safe_dump(exported))

    # Fiona's removal written by hand, as `erase_account` makes it: her account leaves every
    # group, her written name leaves `people` and the file's own group lines.
    gone = (
        "groups = (SELECT jsonb_object_agg(key, value - CAST(:a AS text)) "
        "FROM jsonb_each(groups)), "
        "people = people - CAST(:n AS text), "
        "body = jsonb_set(body, '{groups,finance,people}', "
        "(body #> '{groups,finance,people}') - CAST(:n AS text))"
    )
    others = {
        "another column": "digest = 'changed'",
        "a gain": "groups = jsonb_set(groups, '{crew}', "
        "(groups -> 'crew') || to_jsonb(CAST(:a AS text))), redacted_at = now()",
        "a removal without the mark": gone,
        "a removal from the groups only": "groups = (SELECT jsonb_object_agg(key, "
        "value - CAST(:a AS text)) FROM jsonb_each(groups)), redacted_at = now()",
        "a removal with another edit": gone + ", redacted_at = now(), digest = 'changed'",
        "a renumbering": "revision = 7, parent = 6",
    }
    for what, change in [*others.items(), ("the removal itself", gone + ", redacted_at = now()")]:
        try:
            async with main.sessions() as session, session.begin():
                await session.execute(
                    text(
                        f"UPDATE workspace_file_revisions SET {change} "
                        "WHERE tenant_id = :t AND revision = 3"
                    ),
                    {"t": main.tenant_id, "a": str(main.accounts["fiona"]), "n": key_of("fiona")},
                )
        except Exception as exc:
            assert what in others, (what, exc)
            assert "changes only by erasing a person" in str(exc), (what, exc)
        else:
            assert what not in others, f"{what} was stored in place"


async def test_with_demo_chat_off_the_commands_say_nothing_reads_the_file_yet(
    main: Main,
) -> None:
    async with main.sessions() as session:
        off = await unread_line(session, bare_settings(), WORKSPACE)
        on = await unread_line(session, _demo_on(), WORKSPACE)
        elsewhere = await unread_line(session, bare_settings(), PlatformKey("discord", "404"))
    assert off == "Demo chat is off for discord:100: nothing reads this file yet."
    assert on is None and elsewhere is None
