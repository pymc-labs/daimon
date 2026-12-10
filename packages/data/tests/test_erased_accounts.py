"""An erased account's name leaves its workspace's copied Discord history: main's purge records
the request in its own transaction (`daimon.core.data_store.erasure`), the copy renders the
person as "name removed" while it waits, and the copy worker's side task takes it
(`daimon.data.sources.erased`).

bob writes and is mentioned on #team's (201) first day. Each test gives him an account in the
workspace it erases, as main records a Discord person who used Daimon there.
"""

from __future__ import annotations

import asyncio
import re
import uuid
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager
from datetime import UTC, datetime, time
from time import monotonic
from types import SimpleNamespace
from typing import Any, cast
from unittest.mock import AsyncMock, MagicMock

import discord
import pytest
import pytest_asyncio
from daimon.adapters.discord.privacy_panel.cascade import build_cascade_preview_container
from daimon.adapters.discord.privacy_panel.modal import DeleteConfirmModal
from daimon.adapters.discord.runtime import DiscordRuntime
from daimon.core import purge as purge_module
from daimon.core.audience import AudienceContext, room_holder, scope
from daimon.core.changes import ERASED_MAKER
from daimon.core.changes.journal import Entry, record
from daimon.core.data_store import erasure as copy_erasure
from daimon.core.ids import RecordId, TenantId, discord_room, person_identity
from daimon.core.privacy import collect_purge_preview, copied_history_done, copied_history_lines
from daimon.core.purge import AccountPurgeFailed, purge_account
from daimon.core.stores.identity import (
    get_or_create_platform_principal,
    list_platform_principals_for_account,
)
from daimon.data.connectors.discord import person_key
from daimon.data.copy import LOCK_WORK, day_id
from daimon.data.copy.review import stage
from daimon.data.demo_edit import NewTitle
from daimon.data.read_tool import HIDDEN, DemoRead, read_demo
from daimon.data.service import SIDE_BATCH, SideContext
from daimon.data.sources import commands, erased, lifecycle, words
from daimon.data.sources.commands import Place
from daimon.data.sources.erased import ERASED, take_erasures
from daimon.data.sources.lifecycle import Hook
from daimon.data.sources.plan import _LOCK as START_LOCK  # pyright: ignore[reportPrivateUsage]
from daimon.data.sources.plan import SourcePlan, start_discord_source
from daimon.data.sources.scrub import scrub_person
from daimon.data.store import ERASURE_DAYS, people
from daimon.testing.copy_env import SETTINGS
from daimon.testing.data_template import superuser
from daimon.testing.data_world import DataDb, add_workspace, main_publishes
from daimon.testing.discord_copy import DiscordEnv, discord_env, traces
from daimon.testing.discord_standin import GUILD, Extra, day_of_id
from daimon.testing.migrations import load_migration
from daimon.testing.world import WORLD
from sqlalchemy import event, text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from sqlalchemy.pool import NullPool

ROOM = "201"
BOB = WORLD.people["bob"].discord_id
KEY = person_key(GUILD, BOB)
_NAMING = "SELECT count(*) FROM data.record_people WHERE tenant_id = :t AND person_key = :k"
#: A first source, as `daimon sources start` writes it.
_SOURCE = (
    "INSERT INTO data.sources (id, tenant_id, kind, connection, publication) "
    "VALUES (:i, :t, 'discord', :g, 'started')"
)


@pytest_asyncio.fixture
async def env(data_db: DataDb) -> AsyncIterator[DiscordEnv]:
    """#team alone, with bob's message and a mention of him on its first day."""
    async with discord_env(data_db, rooms=(ROOM,)) as env:
        await say_bob(env)
        yield env


async def say_bob(env: DiscordEnv) -> None:
    day = min(day_of_id(m.id) for m in env.server.messages[ROOM])
    at = datetime.combine(day, time(12), UTC)
    env.server.add_message(ROOM, at, "the rollout is at noon", "bob")
    env.server.add_message(
        ROOM, at.replace(minute=1), f"<@{BOB}> thanks", "mara", Extra(mentions=("bob",))
    )


def main(env: DiscordEnv) -> async_sessionmaker[AsyncSession]:
    """Main's own sessions, as its login: what every erase path hands the purge."""
    return async_sessionmaker(env.owner, expire_on_commit=False)


async def account(env: DiscordEnv, tenant: TenantId) -> uuid.UUID:
    """bob's account in ``tenant``, as main makes it when he first uses Daimon there."""
    async with main(env)() as session, session.begin():
        found = await get_or_create_platform_principal(
            session, tenant_id=tenant, platform="discord", external_id=BOB
        )
    return found.account_id


async def requests(env: DiscordEnv, tenant: TenantId | None = None) -> list[str]:
    async with env.app.begin() as conn:
        await scope(conn, tenant or env.tenant)
        got = await conn.execute(text("SELECT person_key FROM data.erasures ORDER BY 1"))
        return list(got.scalars())


async def rows(env: DiscordEnv, statement: str) -> list[tuple[object, ...]]:
    async with env.app.begin() as conn:
        await scope(conn, env.tenant)
        return list((await conn.execute(text(statement))).tuples())


async def naming(env: DiscordEnv) -> object:
    """How many stored days of the workspace name bob, by who each day names."""
    return await env.value(_NAMING, t=env.tenant, k=KEY)


def shown(view: discord.ui.LayoutView | discord.ui.Container[Any]) -> str:
    return "\n".join(
        c.content for c in view.walk_children() if isinstance(c, discord.ui.TextDisplay)
    )


async def delete_on_discord(env: DiscordEnv, account_id: uuid.UUID) -> str:
    """bob deletes his account on Discord's panel, typing his name; what the panel shows."""
    runtime = SimpleNamespace(
        settings=SimpleNamespace(privacy=SimpleNamespace(delete_enabled=True), discord=None),
        sessionmaker=main(env),
        anthropic=None,
        turn_deps=SimpleNamespace(legacy_anthropic=None, openai_project=None),
    )
    modal = DeleteConfirmModal(
        runtime=cast(DiscordRuntime, runtime), account_id=account_id, user_name="bob"
    )
    modal.name_in._value = "bob"  # pyright: ignore[reportPrivateUsage]
    interaction = MagicMock()
    interaction.response.defer = AsyncMock()
    interaction.followup.send = AsyncMock()
    interaction.edit_original_response = AsyncMock()
    await modal.on_submit(interaction)
    interaction.followup.send.assert_not_awaited()
    return shown(interaction.edit_original_response.call_args.kwargs["view"])


async def test_an_erasure_from_the_panel_takes_the_name_out_of_its_workspaces_copy_only(
    env: DiscordEnv, data_db: DataDb
) -> None:
    """bob has an account in three workspaces: this one, with a copy; one that never started
    a copy; and one with its own copy, where he keeps his account. He sees the lines about
    copied history where there is one, deletes the account here on Discord's panel, and main
    names no object of the store but the one function. Once the worker has run, no column
    of any table of the store or the change journal holds his id or name in this workspace
    but his tombstone: his change is "an erased account"'s. The copy, read again, shows
    "name removed"; the workspace with no copy kept nothing; the other copy still names him."""
    await env.until_done()
    assert await naming(env)
    here, elsewhere = (
        await account(env, env.tenant),
        await account(env, await add_workspace(env.owner)),
    )
    await env.sql(
        "INSERT INTO public.change_journal (id, tenant_id, tool, op, target, maker, undo_how, "
        "state, created_at) VALUES (gen_random_uuid(), :t, 'rename_day', 'rename', 'a-day', :m, "
        "'restore', 'confirmed', now())",
        m=KEY,
    )
    preview = await collect_purge_preview(sm=main(env), account_id=here)
    assert preview.copied_history.count == 1
    assert all(
        line in shown(build_cascade_preview_container(preview))
        for line in copied_history_lines("daimon")
    )
    nowhere = await collect_purge_preview(sm=main(env), account_id=elsewhere)
    assert nowhere.copied_history.count == 0
    assert "Discord" not in shown(build_cascade_preview_container(nowhere))

    async with discord_env(data_db, rooms=(ROOM,)) as kept:
        await say_bob(kept)
        await kept.until_done()
        await account(kept, kept.tenant)
        sent: list[str] = []

        def heard(*args: object) -> None:
            sent.append(str(args[2]))

        event.listen(env.owner.sync_engine, "before_cursor_execute", heard)
        done = await delete_on_discord(env, here)
        event.remove(env.owner.sync_engine, "before_cursor_execute", heard)
        named = {m for s in sent for m in re.findall(r"\bdata\.(\w+)", s)}
        assert named == {"erase_from_copies"}, "main names the store's one function"
        assert copied_history_done(True)[0] in done
        assert await requests(env) == [KEY]

        await take_erasures(env.app)
        assert await requests(env) == []
        assert await traces(data_db, "bob", BOB, workspace=env.tenant) == {
            "tombstones.person_key": 1
        }
        maker = "SELECT maker FROM public.change_journal WHERE tenant_id = :t"
        assert await env.value(maker, t=env.tenant) == ERASED_MAKER
        await env.until_done()
        assert await env.stored() == env.server.expected(scrubbed=["bob"])
        assert await naming(kept), "a workspace bob still uses keeps his name"
    assert await traces(data_db, BOB, workspace=await add_workspace(env.owner)) == {}


async def test_a_purge_that_rolls_back_leaves_no_request(env: DiscordEnv) -> None:
    """The request is written in the purge's own transaction: rolled back, it is gone."""
    bob = await account(env, env.tenant)
    async with main(env)() as session, session.begin():
        principals = await list_platform_principals_for_account(session, account_id=bob)
        assert await copy_erasure.copied_history(session, principals, request=True) == 1
        await session.rollback()
    assert await requests(env) == []


async def test_a_request_made_while_the_worker_is_down_is_taken_when_it_starts(
    env: DiscordEnv, data_db: DataDb
) -> None:
    """The purge commits its request with no worker running; the worker's side task, started
    later on a new connection, takes it and stops when the worker does."""
    await env.until_done()
    await purge_account(sm=main(env), account_id=await account(env, env.tenant))
    assert await requests(env) == [KEY]
    restarted = data_db.engine()
    stop = asyncio.Event()

    async def worker() -> None:
        await ERASED.run(SideContext(restarted, stop, SIDE_BATCH))

    task = asyncio.create_task(worker())
    try:
        async with asyncio.timeout(10):
            while await requests(env):
                await asyncio.sleep(0.05)
        assert not await naming(env)
    finally:
        stop.set()
        await asyncio.wait_for(task, timeout=2)
        await restarted.dispose()


async def test_an_erasure_before_the_first_copy_never_stores_the_name(env: DiscordEnv) -> None:
    """The source is started and nothing is copied yet when bob erases his account, comes
    back and erases it again: one request, and the copy renders his days without his name
    while it waits, before any scrub."""
    for _ in range(2):
        await purge_account(sm=main(env), account_id=await account(env, env.tenant))
    assert await requests(env) == [KEY]
    await env.until_done()
    assert await env.stored() == env.server.expected(scrubbed=["bob"])
    assert not await naming(env)


async def start_first(env: DiscordEnv, bob: uuid.UUID) -> int:
    """`daimon sources start` holds the server's lock and has written the first source, not
    yet committed, when the purge asks: the purge waits for it, then sees the source."""
    async with env.app.connect() as start:
        await scope(start, env.tenant)
        await start.execute(text(START_LOCK), {"g": GUILD})
        await start.execute(text(_SOURCE), {"i": uuid.uuid4(), "t": env.tenant, "g": GUILD})
        purge = asyncio.create_task(purge_account(sm=main(env), account_id=bob))
        await env.lock_awaited(env.owner)
        await start.commit()
    await purge
    return 1


async def erasure_first(env: DiscordEnv, bob: uuid.UUID) -> int:
    """The purge has asked, found no copy and holds the lock, not yet committed, when the
    start begins: the start waits for the erasure, which keeps nothing."""
    plan = SourcePlan(GUILD, "a server", (), frozenset(), members_listed=True)
    async with main(env)() as session, session.begin():
        principals = await list_platform_principals_for_account(session, account_id=bob)
        assert await copy_erasure.copied_history(session, principals, request=True) == 0
        start = asyncio.create_task(start_discord_source(env.app, SETTINGS, env.tenant, plan))
        await env.lock_awaited()
    await start
    return 0


@asynccontextmanager
async def at_the_server(data_db: DataDb) -> AsyncIterator[DiscordEnv]:
    """A workspace with no source, which is the stand-in's server's, as main records a
    Discord server; given back its own id after, for the module's next workspace."""
    async with discord_env(data_db, rooms=(ROOM,), publication=None) as env:
        named = "UPDATE tenants SET external_id = :g WHERE id = :t"
        async with env.owner.begin() as conn:
            await conn.execute(text(named), {"g": GUILD, "t": env.tenant})
        try:
            yield env
        finally:
            async with env.owner.begin() as conn:
                await conn.execute(text(named), {"g": str(env.tenant), "t": env.tenant})


@pytest.mark.parametrize("order", [start_first, erasure_first])
async def test_a_start_and_an_erasure_take_the_same_lock(
    data_db: DataDb, order: Callable[[DiscordEnv, uuid.UUID], Awaitable[int]]
) -> None:
    """A workspace that never started a copy: the start of its first source and bob's erasure
    are ordered by the start's lock, so an erasure that commits after the start always leaves
    its request, and one that commits before it keeps nothing."""
    async with at_the_server(data_db) as env:
        made = await order(env, await account(env, env.tenant))
        assert len(await requests(env)) == made


async def test_a_start_that_holds_its_lock_too_long_fails_the_purge(
    data_db: DataDb, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The purge waits for a start no longer than its lock timeout, each try: after its last
    try it fails whole, and the person is told to try again."""
    monkeypatch.setattr(purge_module, "PURGE_LOCK_TIMEOUT", "50ms")
    monkeypatch.setattr(purge_module, "PURGE_ATTEMPTS", 2)
    async with at_the_server(data_db) as env:
        bob = await account(env, env.tenant)
        async with env.app.connect() as start:
            await start.execute(text(START_LOCK), {"g": GUILD})
            with pytest.raises(AccountPurgeFailed, match="Try again in a minute"):
                await purge_account(sm=main(env), account_id=bob)
        assert await requests(env) == []
        assert await account(env, env.tenant) == bob, "nothing was deleted"


async def retiring(env: DiscordEnv, hook: Hook) -> None:
    await lifecycle.retire(env.app, env.tenant, GUILD, hook=hook)


async def resuming(env: DiscordEnv, hook: Hook) -> None:
    await lifecycle.retire(env.app, env.tenant, GUILD)
    await lifecycle.resume(env.app, env.tenant, GUILD, say=print, hook=hook)


async def scrubbing(env: DiscordEnv, hook: Hook) -> None:
    await scrub_person(env.app, env.tenant, person_key(GUILD, "another"), hook=hook)


@pytest.mark.parametrize("step", [retiring, resuming, scrubbing])
async def test_an_erasure_waits_for_no_lock_the_copy_holds(
    env: DiscordEnv,
    monkeypatch: pytest.MonkeyPatch,
    step: Callable[[DiscordEnv, Hook], Awaitable[None]],
) -> None:
    """bob erases his account while an operator retires, resumes or scrubs the copy, each
    holding its transaction open: the purge finishes first, at its first try."""
    monkeypatch.setattr(purge_module, "PURGE_LOCK_TIMEOUT", "200ms")
    monkeypatch.setattr(purge_module, "PURGE_ATTEMPTS", 1)
    await env.until_done()
    bob = await account(env, env.tenant)
    erased: list[str] = []

    async def hold(point: str) -> None:
        if point in ("retire:locked", "resume:told", "scrub:marked"):
            await purge_account(sm=main(env), account_id=bob)
            erased.append(point)

    await step(env, hold)
    assert len(erased) == 1 and await requests(env) == [KEY]


async def test_a_request_the_scrub_refuses_waits_with_its_reason(env: DiscordEnv) -> None:
    """Days stored before the copy kept who each day names: the worker keeps the request,
    says why, and tries again only once `RETRY` has passed."""
    await env.until_done()
    await env.sql("UPDATE data.records SET people_rev = NULL WHERE source_id = :s")
    await purge_account(sm=main(env), account_id=await account(env, env.tenant))
    after = "SELECT refused, try_at, try_at - now() > interval '9 minutes' FROM data.erasures"
    await take_erasures(env.app)
    [(why, at, later)] = await rows(env, after)
    assert (why, later) == ("old_copy", True)
    await take_erasures(env.app)
    assert await rows(env, after) == [(why, at, later)], "not tried again yet"


async def test_only_main_may_ask_and_only_the_worker_may_list(data_db: DataDb) -> None:
    """Main's login is the one that may call the store's one function for erasures; the
    store's write group, the one that may list the workspaces with requests due; nobody else,
    and never PUBLIC."""
    t = data_db.template
    grantees = (
        "SELECT p.proname, coalesce(r.rolname, 'PUBLIC') FROM pg_proc p "
        "CROSS JOIN LATERAL aclexplode(p.proacl) AS a LEFT JOIN pg_roles r ON r.oid = a.grantee "
        "WHERE p.pronamespace = 'data'::regnamespace AND a.privilege_type = 'EXECUTE' "
        "AND p.proname IN ('erase_from_copies', 'erasures_due')"
    )
    async with superuser(t.server, data_db.name) as su:
        got = set((await su.execute(text(grantees))).tuples())
    definer = t.group("daimon_data_definer")
    assert got == {
        ("erase_from_copies", definer),
        ("erase_from_copies", t.migrate_role),
        ("erasures_due", definer),
        ("erasures_due", t.group("daimon_data_write")),
    }


# --- the window before the removal runs ---------------------------------------------------


async def readable(env: DiscordEnv) -> None:
    """The copy published, and main's room facts with it: a read of the workspace opens."""
    await env.until_done()
    assert env.source is not None
    assert await env.store().publish(env.tenant, env.source) is None
    await main_publishes(env.app, env.owner, env.tenant)


async def read(env: DiscordEnv, query: str | None = None) -> DemoRead:
    """What a reader of #team gets through the read tool: its days, or a search of them."""
    room = discord_room(GUILD, ROOM)
    generation = await env.value(_GENERATION, t=env.tenant)
    audience = AudienceContext(
        tenant_id=env.tenant,
        asker=person_identity("discord", GUILD, "asker"),
        place=room,
        held=frozenset({room_holder(room)}),
        at=datetime.now(UTC),
        generation=int(cast(int, generation)),
        built=monotonic(),
    )
    return await read_demo(env.app, audience, query=query)


_GENERATION = (
    "SELECT coalesce((SELECT generation FROM public.dir_generations WHERE tenant_id = :t), 1)"
)


def names_bob(found: DemoRead) -> bool:
    return any("bob" in r.text or BOB in r.text for r in found.records)


async def test_before_the_removal_runs_no_read_or_search_finds_the_person(
    env: DiscordEnv,
) -> None:
    """From the purge's commit, with no worker running: a search for bob's name, for his
    Discord id and for a word nobody wrote answer alike, with no day and the same notice, and
    a read of #team shows no day that names him."""
    await readable(env)
    assert names_bob(await read(env, "bob")), "his day reads before the erasure"
    await purge_account(sm=main(env), account_id=await account(env, env.tenant))
    answers = [await read(env, query) for query in ("bob", BOB, "zqxjv")]
    assert [(a.records, a.notice()) for a in answers] == [([], (HIDDEN,))] * 3
    everything = await read(env)
    assert everything.records and not names_bob(everything)
    assert everything.notice() == (HIDDEN,)


async def test_days_whose_people_were_never_recorded_are_withheld_while_an_erasure_waits(
    env: DiscordEnv,
) -> None:
    """A day stored before who a day names was kept cannot be found by key: while an erased
    account waits, it is withheld whole, and the status counts it."""
    await readable(env)
    days = len((await read(env)).records)
    await env.sql(
        "UPDATE data.records SET people_rev = NULL WHERE source_id = :s AND id NOT IN "
        "(SELECT record_id FROM data.record_people WHERE person_key = :k)",
        k=KEY,
    )
    unready = "SELECT count(*) FROM data.records WHERE people_rev IS NULL AND body <> '[]'"
    unknown = cast(int, await env.value(unready))
    assert unknown and len((await read(env)).records) == days, "nothing waits: every day reads"
    await purge_account(sm=main(env), account_id=await account(env, env.tenant))
    named = "SELECT count(DISTINCT record_id) FROM data.record_people WHERE person_key = :k"
    assert (
        len((await read(env)).records) == days - cast(int, await env.value(named, k=KEY)) - unknown
    )
    [found] = await commands.status(SETTINGS, Place(env.tenant, GUILD, env.clock.now()), env.app)
    assert [line.text for line in found.lines if line.key == "erasure.unknown"] == [
        words.erasures_unknown(unknown)
    ]


async def test_a_copy_write_rendered_before_the_purge_stays_withheld_after_it(
    env: DiscordEnv,
) -> None:
    """The copy has rendered bob's day again, with his name, and waits on the day's row when
    his purge commits: the day it stores names him, and who it names is stored with it, so
    the reader's rule withholds it."""
    await readable(env)
    day = min(day_of_id(m.id) for m in env.server.messages[ROOM])
    env.server.add_message(ROOM, datetime.combine(day, time(13), UTC), "one more", "bob")
    await env.mark(ROOM, "edit", day)
    bob = await account(env, env.tenant)
    async with env.app.connect() as hold:
        await scope(hold, env.tenant)
        await hold.execute(text(_HOLD_DAY), {"t": env.tenant, "k": KEY})
        run = asyncio.create_task(env.once())
        await env.lock_awaited()
        await purge_account(sm=main(env), account_id=bob)
        await hold.commit()
    await run
    assert any("one more" in body and "bob" in body for body in (await env.stored()).values())
    assert not names_bob(await read(env))


@pytest.mark.parametrize("removed", ["erased", "scrubbed"])
async def test_a_files_link_never_opens_a_message_that_names_a_removed_person(
    env: DiscordEnv, removed: str
) -> None:
    """bob posts a file, and mara posts one that mentions him and one that names nobody: each
    line links to its message in Discord. Once his account is erased, or he is scrubbed, the
    day the copy writes again links to neither of the messages that name him, which would
    show his name there; the file that names nobody keeps its link."""
    day = min(day_of_id(m.id) for m in env.server.messages[ROOM])
    at = datetime.combine(day, time(13), UTC)
    by_bob = env.server.add_message(ROOM, at, "", "bob", Extra(files=("plan.pdf",)))
    mention = Extra(mentions=("bob",), files=("notes.txt",))
    of_bob = env.server.add_message(ROOM, at.replace(minute=1), f"<@{BOB}> see", "mara", mention)
    other = env.server.add_message(ROOM, at.replace(minute=2), "", "mara", Extra(files=("a.png",)))
    await env.until_done()
    link = f"https://discord.com/channels/{GUILD}/{ROOM}/"

    async def linked() -> set[str]:
        days = "".join((await env.stored()).values())
        return {m for m in (by_bob, of_bob, other) if f"{link}{m}" in days}

    assert await linked() == {by_bob, of_bob, other}
    if removed == "erased":
        await purge_account(sm=main(env), account_id=await account(env, env.tenant))
        await take_erasures(env.app)
    else:
        await scrub_person(env.app, env.tenant, KEY)
    await env.until_done()
    assert await linked() == {other}
    assert await env.stored() == env.server.expected(scrubbed=["bob"])


@pytest.mark.parametrize("removed", [None, "erased", "scrubbed"])
async def test_a_day_links_to_its_first_message_until_it_names_a_removed_person(
    env: DiscordEnv, removed: str | None
) -> None:
    """A day of a Discord source links to its first message in Discord. bob wrote the first
    message of a day; once his account is erased, or he is scrubbed, neither the stored day
    nor a read points at that message, before the copy reads the day again or after: it links
    to its room."""
    day = min(day_of_id(m.id) for m in env.server.messages[ROOM])
    first = env.server.add_message(ROOM, datetime.combine(day, time(0, 0, 1), UTC), "hi", "bob")
    await readable(env)
    room = f"https://discord.com/channels/{GUILD}/{ROOM}"
    assert f"{room}/{first}" in [r.link for r in (await read(env)).records]
    if removed is None:
        return
    if removed == "erased":
        await purge_account(sm=main(env), account_id=await account(env, env.tenant))
        await take_erasures(env.app)
    else:
        await scrub_person(env.app, env.tenant, KEY)
    anchored = "SELECT count(*) FROM data.records WHERE payload->>'first_message' = :m"
    assert await env.value(anchored, m=first) == 0, "the scrub takes the anchor out"
    await env.until_done()
    assert await env.value(anchored, m=first) == 0, "the day rendered again has none"
    links = [r.link for r in (await read(env)).records]
    assert room in links and not any(first in (link or "") for link in links)


_HOLD_DAY = (
    "SELECT id FROM data.records WHERE tenant_id = :t AND id IN (SELECT record_id "
    "FROM data.record_people WHERE person_key = :k) FOR UPDATE"
)


async def status_lines(env: DiscordEnv) -> dict[str, str]:
    """The status of the workspace's one source: each line's key to its text."""
    [found] = await commands.status(SETTINGS, Place(env.tenant, GUILD, env.clock.now()), env.app)
    return {line.key: line.text for line in found.lines}


async def test_a_day_held_for_review_that_names_the_person_is_withheld_rewritten_and_counted(
    env: DiscordEnv,
) -> None:
    """bob's day is held for review (Discord answered it empty and no longer shows it) when he
    is erased. While his request waits, the one lookup withholds the day by his name and the
    status counts it held as before; the removal rewrites it with no words, and after the copy
    runs again it is still held and counted, naming nobody."""
    await readable(env)
    source = env.lease_source()
    day = min(day_of_id(m.id) for m in env.server.messages[ROOM])
    held = day_id(source, discord_room(GUILD, ROOM), day)
    async with env.app.begin() as conn:
        await scope(conn, env.tenant)
        await conn.execute(LOCK_WORK, {"s": source})
        assert await stage(conn, env.tenant, source, [(held, "empty_day")]) == 1
    for m in [m for m in env.server.messages[ROOM] if day_of_id(m.id) == day]:
        env.server.delete_message(ROOM, m.id)
    review = (await status_lines(env))["review.days"]
    await purge_account(sm=main(env), account_id=await account(env, env.tenant))
    assert await env.value(_WITHHELD, t=env.tenant, k=KEY, i=held) == 1
    during = await status_lines(env)
    assert "erasure.waiting" in during and during["review.days"] == review
    assert held not in {r.id for r in (await read(env)).records}
    assert await take_erasures(env.app) and await requests(env) == []
    for _ in range(2):  # taken out, then copied again
        assert not await naming(env)
        assert await env.value(_BODY, i=held) == "[]" and await env.value(_HELD, i=held) == 1
        after = await status_lines(env)
        assert after["review.days"] == review and not [k for k in after if "erasure" in k]
        await env.until_done()


#: Whether the one lookup withholds a day by the erased person's name.
_WITHHELD = (
    f"SELECT count(*) FROM {ERASURE_DAYS}(:t, ARRAY[CAST(:k AS text)]) AS d "
    "WHERE d.record_id = :i AND d.named"
)
_BODY = "SELECT CAST(body AS text) FROM data.records WHERE id = :i"
_HELD = "SELECT count(*) FROM data.review_candidates WHERE record_id = :i"


async def test_an_erasure_runs_whole_under_the_logins_that_run_it(env: DiscordEnv) -> None:
    """No superuser: main's login purges, the store's login reads, as its reader role, and runs
    the copy worker. From the purge's commit no read shows a day that names bob, and the
    status counts the request; the worker's removal still finds and rewrites his days, and
    the copy writes them again, so every day reads again, none naming him, and nothing is
    hidden any more."""
    await readable(env)
    before = await read(env)
    assert names_bob(before) and before.notice() == ()
    await purge_account(sm=main(env), account_id=await account(env, env.tenant))
    during = await read(env)
    assert len(during.records) < len(before.records) and not names_bob(during)
    assert during.notice() == (HIDDEN,)
    place = Place(env.tenant, GUILD, env.clock.now())
    [found] = await commands.status(SETTINGS, place, env.app)
    assert [line.key for line in found.lines if line.key.startswith("erasure.")] == [
        "erasure.waiting"
    ]
    assert await take_erasures(env.app) and await requests(env) == []
    assert not await naming(env)
    await env.until_done()
    after = await read(env)
    assert [r.id for r in after.records] == [r.id for r in before.records]
    assert not names_bob(after) and after.notice() == ()


def test_the_scrub_the_reader_and_the_status_ask_the_one_lookup() -> None:
    """The days a removal rewrites and the days a read withholds come from one function: the
    scrub's lookup, the status's count and the reader's rule each name it."""
    assert f"{ERASURE_DAYS}(" in people._NAMING  # pyright: ignore[reportPrivateUsage]
    assert f"{ERASURE_DAYS}(" in erased._COUNTS  # pyright: ignore[reportPrivateUsage]
    made = load_migration("erased_accounts")
    assert "data.withheld_here()" in made._NOT_WITHHELD  # pyright: ignore[reportPrivateUsage]
    assert f"{ERASURE_DAYS}(" in made._WITHHELD  # pyright: ignore[reportPrivateUsage]
    assert "data.withheld_days(" in made._HERE  # pyright: ignore[reportPrivateUsage]


# --- the change journal -------------------------------------------------------------------

_JOURNAL = (
    "INSERT INTO public.change_journal (id, tenant_id, tool, op, target, maker, undo_how, "
    "state, created_at) VALUES (gen_random_uuid(), :t, 'rename_day', 'rename', :target, :m, "
    "'restore', 'confirmed', now())"
)


async def test_a_change_journaled_across_the_erasure_never_keeps_the_id(
    env: DiscordEnv,
) -> None:
    """A rename passed its checks and wrote its row before bob's purge, and commits only after
    the worker has started to forget him: the worker waits for it and rewrites the row. A row
    written after the worker is done is written with "an erased account"."""
    await env.until_done()
    bob = await account(env, env.tenant)
    async with env.app.connect() as rename:
        await scope(rename, env.tenant)
        await rename.execute(text(_JOURNAL), {"t": env.tenant, "target": "before", "m": KEY})
        await purge_account(sm=main(env), account_id=bob)
        worker = asyncio.create_task(take_erasures(env.app))
        await env.lock_awaited()
        await rename.commit()
    await worker
    assert await requests(env) == []
    await env.sql(_JOURNAL, target="after", m=KEY)
    makers = "SELECT array_agg(DISTINCT maker) FROM public.change_journal WHERE tenant_id = :t"
    assert await env.value(makers, t=env.tenant) == [ERASED_MAKER]


_TRIGGERS = (
    "SELECT t.tgname, n.nspname FROM pg_trigger t JOIN pg_proc p ON p.oid = t.tgfoid "
    "JOIN pg_namespace n ON n.oid = p.pronamespace "
    "WHERE t.tgrelid = 'public.change_journal'::regclass AND NOT t.tgisinternal"
)


async def test_without_the_stores_schema_the_journal_is_written_as_before(data_db: DataDb) -> None:
    """The store's schema holds the function of each trigger on main's change journal:
    `change_journal_maker`, which the store's migration puts there, and the refusal of a
    TRUNCATE that main's own migration puts there. Without that schema, as on a database with
    main's schema and not the store's, the table has no trigger, and a change is journaled as
    before: no error, and its maker as given. The superuser drops the schema in a transaction
    it rolls back, so the module's database keeps it; the change is journaled as the app's
    login."""
    t = data_db.template
    su = create_async_engine(
        t.server.set(drivername="postgresql+asyncpg", database=data_db.name), poolclass=NullPool
    )
    bob = person_identity("discord", GUILD, BOB)
    tenant = TenantId(uuid.uuid4())
    entry = Entry(
        tenant, "rename_day", "rename", RecordId(uuid.uuid4()), bob, "restore",
        NewTitle.of("Plan"), datetime.now(UTC),
    )  # fmt: skip
    try:
        async with su.connect() as conn:
            got = set((await conn.execute(text(_TRIGGERS))).tuples())
            assert got == {("change_journal_maker", "data"), ("change_journal_truncate", "data")}
            await conn.execute(text("SET LOCAL lock_timeout = '5s'"))
            await conn.execute(text("DROP SCHEMA data CASCADE"))
            assert list((await conn.execute(text(_TRIGGERS))).tuples()) == []
            await conn.execute(
                text("INSERT INTO tenants (id, platform, external_id) VALUES (:i, 'discord', :e)"),
                {"i": tenant, "e": str(tenant)},
            )
            await conn.execute(text(f'SET LOCAL ROLE "{t.app_role}"'))
            change = await record(conn, entry, state="confirmed", before=None, after=None)
            maker = text("SELECT maker FROM public.change_journal WHERE id = :i")
            assert (await conn.execute(maker, {"i": change})).scalar() == bob.key()
            await conn.rollback()
    finally:
        await su.dispose()


async def test_deleting_a_workspace_takes_its_waiting_requests_with_it(
    env: DiscordEnv,
) -> None:
    await purge_account(sm=main(env), account_id=await account(env, env.tenant))
    assert await requests(env) == [KEY]
    async with env.owner.begin() as conn:
        await conn.execute(text("DELETE FROM tenants WHERE id = :t"), {"t": env.tenant})
    assert await requests(env) == []
