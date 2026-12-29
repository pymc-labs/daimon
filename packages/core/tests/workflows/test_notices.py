"""What a notice about a failed run says, and who may read why it failed."""

from __future__ import annotations

import re
import uuid
from typing import Any

import pytest
from daimon.core._models import WorkflowDelivery
from daimon.core.stores import tenants
from daimon.core.stores.accounts import set_role
from daimon.core.stores.domain import Role
from daimon.core.stores.workflow_deliveries import DeliveryRow
from daimon.core.workflows import engine, notices, runs
from daimon.core.workflows.spec import parse_spec
from daimon.testing.factories import make_account
from daimon.testing.workflows import NOW, World, make_world
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

SECRET = "Maya's salary file is missing"


def _nodes(**agent: Any) -> dict[str, Any]:
    ask = {"kind": "agent", "title": "Read the notes", "instructions": "Read", "next": "f"}
    return {"read_notes": ask | agent, "f": {"kind": "finish"}}


async def _notice(world: World) -> DeliveryRow:
    async with world.sm() as s:
        [row] = await s.scalars(select(WorkflowDelivery).where(WorkflowDelivery.kind == "notice"))
        return DeliveryRow.model_validate(row)


async def _fail(world: World, message: str = SECRET, reason: str | None = None) -> uuid.UUID:
    run = await world.run()
    failed = engine.Failed("fatal", message, reason)
    await world.execute(await world.claim(run.id, "read_notes"), failed)
    return run.id


async def _reads(world: World, nodes: dict[str, Any], run_id: uuid.UUID, reader: uuid.UUID) -> str:
    spec = parse_spec(
        {"schema": "daimon.workflow/v1", "name": "T", "start": "read_notes", "nodes": nodes}
    )
    async with world.sm() as s:
        return await notices.failure_text(s, run_id, spec, reader=reader)


async def _member(world: World, db_session: AsyncSession, role: Role = Role.USER) -> uuid.UUID:
    tenant = await tenants.get_tenant(db_session, world.tenant_id)
    assert tenant is not None
    member = (await make_account(db_session, tenant=tenant)).id
    await set_role(db_session, member, role)
    await db_session.commit()
    return member


async def test_a_private_steps_cause_is_for_the_person_the_run_runs_as(
    db_session: AsyncSession,
) -> None:
    nodes = _nodes(memory="personal")
    world = await make_world(db_session, nodes, "read_notes", home="555")
    await world.share()
    other = await _member(world, db_session)
    run_id = await _fail(world)

    assert SECRET in await _reads(world, nodes, run_id, world.owner), "the person it ran as"
    posted = await _notice(world)
    assert posted.target["kind"] == "channel", posted.target
    for text in (await _reads(world, nodes, run_id, other), str(posted.payload["text"])):
        assert SECRET not in text, text
        assert re.search(r"\nCause: Private\. Only .+ can see it\.$", text), text
        assert "\nStep: Read the notes\n" in text, "where it failed is not private"


async def test_what_failed_in_a_private_workflow_is_for_those_who_may_open_it(
    db_session: AsyncSession,
) -> None:
    nodes = _nodes()
    world = await make_world(db_session, nodes, "read_notes", home="555")
    member = await _member(world, db_session)
    admin = await _member(world, db_session, Role.ADMIN)
    run_id = await _fail(world)

    for reader in (world.owner, admin):
        text = await _reads(world, nodes, run_id, reader)
        assert SECRET in text and "\nStep: Read the notes\n" in text, text
    posted = await _notice(world)
    assert posted.target["kind"] == "channel", posted.target
    for text in (await _reads(world, nodes, run_id, member), str(posted.payload["text"])):
        assert SECRET not in text and "Read the notes" not in text, text
        assert re.search(r"\nCause: Private\. Only .+ or an admin can see it\.$", text), text


@pytest.mark.parametrize("agent", [{}, {"memory": "personal"}], ids=["normal", "private"])
async def test_the_owners_dm_says_what_failed_where_when_and_why(
    db_session: AsyncSession, agent: dict[str, Any]
) -> None:
    world = await make_world(db_session, _nodes(**agent), "read_notes")
    await _fail(world)
    notice = await _notice(world)
    assert notice.target["kind"] == "dm", notice.target
    assert notice.payload["title"] == "T failed", notice.payload
    assert re.fullmatch(
        rf"Run: 1\nFailed: <t:\d+:f>\nStep: Read the notes\nCause: {SECRET}", notice.payload["text"]
    ), "one fact a line, the step by its title"


async def test_a_shared_workflows_cause_shows_in_a_channel(db_session: AsyncSession) -> None:
    world = await make_world(db_session, _nodes(), "read_notes", home="555")
    await world.share()
    await _fail(world)
    assert (await _notice(world)).payload["text"].endswith(f"\nCause: {SECRET}"), "nothing private"


async def test_a_run_out_of_time_says_so(db_session: AsyncSession) -> None:
    world = await make_world(db_session, _nodes(), "read_notes", home="555")
    run = await world.run()
    end = engine.RunEnd("timed_out", reason="deadline", message="The run passed its deadline")
    assert await runs.stop_run(world.sm, world.settings, run_id=run.id, end=end, now=NOW)
    notice = await _notice(world)
    assert notice.payload["title"] == "T ran out of time", notice.payload
    assert "Step:" not in notice.payload["text"], "no step failed"


@pytest.mark.parametrize(
    ("message", "reason", "cause"),
    [
        ("zz_not_a_known_code", "zz_other", None),
        ("bot_not_in_channel", "step_failed", "Daimon is not in that channel"),
        (
            "It is sad " * 40,
            "step_failed",
            "It is sad " * 29 + "It is sad" + "\N{HORIZONTAL ELLIPSIS}",
        ),
    ],
    ids=["unknown-code-left-out", "known-code-in-words", "cut"],
)
async def test_a_cause_is_words_never_a_code(
    db_session: AsyncSession, message: str, reason: str, cause: str | None
) -> None:
    world = await make_world(db_session, _nodes(), "read_notes", home="555")
    run = await world.get(await _fail(world, message, reason))
    assert (notices.cause_of(run) or "").removesuffix(".") == (cause or ""), run
