"""The database-wide rewrite of a workspace move, against real Postgres.

The rewrite finds IDs by content, not by a column list, so these tests store
IDs in plain text columns, a JSON document and a text array, and check that
each is rewritten, that nothing mapped is left, and that undo restores them.
"""

from __future__ import annotations

import datetime as dt
import json
import uuid

import pytest
from daimon.core._models import WriteProof
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.stores.domain import WorkspaceMoveMapRow
from daimon.core.stores.workspace_move import (
    find_mapped_ids,
    id_map_from_rows,
    list_map,
    matches_workspace_move,
    rewrite_stored_ids,
    upsert_map_entry,
)
from daimon.core.workspace_move import IdMap, WorkspaceMoveError
from daimon.testing.factories import make_account, make_platform_principal, make_tenant
from sqlalchemy import insert, select, text
from sqlalchemy.ext.asyncio import AsyncSession

from ..factories.write_proofs import proof_evidence, proof_values

OLD_AGENT = "agent_016MzruaN19jjMqbk8DbNz9H"
NEW_AGENT = "agent_01NEWzruaN19jjMqbk8DbNz9"
OLD_SKILL = "skill_013q4twGUn8YX5WTfcne3fpP"
NEW_SKILL = "skill_01NEW4twGUn8YX5WTfcne3fp"
OLD_VERSION = "1796271176857421"
NEW_VERSION = "1796390000000001"
ID_MAP = IdMap(
    ids={OLD_AGENT: NEW_AGENT, OLD_SKILL: NEW_SKILL}, versions={OLD_VERSION: NEW_VERSION}
)


async def _seed(session: AsyncSession) -> uuid.UUID:
    tenant = await make_tenant(session)
    account = await make_account(session, tenant=tenant)
    await session.execute(
        text(
            "INSERT INTO agent_skill_follows (tenant_id, agent_id, skill_id, follow) "
            "VALUES (:t, :agent, :skill, true)"
        ),
        {"t": tenant.id, "agent": OLD_AGENT, "skill": OLD_SKILL},
    )
    await session.execute(
        text(
            "INSERT INTO skill_sizes (tenant_id, skill_id, version, name, total_bytes, "
            "largest_file_bytes, file_count, text_only) "
            "VALUES (:t, :skill, :version, 'demo', 1, 1, 1, true)"
        ),
        {"t": tenant.id, "skill": OLD_SKILL, "version": OLD_VERSION},
    )
    config = {"skills": [{"skill_id": OLD_SKILL, "version": OLD_VERSION}], "note": OLD_AGENT}
    await session.execute(
        text(
            "INSERT INTO agent_drafts (tenant_id, agent_id, account_id, base_version, "
            "base_config, config) VALUES (:t, :agent, :account, 3, CAST(:c AS jsonb), "
            "CAST(:c AS jsonb))"
        ),
        {"t": tenant.id, "agent": OLD_AGENT, "account": account.id, "c": json.dumps(config)},
    )
    await session.execute(
        text(
            "INSERT INTO workspace_members (tenant_id, platform_user_id, role_ids) "
            "VALUES (:t, 'u1', CAST(:roles AS text[]))"
        ),
        {"t": tenant.id, "roles": [OLD_AGENT, "1234567890123456789"]},
    )
    return tenant.id


async def test_rewrite_changes_every_stored_copy_and_leaves_none(db_session: AsyncSession) -> None:
    await _seed(db_session)

    report = await rewrite_stored_ids(db_session, ID_MAP)

    assert await find_mapped_ids(db_session, ID_MAP) == {}, "no mapped old ID or version is left"
    follow = (
        await db_session.execute(text("SELECT agent_id, skill_id FROM agent_skill_follows"))
    ).one()
    assert tuple(follow) == (NEW_AGENT, NEW_SKILL), "plain text columns are rewritten"
    size = (await db_session.execute(text("SELECT skill_id, version FROM skill_sizes"))).one()
    assert tuple(size) == (NEW_SKILL, NEW_VERSION), "a version column is rewritten"
    config = (await db_session.execute(text("SELECT config FROM agent_drafts"))).scalar_one()
    assert config == {
        "skills": [{"skill_id": NEW_SKILL, "version": NEW_VERSION}],
        "note": NEW_AGENT,
    }, "IDs and versions inside JSON are rewritten and the document stays JSON"
    roles = (await db_session.execute(text("SELECT role_ids FROM workspace_members"))).scalar_one()
    assert roles == [NEW_AGENT, "1234567890123456789"], "array elements are rewritten, others kept"
    assert report.refused == [], "no guard refused a row"
    assert report.rows_by_column["agent_drafts.config"] == 1, "the report counts rows per column"


async def test_rewrite_with_the_inverse_map_restores_the_old_ids(db_session: AsyncSession) -> None:
    await _seed(db_session)
    before = (await db_session.execute(text("SELECT config FROM agent_drafts"))).scalar_one()
    inverse = IdMap(
        ids={new: old for old, new in ID_MAP.ids.items()},
        versions={new: old for old, new in ID_MAP.versions.items()},
    )

    await rewrite_stored_ids(db_session, ID_MAP)
    await rewrite_stored_ids(db_session, inverse)

    after = (await db_session.execute(text("SELECT config FROM agent_drafts"))).scalar_one()
    assert after == before, "undo is the same rewrite with the map turned around"
    assert await find_mapped_ids(db_session, inverse) == {}, "no new ID is left after undo"


async def test_rewrite_and_undo_cover_more_rows_than_one_batch(db_session: AsyncSession) -> None:
    tenant = await make_tenant(db_session)
    # 1,200 rows name the agent, 300 do not: the column is read and written
    # back in several batches.
    await db_session.execute(
        text(
            "INSERT INTO workspace_members (tenant_id, platform_user_id, role_ids) "
            "SELECT :t, 'u' || n, CASE WHEN n <= 1200 "
            "THEN ARRAY[:agent, 'r' || n] ELSE ARRAY['r' || n] END "
            "FROM generate_series(1, 1500) AS n"
        ),
        {"t": tenant.id, "agent": OLD_AGENT},
    )
    inverse = IdMap(ids={NEW_AGENT: OLD_AGENT})

    async def holding(agent: str) -> int:
        return (
            await db_session.execute(
                text("SELECT count(*) FROM workspace_members WHERE :agent = ANY(role_ids)"),
                {"agent": agent},
            )
        ).scalar_one()

    report = await rewrite_stored_ids(db_session, ID_MAP)

    assert report.rows_by_column == {"workspace_members.role_ids": 1200}, (
        "every row naming the agent is rewritten, across batches, and no other"
    )
    assert (await holding(OLD_AGENT), await holding(NEW_AGENT)) == (0, 1200), "none is missed"
    assert await find_mapped_ids(db_session, ID_MAP) == {}, "the rescan reads every batch too"

    await rewrite_stored_ids(db_session, inverse)

    assert (await holding(OLD_AGENT), await holding(NEW_AGENT)) == (1200, 0), (
        "undo puts every old ID back"
    )


async def test_map_entries_are_upserted_and_split_into_ids_and_versions(
    db_session: AsyncSession,
) -> None:
    await upsert_map_entry(
        db_session,
        WorkspaceMoveMapRow(kind="agent", old_id=OLD_AGENT, new_id="x", source_version="1"),
    )
    await upsert_map_entry(
        db_session,
        WorkspaceMoveMapRow(kind="agent", old_id=OLD_AGENT, new_id=NEW_AGENT, source_version="2"),
    )
    await upsert_map_entry(
        db_session,
        WorkspaceMoveMapRow(
            kind="skill_version", old_id=OLD_VERSION, new_id=NEW_VERSION, source_version=OLD_SKILL
        ),
    )

    rows = await list_map(db_session)

    assert id_map_from_rows(rows, tenant_ids=[]) == IdMap(
        ids={OLD_AGENT: NEW_AGENT}, versions={OLD_VERSION: NEW_VERSION}
    ), "a re-copy replaces the entry; versions are kept apart from IDs"


@pytest.mark.parametrize(
    "thread_id",
    [
        pytest.param("'routine:' || :agent || ':' || n", id="id_inside_text"),
        pytest.param(":agent", id="id_as_whole_value"),
    ],
)
async def test_rows_a_guard_refuses_are_reported_and_do_not_block_the_check(
    db_session: AsyncSession, thread_id: str
) -> None:
    tenant = await make_tenant(db_session)
    erased = uuid.uuid4()
    # 700 rows: the refused one is met while the column is still being read,
    # in a write batch flushed before the last rows arrive. A whole-value ID
    # takes the one-statement rewrite first, which the refusal turns back.
    await db_session.execute(
        text(
            "INSERT INTO thread_lease (id, tenant_id, platform, channel_id, thread_id, "
            "account_id) SELECT gen_random_uuid(), :t, 'discord', 'c' || n, "
            f"{thread_id}, CASE WHEN n = 300 THEN :owner END "
            "FROM generate_series(1, 700) AS n"
        ),
        {"t": tenant.id, "agent": OLD_AGENT, "owner": str(erased)},
    )
    await db_session.execute(
        text("INSERT INTO erased_account (account_id) VALUES (:a)"), {"a": erased}
    )

    report = await rewrite_stored_ids(db_session, ID_MAP)

    holders = {
        token: list(
            (
                await db_session.execute(
                    text("SELECT account_id FROM thread_lease WHERE thread_id LIKE :token"),
                    {"token": f"%{token}%"},
                )
            ).scalars()
        )
        for token in (OLD_AGENT, NEW_AGENT)
    }
    assert holders[OLD_AGENT] == [str(erased)], "the erased account's row keeps its old ID"
    assert len(holders[NEW_AGENT]) == 699, "every other row is rewritten"
    assert [row.column for row in report.refused] == ["thread_lease.thread_id"], (
        "the refused row is reported once"
    )
    assert report.rows_by_column == {"thread_lease.thread_id": 699}, (
        "the rewritten rows are counted"
    )
    assert await find_mapped_ids(db_session, ID_MAP, refused=report.refused) == {}, (
        "a refused row does not count as an ID left behind"
    )


@pytest.mark.fresh_schema
async def test_a_row_older_than_a_not_valid_check_is_reported_and_kept(
    db_session: AsyncSession,
) -> None:
    from datetime import UTC, datetime

    from daimon.core._models import TurnOutcome
    from sqlalchemy import insert

    tenant = await make_tenant(db_session)
    now = datetime.now(UTC)
    legacy, current = uuid.uuid4(), uuid.uuid4()
    await db_session.execute(
        text("ALTER TABLE turn_outcomes DROP CONSTRAINT ck_turn_outcomes_origin")
    )
    for row_id, origin in ((legacy, "worker"), (current, "chat")):
        await db_session.execute(
            insert(TurnOutcome).values(
                id=row_id,
                tenant_id=tenant.id,
                platform="discord",
                origin=origin,
                agent_id=OLD_AGENT,
                reason="completed",
                started_at=now,
                ended_at=now,
                duration_ms=0,
                recovered=False,
                release="historical",
                usage_refs=[],
            )
        )
    # Production added this check NOT VALID after rows with the old origin existed.
    await db_session.execute(
        text(
            "ALTER TABLE turn_outcomes ADD CONSTRAINT ck_turn_outcomes_origin "
            "CHECK (origin IN ('chat', 'routine', 'relay', 'handoff')) NOT VALID"
        )
    )

    report = await rewrite_stored_ids(db_session, ID_MAP)

    rows = (await db_session.execute(text("SELECT id, agent_id FROM turn_outcomes"))).all()
    agents = {row.id: row.agent_id for row in rows}
    assert agents == {legacy: OLD_AGENT, current: NEW_AGENT}, (
        "the row the check refuses keeps its old ID; the rest of the column is rewritten"
    )
    assert [row.column for row in report.refused] == ["turn_outcomes.agent_id"], (
        "the refused row is reported"
    )
    assert await find_mapped_ids(db_session, ID_MAP, refused=report.refused) == {}, (
        "a refused row does not count as an ID left behind"
    )


async def test_derived_agent_uuids_move_with_the_agent(db_session: AsyncSession) -> None:
    tenant = await make_tenant(db_session)
    old_uuid = derive_agent_uuid(tenant_id=tenant.id, ma_agent_id=OLD_AGENT)
    await db_session.execute(
        text(
            "INSERT INTO agent_memory_store (tenant_id, agent_id, memory_store_id) "
            "VALUES (:t, :agent, 'memstore_01OLDzruaN19jjMqbk8DbNz9')"
        ),
        {"t": tenant.id, "agent": old_uuid},
    )
    id_map = id_map_from_rows(
        [WorkspaceMoveMapRow(kind="agent", old_id=OLD_AGENT, new_id=NEW_AGENT, source_version="1")],
        tenant_ids=[tenant.id],
    )

    await rewrite_stored_ids(db_session, id_map)

    stored = (
        await db_session.execute(text("SELECT agent_id FROM agent_memory_store"))
    ).scalar_one()
    assert stored == derive_agent_uuid(tenant_id=tenant.id, ma_agent_id=NEW_AGENT), (
        "a row keyed by the derived agent UUID follows the agent to its new ID"
    )
    assert await find_mapped_ids(db_session, id_map) == {}, "no old derived UUID is left"


async def test_workspace_move_keeps_original_signed_approval(db_session: AsyncSession) -> None:
    tenant = await make_tenant(db_session)
    principal = await make_platform_principal(
        db_session, tenant=tenant, platform="discord", external_id="requester"
    )
    table = WriteProof.__table__
    proof = proof_values(tenant.id, principal.account_id, principal.id) | {
        "agent_id": derive_agent_uuid(tenant_id=tenant.id, ma_agent_id=OLD_AGENT),
        "arguments": json.dumps({"agent": OLD_AGENT}, separators=(",", ":")),
        "evidence": proof_evidence(principal.id, provider_session=f"provider-{OLD_AGENT}"),
    }
    await db_session.execute(insert(table).values(proof))
    id_map = id_map_from_rows(
        [WorkspaceMoveMapRow(kind="agent", old_id=OLD_AGENT, new_id=NEW_AGENT, source_version="1")],
        tenant_ids=[tenant.id],
    )
    await rewrite_stored_ids(db_session, id_map)
    assert await find_mapped_ids(db_session, id_map) == {}
    assert (await db_session.execute(select(table))).mappings().one() == proof


async def test_workspace_move_requires_one_exact_copy_after_issue(db_session: AsyncSession) -> None:
    tenant = uuid.uuid4()
    move = WorkspaceMoveMapRow(kind="agent", old_id=OLD_AGENT, new_id=NEW_AGENT, source_version="1")
    await upsert_map_entry(db_session, move)
    old = str(derive_agent_uuid(tenant_id=tenant, ma_agent_id=OLD_AGENT))
    new = str(derive_agent_uuid(tenant_id=tenant, ma_agent_id=NEW_AGENT))
    copied = (
        await db_session.execute(text("SELECT copied_at FROM workspace_move_map"))
    ).scalar_one()

    async def matches(
        signed: str = old, current: str = new, issued: dt.datetime = copied - dt.timedelta(days=1)
    ) -> bool:
        return await matches_workspace_move(
            db_session, tenant_id=tenant, signed_id=signed, current_id=current, issued_at=issued
        )

    assert await matches()
    assert not await matches(issued=copied)
    assert not await matches(
        signed=str(derive_agent_uuid(tenant_id=uuid.uuid4(), ma_agent_id=OLD_AGENT))
    )
    assert not await matches(current=str(uuid.uuid4()))
    await upsert_map_entry(db_session, move.model_copy(update={"old_id": "agent_01" + "C" * 22}))
    assert not await matches(), "two sources name this destination"


async def test_rewrite_refuses_when_a_workflow_spec_names_a_moved_resource(
    db_session: AsyncSession,
) -> None:
    tenant = await make_tenant(db_session)
    await db_session.execute(
        text(
            "INSERT INTO workflows (id, tenant_id, name, draft_spec) "
            "VALUES (:id, :t, 'w', CAST(:spec AS json))"
        ),
        {"id": uuid.uuid4(), "t": tenant.id, "spec": json.dumps({"agent": OLD_AGENT})},
    )

    with pytest.raises(WorkspaceMoveError, match="workflow specs"):
        await rewrite_stored_ids(db_session, ID_MAP)
