import json
from datetime import UTC, datetime, timedelta
from uuid import UUID

import pytest
from daimon.core.member_reloads import MemberState
from daimon.core.signed_contents import ScanFacts
from daimon.core.stores.discord_raw_facts import Member
from daimon.core.stores.discord_signed_evidence import (
    mirror_matches,
)
from daimon.core.stores.workspace_members import replace_members, upsert_member
from daimon.testing.factories import make_tenant
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

_NOW = datetime(2026, 1, 1, tzinfo=UTC)

EVIDENCE_CLOCK = text("""
    SELECT set_config('search_path', current_schema() || ', pg_catalog, public', true),
           set_config('test.evidence_clock', :now, true)
""")


def _at(seconds: int) -> datetime:
    return _NOW + timedelta(seconds=seconds)


async def _clock(session: AsyncSession, seconds: int) -> None:
    await session.execute(EVIDENCE_CLOCK, {"now": _at(seconds).isoformat()})


@pytest.fixture
async def sessions(
    db_clean: None, db_committing_engine: AsyncEngine
) -> async_sessionmaker[AsyncSession]:
    sessions = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    async with sessions.begin() as session:
        await session.execute(
            text("""
            CREATE OR REPLACE FUNCTION clock_timestamp() RETURNS timestamptz LANGUAGE sql
            AS $$ SELECT current_setting('test.evidence_clock')::timestamptz $$
        """)
        )
    return sessions


async def store_certificate(
    session: AsyncSession,
    *,
    tenant_id: UUID,
    generation: int,
    owner_key: int,
    bot_user_id: str,
    contents_sha256: bytes,
    scan_facts: ScanFacts,
    started: int,
    confirmed: int,
) -> None:
    """Put the row in place that an older bot version may still write."""
    await session.execute(
        text("""
            INSERT INTO discord_signed_evidence AS proof
                (tenant_id, certification, generation, holder_owner_key, bot_user_id,
                 contents_sha256, scan_facts, scan_started_at, confirmed_at)
            VALUES (:tenant,
                    nextval(pg_get_serial_sequence('discord_signed_evidence', 'certification')),
                    :generation, :owner, :bot, :digest, CAST(:facts AS jsonb), :started, :confirmed)
            ON CONFLICT (tenant_id) DO UPDATE SET
                certification = excluded.certification, generation = excluded.generation,
                holder_owner_key = excluded.holder_owner_key, bot_user_id = excluded.bot_user_id,
                contents_sha256 = excluded.contents_sha256, scan_facts = excluded.scan_facts,
                scan_started_at = excluded.scan_started_at, confirmed_at = excluded.confirmed_at
        """),
        {
            "tenant": tenant_id,
            "generation": generation,
            "owner": owner_key,
            "bot": bot_user_id,
            "digest": contents_sha256,
            "facts": json.dumps(stored_scan_facts(scan_facts)),
            "started": _at(started),
            "confirmed": _at(confirmed),
        },
    )


def stored_scan_facts(facts: ScanFacts) -> dict[str, object]:
    return {
        "v": 3,
        "categories": dict(facts.categories),
        "preview_features": list(facts.preview_features),
    }


async def renew_certificate(session: AsyncSession, tenant_id: UUID, confirmed: int) -> None:
    await session.execute(
        text("UPDATE discord_signed_evidence SET confirmed_at = :at WHERE tenant_id = :tenant"),
        {"at": _at(confirmed), "tenant": tenant_id},
    )


async def withdraw_certificate(session: AsyncSession, tenant_id: UUID) -> None:
    await session.execute(
        text("""
            UPDATE discord_signed_evidence SET
                certification = certification + 1, generation = NULL, holder_owner_key = NULL,
                bot_user_id = NULL, contents_sha256 = NULL, scan_facts = NULL,
                scan_started_at = NULL, confirmed_at = NULL
            WHERE tenant_id = :tenant
        """),
        {"tenant": tenant_id},
    )


@pytest.mark.parametrize("defect", ["incomplete", "missing", "extra", "null", "different", None])
async def test_mirror_matches_the_complete_human_roster(
    sessions: async_sessionmaker[AsyncSession], defect: str | None
) -> None:
    members = (Member("2", ("4", "3")), Member("5", ()), Member("11", ("4",), is_bot=True))
    async with sessions.begin() as session:
        tenant = await make_tenant(session)
        mirror = {"2": MemberState(False, ("3", "4", "4")), "5": MemberState(False, ())}
        if defect == "missing":
            del mirror["5"]
        elif defect == "extra":
            mirror["9"] = MemberState(False, ())
        elif defect == "null":
            mirror["5"] = MemberState(False, None)
        elif defect == "different":
            mirror["2"] = MemberState(False, ("3",))
        if defect == "incomplete":
            for member_id, state in mirror.items():
                await upsert_member(
                    session,
                    tenant_id=tenant.id,
                    platform_user_id=member_id,
                    is_admin=state.is_admin,
                    role_ids=state.role_ids,
                    now=_NOW,
                )
        else:
            await replace_members(
                session, tenant_id=tenant.id, members=mirror, workspace_name="example", now=_NOW
            )
    async with sessions() as session:
        assert await mirror_matches(session, tenant.id, members) is (defect is None), (
            "the entire synchronized mirror must agree, including users outside any subset"
        )
