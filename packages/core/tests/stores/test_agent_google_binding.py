"""Real-DB tests for agent_google_binding store. KEEP-AS-IS(GH-03 is a GitHub issue tracker ref, not an internal designator)"""

from __future__ import annotations

import uuid
from datetime import UTC, datetime

import pytest
from cryptography.fernet import Fernet
from daimon.core._models import AgentGoogleBinding, LeadIntakeConfig
from daimon.core.errors import StoreError
from daimon.core.github_credentials import build_multifernet
from daimon.core.lead_intake import IntakeConfig
from daimon.core.stores.agent_google_binding import (
    get_agent_google_binding,
    upsert_agent_google_binding,
)
from daimon.core.stores.domain import AgentGoogleBindingRow
from daimon.core.stores.lead_intake import IntakeStore
from daimon.testing.factories import make_tenant
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker


@pytest.mark.asyncio
async def test_get_agent_google_binding_returns_none_when_empty(
    db_session: AsyncSession,
) -> None:
    result = await get_agent_google_binding(
        db_session,
        agent_id=uuid.uuid4(),
    )
    assert result is None, "store returns None for unbound agent"


@pytest.mark.asyncio
async def test_get_agent_google_binding_returns_row_when_populated(
    db_session: AsyncSession,
) -> None:
    agent_id = uuid.uuid4()
    db_session.add(
        AgentGoogleBinding(
            agent_id=agent_id,
            email="user@example.com",
            scopes=["https://www.googleapis.com/auth/calendar.readonly"],
        )
    )
    await db_session.flush()

    result = await get_agent_google_binding(db_session, agent_id=agent_id)
    assert result is not None, "store returns a row when binding exists"
    assert isinstance(result, AgentGoogleBindingRow), "store returns Pydantic, not ORM"
    assert result.agent_id == agent_id, "agent_id round-trips"
    assert result.email == "user@example.com", "email round-trips"
    assert result.scopes == ("https://www.googleapis.com/auth/calendar.readonly",), (
        "scopes coerced to tuple[str, ...]"
    )


@pytest.mark.asyncio
async def test_store_returns_pydantic_not_orm(db_session: AsyncSession) -> None:
    agent_id = uuid.uuid4()
    db_session.add(
        AgentGoogleBinding(
            agent_id=agent_id,
            email="x@y.z",
            scopes=["scope-a"],
        )
    )
    await db_session.flush()
    result = await get_agent_google_binding(db_session, agent_id=agent_id)
    assert result is not None
    # Pydantic models are frozen; assignment should fail
    with pytest.raises((TypeError, ValueError)):
        result.email = "other@y.z"  # type: ignore[misc]


@pytest.mark.asyncio
async def test_upsert_agent_google_binding_inserts_row_when_unbound(
    db_session: AsyncSession,
) -> None:
    agent_id = uuid.uuid4()

    result = await upsert_agent_google_binding(
        db_session,
        agent_id=agent_id,
        email="op@example.com",
        scopes=["https://www.googleapis.com/auth/calendar"],
    )

    assert isinstance(result, AgentGoogleBindingRow), "store returns Pydantic, not ORM"
    assert result.agent_id == agent_id, "agent_id round-trips"
    assert result.email == "op@example.com", "email round-trips"
    assert result.scopes == ("https://www.googleapis.com/auth/calendar",), (
        "scopes round-trip as a tuple in declared order"
    )


@pytest.mark.asyncio
async def test_upsert_agent_google_binding_replaces_existing_row_and_bumps_updated_at(
    db_session: AsyncSession,
) -> None:
    agent_id = uuid.uuid4()

    first = await upsert_agent_google_binding(
        db_session,
        agent_id=agent_id,
        email="one@example.com",
        scopes=["scope-a"],
    )
    # Commit so the second upsert runs in a fresh transaction: `func.now()` is
    # transaction-scoped in Postgres, so without a commit both calls would
    # see the same timestamp, as they do across two real CLI-driven sessions.
    await db_session.commit()

    second = await upsert_agent_google_binding(
        db_session,
        agent_id=agent_id,
        email="two@example.com",
        scopes=["scope-b", "scope-c"],
    )

    assert second.email == "two@example.com", "second upsert replaces email"
    assert second.scopes == ("scope-b", "scope-c"), "second upsert replaces scopes"
    assert second.created_at == first.created_at, "created_at is preserved across upsert"
    assert second.updated_at > first.created_at, "updated_at is bumped past the original created_at"

    row_count = await db_session.scalar(
        select(func.count())
        .select_from(AgentGoogleBinding)
        .where(AgentGoogleBinding.agent_id == agent_id)
    )
    assert row_count == 1, "row count for the agent stays 1 after a second bind"


@pytest.mark.asyncio
async def test_upsert_agent_google_binding_round_trips_single_scope(
    db_session: AsyncSession,
) -> None:
    agent_id = uuid.uuid4()

    result = await upsert_agent_google_binding(
        db_session,
        agent_id=agent_id,
        email="solo@example.com",
        scopes=["scope-only"],
    )

    assert result.scopes == ("scope-only",), "single-element scope list round-trips as a tuple"


@pytest.mark.asyncio
async def test_upsert_agent_google_binding_rejects_empty_scopes(
    db_session: AsyncSession,
) -> None:
    with pytest.raises(StoreError, match="scopes"):
        await upsert_agent_google_binding(
            db_session,
            agent_id=uuid.uuid4(),
            email="nobody@example.com",
            scopes=[],
        )


async def _lead_intake_reads(
    sessions: async_sessionmaker[AsyncSession], mailbox: str, recipients: tuple[str, ...]
) -> None:
    async with sessions() as session, session.begin():
        tenant = await make_tenant(session)
    store = IntakeStore(sessions, build_multifernet((Fernet.generate_key().decode(),)), tenant.id)
    await store.configure(
        IntakeConfig(
            agent_id=uuid.uuid4(),
            guild_id="1",
            channel_id="2",
            gmail_mailbox=mailbox,
            source_connection_id="gmail-1",
            crm_connection_id="crm-1",
            portal_id="3",
            recipients=recipients,
            reconciliation_start=datetime.now(UTC),
        ),
        {"hubspot_access_token": "synthetic"},
    )


@pytest.mark.parametrize(
    "email", ["mailbox@example.test", " Mailbox@Example.TEST ", "intake@example.test"]
)
async def test_no_agent_is_bound_to_a_mailbox_lead_intake_reads(
    db_session_factory: async_sessionmaker[AsyncSession], email: str
) -> None:
    await _lead_intake_reads(
        db_session_factory, "mailbox@example.test", ("intake@example.test", "sales@example.test")
    )
    agent_id = uuid.uuid4()
    async with db_session_factory() as session:
        with pytest.raises(StoreError, match="lead intake reads that mailbox"):
            await upsert_agent_google_binding(
                session,
                agent_id=agent_id,
                email=email,
                scopes=["https://www.googleapis.com/auth/drive"],
            )
        assert await get_agent_google_binding(session, agent_id=agent_id) is None
        other = await upsert_agent_google_binding(
            session,
            agent_id=agent_id,
            email="person@example.test",
            scopes=["https://www.googleapis.com/auth/drive"],
        )
    assert other.email == "person@example.test", "any other address still binds"


#: Lead intake settings lead intake itself could not load (`IntakeConfig`).
UNREADABLE: list[object] = [
    {"gmail_mailbox": 7},
    [{"gmail_mailbox": "mailbox@example.test"}],
    "mailbox@example.test",
]


def _whole(**fields: object) -> dict[str, object]:
    """A lead intake setting as stored, with `fields` in place of its own."""
    setting = IntakeConfig(
        agent_id=uuid.uuid4(),
        guild_id="1",
        channel_id="2",
        gmail_mailbox="mailbox@example.test",
        source_connection_id="gmail-1",
        crm_connection_id="crm-1",
        portal_id="3",
        recipients=("intake@example.test",),
        reconciliation_start=datetime.now(UTC),
    ).model_dump(mode="json")
    return {**setting, **fields}


@pytest.mark.parametrize(
    "setting",
    [
        *UNREADABLE,
        _whole(gmail_mailbox="   "),
        _whole(recipients="intake@example.test"),
        _whole(recipients=["intake@example.test", 7]),
    ],
    ids=["mailbox-not-text", "a-list", "text", "blank-mailbox", "recipients-text", "recipient-7"],
)
async def test_an_unreadable_lead_intake_setting_binds_nothing(
    db_session_factory: async_sessionmaker[AsyncSession], setting: object
) -> None:
    async with db_session_factory() as session, session.begin():
        tenant = await make_tenant(session)
        session.add(
            LeadIntakeConfig(tenant_id=tenant.id, config=setting, encrypted_credentials=b"x")
        )
    async with db_session_factory() as session:
        with pytest.raises(StoreError, match="lead intake's mailboxes could not be read"):
            await upsert_agent_google_binding(
                session,
                agent_id=uuid.uuid4(),
                email="person@example.test",
                scopes=["https://www.googleapis.com/auth/drive"],
            )
