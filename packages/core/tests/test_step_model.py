"""A workflow step's own model on its lane's revision (`thread_models.step_revision`)."""

from __future__ import annotations

import uuid
from datetime import UTC, datetime
from typing import cast

import pytest
from daimon.core.channel_backend import channel_ref, current_backend
from daimon.core.selfhosted_models import refresh_catalog
from daimon.core.stores import mux_state
from daimon.core.stores.domain import AgentBackendRevision
from daimon.core.thread_models import step_revision
from daimon.core.turn.errors import AdmissionDenied
from mux.contracts.config import BackendConfig, ConfigRevision, resolve_default
from mux.contracts.profile import Effort
from mux.profiles.selfhosted import LOOP
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from .test_selfhosted_models import ASTRA, ENVIRON, FLASH, LOCAL, NOW, FakeHarness, selfhosted_setup


async def _lane(
    db_session: AsyncSession,
    factory: async_sessionmaker[AsyncSession],
    model: str,
    effort: Effort | None = None,
) -> ConfigRevision:
    """A self-hosted channel pin in a tenant whose harness offers ASTRA, FLASH and LOCAL."""
    setup = await selfhosted_setup(db_session)
    async with FakeHarness([ASTRA, FLASH, LOCAL]).client() as http:
        await refresh_catalog(factory, setup, http=http, environ=ENVIRON, now=datetime.now(UTC))
    selection = BackendConfig(
        backend=LOOP.provider, profile=LOOP.profile_id, model=model, effort=effort
    )
    channel = channel_ref(setup.tenant_id, "discord", "C1")
    return await mux_state.put_config_revision(
        db_session, ConfigRevision.create(channel, 1, resolve_default(selection))
    )


async def test_a_pinned_lane_runs_an_offered_step_model_as_a_revision_of_its_own(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    """A new revision on the step's model, found again by content; the channel's pin stays."""
    lane = await _lane(db_session, db_session_factory, model=ASTRA["id"], effort="high")
    step = await step_revision(db_session, lane, FLASH["id"], settings=None)
    again = await step_revision(db_session, lane, FLASH["id"], settings=None)
    kept = await step_revision(db_session, lane, ASTRA["id"], settings=None)
    assert (step.model, step.local) == (FLASH["id"], 2), "the step's model, at a new number"
    assert step.effort is None, "an effort the step's model doesn't take is dropped"
    assert step.digest == step.content_digest(), "a real revision, valid wherever it is read"
    assert again == step, "a later step on that model reuses it"
    assert kept is lane, "the lane's own model is the lane's revision"
    assert await current_backend(db_session, lane.channel) == lane, "the pin is unchanged"
    assert await mux_state.config_origin(db_session, lane.channel, step.local) == "step"


async def test_a_model_the_provider_does_not_offer_is_refused(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    lane = await _lane(db_session, db_session_factory, model=ASTRA["id"])
    with pytest.raises(AdmissionDenied) as refused:
        await step_revision(db_session, lane, "openrouter/none/unlisted", settings=None)
    assert (refused.value.cause, refused.value.provider) == ("model_unavailable", LOOP.provider)


async def test_an_agents_lane_keeps_its_agent_association(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    """Preparation recovers the same agent revision from the step's revision."""
    pinned = await _lane(db_session, db_session_factory, model=ASTRA["id"])
    own = AgentBackendRevision(
        tenant_id=uuid.UUID(pinned.channel.tenant_id), agent_id=uuid.uuid4(), local=1,
        backend=LOOP.provider, model=ASTRA["id"], agent_name="helper", preview_digest="p",
        digest="d", previous_local=None, created_at=NOW,
    )  # fmt: skip
    lane = await mux_state.put_config_revision(
        db_session,
        ConfigRevision.create(pinned.channel, 2, pinned),
        origin="agent",
        agent_revision=own,
    )
    step = await step_revision(db_session, lane, LOCAL["id"], settings=None)
    assert await mux_state.config_origin(db_session, lane.channel, step.local) == "agent"
    assert await mux_state.config_agent_id(db_session, lane.channel, step.local) == own.agent_id


async def test_a_claude_lane_is_unchanged() -> None:
    """A Claude step's model is its session's override (`HeadlessLaneTurn`)."""
    lane = ConfigRevision.create(
        channel_ref(uuid.uuid4(), "discord", "C1"), 1, resolve_default(None)
    )
    session = cast("AsyncSession", None)  # nothing is read
    assert await step_revision(session, lane, "claude-opus-5-5", settings=None) is lane
