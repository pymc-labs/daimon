"""An agent's list says its session holds company data only while it does."""

from __future__ import annotations

from dataclasses import replace

import pytest
from daimon.adapters.mcp.auth.resolver import AuthIdentity
from daimon.adapters.mcp.runtime import McpRuntime
from daimon.adapters.mcp.tools._company_note import AGENT_NOTE, agent_note
from daimon.core.config import Settings
from daimon.core.scope import DeploymentDefault
from daimon.core.stores.domain import Role
from daimon.core.stores.turn_origins import bind_origin_session

from packages.adapters.mcp.tests.test_personal_decision import evidence_time as evidence_time
from packages.core.tests.conftest import origin_clock as origin_clock
from packages.core.tests.test_door_decision import DECLARATION_SKEW, skewed_declaration
from packages.core.tests.test_door_decision import read_setup as read_setup
from packages.core.tests.test_personal_access import pinned_identity as pinned_identity
from packages.core.tests.test_signed_evidence import certified_room as certified_room
from packages.core.tests.test_signed_evidence import sessions as sessions


@pytest.mark.parametrize("read_setup", [True], indirect=True)
async def test_the_agent_s_line_shows_only_while_its_session_holds_the_receiver(read_setup):
    setup = read_setup
    settings = setup.request["settings"]
    caller = setup.issued.facts.authority
    runtime = McpRuntime(
        session_factory=setup.sessions,
        client=setup.request["client"],
        settings=settings,
        deployment_default=DeploymentDefault(environment_name=None),
    )

    async def note(grant: str | None = setup.snapshot.chat_session_id) -> str | None:
        return await agent_note(
            runtime,
            AuthIdentity(
                tenant_id=caller.tenant_id,
                account_id=caller.account_id,
                role=Role.USER,
                chat_session_id=grant,
            ),
        )

    assert await note() == AGENT_NOTE
    assert await note(None) is None, "a coding key has no session"
    assert await note("another-session") is None, "a session elsewhere says nothing of this one"

    declared = runtime
    for change in DECLARATION_SKEW:
        runtime = replace(declared, settings=skewed_declaration(settings, change))
        listed = change != "remove-agent"
        assert await note() == (AGENT_NOTE if listed else None), f"calls follow {change} at once"
    runtime = declared

    bare = {"declared_receivers": (), "receiver_vault_id": None}
    config = setup.snapshot.model_copy(update=bare).model_dump(mode="json")
    await setup.change_mapping(effective_config=config)
    assert await note() is None, "this session was given no receiver"

    # A hosted session keeps no such record; its turn names what it was given.
    await setup.change_mapping(effective_config=None)
    assert await note() is None
    async with setup.sessions.begin() as session:
        await bind_origin_session(
            session,
            origin_id=setup.origin.id,
            chat_session_id=setup.snapshot.chat_session_id,
            hosted_receivers=("tools",),
        )
    assert await note() == AGENT_NOTE

    removed = {"database": settings.database, "mcp": settings.mcp}
    runtime = replace(runtime, settings=Settings.model_validate(removed))
    assert await note() is None, "the operator took the receiver away"
