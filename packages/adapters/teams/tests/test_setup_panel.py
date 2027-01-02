"""The `setup` panel and setup conversations, driven through the real SDK route.

Only the outbound Bot Framework transport, MA and the MA turn itself are faked.
"""

from __future__ import annotations

import json
import uuid
from collections.abc import AsyncIterator, Mapping
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from typing import Any
from unittest.mock import AsyncMock, patch

import pytest
import structlog
import structlog.testing
from daimon.adapters.teams import setup_card, setup_panel
from daimon.adapters.teams.http_service import TeamsHttpService
from daimon.adapters.teams.setup_card import ENDED
from daimon.core._models import (
    AgentGitHubGrant,
    GitHubAppInstallation,
    TenantGitHubRepo,
    ThreadSession,
)
from daimon.core.access_policy import TenantAccessPolicy
from daimon.core.constants import DEFAULT_AGENT_MODEL
from daimon.core.defaults.metadata import MA_METADATA_KEY_MANAGED
from daimon.core.errors import DaimonError
from daimon.core.ma_identity import derive_agent_uuid, derive_tenant_uuid
from daimon.core.scope import ChannelScopeRef
from daimon.core.setup_conversations import setup_thread_name
from daimon.core.stores.daimon_admins import change_grant
from daimon.core.stores.domain import ThreadAgentBindingRow
from daimon.core.stores.identity import mark_principal_foreign
from daimon.core.stores.mcp_tokens import get_mcp_token, list_mcp_tokens
from daimon.core.stores.platform_names import upsert_channel_names
from daimon.core.stores.scoped_config_write import set_fields
from daimon.core.stores.security_audit import list_events
from daimon.core.stores.tenants import get_tenant
from daimon.core.stores.thread_agent_bindings import list_active_bindings
from daimon.testing.access_policy import seed_access_policy
from daimon.testing.factories import make_platform_principal
from daimon.testing.ma_models import ma_agent
from mux.testing.drivers.anthropic.ma import FakeMAState, build_fake_anthropic, make_fake_ma_handler
from pydantic import HttpUrl, SecretStr
from sqlalchemy import select, text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from .conftest import (
    AAD_OBJECT_ID,
    CONVERSATION_ID,
    ENTRA_TENANT_ID,
    OTHER_AAD_OBJECT_ID,
    TeamsApiFake,
    build_teams_runtime,
    finish_turns,
    make_card_action,
    make_invoke,
    make_message_activity,
    notice_text,
    patched_turns,
    post_activity,
    running_service,
)

pytestmark = pytest.mark.usefixtures("entra_env", "stub_bot_token", "provisioned_tenant")
TENANT = derive_tenant_uuid(platform="teams", workspace_id=ENTRA_TENANT_ID)
DAIMON_ID, ANALYST_ID = "agent_daimon", "agent_analyst"
CREATE_REFUSED = "Only the team here can create an agent. Ask someone on the team."


def _ma_state() -> FakeMAState:
    state = FakeMAState()
    managed = {MA_METADATA_KEY_MANAGED: "true"}
    for agent in (
        ma_agent(id=DAIMON_ID, tenant_id=TENANT, name="daimon", metadata=managed),
        ma_agent(id=ANALYST_ID, tenant_id=TENANT, name="analyst"),
        ma_agent(id="agent_test_id", name="usual"),  # the patched admission's pick
    ):
        state.agents[agent.id] = agent.model_dump(mode="json")
    return state


@asynccontextmanager
async def _running(
    db_factory: async_sessionmaker[AsyncSession],
    fake: TeamsApiFake,
    admins: tuple[str, ...] = (),
    state: FakeMAState | None = None,
) -> AsyncIterator[tuple[TeamsHttpService, list[dict[str, Any]]]]:
    ma = build_fake_anthropic(make_fake_ma_handler(state or _ma_state()))
    runtime = build_teams_runtime(db_factory, anthropic=ma, admins=admins)
    runtime.settings.mcp.public_url = HttpUrl("https://mcp.example.test/mcp")
    runtime.settings.mcp.jwt_secret = SecretStr("s" * 48)
    with patched_turns() as turns:
        async with running_service(runtime, fake) as service:
            yield service, turns


async def _say(service: TeamsHttpService, text: str) -> None:
    await post_activity(service, make_message_activity(text=text, activity_id=f"a-{uuid.uuid4()}"))
    await finish_turns(service.turns)
    service.turns.draining = False


def _click(op: str, *, user: str = AAD_OBJECT_ID, **fields: object) -> dict[str, object]:
    return make_card_action("agent_setup", op, user=user, **fields)


def _dialog(
    kind: str, data: Mapping[str, object], *, user: str = AAD_OBJECT_ID
) -> dict[str, object]:
    return make_invoke(f"task/{kind}", {"data": dict(data)}, user=user)


async def _live(db_factory: async_sessionmaker[AsyncSession]) -> list[ThreadAgentBindingRow]:
    async with db_factory() as session:
        return await list_active_bindings(
            session, tenant_id=TENANT, platform="teams", parent_channel_id=CONVERSATION_ID
        )


async def test_setup_lists_every_agent_with_the_panel_actions(
    service_session_factory: async_sessionmaker[AsyncSession], teams_api_fake: TeamsApiFake
) -> None:
    async with _running(service_session_factory, teams_api_fake, admins=(AAD_OBJECT_ID,)) as (
        service,
        _,
    ):
        await _say(service, "setup")

    card = json.dumps(teams_api_fake.activity_requests[-1].body)
    assert "daimon" in card and "analyst" in card
    assert "Answers in this chat" in card, "the deployment default answers the chat"
    assert "New agent" in card and "Who answers where" in card


async def test_details_and_routing_replace_the_card_and_a_gone_agent_says_so(
    service_session_factory: async_sessionmaker[AsyncSession], teams_api_fake: TeamsApiFake
) -> None:
    async with service_session_factory.begin() as session:
        await set_fields(
            session,
            scope=ChannelScopeRef(tenant_id=TENANT, channel_id=CONVERSATION_ID),
            tenant_id=TENANT,
            agent_name="analyst",
            mode="agent",
        )
    async with _running(service_session_factory, teams_api_fake, admins=(AAD_OBJECT_ID,)) as (
        service,
        _,
    ):
        details = await post_activity(service, _click("details", agent="analyst"))
        routing = await post_activity(service, _click("routing"))
        gone = await post_activity(service, _click("details", agent="deleted-one"))

    assert details["type"] == "application/vnd.microsoft.card.adaptive"
    assert "Model:" in json.dumps(details) and "Use from your coding tools" in json.dumps(details)
    assert "Organisation default" in json.dumps(routing)
    assert setup_panel.GONE in json.dumps(gone), "the roster returns with a notice"


async def test_details_offers_a_member_no_coding_tools_button_that_could_only_refuse(
    db_session_factory: async_sessionmaker[AsyncSession], teams_api_fake: TeamsApiFake
) -> None:
    async with db_session_factory.begin() as session:
        await set_fields(
            session,
            scope=ChannelScopeRef(tenant_id=TENANT, channel_id=CONVERSATION_ID),
            tenant_id=TENANT,
            agent_name="analyst",
            mode="agent",
        )
        session.add(
            GitHubAppInstallation(
                installation_id=901,
                account_login="owner",
                repo_full_names=["owner/work"],
                app="github_app",
            )
        )
        session.add(
            TenantGitHubRepo(
                tenant_id=TENANT,
                repo_id=17,
                owner_id=9,
                installation_id=901,
                repo_full_name="owner/work",
                max_access="read",
                authorized_by_github_user_id=9,
                status="active",
            )
        )
        session.add(
            AgentGitHubGrant(
                tenant_id=TENANT,
                agent_id=derive_agent_uuid(tenant_id=TENANT, ma_agent_id=ANALYST_ID),
                repo_id=17,
                baseline_access="read",
                ceiling_access="read",
                is_working_repo=True,
            )
        )
    async with _running(db_session_factory, teams_api_fake) as (service, _):
        details = json.dumps(await post_activity(service, _click("details", agent="analyst")))

    assert "Model:" in details, "the member still reads the agent"
    assert "Use from your coding tools" not in details
    assert "Coding-tool access isn't set up" not in details
    assert "Set up " in details, "the way to ask for a change stays"
    assert "**analyst's repos**" in details and "owner/work" in details


async def test_routing_and_details_name_channels_from_the_stored_names_not_their_ids(
    db_session_factory: async_sessionmaker[AsyncSession], teams_api_fake: TeamsApiFake
) -> None:
    """Who answers where and Details say `Research` or a neutral label, never the Teams id."""
    named, unnamed = "19:research@thread.tacv2", "19:unseen@thread.tacv2"
    async with db_session_factory.begin() as session:
        await upsert_channel_names(
            session, tenant_id=TENANT, platform="teams", names={named: "Research"}
        )
        for channel, agent in ((named, "analyst"), (unnamed, "analyst")):
            await set_fields(
                session,
                scope=ChannelScopeRef(tenant_id=TENANT, channel_id=channel),
                tenant_id=TENANT,
                agent_name=agent,
                mode="agent",
                environment_name="lobby-env",
            )
    async with _running(db_session_factory, teams_api_fake, admins=(AAD_OBJECT_ID,)) as (
        service,
        _,
    ):
        routing = json.dumps(await post_activity(service, _click("routing")), ensure_ascii=False)
        details = json.dumps(
            await post_activity(service, _click("details", agent="analyst")), ensure_ascii=False
        )

    assert "Research → **analyst**" in routing and "Research → **lobby-env**" in routing
    assert "Channel name unavailable → **analyst**" in routing, "no stored name: a neutral label"
    answers_in = details.partition("**Answers in:** ")[2].partition('"')[0]
    assert sorted(answers_in.split(", ")) == ["Channel name unavailable", "Research"]
    for card in (routing, details):
        assert "19:" not in card, "no Teams conversation id"


@pytest.mark.parametrize("admin", [False, True], ids=["member", "admin"])
async def test_routing_hides_an_isolated_channels_environment_from_outside(
    service_session_factory: async_sessionmaker[AsyncSession],
    teams_api_fake: TeamsApiFake,
    admin: bool,
) -> None:
    """As on Discord and Slack: a member outside an isolated channel never sees its
    environment in Who answers where; an admin sees every channel's."""
    isolated, open_channel = "19:vault@thread.tacv2", "19:lobby@thread.tacv2"
    async with service_session_factory.begin() as session:
        await seed_access_policy(
            session,
            tenant_id=TENANT,
            policy=TenantAccessPolicy(
                sealed_channel_ids=(isolated,), isolated_channel_ids=(isolated,)
            ),
        )
        for channel, environment in ((isolated, "vault-env"), (open_channel, "lobby-env")):
            await set_fields(
                session,
                scope=ChannelScopeRef(tenant_id=TENANT, channel_id=channel),
                tenant_id=TENANT,
                environment_name=environment,
            )
    admins = (AAD_OBJECT_ID,) if admin else ()
    async with _running(service_session_factory, teams_api_fake, admins=admins) as (service, _):
        routing = json.dumps(await post_activity(service, _click("routing")))

    assert "lobby-env" in routing, "an open channel's environment is listed"
    assert ("vault-env" in routing) is admin, "the isolated channel's shows only to an admin"


@pytest.mark.parametrize("admin", [False, True], ids=["member", "admin"])
async def test_details_hides_an_isolated_channels_name_from_a_member(
    db_session_factory: async_sessionmaker[AsyncSession],
    teams_api_fake: TeamsApiFake,
    admin: bool,
) -> None:
    """Answers in follows Who answers where: a member never learns an isolated
    channel's name, or that the agent answers there; an admin sees it."""
    isolated, open_channel = "19:vault@thread.tacv2", "19:lobby@thread.tacv2"
    async with db_session_factory.begin() as session:
        await seed_access_policy(
            session,
            tenant_id=TENANT,
            policy=TenantAccessPolicy(
                sealed_channel_ids=(isolated,), isolated_channel_ids=(isolated,)
            ),
        )
        await upsert_channel_names(
            session,
            tenant_id=TENANT,
            platform="teams",
            names={isolated: "Secret Vault", open_channel: "Lobby"},
        )
        for channel in (CONVERSATION_ID, isolated, open_channel):
            await set_fields(
                session,
                scope=ChannelScopeRef(tenant_id=TENANT, channel_id=channel),
                tenant_id=TENANT,
                agent_name="analyst",
                mode="agent",
            )
    admins = (AAD_OBJECT_ID,) if admin else ()
    async with _running(db_session_factory, teams_api_fake, admins=admins) as (service, _):
        details = json.dumps(
            await post_activity(service, _click("details", agent="analyst")), ensure_ascii=False
        )

    assert "Lobby" in details, "an open channel's name is listed"
    assert ("Secret Vault" in details) is admin, "the isolated channel's shows only to an admin"


@pytest.mark.parametrize("admin", [False, True], ids=["member", "admin"])
async def test_the_agents_list_hides_an_isolated_channels_own_agent_from_outside(
    service_session_factory: async_sessionmaker[AsyncSession],
    teams_api_fake: TeamsApiFake,
    admin: bool,
) -> None:
    """The panel lives in the 1:1 chat, outside every channel: a member never sees
    an isolated channel's own agent there, nor opens its Details; an admin does."""
    isolated = "19:vault@thread.tacv2"
    async with service_session_factory.begin() as session:
        await seed_access_policy(
            session,
            tenant_id=TENANT,
            policy=TenantAccessPolicy(
                sealed_channel_ids=(isolated,),
                isolated_channel_ids=(isolated,),
                agent_channel_pins={"analyst": (isolated,)},
            ),
        )
    admins = (AAD_OBJECT_ID,) if admin else ()
    async with _running(service_session_factory, teams_api_fake, admins=admins) as (service, _):
        await _say(service, "setup")
        details = json.dumps(await post_activity(service, _click("details", agent="analyst")))

    agents = json.dumps(teams_api_fake.activity_requests[-1].body)
    assert "daimon" in agents, "the open agents are listed"
    assert ("analyst" in agents) is admin, "the isolated channel's own agent shows only to an admin"
    assert (setup_panel.GONE in details) is not admin, "a member can't open its Details"


async def test_manage_switches_the_chat_into_setup_until_new_ends_it(
    service_session_factory: async_sessionmaker[AsyncSession], teams_api_fake: TeamsApiFake
) -> None:
    async with _running(service_session_factory, teams_api_fake) as (service, turns):
        toast = await post_activity(service, _click("manage", agent=ANALYST_ID))
        [binding] = await _live(service_session_factory)
        await _say(service, "please add a skill")
        await _say(service, "new")
        after = await _live(service_session_factory)
        await _say(service, "back to normal")

    assert toast["value"] == setup_panel.STARTED
    assert binding.kind == "setup" and binding.responder_ma_agent_id == DAIMON_ID
    assert binding.configuration_target_ma_agent_id == ANALYST_ID
    assert binding.thread_id.startswith(f"{CONVERSATION_ID};setup=")
    assert setup_thread_name("analyst") in json.dumps(teams_api_fake.activity_requests[0].body)
    opener = json.dumps(teams_api_fake.activity_requests[0].body)
    assert "This chat is about analyst." in opener, "a 1:1 chat has no threads"
    assert "This thread" not in opener
    origins = [t["user_message"].replace(" ", "") for t in turns]
    assert ['"is_setup":true' in o for o in origins] == [True, False], "setup, then the usual"
    assert after == [], "new ends the setup conversation"
    assert any(ENDED in json.dumps(r.body) for r in teams_api_fake.activity_requests)
    async with service_session_factory() as session:
        keys = set((await session.execute(select(ThreadSession.thread_id))).scalars())
    assert keys == {binding.thread_id, CONVERSATION_ID}, "setup never touches the chat's session"


async def test_end_button_ends_once_and_reopening_replaces_the_live_conversation(
    service_session_factory: async_sessionmaker[AsyncSession], teams_api_fake: TeamsApiFake
) -> None:
    async with _running(service_session_factory, teams_api_fake) as (service, _):
        await post_activity(service, _click("manage", agent=""))
        [first] = await _live(service_session_factory)
        await post_activity(service, _click("manage", agent=ANALYST_ID))
        [second] = await _live(service_session_factory)
        stale = await post_activity(service, _click("end", thread=first.thread_id))
        ended = await post_activity(service, _click("end", thread=second.thread_id))
        remaining = await _live(service_session_factory)

    assert first.thread_id != second.thread_id, "one live setup conversation per chat"
    assert setup_panel.ALREADY_ENDED in json.dumps(stale)
    assert ENDED in json.dumps(ended) and remaining == []
    assert '"attention"' in json.dumps(stale), "a refusal is red"
    assert '"attention"' not in json.dumps(ended), "a confirmation is neutral"


async def test_create_rejects_a_bad_name_then_creates_an_unrouted_agent(
    service_session_factory: async_sessionmaker[AsyncSession],
    teams_api_fake: TeamsApiFake,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    queued: list[tuple[uuid.UUID, str]] = []
    monkeypatch.setattr(
        setup_panel,
        "queue_agent_face",
        lambda _factory, *, tenant_id, agent_name, **_: queued.append((tenant_id, agent_name)),
    )
    state = _ma_state()
    form = {"action": "agent_create", "purpose": "Scout leads", "model": DEFAULT_AGENT_MODEL}
    async with _running(service_session_factory, teams_api_fake, state=state) as (service, _):
        opened = await post_activity(service, _dialog("fetch", {"dialog_id": "agent_create"}))
        bad = await post_activity(service, _dialog("submit", form | {"name": "bad name!"}))
        good = await post_activity(service, _dialog("submit", form | {"name": "scout"}))

    assert opened["task"]["type"] == "continue", "any member may open the form"
    assert bad["task"]["type"] == "continue" and "Name must be" in json.dumps(bad)
    assert good["task"]["value"].startswith("Created scout")
    [created] = [a for a in state.agents.values() if a["name"] == "scout"]
    assert "Scout leads" in str(created["system"])
    edits = [r for r in teams_api_fake.activity_requests if r.method == "PUT"]
    assert not edits, "an unrouted agent is hidden from the member panel"
    assert "An admin can make it answer" in good["task"]["value"]
    assert queued == [(TENANT, "scout")], "the new agent's face renders when it is created"


async def _people(sessions: async_sessionmaker[AsyncSession]) -> int:
    async with sessions() as session:
        return await session.scalar(text("SELECT count(*) FROM platform_principals")) or 0


@pytest.mark.parametrize(
    ("who", "answer"),
    [
        ("staff", "Created scout"),
        ("admin", "Created scout"),
        ("daimon-admin", "Created scout"),
        ("their-tenant-is-another", CREATE_REFUSED),
        ("known-as-another-organisations", CREATE_REFUSED),
        ("not-known", "This agent is not available for this account."),
    ],
)
async def test_the_create_form_itself_makes_an_agent_only_for_the_organisations_own_people(
    service_session_factory: async_sessionmaker[AsyncSession],
    teams_api_fake: TeamsApiFake,
    who: str,
    answer: str,
) -> None:
    """The set-up card never reaches another organisation: this sends the form without it."""
    state = _ma_state()
    before = set(state.agents)
    submits: list[dict[str, Any]] = []
    for name in ("scout", "scout-2"):  # whoever made the first owns an agent by the second
        form = {"action": "agent_create", "name": name, "model": DEFAULT_AGENT_MODEL}
        submits.append(make_invoke("task/submit", {"data": form}, kind="channel"))
    for submit in submits:
        if who == "their-tenant-is-another":
            submit["channelData"]["tenant"] = {"id": str(uuid.UUID(int=99))}
        if who == "not-known":
            del submit["from"]["aadObjectId"]
    async with service_session_factory.begin() as session:
        if who == "daimon-admin":
            await change_grant(
                session,
                tenant_id=TENANT,
                platform="teams",
                subject_kind="user",
                subject_id=AAD_OBJECT_ID,
                actor_user_id=OTHER_AAD_OBJECT_ID,
                is_platform_admin=True,
            )
        if who == "known-as-another-organisations":
            tenant = await get_tenant(session, TENANT)
            assert tenant is not None
            person = await make_platform_principal(
                session, platform="teams", external_id=AAD_OBJECT_ID, tenant=tenant
            )
            await mark_principal_foreign(session, principal_id=person.id, home_id="another")
    admins = (AAD_OBJECT_ID,) if who == "admin" else ()
    async with _running(service_session_factory, teams_api_fake, admins, state) as (service, _):
        known = await _people(service_session_factory)
        with structlog.testing.capture_logs() as logs:
            answers = [json.dumps(await post_activity(service, submit)) for submit in submits]

    if answer == CREATE_REFUSED:
        assert await _people(service_session_factory) == known, "nothing is kept about them"
    assert [answer in told for told in answers] == [True, True], answers
    refusals = [log for log in logs if log["event"] == "teams.agent_setup.new_agent_refused"]
    assert [log["log_level"] for log in refusals] == (
        ["info", "info"] if answer == CREATE_REFUSED else []
    )
    made = {str(agent["name"]) for key, agent in state.agents.items() if key not in before}
    assert made == ({"scout", "scout-2"} if answer == "Created scout" else set())


async def test_coding_tools_mint_is_admin_only_and_only_the_minter_revokes(
    service_session_factory: async_sessionmaker[AsyncSession], teams_api_fake: TeamsApiFake
) -> None:
    async with service_session_factory.begin() as session:
        await change_grant(
            session,
            tenant_id=TENANT,
            platform="teams",
            subject_kind="user",
            subject_id=OTHER_AAD_OBJECT_ID,
            actor_user_id=AAD_OBJECT_ID,
            is_platform_admin=True,
        )
    fetch = {"dialog_id": "agent_coding_tools", "agent": "analyst"}
    admins = (AAD_OBJECT_ID,)
    with structlog.testing.capture_logs() as logs:
        async with _running(service_session_factory, teams_api_fake, admins) as (service, _):
            refused = await post_activity(
                service, _dialog("fetch", fetch, user=OTHER_AAD_OBJECT_ID)
            )
            minted = await post_activity(service, _dialog("fetch", fetch))
            card = json.dumps(minted)
            jti = card.split('"jti": "')[1].split('"')[0]
            revoke = {"action": "agent_coding_tools", "jti": jti}
            other = await post_activity(
                service, _dialog("submit", revoke, user=OTHER_AAD_OBJECT_ID)
            )
            mine = await post_activity(service, _dialog("submit", revoke))
            again = await post_activity(service, _dialog("submit", revoke))

    assert notice_text(refused) == setup_panel.NEEDS_ADMIN.format(name="analyst")
    assert minted["task"]["type"] == "continue" and "claude mcp add" in card
    token = card.split("Bearer ")[1].split("\\")[0]
    assert token not in json.dumps(logs, default=str), "the token value is never logged"
    assert other["task"]["value"] == setup_panel.NOT_MINTER
    assert mine["task"]["value"] == "Key revoked. It stops working now."
    assert "already revoked" in again["task"]["value"]
    async with service_session_factory() as session:
        row = await get_mcp_token(session, jti=uuid.UUID(jti))
    assert row is not None and row.revoked_at is not None
    async with service_session_factory() as session:
        events = await list_events(session, tenant_id=TENANT)
    assert events[0].tool_name == "daimon_admins" and events[0].outcome == "allowed"
    events = events[1:]
    assert [(e.tool_name, e.outcome, e.reason) for e in events] == [
        ("panel:coding_token_mint", "denied", "authz:admin_required"),
        ("panel:coding_token_mint", "allowed", "completed"),
        ("panel:coding_token_revoke", "denied", "not_minter"),
        ("panel:coding_token_revoke", "allowed", "completed"),
        ("panel:coding_token_revoke", "error", "already_revoked"),
    ], "every mint and revoke, allowed or not, is audited"
    assert {e.token_jti for e in events[1:]} == {uuid.UUID(jti)}


async def test_coding_dialog_refuses_the_same_owners_personal_key(
    service_session_factory: async_sessionmaker[AsyncSession], teams_api_fake: TeamsApiFake
) -> None:
    from datetime import timedelta

    from daimon.core.stores.identity import get_or_create_platform_principal
    from daimon.core.stores.mcp_tokens import create_mcp_token_row

    jti = uuid.uuid4()
    now = datetime.now(UTC)
    async with service_session_factory.begin() as db:
        principal = await get_or_create_platform_principal(
            db,
            platform="teams",
            external_id=AAD_OBJECT_ID,
            tenant_id=TENANT,
        )
        await create_mcp_token_row(
            db,
            jti=jti,
            account_id=principal.account_id,
            tenant_id=TENANT,
            agent_id=None,
            kind="cli",
            purpose="internal",
            label="company-data-read",
            created_at=now,
            expires_at=now + timedelta(days=30),
        )
    revoke = {"action": "agent_coding_tools", "jti": str(jti)}
    async with _running(service_session_factory, teams_api_fake, (AAD_OBJECT_ID,)) as (service, _):
        refused = await post_activity(service, _dialog("submit", revoke))
    assert refused["task"]["value"] == "Only the person who minted this token can revoke it."
    async with service_session_factory() as db:
        row = await get_mcp_token(db, jti=jti)
        events = await list_events(db, tenant_id=TENANT)
    assert row is not None and row.revoked_at is None
    assert [(e.outcome, e.reason) for e in events if e.token_jti == jti] == [
        ("denied", "not_minter")
    ]


PINNED, ELSEWHERE = "19:pinned@thread.tacv2", "19:elsewhere@thread.tacv2"


async def test_a_member_opening_the_operator_dialog_is_refused_as_a_one_line_dialog(
    db_session_factory: async_sessionmaker[AsyncSession], teams_api_fake: TeamsApiFake
) -> None:
    fetch = {"dialog_id": setup_card.OPERATOR_DIALOG}
    async with _running(db_session_factory, teams_api_fake, (AAD_OBJECT_ID,)) as (service, _):
        refused = await post_activity(service, _dialog("fetch", fetch, user=OTHER_AAD_OBJECT_ID))

    assert notice_text(refused) == setup_panel.OPERATOR_NEEDS_ADMIN


@pytest.mark.parametrize(
    "dialog_id", [setup_card.TOKEN_DIALOG, setup_card.OPERATOR_DIALOG, setup_card.SKILL_DIALOG]
)
async def test_a_failure_opening_a_dialog_answers_as_a_one_line_dialog(
    db_session_factory: async_sessionmaker[AsyncSession],
    teams_api_fake: TeamsApiFake,
    dialog_id: str,
) -> None:
    boom = AsyncMock(side_effect=DaimonError("boom"))
    async with _running(db_session_factory, teams_api_fake, (AAD_OBJECT_ID,)) as (service, _):
        with patch.object(setup_panel, "card_actor", boom):
            failed = await post_activity(service, _dialog("fetch", {"dialog_id": dialog_id}))

    assert notice_text(failed) == setup_panel.FAILED


async def test_an_admin_mints_lists_and_revokes_operator_tokens_and_a_member_cannot(
    service_session_factory: async_sessionmaker[AsyncSession], teams_api_fake: TeamsApiFake
) -> None:
    from daimon.core.stores.accounts import set_role
    from daimon.core.stores.domain import Role
    from daimon.core.stores.identity import get_or_create_platform_principal

    async with service_session_factory.begin() as session:
        principal = await get_or_create_platform_principal(
            session, tenant_id=TENANT, platform="teams", external_id=AAD_OBJECT_ID
        )
        await set_role(session, principal.account_id, Role.ADMIN)
    dialog_id = setup_card.OPERATOR_DIALOG
    mint = {"action": dialog_id, "op": "mint", "scopes": "tenant:read,promo:redeem", "label": "ci"}
    async with _running(service_session_factory, teams_api_fake, (AAD_OBJECT_ID,)) as (service, _):
        refused = await post_activity(service, _dialog("submit", mint, user=OTHER_AAD_OBJECT_ID))
        forged = await post_activity(service, _dialog("submit", mint | {"scopes": "promo:create"}))
        minted = await post_activity(service, _dialog("submit", mint))
        listing = await post_activity(service, _dialog("fetch", {"dialog_id": dialog_id}))
        async with service_session_factory() as session:
            (row,) = await list_mcp_tokens(session, now=datetime.now(UTC), tenant_id=TENANT)
        revoke = {"action": dialog_id, "op": "revoke", "jti": str(row.jti)}
        revoked = await post_activity(service, _dialog("submit", revoke))

    assert refused["task"]["value"] == setup_panel.OPERATOR_NEEDS_ADMIN
    assert "can't be granted from here" in json.dumps(forged), (
        "the deployment scope stays with the operator"
    )
    assert "Shown once" in json.dumps(minted) and row.kind == "operator"
    assert set(row.scopes) == {"tenant:read", "promo:redeem"}
    listed = json.dumps(listing)
    assert str(row.jti)[:8] in listed and "Bearer" not in listed, "the listing has no secret"
    assert "Key revoked. It stops working now." in json.dumps(revoked)
    async with service_session_factory() as session:
        assert await list_mcp_tokens(session, now=datetime.now(UTC), tenant_id=TENANT) == []
        events = await list_events(session, tenant_id=TENANT)
    assert [(e.tool_name, e.outcome) for e in events] == [
        ("panel:operator_token_mint", "denied"),
        ("panel:operator_token_mint", "denied"),
        ("panel:operator_token_mint", "allowed"),
        ("panel:operator_token_revoke", "allowed"),
    ]
