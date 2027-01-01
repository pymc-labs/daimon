"""The Hand over button on a Teams conversation whose channel now answers with another agent."""

from __future__ import annotations

import asyncio
import json
import uuid
from datetime import UTC, datetime, timedelta
from typing import Any
from unittest.mock import AsyncMock, patch

import pytest
from daimon.adapters.teams import app as app_module
from daimon.adapters.teams.app import TeamsApp
from daimon.adapters.teams.identity import TeamsInbound
from daimon.adapters.teams.thread_handoff import VERB
from daimon.adapters.teams.thread_reader import ThreadReader
from daimon.core.access_policy import TenantAccessPolicy
from daimon.core.anthropic_guard import AnthropicUnconfigured
from daimon.core.continuity.messages import ACCESS_CHANGED_REASONS
from daimon.core.errors import DaimonError
from daimon.core.ma_identity import derive_tenant_uuid
from daimon.core.scope import ChannelScopeRef, DeploymentDefault, ScopeContext
from daimon.core.stores.access_policy import set_access_policy
from daimon.core.stores.agent_notices import take_agent_notices
from daimon.core.stores.scoped_config_read import resolve
from daimon.core.stores.scoped_config_write import set_fields
from daimon.core.thread_handoff import handover_seed
from daimon.core.turn.errors import SessionAgentMismatch, SessionBusyError
from daimon.testing.db import db_nullpool_engine as db_nullpool_engine
from daimon.testing.ma_models import ma_agent
from mux.errors import ProviderError
from mux.testing.drivers.anthropic.ma import MARouter, build_fake_anthropic
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from .conftest import (
    CHANNEL_ID,
    CONVERSATION_ID,
    ENTRA_TENANT_ID,
    THREAD_ID,
    FakeSender,
    TeamsApiFake,
    assert_card_renders,
    bot_token,
    build_teams_runtime,
    make_card_action,
    make_inbound,
    patched_admission,
    post_activity,
    running_service,
    settle,
)

pytestmark = pytest.mark.usefixtures("entra_env", "stub_bot_token", "provisioned_tenant")
TENANT = derive_tenant_uuid(platform="teams", workspace_id=ENTRA_TENANT_ID)
_DEFAULT = DeploymentDefault(agent_name="daimon", environment_name="default")


_OFFER = "This channel now answers with research-bot."


def _click() -> dict[str, object]:
    """A Hand over click on the notice, a reply in a channel thread."""
    invoke = make_card_action(VERB, "hand_over", agent="ag_research", offer=_OFFER)
    invoke["conversation"] = {
        "id": THREAD_ID,
        "conversationType": "channel",
        "tenantId": ENTRA_TENANT_ID,
    }
    invoke["channelData"] = {
        "tenant": {"id": ENTRA_TENANT_ID},
        "channel": {"id": CHANNEL_ID},
        "team": {"id": "19:team@thread.tacv2"},
    }
    return invoke


async def _hand_over(
    db_factory: async_sessionmaker[AsyncSession],
    fake: TeamsApiFake,
    *,
    policy: TenantAccessPolicy | None = None,
    click: dict[str, object] | None = None,
    channel_id: str = CHANNEL_ID,
    thread_id: str = THREAD_ID,
    received: list[TeamsInbound] | None = None,
    latest: str | None = "Continue analysis.",
) -> tuple[Any, str | None]:
    """Click Hand over; the invoke's answer and the thread's responder afterwards.

    `latest` is the clicker's newest message before the notice, which the click resends.
    """
    async with db_factory.begin() as session:
        await set_fields(
            session,
            scope=ChannelScopeRef(tenant_id=TENANT, channel_id=channel_id),
            tenant_id=TENANT,
            agent_name="research-bot",
        )
        if policy is not None:
            await set_access_policy(session, tenant_id=TENANT, policy=policy)
    router = MARouter()
    router.add_agent(ma_agent(id="ag_research", name="research-bot", tenant_id=TENANT))
    runtime = build_teams_runtime(
        db_factory, anthropic=build_fake_anthropic(router.dispatch), deployment_default=_DEFAULT
    )
    with (
        patch.object(TeamsApp, "_run_turn", new_callable=AsyncMock) as run_turn,
        patch.object(ThreadReader, "latest_user_message", AsyncMock(return_value=latest)),
    ):
        async with running_service(runtime, fake) as service:
            answer = await post_activity(service, click or _click())
            await settle(service.turns)
    if run_turn.await_count:
        resent = run_turn.await_args.args[0]
        assert resent.handover_agent_id == "ag_research"
        assert resent.text == handover_seed(latest, agent_name="research-bot")
        if received is not None:
            received.append(resent)

    async with db_factory() as session:
        routed = await resolve(
            session,
            context=ScopeContext(
                tenant_id=TENANT, channel_id=channel_id, thread_id=thread_id, platform="teams"
            ),
            default=_DEFAULT,
        )
    return answer, routed.responder_ma_agent_id if routed.thread_binding_id else None


async def test_the_responder_changed_notice_offers_hand_over(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    sender = FakeSender()
    teams = TeamsApp(
        runtime=build_teams_runtime(db_session_factory),
        sender=sender,
        commands={},
        bot_token=bot_token,
    )
    mismatch = SessionAgentMismatch(
        mapping_id=uuid.uuid4(), session_id="s", source_agent_id="a", destination_agent_id="b"
    )
    with (
        patched_admission(),
        patch.object(app_module, "bind_session", AsyncMock(side_effect=mismatch)),
    ):
        await teams._run_turn(make_inbound("w"), TENANT)  # pyright: ignore[reportPrivateUsage]

    content = sender.activities[-1].model_dump(by_alias=True, exclude_none=True)["attachments"][0][
        "content"
    ]
    assert_card_renders(content)
    notice = json.dumps(content)
    assert "Switch to" in notice, "the button names the supported action"
    assert f'"verb": "{VERB}"' in notice, "the button routes to the hand-over handler"


@pytest.mark.parametrize("personal,protected", [(False, False), (False, True), (True, False)])
async def test_a_switch_click_explains_the_rule_and_writes_nothing(
    db_session_factory: async_sessionmaker[AsyncSession],
    teams_api_fake: TeamsApiFake,
    personal: bool,
    protected: bool,
) -> None:
    answer, responder = await _hand_over(
        db_session_factory,
        teams_api_fake,
        click=make_card_action(VERB, "hand_over", agent="ag_research") if personal else None,
        channel_id=CONVERSATION_ID if personal else CHANNEL_ID,
        thread_id=CONVERSATION_ID if personal else THREAD_ID,
        policy=TenantAccessPolicy(protected_channel_ids=(CHANNEL_ID,)) if protected else None,
    )

    assert answer["value"] == "Daimon picks the agent now."
    assert responder is None
    async with db_session_factory.begin() as session:
        notices = await take_agent_notices(
            session,
            tenant_id=TENANT,
            platform="teams",
            thread_id=CONVERSATION_ID if personal else THREAD_ID,
            agent_id="ag_research",
            since=datetime.now(UTC) - timedelta(hours=1),
        )
    assert notices == []


async def test_a_channel_click_without_its_notice_writes_nothing(
    db_session_factory: async_sessionmaker[AsyncSession], teams_api_fake: TeamsApiFake
) -> None:
    click = _click()
    del click["replyToId"]
    answer, responder = await _hand_over(db_session_factory, teams_api_fake, click=click)

    assert "something went wrong" in json.dumps(answer), "no thread to name, so it fails"
    assert responder is None, "no binding was written"


async def test_selfhosted_mismatch_names_the_previous_agent_without_anthropic(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    from dataclasses import replace
    from typing import cast

    from anthropic import AsyncAnthropic

    class NoAnthropic:
        def __getattribute__(self, name: str) -> object:
            raise AssertionError(f"selfhosted refusal accessed Anthropic.{name}")

    runtime = replace(
        build_teams_runtime(db_session_factory), anthropic=cast(AsyncAnthropic, NoAnthropic())
    )
    teams = TeamsApp(runtime=runtime, sender=FakeSender(), commands={}, bot_token=bot_token)
    mismatch = SessionAgentMismatch(
        mapping_id=uuid.uuid4(),
        session_id="sh_session",
        source_agent_id="sh_old",
        destination_agent_id="sh_new",
    )
    with patch.object(
        app_module, "retrieve_agent", AsyncMock(return_value=ma_agent(name="Old agent"))
    ):
        text, actions = await teams._refusal(  # pyright: ignore[reportPrivateUsage]
            mismatch, ma_agent(name="New agent"), direct_chat=False, tenant_id=TENANT
        )
    assert "Old agent" in text
    assert len(actions) == 1, "a self-hosted conversation is handed over as any other"


@pytest.mark.parametrize(
    "gone",
    [ProviderError("not_found", retryable=False), AnthropicUnconfigured("no key"), DaimonError()],
)
async def test_a_previous_agent_whose_record_is_gone_still_gets_the_notice(
    db_session_factory: async_sessionmaker[AsyncSession], gone: Exception
) -> None:
    teams = TeamsApp(
        runtime=build_teams_runtime(db_session_factory),
        sender=FakeSender(),
        commands={},
        bot_token=bot_token,
    )
    mismatch = SessionAgentMismatch(
        mapping_id=uuid.uuid4(),
        session_id="sh_session",
        source_agent_id="sh_old",
        destination_agent_id="sh_new",
    )
    with patch.object(app_module, "retrieve_agent", AsyncMock(side_effect=gone)):
        text, actions = await teams._refusal(  # pyright: ignore[reportPrivateUsage]
            mismatch, ma_agent(name="New agent"), direct_chat=False, tenant_id=TENANT
        )
    assert "the previous agent" in text
    assert len(actions) == 1


@pytest.mark.parametrize(
    ("reason", "expected"),
    [
        (
            "agent_identity",
            "Agent takes over from your next message here.\n"
            "The message I'm working on now finishes with me.",
        ),
        (
            "session_active",
            "Daimon is still working in this conversation.\n"
            "Wait for it to finish, then @mention Daimon.",
        ),
        *(
            (
                reason,
                "This channel's access settings changed while I was getting ready.\n"
                "Send your message again and I'll answer under the new settings.",
            )
            for reason in sorted(ACCESS_CHANGED_REASONS)
        ),
    ],
    ids=["agent_identity", "session_active", *sorted(ACCESS_CHANGED_REASONS)],
)
async def test_a_busy_refusal_names_a_takeover_only_when_the_agent_changes(
    db_session_factory: async_sessionmaker[AsyncSession], reason: str, expected: str
) -> None:
    teams = TeamsApp(
        runtime=build_teams_runtime(db_session_factory),
        sender=FakeSender(),
        commands={},
        bot_token=bot_token,
    )
    busy = SessionBusyError(pending_reasons=(reason,), retry_after=datetime.now(UTC))
    text, actions = await teams._refusal(  # pyright: ignore[reportPrivateUsage]
        busy, ma_agent(name="Agent"), direct_chat=False, tenant_id=TENANT
    )
    assert text == expected
    assert actions == ()


@pytest.mark.parametrize("reason", sorted(ACCESS_CHANGED_REASONS))
async def test_queued_work_refused_for_changed_access_is_not_told_to_send_again(
    db_session_factory: async_sessionmaker[AsyncSession], reason: str
) -> None:
    """Its dispatcher tries queued work again: a second copy from the person would be answered
    too."""
    teams = TeamsApp(
        runtime=build_teams_runtime(db_session_factory),
        sender=FakeSender(),
        commands={},
        bot_token=bot_token,
    )
    busy = SessionBusyError(pending_reasons=(reason,), retry_after=datetime.now(UTC))
    text, actions = await teams._refusal(  # pyright: ignore[reportPrivateUsage]
        busy, ma_agent(name="Agent"), direct_chat=False, tenant_id=TENANT, queued=True
    )
    assert text == "Daimon is still working in this conversation."
    assert actions == ()


async def test_selfhosted_tool_turn_when_outputs_then_sweeps_and_holds_controls(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """A self-hosted tool turn sweeps its files, then releases the controls."""
    from typing import cast
    from unittest.mock import MagicMock

    from daimon.adapters.teams.lifecycle import TeamsTurnLifecycle
    from daimon.core.turn.run import RunOutcome
    from daimon.core.turn.state import ToolUseBlock, TurnState

    teams = TeamsApp(
        runtime=build_teams_runtime(db_session_factory),
        sender=FakeSender(),
        commands={},
        bot_token=bot_token,
    )
    outcome = RunOutcome(
        TurnState(
            content=[
                ToolUseBlock(
                    kind="tool_use", id="tool", type="agent.tool_use", name="bash", input={}
                )
            ]
        ),
        "sh_session_test",
        None,
        False,
        outputs=MagicMock(session_id="sh_session_test"),
    )
    final = MagicMock(spec=TeamsTurnLifecycle)
    final.release_controls = AsyncMock()
    final.outputs_quiet_s.return_value = 0.0
    swept = asyncio.Event()

    async def sweep(*_: object, **__: object) -> None:
        swept.set()

    with patch.object(teams.outputs, "sweep", side_effect=sweep):
        await teams._finish_outputs(  # pyright: ignore[reportPrivateUsage]
            make_inbound(), outcome, cast(TeamsTurnLifecycle, final)
        )
        await asyncio.wait_for(swept.wait(), 1)
        for _ in range(5):
            await asyncio.sleep(0)
    final.release_controls.assert_awaited_once()
