"""One conversation on another provider: the pick applies at once, behind the same gates."""

from __future__ import annotations

import uuid
from dataclasses import replace
from datetime import UTC, datetime

import pytest
from daimon.core._models import ChannelConfig, FeatureValue, TenantConfig
from daimon.core.access_policy import TenantAccessPolicy
from daimon.core.authz import Subject
from daimon.core.channel_backend import (
    BackendActor,
    ThreadBackend,
    resolve_turn_backend,
)
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.model_switch import SwitchRefusal
from daimon.core.roster import load_roster
from daimon.core.scope import DeploymentDefault
from daimon.core.spaces import from_yaml_spaces
from daimon.core.stores import mux_state, security_audit
from daimon.core.stores.access_policy import set_access_policy
from daimon.core.stores.domain import AgentBackendRevision, FeatureTarget
from daimon.core.stores.feature_values import set_feature_value
from daimon.core.stores.thread_models import (
    clear_thread_model,
    get_thread_choice,
    get_thread_consent,
    set_thread_model,
)
from daimon.core.stores.workspace_members import upsert_member
from daimon.core.thread_model_switch import (
    ThreadPick,
    pick_thread,
    pick_value,
    thread_pick_for,
)
from daimon.core.thread_models import (
    ThreadModelChange,
    apply_thread_model,
    choose_thread_model,
    thread_backend,
)
from daimon.testing import ma_agent
from daimon.testing.ma_models import ma_environment
from mux.contracts.ids import ChannelRef, ModelRef
from mux.testing.drivers.anthropic.ma import MARouter, build_fake_anthropic

from .test_declared_drop_service import owned as owned
from .test_declared_drop_service import switching as switching

LUNA = "openai:gpt-6-luna"
MA_AGENT = "agent_helper"


def _pick(service, agent, actor, sessions) -> ThreadPick:
    return ThreadPick(service, sessions, None, agent, actor, MA_AGENT, "discord", "person")


async def _keep(pick: ThreadPick, value: str = LUNA) -> ThreadModelChange:
    done = await pick_thread(pick, value, thread_id="thread", admin=False)
    assert isinstance(done, ThreadModelChange), f"the pick is kept: {done}"
    return done


async def _thread(sessions, agent, *, daimon_record=False) -> ThreadBackend | None:
    async with sessions() as db:
        return await thread_backend(
            db,
            tenant_id=agent.tenant_id,
            platform="discord",
            conversation_id="thread",
            agent_id=agent.agent_id,
            daimon_record=daimon_record,
        )


async def _accept(*_args, **_kwargs) -> None:
    return None


def _channel(agent) -> ChannelRef:
    return ChannelRef(tenant_id=str(agent.tenant_id), platform="discord", channel_id="chan")


async def test_a_legacy_choice_reads_as_claude_and_clearing_drops_the_run(switching):
    """An old Claude-only row reads as Claude; a pick stores the agent's run; clear removes it."""
    service, agent, actor, sessions, _, _ = switching
    where = {"tenant_id": agent.tenant_id, "platform": "discord", "thread_id": "thread"}
    async with sessions.begin() as db:
        await set_thread_model(db, **where, model="claude-haiku-5-5", agent_id=agent.agent_id)
        assert await get_thread_choice(db, **where) == ModelRef(
            provider="anthropic", id="claude-haiku-5-5"
        ), "a legacy row is a Claude model"
    await _keep(_pick(service, agent, actor, sessions))
    async with sessions.begin() as db:
        assert await get_thread_choice(db, **where) == ModelRef(
            provider="openai", id="gpt-6-luna"
        ), "the pick is stored"
        assert await get_thread_consent(db, **where, agent_id=agent.agent_id) is not None, (
            "the agent's run for this conversation is stored"
        )
        assert await get_thread_consent(db, **where, agent_id=uuid.uuid4()) is None, (
            "another agent has none"
        )
        await clear_thread_model(db, **where)
    async with sessions() as db:
        assert await get_thread_consent(db, **where, agent_id=agent.agent_id) is None, "cleared"


async def test_a_pick_off_the_agents_provider_needs_the_owner_once_the_agent_turns_it_off(
    switching,
):
    """Anyone may pick by default; an agent that turns it off keeps it to its owner and admins."""
    service, agent, _, sessions, _, _ = switching
    stranger = BackendActor(agent.tenant_id, uuid.uuid4(), Subject())
    pick = _pick(service, agent, stranger, sessions)

    async def feature(value: str) -> None:
        async with sessions.begin() as db:
            await set_feature_value(
                db,
                tenant_id=agent.tenant_id,
                target=FeatureTarget("agent", agent_id=MA_AGENT),
                key="thread_providers",
                value=value,
                set_by=None,
                surface="chat",
            )

    await feature("off")
    refused = await pick_thread(pick, LUNA, thread_id="thread", admin=False)
    assert isinstance(refused, SwitchRefusal), "a refusal, not an exception"
    assert refused.reason == "owner_or_admin_required", refused.reason
    assert await _thread(sessions, agent) is None, "nothing was kept"
    await feature("on")
    change = await _keep(pick)
    assert change.model_id == "gpt-6-luna", "the pick applies"
    assert f"{agent.name}'s replies here run on GPT-6 Luna" in change.note
    assert "Earlier messages carry over." in change.note, change.note


async def test_a_lossy_pick_is_kept_at_once_and_runs_this_conversation_only(switching):
    """Sandbox is off on OpenAI: said as information, kept in one call, audited."""
    service, agent, actor, sessions, _, reads = switching
    change = await _keep(_pick(service, agent, actor, sessions))
    assert reads == [agent], "one source read: the stored run's preview is the one shown"
    assert "Off on OpenAI: sandbox." in change.note, change.note
    assert "?" not in change.note, "information, never a question"
    thread = await _thread(sessions, agent)
    assert thread is not None and thread.consent is not None, "the conversation's run is stored"
    assert (thread.consent.backend, thread.consent.model) == ("openai", None), "its default"
    assert await service.current(agent) is None, "the agent stays on Claude"
    assert await _thread(sessions, agent, daimon_record=True) == thread, "both records agree"
    async with sessions() as db:
        audit = await security_audit.list_events(db, tenant_id=agent.tenant_id)
    assert audit[-1].tool_name == "thread_model", "the pick is audited"
    assert audit[-1].reason == "completed; model=openai:gpt-6-luna; declared_drops=sandbox", audit[
        -1
    ].reason


async def test_the_thread_tier_runs_its_revision_and_a_rollback_keeps_it(switching):
    """The conversation's run outranks the agent's; a retained revision resolves the same."""
    service, agent, actor, sessions, _, _ = switching
    await _keep(_pick(service, agent, actor, sessions))
    thread = await _thread(sessions, agent)
    channel = _channel(agent)
    async with sessions.begin() as db:
        revision, _, source = await resolve_turn_backend(
            db, channel, agent, enabled=True, validate_origin=_accept, thread=thread
        )
        assert revision is not None and source == "agent", "the thread's run is used"
        assert (revision.backend, revision.model) == ("openai", "gpt-6-luna"), "on its model"
        assert await mux_state.config_origin(db, channel, revision.local) == "thread", "origin"
        assert thread is not None and thread.consent is not None
        assert await mux_state.config_thread_pin(db, channel, revision.local) == (
            "thread",
            thread.consent.digest,
        ), "pinned to the thread"
        assert (await resolve_turn_backend(db, channel, agent, enabled=True))[0] is None, (
            "without the thread tier the channel runs the agent's own Claude"
        )
    async with sessions() as db:
        retained = await resolve_turn_backend(
            db, channel, agent, enabled=True, retained_revision=revision.local
        )
    assert retained == (revision, False, "agent"), "a rollback keeps the thread's run"


async def test_a_conversations_effort_runs_on_openai_as_its_own_revision(switching):
    """OpenAI takes low, medium and high per conversation; the session is selected afresh."""
    service, agent, actor, sessions, _, _ = switching
    await _keep(_pick(service, agent, actor, sessions))
    where = {"tenant_id": agent.tenant_id, "platform": "discord", "thread_id": "thread"}
    plain = await _thread(sessions, agent)
    assert plain is not None and plain.consent is not None
    async with sessions.begin() as db:
        await set_thread_model(db, **where, effort="max", agent_id=agent.agent_id)
    assert await _thread(sessions, agent) == plain, "an effort OpenAI does not take is ignored"
    async with sessions.begin() as db:
        await set_thread_model(db, **where, effort="high", agent_id=agent.agent_id)
    thread = await _thread(sessions, agent)
    assert thread is not None and thread.consent is not None
    assert (thread.consent.effort, thread.consent.model) == ("high", plain.consent.model)
    assert thread.consent.digest != plain.consent.digest, "a new thread revision, not a reuse"
    async with sessions.begin() as db:
        revision, _, _ = await resolve_turn_backend(
            db, _channel(agent), agent, enabled=True, validate_origin=_accept, thread=thread
        )
    assert revision is not None and revision.effort == "high", "the turn runs at that effort"


@pytest.mark.parametrize(
    "legacy",
    [
        None,
        {"declared_drops": ["sandbox"], "source_pin": "a" * 64, "target_digest": "b" * 64},
        {"declared_drops": ["memory"], "source_pin": "c" * 64, "target_digest": "d" * 64},
    ],
)
async def test_a_stored_run_runs_whatever_its_old_consent_said(switching, legacy):
    """Old rows parse, and their consent is ignored: no row is ever asked to confirm again."""
    service, agent, actor, sessions, _, _ = switching
    await _keep(_pick(service, agent, actor, sessions))
    thread = await _thread(sessions, agent)
    assert thread is not None and thread.consent is not None
    stored = thread.consent.model_dump(mode="json") | {"drop_consent": legacy}
    old = replace(thread, consent=AgentBackendRevision.model_validate(stored))
    assert "drop_consent" not in old.consent.model_dump(), "never written back"
    async with sessions.begin() as db:
        revision, _, _ = await resolve_turn_backend(
            db, _channel(agent), agent, enabled=True, validate_origin=_accept, thread=old
        )
        assert revision is not None, "the old row runs"
        assert (revision.backend, revision.model) == ("openai", "gpt-6-luna"), "on its model"
        claude = ThreadBackend("thread", None)
        assert await resolve_turn_backend(
            db, _channel(agent), agent, enabled=True, thread=claude
        ) == (None, False, "default"), "a Claude conversation runs the agent's own"


async def test_a_claude_pick_is_kept_at_once_too(switching):
    """A pick that loses nothing is kept the same way, with nothing to say about losses."""
    service, agent, actor, sessions, _, _ = switching
    change = await _keep(_pick(service, agent, actor, sessions), "anthropic:claude-haiku-5-5")
    assert "Off on" not in change.note, change.note
    async with sessions() as db:
        choice = await get_thread_choice(
            db, tenant_id=agent.tenant_id, platform="discord", thread_id="thread"
        )
    assert choice == ModelRef(provider="anthropic", id="claude-haiku-5-5"), "kept at once"


async def test_two_agents_share_a_claude_pick_but_need_their_own_provider_consent(owned):
    service, template, actor, sessions = owned
    agents = {
        name: template.model_copy(
            update={
                "agent_id": derive_agent_uuid(tenant_id=template.tenant_id, ma_agent_id=name),
                "name": name,
            }
        )
        for name in ("agent-a", "agent-b")
    }
    ma_agents = {name: ma_agent(id=name, name=name, model="claude-sonnet-5-5") for name in agents}
    key = {"tenant_id": template.tenant_id, "platform": "discord", "thread_id": "thread"}

    # Either person can pick for the agent that answers them. One Claude choice
    # runs on both Claude agents, independent of which one wrote the row.
    for picker in agents:
        async with sessions.begin() as db:
            await clear_thread_model(db, **key)
        change = await pick_thread(
            _pick(service, agents[picker], actor, sessions),
            "anthropic:claude-haiku-5-5",
            thread_id="thread",
            admin=False,
        )
        assert isinstance(change, ThreadModelChange)
        async with sessions() as db:
            assert await get_thread_choice(db, **key) == ModelRef(
                provider="anthropic", id="claude-haiku-5-5"
            )
            for name in agents:
                applied = await apply_thread_model(
                    db,
                    agent=ma_agents[name],
                    tenant_id=template.tenant_id,
                    platform="discord",
                    conversation_id="thread",
                    anthropic_backend=True,
                )
                assert (applied.model_override, applied.fell_back) == ("claude-haiku-5-5", False), (
                    f"{name} runs the shared Claude choice after {picker} picks"
                )

    async with sessions.begin() as db:
        await clear_thread_model(db, **key)
    first = await pick_thread(
        _pick(service, agents["agent-a"], actor, sessions),
        LUNA,
        thread_id="thread",
        admin=False,
    )
    assert isinstance(first, ThreadModelChange)
    async with sessions() as db:
        assert await get_thread_consent(db, **key, agent_id=agents["agent-a"].agent_id)
        assert await get_thread_consent(db, **key, agent_id=agents["agent-b"].agent_id) is None
        assert (
            await thread_backend(
                db,
                tenant_id=template.tenant_id,
                platform="discord",
                conversation_id="thread",
                agent_id=agents["agent-a"].agent_id,
                daimon_record=False,
            )
            is not None
        )
        assert (
            await thread_backend(
                db,
                tenant_id=template.tenant_id,
                platform="discord",
                conversation_id="thread",
                agent_id=agents["agent-b"].agent_id,
                daimon_record=False,
            )
            is None
        )
        other = await apply_thread_model(
            db,
            agent=ma_agents["agent-b"],
            tenant_id=template.tenant_id,
            platform="discord",
            conversation_id="thread",
            anthropic_backend=True,
        )
        assert (other.model_override, other.fell_back) == (None, False), (
            "the other agent keeps its own model without a notice"
        )

    second = await pick_thread(
        _pick(service, agents["agent-b"], actor, sessions),
        LUNA,
        thread_id="thread",
        admin=False,
    )
    assert isinstance(second, ThreadModelChange)
    async with sessions() as db:
        assert await get_thread_consent(db, **key, agent_id=agents["agent-a"].agent_id)
        assert await get_thread_consent(db, **key, agent_id=agents["agent-b"].agent_id)
        for name in agents:
            applied = await thread_backend(
                db,
                tenant_id=template.tenant_id,
                platform="discord",
                conversation_id="thread",
                agent_id=agents[name].agent_id,
                daimon_record=False,
            )
            assert applied is not None and applied.consent is not None
            assert applied.consent.backend == "openai"

    # A pick owned by the answering agent is reported if its own run becomes
    # unavailable; the other agent is not given that owner's notice.
    async with sessions.begin() as db:
        await clear_thread_model(db, **key)
        await set_thread_model(
            db,
            **key,
            model="gpt-6-luna",
            provider="openai",
            agent_id=agents["agent-a"].agent_id,
        )
    async with sessions() as db:
        owner = await apply_thread_model(
            db,
            agent=ma_agents["agent-a"],
            tenant_id=template.tenant_id,
            platform="discord",
            conversation_id="thread",
            anthropic_backend=True,
        )
        other = await apply_thread_model(
            db,
            agent=ma_agents["agent-b"],
            tenant_id=template.tenant_id,
            platform="discord",
            conversation_id="thread",
            anthropic_backend=True,
        )
        assert owner.fell_back and not other.fell_back

    back = await choose_thread_model(
        sessions,
        tenant_id=template.tenant_id,
        platform="discord",
        thread_id="thread",
        choice="default",
    )
    assert back.model_id is None
    async with sessions() as db:
        assert await get_thread_choice(db, **key) is None
        for name in agents:
            assert await get_thread_consent(db, **key, agent_id=agents[name].agent_id) is None


async def test_a_worded_pick_looks_up_the_asking_persons_answer_from_real_rows(owned):
    service, template, actor, sessions = owned
    room, staff_role, outside_role = (
        "720000000000000001",
        "710000000000000001",
        "710000000000000002",
    )
    async with sessions.begin() as db:
        db.add(ChannelConfig(tenant_id=template.tenant_id, channel_id=room, agent_name="agent-a"))
        db.add(TenantConfig(tenant_id=template.tenant_id, agent_name="agent-a"))
        await set_access_policy(
            db,
            tenant_id=template.tenant_id,
            policy=TenantAccessPolicy.model_validate(
                from_yaml_spaces(
                    {
                        "outside": {
                            "rooms": [room],
                            "guest_roles": [outside_role],
                            "agent": "agent-b",
                        }
                    }
                )
            ).model_copy(update={"internal_role_ids": (staff_role,)}),
        )
        for key in ("spaces", "audience_hold"):
            db.add(
                FeatureValue(
                    tenant_id=template.tenant_id,
                    tier="workspace",
                    key=key,
                    value="on",
                    surface="cli",
                )
            )
        for user, role in (("staff", staff_role), ("outside", outside_role)):
            await upsert_member(
                db,
                tenant_id=template.tenant_id,
                platform_user_id=user,
                is_admin=False,
                role_ids=(role,),
                now=datetime.now(UTC),
            )
    router = MARouter()
    agents = [
        ma_agent(id=name, name=name, tenant_id=template.tenant_id)
        for name in ("agent-a", "agent-b")
    ]
    router.add_agent_list(*agents)
    for agent in agents:
        router.add_agent(agent)
    for environment in (ma_environment(id="env_1", name="default", tenant_id=template.tenant_id),):
        router.add_environment_list(environment)
        router.add_environment(environment)
    anthropic = build_fake_anthropic(router.dispatch)
    for user, expected in (("staff", "agent-a"), ("outside", "agent-b")):
        async with sessions() as db:
            roster = await load_roster(
                db,
                anthropic,
                tenant_id=template.tenant_id,
                platform="discord",
                channel_id=room,
                thread_id="730000000000000001",
                default=DeploymentDefault(agent_name="agent-a"),
                records=sessions,
                requester_id=user,
            )
        assert roster.answering is not None and roster.answering.name == expected, (
            "/here shows the asking person's agent"
        )
        pick = await thread_pick_for(
            service=service,
            anthropic=anthropic,
            sessionmaker=sessions,
            settings=None,
            default=DeploymentDefault(agent_name="agent-a"),
            actor=actor,
            platform="discord",
            channel_id=room,
            thread_id="730000000000000001",
            platform_user_id=user,
        )
        assert pick is not None and pick.agent.name == expected
        assert pick.agent.agent_id == derive_agent_uuid(
            tenant_id=template.tenant_id, ma_agent_id=expected
        )
        changed = await pick_thread(pick, LUNA, thread_id="730000000000000001", admin=False)
        assert isinstance(changed, ThreadModelChange)
        async with sessions() as db:
            assert (
                await get_thread_consent(
                    db,
                    tenant_id=template.tenant_id,
                    platform="discord",
                    thread_id="730000000000000001",
                    agent_id=pick.agent.agent_id,
                )
                is not None
            ), "a request in words stores this agent's own consent"


def test_a_typed_word_names_its_catalog_value():
    """A typed family name maps to its catalog value; a catalog value is kept."""
    assert pick_value(" Sonnet ") == "anthropic:claude-sonnet-5-6", "the family's value"
    assert pick_value(LUNA) == LUNA, "a value stays"
