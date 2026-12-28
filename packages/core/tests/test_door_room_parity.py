"""Compare room read authorization for Claude and hosted provider turns."""

from __future__ import annotations

import json
from copy import deepcopy
from datetime import timedelta
from types import SimpleNamespace
from typing import Literal
from uuid import uuid4

import httpx
import pytest
from anthropic.types.beta import BetaManagedAgentsAgent
from daimon.core import door_decision, door_hosted
from daimon.core.authz import Subject
from daimon.core.channel_rules import set_channel_rule
from daimon.core.db import read_only_snapshot
from daimon.core.discord_admission import DiscordAdmission, LiveGuild
from daimon.core.door_decision import ReadRefused
from daimon.core.door_hosted import HostedCredential
from daimon.core.mcp_auth import mint_agent_mcp_token, mint_chat_mcp_token
from daimon.core.scope import DeploymentDefault
from daimon.core.session_seal import origin_stamp, seal_ids
from daimon.core.signed_evidence import (
    EvidenceCandidate,
    confirm_signed_evidence,
    signed_evidence_in,
)
from daimon.core.stores import discord_admission_kv, mux_state
from daimon.core.turn.admission import Admission
from daimon.core.turn.prepare import stamp_session_seal
from mux.contracts.profile import Profile
from mux.contracts.resources import ProviderBinding
from mux.profiles.openai import PERSISTENT_WORKSPACE
from mux.profiles.selfhosted import LOOP
from mux.testing.isolated_sdk import build_async_anthropic

from .test_door_decision import SECRET, SESSION, SESSION_PATH, ReadSetup
from .test_door_decision import read_setup as read_setup
from .test_signed_evidence import (
    ASKER,
    GENERAL,
    GUILD,
    OPERATION,
    TEAM,
    THREAD,
    VR,
    _at,
    _stored_change,
)
from .test_signed_evidence import certified_room as certified_room
from .test_signed_evidence import sessions as sessions


async def _hosted_credential(
    setup: ReadSetup, host: Profile = PERSISTENT_WORKSPACE, minted_for: Profile | None = None
) -> HostedCredential:
    """The credential of a turn on `host`, or one that `minted_for`'s turns get."""
    origin, slot = setup.origin, setup.lease.slot
    agent_id = setup.issued.facts.authority.agent_id
    grant, jti = str(origin.id), uuid4()
    await setup.change_origin(chat_session_id=grant)
    async with setup.sessions.begin() as db:
        binding = await mux_state.read_execution_binding(db, slot, lock=False)
        assert isinstance(binding, ProviderBinding)
        await mux_state.put_binding(
            db,
            ProviderBinding(
                id=binding.id,
                thread=slot.thread,
                provider=host.provider,
                profile=host.profile_id,
                native_refs={"session": "hosted-session", "agent": origin.responder_ma_agent_id},
                generation=binding.generation + 1,
                config_revision=binding.config_revision,
                legacy_account_id=slot.account_id,
            ),
            expected_generation=binding.generation,
        )
        if (minted_for or host) is LOOP:
            _, jti, _ = await mint_chat_mcp_token(
                db,
                account_id=origin.account_id,
                agent_id=agent_id,
                secret=SECRET.encode(),
                now=_at(1),
                ttl=timedelta(seconds=432),
                anthropic_disabled=True,
            )
        else:
            await mint_agent_mcp_token(
                db,
                account_id=origin.account_id,
                tenant_id=origin.tenant_id,
                agent_id=agent_id,
                label="offline provider turn",
                secret=SECRET.encode(),
                now=_at(1),
                ttl_days=0.005,
                chat_execution=True,
                surface="provider_turn",
                jti=jti,
            )
    return HostedCredential(
        origin.tenant_id, origin.account_id, agent_id, grant, jti, _at(433), ASKER
    )


async def _hosted_read(
    setup: ReadSetup, host: Profile = PERSISTENT_WORKSPACE, minted_for: Profile | None = None
):
    credential = await _hosted_credential(setup, host, minted_for)
    settings = setup.request["settings"]
    (declaration,) = settings.mcp_identity.doors
    return await door_hosted.decide_hosted_read(
        setup.sessions,
        settings=settings,
        discord=setup.discord.reader,
        credential=credential,
        registration=setup.request["registration"],
        declaration=declaration,
        saved=BetaManagedAgentsAgent.model_validate(setup.saved),
        tool_name=setup.request["tool_name"],
        arguments=setup.request["arguments"],
    )


@pytest.mark.parametrize("host", [PERSISTENT_WORKSPACE, LOOP], ids=lambda p: p.provider)
@pytest.mark.parametrize("minted_for", [PERSISTENT_WORKSPACE, LOOP], ids=lambda p: p.provider)
async def test_a_hosts_turn_reads_with_the_credential_that_host_mints_alone(
    read_setup: ReadSetup, host: Profile, minted_for: Profile
) -> None:
    if host is minted_for:
        decision = await _hosted_read(read_setup, host, minted_for)
        assert decision.tool == read_setup.request["tool_name"]
        return
    with pytest.raises(ReadRefused) as refused:
        await _hosted_read(read_setup, host, minted_for)
    assert refused.value.reason == "changed"


def _narrow_room(setup: ReadSetup) -> None:
    # Keep the asker inside the room and exclude three other team members.
    overwrites = setup.discord.channel(GENERAL)["permission_overwrites"]
    for member in ("730000000000000011", "730000000000000012", "730000000000000013"):
        setup.discord.server.members.append({"user": {"id": member}, "roles": [TEAM]})
        overwrites.append({"id": member, "type": 1, "allow": "0", "deny": str(VR)})


async def _set_readers_rule(setup: ReadSetup) -> None:
    change = await set_channel_rule(
        setup.request["client"],
        setup.sessions,
        tenant_id=setup.origin.tenant_id,
        platform="discord",
        channel_id=GENERAL,
        readers="inside",
        subject=Subject(is_admin=True, operator=True),
        default=DeploymentDefault(agent_name="reader"),
        actor_account_id=setup.origin.account_id,
    )
    assert change.changed and change.before.readers == "any" and change.rule.readers == "inside"


async def _stamp_reused_session(setup: ReadSetup, effective: dict) -> None:
    async def provider(request: httpx.Request) -> httpx.Response:
        assert request.url.path == SESSION_PATH
        if request.method != "GET":
            assert request.method == "POST"
            effective["metadata"].update(json.loads(request.content)["metadata"])
        return httpx.Response(200, json=effective)

    async with build_async_anthropic(
        transport=httpx.MockTransport(provider),
        base_url="https://provider.example",
        api_key="test",
    ) as client:
        await stamp_session_seal(
            SimpleNamespace(sessionmaker=setup.sessions, anthropic=client),
            SESSION,
            Admission(
                account_id=setup.origin.account_id,
                agent=BetaManagedAgentsAgent.model_validate(setup.saved),
                environment=None,
                config=None,
                origin_channel_id=GENERAL,
                origin_thread_id=THREAD,
                origin_seal_ids=frozenset({GENERAL}),
                memory_read_only=True,
            ),
            tenant_id=setup.origin.tenant_id,
            now=lambda: _at(3),
        )
    assert seal_ids(effective["metadata"]) == {GENERAL}


@pytest.mark.parametrize(
    ("case", "claude_allowed", "hosted_allowed"),
    [
        ("wide-room-writable-memory", True, True),
        ("one-member-outside-writable-memory", True, True),
        ("three-team-members-outside-writable-memory", False, False),
        ("no-mention", False, False),
        ("private-thread", False, False),
        ("shared-channel", False, False),
        ("foreign-sender", False, False),
        ("helper", False, False),
        ("guest", False, False),
        ("narrowed-during-turn-read-only-memory", False, False),
        ("narrowed-during-turn-writable-memory", False, False),
        # test_door_relay.py's sealed case checks hosted mount and relay refusal.
        ("narrow-from-start-read-only-memory", True, "sealed-relay"),
        ("narrow-from-start-writable-memory", False, "sealed-relay"),
        ("narrow-from-start-read-only-mount-writable-turn", True, "sealed-relay"),
        ("next-turn-after-narrowing", True, "sealed-relay"),
        ("next-turn-after-widening", True, True),
        ("stored-readers-rule-during-turn", False, False),
    ],
)
async def test_room_read_verdicts(
    read_setup: ReadSetup,
    case: str,
    claude_allowed: bool,
    hosted_allowed: bool | Literal["sealed-relay"],
) -> None:
    setup = read_setup
    unstamped = {
        "no-mention": {"direct_mention_message_id": None, "direct_mention_user_id": None},
        "private-thread": {"public_thread": False},
        "shared-channel": {"shared_channel": True},
        "foreign-sender": {"sender_foreign": True},
        "helper": {"helper_of": uuid4()},
    }
    if case in unstamped:
        await setup.change_origin(**unstamped[case])
    if case == "private-thread":
        (thread,) = setup.discord.server.threads
        thread["type"] = 12
    if case == "guest":
        setup.discord.member(ASKER)["roles"] = []
        setup.discord.channel(GENERAL)["permission_overwrites"].append(
            {"id": ASKER, "type": 1, "allow": str(VR), "deny": "0"}
        )
    if case.startswith(("narrowed-during-turn", "narrow-from-start")) or (
        case == "next-turn-after-narrowing"
    ):
        _narrow_room(setup)
    if case in ("one-member-outside-writable-memory", "three-team-members-outside-writable-memory"):
        await _stored_change(setup.room, team_role_ids=[TEAM])
        blocked = "710000000000000091"
        setup.discord.server.roles[int(blocked)] = 0
        members = ("730000000000000011", "730000000000000012", "730000000000000013")
        for member in members[:1] if case.startswith("one") else members:
            setup.discord.server.members.append({"user": {"id": member}, "roles": [TEAM, blocked]})
        setup.discord.channel(GENERAL)["permission_overwrites"].append(
            {"id": blocked, "type": 0, "allow": "0", "deny": str(VR)}
        )
    if case == "stored-readers-rule-during-turn":
        await _set_readers_rule(setup)

    effective = deepcopy(setup.effective)
    if case.startswith("narrow-from-start") or case == "next-turn-after-widening":
        await setup.change_mapping(seal_ids=[GENERAL])
        effective["metadata"].update(
            origin_stamp(channel_id=GENERAL, thread_id=THREAD, seal=frozenset({GENERAL}))
        )
    if case == "next-turn-after-narrowing":
        await _stamp_reused_session(setup, effective)
    if case.endswith("writable-memory"):
        await setup.change_origin(memory_read_only=False)
        await setup.change_mapping(
            effective_config=setup.snapshot.model_dump(mode="json") | {"memory_read_only": False}
        )
        effective["resources"][0]["access"] = "read_write"
    elif case.endswith("read-only-mount-writable-turn"):
        await setup.change_origin(memory_read_only=False)
    if case not in unstamped:
        setup.queue(session=effective)

    claude_refusal = None
    try:
        await setup.read(door_decision)
    except ReadRefused as refusal:
        claude_refusal = refusal.reason

    if hosted_allowed == "sealed-relay":
        assert (claude_refusal is None) == claude_allowed, f"Claude: {claude_refusal or 'allowed'}"
        return

    hosted_refusal = None
    try:
        hosted = await _hosted_read(setup)
        assert hosted.confirm_release is not None
        await hosted.confirm_release(hosted.deadline)
    except ReadRefused as refusal:
        hosted_refusal = refusal.reason

    assert (claude_refusal is None, hosted_refusal is None) == (claude_allowed, hosted_allowed), (
        f"Claude: {claude_refusal or 'allowed'}, hosted: {hosted_refusal or 'allowed'}"
    )
    if case in ("narrowed-during-turn-read-only-memory", "stored-readers-rule-during-turn"):
        assert claude_refusal == hosted_refusal == "access"


@pytest.mark.parametrize("fresh_evidence", [False, True], ids=["invalidated", "fresh-evidence"])
async def test_hosted_room_read_refuses_release_after_discord_permissions_narrow(
    read_setup: ReadSetup, monkeypatch: pytest.MonkeyPatch, fresh_evidence: bool
) -> None:
    now = _at(3)

    async def clock(_session):
        return now

    monkeypatch.setattr(discord_admission_kv, "database_now", clock)
    read_setup.discord.reader = DiscordAdmission(
        read_setup.request["settings"], read_setup.sessions
    )
    decision = await _hosted_read(read_setup)
    assert decision.confirm_release is not None
    await decision.confirm_release(decision.deadline)

    _narrow_room(read_setup)
    now = _at(4)
    await discord_admission_kv.mark_material_change(read_setup.sessions, read_setup.room.tenant_id)
    now = _at(5)

    if fresh_evidence:
        # Release normally confirms the original observation. Supply a fresh one
        # at the evidence boundary to exercise the room guard during release.
        live = await read_setup.discord.reader.read_for_room(
            tenant_id=read_setup.room.tenant_id,
            guild_id=GUILD,
            parent_id=GENERAL,
            thread_id=THREAD,
            ready_by=decision.deadline,
        )
        assert isinstance(live, LiveGuild)
        async with read_only_snapshot(read_setup.sessions) as db:
            refreshed = await signed_evidence_in(
                db, caller=read_setup.room.caller, operation=OPERATION, live=live
            )
        assert isinstance(refreshed, EvidenceCandidate)

        async def confirm_fresh(db, *, candidate: EvidenceCandidate):
            assert candidate.facts.policy_rev == refreshed.facts.policy_rev
            return await confirm_signed_evidence(db, candidate=refreshed)

        monkeypatch.setattr(door_hosted, "confirm_signed_evidence", confirm_fresh)

    with pytest.raises(ReadRefused) as refused:
        await decision.confirm_release(decision.deadline)
    assert refused.value.reason == ("access" if fresh_evidence else "unavailable")


@pytest.mark.parametrize("read_setup", ["private"], indirect=True)
@pytest.mark.parametrize("surface", ["managed", "hosted"])
@pytest.mark.parametrize("change", ["private-chat-off", "source-restricted"])
async def test_live_private_reads_observe_access_changes(
    read_setup: ReadSetup, surface: str, change: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    from daimon.core import door_routine
    from daimon.core.direct_messages import SEALED_SINCE_MESSAGE
    from daimon.core.stores.direct_messages import set_dm_enabled

    setup = read_setup
    monkeypatch.setattr(door_routine, "database_clock", setup.clock.read)
    if change == "private-chat-off":
        async with setup.sessions.begin() as db:
            await set_dm_enabled(db, tenant_id=setup.origin.tenant_id, enabled=False)
        message = "Private access revoked."
    else:
        await _set_readers_rule(setup)
        message = SEALED_SINCE_MESSAGE

    with pytest.raises(ReadRefused) as refused:
        if surface == "hosted":
            await _hosted_read(setup)
        else:
            setup.queue()
            await door_decision.decide_read(setup.sessions, **setup.request)
    assert refused.value.message == message


@pytest.mark.parametrize("read_setup", ["private"], indirect=True)
@pytest.mark.parametrize("surface", ["managed", "hosted"])
async def test_a_private_chat_copies_a_pinned_room_the_person_can_open_on_every_provider(
    read_setup: ReadSetup, surface: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    from daimon.core import door_routine

    setup = read_setup
    monkeypatch.setattr(door_routine, "database_clock", setup.clock.read)
    if surface == "hosted":
        decision = await _hosted_read(setup)
    else:
        setup.queue()
        decision = await door_decision.decide_read(setup.sessions, **setup.request)
    assert decision.document.place.history.rooms == (
        "discord:700000000000000001:720000000000000001",
        "discord:700000000000000001:720000000000000002",
    ), "both rooms are pinned to a Space"
