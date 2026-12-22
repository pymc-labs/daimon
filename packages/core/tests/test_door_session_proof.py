"""A signed read proved by the session's ordinary credential and its running, stamped turn.

The receiver's own token is the other proof. Both must give the same decision, so the tests
imported below are the receiver token's own, run again with the ordinary credential.
"""

from __future__ import annotations

import asyncio
from dataclasses import replace
from datetime import timedelta
from uuid import uuid4

import pytest
from daimon.core._models import AgentMcpCredential, MuxOperation
from daimon.core.config import Settings
from daimon.core.door_registration import eligible_door_registrations
from daimon.core.door_selection import listed_reads
from daimon.core.mcp_auth import (
    DoorTokenFacts,
    IssuedDoorToken,
    SessionCredential,
    mint_chat_mcp_token,
)
from daimon.core.mux_backend import resource_scope
from daimon.core.stores import mux_state
from daimon.core.turn_hold import TurnHold
from daimon.testing.ma_models import ma_agent
from sqlalchemy import update

from . import test_door_decision as receiver
from .conftest import origin_clock as origin_clock
from .test_door_decision import (
    AGENT_PATH,
    SECRET,
    _at,
    _dispatch,
    _document_bytes,
    _refused,
)
from .test_door_decision import api as api
from .test_signed_evidence import AGENT, ASKER, GENERAL, _policy, _set_tool
from .test_signed_evidence import certified_room as certified_room
from .test_signed_evidence import sessions as sessions

receiver_setup = receiver.read_setup

test_live_discord_admin_requires_current_guild_permissions = (
    receiver.test_live_discord_admin_requires_current_guild_permissions
)
test_live_discord_next_request_sees_changed_permissions = (
    receiver.test_live_discord_next_request_sees_changed_permissions
)
test_live_discord_validates_the_actual_audience = (
    receiver.test_live_discord_validates_the_actual_audience
)
test_read_checks_disposition_before_provider_and_under_lock = (
    receiver.test_read_checks_disposition_before_provider_and_under_lock
)
test_read_compares_the_original_mapping_after_provider_retrieval = (
    receiver.test_read_compares_the_original_mapping_after_provider_retrieval
)
test_read_dispatch_and_release_keep_the_original_request = (
    receiver.test_read_dispatch_and_release_keep_the_original_request
)
test_read_rechecks_ordinary_connections_and_operator_permission = (
    receiver.test_read_rechecks_ordinary_connections_and_operator_permission
)
test_read_requires_current_admission_seals_and_memory = (
    receiver.test_read_requires_current_admission_seals_and_memory
)
test_read_translates_strict_evidence_refusals = (
    receiver.test_read_translates_strict_evidence_refusals
)
test_read_uses_the_original_invocation_before_waiting = (
    receiver.test_read_uses_the_original_invocation_before_waiting
)


@pytest.fixture
async def read_setup(receiver_setup):
    """The same session and turn, asking with its ordinary credential."""
    setup = receiver_setup
    setup.mounted = setup.issued
    authority = setup.mounted.facts.authority
    async with setup.sessions.begin() as db:
        _, jti, expires_at = await mint_chat_mcp_token(
            db,
            account_id=authority.account_id,
            agent_id=authority.agent_id,
            secret=SECRET.encode(),
            now=_at(1),
            chat_session_id=authority.relay.grant,
        )
    credential = SessionCredential(
        tenant_id=authority.tenant_id,
        account_id=authority.account_id,
        agent_id=authority.agent_id,
        grant=authority.relay.grant,
        hold=None,
        jti=jti,
        expires_at=expires_at,
        asker_user_id=ASKER,
        one_turn=False,
    )
    setup.issued = IssuedDoorToken(
        DoorTokenFacts(authority, jti, expires_at, by_session=True), credential
    )
    setup.request["token"] = credential
    return setup


def _use(setup, **changes):
    setup.request["token"] = replace(setup.request["token"], **changes)


async def _without_mount(setup):
    """The session as it will be once the receiver joins its ordinary configuration."""
    data = setup.snapshot.model_dump(mode="json")
    data.pop("door_mount")
    await setup.change_mapping(effective_config=data)
    setup.effective["vault_ids"] = ["ordinary"]


async def test_both_proofs_give_the_same_decision(api, read_setup):
    setup = read_setup
    by_token = await _dispatch_with(setup, api, setup.mounted.token)
    by_session = await _dispatch(setup, api)
    assert by_session.document_bytes == by_token.document_bytes == _document_bytes(setup)
    for field in ("pin", "operation", "arguments_json", "history", "released", "registration"):
        assert getattr(by_session, field) == getattr(by_token, field), field
    # One identity: person, agent, session row, grant, hold and seals.
    assert by_session.facts.authority == by_token.facts.authority
    assert by_session.facts.by_session and not by_token.facts.by_session


async def _dispatch_with(setup, api, token):
    setup.queue()
    return await setup.read(api, token=token)


async def test_a_session_without_a_mount_reads_with_its_ordinary_credential_only(api, read_setup):
    setup = read_setup
    await _without_mount(setup)
    dispatch = await _dispatch(setup, api)
    assert dispatch.document_bytes == _document_bytes(setup)

    await _refused(setup, api, "incapable", token=setup.mounted.token)
    setup.effective["vault_ids"] = ["other"]
    setup.queue()
    await _refused(setup, api, "changed")


@pytest.mark.parametrize(
    ("case", "reason"),
    [
        (case, reason)
        for case, reason in (
            receiver.test_read_requires_recorded_and_effective_managed_agents_installation
        )
        .pytestmark[0]
        .args[1]
        # These four are about the receiver's own token and slot; `native-agent` mints one.
        if case not in {"unmounted", "other-slot", "first-token", "slot-digest", "native-agent"}
    ],
)
async def test_the_live_session_is_checked_the_same_way(api, read_setup, case, reason):
    check = receiver.test_read_requires_recorded_and_effective_managed_agents_installation
    await check(api, read_setup, case, reason)


@pytest.mark.parametrize("change", [{"name": "other"}, {"digest": "stale"}])
async def test_a_mounted_session_still_needs_its_current_slot(api, read_setup, change):
    setup = read_setup
    data = setup.snapshot.model_dump(mode="json")
    data["door_mount"]["slots"][0].update(change)
    await setup.change_mapping(effective_config=data)
    setup.queue()
    await _refused(setup, api, "access")


async def _stop(setup):
    scope = resource_scope(
        tenant_id=str(setup.room.tenant_id), account_id=str(setup.room.caller.person)
    )
    key = "turn-1:cancel:0"
    async with setup.sessions.begin() as db:
        operation = await mux_state.begin_operation(
            db,
            scope,
            key=key,
            request_digest="item-a",
            operation_id="item-b",
            now=setup.clock.now(),
            slot=setup.lease.slot,
        )
        record = operation.record.model_dump(mode="json")
        record["operation"]["status"] = "failed"
        await db.execute(
            update(MuxOperation)
            .where(MuxOperation.key == key)
            .values(record=record, status="failed")
        )


async def _hold_session(setup):
    data = setup.snapshot.model_dump(mode="json") | {"mcp_hold": "held"}
    await setup.change_mapping(effective_config=data)


@pytest.mark.parametrize(
    ("case", "reason"),
    [
        ("no-stamp", "invocation"),
        ("not-a-mention", "invocation"),
        ("turn-over", "invocation"),
        ("stopped", "cancelled"),
        ("lease-lost", "changed"),
        ("held-session", "access"),
        ("write", "access"),
        ("unknown-tool", "access"),
    ],
)
@pytest.mark.parametrize("receiver_setup", [False], indirect=True, ids=["with-a-write"])
async def test_both_proofs_refuse_before_the_provider(api, read_setup, case, reason):
    setup = read_setup
    changes = {}
    if case == "no-stamp":
        await setup.change_origin(lease_holder=None, lease_fence=None)
    elif case == "not-a-mention":
        await setup.change_origin(direct_mention_message_id=None)
    elif case == "turn-over":
        await setup.change_origin(chat_session_id=None, lease_holder=None, lease_fence=None)
    elif case == "stopped":
        await _stop(setup)
    elif case == "lease-lost":
        await setup.change_origin(lease_fence=2)
    elif case == "held-session":
        await _hold_session(setup)
    else:
        changes["tool_name"] = {"write": "toggl_log", "unknown-tool": "unlisted"}[case]
    for token in (setup.request["token"], setup.mounted.token):
        await _refused(setup, api, reason, token=token, **changes)
    assert not setup.script.requests
    assert setup.discord.bot_reads == 0


@pytest.mark.parametrize(
    ("changes", "reason"),
    [
        ({"grant": str(uuid4())}, "invocation"),
        ({"account_id": uuid4()}, "invocation"),
        ({"agent_id": uuid4()}, "changed"),
        ({"one_turn": True}, "changed"),
        ({"hold": TurnHold("discord", GENERAL, client=False)}, "access"),
    ],
    ids=["another-session", "another-person", "another-agent", "slot-wide-grant", "held"],
)
async def test_a_credential_that_is_not_this_turns_own_is_refused(api, read_setup, changes, reason):
    _use(read_setup, **changes)
    await _refused(read_setup, api, reason)
    assert not read_setup.script.requests


@pytest.mark.parametrize("change", ["agent", "workspace"])
async def test_an_undeclared_agent_or_workspace_is_refused(api, read_setup, change):
    setup = read_setup
    declared = setup.request["settings"]
    (server,) = declared.mcp_identity.doors
    server = server.model_copy(
        update={"agents": ("other",)}
        if change == "agent"
        else {"workspaces": frozenset({"discord:1"})}
    )
    settings = Settings.model_validate(
        declared.model_dump() | {"mcp_identity": {"servers": [server.model_dump()]}}
    )
    (registration,) = eligible_door_registrations(settings)
    await _refused(setup, api, "access", settings=settings, registration=registration)
    assert not setup.script.requests


@pytest.mark.parametrize("change", ["revoked", "deleted", "renewed", "moved"])
async def test_a_credential_withdrawn_during_the_read_is_refused(api, read_setup, change):
    setup = read_setup

    async def withdraw(request):
        if request.url.path == AGENT_PATH:
            values = {
                "revoked": {"revoked_at": _at(3)},
                "deleted": {"jti": uuid4()},
                "renewed": {"renewal_root": uuid4()},
                "moved": {"agent_id": str(uuid4())},
            }[change]
            await setup.change_token(**values)

    setup.interleave = withdraw
    setup.queue()
    await _refused(setup, api, "access")


async def test_a_read_ends_with_the_credential(api, read_setup, monkeypatch):
    setup = read_setup
    monkeypatch.setattr(asyncio.get_running_loop(), "time", lambda: 100.0)
    _use(setup, expires_at=_at(7))
    assert (await _dispatch(setup, api)).deadline == 104.0
    for expires_at in (_at(3), setup.issued.facts.expires_at + timedelta(seconds=1)):
        _use(setup, expires_at=expires_at)
        setup.queue()
        await _refused(setup, api, "access")


@pytest.mark.parametrize("one_turn", [False, True], ids=["session", "one-turn"])
async def test_a_tool_list_follows_the_running_turns_place(read_setup, one_turn):
    setup = read_setup
    if one_turn:
        await setup.change_origin(chat_session_id=str(setup.origin.id))
        _use(setup, one_turn=True, grant=str(setup.origin.id))
    assert await _list(setup) == ("read", "summary")
    # A reply that is not a mention is in the same place, so the list does not change.
    await setup.change_origin(direct_mention_message_id=None, lease_holder=None, lease_fence=None)
    assert await _list(setup) == ("read", "summary")
    await _set_tool(setup.room, "tools/read", "deny")
    assert await _list(setup) == ("summary",)


@pytest.mark.parametrize(
    "case",
    [
        "held",
        "outside-every-space",
        "private-thread",
        "unattended",
        "foreign-sender",
        "shared-channel",
        "another-agent",
        "undeclared-agent",
        "own-server",
        "own-sign-in",
        "scoped-relay",
        "slot-wide-grant",
        "unknown-person",
    ],
)
async def test_a_tool_list_is_empty_where_the_receiver_would_not_be_installed(read_setup, case):
    setup = read_setup
    changes, agent = {}, None
    upstream = setup.request["registration"].upstream_url
    if case == "held":
        changes["hold"] = TurnHold("discord", GENERAL, client=False)
    elif case == "outside-every-space":
        async with setup.sessions.begin() as writer:
            await _policy(writer, setup.room.tenant_id, attached=())
    elif case == "private-thread":
        await setup.change_origin(public_thread=False)
    elif case == "unattended":
        await setup.change_origin(attended=False)
    elif case == "foreign-sender":
        await setup.change_origin(sender_foreign=True)
    elif case == "shared-channel":
        await setup.change_origin(shared_channel=True)
    elif case == "another-agent":
        await setup.change_origin(responder_ma_agent_id="agent_other")
    elif case == "own-sign-in":
        async with setup.sessions.begin() as writer:
            writer.add(
                AgentMcpCredential(
                    tenant_id=setup.room.tenant_id,
                    agent_id=setup.request["token"].agent_id,
                    mcp_server_url=upstream,
                    encrypted_token=b"example",
                )
            )
    elif case == "slot-wide-grant":
        changes["one_turn"] = True
    elif case == "unknown-person":
        changes["asker_user_id"] = None
    else:
        name, server = {
            "undeclared-agent": ("other", None),
            "own-server": ("reader", ("tools", "https://own.example/mcp")),
            "scoped-relay": ("reader", ("scoped", "https://app.example/mcp-identity/scoped")),
        }[case]
        agent = _agent(setup, name=name, server=server)
    assert await _list(setup, agent=agent, **changes) == ()
    assert not setup.script.requests and setup.discord.bot_reads == 0


@pytest.mark.parametrize(
    ("case", "expected"),
    [
        ("session", ("read", "summary")),
        ("operator-denied", ("summary",)),
        ("one-turn", ()),
        ("held", ()),
        ("undeclared-agent", ()),
        ("own-server", ()),
        ("expired-turn", ()),
    ],
)
async def test_a_tool_list_with_no_turn_running_follows_the_declaration(read_setup, case, expected):
    """Claude lists a session's tools while the session is being created, before its turn."""
    setup = read_setup
    changes, agent = {}, None
    if case == "expired-turn":
        await setup.change_origin(expires_at=_at(2))
    else:
        await setup.change_origin(chat_session_id=None, lease_holder=None, lease_fence=None)
    if case == "operator-denied":
        policy = setup.request["settings"].tool_safety.model_validate({"denied": ["tools/read"]})
        setup.request["settings"].tool_safety = policy
    elif case == "one-turn":
        changes["one_turn"] = True
    elif case == "held":
        changes["hold"] = TurnHold("discord", GENERAL, client=False)
    elif case == "undeclared-agent":
        agent = _agent(setup, name="other")
    elif case == "own-server":
        agent = _agent(setup, server=("tools", "https://own.example/mcp"))
    assert await _list(setup, agent=agent, **changes) == expected


def _agent(setup, *, name="reader", server=None):
    servers = [] if server is None else [{"type": "url", "name": server[0], "url": server[1]}]
    return ma_agent(id=AGENT, tenant_id=setup.room.tenant_id, name=name, mcp_servers=servers)


async def _list(setup, *, agent=None, **changes):
    return await listed_reads(
        setup.sessions,
        settings=setup.request["settings"],
        registration=setup.request["registration"],
        credential=replace(setup.request["token"], **changes),
        agent=agent or _agent(setup),
        clock=lambda: _at(3),
    )
