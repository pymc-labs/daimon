"""A provider turn's credential carries only the owner's opened DM fire."""

from __future__ import annotations

import uuid
from dataclasses import replace
from datetime import UTC, datetime

import httpx
import jwt
import pytest
from anthropic.types.beta import BetaManagedAgentsModelConfig
from daimon.core.authz import Surface
from daimon.core.config import McpIdentitySettings, Settings
from daimon.core.lead_intake_execution import WorkflowExecution
from daimon.core.mcp_auth import (
    GEMINI_PINNED_MCP_LABEL,
    OPENAI_PINNED_MCP_LABEL,
    mint_agent_mcp_token,
    validate_agent_mcp_token,
)
from daimon.core.mcp_identity import DmRoutineRelay
from daimon.core.turn.admission import Admission
from daimon.core.turn.prepare import (
    admitted_session_scope,
    hosted_dm_fire_receiver,
    owner_dm_binding_enabled,
    private_receiver_listing,
    session_kind,
)
from daimon.core.turn_hold import TurnHold
from daimon.testing.builders import new_routine, plain_turn_deps
from daimon.testing.ma_models import ma_agent, ma_environment
from daimon.testing.shared_helpers import door_settings
from mux.contracts.config import ConfigRevision, ResolvedBackend
from mux.contracts.ids import ChannelRef, Provider
from pydantic import SecretStr
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from ..test_mcp_auth import _seed_tenant_and_account  # pyright: ignore[reportPrivateUsage]
from .test_run_prepared_turn import (
    _admission,  # pyright: ignore[reportPrivateUsage]
    with_invocation,
)


async def hosted_claims_from_prepared(prepared, *, tenant_id: uuid.UUID) -> dict[str, object]:
    """Resolve the credential installed by a real hosted session preparation."""
    assert prepared.runtime is not None and prepared._native_spec is not None
    assert prepared.admission.backend_revision is not None
    assert prepared.admission.backend_revision.backend in ("gemini", "openai")
    scope = admitted_session_scope(
        prepared.admission, tenant_id=tenant_id, session_id=prepared.ma_session_id
    )
    (connection,) = prepared._native_spec.mcp_servers
    resolve = getattr(prepared.runtime, "mcp_secrets", None)
    if resolve is None:
        resolve = prepared.runtime.transport_factory(
            prepared.admission.backend_revision, scope
        ).mcp_secrets
    token = await resolve(scope, connection.credential_ref, connection.url)
    return jwt.decode(token, options={"verify_signature": False})


async def hosted_template_mint_case(template, prepared, connection, case: str) -> None:
    """Mint against the existing hosted-turn counterpart and real MCP verifier."""
    from daimon.core.discord_membership import open_discord_dm
    from daimon.core.lead_intake_execution import current_intake_execution
    from daimon.core.ma_identity import derive_agent_uuid
    from daimon.core.provider_routine import routine_scope_thread
    from daimon.core.turn.template_mcp import TemplateMCPCredential, consented_catalogue
    from daimon.testing.settings_mock import bare_settings

    request, *_ = template
    owner, thread = "123", "dm:fire"
    requests: list[httpx.Request] = []

    def discord(call: httpx.Request) -> httpx.Response:
        requests.append(call)
        return httpx.Response(200, json={"id": "456"})

    opened = (
        None
        if case == "room_job"
        else await open_discord_dm("offline", owner, transport=httpx.MockTransport(discord))
    )
    assert [(call.method, call.url.path) for call in requests] == (
        [] if case == "room_job" else [("POST", "/api/v10/users/@me/channels")]
    )
    async with request.deps.sessionmaker.begin() as db:
        routine = await new_routine(
            db,
            request.tenant_id,
            created_by_user_id=owner,
            agent_id=request.admission.agent.id,
            agent_name=request.admission.agent.name,
            destination_kind="channel" if case == "room_job" else "dm",
            destination_id="room" if case == "room_job" else owner,
        )
    fire = (routine.id, uuid.uuid4())
    relay = (
        None
        if case == "room_job"
        else DmRoutineRelay(routine.id, owner, fire[1], routine.updated_at.isoformat(), opened)
    )
    if case == "mismatch":
        assert relay is not None
        relay = replace(relay, execution=uuid.uuid4())
    provider = request.admission.backend_revision.backend
    admitted = with_invocation(
        request.admission,
        request.tenant_id,
        human=False,
        external_user_id=owner,
        channel_id="room" if case == "room_job" else thread,
        thread_id=routine_scope_thread(routine.id) if case == "room_job" else thread,
    )
    assert admitted.grant is not None
    admitted = replace(
        admitted,
        grant=replace(
            admitted.grant,
            surface=Surface.CHANNEL if case == "room_job" else Surface.DM,
            is_dm=case != "room_job",
            public_thread=case == "room_job",
            act_for_creator=True,
        ),
        config=admitted.config.model_copy(update={"responder_ma_agent_id": admitted.agent.id}),
        origin_channel_id="room" if case == "room_job" else thread,
        origin_thread_id=routine_scope_thread(routine.id) if case == "room_job" else thread,
        private_dm_id=None if case == "room_job" else thread,
        dm_routine_relay=relay,
        routine_sandbox_tools=provider == "openai",
    )
    eligible = door_settings("company-data")
    server = eligible.mcp_identity.doors[0]
    identity = McpIdentitySettings.model_validate(
        {"servers": [server.model_dump(mode="json") | {"channel_scoped": False}]}
    )
    on = case != "off"
    configured = bare_settings().model_copy(
        update={
            "features": {"provider_dm_signing": "on" if on else "off"},
            "mcp": request.deps.mcp,
            "mcp_identity": McpIdentitySettings() if case == "no_server" else identity,
        }
    )
    request = replace(
        request,
        admission=admitted,
        platform="discord",
        external_user_id=owner,
        thread_id=routine_scope_thread(routine.id) if case == "room_job" else thread,
        deps=replace(
            request.deps,
            settings=configured,
            public_url=str(request.deps.mcp.public_url),
        ),
    )
    held = current_intake_execution.set(fire)
    try:
        selected, runtime = await prepared(request)
    finally:
        current_intake_execution.reset(held)
    target = connection(selected)
    assert selected.source is not None
    if case == "room_turn":
        assert request.admission.grant is not None
        request = replace(
            request,
            admission=replace(
                request.admission,
                grant=replace(request.admission.grant, surface=Surface.CHANNEL, is_dm=False),
            ),
        )
    elif case == "other_platform":
        request = replace(request, platform="slack")
    elif case == "wrong_provider":
        other = "gemini" if provider == "openai" else "openai"
        profile = "gemini.inline_reuse" if other == "gemini" else "openai.conversation_only"
        model = "gemini-3.8-flash" if other == "gemini" else "gpt-6-luna"
        request = replace(
            request,
            admission=replace(
                request.admission,
                backend_revision=ConfigRevision.create(
                    request.admission.backend_revision.channel,
                    request.admission.backend_revision.local,
                    ResolvedBackend(backend=other, profile=profile, model=model),
                ),
            ),
        )
    credential = TemplateMCPCredential(
        request,
        request.scope,
        label=(GEMINI_PINNED_MCP_LABEL if provider == "gemini" else OPENAI_PINNED_MCP_LABEL)
        if case == "pinned"
        else f"{provider}-agent-turn",
    )
    credential.catalogue = consented_catalogue(selected.source, selected.target_spec)

    async def mint() -> str:
        return await credential.mint(
            target.url,
            agent_id=derive_agent_uuid(
                tenant_id=request.tenant_id, ma_agent_id=request.admission.agent.id
            ),
        )

    held = current_intake_execution.set(fire)
    try:
        if case in ("mismatch", "room_turn", "other_platform", "wrong_provider"):
            with pytest.raises(ValueError):
                await mint()
            await runtime.end_of_turn()
            return
        token = await mint()
    finally:
        current_intake_execution.reset(held)
    claims = jwt.decode(token, options={"verify_signature": False})
    if case == "room_job":
        assert claims["routine_id"] == str(routine.id)
        assert claims["execution_id"] == str(fire[1])
    if case in ("off", "pinned", "room_job"):
        assert "dm_routine" not in claims and "session_kind" not in claims
    else:
        assert claims["dm_routine"] == {
            "owner": owner,
            "channel": opened,
            "revision": routine.updated_at.isoformat(),
        }
        assert claims.get("session_kind") == ("private" if case == "eligible" else None)
    await validate_agent_mcp_token(
        request.deps.sessionmaker,
        settings=configured,
        token=token,
        secret=request.deps.mcp.jwt_secret.get_secret_value().encode(),
        scope=request.scope,
        agent_id=derive_agent_uuid(
            tenant_id=request.tenant_id, ma_agent_id=request.admission.agent.id
        ),
        now=request.now(),
        chat_execution=True,
    )
    await credential.finalize()
    await runtime.end_of_turn()


NOW = datetime(2026, 12, 29, tzinfo=UTC)
SECRET = b"s" * 32
TEMPLATES = ("gemini-agent-turn", "openai-agent-turn")


def settings(on: bool) -> Settings:
    return Settings.model_validate(
        {
            "database": {"url": "postgresql+asyncpg://example.invalid/example"},
            "features": {"provider_dm_signing": "on" if on else "off"},
        }
    )


async def minted(
    db: AsyncSession,
    *,
    label: str = "gemini-agent-turn",
    kind: str = "fire",
    relay: DmRoutineRelay | None = None,
    owner: str | None = None,
    enabled: bool | None = None,
    private: bool = False,
    routine: uuid.UUID | None = None,
    execution: uuid.UUID | None = None,
    identity: tuple[uuid.UUID, uuid.UUID] | None = None,
    hold: TurnHold | None = None,
) -> dict[str, object]:
    tenant, account = identity or await _seed_tenant_and_account(db)
    routine = routine or uuid.uuid4()
    execution = execution or uuid.uuid4()
    token = await mint_agent_mcp_token(
        db,
        account_id=account,
        tenant_id=tenant,
        agent_id=uuid.uuid4(),
        label=label,
        secret=SECRET,
        now=NOW,
        ttl_days=60 / 86400,  # pyright: ignore[reportArgumentType]
        chat_execution=True,
        surface="provider_turn",
        template_turn=label in TEMPLATES,
        routine_fire=(routine, execution) if kind == "fire" else None,
        workflow_execution=WorkflowExecution(routine, execution) if kind == "step" else None,
        settings=settings(enabled) if enabled is not None else None,
        dm_routine_relay=relay,
        dm_owner=owner,
        private_kind=private,
        hold=hold,
    )
    return jwt.decode(token, SECRET, algorithms=["HS256"], options={"verify_exp": False})


@pytest.mark.parametrize("label", [*TEMPLATES, "gemini-pinned-turn"])
@pytest.mark.parametrize("kind", ["fire", "step", "ordinary"])
async def test_claims_are_unchanged_with_the_feature_off(
    db_session: AsyncSession, label: str, kind: str
) -> None:
    routine, execution = uuid.uuid4(), uuid.uuid4()
    identity = await _seed_tenant_and_account(db_session)
    relay = DmRoutineRelay(routine, "123", execution, NOW.isoformat(), "456")
    before = await minted(
        db_session, label=label, kind=kind, routine=routine, execution=execution, identity=identity
    )
    after = await minted(
        db_session,
        label=label,
        kind=kind,
        relay=relay,
        owner="123",
        enabled=False,
        private=True,
        routine=routine,
        execution=execution,
        identity=identity,
    )
    expected = {"sub", "chat_agent_id", "jti", "exp"}
    if kind == "fire":
        expected |= {"routine_id", "execution_id"}
    elif kind == "step":
        expected |= {"workflow_run_id", "execution_id"}
    assert set(before) == expected
    for key in ("jti", "chat_agent_id"):
        before.pop(key)
        after.pop(key)
    assert after == before


async def test_the_channel_and_revision_are_the_opened_dm_and_the_routines_updated_at(
    db_session: AsyncSession,
) -> None:
    routine, execution = uuid.uuid4(), uuid.uuid4()
    relay = DmRoutineRelay(routine, "123", execution, NOW.isoformat(), "456")
    claims = await minted(
        db_session,
        relay=relay,
        owner="123",
        enabled=True,
        private=True,
        routine=routine,
        execution=execution,
    )
    assert claims["dm_routine"] == {"owner": "123", "channel": "456", "revision": NOW.isoformat()}
    assert claims["session_kind"] == "private"


async def test_the_dm_facts_are_minted_without_any_data_server(db_session: AsyncSession) -> None:
    routine, execution = uuid.uuid4(), uuid.uuid4()
    relay = DmRoutineRelay(routine, "123", execution, NOW.isoformat(), "456")
    claims = await minted(
        db_session,
        relay=relay,
        owner="123",
        enabled=True,
        routine=routine,
        execution=execution,
    )
    assert claims["dm_routine"] == {"owner": "123", "channel": "456", "revision": NOW.isoformat()}
    assert "session_kind" not in claims


@pytest.mark.parametrize("relay_present", [False, True])
async def test_an_unopened_dm_or_missing_relay_leaves_out_the_dm_facts(
    db_session: AsyncSession, relay_present: bool
) -> None:
    routine, execution = uuid.uuid4(), uuid.uuid4()
    relay = DmRoutineRelay(routine, "123", execution, NOW.isoformat(), None)
    claims = await minted(
        db_session,
        relay=relay if relay_present else None,
        owner="123",
        enabled=True,
        private=True,
        routine=routine,
        execution=execution,
    )
    assert "dm_routine" not in claims and "session_kind" not in claims


async def test_a_held_credential_uses_its_own_label_and_gets_no_dm_facts(
    db_session: AsyncSession,
) -> None:
    routine, execution = uuid.uuid4(), uuid.uuid4()
    relay = DmRoutineRelay(routine, "123", execution, NOW.isoformat(), "456")
    claims = await minted(
        db_session,
        relay=relay,
        owner="123",
        enabled=True,
        private=True,
        routine=routine,
        execution=execution,
        hold=TurnHold("discord", "dm:fire", False),
    )
    assert "dm_routine" not in claims and "session_kind" not in claims


@pytest.mark.parametrize("mismatch", ["routine", "execution", "owner"])
async def test_a_relay_that_names_another_fire_or_owner_is_not_minted(
    db_session: AsyncSession, mismatch: str
) -> None:
    routine, execution = uuid.uuid4(), uuid.uuid4()
    relay = DmRoutineRelay(
        uuid.uuid4() if mismatch == "routine" else routine,
        "999" if mismatch == "owner" else "123",
        uuid.uuid4() if mismatch == "execution" else execution,
        NOW.isoformat(),
        "456",
    )
    with pytest.raises(ValueError):
        await minted(
            db_session,
            relay=relay,
            owner="123",
            enabled=True,
            routine=routine,
            execution=execution,
        )


@pytest.mark.parametrize(
    ("case", "kind"),
    [
        ("channel_routine", "fire"),
        ("person_dm", "ordinary"),
        ("watch", "ordinary"),
        ("timer", "ordinary"),
        ("workflow_step", "step"),
    ],
)
@pytest.mark.parametrize("label", TEMPLATES)
async def test_a_channel_routine_a_persons_dm_turn_a_watch_and_a_timer_get_no_dm_facts(
    db_session: AsyncSession, case: str, kind: str, label: str
) -> None:
    relay = DmRoutineRelay(None, "123", None, None, "456") if case == "watch" else None
    claims = await minted(
        db_session, label=label, kind=kind, relay=relay, owner="123", enabled=True, private=True
    )
    assert "dm_routine" not in claims and "session_kind" not in claims


async def test_a_pinned_credential_does_not_take_template_dm_facts(
    db_session: AsyncSession,
) -> None:
    routine, execution = uuid.uuid4(), uuid.uuid4()
    relay = DmRoutineRelay(routine, "123", execution, NOW.isoformat(), "456")
    claims = await minted(
        db_session,
        label="gemini-pinned-turn",
        relay=relay,
        owner="123",
        enabled=True,
        private=True,
        routine=routine,
        execution=execution,
    )
    assert "dm_routine" not in claims and "session_kind" not in claims


def _owner_dm_admission(sandbox: bool, *, native: bool = False) -> tuple[Admission, uuid.UUID, str]:
    tenant, account = uuid.uuid4(), uuid.uuid4()
    agent = (
        ma_agent(
            id="dm_agent_1",
            model=BetaManagedAgentsModelConfig.model_validate(
                {"id": "gemini-3.8-flash", "provider": "gemini"}
            ),
        )
        if native
        else ma_agent()
    )
    thread = "dm:fire"
    admission = with_invocation(
        _admission(account_id=account, agent=agent, env=ma_environment()),
        tenant,
        human=False,
        external_user_id="123",
        channel_id=thread,
        thread_id=thread,
    )
    assert admission.grant is not None
    admission = replace(
        admission,
        grant=replace(
            admission.grant,
            surface=Surface.DM,
            is_dm=True,
            public_thread=False,
            act_for_creator=True,
        ),
        config=admission.config.model_copy(update={"responder_ma_agent_id": agent.id}),
        origin_channel_id=thread,
        origin_thread_id=thread,
        private_dm_id=thread,
        dm_routine_relay=DmRoutineRelay(uuid.uuid4(), "123", uuid.uuid4(), NOW.isoformat(), "456"),
        routine_sandbox_tools=sandbox,
    )
    return admission, tenant, thread


@pytest.mark.parametrize("provider", ["anthropic", "gemini", "openai"])
@pytest.mark.parametrize("sandbox", [False, True])
def test_a_dm_fire_is_private_with_the_agents_sandbox_opt_in_on_and_off_on_both_providers(
    provider: str, sandbox: bool
) -> None:
    admission, _, thread = _owner_dm_admission(sandbox)
    assert private_receiver_listing(admission, thread, provider=provider)


@pytest.mark.parametrize("sandbox", [False, True])
def test_a_native_gemini_agent_can_be_a_private_dm_receiver(sandbox: bool) -> None:
    admission, _, thread = _owner_dm_admission(sandbox, native=True)
    assert private_receiver_listing(admission, thread, provider="gemini")
    assert not private_receiver_listing(admission, thread, provider="anthropic")


@pytest.mark.parametrize("sandbox", [False, True])
def test_session_kind_uses_the_hosted_provider_and_requires_an_eligible_data_server(
    db_session_factory: async_sessionmaker[AsyncSession], sandbox: bool
) -> None:
    admission, tenant, _ = _owner_dm_admission(sandbox)
    candidate = door_settings("company-data")
    server = candidate.mcp_identity.doors[0]
    identity = McpIdentitySettings.model_validate(
        {"servers": [server.model_dump(mode="json") | {"channel_scoped": False}]}
    )
    mcp = candidate.mcp.model_copy(update={"jwt_secret": SecretStr("test-secret")})
    eligible = candidate.model_copy(update={"mcp": mcp, "mcp_identity": identity})
    deps = plain_turn_deps(
        None, db_session_factory, settings=eligible, mcp=mcp, public_url=str(mcp.public_url)
    )
    assert (
        session_kind(deps, admission, tenant_id=tenant, platform="discord", provider="gemini")
        == "private"
    )
    without = eligible.model_copy(update={"mcp_identity": McpIdentitySettings()})
    deps = replace(deps, settings=without)
    assert (
        session_kind(deps, admission, tenant_id=tenant, platform="discord", provider="gemini")
        is None
    )


@pytest.mark.parametrize(
    ("backend", "profile", "model"),
    [
        ("gemini", "gemini.inline_reuse", "gemini-3.8-flash"),
        ("openai", "openai.conversation_only", "gpt-6-luna"),
        ("selfhosted", "selfhosted.loop", "local-model"),
    ],
)
def test_only_a_hosted_template_provider_opens_the_owners_dm_with_the_feature_on(
    backend: Provider, profile: str, model: str | None
) -> None:
    agent = ma_agent()
    admission = _admission(account_id=uuid.uuid4(), agent=agent, env=ma_environment())
    revision = ConfigRevision.create(
        ChannelRef(tenant_id=str(uuid.uuid4()), platform="discord", channel_id="dm:fire"),
        1,
        ResolvedBackend(backend=backend, profile=profile, model=model),
    )
    hosted = replace(admission, backend_revision=revision, backend_revision_origin="agent")
    assert owner_dm_binding_enabled(admission, settings(False))
    assert not owner_dm_binding_enabled(hosted, settings(False))
    assert owner_dm_binding_enabled(hosted, settings(True)) is (backend in {"gemini", "openai"})


@pytest.mark.parametrize("sandbox", [False, True])
def test_hosted_private_mint_uses_the_same_owner_dm_receiver_rule(sandbox: bool) -> None:
    admission, tenant, thread = _owner_dm_admission(sandbox)
    revision = ConfigRevision.create(
        ChannelRef(tenant_id=str(tenant), platform="discord", channel_id=thread),
        1,
        ResolvedBackend(backend="gemini", profile="gemini.inline_reuse", model="gemini-3.8-flash"),
    )
    admission = replace(admission, backend_revision=revision, backend_revision_origin="agent")
    assert hosted_dm_fire_receiver(admission, thread, provider="gemini", settings=settings(True))
    assert not hosted_dm_fire_receiver(
        admission, thread, provider="gemini", settings=settings(False)
    )
    assert not hosted_dm_fire_receiver(
        admission, thread, provider="openai", settings=settings(True)
    )
    assert admission.dm_routine_relay is not None
    wrong_owner = replace(
        admission, dm_routine_relay=replace(admission.dm_routine_relay, owner="other")
    )
    assert not hosted_dm_fire_receiver(
        wrong_owner, thread, provider="gemini", settings=settings(True)
    )


@pytest.mark.parametrize(
    ("backend", "profile", "model"),
    [
        ("anthropic", "anthropic.managed_agents", None),
        ("gemini", "gemini.inline_reuse", "gemini-3.8-flash"),
        ("openai", "openai.conversation_only", "gpt-6-luna"),
        ("selfhosted", "selfhosted.loop", "local-model"),
    ],
)
@pytest.mark.parametrize("on", [False, True])
def test_hosted_dm_fire_guard_requires_a_template_provider_and_switch(
    backend: Provider, profile: str, model: str | None, on: bool
) -> None:
    admission, tenant, thread = _owner_dm_admission(False)
    revision = ConfigRevision.create(
        ChannelRef(tenant_id=str(tenant), platform="discord", channel_id=thread),
        1,
        ResolvedBackend(backend=backend, profile=profile, model=model),
    )
    admission = replace(admission, backend_revision=revision, backend_revision_origin="agent")
    assert hosted_dm_fire_receiver(admission, thread, provider=backend, settings=settings(on)) is (
        on and backend in {"gemini", "openai"}
    )


@pytest.mark.parametrize(
    "case", ["surface", "is_dm", "platform", "grant_hold", "admission_hold", "thread_prefix"]
)
def test_hosted_dm_fire_guard_requires_a_discord_dm_without_a_hold(case: str) -> None:
    admission, tenant, thread = _owner_dm_admission(False)
    admission = replace(
        admission,
        backend_revision=ConfigRevision.create(
            ChannelRef(tenant_id=str(tenant), platform="discord", channel_id=thread),
            1,
            ResolvedBackend(
                backend="gemini", profile="gemini.inline_reuse", model="gemini-3.8-flash"
            ),
        ),
        backend_revision_origin="agent",
    )
    assert admission.grant is not None
    hold = TurnHold("discord", thread, client=False)
    if case == "surface":
        admission = replace(admission, grant=replace(admission.grant, surface=Surface.CHANNEL))
    elif case == "is_dm":
        admission = replace(admission, grant=replace(admission.grant, is_dm=False))
    elif case == "platform":
        admission = replace(admission, grant=replace(admission.grant, platform="slack"))
    elif case == "grant_hold":
        admission = replace(admission, grant=replace(admission.grant, hold=hold))
    elif case == "admission_hold":
        admission = replace(admission, hold=hold)
    else:
        thread = "room:fire"
        admission = replace(
            admission,
            grant=replace(admission.grant, channel_id=thread, thread_id=thread),
            origin_channel_id=thread,
            origin_thread_id=thread,
            private_dm_id=thread,
        )
    assert not hosted_dm_fire_receiver(
        admission, thread, provider="gemini", settings=settings(True)
    )
