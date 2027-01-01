"""Explicit OpenAI host composition; no SDK/key discovery or default selection.

Operators inject an authorized native session plan and private driver transport.
The host publishes its actual binding before running. `TurnPersistence` owns
the lease, send claims and journal. Unknown container cost remains durable pending usage.
"""

from __future__ import annotations

import asyncio
import contextlib
from collections.abc import AsyncIterator, Awaitable, Callable
from dataclasses import dataclass, field, replace
from decimal import Decimal
from typing import cast
from uuid import NAMESPACE_URL, uuid5

import structlog
from daimon.core.channel_backend import backend_refusal_causes
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.mcp_auth import native_mcp_session
from daimon.core.mux_backend import (
    TurnBackend,
    TurnBackendRequest,
    TurnRuntime,
)
from daimon.core.pricing import ProviderPrice
from daimon.core.session_compat import ReplaceSession, resolve_space_label
from daimon.core.skill_loading import loadable_digest, loader_refs
from daimon.core.stores import agent_backends, mux_state
from daimon.core.stores.mux_state import PostgresStateStore
from daimon.core.turn.admission import reauthorize, require_prepared_settings
from daimon.core.turn.binding_origin import binding_origin
from daimon.core.turn.carry_over import (
    carry_on_adoption,
    replaced_session,
)
from daimon.core.turn.errors import AdmissionDenied
from daimon.core.turn.host_spend_cap import SpendGuard
from daimon.core.turn.hosted_codec import OPENAI
from daimon.core.turn.hosted_io import OpenAITurnIO
from daimon.core.turn.io import TurnCodecRequest, TurnIO
from daimon.core.turn.openai_late_usage import READ_TIMEOUT_S, LateTurn, LateUsage, reread_turn
from daimon.core.turn.openai_state import (
    OpenAIRecoveryJournal,
    OpenAIUsageRevisions,
    invocation_baseline,
)
from daimon.core.turn.persistence import UncertainSend, current_persistence
from daimon.core.turn.prepare import (
    CONTINUED,
    PreparedTurn,
    ProviderPreparationRequest,
    record_provider_answer_change,
)
from daimon.core.turn.provider_env import PATH, EnvFile, turn_env_file
from daimon.core.turn.replace_binding import (
    ENV_FILE_REF,
    ENV_REF,
    REPLACEMENT_LEASE_TTL,
    BindingFacts,
    OldSession,
    adopt_space_binding,
    binding_decision,
    hold_slot,
    recorded_facts,
    replace_binding,
    retire_session,
    turn_binding,
)
from daimon.core.turn.runtimes import HostedBackend
from daimon.core.turn.session_skills import (
    fetches_skill_files,
    session_channel_skills,
    tell_connections_over_limit,
    tell_skill_notices,
)
from daimon.core.usage_recording import record_provider_usage
from daimon.core.who_answers import Origin
from mux.contracts.config import ConfigRevision
from mux.contracts.digest import digest_body
from mux.contracts.ids import ResourceRef, Scope, ThreadRef
from mux.contracts.resources import (
    SESSION_CREATED,
    ProviderBinding,
    ResourceBinding,
    Session,
    SessionSpec,
)
from mux.contracts.usage import UsageObservation
from mux.drivers.openai import (
    Authorization,
    MCPSecretResolver,
    OpenAIDriver,
    SessionControls,
    Transport,
    artifact_route,
)
from mux.errors import (
    ContinuityLost,
    MuxError,
    ProviderError,
    ScopeViolation,
    UnsupportedCapability,
)
from mux.profiles import get_profile
from mux.profiles.openai import NATIVE_MODELS, PERSISTENT_WORKSPACE
from mux.state.lease import Lease, Slot
from mux.state.operations import OperationRecord, request_digest
from mux.state.store import ERA_REF, StateStore, adopted_identity

PROFILE = OPENAI.profile
PROFILES = OPENAI.profiles


log = structlog.get_logger(__name__)

#: HTTP answers that reject a session create outright: no session exists afterwards.
#: A 409 or 429 may follow an accepted create, so those stay `outcome_unknown`.
# Profiles whose sessions mount uploaded files, so a replacement can carry them.
_MOUNTING_PROFILES = frozenset({PROFILE})
_DEFINITE_REJECTIONS = frozenset({"400", "401", "403", "404", "422"})


async def unknown_infrastructure(observation: UsageObservation) -> Decimal | None:
    return None


@dataclass(frozen=True)
class OpenAIHostRuntime(TurnRuntime):
    """Explicit native plan, project, authorization and accounting configuration.

    Inherited journal/usage_store must be the durable host adapters below;
    memory test implementations are not accepted by the runnable factory.
    The plan resolves real provisioned OpenAI agent/environment/skill refs. It
    cannot use Anthropic admission ids as native resources. No native agent
    atomic revision pin is claimed. Changes to bound threads refuse pending a
    provider-native continuity policy, rather than silently erase a workspace.
    """

    account_scope_id: str
    session_plan: Callable[[ProviderPreparationRequest], Awaitable[SessionSpec]]
    authorization: Authorization
    controls: SessionControls
    mcp_secrets: MCPSecretResolver | None = field(default=None, kw_only=True)
    origin_bound_mcp: bool = field(default=False, kw_only=True)
    price: ProviderPrice | None = None
    infrastructure: Callable[[UsageObservation], Awaitable[Decimal | None]] = unknown_infrastructure
    #: Enforces the row's spend limit host-side; set when the profile has no native cap.
    spend_guard: SpendGuard | None = field(default=None, kw_only=True)
    #: Re-reads an ended root turn whose usage was unknown; None never re-reads.
    late_usage: LateUsage | None = field(default=None, kw_only=True)
    #: Bounds one late read, so a hung provider cannot hold the thread's lease.
    late_read_timeout_s: float = field(default=READ_TIMEOUT_S, kw_only=True)
    #: An eval session's: starts the executor of the self-hosted environment a session
    #: asks for (`OpenAITurnIO`). Its turns answer their own function calls.
    connect_environment: Callable[[str], Awaitable[None]] | None = field(default=None, kw_only=True)


def runtime_for(runtime: TurnRuntime | None, revision: ConfigRevision | None) -> OpenAIHostRuntime:
    # Validate before transport_factory can access credentials or make requests.
    if not isinstance(runtime, OpenAIHostRuntime) or revision is None:
        raise UnsupportedCapability(("openai_host_runtime",), PROFILE)
    if (
        revision.profile not in PROFILES
        or revision.backend != PERSISTENT_WORKSPACE.provider
        or revision.model not in NATIVE_MODELS
    ):
        raise UnsupportedCapability(("openai_host_model",), PROFILE)
    if (
        not runtime.account_scope_id.strip()
        or runtime.controls.model != revision.model
        or runtime.controls.multi_agent_enabled is not False
        or runtime.controls.reasoning_effort != revision.effort
        # A self-hosted session has no hosted container.
        or runtime.controls.container_size
        != ("small" if revision.profile == PROFILE and not runtime.connect_environment else None)
        or not isinstance(runtime.journal, OpenAIRecoveryJournal)
        or not isinstance(runtime.usage_store, OpenAIUsageRevisions)
    ):
        raise UnsupportedCapability(("openai_host_controls_and_durable_state",), PROFILE)
    if runtime.price is not None and (
        runtime.price.provider != PERSISTENT_WORKSPACE.provider
        or runtime.price.model != revision.model
    ):
        raise ValueError("OpenAI host price differs from admitted model")
    return runtime


def driver(
    runtime: OpenAIHostRuntime,
    revision: ConfigRevision,
    scope: Scope,
    binding: ProviderBinding | None = None,
) -> OpenAIDriver:
    def lookup(request_scope: Scope, id_: str) -> ProviderBinding | None:
        if request_scope != scope:
            raise ScopeViolation(id_, "OpenAI native binding has a foreign scope")
        return (
            binding if binding is not None and binding.native_refs.get("session") == id_ else None
        )

    def authorize(request_scope: Scope, kind: str, id_: str | None) -> bool:
        if runtime.authorization(request_scope, kind, id_):
            return True
        if request_scope != scope or kind != "artifact" or id_ is None:
            return False
        # Published artifacts are owned by the persisted session. Uploaded input
        # files have a separate authority and cannot be resolved as session artifacts.
        try:
            session_id, _ = artifact_route(id_)
        except ValueError:
            return False
        return lookup(request_scope, session_id) is not None and runtime.authorization(
            request_scope, "session", session_id
        )

    # Each turn rewrites the session's MCP bearer in place. It keeps the slot grant
    # the session was created with, so the bearer matches the grant the executing
    # driver binds to its origin; it never takes the origin's own id.
    grant = binding.native_refs.get("daimon_chat_session_id") if binding is not None else None
    mcp_secrets = runtime.mcp_secrets
    if mcp_secrets is not None and grant is not None:
        resolve_mcp = mcp_secrets

        async def granted(authorized: Scope, reference: str, destination: str) -> str:
            with native_mcp_session(scope, grant):
                return await resolve_mcp(authorized, reference, destination)

        mcp_secrets = granted

    return OpenAIDriver(
        cast(Transport, runtime.transport_factory(revision, scope)),
        account_scope_id=runtime.account_scope_id,
        profile_id=revision.profile,
        journal=cast(OpenAIRecoveryJournal, runtime.journal),
        usage_revisions=cast(OpenAIUsageRevisions, runtime.usage_store),
        authorization=authorize,
        binding_lookup=lookup,
        session_controls=runtime.controls,
        mcp_secrets=mcp_secrets,
    )


def _backend(request: TurnBackendRequest) -> TurnBackend:
    runtime = runtime_for(request.runtime, request.config)
    active = current_persistence.get()
    if active is None or request.session is None or request.config is None:
        raise ScopeViolation(
            request.session_id, "OpenAI backend requires a persisted admitted turn"
        )
    active.check_session(request.scope, request.session)
    if active.binding.config_revision != request.config.local:
        raise ScopeViolation(request.session_id, "OpenAI binding differs from admitted revision")
    return TurnBackend(
        driver(runtime, request.config, request.scope, active.binding), request.session
    )


def _codec(request: TurnCodecRequest) -> TurnIO:
    runtime = runtime_for(request.runtime, request.config)
    active = request.persistence
    if active is None or current_persistence.get() is not active:
        raise ScopeViolation(request.session.id, "OpenAI codec requires an active persisted turn")
    active.check_session(request.scope, request.session)
    return OpenAITurnIO(
        request.backend,
        request.scope,
        request.session,
        persistence=active,
        baseline_loader=invocation_baseline,
        spend_guard=runtime.spend_guard,
        connect=runtime.connect_environment,
    )


def _check_spec(
    spec: SessionSpec, runtime: OpenAIHostRuntime, scope: Scope, revision: ConfigRevision
) -> None:
    refs = (spec.agent,) + ((spec.environment,) if spec.environment is not None else ())
    if spec.config_revision != revision.local or spec.state_mode != "continue":
        raise ScopeViolation("preparation", "OpenAI plan differs from admitted revision")
    for ref in refs:
        if (
            ref.provider != PERSISTENT_WORKSPACE.provider
            or ref.account_scope_id != runtime.account_scope_id
            or ref.tenant_id != scope.tenant_id
            or ref.account_id != scope.account_id
        ):
            raise ScopeViolation(ref.id, "OpenAI plan contains a foreign native resource")
    if spec.agent.kind != "agent" or (
        spec.environment is not None and spec.environment.kind != "environment"
    ):
        raise ScopeViolation("preparation", "OpenAI plan has the wrong resource kind")
    if spec.agent_revision.local != 0 or spec.agent_revision.native is not None:
        raise UnsupportedCapability(("agent_revision_pin",), PROFILE)


async def _create(
    request: ProviderPreparationRequest,
    store: StateStore,
    slot: Slot,
    backend: OpenAIDriver,
    spec: SessionSpec,
    runtime: OpenAIHostRuntime,
    *,
    replacing: tuple[ProviderBinding, str, Lease] | None = None,
    env: EnvFile | None = None,
    uploaded: list[tuple[OpenAIDriver, ResourceRef]] | None = None,
) -> Session:
    # Stable per empty slot, including after a crash. A changed config/plan ends a record
    # whose creation was never claimed and takes a fresh key; a claimed one stays a digest
    # conflict, as a fresh key could then create a second session.
    # A released slot's era suffix keeps an earlier era's creation from replaying,
    # as a replacement's does (`replace_binding`, which already holds the lease).
    if replacing is None:
        _, era = adopted_identity(await store.get_binding(slot, include_released=True), "")
    else:
        _, era, held = replacing
        # Carrying the conversation may have outlasted the lease.
        await store.renew_lease(held, now=request.now(), ttl=REPLACEMENT_LEASE_TTL)
    base = "openai:prepare:" + str(uuid5(NAMESPACE_URL, slot.model_dump_json())) + era
    digest = request_digest(
        {
            "spec": digest_body(spec),
            "controls": digest_body(runtime.controls),
            **({"env": env.sha256} if env is not None else {}),
        }
    )

    async def begin(key: str) -> Session | None:
        """Record the create; the session it already made, or None while it is unclaimed."""
        begun = await store.begin_operation(
            request.scope,
            key=key,
            request_digest=digest,
            operation_id=key,
            slot=slot,
            now=request.now(),
        )
        status = begun.record.operation.status
        if status == "processed":
            return Session.model_validate(dict(begun.record.result))
        if status != "pending":
            raise UncertainSend(
                "OpenAI session creation was claimed; reconcile before provisioning"
            )
        return None

    key, recorded = await _create_key(store, request.scope, base)
    claimed = recorded is not None and recorded.operation.status != "pending"
    # Answered without a lease, which a worker that died may still hold.
    if claimed and (made := await begin(key)) is not None:
        return made
    async with (
        hold_slot(store, slot, request.now())
        if replacing is None
        else contextlib.nullcontext(replacing[2]) as lease
    ):
        # The lease winner rechecks after acquisition before claiming or creating.
        bound = await store.get_binding(slot)
        if (None if bound is None else (bound.id, bound.generation)) != (
            None if replacing is None else (replacing[0].id, replacing[0].generation)
        ):
            raise ScopeViolation("preparation", "OpenAI slot was bound during preparation")
        key, recorded = await _create_key(store, request.scope, base)
        if (
            recorded is not None
            and recorded.operation.status == "pending"
            and recorded.operation.request_digest != digest
        ):
            # Another plan's create that stopped before its claim. A claim needs this lease,
            # so it was never sent and no longer can be: end it and take a fresh key.
            await store.advance_operation(
                request.scope,
                key,
                "failed",
                now=request.now(),
                fence=lease,
                result={"rejected": True},
                expected_status="pending",
            )
            key, _ = await _create_key(store, request.scope, base)
        if (made := await begin(key)) is not None:
            return made
        final = await reauthorize(request.deps, request.admission)
        require_prepared_settings(request.admission, final, attended=False)
        if final != request.admission:
            raise AdmissionDenied(reason="backend_unsupported")
        file: ResourceRef | None = None
        if env is not None:
            # Uploaded before the claim: a failed upload leaves the create to retry. Keyed to
            # this lease: an attempt that stops here deletes its file (`_delete_env`), and a
            # retry of the same create under the same key would be answered with that one.
            spec, file = await _with_env(
                request.scope, backend, spec, env, key=f"{key}:env:{lease.fence}"
            )
            if uploaded is not None:
                uploaded.append((backend, file))
        await store.claim_send(request.scope, key, now=request.now(), fence=lease)
        try:
            # Bound this create call within the lease and the turn deadline.
            async with asyncio.timeout(
                min(120, (request.deadline - request.now()).total_seconds())
            ):
                native = await backend.sessions.create(request.scope, spec, key=key)
        except ProviderError as error:
            # A definite rejection created no session: the slot's next create gets a
            # fresh key (`_create_key`), even with a changed plan. Anything else may have
            # reached OpenAI and is never resent blindly.
            rejected = error.native_code in _DEFINITE_REJECTIONS
            await store.advance_operation(
                request.scope,
                key,
                "failed" if rejected else "outcome_unknown",
                now=request.now(),
                fence=lease,
                result={"rejected": True} if rejected else None,
            )
            raise
        except BaseException:
            await store.advance_operation(
                request.scope, key, "outcome_unknown", now=request.now(), fence=lease
            )
            raise
        if file is not None:
            # The file now lives with the session: `retire_session` deletes them together.
            if uploaded is not None:
                uploaded.remove((backend, file))
            refs = {**native.binding.native_refs, ENV_FILE_REF: file.id}
            native = native.model_copy(
                update={"binding": native.binding.model_copy(update={"native_refs": refs})}
            )
        await store.advance_operation(
            request.scope,
            key,
            "processed",
            now=request.now(),
            fence=lease,
            resource=native.ref,
            result=native.model_dump(mode="json"),
        )
        # Marked created as Gemini's driver does; a replay above returns it unmarked.
        kept = native.native if isinstance(native.native, dict) else {}
        return native.model_copy(update={"native": {**kept, SESSION_CREATED: True}})


async def _with_env(
    scope: Scope, backend: OpenAIDriver, spec: SessionSpec, env: EnvFile, *, key: str
) -> tuple[SessionSpec, ResourceRef]:
    """`spec` with the agent's keys file uploaded and mounted at `provider_env.PATH`."""

    async def body() -> AsyncIterator[bytes]:
        yield env.body

    file = await backend.artifacts.upload(
        scope, body(), filename=".env", media_type="text/plain", key=key
    )
    mount = ResourceBinding(id="daimon-env", kind="artifact", target_path=PATH, resource=file.ref)
    return spec.model_copy(update={"resources": (*spec.resources, mount)}), file.ref


async def _delete_env(scope: Scope, uploaded: list[tuple[OpenAIDriver, ResourceRef]]) -> None:
    """Delete keys files uploaded for a session that was never created."""
    for backend, ref in uploaded:
        try:
            await backend.artifacts.delete(scope, ref, key=f"env-delete:{ref.id}")
        except MuxError as error:
            # Left at the provider; logged by category, never content.
            log.warning(
                "openai_host.env_file_delete_failed",
                error=type(error).__name__,
                causes=backend_refusal_causes(error),
            )
    uploaded.clear()


async def _create_key(
    store: StateStore, scope: Scope, base: str
) -> tuple[str, OperationRecord | None]:
    """The slot's create key and what is recorded under it: past each create OpenAI rejected
    outright, or that `_create` ended before it was sent, a fresh one.

    Such a create (`failed`, `rejected`) proves no session exists, so a new key may send
    again; any other recorded state keeps its key and its digest check.
    """
    key, attempt = base, 0
    while (record := await store.get_operation(scope, key)) is not None and (
        record.operation.status == "failed" and record.result.get("rejected") is True
    ):
        attempt += 1
        key = f"{base}:rejected-{attempt}"
    return key, record


async def prepare_openai(request: ProviderPreparationRequest) -> PreparedTurn:
    try:
        return await _prepare_openai(request)
    except UnsupportedCapability as error:
        raise AdmissionDenied(reason="backend_unsupported") from error
    except ProviderError as error:
        if error.native_code != "host_delegation_enabled":
            raise
        raise AdmissionDenied(reason="backend_unsupported") from error


async def _check_daily_model_cap(
    request: ProviderPreparationRequest, runtime: OpenAIHostRuntime, revision: ConfigRevision
) -> None:
    """The daily model cap, checked as a turn starts; a row's own limit is enforced mid-turn."""
    from daimon.core.turn.daily_model_cap import check_daily_model_cap

    await check_daily_model_cap(
        request,
        provider=revision.backend,
        model=revision.model,
        price=runtime.price,
        cap=request.deps.openai_daily_model_cap_usd,
    )


async def _prepare_openai(request: ProviderPreparationRequest) -> PreparedTurn:
    revision = request.admission.backend_revision
    runtime = runtime_for(
        request.deps.turn_runtimes.get(revision.profile) if revision is not None else None, revision
    )
    from daimon.core.turn.provider_gate import gated_turn

    uploaded: list[tuple[OpenAIDriver, ResourceRef]] = []
    try:
        return await gated_turn(
            request, lambda gated: _prepare_with_runtime(gated, runtime, uploaded)
        )
    except BaseException:
        await _delete_env(request.scope, uploaded)
        # A per-turn MCP credential minted before the turn existed (a template's
        # session create) is revoked now, not left to its TTL.
        if runtime.end_of_turn is not None:
            try:
                await runtime.end_of_turn()
            except Exception:
                structlog.get_logger(__name__).warning(
                    "turn.mcp_credential_revoke_failed", exc_info=True
                )
        raise


async def _prepare_with_runtime(
    request: ProviderPreparationRequest,
    runtime: OpenAIHostRuntime,
    uploaded: list[tuple[OpenAIDriver, ResourceRef]],
) -> PreparedTurn:
    revision = request.admission.backend_revision
    if revision is None or not request.deps.channel_backends:
        raise AdmissionDenied(reason="backend_unsupported")
    # A held turn runs on a per-turn held credential (`template_mcp`). A shared
    # thread binds the account-less slot. On a channel's own deployment it runs
    # with no caller MCP credential; an agent's own copy, its environment and
    # session are the thread owner's (`request.scope`), each asker's MCP its own.
    shared = request.admission.shared_owner
    owned = shared is not None and request.admission.backend_revision_origin == "agent"
    if (
        revision.channel.tenant_id != request.scope.tenant_id
        or revision.channel.platform != request.platform
        or str(request.session_account_id)
        != (str(shared) if shared is not None else request.scope.account_id)
        or request.scope.account_id != (str(shared) if owned else str(request.admission.account_id))
        or (shared is not None and not owned and runtime.mcp_secrets is not None)
    ):
        raise ScopeViolation("preparation", "OpenAI thread differs from admitted scope")
    current = await reauthorize(request.deps, request.admission)
    # Before a replacement, whose carried conversation only the turn that made it sends.
    require_prepared_settings(request.admission, current, attended=False)
    # A read-only or sealed turn's origin is stamped read-only (`turn.run`); its
    # seals and Slack context ride its turn credential (`template_mcp`).
    request = replace(request, admission=current)
    await _check_daily_model_cap(request, runtime, revision)
    if request.gate is not None:
        await request.gate.enter(runtime.provider_key)
    # Resolve a host-authorized native plan before creating a private transport.
    spec = await runtime.session_plan(request)
    _check_spec(spec, runtime, request.scope, revision)
    store = request.deps.state_store or PostgresStateStore(request.deps.sessionmaker)
    if current.backend_revision_origin == "agent":
        # Admission retained this exact agent revision; a generic StateStore
        # write has no agent-origin association and cannot recreate it. Only a
        # record born on its provider stores none: a switch that lost it is refused.
        agent_id = derive_agent_uuid(tenant_id=request.tenant_id, ma_agent_id=current.agent.id)
        async with request.deps.sessionmaker.begin() as session:
            retained = await mux_state.get_config_agent_revision(
                session, revision, agent_id=agent_id
            )
            setting = await agent_backends.current(session, request.tenant_id, agent_id)
            if retained is None and (
                setting is None or not setting.born or setting.backend != revision.backend
            ):
                raise ScopeViolation(request.thread_id, "missing original backend revision")
            await mux_state.put_agent_config_revision(session, revision, retained=retained)
    else:
        await store.put_config_revision(revision)
    slot = Slot(
        thread=ThreadRef(channel=revision.channel, thread_id=request.thread_id),
        account_id=None if shared is not None else request.scope.account_id,
    )
    # OpenAI captures MCP bearers during creation, before an origin is bound.
    # A stable slot grant survives reuse; only the executing driver binds it to
    # an origin. Including it in the spec digest rejects ungranted old receipts.
    chat_session_id = (
        str(uuid5(NAMESPACE_URL, "openai:mcp-session:" + slot.model_dump_json()))
        if runtime.mcp_secrets is not None
        else None
    )
    if chat_session_id is not None:
        spec = spec.model_copy(
            update={"metadata": {**spec.metadata, "daimon_chat_session_id": chat_session_id}}
        )
    # A shared session's plan is the same for every caller: its refs' account is not.
    planned_spec = (
        spec
        if shared is None
        else spec.model_copy(
            update={
                "agent": spec.agent.model_copy(update={"account_id": None}),
                "environment": spec.environment.model_copy(update={"account_id": None})
                if spec.environment is not None
                else None,
            }
        )
    )
    # The skills it loads are part of its plan; none leaves the digest as it was.
    split = session_channel_skills(request)
    loadable = loadable_digest(split.loadable)
    plan_digest = request_digest(
        {
            "spec": digest_body(planned_spec),
            "controls": digest_body(runtime.controls),
            **({"loadable": loadable} if loadable else {}),
        }
    )
    downloads = bool(split.loadable) and fetches_skill_files(request, get_profile(revision.profile))
    binding = await turn_binding(request, store, slot)
    source = (
        await binding_origin(
            binding, tenant_id=request.tenant_id, sessions=request.deps.sessionmaker
        )
        if binding is not None
        else None
    )
    reused = binding is not None
    space_label = resolve_space_label(
        source.space if source is not None else None,
        request.space_binding,
    )
    request = replace(request, space_binding=space_label.value)
    continuity = CONTINUED
    # Mounted when the session is created; a changed file replaces the session.
    env = await turn_env_file(request) if revision.profile in _MOUNTING_PROFILES else None

    async def publishable(
        native: Session, binding_id: str, era: str
    ) -> tuple[Session, ProviderBinding]:
        # An acknowledged cached create may predate a process restart. Validate
        # actual provider ownership/model/environment before publishing it.
        verifying = driver(runtime, revision, request.scope, native.binding)
        file_id = native.binding.native_refs.get(ENV_FILE_REF)
        native = await verifying.sessions.retrieve(request.scope, native.ref)
        if (
            native.ref.provider != PERSISTENT_WORKSPACE.provider
            or native.ref.account_scope_id != runtime.account_scope_id
            or native.ref.tenant_id != request.scope.tenant_id
            or native.ref.account_id != request.scope.account_id
            or native.binding.native_refs.get("agent") != spec.agent.id
        ):
            raise ScopeViolation(native.ref.id, "OpenAI creation returned a foreign session")
        if native.state == "terminated":
            raise ContinuityLost(native.ref.id, ("OpenAI session terminated during creation",))
        return native, ProviderBinding(
            id=binding_id,
            thread=slot.thread,
            provider=PERSISTENT_WORKSPACE.provider,
            profile=revision.profile,
            native_refs={
                **native.binding.native_refs,
                "agent": spec.agent.id,
                "answers": current.agent.id,
                "account_scope": runtime.account_scope_id,
                "model": revision.model or "",
                "plan_digest": plan_digest,
                **(
                    {"space_binding": request.space_binding}
                    if request.space_binding is not None
                    else {}
                ),
                **({ENV_REF: env.sha256} if env is not None else {}),
                **({ENV_FILE_REF: file_id} if file_id else {}),
                **(
                    {"daimon_chat_session_id": chat_session_id}
                    if chat_session_id is not None
                    else {}
                ),
                **({ERA_REF: era} if era else {}),
                **loader_refs(split.identity, split.loadable, downloads=downloads),
            },
            generation=1,
            config_revision=revision.local,
            legacy_account_id=None if shared is not None else request.scope.account_id,
        )

    def session_ref(bound: ProviderBinding, account_scope_id: str) -> ResourceRef:
        return ResourceRef(
            id=bound.native_refs["session"],
            kind="session",
            provider=PERSISTENT_WORKSPACE.provider,
            account_scope_id=account_scope_id,
            tenant_id=request.scope.tenant_id,
            account_id=request.scope.account_id,
        )

    desired = BindingFacts(
        profile=revision.profile,
        provider=PERSISTENT_WORKSPACE.provider,
        config_revision=revision.local,
        agent=spec.agent.id,
        account_scope=runtime.account_scope_id,
        model=revision.model or "",
        plan_digest=plan_digest,
        env_sha256=env.sha256 if env is not None else "",
        space_binding=request.space_binding,
    )
    now_origin = Origin(agent=current.agent.id, space=request.space_binding)
    answer_notice = request.continuity.changed_agent(source, now_origin)
    decision = (
        None
        if binding is None
        else request.continuity.select_replacement(
            binding_decision(
                recorded_facts(binding, source=source),
                desired,
                reuse_existing=request.reuse_existing and request.transfer is None,
            ),
            binding,
            source,
            now_origin,
        )
    )
    native: Session | None = None
    backend: OpenAIDriver | None = None
    if binding is not None and not isinstance(decision, ReplaceSession):
        backend = driver(runtime, revision, request.scope, binding)
        try:
            native = await backend.sessions.retrieve(
                request.scope, session_ref(binding, runtime.account_scope_id)
            )
        except ProviderError as error:
            if error.native_code != "active_root_unavailable":
                raise
            decision = ReplaceSession(reasons=("provider_turn_paused",))
        if native is not None and native.state == "requires_action":
            decision = ReplaceSession(reasons=("provider_turn_paused",))
    if binding is not None and isinstance(decision, ReplaceSession):
        old = binding
        # A session of another provider or account scope is not read with this one's driver.
        readable = (
            old.provider == PERSISTENT_WORKSPACE.provider
            and "session" in old.native_refs
            and old.native_refs.get("account_scope") == runtime.account_scope_id
        )
        target = driver(runtime, revision, request.scope)

        async def successor(
            era: str, resources: tuple[ResourceBinding, ...], lease: Lease
        ) -> ProviderBinding:
            planned = (
                spec.model_copy(update={"resources": (*spec.resources, *resources)})
                if resources
                else spec
            )
            with native_mcp_session(request.scope, chat_session_id):
                created = await _create(
                    request,
                    store,
                    slot,
                    target,
                    planned,
                    runtime,
                    replacing=(old, era, lease),
                    env=env,
                    uploaded=uploaded,
                )
            verified, published = await publishable(created, old.id, era)
            await tell_skill_notices(request, split, created.native)
            await tell_connections_over_limit(request, created.native)
            successors.append(verified)
            return published

        successors: list[Session] = []

        replaced = await replace_binding(
            store=store,
            slot=slot,
            scope=request.scope,
            old=await replaced_session(
                request,
                store,
                old,
                OldSession(
                    binding=old,
                    ref=session_ref(old, runtime.account_scope_id),
                    backend=driver(runtime, revision, request.scope, old),
                )
                if readable
                else None,
            ),
            reasons=decision.reasons,
            now_origin=Origin(agent=current.agent.id, space=request.space_binding),
            continuity_decision=request.continuity,
            sessions=request.deps.sessionmaker,
            tenant_id=request.tenant_id,
            create=successor,
            now=request.now(),
            model_id=revision.model or "",
            agent_name=current.agent.name,
            target_artifacts=target.artifacts if revision.profile in _MOUNTING_PROFILES else None,
            clock=request.now,
            abandon=lambda lost: retire_session(
                request.scope,
                target,
                successors[-1].ref,
                lost.native_refs,
                key=f"binding-abandon:{lost.id}",
            ),
        )
        binding, continuity, native = replaced.binding, replaced.continuity, successors[-1]
        reused = False
        backend = driver(runtime, revision, request.scope, binding)
    elif binding is None:
        backend = driver(runtime, revision, request.scope)
        carried = await carry_on_adoption(
            request,
            store=store,
            slot=slot,
            model_id=revision.model or "",
            agent_name=current.agent.name,
            target_artifacts=backend.artifacts if revision.profile in _MOUNTING_PROFILES else None,
        )
        planned = spec
        if carried is not None:
            continuity = carried.continuity
            answer_notice = carried.answer_changed
            request = replace(request, space_binding=carried.space_binding)
            if carried.mounts:
                planned = spec.model_copy(update={"resources": (*spec.resources, *carried.mounts)})
        with native_mcp_session(request.scope, chat_session_id):
            created = await _create(
                request, store, slot, backend, planned, runtime, env=env, uploaded=uploaded
            )
        binding_id, era = adopted_identity(
            await store.get_binding(slot, include_released=True),
            str(shared)
            if shared is not None
            else str(uuid5(NAMESPACE_URL, "openai:binding:" + slot.model_dump_json())),
        )
        native, published = await publishable(created, binding_id, era)
        await tell_skill_notices(request, split, created.native)
        await tell_connections_over_limit(request, created.native)
        binding = await store.put_binding(published, expected_generation=0)
        backend = driver(runtime, revision, request.scope, binding)
    if reused:
        binding = await adopt_space_binding(
            store,
            slot,
            binding,
            request.space_binding,
            now=request.now(),
            sessions=request.deps.sessionmaker,
            tenant_id=request.tenant_id,
        )
        backend = driver(runtime, revision, request.scope, binding)
    if answer_notice:
        await record_provider_answer_change(request)
    assert native is not None and backend is not None
    if native.state == "terminated":
        raise ContinuityLost(binding.id, ("OpenAI session terminated",))
    ref = native.ref
    # runtime_for admitted exactly one native model; usage is priced at its rate.
    model_id = revision.model or ""

    scope, tenant_id, binding_id = request.scope, request.tenant_id, binding.id
    sessionmaker, markup = request.deps.sessionmaker, request.deps.markup
    # Debited to the channel whose budget the turn counts against, as on Anthropic.
    user_id, channel_id, agent_id = (
        request.external_user_id,
        current.budget_channel_id,
        current.agent.id,
    )
    late, read_timeout_s = runtime.late_usage, runtime.late_read_timeout_s

    async def record(*, observation: UsageObservation) -> bool:
        if observation.session != ref or observation.thread_id is not None:
            raise ScopeViolation(ref.id, "OpenAI host usage differs from bound root session")
        infrastructure = await runtime.infrastructure(observation)
        settled = await record_provider_usage(
            sessionmaker=sessionmaker,
            binding_id=binding_id,
            observation=observation,
            tenant_id=tenant_id,
            platform_user_id=user_id,
            provider_price=runtime.price,
            infrastructure_usd=infrastructure,
            billing_grain="turn",
            managed_session_id=ref.id,
            model_id=model_id,
            markup=markup,
            channel_id=channel_id,
            agent_id=agent_id,
        )
        turn_id = observation.turn_id
        # Not final: unknown, or a stream or stored fallback that may be a mid-turn snapshot.
        if not observation.final and late is not None and turn_id is not None:
            turn = LateTurn(
                tenant_id=tenant_id,
                binding_id=binding_id,
                slot=slot,
                session=ref,
                turn_id=turn_id,
                model_id=model_id,
                price=runtime.price,
                infrastructure=runtime.infrastructure,
                observed_at=observation.observed_at,
                platform_user_id=user_id,
                channel_id=channel_id,
                agent_id=agent_id,
            )
            late.defer(
                f"{binding_id}:{observation.id}",
                lambda now: reread_turn(
                    turn,
                    sessionmaker=sessionmaker,
                    store=store,
                    usage=driver(runtime, revision, scope).usage,
                    scope=scope,
                    markup=markup,
                    now=now,
                    read_timeout_s=read_timeout_s,
                ),
            )
        return settled

    from daimon.core.turn.runtime_manifest import has_hosted_receiver

    return PreparedTurn(
        admission=request.admission,
        ma_session_id=ref.id,
        mapping_id=None,
        watermark=None,
        reused=reused,
        session_account_id=request.session_account_id,
        _record=record,
        backend=backend,
        session_ref=ref,
        native_chat_session_id=(
            None
            if runtime.origin_bound_mcp and has_hosted_receiver(request.deps.settings, request)
            else binding.native_refs.get("daimon_chat_session_id")
        ),
        continuity=continuity,
        space_binding=request.space_binding,
        # Revokes a template turn's per-turn MCP credential however the turn ends.
        _finalize=runtime.end_of_turn,
        _start_credential_renewal=runtime.start_credential_renewal,
        env_sha256=binding.native_refs.get(ENV_REF),
        # A shared agent copy's turn drives the owner's session.
        _scope=request.scope if owned else None,
    )


def _old_session(
    runtime: TurnRuntime,
    revision: ConfigRevision,
    scope: Scope,
    binding: ProviderBinding,
    store: StateStore,
) -> OldSession:
    """A released OpenAI session, read after its thread moved to another provider."""
    host = runtime_for(runtime, revision)
    if binding.native_refs.get("account_scope", host.account_scope_id) != host.account_scope_id:
        raise ScopeViolation(binding.id, "OpenAI session belongs to another account scope")
    ref = ResourceRef(
        id=binding.native_refs["session"],
        kind="session",
        provider=PERSISTENT_WORKSPACE.provider,
        account_scope_id=host.account_scope_id,
        tenant_id=scope.tenant_id,
        account_id=scope.account_id,
    )
    return OldSession(binding=binding, ref=ref, backend=driver(host, revision, scope, binding))


#: The host half of the backend; the deployment module adds its runtime.
HOST = HostedBackend(backend=_backend, codec=_codec, prepare=prepare_openai, reader=_old_session)
