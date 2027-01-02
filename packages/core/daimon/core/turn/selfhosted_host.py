"""Tenant-scoped host composition for the self-hosted C3 driver."""

from __future__ import annotations

import contextlib
from collections.abc import AsyncIterator, Awaitable, Callable
from dataclasses import dataclass, field, replace
from datetime import datetime, timedelta
from decimal import Decimal
from functools import partial
from posixpath import normpath
from time import perf_counter
from typing import cast
from uuid import NAMESPACE_URL, uuid4, uuid5

import httpx
import structlog
from daimon.core.channel_backend import backend_refusal_causes
from daimon.core.env_file import MAX_ENV_FILE_BYTES
from daimon.core.github_app_session import GitHubTokenMintUnavailable
from daimon.core.github_turn_router import close_turn_router, open_turn_checkout
from daimon.core.handoff_context import TOO_LARGE_TO_CARRY
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.media.files import UPLOADS_DIR
from daimon.core.mux_backend import (
    TurnBackend,
    TurnBackendRequest,
    TurnRuntime,
    owner_turn_scope,
)
from daimon.core.pricing import ProviderPrice
from daimon.core.repo_instructions import repo_instructions
from daimon.core.session_compat import (
    ChangeReason,
    ReplaceSession,
    UpdateInPlace,
    resolve_space_label,
)
from daimon.core.shared_threads import shared_owner
from daimon.core.stores import mux_state
from daimon.core.stores.mux_state import PostgresStateStore
from daimon.core.stores.selfhosted_answering import ANSWERS_REF
from daimon.core.thread_release import settle_release
from daimon.core.turn.admission import reauthorize, require_prepared_settings
from daimon.core.turn.binding_origin import HOLD_REF, binding_origin
from daimon.core.turn.carry_over import (
    carry_on_adoption,
    replaced_session,
)
from daimon.core.turn.errors import HARNESS_UNREACHABLE, AdmissionDenied, SessionBusyError
from daimon.core.turn.host_spend_cap import SpendGuard
from daimon.core.turn.host_tools import host_tools
from daimon.core.turn.hosted_codec import SELFHOSTED
from daimon.core.turn.hosted_io import SelfHostedTurnIO
from daimon.core.turn.invocation import unattended_invocation
from daimon.core.turn.io import TurnCodecRequest, TurnIO
from daimon.core.turn.isolated_chat import isolated_chat
from daimon.core.turn.origin_now import credential_hold_record, origin_now
from daimon.core.turn.persistence import current_persistence
from daimon.core.turn.prepare import (
    CONTINUED,
    PreparedTurn,
    ProviderPreparationRequest,
    record_provider_answer_change,
)
from daimon.core.turn.provider_env import turn_env_file
from daimon.core.turn.replace_binding import (
    BindingFacts,
    BindingField,
    HeldFiles,
    OldSession,
    Replacement,
    WorkspaceCarry,
    adopt_space_binding,
    binding_decision,
    end_session,
    recorded_facts,
    replace_binding,
    turn_binding,
)
from daimon.core.turn.runtimes import HostedBackend
from daimon.core.turn.selfhosted_state import (
    RecordedEvents,
    invocation_baseline,
    skipped_skill_notice,
)
from daimon.core.turn.stage_timing import elapsed_ms, stage_timer
from daimon.core.usage_recording import record_provider_usage
from mux.contracts.config import ConfigRevision
from mux.contracts.digest import digest_body
from mux.contracts.ids import ResourceRef, Scope, ThreadRef
from mux.contracts.ports import Agents, Environments
from mux.contracts.resources import (
    Agent,
    ExportRequirements,
    ProviderBinding,
    ResourceBinding,
    Session,
    SessionSpec,
)
from mux.contracts.usage import UsageObservation
from mux.drivers.selfhosted import (
    Abilities,
    Authorization,
    RepositoryCheckout,
    SelfHostedDriver,
    ToolsResolver,
    Transport,
    TurnOptions,
)
from mux.drivers.selfhosted.wire import (
    HISTORY_UNREADABLE,
    WORKSPACE_TOO_LARGE,
    HostRule,
    Workers,
)
from mux.errors import (
    CERTIFICATE_UNVERIFIED,
    BindingConflict,
    ContinuityLost,
    MuxError,
    ProviderError,
    ScopeViolation,
    UnsupportedCapability,
)
from mux.state.lease import Lease, LeaseBusy, Slot, StaleFence
from mux.state.operations import request_digest
from mux.state.store import StateStore

log = structlog.get_logger(__name__)
PROFILE = SELFHOSTED.profile


@dataclass(frozen=True)
class SelfHostedHostRuntime(TurnRuntime):
    account_scope_id: str
    session_plan: Callable[[ProviderPreparationRequest], Awaitable[SessionSpec]]
    agents: Agents
    environments: Environments
    authorization: Authorization
    model: str
    price: ProviderPrice
    infrastructure_usd: Decimal
    #: The only hosts that may run the model (`load_turn_setup`); None for any.
    hosts: HostRule | None
    max_tool_calls: int = 100
    deadline_s: float = 300
    tools_resolver: ToolsResolver | None = None
    record_usage: Callable[[UsageObservation, str], Awaitable[bool]] | None = None
    finalize: Callable[[], Awaitable[None]] | None = None
    history_cursor: Callable[[ResourceRef], Awaitable[int]] | None = None
    explicit_ask: Callable[[str], bool] | None = None
    skipped_notice: Callable[[], str] | None = None
    #: Stops a reply whose priced usage passes the setup's per-reply limit.
    spend_guard: SpendGuard | None = None
    #: What the turn's admitted model takes, read from its admission snapshot.
    abilities: Abilities | None = None
    #: Whether the reply asks for web search: its agent and place want it and the model lists it
    #: with a known search price. Unattended, only where built-ins run (`selfhosted_searches`).
    web_search: bool = False
    #: The agent's saved keys file for this reply, set per turn (`_prepare_selfhosted`).
    keys_file: str | None = field(default=None, repr=False)
    #: A watch report's turn: it may only read (`_prepare_selfhosted`).
    read_only: bool = False
    #: The reply's workers: set when its agent runs copies of itself (`runs_workers`).
    workers: Workers | None = None
    #: The agent's working repo for this reply, with a token minted for it (`_with_checkout`).
    repositories: tuple[RepositoryCheckout, ...] = ()
    #: That repo's own instructions (`repo_instructions`), sent after the agent's.
    extra_instructions: str = ""
    #: The connectors this reply mounts through Daimon's relay (`TurnTools.relayed`).
    relayed: frozenset[str] = frozenset()


def runtime_for(
    runtime: TurnRuntime | None, revision: ConfigRevision | None
) -> SelfHostedHostRuntime:
    if not isinstance(runtime, SelfHostedHostRuntime) or revision is None:
        raise UnsupportedCapability(("selfhosted_host_runtime",), PROFILE)
    if (
        revision.profile != PROFILE
        or revision.backend != "selfhosted"
        or revision.model != runtime.model
        or not runtime.model.strip()
        or not runtime.account_scope_id.strip()
    ):
        raise UnsupportedCapability(("selfhosted_host_model",), PROFILE)
    if runtime.price.provider != "selfhosted" or runtime.price.model != runtime.model:
        raise ValueError("self-hosted price differs from admitted deployment")
    if not runtime.infrastructure_usd.is_finite() or runtime.infrastructure_usd < 0:
        raise ValueError("self-hosted infrastructure cost must be explicit and nonnegative")
    return runtime


def _left_out(losses: tuple[str, ...]) -> tuple[str, ...]:
    """The files a carried workspace left behind, as one not-carried phrase."""
    paths = [loss.removeprefix("left_out:") for loss in losses if loss.startswith("left_out:")]
    named = [f"`{path}`" for path in paths if "`" not in path]
    more = (
        len(paths)
        - len(named)
        + sum(
            int(loss.removeprefix("left_out_more:"))
            for loss in losses
            if loss.startswith("left_out_more:")
        )
    )
    if not named and not more:
        return ()
    listed = ", ".join(named)
    if more:
        listed = f"{listed} and {more} more" if named else f"{more} files"
    reason = "links, special files and files past the size limits do not move"
    return (f"these files from before, because {reason}: {listed}",)


async def persisted_cursor(store: StateStore, session_id: str) -> int:
    """The highest harness sequence the session's record holds."""
    projection = await store.projection(session_id)
    if projection is None:
        return 0
    if projection.cursor.isdecimal():
        return int(projection.cursor)
    # A host notice can own the projection cursor; its local commit sequence
    # is separate from the harness's native ordering domain.
    after, highest = -1, 0
    while events := await store.read_events(session_id, after=after):
        for event in events:
            cursor = event.native.cursor
            if event.native.provider == "selfhosted" and cursor is not None and cursor.isdecimal():
                highest = max(highest, int(cursor))
        after = events[-1].sequence
    return highest


def turn_cursor(store: StateStore) -> Callable[[ResourceRef], Awaitable[int]]:
    """`persisted_cursor`, read once per session for one turn, as the deployment's history
    floor is: a walk of the whole record is not repeated for each stamp."""
    read: dict[str, int] = {}

    async def cursor(ref: ResourceRef) -> int:
        if ref.id not in read:
            read[ref.id] = await persisted_cursor(store, ref.id)
        return read[ref.id]

    return cursor


def driver(
    runtime: SelfHostedHostRuntime,
    revision: ConfigRevision,
    scope: Scope,
    binding: ProviderBinding | None = None,
    *,
    store: StateStore | None = None,
) -> SelfHostedDriver:
    def lookup(authorized: Scope, id_: str) -> ProviderBinding | None:
        if authorized != scope:
            raise ScopeViolation(id_, "self-hosted binding has a foreign scope")
        return (
            binding if binding is not None and binding.native_refs.get("session") == id_ else None
        )

    async def high_water(target: ResourceRef) -> int:
        if (
            binding is None
            or store is None
            or target.provider != "selfhosted"
            or target.kind != "session"
            or target.id != binding.native_refs.get("session")
            or target.tenant_id != scope.tenant_id
            or target.account_id != scope.account_id
        ):
            raise ScopeViolation(target.id, "persisted cursor requires the bound session")
        return await persisted_cursor(store, target.id)

    return SelfHostedDriver(
        cast(Transport, runtime.transport_factory(revision, scope)),
        account_scope_id=runtime.account_scope_id,
        agents=runtime.agents,
        environments=runtime.environments,
        authorization=runtime.authorization,
        binding_lookup=lookup,
        model=runtime.model,
        max_tool_calls=runtime.max_tool_calls,
        deadline_s=runtime.deadline_s,
        tools_resolver=runtime.tools_resolver,
        high_water=high_water if binding is not None and store is not None else None,
        turn=TurnOptions(
            effort=revision.effort,
            hosts=runtime.hosts,
            web_search=runtime.web_search,
            read_only=runtime.read_only,
            builtins=_builtins_allowed,
            keys_file=runtime.keys_file,
            workers=runtime.workers,
            repositories=runtime.repositories,
            extra_instructions=runtime.extra_instructions,
        ),
        abilities=runtime.abilities,
    )


def _builtins_allowed() -> bool:
    """Built-ins run unless nobody waits on the turn and its policy leaves them off."""
    from daimon.core.turn.template_mcp import host_builtins_allowed, unattended_turn

    return not unattended_turn() or host_builtins_allowed()


def _backend(request: TurnBackendRequest) -> TurnBackend:
    runtime = runtime_for(request.runtime, request.config)
    active = current_persistence.get()
    if active is None or request.session is None or request.config is None:
        raise ScopeViolation(
            request.session_id, "self-hosted backend requires a persisted admitted turn"
        )
    active.check_session(request.scope, request.session)
    if active.binding.config_revision != request.config.local:
        raise ScopeViolation(
            request.session_id, "self-hosted binding differs from admitted revision"
        )
    return TurnBackend(
        driver(runtime, request.config, request.scope, active.binding, store=active.store),
        request.session,
    )


def _codec(request: TurnCodecRequest) -> TurnIO:
    runtime = runtime_for(request.runtime, request.config)
    active = request.persistence
    if active is None or current_persistence.get() is not active:
        raise ScopeViolation(
            request.session.id, "self-hosted codec requires an active persisted turn"
        )
    active.check_session(request.scope, request.session)
    io = SelfHostedTurnIO(
        request.backend,
        request.scope,
        request.session,
        persistence=active,
        baseline_loader=invocation_baseline,
        spend_guard=runtime.spend_guard,
        message_key=active.operation_key,
        explicit_ask=runtime.explicit_ask,
        # Without its own cursor a reply starts past what the record holds, never at 0.
        history_cursor=runtime.history_cursor or turn_cursor(active.store),
        notice_loader=lambda session: skipped_skill_notice(
            session, runtime.skipped_notice() if runtime.skipped_notice is not None else ""
        ),
    )
    # Only a turn that runs host tools (an eval item's) answers the harness's function calls.
    io.host_calls = host_tools.get() is not None
    return io


BUSY_RETRY_S = 5
"""How long a caller waits before the message that applies a deferred agent edit."""


class _PinnedAgents:
    """Serves the agent snapshot this turn was planned against.

    The driver reads the agent again when it builds the harness request. An
    edit that lands after preparation must not reach a turn that was already
    prepared (and billed) on the old configuration; the next turn picks it up.
    """

    def __init__(self, agents: Agents, agent: Agent) -> None:
        self._agents, self._agent = agents, agent

    async def retrieve(self, scope: Scope, ref: ResourceRef) -> Agent:
        live = await self._agents.retrieve(scope, ref)
        if ref != self._agent.ref or live.lifecycle != "active":
            # An agent archived after preparation must not execute: hand the
            # driver the live record so it refuses exactly as it would unpinned.
            # A merely edited agent keeps serving the snapshot (next turn applies it).
            return live
        return self._agent

    def __getattr__(self, name: str) -> object:
        return getattr(self._agents, name)


def _busy(now: datetime, reason: str) -> SessionBusyError:
    return SessionBusyError(
        pending_reasons=(reason,), retry_after=now + timedelta(seconds=BUSY_RETRY_S)
    )


async def _pin_planned_agent(
    runtime: SelfHostedHostRuntime, scope: Scope, spec: SessionSpec, now: datetime
) -> SelfHostedHostRuntime:
    agent = await runtime.agents.retrieve(scope, spec.agent)
    if agent.revision != spec.agent_revision:
        # The agent was edited between planning and now; the plan's tools and
        # instructions no longer match it. The next message plans afresh.
        raise _busy(now, "agent_edited")
    from daimon.core.turn.selfhosted_tools import TurnTools

    resolve = runtime.tools_resolver
    tools = None if resolve is None else await resolve(scope, agent.spec)
    relayed = tools.relayed if isinstance(tools, TurnTools) else ()
    return replace(runtime, agents=_PinnedAgents(runtime.agents, agent), relayed=frozenset(relayed))


async def _keys_file(request: ProviderPreparationRequest) -> str | None:
    """The keys file this reply carries: the one rule OpenAI and Gemini replies follow
    (`provider_env.turn_env_file`). One over the harness's cap is left out, never logged."""
    env = await turn_env_file(request)
    if env is None:
        return None
    if len(env.body) > MAX_ENV_FILE_BYTES:
        log.warning("selfhosted.keys_file_too_large", sha256=env.sha256, size=len(env.body))
        return None
    return env.body.decode("utf-8")


async def _with_checkout(
    request: ProviderPreparationRequest, runtime: SelfHostedHostRuntime
) -> SelfHostedHostRuntime:
    """The reply's runtime with the agent's working repo checked out, as a Claude session
    mounts it (`open_turn_checkout`); the reply's end revokes its token. A watch report
    gets none, nor an isolated agent chat turn, and a failed mint leaves the reply
    without one."""
    config, fernet = request.deps.agent_github_app, request.deps.fernet
    if (
        runtime.read_only
        or isolated_chat(request.admission)
        or fernet is None
        or config is None
        or config.private_key is None
    ):
        return runtime
    sessionmaker, turn_id = request.deps.sessionmaker, uuid4()
    try:
        async with httpx.AsyncClient() as client:
            checkouts = await open_turn_checkout(
                sessionmaker,
                client,
                tenant_id=request.tenant_id,
                agent_id=derive_agent_uuid(
                    tenant_id=request.tenant_id, ma_agent_id=request.admission.agent.id
                ),
                account_id=request.admission.account_id,
                turn_id=turn_id,
                config=config,
                fernet=fernet,
            )
            try:
                # Under the agent's home there, not at `/`.
                instructions = await repo_instructions(client, checkouts, system=None, home="~")
            except BaseException:
                await close_turn_router(sessionmaker, client, turn_jti=turn_id, fernet=fernet)
                raise
    except (GitHubTokenMintUnavailable, ValueError, httpx.HTTPError) as error:
        log.warning("selfhosted.checkout_unavailable", error_type=type(error).__name__)
        return runtime
    if not checkouts:
        return runtime
    inner = runtime.finalize

    async def finalize() -> None:
        try:
            if inner is not None:
                await inner()
        finally:
            try:
                async with httpx.AsyncClient() as client:
                    await close_turn_router(sessionmaker, client, turn_jti=turn_id, fernet=fernet)
            except (httpx.HTTPError, OSError) as error:
                # GitHub ends the token within the hour on its own.
                log.warning("selfhosted.checkout_revoke_failed", error_type=type(error).__name__)

    return replace(
        runtime,
        finalize=finalize,
        extra_instructions=instructions,
        repositories=tuple(
            # The harness takes a path under the agent's home: `workspace/<owner>/<repo>`.
            RepositoryCheckout(url=item.url, path=normpath(item.path).lstrip("/"), token=item.token)
            for item in checkouts
        ),
    )


UPDATE_LEASE_TTL = timedelta(seconds=30)
REFUSED_FOR = timedelta(seconds=30)
REFUSAL_FORGOTTEN_AFTER = timedelta(minutes=10)
_refused: dict[str, tuple[datetime, datetime]] = {}
"""When this process first and last saw the harness refuse each session it still refuses."""
# What the harness applies to a live session: every turn carries the agent's pins.
UPDATABLE_FIELDS: frozenset[BindingField] = frozenset({"config_revision", "model", "plan_digest"})


@contextlib.asynccontextmanager
async def _hold_slot(store: StateStore, slot: Slot, now: datetime) -> AsyncIterator[Lease]:
    """Hold the thread's lease while its binding is advanced.

    A turn holds this lease while it runs, so failing to take it means a turn is
    in flight. Holding it until the new generation is published keeps a rival
    turn from starting beneath the update: it cannot acquire the lease meanwhile,
    and one that acquires after sees the new generation in its binding check.
    Each update is its own holder, so concurrent updates exclude each other too.
    """
    try:
        lease = await store.acquire_lease(
            slot,
            holder="selfhosted-update:" + str(uuid4()),
            turn_id="update:" + str(uuid4()),
            now=now,
            ttl=UPDATE_LEASE_TTL,
        )
    except LeaseBusy as error:
        raise _busy(now, "session_active") from error
    try:
        yield lease
    finally:
        # A lease lost to expiry already belongs to a newer holder: leave it alone.
        with contextlib.suppress(StaleFence):
            await store.release_lease(lease)


async def _advance_binding(
    request: ProviderPreparationRequest,
    store: StateStore,
    *,
    scope: Scope,
    backend: SelfHostedDriver,
    slot: Slot,
    binding: ProviderBinding,
    session: Session,
    spec: SessionSpec,
    runtime: SelfHostedHostRuntime,
    digest: str,
) -> ProviderBinding | None:
    """Move an open thread's binding to the edited agent, on the same session.

    None when the harness refuses the edit in place: the caller replaces the session.

    The agent's instructions, model, tools, skills and MCP servers travel on
    every harness turn, so the session (and its workspace) is kept and only
    the pins change. A thread with a turn in flight waits instead: that turn
    finishes on the configuration it started with and the next message applies
    the edit. Written through the store's generation compare-and-swap.
    """
    now = request.now()
    async with _hold_slot(store, slot, now) as lease:
        ref = session.ref
        # Read the state again under the lease: a turn may have started since `session`.
        if (await backend.sessions.retrieve(scope, ref)).state != "idle":
            raise _busy(now, "session_active")
        plan = await backend.sessions.plan_update(scope, ref, spec)
        if plan.action == "refuse":
            return None
        key = "selfhosted:update:" + str(uuid5(NAMESPACE_URL, binding.id + digest))
        await backend.sessions.apply_update(scope, plan, expected=plan.expected_revision, key=key)
        advanced = (await backend.sessions.retrieve(scope, ref)).binding
        successor = advanced.model_copy(
            update={
                "generation": binding.generation + 1,
                "config_revision": spec.config_revision,
                "native_refs": {
                    **advanced.native_refs,
                    "model": runtime.model,
                    "plan_digest": digest,
                    ANSWERS_REF: request.admission.agent.id,
                    HOLD_REF: credential_hold_record(request.admission),
                },
            }
        )
        try:
            # Publish only while this update still holds the slot: renewing fails
            # if the lease expired and a rival turn took it in the meantime.
            await store.renew_lease(lease, now=request.now(), ttl=UPDATE_LEASE_TTL)
            return await store.put_binding(successor, expected_generation=binding.generation)
        except (BindingConflict, StaleFence) as error:
            raise _busy(now, "binding_changed") from error


async def _served(
    backend: SelfHostedDriver,
    scope: Scope,
    ref: ResourceRef,
    *,
    another: Callable[[], Awaitable[None]],
    attended: bool,
    now: datetime,
) -> Session | None:
    """The thread's session, or None when the harness refuses it for good: it cannot read the
    history or gives a conflict, still does `REFUSED_FOR` after the first refusal, and serves
    `another`. A person told to try again then gets an answer. An outage, a refusal that clears
    by itself or a turn nobody waits on never costs a conversation its files."""
    try:
        native = await backend.sessions.retrieve(scope, ref)
    except ProviderError as error:
        if error.category != "conflict" and error.native_error_code not in HISTORY_UNREADABLE:
            raise
        first, last = _refused.get(ref.id, (now, now))
        if now - last > REFUSAL_FORGOTTEN_AFTER:
            first = now
        _refused[ref.id] = first, now
        again = attended and now - first >= REFUSED_FOR
        if not again and error.retryable:
            raise
        try:
            await another()
        except MuxError:
            raise error from None
        log.warning(
            "selfhosted.session_refused",
            session_id=ref.id,
            replaced=again,
            causes=backend_refusal_causes(error),
        )
        if not again:
            raise ProviderError(
                "upstream", retryable=True, native_code=HARNESS_UNREACHABLE
            ) from error
        native = None
    _refused.pop(ref.id, None)
    return native


async def prepare_selfhosted(request: ProviderPreparationRequest) -> PreparedTurn:
    try:
        return await _prepare_selfhosted(request)
    except UnsupportedCapability as error:
        raise AdmissionDenied(reason="backend_unsupported") from error
    except ProviderError as error:
        # The harness could not serve the thread's saved session: nothing was sent.
        if error.native_code == CERTIFICATE_UNVERIFIED:
            cause = "certificate_unverified"
        elif error.retryable:
            cause = "provider_busy" if error.category == "rate_limited" else "harness_unreachable"
        else:
            raise
        raise AdmissionDenied(
            reason="backend_unsupported",
            cause=cause,
            provider=SELFHOSTED.provider,
        ) from error


async def _prepare_selfhosted(request: ProviderPreparationRequest) -> PreparedTurn:
    from daimon.core.channel_backend import BackendUnsupported, check_backend

    revision = request.admission.backend_revision
    if revision is None:
        raise AdmissionDenied(reason="backend_unsupported")
    try:
        check_backend(revision)
    except BackendUnsupported as error:
        raise AdmissionDenied(reason="backend_unsupported") from error
    from daimon.core.turn.runtimes import ScopedTurnRuntimes, prepare_channel_runtime

    started, stage_ms = perf_counter(), dict[str, float]()
    mark = stage_timer(stage_ms)
    # The tenant's setup and offered model, read before the runtime is built.
    request = await prepare_channel_runtime(request)
    if isinstance(request.deps.turn_runtimes, ScopedTurnRuntimes):
        request.deps.turn_runtimes.bind_preparation(request)
    runtime = runtime_for(request.deps.turn_runtimes.get(PROFILE), revision)
    # A shared thread binds the account-less slot and its session runs as the
    # thread's own owner; the caller's relay credential hides personal sign-ins.
    # An agent's own copy arrives in the owner's scope (`prepare`); each asker's MCP
    # credential stays its own (`caller_scope`).
    shared = request.admission.shared_owner
    origin = request.admission.backend_revision_origin
    owned = shared is not None and origin == "agent"
    if (
        not request.deps.channel_backends
        or origin not in ("channel", "agent")
        or revision.thread_mode != ("shared" if shared is not None else "per_caller")
    ):
        raise AdmissionDenied(reason="backend_unsupported")
    scope = owner_turn_scope(request.scope, str(shared) if shared is not None else None)
    if (
        revision.channel.tenant_id != request.scope.tenant_id
        or revision.channel.platform != request.platform
        or request.scope.account_id != (str(shared) if owned else str(request.admission.account_id))
        or scope.account_id != str(request.session_account_id)
    ):
        raise ScopeViolation(request.thread_id, "self-hosted thread differs from admitted scope")
    if not runtime.price.current_on(request.now().date()):
        raise AdmissionDenied(reason="backend_unsupported")
    # Seals and Slack context ride the turn credential (`mint_turn_mcp_authorization`).
    # Publishing and rule asks pause in the harness (`host_tool_policy`) for host approval.
    current = await reauthorize(request.deps, request.admission)
    # Before a replacement, whose carried conversation only the turn that made it sends.
    require_prepared_settings(request.admission, current, attended=False)
    request = replace(request, admission=current)
    spec = await runtime.session_plan(request)
    if (
        spec.config_revision != revision.local
        or spec.state_mode != "continue"
        or spec.environment is None
    ):
        raise ScopeViolation(
            request.thread_id, "self-hosted plan differs from admitted configuration"
        )
    for ref, kind in ((spec.agent, "agent"), (spec.environment, "environment")):
        if (
            ref.provider != "selfhosted"
            or ref.kind != kind
            or ref.account_scope_id != runtime.account_scope_id
            or ref.tenant_id != scope.tenant_id
            or ref.account_id not in (None, scope.account_id)
        ):
            raise ScopeViolation(ref.id, "self-hosted plan contains a foreign resource")
    runtime = await _pin_planned_agent(runtime, scope, spec, request.now())
    from daimon.core.continuity.continuation import WATCH_REASONS

    admitted = request.admission.request
    # A watch report or job wake only reads and holds no keys; `run_prepared_turn` refuses
    # it otherwise.
    if admitted is not None and admitted.origin in (*WATCH_REASONS, "job_finished"):
        runtime = replace(runtime, read_only=True, keys_file=None)
    else:
        runtime = replace(runtime, keys_file=await _keys_file(request))
    mark("plan")
    store = request.deps.state_store or PostgresStateStore(request.deps.sessionmaker)
    if origin == "agent":
        # A generic write drops the agent's or the conversation's association and conflicts.
        async with request.deps.sessionmaker.begin() as session:
            retained = await mux_state.get_config_agent_revision(
                session,
                revision,
                agent_id=derive_agent_uuid(
                    tenant_id=request.tenant_id, ma_agent_id=request.admission.agent.id
                ),
            )
            await mux_state.put_agent_config_revision(session, revision, retained=retained)
    else:
        await store.put_config_revision(revision)
    slot = Slot(
        thread=ThreadRef(channel=revision.channel, thread_id=request.thread_id),
        account_id=None if shared is not None else scope.account_id,
    )
    # The answering agent is planned too: another agent behind a channel's pin runs on the
    # same harness record, and moves the binding to itself (`ANSWERS_REF`).
    digest = request_digest(
        {"spec": digest_body(spec), "model": runtime.model, ANSWERS_REF: current.agent.id}
    )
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
    environment_id = spec.environment.id
    # The credential hold names the session too: working files restored under one hold sit in a
    # session no other hold's turn is given. It is not in `digest`, which an open conversation's
    # binding records: a changed hold replaces that one by its own rule (`select_replacement`).
    create_key = "selfhosted:prepare:" + str(
        uuid5(NAMESPACE_URL, slot.model_dump_json() + digest + credential_hold_record(current))
    )

    async def decide_again() -> None:
        """Refuse a turn whose admission changed since this conversation was planned. Asked
        after each wait, before old files are exported and before a binding is published."""
        final = await reauthorize(request.deps, current)
        require_prepared_settings(current, final, attended=False)
        if final != current:
            raise AdmissionDenied(reason="backend_unsupported")

    def session_ref(bound: ProviderBinding) -> ResourceRef:
        return ResourceRef(
            id=bound.native_refs["session"],
            kind="session",
            provider="selfhosted",
            account_scope_id=runtime.account_scope_id,
            tenant_id=scope.tenant_id,
            account_id=scope.account_id,
        )

    async def created(era: str) -> tuple[Session, ProviderBinding]:
        # C3 has no session-create side effect: creation only verifies injected
        # resource records and derives a stable identity from the key. The first
        # send creates harness history through its durable idempotency key.
        native = await driver(runtime, revision, scope, store=store).sessions.create(
            scope, spec, key=create_key + era
        )
        return native, ProviderBinding(
            id=str(shared)
            if shared is not None
            else str(uuid5(NAMESPACE_URL, "selfhosted:binding:" + slot.model_dump_json())),
            thread=slot.thread,
            provider="selfhosted",
            profile=PROFILE,
            native_refs={
                **native.binding.native_refs,
                "account_scope": runtime.account_scope_id,
                "model": runtime.model,
                "plan_digest": digest,
                ANSWERS_REF: current.agent.id,
                HOLD_REF: credential_hold_record(current),
                **(
                    {"space_binding": request.space_binding}
                    if request.space_binding is not None
                    else {}
                ),
            },
            generation=1,
            config_revision=revision.local,
            legacy_account_id=None if shared is not None else scope.account_id,
        )

    async def serves_another(era: str) -> None:
        """Read the session a replacement would get: storage that is down fails it too."""
        other = driver(runtime, revision, scope, store=store)
        native = await other.sessions.create(scope, spec, key=create_key + era)
        await other.sessions.retrieve(scope, native.ref)

    async def replaced(old: ProviderBinding, reasons: tuple[ChangeReason, ...]) -> Replacement:
        # A session of another provider or account scope is not read with this one's driver.
        readable = (
            old.provider == "selfhosted"
            and "session" in old.native_refs
            and old.native_refs.get("account_scope") == runtime.account_scope_id
        )
        successors: list[Session] = []

        async def successor(
            era: str, resources: tuple[ResourceBinding, ...], lease: Lease
        ) -> ProviderBinding:
            native, published = await created(era)
            await decide_again()
            successors.append(native)
            return published

        async def carry_workspace(session: OldSession, reading: Scope, era: str) -> WorkspaceCarry:
            # The successor is the session `created(era)` names: restore creates it first.
            if session.backend is None or session.ref is None:
                return WorkspaceCarry(in_place=False)
            await decide_again()
            sessions = session.backend.sessions
            try:
                export = await sessions.export(
                    reading,
                    session.ref,
                    requested=ExportRequirements(include=frozenset({"workspace"})),
                    key=create_key + era + ":export",
                )
                await sessions.restore(
                    scope,
                    export,
                    spec,
                    accept_losses=frozenset(export.losses),
                    key=create_key + era,
                )
            except MuxError as error:
                log.warning(
                    "binding.workspace_not_carried",
                    binding_id=old.id,
                    error=str(error),
                    causes=backend_refusal_causes(error),
                )
                too_large = (
                    isinstance(error, ProviderError)
                    and error.native_error_code == WORKSPACE_TOO_LARGE
                )
                return WorkspaceCarry(
                    in_place=False, not_carried=(TOO_LARGE_TO_CARRY,) if too_large else ()
                )
            return WorkspaceCarry(in_place=True, not_carried=_left_out(export.losses))

        return await replace_binding(
            store=store,
            slot=slot,
            scope=scope,
            old=await replaced_session(
                request,
                store,
                old,
                OldSession(
                    binding=old,
                    ref=session_ref(old),
                    backend=driver(runtime, revision, scope, old, store=store),
                    transcript=RecordedEvents(store, session_ref(old)),
                )
                if readable
                else None,
            ),
            reasons=reasons,
            now_origin=origin_now(current, request.space_binding),
            continuity_decision=request.continuity,
            sessions=request.deps.sessionmaker,
            tenant_id=request.tenant_id,
            create=successor,
            now=request.now(),
            model_id=runtime.model,
            agent_name=current.agent.name,
            target_artifacts=HeldFiles(),
            files_dir=UPLOADS_DIR,
            clock=request.now,
            carry_workspace=carry_workspace if readable else None,
            abandon=lambda lost: end_session(
                scope,
                driver(runtime, revision, scope, lost, store=store),
                successors[-1].ref,
                key=f"binding-abandon:{lost.id}",
            ),
        )

    now_origin = origin_now(current, request.space_binding)
    answer_notice = request.continuity.changed_agent(source, now_origin)
    decision = (
        None
        if binding is None
        else request.continuity.select_replacement(
            binding_decision(
                recorded_facts(binding, source=source, environment=True),
                BindingFacts(
                    profile=PROFILE,
                    provider="selfhosted",
                    config_revision=revision.local,
                    agent=spec.agent.id,
                    environment=environment_id,
                    account_scope=runtime.account_scope_id,
                    model=runtime.model,
                    plan_digest=digest,
                    space_binding=request.space_binding,
                ),
                reuse_existing=request.reuse_existing and request.transfer is None,
                updatable=UPDATABLE_FIELDS,
            ),
            binding,
            source,
            now_origin,
        )
    )
    mark("binding")
    if binding is None:
        carried = await carry_on_adoption(
            request,
            store=store,
            slot=slot,
            model_id=runtime.model,
            agent_name=current.agent.name,
            target_artifacts=HeldFiles(),
            files_dir=UPLOADS_DIR,
        )
        if carried is not None:
            continuity = carried.continuity
            answer_notice = carried.answer_changed
            request = replace(request, space_binding=carried.space_binding)
        _, published = await created("")
        await decide_again()
        binding = await store.put_binding(published, expected_generation=0)
    elif isinstance(decision, ReplaceSession):
        replacement = await replaced(binding, decision.reasons)
        binding, continuity = replacement.binding, replacement.continuity
    else:
        backend = driver(runtime, revision, scope, binding, store=store)
        native = await _served(
            backend,
            scope,
            session_ref(binding),
            another=partial(serves_another, f":g{binding.generation}"),
            attended=admitted is None
            or not unattended_invocation(admitted.origin, admitted.attended),
            now=request.now(),
        )
        if native is None:
            replacement = await replaced(binding, ("history_unreadable",))
            binding, continuity = replacement.binding, replacement.continuity
        elif native.state == "terminated":
            raise ContinuityLost(binding.id, ("self-hosted session terminated",))
        elif isinstance(decision, UpdateInPlace):
            advanced = await _advance_binding(
                request,
                store,
                scope=scope,
                backend=backend,
                slot=slot,
                binding=binding,
                session=native,
                spec=spec,
                runtime=runtime,
                digest=digest,
            )
            if advanced is None:
                replacement = await replaced(binding, decision.reasons)
                binding, continuity = replacement.binding, replacement.continuity
            else:
                binding = advanced
    mark("session")
    if current.settles_release is not None:
        await settle_release(request.deps.sessionmaker, slot, generation=current.settles_release)
    if reused and not space_label.changed:
        binding = await adopt_space_binding(
            store,
            slot,
            binding,
            request.space_binding,
            now=request.now(),
            sessions=request.deps.sessionmaker,
            tenant_id=request.tenant_id,
        )
    runtime = await _with_checkout(request, runtime)
    backend = driver(runtime, revision, scope, binding, store=store)
    ref = session_ref(binding)

    async def record(*, observation: UsageObservation) -> bool:
        if observation.session != ref:
            raise ScopeViolation(ref.id, "self-hosted usage differs from bound root session")
        if runtime.record_usage is not None:
            return await runtime.record_usage(observation, binding.id)
        from daimon.core.selfhosted_usage import billable_price

        # An eval arm: the runtime's own price, under the rule a deployment's turn bills by.
        return await record_provider_usage(
            sessionmaker=request.deps.sessionmaker,
            binding_id=binding.id,
            observation=observation,
            tenant_id=request.tenant_id,
            platform_user_id=request.external_user_id,
            provider_price=billable_price(observation, runtime.price),
            infrastructure_usd=runtime.infrastructure_usd,
            billing_grain="model_request",
            managed_session_id=ref.id,
            model_id=runtime.model,
            markup=request.deps.markup,
            channel_id=revision.channel.channel_id,
            agent_id=current.agent.id,
        )

    mark("finish")
    log.info(
        "turn.selfhosted_prepare_timing",
        session_id=ref.id,
        reused=reused,
        total_ms=elapsed_ms(started),
        stage_ms=stage_ms,
    )
    if answer_notice:
        await record_provider_answer_change(request)
    return PreparedTurn(
        admission=current,
        ma_session_id=ref.id,
        mapping_id=None,
        watermark=None,
        reused=reused,
        session_account_id=request.session_account_id,
        _record=record,
        _finalize=runtime.finalize,
        backend=backend,
        session_ref=ref,
        runtime=runtime,
        continuity=continuity,
        model_input=request.selfhosted.model.input if request.selfhosted is not None else None,
        space_binding=request.space_binding,
        _scope=scope if shared is not None else None,
    )


def _old_session(
    runtime: TurnRuntime,
    revision: ConfigRevision,
    scope: Scope,
    binding: ProviderBinding,
    store: StateStore,
) -> OldSession:
    """A released self-hosted session, read after its thread moved to another provider."""
    host = runtime_for(runtime, revision)
    # Another harness's session is never read with this one's credential.
    if binding.native_refs.get("account_scope", host.account_scope_id) != host.account_scope_id:
        raise ScopeViolation(binding.id, "self-hosted session belongs to another account scope")
    # An account-less binding is a shared thread's: its session is the thread owner's.
    if binding.legacy_account_id is None:
        scope = owner_turn_scope(scope, str(shared_owner(Slot(thread=binding.thread))))
    ref = ResourceRef(
        id=binding.native_refs["session"],
        kind="session",
        provider="selfhosted",
        account_scope_id=host.account_scope_id,
        tenant_id=scope.tenant_id,
        account_id=scope.account_id,
    )
    return OldSession(
        binding=binding,
        ref=ref,
        backend=driver(host, revision, scope, binding, store=store),
        transcript=RecordedEvents(store, ref),
    )


#: The host half of the backend; the deployment module adds its runtime.
HOST = HostedBackend(
    backend=_backend, codec=_codec, prepare=prepare_selfhosted, reader=_old_session
)
