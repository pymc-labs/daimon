"""Explicit Gemini deployment and caller-private binding for the host turn seam.

A runtime supplies the exact admitted deployment and durable stores. Ordinary
source targets require confirmed losses and native readback; credentials and
clients are never discovered implicitly.
"""

from __future__ import annotations

import asyncio
from contextlib import nullcontext
from dataclasses import asdict, replace
from datetime import UTC, datetime
from decimal import Decimal
from uuid import NAMESPACE_URL, uuid5

import structlog
from daimon.core.contained_run import contained_tool_policy
from daimon.core.mux_backend import TurnRuntime
from daimon.core.pricing import ProviderPrice, awaits_cache_write_rate, provider_cost_of
from daimon.core.session_compat import ChangeReason, ReplaceSession, resolve_space_label
from daimon.core.shared_threads import shared_owner
from daimon.core.skill_loading import loadable_digest, loader_refs
from daimon.core.stores.agent_notices import record_agent_notices
from daimon.core.turn.admission import reauthorize, require_prepared_settings
from daimon.core.turn.agent_notices import DELIVERY_UNKNOWN_NOTICE
from daimon.core.turn.binding_origin import HOLD_REF, binding_origin
from daimon.core.turn.carry_over import carry_on_adoption, replaced_session
from daimon.core.turn.errors import AdmissionDenied
from daimon.core.turn.gemini import (
    PROFILE,
    GeminiJournal,
    GeminiUsageRuntime,
    gemini_backend,
    gemini_turn_scope,
)
from daimon.core.turn.gemini_state import HoldSettlement, interaction_of
from daimon.core.turn.origin_now import credential_hold_record, origin_now
from daimon.core.turn.prepare import (
    CONTINUED,
    ContinuityOutcome,
    PreparedTurn,
    ProviderPreparationRequest,
    record_provider_answer_change,
)
from daimon.core.turn.provider_env import PATH, turn_env_file
from daimon.core.turn.replace_binding import (
    BindingFacts,
    OldSession,
    adopt_space_binding,
    binding_decision,
    end_session,
    recorded_facts,
    replace_binding,
    turn_binding,
)
from daimon.core.turn.runtimes import require_shared_agent_thread
from daimon.core.turn.session_skills import (
    SessionSkillFiles,
    fetches_skill_files,
    session_channel_skills,
    tell_left_out,
    tell_skill_notices,
    turn_session_skills,
)
from daimon.core.turn.unattended_capabilities import routine_builtins_withheld
from daimon.core.usage_recording import record_provider_usage
from mux.contracts.config import ConfigRevision
from mux.contracts.extensions import ExtensionConfig
from mux.contracts.ids import ResourceRef, Scope, ThreadRef
from mux.contracts.resources import ProviderBinding, Session, SessionSpec
from mux.contracts.usage import UsageObservation
from mux.drivers.gemini import GeminiManagedAgents, compile_environment
from mux.errors import (
    BindingConflict,
    ContainmentRefused,
    ContinuityLost,
    HistoryNotFound,
    ProviderError,
    ScopeViolation,
    UnsupportedCapability,
)
from mux.profiles.gemini import (
    CONTAINED_TOOLS,
    INLINE_REUSE,
    SESSION_NAMESPACE,
    WITHHOLD_BUILTINS,
)
from mux.state.lease import Slot
from mux.state.operations import request_digest
from mux.state.store import CONTAINED_REF, ERA_REF, StateStore, adopted_identity
from pydantic import JsonValue
from sqlalchemy.exc import SQLAlchemyError

log = structlog.get_logger(__name__)
SETUP_REF = "environment_setup"
"""Native ref: the digest of the sandbox setup a session was created with."""
PRIOR_READ_BUDGET_S = 90.0
"""How long a reused session's last interaction may take to read before the turn
starts a fresh session instead. One read answers within Google's 60 s deadline;
without a bound, a run Google can no longer read held each turn for over 6 min."""
UNREADABLE_CODE = "upstream_read_retries_exhausted"
"""Every retry of the read got a plain 5xx (`Base.retrying` names it from the category)."""


async def prepare_gemini_turn(request: ProviderPreparationRequest) -> PreparedTurn:
    from daimon.core.turn.provider_gate import gated_turn

    try:
        return await gated_turn(request, _prepare_gemini_turn)
    except UnsupportedCapability as err:
        raise AdmissionDenied(reason="backend_unsupported") from err
    except ContinuityLost as err:
        # Retention pruned the conversation or its workspace expired: a retry fails
        # the same way, so the person is told to start a new thread.
        raise AdmissionDenied(reason="backend_unsupported", cause="session_lost") from err


async def _prepare_gemini_turn(request: ProviderPreparationRequest) -> PreparedTurn:
    admission = await reauthorize(request.deps, request.admission)
    # Before a replacement, whose carried conversation only the turn that made it sends.
    require_prepared_settings(request.admission, admission, attended=False)
    config = admission.backend_revision
    runtime = request.deps.turn_runtimes.get(PROFILE)
    if config is None or runtime is None or config.profile != PROFILE:
        raise UnsupportedCapability(("gemini_explicit_runtime",), PROFILE)
    # A shared thread binds the account-less slot and runs as the thread's own owner,
    # with no caller MCP; an agent-origin counterpart and its MCP are per caller.
    shared = admission.shared_owner
    require_shared_agent_thread(
        PROFILE,
        shared=shared is not None,
        agent_choice=admission.backend_revision_origin == "agent",
    )
    scope = gemini_turn_scope(request.scope, shared)
    if (
        config.channel.tenant_id != request.scope.tenant_id
        or config.channel.platform != request.platform
        or str(admission.account_id) != request.scope.account_id
        or str(request.tenant_id) != request.scope.tenant_id
        or request.session_account_id != (shared if shared is not None else admission.account_id)
    ):
        raise ScopeViolation(request.thread_id, "Gemini preparation differs from admission")
    target = request.target_spec
    from daimon.core.turn.runtime_manifest import host_memory_represented

    # Mounts and transfer require a separate complete deployment adapter. Never
    # silently drop those obligations in this slice. Seals ride the turn credential
    # (`template_mcp`); host memory reads the turn's read-only posture itself.
    if admission.memory_read_only and (
        target is None
        or ("memory" not in target.declared_drops and not host_memory_represented(target))
    ):
        raise UnsupportedCapability(("gemini_host_deployment_policy",), PROFILE)
    if not isinstance(runtime.journal, GeminiJournal) or not isinstance(
        runtime.usage_store, GeminiUsageRuntime
    ):
        raise UnsupportedCapability(("gemini_durable_runtime",), PROFILE)
    journal, usage = runtime.journal, runtime.usage_store
    # A contained run's session is made from its grant alone, and never from a
    # conversation another turn made.
    check = runtime.contained
    if (check is None) != (admission.contained is None):
        raise AdmissionDenied(reason="backend_unsupported")
    policy: dict[str, JsonValue] | None = (
        None
        if check is None
        else {name: [*tools] for name, tools in contained_tool_policy(check.granted()).items()}
    )
    # Gemini usage is debited only after it is measured, and a root interaction has
    # no token envelope: the daily model cap refuses plainly here, before anything
    # is created. A fallback of the first request is checked too (`CappedFlashAccounting`).
    from daimon.core.turn.daily_model_cap import check_daily_model_cap

    await check_daily_model_cap(
        request,
        provider=config.backend,
        model=config.model,
        price=usage.prices.get(config.model) if config.model is not None else None,
        cap=request.deps.gemini_daily_model_cap_usd,
    )
    if request.gate is not None:
        await request.gate.enter(runtime.provider_key)
    deployment = journal.deployment
    # A template's or a channel's own deployment installs channel skills per session.
    installs_skills = admission.backend_revision_origin != "agent"
    if admission.backend_revision_origin == "agent":
        from daimon.core.turn.gemini_deployment import load_gemini_deployment
        from daimon.core.turn.runtime_manifest import root_counterpart_catalog_id

        if request.counterpart is None or request.source is None or target is None:
            raise AdmissionDenied(reason="backend_unsupported")
        plan = load_gemini_deployment(request)
        installs_skills = plan.root_materialization
        expected = plan.deployment(request)
        checked, ref = request.counterpart, request.counterpart.agent.ref
        if (
            deployment is None
            or replace(deployment, native_agent=None) != expected
            or checked.agent.spec != expected.agent
            or (
                plan.root_materialization
                and checked.catalog_id != root_counterpart_catalog_id(request)
            )
            or (
                not plan.root_materialization
                and (
                    checked.catalog_id != plan.counterpart_catalog_id
                    or checked.local_revision != plan.counterpart_catalog_revision
                    or ref.id != plan.agent_id
                )
            )
            or (ref.provider, ref.kind, ref.tenant_id, ref.account_id, ref.account_scope_id)
            != (
                INLINE_REUSE.provider,
                "agent",
                request.scope.tenant_id,
                request.scope.account_id,
                plan.project,
            )
        ):
            raise AdmissionDenied(reason="backend_unsupported")
        if request.verified_counterpart != checked:
            raise AdmissionDenied(reason="backend_unsupported")
        # A named agent compiles its own configuration: no per-conversation level. Saves
        # refuse this pair; this backstops a row stored before they did.
        if config.effort is not None:
            raise AdmissionDenied(reason="backend_unsupported")
        deployment = replace(deployment, native_agent=request.counterpart.agent)
        journal = replace(journal, deployment=deployment)
        runtime = replace(runtime, journal=journal)
    if (
        deployment is None
        or deployment.config_digest != config.digest
        or deployment.config_revision != config.local
        or deployment.agent.model.provider != INLINE_REUSE.provider
        or deployment.agent.model.id != config.model
        or request.deps.state_store is not journal.state_store
    ):
        raise UnsupportedCapability(("gemini_pinned_deployment",), PROFILE)
    split = session_channel_skills(request)
    if check is not None:
        installs_skills = False
        split = replace(split, attached=(), loadable=(), left_out=())
    downloads = bool(split.loadable) and fetches_skill_files(request, INLINE_REUSE)
    if split.attached and (
        deployment.max_output_tokens is not None
        if installs_skills
        else target is None or "skills" not in target.declared_drops
    ):
        raise UnsupportedCapability(("gemini_host_deployment_policy",), PROFILE)
    thread = ThreadRef(channel=config.channel, thread_id=request.thread_id)
    slot = Slot(thread=thread, account_id=None if shared is not None else scope.account_id)
    store = journal.state_store
    prior = await turn_binding(request, store, slot)
    if (
        check is not None
        and prior is not None
        and not await check.owns(prior.native_refs.get("session"))
    ):
        raise ContainmentRefused(prior.id, "the conversation is not this run's")
    source = (
        await binding_origin(prior, tenant_id=request.tenant_id, sessions=request.deps.sessionmaker)
        if prior is not None
        else None
    )
    space_label = resolve_space_label(
        source.space if source is not None else None,
        request.space_binding,
    )
    request = replace(request, space_binding=space_label.value)
    derived_id = (
        str(shared)
        if shared is not None
        else str(uuid5(NAMESPACE_URL, f"{INLINE_REUSE.provider}.host:{slot.model_dump_json()}"))
    )
    # A released slot keeps its id; its era suffix keeps earlier creations from
    # replaying. Only a binding this host adopted (it carries its era) may differ
    # from the derived id.
    binding_id, era = (
        (prior.id if ERA_REF in prior.native_refs else derived_id, "")
        if prior is not None
        else adopted_identity(await store.get_binding(slot, include_released=True), derived_id)
    )
    if prior is not None and (prior.id != binding_id or "session" not in prior.native_refs):
        raise ScopeViolation(binding_id, "Gemini binding differs from admitted revision")
    # A template's session uploads its skills past the inline limits as it starts.
    files = (
        SessionSkillFiles(request.deps.sessionmaker, request.deps.anthropic)
        if installs_skills
        else None
    )
    backend = gemini_backend(config, scope, runtime, deployment.account_scope_id, files)

    def ref_of(bound: ProviderBinding) -> ResourceRef:
        return ResourceRef(
            id=bound.native_refs["session"],
            kind="session",
            provider=INLINE_REUSE.provider,
            account_scope_id=deployment.account_scope_id,
            tenant_id=scope.tenant_id,
            account_id=scope.account_id,
        )

    # A session keeps the sandbox it was created with, so a changed setup (a
    # template's carried environment) replaces it. A bare one records nothing,
    # which keeps every session created before setups were carried.
    # A model interaction (an output cap) has no sandbox to set up.
    compiled = (
        {}
        if deployment.max_output_tokens is not None or deployment.self_hosted is not None
        else compile_environment(deployment.environment)
    )
    setup = "" if compiled in ({}, {"type": "remote", "sources": []}) else request_digest(compiled)
    loadable = loadable_digest(split.loadable)

    # A routine fire without its opt-in runs a session that leaves the agent's built-in
    # tools out of every interaction, as Managed Agents disables them on its session.
    request_origin = admission.request
    withheld = check is not None or routine_builtins_withheld(
        request_origin.origin if request_origin is not None else None,
        request_origin.attended if request_origin is not None else None,
        admission.routine_sandbox_tools,
    )

    # A contained run's creations replay for that run alone.
    run = admission.contained_identity
    creator = ""
    if run is not None:
        whole: dict[str, JsonValue] = {
            part: str(value) for part, value in asdict(run).items() if value is not None
        }
        creator = ":run:" + request_digest(whole)
    # And a conversation's for its credential hold alone: one created under another hold and
    # never bound is not returned to this turn.
    creator += f":hold:{credential_hold_record(admission)}"

    async def created(era: str) -> ProviderBinding:
        agent = deployment.native_agent
        if agent is None:
            # The inline agent is created once per session, with this platform's variant of
            # the system prompt (unless the platform prompt is off); a named catalog agent
            # above is shared and keeps its own.
            spec = deployment.agent
            variant = admission.identity.system(spec.system, request.platform)
            if variant is not None:
                spec = spec.model_copy(update={"system": variant})
            agent = await backend.agents.create(
                scope, spec, key=f"{binding_id}{era}{creator}:agent"
            )
        environment = (
            deployment.self_hosted
            or await backend.environments.create(
                scope, deployment.environment, key=f"{binding_id}{era}{creator}:environment"
            )
            if deployment.max_output_tokens is None
            else None
        )
        skills = (
            await turn_session_skills(
                request,
                lambda: backend.skills,
                profile=INLINE_REUSE,
                scope=scope,
                # Copies belong to one account here, not to the whole project.
                account_scope_id=f"{deployment.account_scope_id}:{scope.account_id}",
                files=files,
            )
            if files is not None
            else ()
        )
        session = await backend.sessions.create(
            scope,
            SessionSpec(
                agent=agent.ref,
                agent_revision=agent.revision,
                environment=environment.ref if environment is not None else None,
                config_revision=config.local,
                skills=skills,
                extensions={
                    SESSION_NAMESPACE: ExtensionConfig(
                        namespace=SESSION_NAMESPACE,
                        version=1,
                        value={
                            "binding_id": binding_id,
                            "thread": thread.model_dump(mode="json"),
                            **({WITHHOLD_BUILTINS: True} if withheld else {}),
                            **({CONTAINED_TOOLS: policy} if policy is not None else {}),
                        },
                    )
                },
            ),
            key=f"{binding_id}{era}{creator}:session",
        )
        # New or replayed, and before any binding names it.
        if check is not None and not await check.owns(session.ref.id):
            raise ContainmentRefused(session.ref.id, "the conversation is not this run's")
        if files is not None:
            await tell_left_out(request, files, session.native)
        await tell_skill_notices(request, split, session.native)
        return session.binding.model_copy(
            update={
                "legacy_account_id": None if shared is not None else scope.account_id,
                "native_refs": {
                    **session.binding.native_refs,
                    "answers": admission.agent.id,
                    **({CONTAINED_REF: "1"} if check is not None else {}),
                    HOLD_REF: credential_hold_record(admission),
                    **({ERA_REF: era} if era else {}),
                    **({SETUP_REF: setup} if setup else {}),
                    **({"plan_digest": loadable} if loadable else {}),
                    **(
                        {"space_binding": request.space_binding}
                        if request.space_binding is not None
                        else {}
                    ),
                    **loader_refs(split.identity, split.loadable, downloads=downloads),
                },
            }
        )

    async def replaced(
        old: OldSession, reasons: tuple[ChangeReason, ...]
    ) -> tuple[ProviderBinding, ContinuityOutcome]:
        async def create(era: str) -> ProviderBinding:
            with nullcontext() if check is None else check.replacing(old.session_id):
                return await created(era)

        replacement = await replace_binding(
            store=store,
            slot=slot,
            scope=scope,
            old=old,
            reasons=reasons,
            now_origin=origin_now(admission, request.space_binding),
            continuity_decision=request.continuity,
            sessions=request.deps.sessionmaker,
            tenant_id=request.tenant_id,
            create=lambda era, _mounts, _lease: create(era),
            now=datetime.now(UTC),
            clock=lambda: datetime.now(UTC),
            abandon=lambda lost: end_session(
                scope, backend, ref_of(lost), key=f"binding-abandon:{lost.id}"
            ),
            model_id=config.model or "",
            agent_name=admission.agent.name,
        )
        return replacement.binding, replacement.continuity

    now_origin = origin_now(admission, request.space_binding)
    answer_notice = request.continuity.changed_agent(source, now_origin)
    decision = (
        None
        if prior is None
        else request.continuity.select_replacement(
            binding_decision(
                replace(
                    recorded_facts(prior, source=source),
                    environment=prior.native_refs.get(SETUP_REF, ""),
                ),
                # Gemini records no model or scope ref: those follow config_revision. Its plan
                # is the skills it loads, so a changed set replaces it.
                BindingFacts(
                    profile=PROFILE,
                    provider=INLINE_REUSE.provider,
                    config_revision=config.local,
                    agent=(
                        deployment.native_agent.ref.id
                        if deployment.native_agent is not None
                        else prior.native_refs.get("agent", "")
                    ),
                    account_scope="",
                    model="",
                    plan_digest=loadable,
                    environment=setup,
                    space_binding=request.space_binding,
                ),
                reuse_existing=request.reuse_existing and request.transfer is None,
            ),
            prior,
            source,
            now_origin,
        )
    )
    continuity = CONTINUED
    if prior is None:
        carried = await carry_on_adoption(
            request,
            store=store,
            slot=slot,
            model_id=config.model or "",
            agent_name=admission.agent.name,
        )
        if carried is not None:
            continuity = carried.continuity
            answer_notice = carried.answer_changed
            request = replace(request, space_binding=carried.space_binding)
        binding = await created(era)
        try:
            # A released slot is adopted at its next generation: keep what was written.
            binding = await store.put_binding(binding, expected_generation=0)
        except BindingConflict:
            winner = await store.get_binding(slot)
            if (
                winner is None
                or winner.model_copy(update={"generation": binding.generation}) != binding
            ):
                raise
            binding = winner
        session_ref = ref_of(binding)
    elif isinstance(decision, ReplaceSession):
        binding, continuity = await replaced(
            # Another provider's session is read through its own reader.
            await replaced_session(
                request,
                store,
                prior,
                OldSession(binding=prior, ref=ref_of(prior), backend=backend)
                if prior.provider == INLINE_REUSE.provider and "session" in prior.native_refs
                else None,
            ),
            decision.reasons,
        )
        session_ref = ref_of(binding)
    else:
        ref = ref_of(prior)
        unresolved = False
        try:
            session = await _readable_session(backend, scope, ref, binding_id=prior.id)
        except UnsupportedCapability as error:
            if error.missing != ("unreconciled_delivery",):
                raise
            session, unresolved = None, True
        if session is None:
            # Do not chain another question onto an unknown send or unreadable history.
            # Start from the transcript of confirmed interactions.
            binding, continuity = await replaced(
                OldSession(binding=prior, ref=ref, backend=backend),
                ("delivery_unknown",) if unresolved else ("history_unreadable",),
            )
            session_ref = ref_of(binding)
            if unresolved:
                try:
                    async with request.deps.sessionmaker.begin() as db:
                        await record_agent_notices(
                            db,
                            tenant_id=request.tenant_id,
                            platform=request.platform,
                            thread_id=request.thread_id,
                            agent_id=admission.agent.id,
                            texts=(DELIVERY_UNKNOWN_NOTICE,),
                        )
                except SQLAlchemyError as error:
                    log.warning("turn.gemini_delivery_notice_failed", error=type(error).__name__)
        else:
            binding = prior
            if (
                session.binding.id != prior.id
                or session.binding.thread != prior.thread
                or session.binding.config_revision != prior.config_revision
            ):
                raise ScopeViolation(
                    prior.native_refs["session"], "Gemini session differs from persisted binding"
                )
            session_ref = session.ref
    if prior is not None and binding is prior:
        binding = await adopt_space_binding(
            store,
            slot,
            binding,
            request.space_binding,
            now=request.now(),
            sessions=request.deps.sessionmaker,
            tenant_id=request.tenant_id,
        )
    current = await reauthorize(request.deps, admission)
    require_prepared_settings(admission, current, attended=False)
    if current.backend_revision != config:
        raise UnsupportedCapability(("gemini_changed_admission",), PROFILE)
    # The keys file each reply reads, placed (or emptied) by hash before the send.
    env = await turn_env_file(request)
    placed = await backend.sessions.place_file(
        scope, session_ref, PATH.removeprefix("/workspace/"), env.body if env else None
    )

    def checked_price(observation: UsageObservation) -> ProviderPrice | None:
        if observation.session != session_ref or observation.model is None:
            raise ScopeViolation(observation.id, "Gemini billing received foreign usage")
        # A moving alias has no verified resolved-price identity in this slice.
        # Preserve its counts in the outbox; never settle it using a guessed tariff.
        if observation.model.id == "gemini-flash-latest":
            return None
        return usage.prices.get(observation.model.id)

    async def record(*, observation: UsageObservation) -> bool:
        price = checked_price(observation)
        _warn_on_grounding(observation, tenant_id=request.tenant_id, binding_id=binding_id)
        settled = await record_provider_usage(
            sessionmaker=request.deps.sessionmaker,
            binding_id=binding_id,
            observation=observation,
            tenant_id=request.tenant_id,
            platform_user_id=request.external_user_id,
            managed_session_id=session_ref.id,
            provider_price=price,
            infrastructure_usd=usage.infrastructure_usd,
            billing_grain="turn",
            markup=request.deps.markup,
            channel_id=current.budget_channel_id or current.origin_channel_id,
            agent_id=current.agent.id,
        )

        await _settle_hold(usage.accounting, observation, price)
        return settled

    async def unbilled(*, observation: UsageObservation) -> bool:
        """A reply no person pays for still ends its cap hold."""
        await _settle_hold(usage.accounting, observation, checked_price(observation))
        return True

    if answer_notice:
        await record_provider_answer_change(request)
    return PreparedTurn(
        admission=replace(current, backend_revision=config),
        ma_session_id=session_ref.id,
        mapping_id=None,
        watermark=None,
        reused=prior is not None and continuity.state == "continued",
        session_account_id=request.session_account_id,
        _scope=scope if shared is not None else None,
        _record=record,
        observe_unbilled=unbilled,
        backend=backend,
        session_ref=session_ref,
        runtime=runtime if admission.backend_revision_origin == "agent" else None,
        # Revokes a per-turn MCP credential however the turn ends.
        _finalize=runtime.end_of_turn,
        _start_credential_renewal=runtime.start_credential_renewal,
        continuity=continuity,
        space_binding=request.space_binding,
        _builtins_withheld=withheld and not (prior is not None and continuity.state == "continued"),
        env_sha256=env.sha256 if env is not None and placed else None,
    )


def _warn_on_grounding(
    observation: UsageObservation, *, tenant_id: object, binding_id: str
) -> None:
    """Grounding other than search carries a per-query price no tariff or daily cap counts.

    Search is metered as web searches; agent requests offer no other grounding,
    so any other count is a leak to look at. The usage reports them as a list of
    `{type, count}` (google-genai `GroundingToolCount`).
    """
    raw = observation.native_meter.get("grounding_tool_count")
    entries = [item for item in raw if isinstance(item, dict)] if isinstance(raw, list) else []
    counts = {
        str(item.get("type")): count
        for item in entries
        if isinstance(count := item.get("count"), int)
        and not isinstance(count, bool)
        and item.get("type") != "google_search"
    }
    total = sum(counts.values())
    if total > 0:
        structlog.get_logger(__name__).warning(
            "turn.gemini_grounding_unexpected",
            tenant_id=str(tenant_id),
            binding_id=binding_id,
            observation_id=observation.id,
            grounding_tool_count=total,
            grounding_types=sorted(counts),
        )


async def _settle_hold(
    accounting: object, observation: UsageObservation, price: ProviderPrice | None
) -> None:
    """Release the attempt's cap hold once its interaction has ended with a measured cost.

    Billing above already recorded the usage; this only frees cap headroom. A running
    snapshot, a partial meter or an unpriced alias leaves the hold for HOLD_TTL.
    """
    interaction = interaction_of(observation)
    if (
        not isinstance(accounting, HoldSettlement)
        or interaction is None
        or price is None
        # A running snapshot may still grow: only the terminal reading frees the hold.
        or not observation.final
        or awaits_cache_write_rate(observation, price)
    ):
        return
    assert observation.model is not None
    actual = provider_cost_of(observation, price, infrastructure_usd=Decimal(0))
    if actual is None:
        return
    try:
        await accounting.settle(
            interaction_id=interaction, model=observation.model.id, actual_usd=actual
        )
    except Exception:  # expiry is the fallback; never fail a billed turn
        log.warning("provider_hold_settle_failed", interaction_id=interaction, exc_info=True)


async def _readable_session(
    backend: GeminiManagedAgents, scope: Scope, ref: ResourceRef, *, binding_id: str
) -> Session | None:
    """The reused session, or None when its last interaction cannot be read in time.

    Reading it applies that interaction's final state; a new interaction then chains
    on it. When the provider keeps answering that read with a plain server error (every
    retry spent), or does not answer within `PRIOR_READ_BUDGET_S`, the caller replaces
    the session, so the conversation is not stuck behind a run the provider cannot
    serve. So it does when the provider no longer has that interaction at all: the
    deployment's key moved to another Google project, or Google deleted it. Capacity
    (overloaded, high demand) and network failures still fail the turn: they pass, and
    replacing would throw away a session that is fine. A conversation Daimon itself
    pruned, or whose workspace lease ran out, still ends (`ContinuityLost`).
    """
    deadline = asyncio.timeout(PRIOR_READ_BUDGET_S)
    try:
        async with deadline:
            return await backend.sessions.retrieve(scope, ref, for_reuse=True)
    except TimeoutError:
        if not deadline.expired():
            raise
        cause = "timeout"
    except HistoryNotFound:
        cause = "not_found"
    except ProviderError as error:
        if error.category != "upstream" or error.native_code != UNREADABLE_CODE:
            raise
        cause = error.native_code
    log.warning(
        "turn.gemini_prior_interaction_unreadable",
        binding_id=binding_id,
        session_id=ref.id,
        cause=cause,
        budget_s=PRIOR_READ_BUDGET_S,
        action="replace_session",
    )
    return None


def old_gemini_session(
    runtime: TurnRuntime,
    revision: ConfigRevision,
    scope: Scope,
    binding: ProviderBinding,
    store: StateStore,
) -> OldSession:
    """A released Gemini session, read after its thread moved to another provider."""
    deployment = runtime.journal.deployment if isinstance(runtime.journal, GeminiJournal) else None
    if deployment is None:
        raise UnsupportedCapability(("gemini_pinned_deployment",), PROFILE)
    # An account-less binding is a shared thread's: its session is the thread owner's.
    if binding.legacy_account_id is None:
        scope = gemini_turn_scope(scope, shared_owner(Slot(thread=binding.thread)))
    ref = ResourceRef(
        id=binding.native_refs["session"],
        kind="session",
        provider=INLINE_REUSE.provider,
        account_scope_id=deployment.account_scope_id,
        tenant_id=scope.tenant_id,
        account_id=scope.account_id,
    )
    backend = gemini_backend(revision, scope, runtime, deployment.account_scope_id)
    return OldSession(binding=binding, ref=ref, backend=backend, scope=scope)
