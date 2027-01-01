"""Carry a thread's conversation over when it moves to another provider.

A confirmed switch releases the slot (`daimon.core.thread_release`) and the
released binding keeps the released session's refs (`previous_refs`). The next
provider's first session reads that session through its own provider's Events
port, and starts with the framing a binding replacement uses. Managed Agents
turns write no slot binding, so their conversation is found by thread session
row. A session that cannot be read, or a slot released before refs were kept,
gets the lost-workspace framing. Old sessions are left as they are.

A move to Managed Agents carries files too: they are uploaded before, and
mounted on, the session that was just created (`carry_into_managed_agents`).
Its predecessor is found before that session is created (`thread_predecessor`).
"""

from __future__ import annotations

import contextlib
import uuid
from collections.abc import Callable
from dataclasses import dataclass, replace
from datetime import datetime
from typing import Literal

import structlog
from daimon.core.channel_backend import backend_refusal_causes, channel_ref
from daimon.core.errors import DaimonError
from daimon.core.media.files import MAX_FILES
from daimon.core.mux_backend import TurnRuntime, managed_agents, resource_ref
from daimon.core.stores.thread_sessions import claude_session_origin, get_thread_session_at
from daimon.core.turn.admission import Admission
from daimon.core.turn.binding_origin import binding_origin
from daimon.core.turn.persistence import TurnPersistence
from daimon.core.turn.prepare import ContinuityOutcome, ProviderPreparationRequest
from daimon.core.turn.replace_binding import (
    CARRIED_FILES_DIR,
    OldSession,
    Uploads,
    carry_files,
    carry_framing,
    held_files,
    hold_slot,
    read_turns,
)
from daimon.core.turn.runtimes import ScopedTurnRuntimes, hosted_backend
from daimon.core.who_answers import Origin
from mux.contracts.config import ConfigRevision
from mux.contracts.ids import ChannelRef, PageRequest, Scope
from mux.contracts.resources import ProviderBinding, ResourceBinding
from mux.drivers.anthropic import AnthropicManagedAgents
from mux.errors import MuxError
from mux.profiles import MANAGED_AGENTS
from mux.state.lease import Slot
from mux.state.store import (
    CONTAINED_REF,
    SESSION_REF,
    StateStore,
    is_released,
    previous_refs,
)

log = structlog.get_logger()

SessionReader = Callable[
    [TurnRuntime, ConfigRevision, Scope, ProviderBinding, StateStore], OldSession
]
"""A provider's view of one of its old sessions: its ref and an Events port."""


def carry_over_channel(
    admission: Admission, *, tenant_id: uuid.UUID, platform: str
) -> ChannelRef | None:
    """The channel a Managed Agents turn's slot hangs off; Claude default has no revision."""
    if admission.backend_revision is not None:
        return admission.backend_revision.channel
    if admission.origin_channel_id is None:
        return None
    return channel_ref(tenant_id, platform, admission.origin_channel_id)


@dataclass(frozen=True)
class CarriedOver:
    continuity: ContinuityOutcome
    mounts: tuple[ResourceBinding, ...] = ()
    space_binding: str | None = None
    answer_changed: bool = False


async def thread_predecessor(
    request: ProviderPreparationRequest, store: StateStore, slot: Slot
) -> ProviderBinding | None:
    """The session this slot's next provider carries over, as its binding was.

    No `session` ref means there was one that can no longer be found. None when
    the slot is bound (its host replaces it), nothing came before, or that session was
    a contained run's.
    """
    released = await store.get_binding(slot, include_released=True)
    if released is not None and not is_released(released):
        return None
    refs = previous_refs(released) if released is not None else {}
    if CONTAINED_REF in refs:
        return None
    released_at = datetime.fromisoformat(refs["released_at"]) if "released_at" in refs else None
    to_managed_agents = request.admission.backend_revision is None or (
        request.admission.backend_revision.profile == MANAGED_AGENTS.profile_id
    )
    async with request.deps.sessionmaker() as session:
        row = await get_thread_session_at(
            session,
            tenant_id=request.tenant_id,
            platform=request.platform,
            thread_id=request.thread_id,
            account_id=request.session_account_id,
            at=request.now(),
        )
        released_origin = (
            await claude_session_origin(
                session, tenant_id=request.tenant_id, ma_session_id=refs[SESSION_REF]
            )
            if refs.get("profile") == MANAGED_AGENTS.profile_id and SESSION_REF in refs
            else None
        )
        row_origin = (
            await claude_session_origin(
                session, tenant_id=request.tenant_id, ma_session_id=row.ma_session_id
            )
            if row is not None
            else None
        )
    if (
        released is not None
        and SESSION_REF in refs
        and released_at is not None
        and (row is None or row.created_at <= released_at)
    ):
        return released.model_copy(
            update={
                "provider": refs["provider"],
                "profile": refs["profile"],
                "config_revision": int(refs["config_revision"]),
                "native_refs": {k: refs[k] for k in (SESSION_REF, "account_scope") if k in refs}
                | (
                    {
                        **({"answers": released_origin.agent} if released_origin else {}),
                        **(
                            {"space_binding": released_origin.space}
                            if released_origin and released_origin.space is not None
                            else {}
                        ),
                    }
                    if refs.get("profile") == MANAGED_AGENTS.profile_id
                    else {k: refs[k] for k in ("space_binding", "answers") if k in refs}
                ),
            }
        )
    legacy = released is not None and released_at is None
    if (
        row is not None
        and not to_managed_agents
        and (released is None or not legacy or released.provider == MANAGED_AGENTS.provider)
    ):
        return ProviderBinding(
            id=released.id if released is not None else f"managed-agents:{row.ma_session_id}",
            thread=slot.thread,
            provider=MANAGED_AGENTS.provider,
            profile=MANAGED_AGENTS.profile_id,
            native_refs={
                SESSION_REF: row.ma_session_id,
                **(
                    {"answers": row_origin.agent}
                    if row_origin is not None and row_origin.agent is not None
                    else {}
                ),
                **(
                    {"space_binding": row_origin.space}
                    if row_origin is not None and row_origin.space is not None
                    else {}
                ),
            },
            generation=released.generation if released is not None else 1,
            config_revision=0,
            legacy_account_id=slot.account_id,
        )
    if (
        released is not None
        and legacy
        and released.provider != MANAGED_AGENTS.provider
        and not (to_managed_agents and row is not None)
    ):
        # Released before its session's refs were kept.
        return released.model_copy(update={"native_refs": {}})
    return None


def _held_runtime(
    request: ProviderPreparationRequest, revision: ConfigRevision
) -> TurnRuntime | None:
    """The runtime this turn holds for `revision`: its own when it runs on that very
    revision, or an injected one. One it holds for another model of the same provider
    refuses the old session, so that session's is built (`_runtime`)."""
    runtimes = request.deps.turn_runtimes
    if (
        isinstance(runtimes, ScopedTurnRuntimes)
        and revision.profile not in runtimes.injected
        and revision != request.admission.backend_revision
    ):
        return None
    with contextlib.suppress(KeyError):
        return runtimes[revision.profile]
    return None


def _runtime(
    request: ProviderPreparationRequest,
    revision: ConfigRevision,
    origin: Literal["channel", "agent"] | None = None,
    store: StateStore | None = None,
) -> TurnRuntime:
    factory = request.deps.turn_runtime_factory
    if factory is None:
        raise KeyError(revision.profile)
    deps = request.deps
    if deps.state_store is None and store is not None:
        # A turn back on Managed Agents holds no host store of its own; the predecessor's
        # host reads its journal through the store this carry-over reads from.
        deps = replace(deps, state_store=store)
    return factory(
        replace(
            request,
            deps=deps,
            admission=replace(
                request.admission,
                backend_revision=revision,
                backend_revision_origin=origin or request.admission.backend_revision_origin,
            ),
        )
    )


async def _predecessor_origin(
    request: ProviderPreparationRequest, revision: ConfigRevision
) -> Literal["channel", "agent"] | None:
    """Where the predecessor's revision came from, as an admission names it.

    The turn reading it may run on another revision (or none, back on the default
    provider): an admission holding the predecessor's revision with this turn's origin
    refuses itself, and the conversation would be lost. A `thread` revision (a
    per-thread model choice) reads as `agent`, as a shared thread's does."""
    from daimon.core.stores import mux_state

    async with request.deps.sessionmaker() as session:
        persisted = await mux_state.config_origin(session, revision.channel, revision.local)
    if persisted in ("agent", "thread"):
        return "agent"
    if persisted in ("channel", "channel_clear"):
        return "channel"
    return None


async def replaced_session(
    request: ProviderPreparationRequest,
    store: StateStore,
    binding: ProviderBinding,
    own: OldSession | None,
) -> OldSession:
    """The session a host replacement ends: `own` when the host's driver reads it, else
    read through its provider's reader, so its conversation carries and it is archived.
    Unread, the successor starts with the lost framing and the person is told."""
    source = await binding_origin(
        binding, tenant_id=request.tenant_id, sessions=request.deps.sessionmaker
    )
    if not request.continuity.permits(
        binding, source, Origin(agent=request.admission.agent.id, space=request.space_binding)
    ):
        return OldSession(binding=binding, ref=None, backend=None)
    return own if own is not None else await _old_session(request, store, binding)


async def _claude_backend(
    request: ProviderPreparationRequest, session_id: str
) -> AnthropicManagedAgents:
    """A client that reads one Claude session and the files that session lists as its own."""
    session = ("session", session_id)

    def granted(*resources: tuple[str, str]) -> AnthropicManagedAgents:
        return managed_agents(
            request.deps.anthropic,
            scope=request.scope,
            resources=frozenset(resources),
            leaving=True,
        )

    lister = granted(session)
    ref = resource_ref(lister, *session, scope=request.scope)
    try:
        listed = await lister.artifacts.list(request.scope, ref, page=PageRequest(limit=MAX_FILES))
    except MuxError:
        return lister
    return granted(session, *(("file", file.ref.id) for file in listed.data))


async def _old_session(
    request: ProviderPreparationRequest, store: StateStore, binding: ProviderBinding
) -> OldSession:
    unread = OldSession(binding=binding, ref=None, backend=None)
    session_id = binding.native_refs.get(SESSION_REF)
    if session_id is None:
        return unread
    try:
        if binding.provider == MANAGED_AGENTS.provider:
            backend = await _claude_backend(request, session_id)
            ref = resource_ref(backend, "session", session_id, scope=request.scope)
            return OldSession(binding=binding, ref=ref, backend=backend)
        hosted = hosted_backend(binding.profile)
        reader = hosted.reader if hosted is not None else None
        revision = await store.get_config_revision(binding.thread.channel, binding.config_revision)
        if reader is None or revision is None:
            log.warning("carry_over.reader_missing", profile=binding.profile)
            return unread
        runtime = _held_runtime(request, revision)
        if runtime is None and hosted is not None and hosted.reading_runtime is not None:
            runtime = await hosted.reading_runtime(request, revision)
        if runtime is None:
            built = request.deps.turn_runtime_factory is not None
            origin = await _predecessor_origin(request, revision) if built else None
            runtime = _runtime(request, revision, origin, store)
        return reader(runtime, revision, request.scope, binding, store)
    except (DaimonError, MuxError, KeyError) as error:
        log.warning(
            "carry_over.reader_unavailable",
            profile=binding.profile,
            error=str(error),
            causes=backend_refusal_causes(error),
        )
        return unread


async def carry_over(
    request: ProviderPreparationRequest,
    *,
    store: StateStore,
    slot: Slot,
    predecessor: ProviderBinding,
    model_id: str,
    agent_name: str,
    target_artifacts: Uploads | None = None,
    files_dir: str = CARRIED_FILES_DIR,
) -> CarriedOver:
    """Read `predecessor`'s conversation (and files, given `target_artifacts`) for the
    slot's first session on its new provider, framed as a replacement's handoff."""
    source = await binding_origin(
        predecessor, tenant_id=request.tenant_id, sessions=request.deps.sessionmaker
    )
    if not request.continuity.permits(
        predecessor, source, Origin(agent=request.admission.agent.id, space=request.space_binding)
    ):
        return CarriedOver(
            continuity=ContinuityOutcome(
                state="replaced",
                predecessor_session_id=predecessor.native_refs.get(SESSION_REF),
                clean_start=True,
            ),
            space_binding=request.space_binding,
            answer_changed=request.continuity.changed_agent(
                source, Origin(agent=request.admission.agent.id, space=request.space_binding)
            ),
        )
    old = await _old_session(request, store, predecessor)
    key = f"carry-over:{predecessor.id}:g{predecessor.generation}"
    async with hold_slot(store, slot, request.now()) as lease:
        # Host journals serve a session's events only inside its turn context.
        reading_scope = old.scope or request.scope
        reading = TurnPersistence(
            store, old.binding, reading_scope, operation_key=key, session_ref=old.ref
        )
        with reading.holding(lease):
            conversation = await read_turns(reading_scope, old)
            mounts, files = (
                await carry_files(reading_scope, old, target_artifacts, key, files_dir=files_dir)
                if target_artifacts is not None and conversation is not None
                else ((), ())
            )
    carried = carry_framing(
        conversation=conversation, files=files, model_id=model_id, agent_name=agent_name
    )
    log.info(
        "thread.carried_over",
        binding_id=predecessor.id,
        from_provider=predecessor.provider,
        state=carried.state,
        transfer_kind=carried.transfer_kind,
        turns=len(conversation.turns) if conversation is not None else 0,
        files_carried=len(files),
    )
    framing = carried.framing
    return CarriedOver(
        continuity=ContinuityOutcome(
            state=carried.state,
            applied=(),
            transfer_kind=carried.transfer_kind,
            user_prefix=framing.user_prefix,
            system_blocks=framing.system.blocks if framing.system is not None else (),
            predecessor_session_id=old.session_id,
            files=held_files(target_artifacts),
            has_previous_session=framing.has_previous_session,
        ),
        mounts=mounts,
        space_binding=(
            request.space_binding
            if request.space_binding is not None
            else source.space
            if source is not None
            else None
        ),
    )


async def carry_on_adoption(
    request: ProviderPreparationRequest,
    *,
    store: StateStore,
    slot: Slot,
    model_id: str,
    agent_name: str,
    target_artifacts: Uploads | None = None,
    files_dir: str = CARRIED_FILES_DIR,
) -> CarriedOver | None:
    """What a host's first session on `slot` starts with; None when nothing came before."""
    predecessor = await thread_predecessor(request, store, slot) if request.reuse_existing else None
    if predecessor is None:
        return None
    source = await binding_origin(
        predecessor, tenant_id=request.tenant_id, sessions=request.deps.sessionmaker
    )
    now = Origin(agent=request.admission.agent.id, space=request.space_binding)
    answer_changed = request.continuity.changed_agent(source, now)
    if not request.continuity.permits(predecessor, source, now):
        return CarriedOver(
            continuity=ContinuityOutcome(
                state="replaced",
                predecessor_session_id=predecessor.native_refs.get(SESSION_REF),
                clean_start=True,
            ),
            space_binding=request.space_binding,
            answer_changed=answer_changed,
        )
    return await carry_over(
        request,
        store=store,
        slot=slot,
        predecessor=predecessor,
        model_id=model_id,
        agent_name=agent_name,
        target_artifacts=target_artifacts,
        files_dir=files_dir,
    )


async def carry_into_managed_agents(
    request: ProviderPreparationRequest,
    *,
    store: StateStore,
    slot: Slot,
    predecessor: ProviderBinding,
    session_id: str,
    model_id: str,
    agent_name: str,
) -> CarriedOver:
    """`carry_over` into a just-created Managed Agents session, files mounted on it.

    `predecessor` comes from `thread_predecessor`, read before that session existed.
    """
    client = request.deps.anthropic
    target = managed_agents(
        client, scope=request.scope, resources=frozenset({("session", session_id)})
    )
    carried = await carry_over(
        request,
        store=store,
        slot=slot,
        predecessor=predecessor,
        model_id=model_id,
        agent_name=agent_name,
        target_artifacts=target.artifacts,
    )
    if not carried.mounts:
        return carried
    files = frozenset(
        ("file", mount.resource.id) for mount in carried.mounts if mount.resource is not None
    )
    mounting = managed_agents(
        client,
        scope=request.scope,
        resources=frozenset({("session", session_id), *files}),
    )
    session = resource_ref(mounting, "session", session_id, scope=request.scope)
    mounted: list[ResourceBinding] = []
    for mount in carried.mounts:
        if mount.resource is None:
            continue
        # Each client names its workspace itself: the file is referred to as this one's.
        file = resource_ref(mounting, "file", mount.resource.id, scope=request.scope)
        try:
            await mounting.session_admin.add_file(
                request.scope,
                session,
                mount.model_copy(update={"resource": file}),
                key=f"carry-over:{session_id}:{mount.id}",
            )
        except MuxError as error:
            log.warning(
                "carry_over.file_not_mounted",
                mount_id=mount.id,
                error=str(error),
                causes=backend_refusal_causes(error),
            )
            continue
        mounted.append(mount)
    return replace(carried, mounts=tuple(mounted))
