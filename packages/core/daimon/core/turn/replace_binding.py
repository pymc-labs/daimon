"""Replacing a provider thread's native session when its binding no longer fits.

One rule for every provider host. `binding_decision` maps the binding's
recorded fields onto the session classifier (`decide_session_compatibility`),
so a change it would continue or update in place never replaces. Only
`replace_binding` performs a replacement: under the slot lease it reads the old
session's conversation (and, where the target mounts files, its artifacts),
creates the successor through the host, writes the next generation of the same
binding and terminates the old session through the Sessions port.
"""

from __future__ import annotations

import asyncio
import contextlib
import uuid
from collections.abc import AsyncIterator, Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Literal, Protocol
from uuid import NAMESPACE_URL, uuid4, uuid5

import structlog
from daimon.core.channel_backend import backend_refusal_causes
from daimon.core.handoff_context import (
    HandoffFraming,
    TranscriptTurn,
    render_handoff_framing,
    render_lost_workspace_framing,
    render_previous_session,
    select_recent_turn_texts,
)
from daimon.core.media.files import (
    MAX_FILE_BYTES,
    MAX_FILES,
    MAX_TOTAL_BYTES,
    WorkspaceFile,
    kept,
    safe_filename,
)
from daimon.core.session_compat import (
    ChangeReason,
    CompatibilityDecision,
    MaCapabilities,
    ReplaceSession,
    decide_session_compatibility,
)
from daimon.core.session_snapshot import SessionSnapshot
from daimon.core.stores.domain import TransferKind
from daimon.core.thread_release import release_ended
from daimon.core.turn.binding_origin import binding_origin
from daimon.core.turn.continuity_decision import ContinuityDecision
from daimon.core.turn.errors import SessionBusyError
from daimon.core.turn.persistence import TurnPersistence
from daimon.core.turn.prepare import ContinuityOutcome, ProviderPreparationRequest
from daimon.core.who_answers import Origin
from mux.contracts.events import (
    AgentMessagePayload,
    Event,
    TextPart,
    ToolUsePayload,
    UserMessagePayload,
)
from mux.contracts.ids import Page, PageRequest, ResourceRef, Scope
from mux.contracts.ports import ManagedAgents
from mux.contracts.resources import Artifact, ProviderBinding, ResourceBinding
from mux.errors import BindingConflict, MuxError, ProviderError, UnsupportedCapability
from mux.state.lease import Lease, LeaseBusy, Slot, StaleFence
from mux.state.store import CONTAINED_REF, ERA_REF, SESSION_REF, StateStore
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

log = structlog.get_logger(__name__)

REPLACEMENT_LEASE_TTL = timedelta(minutes=5)
BUSY_RETRY_S = 5
MAX_EVENT_PAGES = 5
CARRIED_FILES_DIR = "/workspace/previous"
#: The binding ref holding the hash of the keys file its session mounted (`provider_env`).
ENV_REF = "env_sha256"
#: The provider file holding those keys: it lives with the session (`retire_session`).
ENV_FILE_REF = "env_file"

BindingField = Literal[
    "profile", "provider", "config_revision", "agent", "account_scope", "model", "plan_digest"
]
BINDING_FIELDS: tuple[BindingField, ...] = (
    "profile",
    "provider",
    "config_revision",
    "agent",
    "account_scope",
    "model",
    "plan_digest",
)


@dataclass(frozen=True, slots=True)
class BindingFacts:
    """The fields of a binding that decide whether its session still fits."""

    profile: str
    provider: str
    config_revision: int
    agent: str
    account_scope: str
    model: str
    plan_digest: str
    environment: str = ""
    """Set by a host whose plan names its environment (self-hosted)."""
    env_sha256: str = ""
    """The mounted keys file's hash, set by a host that mounts it only at creation (OpenAI)."""
    space_binding: str | None = None


def recorded_facts(
    binding: ProviderBinding, *, source: Origin | None, environment: bool = False
) -> BindingFacts:
    """What `binding` was created with; `environment` reads its environment ref too."""
    refs = binding.native_refs
    return BindingFacts(
        environment=refs.get("environment", "") if environment else "",
        profile=binding.profile,
        provider=binding.provider,
        config_revision=binding.config_revision,
        agent=refs.get("agent", ""),
        account_scope=refs.get("account_scope", ""),
        model=refs.get("model", ""),
        plan_digest=refs.get("plan_digest", ""),
        env_sha256=refs.get(ENV_REF, ""),
        space_binding=source.space if source is not None else None,
    )


def _snapshot(facts: BindingFacts, updatable: frozenset[BindingField]) -> SessionSnapshot:
    def part(*names: BindingField) -> str:
        return "\x1f".join(str(getattr(facts, name)) for name in names if name not in updatable)

    in_place = "\x1f".join(str(getattr(facts, name)) for name in sorted(updatable))
    return SessionSnapshot(
        ma_agent_id=part("agent"),
        model_id=part("model"),
        system_sha256=part("config_revision", "plan_digest"),
        skills_sha256="",
        environment_id=part("profile", "provider", "account_scope") + "\x1f" + facts.environment,
        repo_url=None,
        repo_branch=None,
        memory_store_id=None,
        vault_id=None,
        tools_sha256=in_place,
        mcp_servers_sha256="",
        env_sha256=facts.env_sha256 or None,
        agent_version=0,
        agent_name="",
        space_binding=facts.space_binding,
    )


def binding_decision(
    recorded: BindingFacts,
    desired: BindingFacts,
    *,
    reuse_existing: bool = True,
    updatable: frozenset[BindingField] = frozenset(),
) -> CompatibilityDecision:
    """Reuse, update in place (`updatable` fields only) or replace the bound session.

    A caller that may not reuse the session at all gets a replacement with no reason.
    """
    if not reuse_existing:
        return ReplaceSession(reasons=())
    return decide_session_compatibility(
        recorded=_snapshot(recorded, updatable),
        desired=_snapshot(desired, updatable),
        # A provider session's keys file mounts only at creation: a new one replaces it.
        capabilities=MaCapabilities(session_agent_updatable=True, env_replaceable_in_place=False),
        now=datetime.now(UTC),
    )


class EventPages(Protocol):
    async def list(
        self, scope: Scope, session: ResourceRef, *, page: PageRequest
    ) -> Page[Event]: ...


@dataclass(frozen=True, slots=True)
class OldSession:
    """The session being replaced, and a driver that may read and terminate it."""

    binding: ProviderBinding
    ref: ResourceRef | None
    backend: ManagedAgents | None
    # Where the session was authorized, when not the caller's: a shared thread's own owner.
    scope: Scope | None = None
    # Where its conversation is read, when not the driver's events: the host's record.
    transcript: EventPages | None = None

    @property
    def session_id(self) -> str | None:
        """The session's id, known from the binding even when it could not be read."""
        return self.ref.id if self.ref is not None else self.binding.native_refs.get(SESSION_REF)


@dataclass(frozen=True, slots=True)
class OldConversation:
    """The replaced session's conversation tail, and whether it had working files.

    `had_files` is False only when the session exchanged nothing but text: no tool
    ran and no message carried a file or an image, so its workspace held nothing
    of its own and the transcript is all there was to carry.
    """

    turns: list[TranscriptTurn]
    had_files: bool


@dataclass(frozen=True, slots=True)
class Carried:
    """How a replacement frames what came across, and what it says was lost."""

    framing: HandoffFraming
    state: Literal["replaced", "replaced_after_loss"]
    transfer_kind: TransferKind


@dataclass(frozen=True, slots=True)
class Replacement:
    binding: ProviderBinding
    continuity: ContinuityOutcome


@dataclass(frozen=True, slots=True)
class WorkspaceCarry:
    """Whether the old working files are in the successor, and what did not come across."""

    in_place: bool
    not_carried: tuple[str, ...] = ()


# The host moves the old session's working files, read in `Scope`, into the successor
# that `era` names, before it is created.
CarryWorkspace = Callable[[OldSession, Scope, str], Awaitable[WorkspaceCarry]]

# The host creates the successor session (`resources` mounted) under `lease`, with
# `era` suffixing its idempotency keys, and returns the binding to publish.
CreateSuccessor = Callable[[str, tuple[ResourceBinding, ...], Lease], Awaitable[ProviderBinding]]


def _busy(now: datetime, reason: str) -> SessionBusyError:
    return SessionBusyError(
        pending_reasons=(reason,), retry_after=now + timedelta(seconds=BUSY_RETRY_S)
    )


async def _release(store: StateStore, lease: Lease) -> None:
    # A lease lost to expiry already belongs to a newer holder: leave it alone.
    with contextlib.suppress(StaleFence):
        await store.release_lease(lease)


@contextlib.asynccontextmanager
async def hold_slot(
    store: StateStore, slot: Slot, now: datetime, *, ttl: timedelta = REPLACEMENT_LEASE_TTL
) -> AsyncIterator[Lease]:
    """Hold the thread's lease while its binding changes; a running turn means busy."""
    try:
        lease = await store.acquire_lease(
            slot,
            holder="binding-change:" + str(uuid4()),
            turn_id="binding-change:" + str(uuid4()),
            now=now,
            ttl=ttl,
        )
    except LeaseBusy as error:
        raise _busy(now, "session_active") from error
    try:
        yield lease
    finally:
        # Shielded: a cancelled caller must not leave the lease held until it expires.
        await asyncio.shield(_release(store, lease))


async def turn_binding(
    request: ProviderPreparationRequest, store: StateStore, slot: Slot
) -> ProviderBinding | None:
    """The binding a turn's host goes on from: the slot's, unless it is a contained run's.

    An ordinary turn releases such a slot here and starts a session of its own; nothing of
    the run's conversation is carried into it (`thread_predecessor`). A run that is still
    sending, or a slot that moved meanwhile, means busy. A contained run is given the slot as
    it is, and asks its check whether the session is its own."""
    bound = await store.get_binding(slot)
    if (
        bound is None
        or CONTAINED_REF not in bound.native_refs
        or request.admission.contained is not None
    ):
        return bound
    now = request.now()
    async with hold_slot(store, slot, now):
        if not await release_ended(
            store, slot, generation=bound.generation, tenant_id=request.tenant_id, now=now
        ):
            raise _busy(now, "binding_changed")
    return None


async def adopt_space_binding(
    store: StateStore,
    slot: Slot,
    binding: ProviderBinding,
    space: str | None,
    *,
    now: datetime,
    sessions: async_sessionmaker[AsyncSession] | None = None,
    tenant_id: uuid.UUID | None = None,
) -> ProviderBinding:
    """Stamp an old provider binding in place, keeping its native session and work."""
    source = await binding_origin(binding, tenant_id=tenant_id, sessions=sessions)
    if space is None or (source is not None and source.space is not None):
        return binding
    async with hold_slot(store, slot, now):
        current = await store.get_binding(slot)
        if current != binding:
            raise _busy(now, "binding_changed")
        adopted = binding.model_copy(
            update={
                "generation": binding.generation + 1,
                "native_refs": {**binding.native_refs, "space_binding": space},
            }
        )
        try:
            return await store.put_binding(adopted, expected_generation=binding.generation)
        except BindingConflict as error:
            raise _busy(now, "binding_changed") from error


async def read_turns(scope: Scope, old: OldSession) -> OldConversation | None:
    """The old conversation's tail, or None when it cannot be read."""
    if old.backend is None or old.ref is None:
        return None
    texts: list[tuple[Literal["user", "agent"], str]] = []
    had_files = False
    page = PageRequest(limit=100, order="desc")
    source = old.transcript or old.backend.events
    try:
        for _ in range(MAX_EVENT_PAGES):
            result = await source.list(scope, old.ref, page=page)
            for event in result.data:
                payload = event.typed_payload()
                had_files = had_files or _touches_workspace(payload)
                if isinstance(payload, UserMessagePayload):
                    role: Literal["user", "agent"] = "user"
                elif isinstance(payload, AgentMessagePayload) and payload.complete:
                    role = "agent"
                else:
                    continue
                parts = (getattr(part, "text", None) for part in payload.content)
                texts.append((role, "\n".join(text for text in parts if isinstance(text, str))))
            if not result.has_more or result.next_cursor is None:
                break
            page = PageRequest(cursor=result.next_cursor, limit=100, order="desc")
        else:
            # Older pages went unread, so what they held is unknown.
            had_files = True
    except MuxError as error:
        log.warning(
            "binding.transcript_unreadable",
            binding_id=old.binding.id,
            error=str(error),
            causes=backend_refusal_causes(error),
        )
        return None
    texts.reverse()
    return OldConversation(select_recent_turn_texts(texts), had_files)


def _touches_workspace(payload: object) -> bool:
    """A tool ran, or a message carried more than text: the workspace may hold work."""
    if isinstance(payload, ToolUsePayload):
        return True
    if isinstance(payload, UserMessagePayload | AgentMessagePayload):
        return any(not isinstance(part, TextPart) for part in payload.content)
    return False


def _safe_name(filename: str, taken: set[str]) -> str:
    base = safe_filename(filename)
    name, suffix = base, 1
    while name in taken:
        suffix += 1
        name = f"{suffix}-{base}"
    taken.add(name)
    return name


class Uploads(Protocol):
    """Where carried files go: an `Artifacts` port, or `HeldFiles`."""

    async def upload(
        self,
        scope: Scope,
        body: AsyncIterator[bytes],
        *,
        filename: str,
        media_type: str,
        key: str,
    ) -> Artifact: ...


class HeldFiles:
    """Carried files kept in memory, for a self-hosted workspace: no upload port exists, so
    they ride as file parts with the conversation's first message."""

    def __init__(self) -> None:
        self.files: list[WorkspaceFile] = []

    async def upload(
        self,
        scope: Scope,
        body: AsyncIterator[bytes],
        *,
        filename: str,
        media_type: str,
        key: str,
    ) -> Artifact:
        data = b"".join([chunk async for chunk in body])
        self.files.append(WorkspaceFile(filename, len(data), kept(data), media_type))
        return Artifact(
            ref=ResourceRef(
                id=key,
                kind="file",
                provider="selfhosted",
                account_scope_id="held",
                tenant_id=scope.tenant_id,
            ),
            filename=filename,
            media_type=media_type,
            size_bytes=len(data),
            created_at=datetime.now(UTC),
        )


def held_files(target: Uploads | None) -> tuple[WorkspaceFile, ...]:
    """The files `target` kept in memory, if it is a `HeldFiles`."""
    return tuple(target.files) if isinstance(target, HeldFiles) else ()


async def carry_files(
    scope: Scope,
    old: OldSession,
    target: Uploads,
    key: str,
    *,
    files_dir: str = CARRIED_FILES_DIR,
) -> tuple[tuple[ResourceBinding, ...], tuple[str, ...]]:
    """Copy the old session's artifacts within the caps; mounts and their paths."""
    if old.backend is None or old.ref is None:
        return (), ()
    try:
        listed = await old.backend.artifacts.list(scope, old.ref, page=PageRequest(limit=MAX_FILES))
    except MuxError:
        return (), ()
    mounts: list[ResourceBinding] = []
    taken: set[str] = set()
    total = 0
    for artifact in listed.data[:MAX_FILES]:
        size = artifact.size_bytes
        if size is None or size > MAX_FILE_BYTES or total + size > MAX_TOTAL_BYTES:
            continue
        try:
            body = old.backend.artifacts.download(scope, artifact.ref)
            copied = await target.upload(
                scope,
                body,
                filename=artifact.filename,
                media_type=artifact.media_type,
                key=f"{key}:file:{artifact.ref.id}",
            )
        except MuxError as error:
            log.warning(
                "binding.file_not_carried",
                artifact_id=artifact.ref.id,
                error=str(error),
                causes=backend_refusal_causes(error),
            )
            continue
        total += size
        mounts.append(
            ResourceBinding(
                id=str(uuid5(NAMESPACE_URL, copied.ref.id)),
                kind="artifact",
                target_path=f"{files_dir}/{_safe_name(artifact.filename, taken)}",
                resource=copied.ref,
            )
        )
    return tuple(mounts), tuple(mount.target_path or "" for mount in mounts)


async def end_session(
    scope: Scope, backend: ManagedAgents | None, ref: ResourceRef | None, *, key: str
) -> bool:
    """End a session through the Sessions port: archive, else delete."""
    if backend is None or ref is None:
        return False
    for end in (backend.sessions.archive, backend.sessions.delete):
        try:
            await end(scope, ref, key=key)
        except UnsupportedCapability:
            continue
        except MuxError as error:
            # A session left open costs only storage.
            log.warning(
                "binding.session_kept",
                session_id=ref.id,
                error=str(error),
                causes=backend_refusal_causes(error),
            )
            return False
        return True
    return False


async def retire_session(
    scope: Scope,
    backend: ManagedAgents | None,
    ref: ResourceRef | None,
    refs: Mapping[str, str],
    *,
    key: str,
) -> bool:
    """End a session, then delete the keys file it mounted (`delete_env_file`)."""
    ended = await end_session(scope, backend, ref, key=key)
    await delete_env_file(scope, backend, ref, refs, key=key)
    return ended


async def delete_env_file(
    scope: Scope,
    backend: ManagedAgents | None,
    ref: ResourceRef | None,
    refs: Mapping[str, str],
    *,
    key: str,
) -> bool:
    """Delete the keys file (`ENV_FILE_REF`) the session `ref` mounted, if any.

    True when no such file is left: there was none, or it went, or the provider no longer
    has it. False when it may still be there; logged by category, never content.
    """
    if backend is None or ref is None or not (file_id := refs.get(ENV_FILE_REF)):
        return True
    try:
        await backend.artifacts.delete(
            scope, ref.model_copy(update={"id": file_id, "kind": "artifact"}), key=key + ":env"
        )
    except MuxError as error:
        if isinstance(error, ProviderError) and error.native_code == "404":
            return True
        log.warning(
            "binding.env_file_kept",
            error=type(error).__name__,
            causes=backend_refusal_causes(error),
        )
        return False
    return True


async def _terminate(scope: Scope, old: OldSession, key: str) -> bool:
    """End the replaced session: the successor is already published."""
    return await retire_session(scope, old.backend, old.ref, old.binding.native_refs, key=key)


def carry_framing(
    *,
    conversation: OldConversation | None,
    files: Sequence[str],
    model_id: str,
    agent_name: str,
    workspace: WorkspaceCarry | None = None,
) -> Carried:
    """Frame what came across. A text-only conversation carried whole loses nothing, nor
    one whose working files are in place."""
    if conversation is None:
        framing = render_lost_workspace_framing(model_id=model_id, previous_session=None)
        return Carried(framing, "replaced_after_loss", "history")
    turns = conversation.turns
    previous = render_previous_session(turns, from_agent_name=agent_name) if turns else None
    in_place = workspace is not None and workspace.in_place
    # Working files said to be left behind were there, whatever the transcript shows.
    lost = workspace is not None and not in_place and bool(workspace.not_carried)
    held = conversation.had_files or bool(files) or lost
    kind: TransferKind = "transcript" if held and not in_place else "full"
    framing = render_handoff_framing(
        model_id=model_id,
        transfer_kind=kind,
        bundle_mount_path=None,
        from_agent_name=agent_name,
        to_agent_name=agent_name,
        requested_work=None,
        previous_session=previous,
        not_carried=workspace.not_carried if workspace is not None else (),
        carried_files=files,
        files_in_place=in_place,
    )
    return Carried(framing, "replaced", kind)


async def replace_binding(
    *,
    store: StateStore,
    slot: Slot,
    scope: Scope,
    old: OldSession,
    reasons: tuple[ChangeReason, ...],
    create: CreateSuccessor,
    now: datetime,
    model_id: str,
    agent_name: str,
    now_origin: Origin,
    continuity_decision: ContinuityDecision,
    sessions: async_sessionmaker[AsyncSession] | None = None,
    tenant_id: uuid.UUID | None = None,
    target_artifacts: Uploads | None = None,
    files_dir: str = CARRIED_FILES_DIR,
    clock: Callable[[], datetime] | None = None,
    abandon: Callable[[ProviderBinding], Awaitable[object]] | None = None,
    carry_workspace: CarryWorkspace | None = None,
) -> Replacement:
    """Replace `old` with a new session on the same binding, carrying its conversation.

    `clock` dates the lease renewal after the slow create. When the binding is lost
    meanwhile, `abandon` ends the session just created and the turn is told busy.
    `carry_workspace` puts the old working files in the successor; when it cannot, the
    old session's output files are carried instead. The old binding's recorded
    origin decides whether any of its work may be read.
    """
    source = await binding_origin(old.binding, tenant_id=tenant_id, sessions=sessions)
    clean_start = not continuity_decision.permits(old.binding, source, now_origin)
    expected = old.binding
    async with hold_slot(store, slot, now) as lease:
        current = await store.get_binding(slot)
        if current is None or (current.id, current.generation) != (
            expected.id,
            expected.generation,
        ):
            # Another turn changed the binding first; the next message sees its result.
            raise _busy(now, "binding_changed")
        era = f":g{expected.generation}"
        key = f"binding-replace:{expected.id}{era}"
        # Host journals serve a bound session's events only inside its turn context.
        reading_scope = old.scope or scope
        reading = TurnPersistence(
            store, expected, reading_scope, operation_key=key, session_ref=old.ref
        )
        with reading.holding(lease):
            conversation = None if clean_start else await read_turns(reading_scope, old)
            workspace = (
                await carry_workspace(old, reading_scope, era)
                if carry_workspace is not None and conversation is not None
                else None
            )
            mounts, files = (
                await carry_files(reading_scope, old, target_artifacts, key, files_dir=files_dir)
                if target_artifacts is not None
                and conversation is not None
                and not (workspace is not None and workspace.in_place)
                else ((), ())
            )
        created = await create(era, mounts, lease)
        successor = created.model_copy(
            update={
                "id": expected.id,
                "generation": expected.generation + 1,
                "native_refs": {**created.native_refs, ERA_REF: era},
            }
        )
        renewed_at = clock() if clock is not None else now
        try:
            await store.renew_lease(lease, now=renewed_at, ttl=REPLACEMENT_LEASE_TTL)
            binding = await store.put_binding(successor, expected_generation=expected.generation)
        except (StaleFence, BindingConflict) as error:
            log.warning("binding.successor_abandoned", binding_id=expected.id, error=str(error))
            if abandon is not None:
                await abandon(successor)
            raise _busy(renewed_at, "binding_changed") from error
        terminated = await _terminate(old.scope or scope, old, key + ":terminate")
    carried = (
        None
        if clean_start
        else carry_framing(
            conversation=conversation,
            files=files,
            model_id=model_id,
            agent_name=agent_name,
            workspace=workspace,
        )
    )
    log.info(
        "binding.replaced",
        binding_id=binding.id,
        generation=binding.generation,
        provider=binding.provider,
        profile=binding.profile,
        reasons=list(reasons),
        state=carried.state if carried is not None else "replaced",
        transfer_kind=carried.transfer_kind if carried is not None else None,
        files_carried=len(files),
        workspace_in_place=workspace is not None and workspace.in_place,
        old_session_terminated=terminated,
    )
    return Replacement(
        binding=binding,
        continuity=ContinuityOutcome(
            state=carried.state,
            applied=reasons,
            transfer_kind=carried.transfer_kind,
            user_prefix=carried.framing.user_prefix,
            system_blocks=carried.framing.system.blocks
            if carried.framing.system is not None
            else (),
            predecessor_session_id=old.session_id,
            files=held_files(target_artifacts),
            has_previous_session=carried.framing.has_previous_session,
        )
        if carried is not None
        else ContinuityOutcome(
            state="replaced",
            applied=reasons,
            # Named only so its unsent framing is dropped with it (`clean_start`).
            predecessor_session_id=old.session_id,
            clean_start=True,
        ),
    )
