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
import re
from collections.abc import AsyncIterator, Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Literal
from uuid import NAMESPACE_URL, uuid4, uuid5

import structlog
from daimon.core.channel_audience import facts_publish_expected
from daimon.core.channel_backend import backend_refusal_causes
from daimon.core.handoff_context import (
    HandoffFraming,
    TranscriptTurn,
    render_handoff_framing,
    render_lost_workspace_framing,
    render_previous_session,
    select_recent_turn_texts,
)
from daimon.core.outside_access import GithubAccess
from daimon.core.session_compat import (
    ChangeReason,
    CompatibilityDecision,
    MaCapabilities,
    ReplaceSession,
    decide_session_compatibility,
)
from daimon.core.session_snapshot import SessionSnapshot
from daimon.core.stores.domain import TransferKind
from daimon.core.turn.errors import GithubAccessUnknown, SessionBusyError
from daimon.core.turn.persistence import TurnPersistence
from daimon.core.turn.prepare import ContinuityOutcome, ProviderPreparationRequest
from mux.contracts.events import (
    AgentMessagePayload,
    TextPart,
    ToolUsePayload,
    UserMessagePayload,
)
from mux.contracts.ids import PageRequest, ResourceRef, Scope
from mux.contracts.ports import Artifacts, ManagedAgents
from mux.contracts.resources import ProviderBinding, ResourceBinding
from mux.errors import BindingConflict, MuxError, UnsupportedCapability
from mux.state.lease import Lease, LeaseBusy, Slot, StaleFence
from mux.state.store import ERA_REF, SESSION_REF, StateStore

log = structlog.get_logger(__name__)

REPLACEMENT_LEASE_TTL = timedelta(minutes=5)
BUSY_RETRY_S = 5
MAX_EVENT_PAGES = 5
MAX_CARRIED_FILES = 20
MAX_CARRIED_FILE_BYTES = 10 * 1024 * 1024
MAX_CARRIED_TOTAL_BYTES = 50 * 1024 * 1024
CARRIED_FILES_DIR = "/workspace/previous"
#: The binding ref holding the hash of the keys file its session mounted (`provider_env`).
ENV_REF = "env_sha256"
#: The provider file holding those keys: it lives with the session (`retire_session`).
ENV_FILE_REF = "env_file"
#: The binding ref a session the room rule built without GitHub carries (`github_refs`).
GITHUB_WITHHELD_REF = "github_withheld"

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
    github_withheld: bool = False
    """The room rule took GitHub from the session (`daimon.core.outside_access`). A change
    either way replaces the session, as a Managed Agents session's `github_withheld` does."""


def github_refs(without_github: bool) -> dict[str, str]:
    """The binding refs recording a session built without GitHub; none for one with it."""
    return {GITHUB_WITHHELD_REF: "true"} if without_github else {}


async def wait_for_github_answer(
    request: ProviderPreparationRequest, recorded: BindingFacts, github: GithubAccess
) -> None:
    """Raise `GithubAccessUnknown` when nobody can say yet whether this turn may use the
    repos its session was built with: the session is neither run nor replaced, so its work
    stays, as `daimon.core.session_preparation` rules for Managed Agents. A caller that does
    not reuse the session (a fresh start) passes. A provider conversation has no session
    row for the "Start fresh without repos" button (`mapping_id=None`)."""
    if (
        github.mode != "on"
        or github.answer != "unknown"
        or recorded.github_withheld
        or not request.reuse_existing
        or request.transfer is not None
    ):
        return
    reason = github.reason or "room_unknown"
    still_checking = False
    if reason == "room_unknown":
        async with request.deps.sessionmaker() as db:
            still_checking = await facts_publish_expected(db, tenant_id=request.tenant_id)
    raise GithubAccessUnknown(reason=reason, still_checking=still_checking, mapping_id=None)


def carries_nothing(recorded: BindingFacts, *, without_github: bool) -> bool:
    """A replacement that takes GitHub away carries no conversation and no file: the old
    session may hold a repo's content, as `daimon.core.session_preparation` rules for
    Managed Agents."""
    return without_github and not recorded.github_withheld


def recorded_facts(binding: ProviderBinding, *, environment: bool = False) -> BindingFacts:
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
        github_withheld=refs.get(GITHUB_WITHHELD_REF) == "true",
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
        github_withheld=facts.github_withheld,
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


@dataclass(frozen=True, slots=True)
class OldSession:
    """The session being replaced, and a driver that may read and terminate it."""

    binding: ProviderBinding
    ref: ResourceRef | None
    backend: ManagedAgents | None
    # Where the session was authorized, when not the caller's: a shared thread's own owner.
    scope: Scope | None = None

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


async def read_turns(scope: Scope, old: OldSession) -> OldConversation | None:
    """The old conversation's tail, or None when it cannot be read."""
    if old.backend is None or old.ref is None:
        return None
    texts: list[tuple[Literal["user", "agent"], str]] = []
    had_files = False
    page = PageRequest(limit=100, order="desc")
    try:
        for _ in range(MAX_EVENT_PAGES):
            result = await old.backend.events.list(scope, old.ref, page=page)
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
    base = re.sub(r"[^A-Za-z0-9._-]", "_", filename.rsplit("/", 1)[-1]).lstrip(".") or "file"
    name, suffix = base, 1
    while name in taken:
        suffix += 1
        name = f"{suffix}-{base}"
    taken.add(name)
    return name


async def carry_files(
    scope: Scope, old: OldSession, target: Artifacts, key: str
) -> tuple[tuple[ResourceBinding, ...], tuple[str, ...]]:
    """Copy the old session's artifacts within the caps; mounts and their paths."""
    if old.backend is None or old.ref is None:
        return (), ()
    try:
        listed = await old.backend.artifacts.list(
            scope, old.ref, page=PageRequest(limit=MAX_CARRIED_FILES)
        )
    except MuxError:
        return (), ()
    mounts: list[ResourceBinding] = []
    taken: set[str] = set()
    total = 0
    for artifact in listed.data[:MAX_CARRIED_FILES]:
        size = artifact.size_bytes
        if size is None or size > MAX_CARRIED_FILE_BYTES or total + size > MAX_CARRIED_TOTAL_BYTES:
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
                target_path=f"{CARRIED_FILES_DIR}/{_safe_name(artifact.filename, taken)}",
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
) -> None:
    """Delete the keys file (`ENV_FILE_REF`) the session `ref` mounted, if any."""
    if backend is not None and ref is not None and (file_id := refs.get(ENV_FILE_REF)):
        try:
            await backend.artifacts.delete(
                scope, ref.model_copy(update={"id": file_id, "kind": "artifact"}), key=key + ":env"
            )
        except MuxError as error:
            # Left at the provider; logged by category, never content.
            log.warning(
                "binding.env_file_kept",
                error=type(error).__name__,
                causes=backend_refusal_causes(error),
            )


async def _terminate(scope: Scope, old: OldSession, key: str) -> bool:
    """End the replaced session: the successor is already published."""
    return await retire_session(scope, old.backend, old.ref, old.binding.native_refs, key=key)


def carry_framing(
    *,
    conversation: OldConversation | None,
    files: Sequence[str],
    model_id: str,
    agent_name: str,
) -> Carried:
    """Frame what came across. A text-only conversation carried whole loses nothing."""
    if conversation is None:
        framing = render_lost_workspace_framing(model_id=model_id, previous_session=None)
        return Carried(framing, "replaced_after_loss", "history")
    turns = conversation.turns
    previous = render_previous_session(turns, from_agent_name=agent_name) if turns else None
    kind: TransferKind = "transcript" if conversation.had_files or files else "full"
    framing = render_handoff_framing(
        model_id=model_id,
        transfer_kind=kind,
        bundle_mount_path=None,
        from_agent_name=agent_name,
        to_agent_name=agent_name,
        requested_work=None,
        previous_session=previous,
        not_carried=(),
        carried_files=files,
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
    target_artifacts: Artifacts | None = None,
    clock: Callable[[], datetime] | None = None,
    abandon: Callable[[ProviderBinding], Awaitable[object]] | None = None,
    carry: bool = True,
) -> Replacement:
    """Replace `old` with a new session on the same binding, carrying its conversation.

    `clock` dates the lease renewal after the slow create. When the binding is lost
    meanwhile, `abandon` ends the session just created and the turn is told busy.
    Without `carry` (`carries_nothing`) the old session is neither read nor carried.
    """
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
        conversation: OldConversation | None = None
        mounts: tuple[ResourceBinding, ...] = ()
        files: Sequence[str] = ()
        if carry:
            with reading.holding(lease):
                conversation = await read_turns(reading_scope, old)
                mounts, files = (
                    await carry_files(reading_scope, old, target_artifacts, key)
                    if target_artifacts is not None and conversation is not None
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
    if not carry:
        log.info(
            "binding.replaced",
            binding_id=binding.id,
            generation=binding.generation,
            provider=binding.provider,
            profile=binding.profile,
            reasons=list(reasons),
            state="replaced",
            transfer_kind=None,
            files_carried=0,
            old_session_terminated=terminated,
        )
        # Nothing carried, so nothing is claimed to have moved (`_replaced_outcome`).
        return Replacement(
            binding=binding,
            continuity=ContinuityOutcome(
                state="replaced", applied=reasons, predecessor_session_id=old.session_id
            ),
        )
    carried = carry_framing(
        conversation=conversation,
        files=files,
        model_id=model_id,
        agent_name=agent_name,
    )
    log.info(
        "binding.replaced",
        binding_id=binding.id,
        generation=binding.generation,
        provider=binding.provider,
        profile=binding.profile,
        reasons=list(reasons),
        state=carried.state,
        transfer_kind=carried.transfer_kind,
        files_carried=len(files),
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
        ),
    )
