"""The steps `session_preparation` orchestrates, and the types they trade in.

Split out of `session_preparation` to keep that module about the decision it
makes; everything here is one step of it — the caller-scoped lock, the two
snapshots being compared, the backoff arithmetic, and the staged replacement
that survives a crash between its billed parts.

The transfer hook is opaque on purpose: `WorkspaceTransfer` says what the
successor needs mounted and prefixed, not how the old session's work is
carried, so the checkpoint machinery can change without this module moving.
"""

from __future__ import annotations

import datetime as dt
import uuid
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass
from typing import TYPE_CHECKING, Literal, Protocol

import structlog
from anthropic import APIStatusError, AsyncAnthropic
from anthropic.types.beta import (
    BetaManagedAgentsAgent,
    BetaManagedAgentsSession,
)
from anthropic.types.beta.beta_managed_agents_system_content_block_param import (
    BetaManagedAgentsSystemContentBlockParam,
)
from anthropic.types.beta.session_create_params import Resource
from cryptography.fernet import MultiFernet
from daimon.core.config import GithubAppSettings
from daimon.core.credential_env import (
    assemble_env_bytes,
    github_repo_map_sha256,
    github_repo_script_sha256,
)
from daimon.core.features.model_input import DEFAULT_TOOLSET, SessionToolset
from daimon.core.features.session_identity import DEFAULT_IDENTITY, SessionIdentity
from daimon.core.github_app_session import effective_repo_plan
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.memory_resource import memory_scope
from daimon.core.session_compat import valid_unavailable_repo_urls
from daimon.core.session_fence_retry import try_fence
from daimon.core.session_ports_compat import retrieve_session_record, session_scope
from daimon.core.session_snapshot import (
    MaSkill,
    SessionSnapshot,
    desired_snapshot,
    fingerprint_identity,
    fingerprint_mutable,
    hash_env_bytes,
    snapshot_from_retrieved_session,
)
from daimon.core.space_reads import BY_AGENT, KeyReach, session_env_rows, vault_hidden_names
from daimon.core.stores.agent_memory_stores import (
    get_channel_memory_store_id,
    get_memory_store_id,
    get_personal_memory_store_id,
)
from daimon.core.stores.domain import (
    SessionPreparationRow,
    ThreadSessionRow,
    TransferKind,
    UnsavedWorkChoice,
)
from daimon.core.stores.thread_sessions import record_snapshot
from daimon.core.stores.worker_ownership import owner_is_alive
from daimon.core.tool_safety import ToolSafetyPolicy
from daimon.core.turn_hold import TurnHold
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

if TYPE_CHECKING:
    from daimon.core.turn.admission import Admission
    from daimon.core.turn.deps import TurnDeps
    from daimon.core.turn.prepare import FreshSession

log = structlog.get_logger(__name__)

# Namespace prefix for the pg_advisory_xact_lock key, so this subsystem's keys
# can never collide with another advisory-lock user in the same database.
LOCK_NAMESPACE = "session_preparation"

PreparationStageName = Literal["decide", "update", "checkpoint", "upload", "create"]

# Backoff after a failed replacement: doubling minutes, capped.
MAX_BACKOFF_MINUTES = 60


@dataclass(frozen=True, slots=True)
class PreparedReplacement:
    """What a transfer hook produced for the successor session to start from."""

    extra_resources: tuple[Resource, ...]
    """File resources to mount at `sessions.create` — the carried work."""

    transfer_file_id: str | None
    transfer_kind: TransferKind
    user_prefix: str
    """Prepended to the successor's first user message. Never trusted content."""

    system_blocks: tuple[BetaManagedAgentsSystemContentBlockParam, ...] = ()
    """Empty when the destination model does not accept `system.message`."""


class WorkspaceTransfer(Protocol):
    """Carry one session's work into its successor. Implemented outside this module.

    `transfer_id` is stable across retries of the same preparation, so an
    implementation that already produced a bundle for it can return that one
    instead of paying for a second checkpoint turn.

    `unsaved_work` is the caller's standing answer about uncommitted changes in
    a mounted repository, read off their mapping row. None means they were
    never asked, which carries the same meaning as `"copy"`: capture the work.

    `before_send` is the caller's last access decision, run right before a
    checkpoint message is sent into the old session.

    `checkpoint` False carries the conversation alone: no turn runs on the old
    session, so it never runs again with keys its place no longer reaches.
    """

    async def __call__(
        self,
        *,
        old_session_id: str,
        old_snapshot: SessionSnapshot,
        transfer_id: uuid.UUID,
        deadline: dt.datetime,
        destination_model_id: str,
        destination_agent_name: str,
        requested_work: str | None,
        unsaved_work: UnsavedWorkChoice | None = None,
        before_send: Callable[[], Awaitable[None]] | None = None,
        checkpoint: bool = True,
    ) -> PreparedReplacement: ...


class FreshSessionFactory(Protocol):
    """`turn.prepare.create_fresh_session`, injected to keep imports one-way.

    `turn.prepare` is the module every adapter test patches `create_session`
    on, so session creation has to stay there; passing the function in is what
    lets this module orchestrate it without importing the module that calls it.
    """

    async def __call__(
        self,
        deps: TurnDeps,
        admission: Admission,
        *,
        tenant_id: uuid.UUID,
        platform: str,
        thread_id: str,
        session_account_id: uuid.UUID,
        extra_resources: tuple[Resource, ...] = (),
        predecessor_id: uuid.UUID | None = None,
        transfer_file_id: str | None = None,
        transfer_kind: TransferKind | None = None,
    ) -> FreshSession: ...


async def lock_preparation(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    platform: str,
    thread_id: str,
    account_id: uuid.UUID,
) -> None:
    """Serialize preparation for one caller's thread session, for this transaction.

    Nonblocking: a contending caller releases its transaction and permit,
    retries, then re-reads the row. Racing mentions must decide against the
    latest row under this fence so they create one successor. Hashed inside
    Postgres (`hashtextextended`), never with Python's salted `hash()`.
    """
    key = f"{LOCK_NAMESPACE}:{tenant_id}:{platform}:{thread_id}:{account_id}"
    await try_fence(session, key)


async def turn_key_reach(
    sessionmaker: async_sessionmaker[AsyncSession],
    admission: Admission,
    *,
    tenant_id: uuid.UUID,
    platform: str,
    thread_id: str | None,
) -> KeyReach:
    """The keys a chat turn's session mounts: at the turn's place as it was admitted, the
    one its turn record will hold (`space_reads.admitted_turn`; a session is bound before
    that record is written), by the switch the turn was admitted with, as its calls read
    keys (no value for the switch with no features). A shared thread's: shared keys only."""
    from daimon.core import space_reads

    return await space_reads.key_reach(
        sessionmaker,
        tenant_id=tenant_id,
        agent_id=derive_agent_uuid(tenant_id=tenant_id, ma_agent_id=str(admission.agent.id)),
        servers={server.name: server.url for server in admission.agent.mcp_servers},
        switch=space_reads.Switch.of(admission.features),
        place=space_reads.admitted_turn(
            admission, tenant_id=tenant_id, platform=platform, thread_id=thread_id
        ),
        shared_only=admission.shared_owner is not None,
    )


async def tell_keys_out_of_reach(
    deps: TurnDeps,
    admission: Admission,
    *,
    keys_file: bool,
    tenant_id: uuid.UUID,
    platform: str,
    thread_id: str,
) -> None:
    """Tell the agent of a new conversation, in one notice its next message carries, what
    it goes without here: its servers, and saved keys of its own Space its keys file leaves
    out, kept in a Space out of this place's reach; or, with no value for the Spaces switch,
    the keys file it was made without. The one rule for every model backend: a Claude
    session (`session_preparation`) and an OpenAI or Gemini one (`openai_host`,
    `gemini_prepare`), each saying whether its reply carries a keys file (`keys_file`).
    Advisory: never blocks."""
    from daimon.core.channel_backend import backend_refusal_causes
    from daimon.core.stores.agent_notices import record_agent_notices
    from daimon.core.turn.agent_notices import keys_out_of_reach_notice
    from sqlalchemy.exc import SQLAlchemyError

    try:
        reach = admission.key_reach or await turn_key_reach(
            deps.sessionmaker,
            admission,
            tenant_id=tenant_id,
            platform=platform,
            thread_id=thread_id,
        )
        withheld = reach.mode == "none" and keys_file
        env_out = bool(reach.env_lost) and keys_file
        if not (reach.lost or env_out or withheld):
            return
        async with deps.sessionmaker.begin() as db:
            await record_agent_notices(
                db,
                tenant_id=tenant_id,
                platform=platform,
                thread_id=thread_id,
                agent_id=admission.agent.id,
                texts=[
                    keys_out_of_reach_notice(
                        reach.lost, saved_keys_out=env_out, keys_withheld=withheld
                    )
                ],
            )
    except SQLAlchemyError as error:
        log.warning("session_preparation.notice_failed", causes=backend_refusal_causes(error))


def _kept_reach(reach: KeyReach, recorded: SessionSnapshot | None) -> str | None:
    """The vault a session should mount: the one `reach` names, or with no value for the
    switch the recorded one, so one unreadable read never replaces a session."""
    if reach.mode == "none" and recorded is not None:
        return recorded.mcp_reach
    return reach.key


async def turn_is_active(
    row: ThreadSessionRow,
    *,
    now: dt.datetime,
    sessionmaker: async_sessionmaker[AsyncSession],
) -> bool:
    """Is a turn still plausibly running on this mapping?

    A marker older than the turn's ceiling, or naming a worker that is gone, cannot belong
    to a live turn: the turn that wrote it either cleared it or died with its process, so
    an abandoned marker must not defer every later change. The ceiling is the standard
    one, or the stored deadline when a time limit allowed longer.
    """
    if row.active_turn_message_id is None or row.active_turn_started_at is None:
        return False
    # Import lazily: turn.__init__ re-exports run, which imports these stages.
    from daimon.core.turn.ceiling import TURN_CEILING_S

    window = TURN_CEILING_S
    if row.active_turn_deadline is not None:
        window = max(
            window, (row.active_turn_deadline - row.active_turn_started_at).total_seconds()
        )
    if (now - row.active_turn_started_at).total_seconds() >= window:
        return False
    if row.active_turn_owner_key is None:
        return True
    async with sessionmaker() as session:
        return await owner_is_alive(session, row.active_turn_owner_key)


def retry_after(preparation: SessionPreparationRow) -> dt.datetime:
    """When a failed preparation for the same target may be attempted again."""
    return preparation.updated_at + dt.timedelta(
        minutes=min(2**preparation.attempts, MAX_BACKOFF_MINUTES)
    )


def failure_reason(stage: PreparationStageName, error: BaseException) -> str:
    """Encode which step failed into the stored reason, so a retry can report it."""
    return f"{stage}: {error}"


def failed_stage(reason: str | None) -> PreparationStageName:
    """Recover the failing step from a stored reason; `create` when unreadable."""
    head = (reason or "").partition(":")[0]
    if head in ("decide", "update", "checkpoint", "upload", "create"):
        return head
    return "create"


async def recorded_snapshot(
    anthropic: AsyncAnthropic,
    sessionmaker: async_sessionmaker[AsyncSession],
    *,
    existing: ThreadSessionRow,
    observed: BetaManagedAgentsSession | None,
) -> SessionSnapshot | None:
    """What a REUSED session is running, backfilling a pre-continuity row once.

    The recorded snapshot answers this without any MA call. A row written
    before snapshots existed has none, so the session is read once and the
    snapshot written back — `check_session_agent` hands over the response when
    its own legacy `ma_agent_id` branch already fetched it, so a legacy row
    costs at most one `sessions.retrieve` per bind.

    Returns None when the session is gone (404): there is nothing to compare a
    configuration against, and the turn's own dead-session recovery is what
    replaces it.
    """
    if existing.effective_config is not None:
        return existing.effective_config

    if observed is None:
        try:
            observed = await retrieve_session_record(
                anthropic,
                existing.ma_session_id,
                scope=session_scope(
                    tenant_id=existing.tenant_id,
                    account_id=existing.account_id,
                    call_site="session_preparation_stages:recorded_snapshot",
                ),
            )
        except APIStatusError as error:
            if error.status_code == 404:
                return None
            raise

    personal_memory_store_id: str | None = None
    if existing.account_id is not None:
        async with sessionmaker() as session:
            personal_memory_store_id = await get_personal_memory_store_id(
                session,
                tenant_id=existing.tenant_id,
                agent_id=derive_agent_uuid(
                    tenant_id=existing.tenant_id, ma_agent_id=observed.agent.id
                ),
                account_id=existing.account_id,
            )
    snapshot = snapshot_from_retrieved_session(
        observed,
        personal_memory_store_ids=(
            () if personal_memory_store_id is None else (personal_memory_store_id,)
        ),
    )
    async with sessionmaker() as session, session.begin():
        await record_snapshot(
            session,
            id=existing.id,
            snapshot=snapshot,
            identity_fingerprint=fingerprint_identity(snapshot),
            mutable_fingerprint=fingerprint_mutable(snapshot),
        )
    return snapshot


async def _desired_memory_stores(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    agent_uuid: uuid.UUID,
    account_id: uuid.UUID,
    memory_hold: TurnHold | None,
    identity: SessionIdentity = DEFAULT_IDENTITY,
) -> tuple[str | None, str | None]:
    """The `(memory_store_id, personal_memory_store_id)` a session now would mount.

    A held place mounts its channel's store alone. Otherwise the agent-wide
    store, and a chat session also the caller's personal one beside it. A store
    whose feature is off in `identity` is not mounted.
    """
    if memory_hold is not None:
        if not identity.channel_memory:
            return None, None
        channel_store_id = await get_channel_memory_store_id(
            session,
            tenant_id=tenant_id,
            agent_id=agent_uuid,
            platform=memory_hold.platform,
            channel_id=memory_hold.channel_id,
        )
        return channel_store_id, None
    return (
        await get_memory_store_id(session, tenant_id=tenant_id, agent_id=agent_uuid)
        if identity.shared_memory
        else None,
        await get_personal_memory_store_id(
            session, tenant_id=tenant_id, agent_id=agent_uuid, account_id=account_id
        )
        if identity.personal_memory
        else None,
    )


async def desired_snapshot_for(
    sessionmaker: async_sessionmaker[AsyncSession],
    *,
    agent: BetaManagedAgentsAgent,
    environment_id: str,
    tenant_id: uuid.UUID,
    agent_uuid: uuid.UUID,
    account_id: uuid.UUID,
    github_app: GithubAppSettings | None = None,
    fernet: MultiFernet | None = None,
    recorded: SessionSnapshot | None,
    tool_safety: ToolSafetyPolicy,
    public_url: str | None,
    requires_chat_session: bool = False,
    memory_read_only: bool = False,
    asks_before_publishing: bool = False,
    confirmed_tools: frozenset[str] = frozenset(),
    daimon_rule_tools: frozenset[str] = frozenset(),
    toolset: SessionToolset = DEFAULT_TOOLSET,
    legacy_memory_servers: tuple[str, ...] = (),
    channel_skills: Sequence[MaSkill] = (),
    system_override: str | None = None,
    mcp_hold: str | None = None,
    memory_hold: TurnHold | None = None,
    identity: SessionIdentity = DEFAULT_IDENTITY,
    model_effort: str | None = None,
    reach: KeyReach = BY_AGENT,
) -> SessionSnapshot:
    """What a session created right now, for this caller, would freeze.

    `reach` is the keys this place's vault holds (`space_reads.key_reach`): its servers left
    off and the vault it names. A switch with no value keeps the recorded vault.

    Four indexed DB reads and no MA call, so an unchanged configuration costs
    nothing at bind time. The fourth is `account_id`'s: which of the agent's
    MCP servers only somebody else's OAuth grant can authenticate, since
    `create_session` leaves those off this caller's session and the hashes
    have to describe the session that would actually be created.

    `account_id` also selects the caller's personal memory store, one more
    primary-key read. A session recorded without one is not replaced to add
    it (`session_compat`); the caller's next new session mounts it.

    `identity` is the session's identity features: the recorded session's own for a
    live one, so changing them never replaces it. `channel_skills` and
    `system_override` come already filtered by it.

    `memory_hold` is the held place, if the turn is held: its channel's store is
    then the only memory (`memory_store_id`), and there is no personal store.
    A session still mounting the agent-wide or a personal store differs and is
    replaced with nothing carried over (`session_preparation._leaves_memory_store`),
    and one already on the channel's store is left alone. An unheld turn never
    reads a channel's store, so a session on one is replaced the same way.

    Two fields are deliberately carried over from `recorded` rather than
    re-derived:

    - `vault_id` — the per-(account, agent) vault is get-or-created at session
      create and stays that caller's vault; re-reading it would cost a
      `vaults.list()` on every turn to detect a change no daimon path makes.
      The one change that does happen, a turn becoming held or ceasing to be,
      is `mcp_hold`'s: the caller passes the hold key the turn needs, and a
      session mounting a different one is replaced.
    - `repo_token_issued_at` — an age, not a configuration; the compatibility
      decision reads it off the recorded snapshot to time rotation.

    `recorded` is None only for a row whose snapshot could not be read at all;
    the carried fields are then unknown rather than unchanged.

    The repo URL is rebuilt in the shape `build_repo_resource` mounts
    (`https://github.com/<owner/repo>`) so a binding and a mounted resource
    compare equal. A bound repo with no resolvable clone token never reaches
    here — `create_session` raises instead of mounting nothing.
    """
    async with sessionmaker() as session:
        rows = await session_env_rows(
            session, reach=reach, tenant_id=tenant_id, agent_id=agent_uuid
        )
        rows = [row for row in rows if row.key not in ("GH_TOKEN", "GITHUB_TOKEN")]
        memory_store_id, personal_memory_store_id = await _desired_memory_stores(
            session,
            tenant_id=tenant_id,
            agent_uuid=agent_uuid,
            account_id=account_id,
            memory_hold=memory_hold,
            identity=identity,
        )

    excluded = (
        valid_unavailable_repo_urls(recorded, now=dt.datetime.now(dt.UTC))
        if recorded is not None
        else ()
    )
    app_urls = await effective_repo_plan(
        sessionmaker,
        tenant_id=tenant_id,
        agent_id=agent_uuid,
        account_id=account_id,
        config=github_app or GithubAppSettings(),
        fernet=fernet,
        excluded_repo_urls=excluded,
    )
    # Token scopes are labelled only in multi mode. A surviving installation
    # still needs the helper when another installation refused its mint, and
    # one installation with several token groups gets it too (helper entries).
    has_multi_installation_tokens = bool(app_urls[2]) or bool(app_urls[3])
    desired = desired_snapshot(
        agent,
        hidden_mcp_server_names=await vault_hidden_names(
            sessionmaker,
            reach=reach,
            tenant_id=tenant_id,
            agent_id=agent_uuid,
            account_id=account_id,
            server_urls={server.name: server.url for server in agent.mcp_servers},
        ),
        environment_id=environment_id,
        github_mode="app",
        repo_urls=app_urls[1],
        token_repo_urls=app_urls[0],
        token_scopes=app_urls[2],
        github_repo_map_sha256=(
            github_repo_map_sha256(app_urls[3]) if has_multi_installation_tokens else None
        ),
        github_repo_script_sha256=(
            github_repo_script_sha256() if has_multi_installation_tokens else None
        ),
        # With no value for the switch a session keeps the `.env` it mounts, never read
        # again by agent and never replaced (`_kept_reach`'s rule); a new one mounts none.
        env_sha256=recorded.env_sha256
        if reach.mode == "none" and recorded is not None
        else (hash_env_bytes(assemble_env_bytes(rows)) if rows and toolset.env_file else None),
        repo_url=None,
        repo_branch=None,
        memory_store_id=memory_store_id,
        memory_read_only=memory_read_only,
        personal_memory_store_id=personal_memory_store_id,
        asks_before_publishing=asks_before_publishing,
        confirmed_tools=confirmed_tools,
        daimon_rule_tools=daimon_rule_tools,
        toolset=toolset,
        legacy_memory_servers=legacy_memory_servers,
        vault_id=None if recorded is None else recorded.vault_id,
        chat_session_id=None if recorded is None else recorded.chat_session_id,
        # The session's own mode, never the router setting's current value.
        github_transport="direct" if recorded is None else recorded.github_transport,
        env_file_id=None if recorded is None else recorded.env_file_id,
        repo_mount_path=None if recorded is None else recorded.repo_mount_path,
        repo_token_issued_at=None if recorded is None else recorded.repo_token_issued_at,
        token_issued_at_by_installation=(
            {} if recorded is None else recorded.token_issued_at_by_installation
        ),
        channel_skills=channel_skills,
        system_override=system_override,
        agent_skills=identity.agent_skills,
        identity_features=identity.stored(),
        mcp_hold=mcp_hold,
        mcp_reach=_kept_reach(reach, recorded),
        memory_scope=memory_scope(memory_hold),
        model_effort=model_effort,
        tool_safety=tool_safety,
        public_url=public_url,
    )
    return desired.model_copy(
        update={
            "chat_session_id": (
                (recorded.chat_session_id if recorded is not None else None) or "required"
            )
            if requires_chat_session
            else None
        }
    )
