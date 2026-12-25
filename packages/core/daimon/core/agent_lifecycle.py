"""Cross-adapter primitives for blank-agent creation, forking and best-effort delete archival.

Extracted from Discord's `agent_setup.write` module (the original,
audited implementation) so Slack and MCP get a behavior-identical copy of
these security-sensitive paths rather than a per-adapter reimplementation.

Signatures take explicit primitives (`anthropic`, `sessionmaker`, `fernet`,
`oauth_scopes`, tenant/agent UUIDs) — NEVER a Runtime/Protocol object —
because `daimon.core` must not import any `daimon.adapters` module
(import-linter contract), and the three adapter runtimes (Discord, Slack,
MCP) use different field names for the same collaborators.
"""

from __future__ import annotations

import asyncio
import contextlib
import uuid
from collections.abc import AsyncIterator, Awaitable, Callable
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Literal

import anthropic as anthropic_errors
import anyio
import structlog
from anthropic import AsyncAnthropic
from anthropic.types.beta import BetaManagedAgentsAgent
from daimon.core.agent_ownership import (
    agent_name_lock,
    agent_records_in_transaction,
    own_agent_names,
    record_agent_creator,
)
from daimon.core.anthropic_guard import AnthropicDisabled
from daimon.core.authz import Subject
from daimon.core.channel_backend import backend_refusal_causes
from daimon.core.channel_environments import sealed_pick_refusal
from daimon.core.defaults.ma_index import find_agents_by_daimon_tag, list_agents_by_tenant
from daimon.core.defaults.owned import AgentNameTaken, owned_scope
from daimon.core.defaults.reconcile_agents import reconcile_agent
from daimon.core.defaults.report import Action, ResourceOutcome
from daimon.core.errors import AgentNameCollision, DaimonError, UserFacingError
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.mcp_server_url import canonical_mcp_url
from daimon.core.memory_resource import archive_memory_store_for_agent
from daimon.core.mux_compat import archive_agent
from daimon.core.permissions import without_agent_rules
from daimon.core.reader_agent import refuse_reader_name_in_tenant
from daimon.core.specs import AgentSpec
from daimon.core.stores import agent_mcp_credentials as mcp_credentials_store
from daimon.core.stores import (
    connector_tokens,
    host_call_cards,
    mcp_tokens,
    neutral_catalog,
    thread_models,
)
from daimon.core.stores.access_policy import (
    AccessPolicyUnreadable,
    PolicyBusyError,
    load_access_policy,
    lock_access_policy,
    lock_policy_writes_exclusive_retrying,
    set_access_policy,
)
from daimon.core.stores.agent_avatars import normalize_agent_name
from daimon.core.stores.scoped_config_read import list_channels_picking_agent
from daimon.core.stores.scoped_config_write import clear_agent_references
from mux.contracts.ids import Scope
from mux.errors import ProviderError
from pydantic import ValidationError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

_log = structlog.get_logger()


class AgentDiscardFailedError(UserFacingError):
    """Cleanup could not confirm removal of the agent created by this request."""

    def __init__(self, name: str) -> None:
        super().__init__(
            f"{name} couldn't be set up, and removing it failed too. "
            f"Ask an admin to archive {name}."
        )


class ChannelCopyUnconfirmed(AgentDiscardFailedError):
    """The channel save reached commit, so its copy was kept."""

    def __init__(self, name: str) -> None:
        UserFacingError.__init__(
            self,
            f"I couldn't confirm that {name} was saved for this channel. "
            f"Check which agent answers there. If it isn't {name}, "
            f"ask an admin to archive {name}.",
        )


type CreatedAgentDiscard = Callable[[async_sessionmaker[AsyncSession] | None, str], Awaitable[None]]


async def _discard_created(
    client: AsyncAnthropic,
    sessionmaker: async_sessionmaker[AsyncSession] | None,
    ma_agent_id: str,
    *,
    tenant_id: uuid.UUID,
    scope: Scope,
    name: str | None,
    discard: CreatedAgentDiscard | None,
) -> Literal["removed", "failed"]:
    """Remove under the name lock after the create transaction ends."""
    try:
        async with contextlib.AsyncExitStack() as stack:
            records = sessionmaker
            if records is not None and name is not None:
                session = await stack.enter_async_context(
                    agent_name_lock(records, tenant_id=tenant_id, name=name)
                )
                records = await agent_records_in_transaction(session)
            try:
                if discard is None:
                    await archive_agent(client, ma_agent_id, scope=scope, records=records)
                else:
                    await discard(records, ma_agent_id)
            except anthropic_errors.NotFoundError:
                pass  # The provider record is already gone.
            except ProviderError as exc:
                if exc.category != "not_found":
                    raise  # A local record may already be gone after a rollback.
    except Exception as exc:
        _log.error(
            "create_agent.discard_failed",
            agent_name=name,
            agent_id=ma_agent_id,
            error_type=type(exc).__name__,
            exc_info=True,
        )
        return "failed"
    return "removed"


async def _despite_cancellation[T](work: Awaitable[T]) -> T:
    """Finish cleanup despite cancellation, then propagate a native task cancellation."""
    task = asyncio.ensure_future(work)
    with anyio.CancelScope(shield=True):
        try:
            await asyncio.shield(task)
        except asyncio.CancelledError:
            if not task.cancelled():
                await asyncio.wait({task})
            raise
    return task.result()


@dataclass
class AgentCreation:
    name: str | None
    agent_id: str | None = None
    created_scope: Scope | None = None
    kept: Exception | None = None

    def remember(self, agent_id: str, scope: Scope | None = None) -> None:
        self.agent_id = agent_id
        self.created_scope = scope

    def keep(self, unconfirmed: Exception) -> None:
        """A save pointing at this agent is about to commit. Keep the agent."""
        self.kept = unconfirmed


@contextlib.asynccontextmanager
async def agent_creation(
    client: AsyncAnthropic,
    sessionmaker: async_sessionmaker[AsyncSession] | None,
    *,
    tenant_id: uuid.UUID,
    name: str,
    scope: Scope,
    discard_error: Callable[[], Exception],
    start: Callable[[str], Awaitable[object]] | None = None,
    discard: CreatedAgentDiscard | None = None,
    refusals: tuple[type[BaseException], ...] = (DaimonError,),
) -> AsyncIterator[tuple[AgentCreation, async_sessionmaker[AsyncSession] | None]]:
    """Create under the name lock, with record operations on its transaction.

    Remember the provider ID as soon as the create returns it. The guard covers
    commit and essential follow-up. Follow-up runs after the transaction closes
    so it can read the committed agent and owner on its own connections.
    A follow-up that points at the new agent marks it to be kept before commit.
    Known refusals without a recorded ID skip the unknown-outcome warning.
    """
    creation = AgentCreation(name=name)
    try:
        async with contextlib.AsyncExitStack() as stack:
            records = None
            if sessionmaker is not None:
                session = await stack.enter_async_context(
                    agent_name_lock(sessionmaker, tenant_id=tenant_id, name=name)
                )
                records = await agent_records_in_transaction(session)
            yield creation, records
        if start is not None and creation.agent_id is not None:
            await start(creation.agent_id)
    except BaseException as exc:
        if creation.kept is not None:
            _log.warning("create_agent.kept", agent_name=creation.name, agent_id=creation.agent_id)
            if isinstance(exc, Exception):
                raise creation.kept from exc
        elif creation.agent_id is not None:
            outcome = await _despite_cancellation(
                _discard_created(
                    client,
                    sessionmaker,
                    creation.agent_id,
                    tenant_id=tenant_id,
                    scope=creation.created_scope or scope,
                    name=creation.name,
                    discard=discard,
                )
            )
            if outcome == "failed" and isinstance(exc, Exception):
                raise discard_error() from exc
        elif not isinstance(exc, refusals):
            _log.warning(
                "create_agent.outcome_unknown",
                agent_name=creation.name,
                error_type=type(exc).__name__,
            )
        raise


async def create_user_agent(
    anthropic: AsyncAnthropic,
    sessionmaker: async_sessionmaker[AsyncSession] | None,
    *,
    tenant_id: uuid.UUID,
    spec: AgentSpec,
    account_id: uuid.UUID,
    public_url: str | None,
    door_names: frozenset[str],
    creator_account_id: uuid.UUID | None,
    taken_message: str,
) -> ResourceOutcome:
    """Create a user-owned agent; refuse a name in use; the person who created it owns it.

    Names are tenant-wide identity (reconcile dedup and the resolver key on
    tenant and name only), so any existing agent with the name refuses it,
    with `AgentNameCollision(taken_message)`; so does another agent's reader
    variant name (`AgentNameReserved`). With a database, the check and create run
    under the name lock. The create refuses a name another agent took meanwhile.
    `account_id` is the workspace account for the record write and cleanup.
    `creator_account_id` names the owner.
    `managed=False`: a seeded-looking agent would be swept by the next defaults
    apply because it is not in the seeded spec list.
    """
    async with agent_creation(
        anthropic,
        sessionmaker,
        tenant_id=tenant_id,
        name=spec.name,
        scope=owned_scope(tenant_id, account_id),
        discard_error=lambda: AgentDiscardFailedError(spec.name),
    ) as (creation, records):
        if await find_agents_by_daimon_tag(
            anthropic, tenant_id=tenant_id, name=spec.name, records=records
        ):
            raise AgentNameCollision(taken_message)
        await refuse_reader_name_in_tenant(
            anthropic, tenant_id=tenant_id, name=spec.name, records=records
        )
        try:
            outcome = await reconcile_agent(
                anthropic,
                spec,
                tenant_id=tenant_id,
                dry_run=False,
                account_id=account_id,
                public_url=public_url,
                door_names=door_names,
                managed=False,
                create_only=True,
                sessions=records,
                on_provider_create=creation.remember,
            )
        except AgentNameTaken as exc:
            raise AgentNameCollision(taken_message) from exc
        if outcome.action == Action.CREATED and outcome.anthropic_id is not None:
            creation.remember(outcome.anthropic_id)
            if records is not None and creator_account_id is not None:
                await record_agent_creator(
                    records,
                    tenant_id=tenant_id,
                    agent_id=derive_agent_uuid(
                        tenant_id=tenant_id, ma_agent_id=outcome.anthropic_id
                    ),
                    account_id=creator_account_id,
                )
    return outcome


async def create_blank_agent(
    anthropic: AsyncAnthropic,
    *,
    tenant_id: uuid.UUID,
    name: str,
    system: str | None,
    model: str,
    account_id: uuid.UUID,
    public_url: str | None,
    sessionmaker: async_sessionmaker[AsyncSession] | None = None,
    creator_account_id: uuid.UUID | None = None,
) -> ResourceOutcome:
    """Create an unrouted, user-owned agent from a panel's New agent form.

    The person who pressed New agent (`creator_account_id`) owns it.
    """
    try:
        spec = AgentSpec.model_validate({"name": name, "model": model, "system": system})
    except ValidationError as err:
        raise DaimonError(f"Spec validation failed: {err}") from err
    return await create_user_agent(
        anthropic,
        sessionmaker,
        tenant_id=tenant_id,
        spec=spec,
        account_id=account_id,
        public_url=public_url,
        door_names=frozenset(),
        creator_account_id=creator_account_id,
        taken_message=f"There is already an agent named {name} here. Pick a different name.",
    )


async def strip_credentialed_mcp_servers(
    *,
    sessionmaker: async_sessionmaker[AsyncSession],
    tenant_id: uuid.UUID,
    source_agent_uuid: uuid.UUID,
    mcp_servers: list[dict[str, object]] | None,
    tools: list[dict[str, object]] | None,
) -> tuple[list[dict[str, object]] | None, list[dict[str, object]] | None]:
    """The source's MCP servers and tools minus every server backed by a stored token.

    A fork starts with no credentials: no GitHub credential, no repo binding
    or recorded proof of repo access, and no agent-wide MCP token. Copying
    them made every fork an independent holder of the source's access, with
    no pin and no routing of its own, so one fork was enough to take another
    project's repo and connectors out of the channels they serve, and to keep
    them after the source was revoked. Whoever needs the copy to reach a repo
    or a connector attaches its own credential.

    A server whose token lives in ``agent_mcp_credentials`` would fail every
    turn's MCP init on a fork without that token, so it is dropped together
    with its ``mcp_toolset`` entries. Servers with no stored token (anonymous
    ones, and sign-in servers whose grants live in per-person vaults keyed by
    the source agent) carry no secret and are kept.
    """
    async with sessionmaker() as session:
        credentials = await mcp_credentials_store.list_credentials(
            session, tenant_id=tenant_id, agent_id=source_agent_uuid
        )
    credentialed_urls = {canonical_mcp_url(row.mcp_server_url) for row in credentials}
    if not credentialed_urls or mcp_servers is None:
        return mcp_servers, tools
    dropped = {
        str(server.get("name"))
        for server in mcp_servers
        if canonical_mcp_url(str(server.get("url") or "")) in credentialed_urls
    }
    if not dropped:
        return mcp_servers, tools
    _log.info(
        "agent_lifecycle.fork_dropped_credentialed_mcp_servers",
        source_agent_id=str(source_agent_uuid),
        count=len(dropped),
    )
    kept_servers = [server for server in mcp_servers if server.get("name") not in dropped]
    kept_tools = (
        None
        if tools is None
        else [
            tool
            for tool in tools
            if not (tool.get("type") == "mcp_toolset" and tool.get("mcp_server_name") in dropped)
        ]
    )
    return kept_servers, kept_tools


async def archive_memory_store_best_effort(
    *,
    anthropic: AsyncAnthropic,
    sessionmaker: async_sessionmaker[AsyncSession],
    tenant_id: uuid.UUID,
    agent_id: uuid.UUID,
    log_context: dict[str, object],
) -> None:
    """Archive the agent's memory store, degrading best-effort on failure.

    Callers invoke this after the MA agent itself has already been archived
    and the retry path is dead (archived agents are filtered from lookup),
    so a transient memory-store archive failure must not strand the delete
    flow in a failed state — mirrors the mount-side degrade policy in
    `memory_resource.py`. Catches ONLY `anthropic.APIError` and a missing
    Anthropic key (a Daimon-owned agent has no Managed Agents store); any
    other exception propagates.
    """
    try:
        await archive_memory_store_for_agent(
            anthropic,
            sessionmaker,
            tenant_id=tenant_id,
            agent_id=agent_id,
        )
    except (anthropic_errors.APIError, AnthropicDisabled) as error:
        # Best-effort degrade: the caller's own delete flow has already
        # committed (e.g. the MA agent is archived and the retry path is
        # dead), so a transient memory-store archive failure must not
        # strand it in a failed state — mirrors the mount-side policy in
        # memory_resource.py.
        _log.warning(
            "agent_lifecycle.memory_store_archive_failed",
            **log_context,
            causes=backend_refusal_causes(error),
        )


class AgentArchiveChanged(UserFacingError):
    def __init__(self) -> None:
        super().__init__("The agent changed. Find it by its current name and try again.")


async def archive_sealed_refusal(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    name: str,
    agent: BetaManagedAgentsAgent,
    subject: Subject,
) -> str | None:
    """Why `subject` may not archive `agent`, or None when it may.

    Archiving can clear channel picks of the agent's own names. A private channel
    that picks it changes only from inside, so the archive is refused before any write.
    """
    channels = await list_channels_picking_agent(
        session, tenant_id=tenant_id, agent_names=own_agent_names(name, agent)
    )
    return await sealed_pick_refusal(
        session,
        tenant_id=tenant_id,
        channels=channels,
        subject=subject,
        picks=f"{name} as its agent",
        change="its agent",
    )


async def archive_agent_and_cleanup(
    client: AsyncAnthropic,
    sessionmaker: async_sessionmaker[AsyncSession],
    *,
    tenant_id: uuid.UUID,
    name: str,
    agent: BetaManagedAgentsAgent,
    scope: Scope,
) -> None:
    """Archive an authorized agent, release its names and revoke its keys."""
    names = own_agent_names(name, agent)
    async with agent_name_lock(
        sessionmaker, tenant_id=tenant_id, name=name, aliases=names
    ) as session:
        records = await agent_records_in_transaction(session)
        active = await list_agents_by_tenant(client, tenant_id=tenant_id, records=records)
        live = next((other for other in active if other.id == agent.id), None)
        if live is None or not set(own_agent_names("", live)).issubset(names):
            raise AgentArchiveChanged()
        used = {
            alias
            for other in active
            if other.id != agent.id
            for alias in own_agent_names("", other)
        }
        await archive_agent(client, live.id, scope=scope, records=records)
        await _forget_archived_agent(
            session,
            tenant_id=tenant_id,
            names=tuple(alias for alias in names if alias not in used),
            agent=live,
            keep_avatars=frozenset(map(normalize_agent_name, used)),
        )

    # Memory bindings use the archived UUID and can be retired after name reuse.
    await archive_memory_store_best_effort(
        anthropic=client,
        sessionmaker=sessionmaker,
        tenant_id=tenant_id,
        agent_id=derive_agent_uuid(tenant_id=tenant_id, ma_agent_id=agent.id),
        log_context={"tenant_id": str(tenant_id), "agent_name": name, "ma_agent_id": agent.id},
    )


async def _forget_archived_agent(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    names: tuple[str, ...],
    agent: BetaManagedAgentsAgent,
    keep_avatars: frozenset[str],
) -> None:
    if names:
        try:
            async with session.begin_nested():
                await lock_policy_writes_exclusive_retrying(session, tenant_id=tenant_id)
                await lock_access_policy(session, tenant_id=tenant_id)
                policy = await load_access_policy(session, tenant_id=tenant_id)
                updated = without_agent_rules(policy, names)
                if updated != policy:
                    await set_access_policy(session, tenant_id=tenant_id, policy=updated)
        except (AccessPolicyUnreadable, PolicyBusyError):
            _log.warning(
                "agent_lifecycle.agent_rule_kept",
                tenant_id=str(tenant_id),
                agent_names=names,
                ma_agent_id=agent.id,
                exc_info=True,
            )
    await _clear_references(
        session, tenant_id=tenant_id, names=names, agent=agent, keep_avatars=keep_avatars
    )


async def _clear_references(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    names: tuple[str, ...],
    agent: BetaManagedAgentsAgent,
    keep_avatars: frozenset[str],
) -> None:
    for each in names:
        await clear_agent_references(
            session,
            tenant_id=tenant_id,
            agent_name=each,
            keep_avatar=normalize_agent_name(each) in keep_avatars,
        )
    # No agents table to cascade from: drop the rows keyed by the agent's id.
    agent_uuid = derive_agent_uuid(tenant_id=tenant_id, ma_agent_id=agent.id)
    await connector_tokens.delete_connector_tokens_for_agent(session, agent_id=agent_uuid)
    await thread_models.delete_consents_for_agent(session, agent_id=agent_uuid)
    await host_call_cards.delete_for_agent(session, agent_id=agent_uuid)
    # Its coding keys would still act as it: an agent no lookup finds has no rule to hold it.
    await mcp_tokens.revoke_agent_tokens(
        session, tenant_id=tenant_id, agent_id=agent_uuid, now=datetime.now(UTC)
    )
    # A shared thread's copy of the agent has no account to cascade from either.
    await neutral_catalog.delete_shared_agent_copies(
        session, tenant_id=tenant_id, agent_id=agent_uuid
    )
