"""Idempotent per-agent MA vault bootstrap for the daimon-mcp credential.

One vault per agent, named `daimon-mcp:<account_uuid>:<agent_uuid>`. Cold path
creates vault + single static_bearer credential pointing at `public_url`.
Warm path returns the oldest existing vault with the matching display name
(MA enforces no uniqueness — verified against the live MA API).

The get-or-create critical section (list-then-create) is serialized per
(account_id, agent_id) via a blocking `pg_advisory_xact_lock` — MA has no
server-side uniqueness constraint on `display_name`, so two concurrent
callers racing the empty-list check would otherwise each create a vault.

Shell function; injects `AsyncAnthropic` and `now`. No global state, no
adapter imports. Called from `daimon.core.sessions.create_session`
conditionally when `settings.mcp.public_url` is set.
"""

from __future__ import annotations

import datetime as dt
import uuid
from collections.abc import AsyncIterator, Callable, Collection, Iterable, Mapping, Sequence
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any, Final

import structlog
from anthropic import AsyncAnthropic
from anthropic.types.beta import BetaManagedAgentsVault
from anthropic.types.beta.vaults.beta_managed_agents_credential import (
    BetaManagedAgentsCredential,
)
from anthropic.types.beta.vaults.beta_managed_agents_environment_variable_auth_response import (
    BetaManagedAgentsEnvironmentVariableAuthResponse,
)
from daimon.core.connector_relay import relay_url as connector_url
from daimon.core.db import allow_provider_lock_wait
from daimon.core.lead_intake_execution import (
    EXECUTION_METADATA_KEYS,
    WorkflowExecution,
    current_intake_execution,
    execution_from_metadata,
    execution_metadata,
)
from daimon.core.mcp_auth import (
    CHAT_TOKEN_REFRESH_MARGIN,
    DoorTokenFacts,
    IssuedDoorToken,
    SessionCredential,
    chat_token_label,
    mint_chat_mcp_token,
    mint_door_mcp_token,
    read_door_token_row,
    receiver_session_token_label,
)
from daimon.core.mcp_hold import hold_from_metadata, hold_metadata_value, hold_vault_suffix
from daimon.core.mcp_identity import RelayBinding, SessionKind, parse_session_kind
from daimon.core.mcp_server_url import (
    GITHUB_COPILOT_MCP_URL as GITHUB_COPILOT_MCP_URL,  # re-exported: callers import it here
)
from daimon.core.mcp_server_url import (
    canonical_mcp_url,
    is_session_mcp_url,
    same_mcp_url,
    same_receiver_endpoint,
    session_mcp_url,
)
from daimon.core.mux_compat import (
    archive_vault,
    create_credential,
    create_vault,
    delete_credential,
    list_credentials,
    list_vaults,
    retrieve_vault,
    store_credential,
    update_credential,
)
from daimon.core.session_exit import preserving
from daimon.core.session_seal import format_seal_ids, seal_ids_from_value
from daimon.core.stores.accounts import account_exists, get_account_with_tenant
from daimon.core.stores.github_router_sessions import (
    GITHUB_ROUTER_SESSION_TTL as GITHUB_ROUTER_SESSION_TTL,  # re-exported for callers here
)
from daimon.core.stores.mcp_tokens import get_mcp_token, revoke_mcp_token
from daimon.core.turn_hold import TurnHold
from mux.contracts.ids import Scope
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

if TYPE_CHECKING:
    from daimon.core.config import Settings

log = structlog.get_logger(__name__)

# Namespace prefix for the pg_advisory_xact_lock key — keeps this subsystem's
# lock keys distinct from any other advisory-lock user in the same database.
LOCK_NAMESPACE = "mcp_vault"

# A shared thread's vault: `daimon-shared:<shared_owner>:<agent_uuid>`. Its own
# prefix keeps it out of everything that walks `daimon-mcp:` vaults (the orphan
# janitor, the credential sweep, `ensure_agent_mcp_vault`), none of which knows
# a shared owner is never an account.
SHARED_VAULT_PREFIX = "daimon-shared:"


def shared_vault_name(owner: uuid.UUID, agent_id: uuid.UUID) -> str:
    return f"{SHARED_VAULT_PREFIX}{owner}:{agent_id}"


#: Credential metadata key that records the hold a held credential was minted with.
HOLD_METADATA_KEY = "daimon_chat_hold"
#: Credential metadata key that records the seals a credential signs (`SEAL_CLAIM`).
SEAL_METADATA_KEY = "daimon_chat_seals"
DOOR_METADATA_KEY: Final = "daimon_door"
_SESSION_RECEIVER = "daimon_receiver_name"
_MANAGED_CHAT_METADATA: Final = frozenset(
    {
        "daimon_chat_context",
        HOLD_METADATA_KEY,
        SEAL_METADATA_KEY,
        "daimon_chat_session",
        "daimon_session_kind",
        _SESSION_RECEIVER,
        *EXECUTION_METADATA_KEYS,
    }
)
_DOOR_NAME_KEY: Final = "daimon_door_name"
_DOOR_DIGEST_KEY: Final = "daimon_door_digest"
_DOOR_URL_KEY: Final = "daimon_door_local_url"
_DOOR_METADATA_KEYS: Final = frozenset(
    {DOOR_METADATA_KEY, _DOOR_NAME_KEY, _DOOR_DIGEST_KEY, _DOOR_URL_KEY}
)
#: Marks a session's signed-identity relay credential; the binding keys follow it.
RELAY_METADATA_KEY = "daimon_chat_relay"
RELAY_AGENT_NAME_METADATA_KEY = "daimon_relay_agent_name"
RELAY_SESSION_METADATA_KEY = "daimon_relay_session"
RELAY_ROUTINE_METADATA_KEY = "daimon_relay_routine"
RELAY_OWNER_METADATA_KEY = "daimon_relay_owner"
RELAY_DESTINATION_METADATA_KEY = "daimon_relay_destination"
RELAY_GRANT_METADATA_KEY = "daimon_relay_grant"
RELAY_AGENT_CHAT_METADATA_KEY = "daimon_relay_agent_chat"
RELAY_CHAT_GRANT_METADATA_KEY = "daimon_relay_chat_grant"
#: A DM routine's fire, its routine's revision and the owner's DM (`RelayBinding`).
RELAY_EXECUTION_METADATA_KEY = "daimon_relay_execution"
RELAY_REVISION_METADATA_KEY = "daimon_relay_revision"
RELAY_DM_CHANNEL_METADATA_KEY = "daimon_relay_dm_channel"
RELAY_WORKFLOW_RUN_METADATA_KEY = "daimon_relay_workflow_run"
#: Display-name prefix of a session's own relay vault.
RELAY_VAULT_PREFIX = "daimon-relay:"
#: The longest Daimon's own read of a signed server's tool list may use its credential,
#: which is revoked as soon as the read ends (`relay_read_token`).
RELAY_READ_TTL = dt.timedelta(seconds=30)


async def _find_vault_by_name(
    client: AsyncAnthropic,
    *,
    display_name: str,
    scope: Scope | None = None,
) -> BetaManagedAgentsVault | None:
    """Return the oldest vault whose ``display_name`` matches, or ``None``.

    MA enforces no uniqueness on ``display_name`` — verified against the live
    MA API — so more than one vault can share a name; the oldest is always
    the canonical one (shared list-then-filter logic for both callers below).
    """
    scope = scope or Scope.legacy_host_authorized(
        call_site="daimon.core.mcp_vault:_find_vault_by_name"
    )
    matching = [v async for v in list_vaults(client, scope=scope) if v.display_name == display_name]
    if not matching:
        return None
    return min(matching, key=lambda v: v.created_at)


async def _lock_vault_namespace(
    session: AsyncSession,
    *,
    account_id: uuid.UUID,
    agent_id: uuid.UUID,
) -> None:
    """Acquire the blocking, transaction-scoped advisory lock for this
    (account_id, agent_id)'s vault get-or-create critical section.

    Blocking, not try-lock: the second concurrent caller must WAIT for the
    first to finish creating the vault, then proceed to see it on its own
    (post-lock) list call — a non-blocking try-lock would let the loser
    proceed with no vault_id, which is worse than the race it replaces.
    Hashed inside Postgres (``hashtextextended``), never with Python's
    ``hash()`` (PYTHONHASHSEED-salted, unstable across processes).
    """
    lock_key = f"{LOCK_NAMESPACE}:{account_id}:{agent_id}"
    await allow_provider_lock_wait(session)
    await session.execute(
        text("SELECT pg_advisory_xact_lock(hashtextextended(:key, 0))"),
        {"key": lock_key},
    )


async def lock_agent_vault(
    session: AsyncSession, *, account_id: uuid.UUID, agent_id: uuid.UUID
) -> None:
    await _lock_vault_namespace(session, account_id=account_id, agent_id=agent_id)


@asynccontextmanager
async def hold_agent_vault_lock(
    session_factory: async_sessionmaker[AsyncSession],
    *,
    account_id: uuid.UUID,
    agent_id: uuid.UUID,
) -> AsyncIterator[AsyncSession]:
    """Hold this (account_id, agent_id)'s vault lock for the body of the block.

    A vault holds one credential per URL, and each writer below lists the
    slot and then writes it, so two of them interleaving can leave the loser
    with a 409 or a 404. Holding one lock makes each read-then-write see the
    other's finished result. The writers that hold it:

    - ``ensure_agent_mcp_vault`` (the daimon-mcp JWT at ``public_url``) and
      ``add_external_mcp_credential`` (a person's pasted token) take it
      themselves;
    - ``ensure_shared_mcp_vault`` (a shared thread's vault, keyed on its
      synthetic owner) takes it itself;
    - the OAuth grant (``complete_mcp_oauth_flow`` around
      ``put_mcp_oauth_credential``), the mirror of the agent's shared tokens
      (``create_session`` and ``sync_agent_mcp_credentials`` around
      ``mirror_credentials_into_vault``, and the shared vault's prune and
      mirror in ``sync_shared_mcp_credentials`` and
      ``resync_mounted_shared_vault``) and the Copilot PAT
      (``create_session`` around ``add_github_copilot_credential``) take it
      through this block.

    Two vault writers do not hold it. Neither can take a URL from a person's
    grant or the mirror:

    - ``set_repo_binding`` / ``clear_repo_binding`` (MCP self-edit) create
      a fresh credential at the ``https://github.com`` placeholder and delete
      only the ids their binding row recorded. They never list and replace
      a slot, and the placeholder is no MCP server's URL, so neither a grant
      nor the mirror writes it.
    - The operator's ``daimon mcp sweep-credentials`` deletes and recreates
      the JWT at ``public_url``. A turn's ``ensure_agent_mcp_vault`` landing
      between those two calls recreates the JWT itself (without ``is_admin``,
      which is what the sweep wants). The sweep's own create is then a 409
      and it stops, and re-running it is safe. A session that starts inside
      that gap can also start without the JWT. This is a known gap, accepted
      because the sweep is a manual, one-off backfill.

    Never call ``ensure_agent_mcp_vault`` or ``add_external_mcp_credential``
    inside the block: they take this lock on another connection and would
    wait on it forever.
    """
    async with session_factory() as session, session.begin():
        await _lock_vault_namespace(session, account_id=account_id, agent_id=agent_id)
        # The holder may read through the lock's own transaction instead of
        # checking out another pooled connection.
        yield session


async def chat_mcp_credential(
    session: AsyncSession,
    *,
    account_id: uuid.UUID,
    agent_id: uuid.UUID,
    jwt_secret: bytes,
    public_url: str,
    now: dt.datetime,
    slack_turn_context_id: uuid.UUID | None = None,
    chat_session_id: str | None = None,
    session_kind: SessionKind | None = None,
    receiver_name: str | None = None,
    routine_execution: tuple[uuid.UUID, uuid.UUID] | None = None,
    hold: TurnHold | None = None,
    relay: RelayBinding | None = None,
    seal_ids: Collection[str] = (),
) -> dict[str, Any]:
    """Build one vault payload and register its individually revocable JWT.

    A ``hold`` or ``relay`` binding, or the ``seal_ids`` of an unattended run that
    reads inside its room, is signed into the JWT and recorded in the
    credential's metadata, where a refresh finds it again.
    """
    execution = (routine_execution or current_intake_execution.get()) if chat_session_id else None
    token, jti, expires_at = await mint_chat_mcp_token(
        session,
        account_id=account_id,
        agent_id=agent_id,
        secret=jwt_secret,
        now=now,
        slack_turn_context_id=slack_turn_context_id,
        chat_session_id=chat_session_id,
        session_kind=session_kind,
        receiver_name=receiver_name,
        routine_execution=execution,
        hold=hold,
        relay=relay,
        seal_ids=seal_ids,
    )
    metadata = {
        "daimon_chat_identity": str(agent_id),
        "daimon_chat_jti": str(jti),
        "daimon_chat_expires_at": expires_at.isoformat(),
    }
    if execution is not None:
        metadata.update(execution_metadata(execution))
    if receiver_name is not None:
        metadata[_SESSION_RECEIVER] = receiver_name
    if chat_session_id is not None:
        metadata["daimon_chat_session"] = chat_session_id
        if session_kind is not None:
            metadata["daimon_session_kind"] = session_kind

    if slack_turn_context_id is not None:
        metadata["daimon_chat_context"] = str(slack_turn_context_id)
    if hold is not None:
        metadata[HOLD_METADATA_KEY] = hold_metadata_value(hold)
    if seal_ids:
        metadata[SEAL_METADATA_KEY] = format_seal_ids(seal_ids)
    if relay is not None:
        metadata[RELAY_METADATA_KEY] = "true"
        metadata[RELAY_AGENT_NAME_METADATA_KEY] = relay.agent_name
        if relay.session_key is not None:
            metadata[RELAY_SESSION_METADATA_KEY] = str(relay.session_key)
        if relay.routine_id is not None:
            metadata[RELAY_ROUTINE_METADATA_KEY] = str(relay.routine_id)
        if relay.owner is not None:
            metadata[RELAY_OWNER_METADATA_KEY] = relay.owner
        if relay.destination is not None:
            metadata[RELAY_DESTINATION_METADATA_KEY] = relay.destination
        if relay.grant is not None:
            metadata[RELAY_GRANT_METADATA_KEY] = relay.grant
        if relay.agent_chat is not None:
            metadata[RELAY_AGENT_CHAT_METADATA_KEY] = relay.agent_chat
        if relay.chat_grant is not None:
            metadata[RELAY_CHAT_GRANT_METADATA_KEY] = relay.chat_grant
        if relay.execution is not None:
            metadata[RELAY_EXECUTION_METADATA_KEY] = str(relay.execution)
        if relay.revision is not None:
            metadata[RELAY_REVISION_METADATA_KEY] = relay.revision
        if relay.dm_channel is not None:
            metadata[RELAY_DM_CHANNEL_METADATA_KEY] = relay.dm_channel
        if relay.workflow_run_id is not None:
            metadata[RELAY_WORKFLOW_RUN_METADATA_KEY] = str(relay.workflow_run_id)
    return {
        "metadata": metadata,
        "auth": {"type": "static_bearer", "mcp_server_url": public_url, "token": token},
    }


async def _refresh_chat_credential_locked(
    client: AsyncAnthropic,
    *,
    session: AsyncSession,
    vault_id: str,
    account_id: uuid.UUID,
    agent_id: uuid.UUID,
    jwt_secret: bytes,
    public_url: str,
    now: dt.datetime,
    scope: Scope,
    slack_turn_context_id: uuid.UUID | None = None,
    chat_session_id: str | None = None,
    session_kind: SessionKind | None = None,
    routine_execution: tuple[uuid.UUID, uuid.UUID] | None = None,
    hold: TurnHold | None = None,
    seal_ids: Collection[str] = (),
    preserve_context: bool = False,
    registered_payload: dict[str, Any] | None = None,
    create_missing: bool = True,
    receiver_urls: Sequence[str] = (),
    receiver_name: str | None = None,
    add_primary: bool = False,
) -> None:
    execution = (routine_execution or current_intake_execution.get()) if chat_session_id else None
    target = None
    metadata: dict[str, str] = {}
    fresh = False
    aliases: dict[str, BetaManagedAgentsCredential] = {}
    previous_receivers: list[dict[str, str]] = []
    async for cred in list_credentials(client, vault_id, scope=scope):
        if _receiver_marked(cred) or isinstance(
            cred.auth, BetaManagedAgentsEnvironmentVariableAuthResponse
        ):
            continue
        if (
            add_primary
            and (saved := cred.metadata or {}).get(_SESSION_RECEIVER)
            and saved.get("daimon_chat_session") == chat_session_id
            and saved.get("daimon_chat_identity") == str(agent_id)
        ):
            previous_receivers.append(saved)
        alias = next(
            (url for url in receiver_urls if same_server_url(cred.auth.mcp_server_url, url)),
            None,
        )
        if alias is not None:
            if cred.auth.type != "static_bearer" or alias in aliases:
                raise ValueError("receiver credential slot collision")
            aliases[alias] = cred
            continue
        if target is not None:
            continue
        if not same_server_url(cred.auth.mcp_server_url, public_url):
            if not (preserve_context and is_session_mcp_url(cred.auth.mcp_server_url, public_url)):
                continue
            public_url = cred.auth.mcp_server_url
        if cred.auth.type != "static_bearer":
            if receiver_name is not None or add_primary or receiver_urls:
                raise ValueError("receiver credential slot collision")
            return  # A person's OAuth credential retains its slot and authority.
        metadata = cred.metadata or {}
        if (receiver_name is not None or add_primary) and (
            metadata.get("daimon_chat_session") != chat_session_id
            or metadata.get("daimon_chat_identity") != str(agent_id)
        ):
            raise ValueError("receiver credential slot is owned by another grant")
        if preserve_context:
            chat_session_id = metadata.get("daimon_chat_session")
            session_kind = parse_session_kind(metadata.get("daimon_session_kind"))
        if chat_session_id and (saved_execution := execution_from_metadata(metadata)):
            if execution is not None and (
                execution != saved_execution
                or isinstance(execution, WorkflowExecution)
                != isinstance(saved_execution, WorkflowExecution)
            ):
                raise ValueError("routine_execution_grant_mismatch")
            execution = saved_execution
        if chat_session_id is None:
            execution = None
        if preserve_context and metadata.get("daimon_chat_context") is not None:
            slack_turn_context_id = uuid.UUID(metadata["daimon_chat_context"])
        if preserve_context and metadata.get(HOLD_METADATA_KEY) is not None:
            # A mounted vault keeps the hold it was minted with; a refresh never
            # widens or drops it. A turn that names its hold (`hold`) wins: a
            # credential minted without it is re-minted with it, never kept.
            hold = hold or hold_from_metadata(metadata[HOLD_METADATA_KEY])
        if preserve_context and metadata.get(SEAL_METADATA_KEY) is not None:
            # Likewise its seals: a refresh never drops them.
            seal_ids = frozenset(seal_ids) | seal_ids_from_value(metadata[SEAL_METADATA_KEY])
        raw_jti = metadata.get("daimon_chat_jti")
        try:
            jti = uuid.UUID(raw_jti) if isinstance(raw_jti, str) else None
        except ValueError:
            jti = None
        row = None if jti is None else await get_mcp_token(session, jti=jti)
        identity = await get_account_with_tenant(session, account_id=account_id)
        if (
            identity is not None
            and metadata.get("daimon_routine_execution")
            == (str(execution[1]) if execution else None)
            and row is not None
            and row.kind == "agent"
            and row.label
            == (
                chat_token_label(row.jti, held=hold is not None)
                if receiver_name is None
                else receiver_session_token_label(row.jti, held=hold is not None)
            )
            and row.account_id == account_id
            and row.tenant_id == identity.tenant_id
            and row.agent_id == str(agent_id)
            and row.revoked_at is None
            and row.expires_at is not None
            and row.expires_at > now + CHAT_TOKEN_REFRESH_MARGIN
            and metadata.get("daimon_chat_identity") == str(agent_id)
            and metadata.get("daimon_chat_session") == chat_session_id
            and metadata.get("daimon_session_kind") == session_kind
            and metadata.get(_SESSION_RECEIVER) == receiver_name
            and metadata.get("daimon_chat_context")
            == (None if slack_turn_context_id is None else str(slack_turn_context_id))
            and metadata.get(HOLD_METADATA_KEY)
            == (None if hold is None else hold_metadata_value(hold))
            and metadata.get(SEAL_METADATA_KEY) == (format_seal_ids(seal_ids) if seal_ids else None)
            and (row.platform, row.channel_id)
            == ((None, None) if hold is None else (hold.platform, hold.channel_id))
        ):
            if not receiver_urls:
                return
            fresh = True
        target = cred
        if not receiver_urls:
            break

    if receiver_urls:
        if (target is None and not add_primary) or chat_session_id is None:
            raise ValueError("receiver URLs require a session credential")
        if any(
            (alias.metadata or {}).get("daimon_chat_identity") != str(agent_id)
            or (alias.metadata or {}).get("daimon_chat_session") != chat_session_id
            for alias in aliases.values()
        ):
            raise ValueError("receiver credential slot is owned by another grant")
        if (
            fresh
            and len(aliases) == len(receiver_urls)
            and all(alias.metadata == metadata for alias in aliases.values())
        ):
            return
    if target is None and not create_missing:
        return
    if target is None and add_primary:
        # A session gains its management toolset in place. Keep the restrictions
        # it already carries even when none of its old receivers is still attached.
        if not previous_receivers:
            raise ValueError("missing receiver credential context")
        for saved in previous_receivers:
            session_kind = session_kind or parse_session_kind(saved.get("daimon_session_kind"))
            if (saved_hold := saved.get(HOLD_METADATA_KEY)) is not None:
                hold = hold or hold_from_metadata(saved_hold)
            if (saved_seals := saved.get(SEAL_METADATA_KEY)) is not None:
                seal_ids = frozenset(seal_ids) | seal_ids_from_value(saved_seals)
    if registered_payload is None:
        payload = await chat_mcp_credential(
            session,
            account_id=account_id,
            agent_id=agent_id,
            jwt_secret=jwt_secret,
            public_url=public_url,
            now=now,
            slack_turn_context_id=slack_turn_context_id,
            chat_session_id=chat_session_id,
            session_kind=session_kind,
            receiver_name=receiver_name,
            routine_execution=execution,
            hold=hold,
            seal_ids=seal_ids,
        )
        # A running session can observe the provider write before its response
        # returns. Commit first, then re-lock and re-read so another refresh or
        # OAuth replacement wins safely. No second pooled connection is held.
        await session.commit()
        await _lock_vault_namespace(session, account_id=account_id, agent_id=agent_id)
        await _refresh_chat_credential_locked(
            client,
            session=session,
            vault_id=vault_id,
            account_id=account_id,
            agent_id=agent_id,
            jwt_secret=jwt_secret,
            public_url=public_url,
            now=now,
            scope=scope,
            slack_turn_context_id=slack_turn_context_id,
            chat_session_id=chat_session_id,
            session_kind=session_kind,
            routine_execution=execution,
            hold=hold,
            seal_ids=seal_ids,
            registered_payload=payload,
            create_missing=create_missing,
            receiver_urls=receiver_urls,
            receiver_name=receiver_name,
            add_primary=add_primary,
        )
        return

    if target is None:
        await store_credential(client, vault_id, registered_payload, scope=scope)
    else:
        registered_payload["metadata"] = {
            **{key: value for key, value in metadata.items() if key not in _MANAGED_CHAT_METADATA},
            **registered_payload["metadata"],
        }
    # Update in place: no empty slot and no cross-thread delete/recreate race.
    auth = {
        key: value for key, value in registered_payload["auth"].items() if key != "mcp_server_url"
    }
    payload_metadata = registered_payload["metadata"]

    # Anthropic merges metadata patches. Explicit nulls clear old managed keys.
    def update_for(credential: BetaManagedAgentsCredential) -> dict[str, Any]:
        existing_keys = (credential.metadata or {}).keys()
        removed = (_MANAGED_CHAT_METADATA & existing_keys) - payload_metadata.keys()
        return {
            **registered_payload,
            "auth": auth,
            "metadata": {**dict.fromkeys(removed), **payload_metadata},
        }

    if target is not None:
        await update_credential(client, vault_id, target.id, update_for(target), scope=scope)
    for url in receiver_urls:
        if (alias := aliases.get(url)) is None:
            await store_credential(
                client,
                vault_id,
                {
                    **registered_payload,
                    "auth": {**registered_payload["auth"], "mcp_server_url": url},
                },
                scope=scope,
            )
        else:
            await update_credential(client, vault_id, alias.id, update_for(alias), scope=scope)


async def refresh_agent_mcp_vault(
    client: AsyncAnthropic,
    *,
    vault_id: str,
    account_id: uuid.UUID,
    agent_id: uuid.UUID,
    jwt_secret: bytes,
    public_url: str,
    now: dt.datetime,
    session_factory: async_sessionmaker[AsyncSession],
    scope: Scope,
    hold: TurnHold | None = None,
    seal_ids: Collection[str] = (),
    receiver_session_urls: Sequence[str] = (),
) -> None:
    """Refresh the vault already mounted by a reused ordinary chat session."""
    async with session_factory() as session:
        await _lock_vault_namespace(session, account_id=account_id, agent_id=agent_id)
        await _refresh_chat_credential_locked(
            client,
            session=session,
            vault_id=vault_id,
            account_id=account_id,
            agent_id=agent_id,
            jwt_secret=jwt_secret,
            public_url=public_url,
            now=now,
            scope=scope,
            hold=hold,
            seal_ids=seal_ids,
            preserve_context=True,
            create_missing=False,
            receiver_urls=receiver_session_urls,
        )

        await session.commit()


async def refresh_restricted_receiver_credentials(
    client: AsyncAnthropic,
    *,
    vault_id: str,
    account_id: uuid.UUID,
    agent_id: uuid.UUID,
    jwt_secret: bytes,
    public_url: str,
    grant: str,
    receivers: Mapping[str, str],
    now: dt.datetime,
    session_factory: async_sessionmaker[AsyncSession],
    scope: Scope,
    session_kind: SessionKind | None = None,
    hold: TurnHold | None = None,
    seal_ids: Collection[str] = (),
) -> None:
    """Keep each receiver's own credential in its existing slot."""
    async with session_factory() as session:
        await _lock_vault_namespace(session, account_id=account_id, agent_id=agent_id)
        for name, url in receivers.items():
            if url != connector_url(public_url, name):
                raise ValueError("invalid session receiver address")
            await _refresh_chat_credential_locked(
                client,
                session=session,
                vault_id=vault_id,
                account_id=account_id,
                agent_id=agent_id,
                jwt_secret=jwt_secret,
                public_url=url,
                now=now,
                scope=scope,
                chat_session_id=grant,
                session_kind=session_kind,
                hold=hold,
                seal_ids=seal_ids,
                preserve_context=True,
                receiver_name=name,
            )
        await session.commit()


async def promote_receiver_session_credentials(
    client: AsyncAnthropic,
    *,
    vault_id: str,
    account_id: uuid.UUID,
    agent_id: uuid.UUID,
    jwt_secret: bytes,
    public_url: str,
    grant: str,
    receivers: Mapping[str, str],
    now: dt.datetime,
    session_factory: async_sessionmaker[AsyncSession],
    scope: Scope,
    hold: TurnHold | None,
) -> None:
    """Issue a management credential once an update installed Daimon's toolset."""
    if any(url != connector_url(public_url, name) for name, url in receivers.items()):
        raise ValueError("invalid session receiver address")
    async with session_factory() as session:
        await _lock_vault_namespace(session, account_id=account_id, agent_id=agent_id)
        await _refresh_chat_credential_locked(
            client,
            session=session,
            vault_id=vault_id,
            account_id=account_id,
            agent_id=agent_id,
            jwt_secret=jwt_secret,
            public_url=session_mcp_url(public_url, grant),
            now=now,
            scope=scope,
            chat_session_id=grant,
            hold=hold,
            preserve_context=True,
            receiver_urls=tuple(receivers.values()),
            add_primary=True,
        )
        await session.commit()


async def refresh_mounted_mcp_vaults(
    client: AsyncAnthropic,
    *,
    vault_ids: Iterable[str],
    account_id: uuid.UUID,
    agent_id: uuid.UUID,
    jwt_secret: bytes,
    public_url: str,
    now: dt.datetime,
    session_factory: async_sessionmaker[AsyncSession],
    scope: Scope,
    relay_urls: Sequence[str] = (),
    hold: TurnHold | None = None,
    agent_chat: str | None = None,
    receiver_vault_id: str | None = None,
    receiver_urls: Sequence[str] = (),
    ordinary_seed: OrdinaryRelaySeed | None = None,
    receiver_session_vault_id: str | None = None,
    receiver_session_urls: Sequence[str] = (),
) -> None:
    """Renew every actually mounted Daimon slot, without creating missing slots.

    With ``relay_urls`` (the agent's signed-identity relays) a mounted relay vault
    is renewed too and gains any of them attached since the session started.
    ``agent_chat`` binds that relay vault to the agent-chat session it is mounted in
    (`refresh_relay_vault`).
    """
    for vault_id in dict.fromkeys(vault_ids):
        await refresh_agent_mcp_vault(
            client,
            vault_id=vault_id,
            account_id=account_id,
            agent_id=agent_id,
            jwt_secret=jwt_secret,
            public_url=public_url,
            now=now,
            session_factory=session_factory,
            scope=scope,
            hold=hold,
            receiver_session_urls=(
                receiver_session_urls if vault_id == receiver_session_vault_id else ()
            ),
        )
        if relay_urls:
            await refresh_relay_vault(
                client,
                vault_id=vault_id,
                account_id=account_id,
                agent_id=agent_id,
                jwt_secret=jwt_secret,
                relay_urls=relay_urls,
                now=now,
                session_factory=session_factory,
                scope=scope,
                agent_chat=agent_chat,
                receiver_urls=receiver_urls if vault_id == receiver_vault_id else (),
                ordinary_seed=ordinary_seed if vault_id == receiver_vault_id else None,
            )


async def _ensure_agent_mcp_vault_locked(
    client: AsyncAnthropic,
    *,
    session: AsyncSession,
    account_id: uuid.UUID,
    agent_id: uuid.UUID,
    jwt_secret: bytes,
    public_url: str,
    now: dt.datetime,
    slack_turn_context_id: uuid.UUID | None = None,
    chat_session_id: str | None = None,
    session_kind: SessionKind | None = None,
    hold: TurnHold | None = None,
    seal_ids: Collection[str] = (),
    scope: Scope,
    initialize: bool = True,
) -> str:
    display_name = f"daimon-mcp:{account_id}:{agent_id}"
    if chat_session_id is not None:
        display_name += f":session:{chat_session_id}"
    if slack_turn_context_id is not None:
        display_name += f":slack-turn:{slack_turn_context_id}"
    if hold is not None:
        display_name += hold_vault_suffix(hold)
    oldest = await _find_vault_by_name(client, display_name=display_name)
    if not initialize:
        vault = oldest or await create_vault(client, display_name, scope=scope)
        return vault.id
    if oldest is not None:
        await _refresh_chat_credential_locked(
            client,
            session=session,
            vault_id=oldest.id,
            account_id=account_id,
            agent_id=agent_id,
            jwt_secret=jwt_secret,
            public_url=public_url,
            now=now,
            scope=scope,
            slack_turn_context_id=slack_turn_context_id,
            chat_session_id=chat_session_id,
            session_kind=session_kind,
            hold=hold,
            seal_ids=seal_ids,
        )
        return oldest.id
    vault = await create_vault(client, display_name, scope=scope)
    payload = await chat_mcp_credential(
        session,
        account_id=account_id,
        agent_id=agent_id,
        jwt_secret=jwt_secret,
        public_url=public_url,
        now=now,
        slack_turn_context_id=slack_turn_context_id,
        chat_session_id=chat_session_id,
        session_kind=session_kind,
        hold=hold,
        seal_ids=seal_ids,
    )
    await store_credential(client, vault.id, payload, scope=scope)
    return vault.id


async def create_relay_vault(
    client: AsyncAnthropic,
    *,
    session_factory: async_sessionmaker[AsyncSession],
    account_id: uuid.UUID,
    agent_id: uuid.UUID,
    jwt_secret: bytes,
    relay_urls: Sequence[str],
    relay: RelayBinding,
    now: dt.datetime,
    scope: Scope,
    slack_turn_context_id: uuid.UUID | None = None,
    hold: TurnHold | None = None,
) -> str:
    """Create one session's own vault for its signed-identity relay URLs.

    Every URL gets the same chat credential, carrying the session's ``relay``
    binding and the hold and Slack context of the session's Daimon credential, so
    it never reaches further than that one. No other session mounts this vault,
    so the relay can tell which session made a request: the caller's shared
    vault would let a routine or a stale session pass as someone's live turn.
    """
    vault = await create_vault(client, f"{RELAY_VAULT_PREFIX}{account_id}:{agent_id}", scope=scope)
    if not relay_urls:
        return vault.id
    try:
        async with session_factory() as session, session.begin():
            payload = await chat_mcp_credential(
                session,
                account_id=account_id,
                agent_id=agent_id,
                jwt_secret=jwt_secret,
                public_url=relay_urls[0],
                now=now,
                slack_turn_context_id=slack_turn_context_id,
                hold=hold,
                relay=relay,
            )
        for url in dict.fromkeys(relay_urls):
            await store_credential(
                client,
                vault.id,
                {**payload, "auth": {**payload["auth"], "mcp_server_url": url}},
                scope=scope,
            )
    except BaseException:
        with preserving(session_factory):
            await archive_vault(client, vault.id, scope=scope)
        raise
    return vault.id


async def archive_relay_vaults(
    client: AsyncAnthropic, vault_ids: Iterable[str], *, scope: Scope
) -> None:
    """Archive the relay vaults among a closed session's mounted vaults.

    `mcp_vault_janitor.archive_idle_relay_vaults` archives any this misses.
    """
    for vault_id in dict.fromkeys(vault_ids):
        vault = await retrieve_vault(client, vault_id, scope=scope)
        if vault.display_name.startswith(RELAY_VAULT_PREFIX) and vault.archived_at is None:
            await archive_vault(client, vault_id, scope=scope)


@dataclass(frozen=True, slots=True)
class DoorVaultView:
    vault_id: str
    credentials: tuple[BetaManagedAgentsCredential, ...] = field(repr=False)


@dataclass(frozen=True, slots=True)
class DoorSlotUpdate:
    vault_id: str
    credential_id: str
    issued: IssuedDoorToken = field(repr=False)


@dataclass(frozen=True, slots=True)
class OrdinaryRelaySeed:
    relay: RelayBinding
    hold: TurnHold | None
    slack_turn_context_id: uuid.UUID | None


def door_metadata(facts: DoorTokenFacts) -> dict[str, str]:
    authority = facts.authority
    registration, relay = authority.registration, authority.relay
    if relay.grant is None or relay.session_key is None:
        raise ValueError("receiver slot requires a personal relay binding")
    metadata = {
        DOOR_METADATA_KEY: "true",
        _DOOR_NAME_KEY: registration.name,
        _DOOR_DIGEST_KEY: registration.digest,
        _DOOR_URL_KEY: registration.local_url,
        "daimon_chat_identity": str(authority.agent_id),
        "daimon_chat_jti": str(facts.jti),
        "daimon_chat_expires_at": facts.expires_at.isoformat(),
        RELAY_AGENT_NAME_METADATA_KEY: relay.agent_name,
        RELAY_SESSION_METADATA_KEY: str(relay.session_key),
        RELAY_GRANT_METADATA_KEY: relay.grant,
    }
    if authority.hold is not None:
        metadata[HOLD_METADATA_KEY] = hold_metadata_value(authority.hold)
    if authority.seal_ids:
        metadata[SEAL_METADATA_KEY] = format_seal_ids(authority.seal_ids)
    return metadata


def _require_door_scope(
    scope: Scope, account_id: uuid.UUID, tenant_id: uuid.UUID | None = None
) -> None:
    if (
        scope.is_platform
        or scope.is_legacy_host_authorized
        or scope.account_id != str(account_id)
        or (tenant_id is not None and scope.tenant_id != str(tenant_id))
    ):
        raise ValueError("receiver vault requires its owner's personal scope")


async def read_door_vault(
    client: AsyncAnthropic,
    *,
    scope: Scope,
    vault_id: str,
    account_id: uuid.UUID,
    agent_id: uuid.UUID,
) -> DoorVaultView:
    _require_door_scope(scope, account_id)
    vault = await retrieve_vault(client, vault_id, scope=scope)
    if (
        vault.id != vault_id
        or vault.archived_at is not None
        or vault.display_name != f"{RELAY_VAULT_PREFIX}{account_id}:{agent_id}"
    ):
        raise ValueError("receiver vault does not match the live owner")
    credentials = tuple(
        [
            credential
            async for credential in list_credentials(
                client, vault_id, scope=scope, require_complete=True
            )
        ]
    )
    return DoorVaultView(vault_id, credentials)


def _matches_door_slot(
    credential: BetaManagedAgentsCredential, *, vault_id: str, expected: DoorTokenFacts
) -> bool:
    return (
        credential.vault_id == vault_id
        and credential.auth.type == "static_bearer"
        and credential.auth.mcp_server_url == expected.authority.registration.local_url
        and credential.metadata == door_metadata(expected)
    )


def inspect_door_slot(view: DoorVaultView, *, credential_id: str, expected: DoorTokenFacts) -> bool:
    if not credential_id:
        return False
    matches = [credential for credential in view.credentials if credential.id == credential_id]
    try:
        if len(matches) != 1 or not _matches_door_slot(
            matches[0], vault_id=view.vault_id, expected=expected
        ):
            return False
    except ValueError:
        return False
    registration = expected.authority.registration
    return all(
        same_receiver_endpoint(other.auth.mcp_server_url, address) is False
        for other in view.credentials
        if other.id != credential_id and other.auth.type != "environment_variable"
        for address in (registration.local_url, registration.upstream_url)
    )


async def install_door_credentials(
    client: AsyncAnthropic,
    *,
    scope: Scope,
    vault_id: str,
    issued: Sequence[IssuedDoorToken],
    created_ids: dict[uuid.UUID, str],
) -> None:
    seen = set(created_ids.values())
    for issue in issued:
        authority = issue.facts.authority
        _require_door_scope(scope, authority.account_id, authority.tenant_id)
        if issue.facts.jti in created_ids:
            raise ValueError("receiver credential already has an installation record")
        credential = await create_credential(
            client,
            vault_id,
            {
                "auth": {
                    "type": "static_bearer",
                    "mcp_server_url": authority.registration.local_url,
                    "token": issue.token,
                },
                "metadata": door_metadata(issue.facts),
            },
            scope=scope,
        )
        created_ids[issue.facts.jti] = credential.id
        if (
            not credential.id
            or credential.id in seen
            or not _matches_door_slot(credential, vault_id=vault_id, expected=issue.facts)
        ):
            raise ValueError("provider returned a different receiver credential")
        seen.add(credential.id)


async def prepare_door_slot_update(
    session: AsyncSession,
    *,
    settings: Settings,
    view: DoorVaultView,
    credential_id: str,
    current: DoorTokenFacts,
    jti: uuid.UUID,
    secret: bytes,
    now: dt.datetime,
) -> DoorSlotUpdate:
    if (
        jti == current.jti
        or current.expires_at > now + CHAT_TOKEN_REFRESH_MARGIN
        or not inspect_door_slot(view, credential_id=credential_id, expected=current)
    ):
        raise ValueError("receiver slot cannot be renewed")
    fresh = await read_door_token_row(
        session, settings=settings, authority=current.authority, jti=current.jti, now=now
    )
    if fresh != current:
        raise ValueError("receiver registry facts changed")
    issued = await mint_door_mcp_token(
        session, settings=settings, authority=current.authority, jti=jti, secret=secret, now=now
    )
    return DoorSlotUpdate(view.vault_id, credential_id, issued)


async def write_door_slot_update(
    client: AsyncAnthropic, *, scope: Scope, update: DoorSlotUpdate
) -> None:
    authority = update.issued.facts.authority
    _require_door_scope(scope, authority.account_id, authority.tenant_id)
    await update_credential(
        client,
        update.vault_id,
        update.credential_id,
        {
            "auth": {"type": "static_bearer", "token": update.issued.token},
            "metadata": door_metadata(update.issued.facts),
        },
        scope=scope,
    )


def _receiver_marked(credential: BetaManagedAgentsCredential) -> bool:
    metadata = credential.metadata or {}
    return any(key in metadata for key in _DOOR_METADATA_KEYS)


def _relay_slot_url(cred: BetaManagedAgentsCredential, agent_id: uuid.UUID) -> str | None:
    """The relay URL a vault slot holds this agent's relay credential for, by the metadata
    Daimon wrote; None for any other slot."""
    if (
        _receiver_marked(cred)
        or isinstance(cred.auth, BetaManagedAgentsEnvironmentVariableAuthResponse)
        or cred.auth.type != "static_bearer"
        or (cred.metadata or {}).get(RELAY_METADATA_KEY) != "true"
        or (cred.metadata or {}).get("daimon_chat_identity") != str(agent_id)
    ):
        return None
    return cred.auth.mcp_server_url


def _ordinary_relay_slots(
    credentials: Sequence[BetaManagedAgentsCredential],
    *,
    agent_id: uuid.UUID,
    receiver_urls: Sequence[str],
) -> tuple[dict[str, BetaManagedAgentsCredential], frozenset[str]]:
    excluded = set(receiver_urls)
    slots: dict[str, BetaManagedAgentsCredential] = {}
    for credential in credentials:
        if (url := _relay_slot_url(credential, agent_id)) is not None:
            slots[url] = credential
        elif _receiver_marked(credential):
            metadata = credential.metadata or {}
            if _DOOR_URL_KEY in metadata:
                excluded.add(metadata[_DOOR_URL_KEY])
            if credential.auth.type != "environment_variable":
                excluded.add(credential.auth.mcp_server_url)
    if excluded:
        slots = {
            url: credential
            for url, credential in slots.items()
            if all(same_receiver_endpoint(url, receiver) is False for receiver in excluded)
        }
    return slots, frozenset(excluded)


def relay_binding_from_metadata(
    metadata: Mapping[str, str], *, agent_chat: str | None = None
) -> RelayBinding:
    """The relay binding a credential's own metadata records (`chat_mcp_credential`).

    ``agent_chat`` names the agent-chat session a binding is being bound to; the caller
    decides whether it may be (`refresh_relay_vault`). Without it the binding is the
    credential's own, unchanged.
    """
    raw_key = metadata.get(RELAY_SESSION_METADATA_KEY)
    raw_routine = metadata.get(RELAY_ROUTINE_METADATA_KEY)
    # A routine's run keeps the fire it was bound to: a channel or thread routine's alone,
    # a DM routine's turn with its session.
    raw_run = metadata.get(RELAY_WORKFLOW_RUN_METADATA_KEY)
    # A workflow step's session keeps its run and lane grant, which a routine's fire never has.
    raw_execution = (
        metadata.get(RELAY_EXECUTION_METADATA_KEY)
        if raw_routine is not None or raw_run is not None
        else None
    )
    dm_turn = raw_execution is not None and raw_key is not None
    bound = metadata.get(RELAY_AGENT_CHAT_METADATA_KEY)
    return RelayBinding(
        agent_name=metadata[RELAY_AGENT_NAME_METADATA_KEY],
        session_key=None if raw_key is None else uuid.UUID(raw_key),
        routine_id=None if raw_routine is None else uuid.UUID(raw_routine),
        owner=metadata.get(RELAY_OWNER_METADATA_KEY),
        destination=metadata.get(RELAY_DESTINATION_METADATA_KEY)
        if raw_routine is not None
        else None,
        grant=metadata.get(RELAY_GRANT_METADATA_KEY) if raw_key is not None else None,
        agent_chat=agent_chat or bound,
        # A session being created is found by its grant until it is named.
        chat_grant=None
        if agent_chat is not None or bound is not None
        else metadata.get(RELAY_CHAT_GRANT_METADATA_KEY),
        execution=None if raw_execution is None else uuid.UUID(raw_execution),
        workflow_run_id=None if raw_run is None else uuid.UUID(raw_run),
        revision=metadata.get(RELAY_REVISION_METADATA_KEY) if dm_turn else None,
        # A DM routine's turn, or a watch report's in its owner's DM (session alone).
        dm_channel=metadata.get(RELAY_DM_CHANNEL_METADATA_KEY)
        if dm_turn or raw_run is not None or (raw_key is not None and raw_routine is None)
        else None,
    )


async def _select_relay_read_slot(
    client: AsyncAnthropic,
    *,
    vault_ids: Iterable[str],
    account_id: uuid.UUID,
    agent_id: uuid.UUID,
    relay_url: str,
    scope: Scope,
    receiver_vault_id: str | None,
    receiver_urls: Sequence[str],
) -> BetaManagedAgentsCredential | None:
    mounted_ids = dict.fromkeys(vault_ids)
    if receiver_vault_id is not None:
        _require_door_scope(scope, account_id)
        if receiver_vault_id not in mounted_ids:
            return None
        credentials = [
            cred async for cred in list_credentials(client, receiver_vault_id, scope=scope)
        ]
        slots, _ = _ordinary_relay_slots(
            credentials, agent_id=agent_id, receiver_urls=receiver_urls
        )
        return next((cred for url, cred in slots.items() if same_mcp_url(url, relay_url)), None)
    if receiver_urls:
        raise ValueError("receiver URLs require a receiver vault ID")
    for vault_id in mounted_ids:
        async for cred in list_credentials(client, vault_id, scope=scope):
            held = _relay_slot_url(cred, agent_id)
            if held is not None and same_mcp_url(held, relay_url):
                return cred
    return None


async def mounted_room_credential(
    client: AsyncAnthropic,
    *,
    vault_id: str,
    tenant_id: uuid.UUID,
    account_id: uuid.UUID,
    agent_id: uuid.UUID,
    grant: str,
    receiver: str,
    url: str,
    asker_user_id: str,
    sessions: async_sessionmaker[AsyncSession],
    scope: Scope,
    now: dt.datetime,
) -> SessionCredential | None:
    """Identify the actual receiver credential without minting a twin."""
    _require_door_scope(scope, account_id, tenant_id)
    matches = [
        credential
        async for credential in list_credentials(client, vault_id, scope=scope)
        if credential.auth.type == "static_bearer"
        and same_mcp_url(credential.auth.mcp_server_url, url)
    ]
    if len(matches) != 1:
        return None
    metadata = matches[0].metadata or {}
    if (
        metadata.get("daimon_chat_identity") != str(agent_id)
        or metadata.get("daimon_chat_session") != grant
        or metadata.get("daimon_session_kind") != "room"
        or metadata.get(_SESSION_RECEIVER, receiver) != receiver
        or HOLD_METADATA_KEY in metadata
        or execution_from_metadata(metadata) is not None
    ):
        return None
    try:
        jti = uuid.UUID(metadata.get("daimon_chat_jti", ""))
    except ValueError:
        return None
    async with sessions() as db:
        row = await get_mcp_token(db, jti=jti)
    # Only a session without Daimon's own tools has a token limited to its receiver.
    label = receiver_session_token_label if _SESSION_RECEIVER in metadata else chat_token_label
    if (
        row is None
        or row.revoked_at is not None
        or row.expires_at is None
        or row.expires_at <= now
        or row.kind != "agent"
        or row.purpose != "internal"
        or row.surface is not None
        or row.label != label(jti)
        or (row.tenant_id, row.account_id, row.agent_id) != (tenant_id, account_id, str(agent_id))
    ):
        return None
    return SessionCredential(
        tenant_id,
        account_id,
        agent_id,
        grant,
        None,
        jti,
        dt.datetime.fromtimestamp(int(row.expires_at.timestamp()), dt.UTC),
        asker_user_id,
        "room",
    )


async def mint_relay_read_token(
    client: AsyncAnthropic,
    *,
    vault_ids: Iterable[str],
    account_id: uuid.UUID,
    agent_id: uuid.UUID,
    jwt_secret: bytes,
    relay_url: str,
    now: dt.datetime,
    session_factory: async_sessionmaker[AsyncSession],
    scope: Scope,
    receiver_vault_id: str | None = None,
    receiver_urls: Sequence[str] = (),
) -> tuple[str, uuid.UUID] | None:
    """A short-lived twin of the relay credential a session mounts for ``relay_url``, and
    the twin's id. Use `relay_read_token`, which revokes the twin when the read ends.

    The twin is for the session's account (``account_id``), with the mounted credential's
    binding, hold and Slack context, and ends within `RELAY_READ_TTL`, never after the
    mounted one. None when the session mounts no such credential, or that credential's
    registered row is revoked, expired, another account's, tenant's or agent's, or not a
    chat credential's: what the session's credential cannot reach, the twin cannot either.
    The twin is returned to the caller only: never stored in a vault, never logged.
    """
    mounted = await _select_relay_read_slot(
        client,
        vault_ids=vault_ids,
        account_id=account_id,
        agent_id=agent_id,
        relay_url=relay_url,
        scope=scope,
        receiver_vault_id=receiver_vault_id,
        receiver_urls=receiver_urls,
    )
    if mounted is None:
        return None
    metadata = mounted.metadata or {}
    raw_jti = metadata.get("daimon_chat_jti")
    if raw_jti is None:
        return None
    context = metadata.get("daimon_chat_context")
    hold = hold_from_metadata(metadata.get(HOLD_METADATA_KEY))
    async with session_factory() as session, session.begin():
        row = await get_mcp_token(session, jti=uuid.UUID(raw_jti))
        identity = await get_account_with_tenant(session, account_id=account_id)
        # The checks a refresh makes before it keeps a mounted credential
        # (`_refresh_chat_credential_locked`).
        if (
            row is None
            or identity is None
            or row.revoked_at is not None
            or row.expires_at is None
            or row.expires_at <= now
            or row.kind != "agent"
            or row.label != chat_token_label(row.jti, held=hold is not None)
            or row.account_id != account_id
            or row.tenant_id != identity.tenant_id
            or row.agent_id != str(agent_id)
            # The mounted credential's row and its metadata must name the same hold.
            or (row.platform, row.channel_id)
            != ((None, None) if hold is None else (hold.platform, hold.channel_id))
        ):
            return None
        token, jti, _ = await mint_chat_mcp_token(
            session,
            account_id=account_id,
            agent_id=agent_id,
            secret=jwt_secret,
            now=now,
            slack_turn_context_id=None if context is None else uuid.UUID(context),
            hold=hold,
            relay=relay_binding_from_metadata(metadata),
            ttl=min(RELAY_READ_TTL, row.expires_at - now),
        )
    return token, jti


@asynccontextmanager
async def relay_read_token(
    client: AsyncAnthropic,
    *,
    vault_ids: Iterable[str],
    account_id: uuid.UUID,
    agent_id: uuid.UUID,
    jwt_secret: bytes,
    relay_url: str,
    clock: Callable[[], dt.datetime],
    session_factory: async_sessionmaker[AsyncSession],
    scope: Scope,
    receiver_vault_id: str | None = None,
    receiver_urls: Sequence[str] = (),
) -> AsyncIterator[str | None]:
    """The credential for one read of a signed server's tool list through the relay
    (`mcp_tool_annotations`), revoked when the block ends, however it ends.

    The relay signs that read as the session's turn, so the list is the one the session
    was given. The credential is a twin of the session's own (`mint_relay_read_token`);
    None when there is none to copy. The twin has its own registered row, so revoking the
    session's credential stops new reads but not one already under way: that one ends
    with its read, at most `RELAY_READ_TTL` later. A revoke that fails is logged, without
    the credential, and left to that expiry.
    """
    minted = await mint_relay_read_token(
        client,
        vault_ids=vault_ids,
        account_id=account_id,
        agent_id=agent_id,
        jwt_secret=jwt_secret,
        relay_url=relay_url,
        now=clock(),
        session_factory=session_factory,
        scope=scope,
        receiver_vault_id=receiver_vault_id,
        receiver_urls=receiver_urls,
    )
    if minted is None:
        yield None
        return
    token, jti = minted
    try:
        yield token
    finally:
        try:
            async with session_factory() as session, session.begin():
                await revoke_mcp_token(session, jti=jti, now=clock())
        except Exception as err:  # boundary: the read's own result stands; the TTL ends it
            log.warning("mcp_vault.relay_read_revoke_failed", error_type=type(err).__name__)


async def refresh_relay_vault(
    client: AsyncAnthropic,
    *,
    vault_id: str,
    account_id: uuid.UUID,
    agent_id: uuid.UUID,
    jwt_secret: bytes,
    relay_urls: Sequence[str],
    now: dt.datetime,
    session_factory: async_sessionmaker[AsyncSession],
    scope: Scope,
    agent_chat: str | None = None,
    receiver_urls: Sequence[str] = (),
    ordinary_seed: OrdinaryRelaySeed | None = None,
) -> None:
    """Renew a session's relay credentials and add any relay URL attached since.

    Use an ordinary slot's binding, hold and Slack context when one exists. A
    receiver-only vault can gain an ordinary relay from a trusted ordinary seed.
    ``agent_chat``, the agent-chat session that mounts the vault, is added to a
    binding that names no chat session, routine or watch, so the relay can read that
    session's driver; a session opened before such bindings existed gains it here.
    """
    credentials = [cred async for cred in list_credentials(client, vault_id, scope=scope)]
    slots, excluded = _ordinary_relay_slots(
        credentials, agent_id=agent_id, receiver_urls=receiver_urls
    )
    if not slots and (ordinary_seed is None or agent_chat is not None):
        return
    # One slot per server: a URL differing only in form from a slot is that slot.
    held = {canonical_mcp_url(url) for url in slots}
    missing = [
        url
        for url in relay_urls
        if canonical_mcp_url(url) not in held
        and all(same_receiver_endpoint(url, receiver) is False for receiver in excluded)
    ]
    if slots:
        metadata = next(iter(slots.values())).metadata or {}
        expiries = {(cred.metadata or {}).get("daimon_chat_expires_at") for cred in slots.values()}
        expires_at = next(iter(expiries)) if len(expiries) == 1 else None
        bound = metadata.get(RELAY_AGENT_CHAT_METADATA_KEY)
        # Only a binding naming no chat session, routine or watch may name an agent chat.
        names_other = {
            RELAY_SESSION_METADATA_KEY,
            RELAY_ROUTINE_METADATA_KEY,
            RELAY_OWNER_METADATA_KEY,
            RELAY_DESTINATION_METADATA_KEY,
            RELAY_GRANT_METADATA_KEY,
            RELAY_EXECUTION_METADATA_KEY,
            RELAY_REVISION_METADATA_KEY,
            RELAY_DM_CHANNEL_METADATA_KEY,
            RELAY_WORKFLOW_RUN_METADATA_KEY,
        } & set(metadata)
        rebind = agent_chat is not None and agent_chat != bound and not names_other
        if (
            not missing
            and not rebind
            and expires_at is not None
            and dt.datetime.fromisoformat(expires_at) > now + CHAT_TOKEN_REFRESH_MARGIN
        ):
            return
        context = metadata.get("daimon_chat_context")
        seed = OrdinaryRelaySeed(
            relay_binding_from_metadata(metadata, agent_chat=agent_chat if rebind else None),
            hold_from_metadata(metadata.get(HOLD_METADATA_KEY)),
            None if context is None else uuid.UUID(context),
        )
        first_url = next(iter(slots))
    else:
        if not missing or ordinary_seed is None:
            return
        seed = ordinary_seed
        first_url = missing[0]
    # No vault lock: only the session that mounts this vault refreshes it, while
    # preparing its own turn.
    async with session_factory() as session, session.begin():
        payload = await chat_mcp_credential(
            session,
            account_id=account_id,
            agent_id=agent_id,
            jwt_secret=jwt_secret,
            public_url=first_url,
            now=now,
            slack_turn_context_id=seed.slack_turn_context_id,
            hold=seed.hold,
            relay=seed.relay,
        )
    # Registered before the provider write, as for the shared vault.
    for url in [*slots, *missing]:
        existing = slots.get(url)
        auth: dict[str, str] = {**payload["auth"], "mcp_server_url": url}
        if existing is None:
            await store_credential(client, vault_id, {**payload, "auth": auth}, scope=scope)
        else:
            # In place, as for the shared vault: the slot is never empty.
            auth.pop("mcp_server_url")
            await update_credential(
                client, vault_id, existing.id, {**payload, "auth": auth}, scope=scope
            )


def same_server_url(left: str, right: str) -> bool:
    """One vault slot per server: compare in `canonical_mcp_url` form.

    Whether MA itself treats `.../mcp` and `.../mcp/` as one URL is not
    verified; daimon treats them as one everywhere so its own comparisons
    agree with each other.
    """
    return same_mcp_url(left, right)


async def ensure_agent_mcp_vault(
    client: AsyncAnthropic,
    *,
    account_id: uuid.UUID,
    agent_id: uuid.UUID,
    jwt_secret: bytes,
    public_url: str,
    now: dt.datetime,
    session_factory: async_sessionmaker[AsyncSession],
    slack_turn_context_id: uuid.UUID | None = None,
    chat_session_id: str | None = None,
    session_kind: SessionKind | None = None,
    hold: TurnHold | None = None,
    seal_ids: Collection[str] = (),
    scope: Scope | None = None,
    initialize: bool = True,
) -> str:
    """Return the ``ma_vault_id`` for this agent's daimon-mcp vault.

    ``seal_ids`` signs the seals of an unattended run that reads inside its room
    (`SEAL_CLAIM`), as a provider turn's credential does: the run then reads that
    room and no other limited one. Pass them with ``chat_session_id`` only: the
    session's own vault carries them, and the ordinary vault never does. A refresh
    of a mounted session credential keeps them (`SEAL_METADATA_KEY`). A ``hold``
    outranks them: pass one or the other.

    `chat_session_id` selects an isolated identity vault and signed session grant.
    Its URL has a distinct session selector; personal OAuth stays in the shared
    vault and is mounted separately. It cannot lend origin authority to another
    session of the same account and agent.

    A Slack DM execution ID selects a separate vault namespace and signed claim;
    it never modifies the shared agent vault. Only sessions for that logical turn
    receive the isolated vault. Completed execution rows revoke DM-read authority.

    A ``hold`` does the same for a held turn: its own vault per (account, agent,
    platform, channel, client or member), whose credential carries the signed
    hold and is bound to that channel in the registry. A warm vault whose
    recorded hold differs is re-minted, never reused. An unheld turn keeps the
    ordinary vault, which never carries a hold.

    Creates the vault + credential on cold path. On warm path, upgrades legacy
    static-bearer credentials once to carry ``chat_agent_id``. If no credential
    matches ``public_url`` (URL drift), creates one at the new URL and leaves
    the prior credential as an inert orphan. OAuth credentials are preserved.

    The one-hour registered credential is always non-admin and never carries the ``internal``
    discriminator claim — admin is resolved live from the DB ``role`` by the verifier
    on each request. A Discord vault token's baked ``is_admin`` claim alone
    never elevates a non-admin caller at the MCP gate.

    Every JWT has a registered jti and one-hour expiry. Warm calls read the
    registry and refresh in place when revoked, unregistered or within fifty
    minutes of expiry, covering the forty-five-minute turn ceiling plus margin.
    A healthy fresh credential is unchanged. Rotation leaves old unrevoked
    tokens valid only to their original expiry so in-flight turns keep working.
    Reused sessions refresh their actual mounted vault before every turn,
    independently of external credentials, encryption or configuration changes.

    We do NOT delete credentials on URL drift. The vault is shared with user-added
    external MCP credentials (``add_external_mcp_credential``) whose URLs we cannot
    authenticate as "ours". Deleting any cred that doesn't match the current
    ``public_url`` would silently nuke user data on the first deploy-URL change.
    Cost: O(deploys-with-URL-change) orphan creds per agent, bounded and harmless.

    The JWT subject stays account-scoped. Its separate chat_agent_id claim is
    binds session reads and Google brokering to the executing agent without
    conferring the separate external agent-chat tool authority.

    The entire list-then-create body runs inside a blocking Postgres
    advisory-transaction lock keyed on ``(account_id, agent_id)``:
    two concurrent callers for the same agent can never both pass the
    empty-match check and each create a vault — MA has no server-side
    uniqueness constraint on ``display_name`` to fall back on.
    """
    scope = scope or Scope.legacy_host_authorized(
        call_site="daimon.core.mcp_vault:ensure_agent_mcp_vault"
    )
    if not initialize and not chat_session_id:
        raise ValueError("an empty execution vault requires a session grant")
    async with session_factory() as session:
        await _lock_vault_namespace(session, account_id=account_id, agent_id=agent_id)
        vault_id = await _ensure_agent_mcp_vault_locked(
            client,
            session=session,
            account_id=account_id,
            agent_id=agent_id,
            jwt_secret=jwt_secret,
            public_url=public_url,
            now=now,
            slack_turn_context_id=slack_turn_context_id,
            chat_session_id=chat_session_id,
            session_kind=session_kind,
            hold=hold,
            seal_ids=seal_ids,
            scope=scope,
            initialize=initialize,
        )

        await session.commit()
        return vault_id


async def ensure_shared_mcp_vault(
    client: AsyncAnthropic,
    *,
    owner: uuid.UUID,
    agent_id: uuid.UUID,
    session_factory: async_sessionmaker[AsyncSession],
    scope: Scope,
) -> str:
    """Return the ``ma_vault_id`` of a shared thread's vault for this agent.

    ``owner`` is the thread's synthetic owner (``shared_threads.shared_owner``).
    The vault holds the agent's shared MCP tokens and nothing else: no
    daimon-mcp JWT (a shared workspace never acts as anyone), no OAuth grant
    and no pasted token, so it is created empty and
    ``sync_shared_mcp_credentials`` and ``resync_mounted_shared_vault`` are its
    only writers. Get-or-create runs under the same advisory lock as
    ``ensure_agent_mcp_vault``, keyed on ``(owner, agent_id)``.

    Refuses an ``owner`` that is an account: that would put the agent's
    tokens in a vault named for a person, outside their own.
    """
    async with session_factory() as session:
        await _lock_vault_namespace(session, account_id=owner, agent_id=agent_id)
        if await account_exists(session, account_id=owner):
            raise ValueError("a shared thread's owner is never an account")
        display_name = shared_vault_name(owner, agent_id)
        oldest = await _find_vault_by_name(client, display_name=display_name)
        vault_id = (
            oldest.id
            if oldest is not None
            else (await create_vault(client, display_name, scope=scope)).id
        )
        await session.commit()
        return vault_id


async def add_github_copilot_credential(
    client: AsyncAnthropic,
    *,
    vault_id: str,
    token: str,
    in_place: bool = False,
    scope: Scope | None = None,
) -> None:
    """Create or replace the GitHub Copilot MCP `static_bearer` credential.

    The default GitHub Copilot MCP server (per MA SDK) consumes credentials
    via vault-injection at `mcp_server_url=https://api.githubcopilot.com/mcp`.
    This is the second credential in the per-agent vault — the first is the
    daimon-mcp JWT placed by `ensure_agent_mcp_vault`.

    The caller (``create_session``) holds the per-(account, agent) vault
    lock (``hold_agent_vault_lock``) and runs this best-effort. If it raises,
    the local Fernet blob is already the source of truth, and the next
    session create writes it again.

    Idempotent on retry: list existing credentials, delete any static one
    pointed at the GitHub Copilot URL, then create the new one. With
    ``in_place`` (GitHub App rotation during a running turn) the first static
    credential is updated instead, so the slot is never empty, and any
    duplicates are deleted. A person's own `mcp_oauth` grant at that URL is
    left in place and nothing is created: their sign-in outranks the agent's
    PAT, and the slot is taken anyway.
    """
    scope = scope or Scope.legacy_host_authorized(
        call_site="daimon.core.mcp_vault:add_github_copilot_credential"
    )
    existing: list[str] = []
    async for cred in list_credentials(client, vault_id, scope=scope):
        if isinstance(cred.auth, BetaManagedAgentsEnvironmentVariableAuthResponse):
            continue
        if not same_server_url(cred.auth.mcp_server_url, GITHUB_COPILOT_MCP_URL):
            continue
        if cred.auth.type == "mcp_oauth":
            return
        existing.append(cred.id)
    if not in_place:
        # Collect first: deleting while the list paginates can skip an entry.
        for credential_id in existing:
            await delete_credential(client, vault_id, credential_id, scope=scope)
        existing = []
    if existing:
        await update_credential(
            client,
            vault_id,
            existing[0],
            {"auth": {"type": "static_bearer", "token": token}},
            scope=scope,
        )
        for duplicate_id in existing[1:]:
            await delete_credential(client, vault_id, duplicate_id, scope=scope)
    else:
        await store_credential(
            client,
            vault_id,
            {
                "auth": {
                    "type": "static_bearer",
                    "mcp_server_url": GITHUB_COPILOT_MCP_URL,
                    "token": token,
                }
            },
            scope=scope,
        )


async def add_github_router_credential(
    client: AsyncAnthropic,
    *,
    vault_id: str,
    router_url: str,
    bearer: str,
    scope: Scope,
) -> None:
    """Write a routed session's GitHub MCP router bearer into its own App vault.

    A `static_bearer` at `router_url` (`mcp_server_url.github_router_url`), the
    exact string the session's `github` server is re-pointed at. The vault is the
    session's own (`github_app_session.create_session_vault`), so nothing else
    mounts the bearer. Any earlier credential at that URL is replaced, as for the
    Copilot credential: a vault holds one credential per server.
    """
    stale = [
        cred.id
        async for cred in list_credentials(client, vault_id, scope=scope)
        if not isinstance(cred.auth, BetaManagedAgentsEnvironmentVariableAuthResponse)
        and same_server_url(cred.auth.mcp_server_url, router_url)
    ]
    for credential_id in stale:
        await delete_credential(client, vault_id, credential_id, scope=scope)
    await store_credential(
        client,
        vault_id,
        {"auth": {"type": "static_bearer", "mcp_server_url": router_url, "token": bearer}},
        scope=scope,
    )


async def add_external_mcp_credential(
    client: AsyncAnthropic,
    *,
    account_id: uuid.UUID,
    agent_id: uuid.UUID,
    jwt_secret: bytes,
    public_url: str,
    now: dt.datetime,
    mcp_server_url: str,
    token: str,
    session_factory: async_sessionmaker[AsyncSession],
    scope: Scope | None = None,
) -> None:
    """Create or replace a `static_bearer` credential in the caller's
    per-agent vault for an external (user-supplied) MCP server.

    Looks up the vault by ``display_name == f"daimon-mcp:{account_id}:{agent_id}"``.
    Bootstraps the per-agent vault (creates it + mints the daimon-mcp JWT) when
    it does not yet exist — no longer raises on missing vault.

    Idempotent on retry: deletes any existing credential at ``mcp_server_url``,
    a ``static_bearer`` or this person's own ``mcp_oauth`` grant, then creates
    the new one. A vault holds one credential per URL, so leaving the grant in
    place would make the create a 409; the person who pastes a token for a
    server they had signed in to is choosing the token. Mirrors
    ``add_github_copilot_credential`` but accepts the URL as a parameter
    (per-user MCP servers each have distinct URLs).

    The entire list-then-create body (including the bootstrap branch) runs
    inside the same blocking Postgres advisory-transaction lock as
    ``ensure_agent_mcp_vault``, keyed on ``(account_id, agent_id)`` —
    it shares the vault get-or-create race with that function and must
    serialize against it, not just against itself.
    """
    scope = scope or Scope.legacy_host_authorized(
        call_site="daimon.core.mcp_vault:add_external_mcp_credential"
    )
    display_name = f"daimon-mcp:{account_id}:{agent_id}"
    async with session_factory() as session:
        await _lock_vault_namespace(session, account_id=account_id, agent_id=agent_id)
        oldest = await _find_vault_by_name(client, display_name=display_name)
        if oldest is not None:
            vault_id = oldest.id
        else:
            # Bootstrap: create the per-agent vault + daimon-mcp JWT when it
            # doesn't exist yet. Already holding the lock acquired above —
            # call the locked-core helper directly, NOT the public
            # ensure_agent_mcp_vault (which would try to re-acquire the same
            # lock key from a fresh connection and deadlock against this one).
            vault_id = await _ensure_agent_mcp_vault_locked(
                client,
                session=session,
                account_id=account_id,
                agent_id=agent_id,
                jwt_secret=jwt_secret,
                public_url=public_url,
                now=now,
                scope=scope,
            )

        # Collect first: deleting while the list paginates can skip an entry.
        stale = [
            cred.id
            async for cred in list_credentials(client, vault_id, scope=scope)
            if not isinstance(cred.auth, BetaManagedAgentsEnvironmentVariableAuthResponse)
            and same_server_url(cred.auth.mcp_server_url, mcp_server_url)
        ]
        for credential_id in stale:
            await delete_credential(client, vault_id, credential_id, scope=scope)

        await store_credential(
            client,
            vault_id,
            {
                "auth": {
                    "type": "static_bearer",
                    "mcp_server_url": mcp_server_url,
                    "token": token,
                }
            },
            scope=scope,
        )
        await session.commit()
