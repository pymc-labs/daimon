"""Agent-scoped external MCP credentials: store them once, mirror them per session.

An external MCP server is attached to the *agent*, so every caller who mentions
that agent gets its toolset. The credential MA uses to talk to that server is
resolved from the vault mounted on the session, and that vault is per
(account, agent) — the caller's. A token written only into the attacher's vault
therefore fails every other caller's turn at MCP init, with retries exhausted:

    MCP server '<name>' initialize failed: no credential is stored for this
    server URL — check that the agent's MCP server URL matches the URL in the vault

MA credentials are write-only, so the token cannot be copied out of the
attacher's vault after the fact. Keeping it here — encrypted, at (tenant, agent)
— is what lets ``create_session`` mirror it into whichever vault the current
caller has, exactly as the per-agent PAT reaches the Copilot credential.

Encryption reuses the GitHub PAT's MultiFernet helpers; they are generic and
key rotation is shared.

A rotated token reaches every caller too: each credential this module writes
carries a version stamp, and a vault whose stamp is stale (or missing) gets an
in-place update on the next turn.

Removing a token deletes its copies from every vault of the agent too
(``remove_agent_mcp_token``). A copy that could not be deleted then, known by
its stamp, goes at the start of that person's next turn
(``mirror_grants_into_vault``).

A shared thread has no caller to mirror into, so its session mounts a vault of
the thread's own (``sync_shared_mcp_credentials``) that holds these tokens and
nothing else.

No try/except — exceptions propagate. An empty tuple means "this agent has no
external MCP credentials", never "something broke".
"""

from __future__ import annotations

import datetime as dt
import uuid
from collections.abc import AsyncIterator, Collection, Iterable, Mapping, MutableMapping, Sequence
from contextlib import asynccontextmanager
from dataclasses import dataclass
from typing import Final

import anthropic
import structlog
from anthropic import AsyncAnthropic
from anthropic.types.beta.vaults import BetaManagedAgentsCredential
from cryptography.fernet import MultiFernet
from daimon.core.anthropic_guard import anthropic_configured
from daimon.core.channel_backend import backend_refusal_causes
from daimon.core.config import McpSettings
from daimon.core.connector_relay import RELAY_PATH
from daimon.core.db import allow_provider_lock_wait
from daimon.core.defaults.mcp_merge import get_reserved_mcp_rejection
from daimon.core.github_credentials import decrypt_token, encrypt_token
from daimon.core.mcp_attach import McpServerReplaceRefusedError
from daimon.core.mcp_connection_names import DOOR_CONNECTION_REFUSAL
from daimon.core.mcp_identity import relay_base
from daimon.core.mcp_personal_servers import hidden_mcp_server_names
from daimon.core.mcp_server_url import (
    canonical_mcp_url,
    github_router_url,
    is_under_mcp_endpoint,
    same_mcp_endpoint,
    same_mcp_url,
)
from daimon.core.mcp_vault import (
    GITHUB_COPILOT_MCP_URL,
    SHARED_VAULT_PREFIX,
    ensure_agent_mcp_vault,
    ensure_shared_mcp_vault,
    hold_agent_vault_lock,
    shared_vault_name,
)
from daimon.core.mux_backend import platform_scope, resource_scope
from daimon.core.mux_compat import (
    delete_credential,
    list_credentials,
    list_vaults,
    retrieve_vault,
    store_credential,
    update_credential,
)
from daimon.core.stores import agent_mcp_credentials as cred_store
from daimon.core.stores import connector_tokens as connector_tokens_store
from daimon.core.stores import mcp_oauth_flows as flows_store
from daimon.core.stores.domain import ConnectorTokenRow
from daimon.core.turn_hold import TurnHold
from mux.contracts.ids import Scope
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

log = structlog.get_logger(__name__)

# Stamped on every credential this module writes, so a later turn can tell
# whether a vault's credential carries the token currently in the DB. The value
# is the DB row's ``updated_at``, so both sides of the comparison come from OUR
# clock — no dependence on MA's, and nothing derived from the token itself.
# An unstamped credential (written before this existed) reads as "unknown
# version" and is refreshed once, which self-heals vaults already holding a
# stale token. The stamp is also what tells a copy apart (`is_shared_token_copy`).
METADATA_VERSION_KEY = "daimon_token_version"

# (account_id, agent_id, public_url) -> the vault ``ensure_agent_mcp_vault`` returned,
# and (shared_owner, agent_id, SHARED_VAULT_PREFIX) -> the shared vault a reused
# shared session mounts (``resync_mounted_shared_vault``).
type McpVaultIds = MutableMapping[tuple[uuid.UUID, uuid.UUID, str], str]


@dataclass(frozen=True, slots=True)
class ResolvedMcpCredential:
    """A decrypted credential, ready to mirror into a vault."""

    mcp_server_url: str
    token: str
    version: str


async def _lock_agent_credentials(
    session: AsyncSession, *, tenant_id: uuid.UUID, agent_id: uuid.UUID
) -> None:
    """Serialize every agent-scoped token write for one agent, until commit."""
    await allow_provider_lock_wait(session)
    await session.execute(
        text("SELECT pg_advisory_xact_lock(hashtextextended(:key, 0))"),
        {"key": f"agent_mcp_credentials:{tenant_id}:{agent_id}"},
    )


@asynccontextmanager
async def agent_mcp_write_lock(
    sessionmaker: async_sessionmaker[AsyncSession], *, tenant_id: uuid.UUID, agent_id: uuid.UUID
) -> AsyncIterator[AsyncSession]:
    """One transaction holding the per-agent MCP lock, for the whole write.

    Every writer of an agent's MCP servers (token forms, the OAuth callback,
    `attach_mcp_server`, `update_agent`) and every agent-wide token write
    holds it, so authorization, the spec change and publication of a token
    are serialized per agent. Pass the yielded session to
    `store_agent_mcp_token` rather than opening another one.
    """
    async with sessionmaker() as session, session.begin():
        await _lock_agent_credentials(session, tenant_id=tenant_id, agent_id=agent_id)
        yield session


async def store_agent_mcp_token(
    session: AsyncSession,
    *,
    fernet: MultiFernet,
    tenant_id: uuid.UUID,
    agent_id: uuid.UUID,
    mcp_server_url: str,
    plaintext_token: str,
    replace_allowed: bool,
) -> str:
    """Write the agent-wide token inside a session from `agent_mcp_write_lock`.

    Returns its version, the stamp its vault copies carry (`METADATA_VERSION_KEY`).

    Without ``replace_allowed`` an existing token for the same server
    (canonical URL) is never overwritten: raises `McpServerReplaceRefusedError`.
    """
    rows = await cred_store.list_credentials(session, tenant_id=tenant_id, agent_id=agent_id)
    same = [row for row in rows if same_mcp_url(row.mcp_server_url, mcp_server_url)]
    if same and not replace_allowed:
        raise McpServerReplaceRefusedError(server_name=mcp_server_url)
    encrypted = encrypt_token(fernet, plaintext_token)
    if same:
        # One row per server: rotate the first matching row in place and drop
        # any URL-variant duplicates written before canonical matching.
        updated_at = await cred_store.replace_token_by_id(
            session, id=same[0].id, encrypted_token=encrypted
        )
        for extra in same[1:]:
            await cred_store.delete_credential_by_id(session, id=extra.id)
        return updated_at.isoformat()
    row = await cred_store.upsert_credential(
        session,
        tenant_id=tenant_id,
        agent_id=agent_id,
        # Stored verbatim so it matches the URL attached to the agent spec;
        # every comparison uses `canonical_mcp_url`.
        mcp_server_url=mcp_server_url,
        encrypted_token=encrypted,
    )
    return row.updated_at.isoformat()


async def save_agent_mcp_credential(
    *,
    sessionmaker: async_sessionmaker[AsyncSession],
    fernet: MultiFernet,
    tenant_id: uuid.UUID,
    agent_id: uuid.UUID,
    mcp_server_url: str,
    plaintext_token: str,
    replace_allowed: bool = True,
) -> None:
    """Encrypt and store the agent-wide token under the per-agent lock.

    For a token that comes with an attach, use
    `mcp_token_connect.connect_mcp_server_with_token` instead, which holds the
    lock across the attach too.
    """
    async with agent_mcp_write_lock(
        sessionmaker, tenant_id=tenant_id, agent_id=agent_id
    ) as session:
        await store_agent_mcp_token(
            session,
            fernet=fernet,
            tenant_id=tenant_id,
            agent_id=agent_id,
            mcp_server_url=mcp_server_url,
            plaintext_token=plaintext_token,
            replace_allowed=replace_allowed,
        )


async def resolve_agent_mcp_credentials(
    *,
    sessionmaker: async_sessionmaker[AsyncSession],
    fernet: MultiFernet,
    tenant_id: uuid.UUID,
    agent_id: uuid.UUID,
) -> tuple[ResolvedMcpCredential, ...]:
    """Every stored credential for this agent, decrypted."""
    async with sessionmaker() as session:
        return await _read_agent_mcp_credentials(
            session, fernet=fernet, tenant_id=tenant_id, agent_id=agent_id
        )


async def _read_agent_mcp_credentials(
    session: AsyncSession, *, fernet: MultiFernet, tenant_id: uuid.UUID, agent_id: uuid.UUID
) -> tuple[ResolvedMcpCredential, ...]:
    rows = await cred_store.list_credentials(session, tenant_id=tenant_id, agent_id=agent_id)
    return tuple(
        ResolvedMcpCredential(
            mcp_server_url=row.mcp_server_url,
            token=decrypt_token(fernet, row.encrypted_token),
            version=row.updated_at.isoformat(),
        )
        for row in rows
    )


async def mirror_credentials_into_vault(
    client: AsyncAnthropic,
    *,
    vault_id: str,
    credentials: tuple[ResolvedMcpCredential, ...],
    scope: Scope | None = None,
) -> None:
    """Bring ``vault_id`` in line with the agent's stored credentials.

    Three cases per stored credential, decided by the ``METADATA_VERSION_KEY``
    stamp on the vault's credential at that URL:

    - nothing at that URL → create it (the caller who never had one)
    - stamp differs, or is absent → the token was rotated (or the credential
      predates the stamp) → update it in place
    - stamp matches → already current, no call

    **Never deletes** (``mirror_grants_into_vault`` drops the copy of a removed
    token, before this runs). Rotation is an in-place ``credentials.update``: MA accepts
    a token-only ``static_bearer`` auth body and keeps the URL, verified against
    the live API on 2026-08-14 (a body carrying ``mcp_server_url`` is a 400 —
    the URL is immutable, and a duplicate POST at the same URL is still a 409).
    That matters because this vault is shared across every thread of one
    (account, agent) and this runs on reused sessions: a delete could yank a
    credential out from under a concurrent in-flight turn in another thread —
    the cross-thread race that got the per-turn re-stamp limb removed from
    ``ensure_agent_mcp_vault``. An update has no window where the credential is
    absent, so that race does not exist here.

    Note: ``mcp_vault.py`` still documents PATCH as 405-blocked. That was true
    when it was written and is not any more.

    A URL the vault already holds as an ``mcp_oauth`` grant is left alone: that
    is this person's own sign-in, which outranks the agent's shared token, and
    a vault holds one credential per URL, so creating there is a 409 that
    failed every turn after the first Notion connect (staging, 2026-09-15).

    Deliberately NOT degrade-not-block: unlike the Copilot and memory mounts,
    a missing credential here means MA hard-fails the whole turn at MCP init.
    Swallowing an error would only convert this clear failure into that
    confusing one, so ``anthropic.APIError`` propagates (the loud-failure
    precedent is ``resolve_clone_token``). Callers hold the per-(account,
    agent) vault lock (``mcp_vault.hold_agent_vault_lock``), which is what
    keeps this from landing inside a person's OAuth grant write. Two
    exceptions remain for writers outside that lock (a process on an older
    release during a deploy, or an auth type this code does not know): a 409 on create means the
    credential exists, whether a concurrent turn or an auth type this code
    does not know wrote it, and MA can use it as it is; a 404 on update means
    the listed credential was deleted underneath us (a person's OAuth grant
    replacing the agent's token), so the slot is re-read once and decided
    again. A second 404 propagates.
    """
    scope = scope or Scope.legacy_host_authorized(
        call_site="daimon.core.agent_mcp_credentials:mirror_credentials_into_vault"
    )
    if not credentials:
        return
    existing_by_url, held_by_grant = await _read_vault_slots(client, vault_id=vault_id, scope=scope)
    for cred in credentials:
        key = _url_key(cred.mcp_server_url)
        try:
            await _mirror_one(
                client,
                vault_id=vault_id,
                cred=cred,
                found=existing_by_url.get(key),
                held_by_grant=key in held_by_grant,
                scope=scope,
            )
        except anthropic.NotFoundError:
            # The credential listed at this URL was deleted before the update
            # landed, typically by a person's OAuth grant replacing the agent's
            # token. Re-read the slot once and decide again: a grant now holds
            # it (leave it), it is empty (create), or it holds a newer static.
            log.info(
                "mcp_credentials.mirror_update_raced",
                vault_id=vault_id,
                mcp_server_url=cred.mcp_server_url,
            )
            fresh_by_url, fresh_grants = await _read_vault_slots(
                client, vault_id=vault_id, scope=scope
            )
            await _mirror_one(
                client,
                vault_id=vault_id,
                cred=cred,
                found=fresh_by_url.get(key),
                held_by_grant=key in fresh_grants,
                scope=scope,
            )


async def _read_vault_slots(
    client: AsyncAnthropic,
    *,
    vault_id: str,
    scope: Scope,
) -> tuple[dict[str, tuple[str, str | None]], set[str]]:
    """One list call: static credentials by URL key (id, stamped version), and
    the URL keys a person's `mcp_oauth` grant holds."""
    existing_by_url: dict[str, tuple[str, str | None]] = {}
    held_by_grant: set[str] = set()
    async for existing in list_credentials(client, vault_id, scope=scope):
        if existing.auth.type == "mcp_oauth":
            held_by_grant.add(_url_key(existing.auth.mcp_server_url))
            continue
        if existing.auth.type != "static_bearer":
            continue
        metadata = existing.metadata or {}
        existing_by_url[_url_key(existing.auth.mcp_server_url)] = (
            existing.id,
            metadata.get(METADATA_VERSION_KEY),
        )
    return existing_by_url, held_by_grant


async def _mirror_one(
    client: AsyncAnthropic,
    *,
    vault_id: str,
    cred: ResolvedMcpCredential,
    found: tuple[str, str | None] | None,
    held_by_grant: bool,
    scope: Scope,
) -> None:
    """Skip, create or update one URL, per the cases `mirror_credentials_into_vault` lists."""
    if held_by_grant:
        return
    if found is None:
        try:
            await store_credential(
                client,
                vault_id,
                {
                    "auth": {
                        "type": "static_bearer",
                        "mcp_server_url": cred.mcp_server_url,
                        "token": cred.token,
                    },
                    "metadata": {METADATA_VERSION_KEY: cred.version},
                },
                scope=scope,
            )
        except anthropic.ConflictError:
            log.info(
                "mcp_credentials.mirror_raced",
                vault_id=vault_id,
                mcp_server_url=cred.mcp_server_url,
            )
        return
    credential_id, stamped_version = found
    if stamped_version == cred.version:
        return
    await update_credential(
        client,
        vault_id,
        credential_id,
        {
            "auth": {"type": "static_bearer", "token": cred.token},
            "metadata": {METADATA_VERSION_KEY: cred.version},
        },
        scope=scope,
    )


def _url_key(url: str) -> str:
    """Dict key: the canonical form `same_server_url` compares on."""
    return canonical_mcp_url(url)


async def sync_agent_mcp_credentials(
    client: AsyncAnthropic,
    *,
    sessionmaker: async_sessionmaker[AsyncSession],
    fernet: MultiFernet,
    tenant_id: uuid.UUID,
    agent_id: uuid.UUID,
    account_id: uuid.UUID,
    jwt_secret: bytes,
    public_url: str,
    now: dt.datetime,
    exclude_github_copilot: bool = False,
    vault_ids: McpVaultIds | None = None,
    hold: TurnHold | None = None,
    slack_turn_context_id: uuid.UUID | None = None,
) -> None:
    """Ensure this caller's vault holds the agent's external MCP credentials.

    For the REUSED-session path. ``create_session`` mirrors at create time, but a
    reused thread session never calls it — so a credential added after that
    session was created would never reach it, and the caller would keep failing
    at MCP init until their session happened to be recreated. That is precisely
    the "someone else has to re-add it" outcome this whole fix exists to remove.

    A reused session's ``vault_ids`` are fixed at create time, but the vault's
    *contents* are read at each turn's MCP init — so writing into the vault the
    session already mounts does reach it on the next turn.

    Runs even when the agent holds nothing, so a copy whose grant or token was
    removed is deleted under the vault lock rather than kept until it expires.

    ``vault_ids`` remembers the vault ``ensure_agent_mcp_vault`` returned, so
    later turns skip its walk over every vault in the workspace. A cached
    vault that has since been deleted or archived is resolved again.

    A held or private Slack session mounts its own vault (`ensure_agent_mcp_vault`):
    ``hold`` and ``slack_turn_context_id`` select it, as at create, and skip the cache.
    """
    credentials = await resolve_agent_mcp_credentials(
        sessionmaker=sessionmaker,
        fernet=fernet,
        tenant_id=tenant_id,
        agent_id=agent_id,
    )
    if exclude_github_copilot:
        credentials = tuple(
            credential
            for credential in credentials
            if credential.mcp_server_url != GITHUB_COPILOT_MCP_URL
        )
    scope = resource_scope(tenant_id=str(tenant_id), account_id=str(account_id))

    async def ensure() -> str:
        return await ensure_agent_mcp_vault(
            client,
            account_id=account_id,
            agent_id=agent_id,
            jwt_secret=jwt_secret,
            public_url=public_url,
            now=now,
            session_factory=sessionmaker,
            slack_turn_context_id=slack_turn_context_id,
            hold=hold,
            scope=scope,
        )

    async def mirror(vault_id: str) -> None:
        await mirror_stored_credentials(
            client,
            sessionmaker=sessionmaker,
            fernet=fernet,
            tenant_id=tenant_id,
            agent_id=agent_id,
            lock_account_id=account_id,
            vault_id=vault_id,
            scope=scope,
            exclude_github_copilot=exclude_github_copilot,
        )

    if vault_ids is None or hold is not None or slack_turn_context_id is not None:
        await mirror(await ensure())
        return
    key = (account_id, agent_id, public_url)
    vault_id = vault_ids.get(key)
    if vault_id is None or not await _vault_is_live(client, vault_id, scope=scope):
        vault_ids[key] = vault_id = await ensure()
    await mirror(vault_id)


def has_external_server(urls: Iterable[str], *, public_url: str) -> bool:
    """Whether any server is neither Daimon's own nor one it signs people in to: with none,
    there is nothing to copy into a person's vault, or to clean there."""
    return any(
        not same_mcp_endpoint(url, public_url)
        and not is_under_mcp_endpoint(url, relay_base(public_url))
        for url in urls
    )


async def sync_session_vault(
    client: AsyncAnthropic,
    *,
    mcp: McpSettings | None,
    sessionmaker: async_sessionmaker[AsyncSession] | None,
    fernet: MultiFernet | None,
    tenant_id: uuid.UUID | None,
    agent_id: uuid.UUID | None,
    account_id: uuid.UUID | None,
    server_urls: Iterable[str],
    vault_ids: McpVaultIds | None = None,
    hold: TurnHold | None = None,
) -> None:
    """`sync_agent_mcp_credentials` for a session run outside a chat: a workflow step that
    continues one, or an operator's (`daimon sessions create`, `daimon run`). No call when
    there is nothing it could do.
    """
    if (
        mcp is None
        or mcp.public_url is None
        or mcp.jwt_secret is None
        or sessionmaker is None
        or fernet is None
        or tenant_id is None
        or agent_id is None
        or account_id is None
        or not has_external_server(server_urls, public_url=str(mcp.public_url))
    ):
        return
    await sync_agent_mcp_credentials(
        client,
        sessionmaker=sessionmaker,
        fernet=fernet,
        tenant_id=tenant_id,
        agent_id=agent_id,
        account_id=account_id,
        jwt_secret=mcp.jwt_secret.get_secret_value().encode(),
        public_url=str(mcp.public_url),
        now=dt.datetime.now(dt.UTC),
        exclude_github_copilot=True,
        vault_ids=vault_ids,
        hold=hold,
    )


async def sync_shared_mcp_credentials(
    client: AsyncAnthropic,
    *,
    sessionmaker: async_sessionmaker[AsyncSession],
    fernet: MultiFernet,
    tenant_id: uuid.UUID,
    agent_id: uuid.UUID,
    owner: uuid.UUID,
    exclude_github_copilot: bool = False,
) -> str:
    """Get-or-create a shared thread's vault and fill it with the agent's shared tokens.

    ``owner`` is the thread's synthetic owner. ``create_session`` calls this
    for a new shared session and mounts the vault it returns; every later turn
    of the thread goes through ``resync_mounted_shared_vault``.

    Unlike a caller's vault, nobody else writes here, so the vault is pruned
    to exactly the stored tokens: a credential at a URL the agent no longer
    holds a token for, and anything that is not a ``static_bearer`` (which
    only a bug elsewhere could have put here), is deleted before the mirror.
    A token removed from the agent therefore stops authenticating on the
    thread's next turn, not just when its server leaves the session.

    Created even while the agent holds no tokens, so one attached later has a
    mounted vault to land in. Never calls ``ensure_agent_mcp_vault``: the
    synthetic owner gets no daimon-mcp vault or JWT.
    """
    scope = resource_scope(tenant_id=str(tenant_id), account_id=str(owner))
    vault_id = await ensure_shared_mcp_vault(
        client, owner=owner, agent_id=agent_id, session_factory=sessionmaker, scope=scope
    )
    await mirror_stored_credentials(
        client,
        sessionmaker=sessionmaker,
        fernet=fernet,
        tenant_id=tenant_id,
        agent_id=agent_id,
        lock_account_id=owner,
        vault_id=vault_id,
        scope=scope,
        exclude_github_copilot=exclude_github_copilot,
        prune=True,
    )
    return vault_id


async def resync_mounted_shared_vault(
    client: AsyncAnthropic,
    *,
    sessionmaker: async_sessionmaker[AsyncSession],
    fernet: MultiFernet,
    tenant_id: uuid.UUID,
    agent_id: uuid.UUID,
    owner: uuid.UUID,
    mounted_vault_ids: Collection[str],
    exclude_github_copilot: bool = False,
    vault_ids: McpVaultIds | None = None,
) -> None:
    """Bring the shared vault a reused shared session mounts up to date.

    For the reused-session path, as ``sync_agent_mcp_credentials`` is for a
    caller's vault: a token added, rotated or removed since the session was
    created reaches it on its next turn. ``mounted_vault_ids`` are the
    session's own ``vault_ids``; the thread's vault is looked for among them
    only, and never created. A shared session created before shared vaults
    existed mounts none, and MA fixes ``vault_ids`` at create, so writing one
    could never reach it: it gets nothing until it is replaced.

    ``vault_ids`` remembers the vault found, so later turns retrieve one vault
    rather than every mounted one.
    """
    scope = resource_scope(tenant_id=str(tenant_id), account_id=str(owner))
    key = (owner, agent_id, SHARED_VAULT_PREFIX)
    mounted = tuple(dict.fromkeys(mounted_vault_ids))
    vault_id = None if vault_ids is None else vault_ids.get(key)
    if vault_id is None or vault_id not in mounted:
        vault_id = None
        name = shared_vault_name(owner, agent_id)
        for candidate in mounted:
            try:
                vault = await retrieve_vault(client, candidate, scope=scope)
            except anthropic.NotFoundError:
                continue
            if vault.display_name == name:
                vault_id = candidate
                break
        if vault_id is None:
            return
        if vault_ids is not None:
            vault_ids[key] = vault_id
    await mirror_stored_credentials(
        client,
        sessionmaker=sessionmaker,
        fernet=fernet,
        tenant_id=tenant_id,
        agent_id=agent_id,
        lock_account_id=owner,
        vault_id=vault_id,
        scope=scope,
        exclude_github_copilot=exclude_github_copilot,
        prune=True,
    )


async def mirror_stored_credentials(
    client: AsyncAnthropic,
    *,
    sessionmaker: async_sessionmaker[AsyncSession],
    fernet: MultiFernet,
    tenant_id: uuid.UUID,
    agent_id: uuid.UUID,
    lock_account_id: uuid.UUID,
    vault_id: str,
    scope: Scope,
    exclude_github_copilot: bool = False,
    prune: bool = False,
) -> None:
    """Copy the agent's stored tokens into ``vault_id``, read under its vault lock.

    Every copy of the stored tokens into a vault goes through here
    (`test_every_mirror_reads_the_tokens_under_the_vault_lock`). A detach
    deletes the stored token, then clears each vault copy under this lock
    (`forget_mirrored_mcp_token`). Tokens read before the lock could be
    written back after that, so they are read under it, through the lock's
    own transaction (no extra pooled connection).

    ``lock_account_id`` is the vault's owner: the caller, or a shared
    thread's synthetic owner. ``prune`` is for a shared thread's vault, which
    nobody else writes: anything that is not a stored token is deleted first,
    so a removed token stops authenticating on the thread's next turn.

    A caller's vault (no ``prune``) also gets the caller's own OAuth grants
    Daimon holds (`mirror_grants_into_vault`), refreshed first when near expiry.
    """
    from daimon.core.mcp_oauth.connector_tokens import refresh_due_grants  # import cycle

    if not prune:
        await refresh_due_grants(
            sessionmaker,
            tenant_id=tenant_id,
            agent_id=agent_id,
            account_id=lock_account_id,
            fernet=fernet,
        )
    async with hold_agent_vault_lock(
        sessionmaker, account_id=lock_account_id, agent_id=agent_id
    ) as locked:
        credentials = await _read_agent_mcp_credentials(
            locked, fernet=fernet, tenant_id=tenant_id, agent_id=agent_id
        )
        if not prune:
            grants = await connector_tokens_store.list_connector_tokens(
                locked, tenant_id=tenant_id, agent_id=agent_id, account_id=lock_account_id
            )
            await mirror_grants_into_vault(
                client,
                vault_id=vault_id,
                grants=grants,
                shared_urls=[credential.mcp_server_url for credential in credentials],
                fernet=fernet,
                scope=scope,
            )
        if exclude_github_copilot:
            credentials = tuple(
                credential
                for credential in credentials
                if credential.mcp_server_url != GITHUB_COPILOT_MCP_URL
            )
        if prune:
            wanted = {_url_key(credential.mcp_server_url) for credential in credentials}
            # Collect first: deleting while the list paginates can skip an entry.
            stale = [
                existing.id
                async for existing in list_credentials(client, vault_id, scope=scope)
                if existing.auth.type != "static_bearer"
                or _url_key(existing.auth.mcp_server_url) not in wanted
            ]
            for credential_id in stale:
                await delete_credential(client, vault_id, credential_id, scope=scope)
            if stale:
                log.info(
                    "mcp_credentials.shared_vault_pruned", vault_id=vault_id, deleted=len(stale)
                )
        await mirror_credentials_into_vault(
            client, vault_id=vault_id, credentials=credentials, scope=scope
        )


async def mirror_grants_into_vault(
    client: AsyncAnthropic,
    *,
    vault_id: str,
    grants: Sequence[ConnectorTokenRow],
    shared_urls: Collection[str],
    fernet: MultiFernet,
    scope: Scope,
) -> None:
    """Put each of the caller's Daimon-held OAuth grants into their vault, access token only.

    Daimon refreshes the grant, so the copy carries no refresh token for
    Anthropic to spend. Per URL, by the copy's `METADATA_VERSION_KEY` stamp:
    a copy of this grant's version is current; an older stamped copy is
    updated in place, never deleted, so a turn in another thread keeps a
    credential; an unstamped grant (Anthropic-refreshed, signed in before
    Daimon held grants) or the agent's stamped shared token is replaced, since
    a sign-in outranks both; an unstamped static token was not copied from
    anything Daimon stores and stays. Callers hold the vault lock (`mirror_stored_credentials`).

    A stamped copy whose grant is gone (a refused refresh, an erasure, a deleted
    agent) is deleted, so it never outlives the grant it copied. So is a stamped
    copy of the agent's shared token when no token is stored for its URL any more
    (``shared_urls``): that finishes a removal that could not delete it.
    """
    from daimon.core.mcp_oauth.models import ClientRegistration, TokenResponse  # import cycle
    from daimon.core.mcp_oauth.vault import build_mcp_oauth_auth, put_mcp_oauth_credential

    granted = {_url_key(grant.server_url) for grant in grants}
    shared = {_url_key(url) for url in shared_urls}
    slots: dict[str, tuple[str, str, str | None]] = {}
    # Collect first: deleting while the list paginates can skip an entry.
    held = [existing async for existing in list_credentials(client, vault_id, scope=scope)]
    for existing in held:
        if existing.auth.type != "mcp_oauth" and existing.auth.type != "static_bearer":
            continue
        stamp = (existing.metadata or {}).get(METADATA_VERSION_KEY)
        url = _url_key(existing.auth.mcp_server_url)
        if stamp is not None and (
            url not in granted
            if existing.auth.type == "mcp_oauth"
            else url not in shared and is_shared_token_copy(existing, public_url=None)
        ):
            await delete_credential(client, vault_id, existing.id, scope=scope)
            continue
        slots[url] = (existing.id, existing.auth.type, stamp)
    now = dt.datetime.now(dt.UTC)
    for grant in grants:
        version = grant.updated_at.isoformat()
        left = None if grant.expires_at is None else grant.expires_at - now
        tokens = TokenResponse(
            access_token=decrypt_token(fernet, grant.access_token_encrypted),
            expires_in=None if left is None else max(0, int(left.total_seconds())),
        )
        client_registration = ClientRegistration(client_id=grant.client_id)
        found = slots.get(_url_key(grant.server_url))
        if found is not None:
            credential_id, kind, stamp = found
            if stamp == version or (kind == "static_bearer" and stamp is None):
                continue
            if kind == "mcp_oauth" and stamp is not None:
                auth = build_mcp_oauth_auth(
                    mcp_server_url=grant.server_url,
                    tokens=tokens,
                    client=client_registration,
                    token_endpoint=grant.token_endpoint,
                    resource=None,
                    now=now,
                )
                # The URL is immutable: an update naming it is a 400.
                await update_credential(
                    client,
                    vault_id,
                    credential_id,
                    {
                        "auth": {
                            "type": "mcp_oauth",
                            "access_token": tokens.access_token,
                            "expires_at": auth.get("expires_at"),
                        },
                        "metadata": {METADATA_VERSION_KEY: version},
                    },
                    scope=scope,
                )
                continue
        await put_mcp_oauth_credential(
            client,
            vault_id=vault_id,
            mcp_server_url=grant.server_url,
            tokens=tokens,
            client=client_registration,
            token_endpoint=grant.token_endpoint,
            resource=None,
            now=now,
            scope=scope,
            metadata={METADATA_VERSION_KEY: version},
        )


def is_shared_token_copy(
    credential: BetaManagedAgentsCredential, *, public_url: str | None
) -> bool:
    """Whether a vault credential is a copy of the agent's shared token for its server.

    Told by the credential, never by the server's name. Every copy written now carries the
    `METADATA_VERSION_KEY` stamp. A credential Daimon signs carries another `daimon_` mark
    and is never a copy. One with no mark at all is a copy from before the stamp, unless it
    is at an address Daimon signs in to itself: its own server's or GitHub's, where it writes
    the person's repository access unmarked.
    """
    if credential.auth.type != "static_bearer":
        return False
    marks = {key for key in credential.metadata or {} if key.startswith("daimon_")}
    if marks:
        return marks == {METADATA_VERSION_KEY}
    url = credential.auth.mcp_server_url
    return not (same_mcp_url(url, GITHUB_COPILOT_MCP_URL) or _daimon_signs_in(url, public_url))


def _daimon_signs_in(url: str, public_url: str | None, *, server_name: str = "") -> bool:
    """Whether this is Daimon's own server, by name or address, or another address of its own:
    a server it signs in to for people, a relayed connector or its GitHub one."""
    if get_reserved_mcp_rejection(server_name=server_name, url=url, public_url=public_url):
        return True
    return public_url is not None and (
        is_under_mcp_endpoint(url, relay_base(public_url))
        or is_under_mcp_endpoint(url, public_url.rstrip("/") + RELAY_PATH)
        or same_mcp_endpoint(url, github_router_url(public_url))
    )


def shared_token_refusal(
    *, server_name: str, url: str, public_url: str | None, door_names: frozenset[str]
) -> str | None:
    """Why nobody may save a shared token for this server, or None when they may.

    The web app asks it, and chat asks it when a token form is requested and again when it is
    sent. It says nothing about what a
    vault holds: `is_shared_token_copy` tells that.
    """
    if server_name in door_names:
        return DOOR_CONNECTION_REFUSAL
    if _daimon_signs_in(url, public_url, server_name=server_name):
        return OWN_SIGN_IN_REFUSAL
    return None


#: What a person reads when they offer a token for a server Daimon signs in to.
OWN_SIGN_IN_REFUSAL: Final = "Daimon signs in to this server itself, so it takes no shared token."
#: What a person reads after a removal that left copies which all go by themselves.
SHARED_TOKEN_COPIES_WAIT: Final = (
    "Daimon stopped using this token. Some copies of it at Anthropic could not be deleted yet. "
    "Each goes before Claude can use it to answer that person again."
)
#: What they read when a copy may stay: canceling the token is the one step that always helps.
SHARED_TOKEN_COPY_MAY_REMAIN: Final = (
    "Daimon stopped using this token, but a copy of it may remain at Anthropic, where Claude "
    "could still use it. To be sure, cancel the token at the service it came from."
)


async def remove_agent_mcp_token(
    client: AsyncAnthropic,
    *,
    sessionmaker: async_sessionmaker[AsyncSession],
    tenant_id: uuid.UUID,
    agent_id: uuid.UUID,
    mcp_server_url: str,
    public_url: str | None,
) -> str | None:
    """Remove the agent's shared token for one server, with every vault copy of it.

    Every way to remove a shared token goes through here. The stored token goes first, so the
    relay stops using it at once and a mirror that starts later has nothing to copy. Returns
    what to tell the person when copies may be left, else None. A stamped copy needs nobody:
    the per-turn mirror deletes it before the turn uses the vault (`mirror_grants_into_vault`).
    Nothing deletes one from before the stamp, or tells what a vault held that was not read.
    """
    async with agent_mcp_write_lock(
        sessionmaker, tenant_id=tenant_id, agent_id=agent_id
    ) as session:
        await cred_store.delete_credential(
            session, tenant_id=tenant_id, agent_id=agent_id, mcp_server_url=mcp_server_url
        )
    if not anthropic_configured(client):
        return None  # with no Anthropic key there is no vault that could hold one
    try:
        failed = await forget_mirrored_mcp_token(
            client,
            sessionmaker=sessionmaker,
            tenant_id=tenant_id,
            agent_id=agent_id,
            mcp_server_url=mcp_server_url,
            public_url=public_url,
        )
    except anthropic.APIError as err:
        log.warning(
            "mcp_credentials.copies_not_listed",
            agent_id=str(agent_id),
            error=type(err).__name__,
            causes=backend_refusal_causes(err),
        )
        return SHARED_TOKEN_COPY_MAY_REMAIN
    if not failed:
        return None
    return SHARED_TOKEN_COPIES_WAIT if all(failed.values()) else SHARED_TOKEN_COPY_MAY_REMAIN


async def forget_mirrored_mcp_token(
    client: AsyncAnthropic,
    *,
    sessionmaker: async_sessionmaker[AsyncSession],
    tenant_id: uuid.UUID,
    agent_id: uuid.UUID,
    mcp_server_url: str,
    public_url: str | None,
) -> dict[str, bool]:
    """Delete every vault copy of the agent's token for ``mcp_server_url``.

    Run after the stored token is deleted. A copy sits in each caller's vault
    (``daimon-mcp:<account>:<agent>`` and its Slack-turn and held-turn variants,
    the submitter's included) and in each shared thread's. Each would go on its
    owner's next turn anyway; clearing them here means nothing waits on that.

    Only this agent's vaults are read, so another agent's token for the same
    server is never touched. Only copies go (`is_shared_token_copy`): a person's
    own sign-in at that URL and what Daimon signs for itself stay.

    Each vault is cleared under its (account, agent) vault lock, so a mirror
    already holding it finishes first. Every mirror reads the stored tokens
    under that lock (`mirror_stored_credentials`), so none writes a copy back.

    Best effort per vault: after trying all of them, returns the ids of the vaults that
    could not be cleared, each with whether every copy in it is known and stamped.
    """
    # Enumerating vaults needs the platform scope, as the janitor's walk does:
    # a tenant scope only sees vaults it was granted by id. The agent id is
    # derived from the tenant, so the name match keeps this to one tenant.
    listing = platform_scope("daimon.core.agent_mcp_credentials:forget_mirrored_mcp_token")
    agent_vaults: list[tuple[str, uuid.UUID]] = []
    async for vault in list_vaults(client, scope=listing):
        if vault.archived_at is not None:
            continue
        owner = _agent_vault_owner(vault.display_name, agent_id=agent_id)
        if owner is not None:
            agent_vaults.append((vault.id, owner))
    failed: dict[str, bool] = {}
    deleted = 0
    for vault_id, owner in agent_vaults:
        owner_scope = resource_scope(tenant_id=str(tenant_id), account_id=str(owner))
        stamped = False
        try:
            async with hold_agent_vault_lock(sessionmaker, account_id=owner, agent_id=agent_id):
                # Collect first: deleting while the list paginates can skip an entry.
                copies = [
                    existing
                    async for existing in list_credentials(client, vault_id, scope=owner_scope)
                    if existing.auth.type == "static_bearer"
                    and same_mcp_url(existing.auth.mcp_server_url, mcp_server_url)
                    and is_shared_token_copy(existing, public_url=public_url)
                ]
                stamped = all(METADATA_VERSION_KEY in (copy.metadata or {}) for copy in copies)
                for copy in copies:
                    try:
                        await delete_credential(client, vault_id, copy.id, scope=owner_scope)
                    except anthropic.NotFoundError:
                        continue
                    deleted += 1
        except anthropic.NotFoundError:
            continue  # the vault was deleted since it was listed, with everything in it
        except anthropic.APIError as err:
            log.warning(
                "mcp_credentials.copy_delete_failed",
                vault_id=vault_id,
                error=type(err).__name__,
                causes=backend_refusal_causes(err),
            )
            failed[vault_id] = stamped
    log.info(
        "mcp_credentials.copies_deleted",
        agent_id=str(agent_id),
        deleted=deleted,
        failed=len(failed),
    )
    return failed


def _agent_vault_owner(display_name: str, *, agent_id: uuid.UUID) -> uuid.UUID | None:
    """The account or shared owner of one of ``agent_id``'s vaults, else ``None``.

    Matches ``daimon-mcp:<account>:<agent>[:...]`` and
    ``daimon-shared:<owner>:<agent>``; the legacy per-account
    ``daimon-mcp:<account>`` vault has no agent and never matches.
    """
    for prefix in ("daimon-mcp:", SHARED_VAULT_PREFIX):
        if not display_name.startswith(prefix):
            continue
        parts = display_name[len(prefix) :].split(":")
        if len(parts) < 2 or parts[1] != str(agent_id):
            return None
        try:
            return uuid.UUID(parts[0])
        except ValueError:
            return None
    return None


async def _vault_is_live(client: AsyncAnthropic, vault_id: str, *, scope: Scope) -> bool:
    """Whether a cached vault still takes credentials: neither deleted nor archived.

    One retrieve, where `ensure_agent_mcp_vault` walks every vault in the workspace.
    """
    try:
        vault = await retrieve_vault(client, vault_id, scope=scope)
    except anthropic.NotFoundError:
        return False
    return vault.archived_at is None


async def resolve_hidden_mcp_server_names(
    sessionmaker: async_sessionmaker[AsyncSession],
    *,
    tenant_id: uuid.UUID,
    agent_id: uuid.UUID,
    account_id: uuid.UUID,
    server_urls: Mapping[str, str],
    daimon_refreshes: bool = False,
) -> frozenset[str]:
    """The servers to leave off this caller's session, read from the DB.

    `daimon_refreshes` (a non-MA backend) also reads the caller's connector
    tokens, so a grant without one reads as not signed in.

    The OAuth twin of `mirror_credentials_into_vault`: a token stored HERE
    reaches every caller, so the server stays; a grant somebody drove through
    their own browser reaches only them, so it comes off everyone else's
    session (`mcp_personal_servers` decides which is which).

    `server_urls` is the agent's own `{name: url}`. An agent whose URLs
    nobody in the tenant has signed in to costs one indexed read and stops
    there, which is every agent until someone connects an OAuth server.
    """
    if not server_urls:
        return frozenset()
    async with sessionmaker() as session:
        grants = await flows_store.list_completed_grants(
            session, tenant_id=tenant_id, server_urls=server_urls.values()
        )
        if not grants:
            return frozenset()
        credentials = await cred_store.list_credential_revisions(
            session, tenant_id=tenant_id, agent_id=agent_id
        )
        token_urls = (
            await connector_tokens_store.list_connector_token_urls(
                session, tenant_id=tenant_id, agent_id=agent_id, account_id=account_id
            )
            if daimon_refreshes
            else None
        )
    return hidden_mcp_server_names(
        grants,
        agent_id=agent_id,
        account_id=account_id,
        shared_server_urls=[url for _, url, _ in credentials],
        server_urls=server_urls,
        connector_token_urls=token_urls,
    )
