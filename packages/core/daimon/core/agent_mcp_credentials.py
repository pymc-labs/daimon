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

Detaching a server deletes its copies from every vault of the agent
(``forget_mirrored_mcp_token``), since the mirror itself never deletes.

A shared thread has no caller to mirror into, so its session mounts a vault of
the thread's own (``sync_shared_mcp_credentials``) that holds these tokens and
nothing else.

No try/except — exceptions propagate. An empty tuple means "this agent has no
external MCP credentials", never "something broke".
"""

from __future__ import annotations

import datetime as dt
import uuid
from collections.abc import (
    AsyncIterator,
    Callable,
    Collection,
    Mapping,
    MutableMapping,
    Sequence,
)
from contextlib import asynccontextmanager
from dataclasses import dataclass
from typing import TYPE_CHECKING, Final

import anthropic
import structlog
from anthropic import AsyncAnthropic
from cryptography.fernet import MultiFernet
from daimon.core.channel_backend import backend_refusal_causes
from daimon.core.github_credentials import decrypt_token, encrypt_token
from daimon.core.mcp_attach import McpServerReplaceRefusedError
from daimon.core.mcp_personal_servers import hidden_mcp_server_names
from daimon.core.mcp_server_url import canonical_mcp_url, same_mcp_url
from daimon.core.mcp_vault import (
    GITHUB_COPILOT_MCP_URL,
    GITHUB_SOURCE,
    KEY_REACH_METADATA_KEY,
    SHARED_VAULT_PREFIX,
    SOURCE_METADATA_KEY,
    ensure_agent_mcp_vault,
    ensure_shared_mcp_vault,
    hold_agent_vault_lock,
    reach_suffix,
    refresh_agent_mcp_vault,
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
from daimon.core.space_reads import BY_AGENT, KeyReach
from daimon.core.stores import agent_mcp_credentials as cred_store
from daimon.core.stores import connector_tokens as connector_tokens_store
from daimon.core.stores import mcp_oauth_flows as flows_store
from daimon.core.stores.domain import ConnectorTokenRow
from daimon.core.turn_hold import TurnHold
from mux.contracts.ids import Scope
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

if TYPE_CHECKING:
    from anthropic.types.beta import BetaManagedAgentsSession
    from anthropic.types.beta.vaults.beta_managed_agents_credential import (
        BetaManagedAgentsCredential,
    )
    from daimon.core.config import McpSettings
    from daimon.core.session_snapshot import SessionSnapshot

log = structlog.get_logger(__name__)

# Stamped on every credential this module writes, so a later turn can tell
# whether a vault's credential carries the token currently in the DB. The value
# is the DB row's ``updated_at``, so both sides of the comparison come from OUR
# clock — no dependence on MA's, and nothing derived from the token itself.
# An unstamped credential (written before this existed, or by
# ``add_external_mcp_credential``) reads as "unknown version" and is refreshed
# once, which self-heals vaults already holding a stale token.
METADATA_VERSION_KEY = "daimon_token_version"

#: Beside the version, the saved row a copy was made from (`ResolvedMcpCredential.row`): which
#: key it is. Two saved keys for one server, in different Spaces, can share a version; only
#: the row tells their copies apart (`held_keys_still_reached`). A copy stamped before this
#: existed has no row, and its key can't be known.
METADATA_ROW_KEY = "daimon_token_row"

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
    row: uuid.UUID | None = None
    """The saved row it was read from, stamped on its copy (`METADATA_ROW_KEY`)."""


def _stamp(cred: ResolvedMcpCredential) -> dict[str, str]:
    """A copy's metadata: the version, and the row where it is known."""
    stamp = {METADATA_VERSION_KEY: cred.version}
    if cred.row is not None:
        stamp[METADATA_ROW_KEY] = str(cred.row)
    return stamp


async def _lock_agent_credentials(
    session: AsyncSession, *, tenant_id: uuid.UUID, agent_id: uuid.UUID
) -> None:
    """Serialize every agent-scoped token write for one agent, until commit."""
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
) -> None:
    """Write the agent-wide token inside a session from `agent_mcp_write_lock`.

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
        await cred_store.replace_token_by_id(session, id=same[0].id, encrypted_token=encrypted)
        for extra in same[1:]:
            await cred_store.delete_credential_by_id(session, id=extra.id)
        return
    await cred_store.upsert_credential(
        session,
        tenant_id=tenant_id,
        agent_id=agent_id,
        # Stored verbatim so it matches the URL attached to the agent spec;
        # every comparison uses `canonical_mcp_url`.
        mcp_server_url=mcp_server_url,
        encrypted_token=encrypted,
    )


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
            row=row.id,
        )
        for row in rows
    )


async def mirror_credentials_into_vault(
    client: AsyncAnthropic,
    *,
    vault_id: str,
    credentials: tuple[ResolvedMcpCredential, ...],
    scope: Scope | None = None,
    by_row: bool = False,
) -> None:
    """Bring ``vault_id`` in line with the agent's stored credentials.

    ``by_row`` (On, where two Spaces' keys for one server can share a version): a copy is
    current only when its row stamp (`METADATA_ROW_KEY`) names the same saved row too; a
    copy without one is updated in place once, so it carries it. Below On the version alone
    decides, as before, and the row is stamped only with a write that happens anyway.

    Three cases per stored credential, decided by the ``METADATA_VERSION_KEY``
    stamp on the vault's credential at that URL:

    - nothing at that URL → create it (the caller who never had one)
    - stamp differs, or is absent → the token was rotated (or the credential
      predates the stamp) → update it in place
    - stamp matches → already current, no call

    **Never deletes.** Rotation is an in-place ``credentials.update``: MA accepts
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
                by_row=by_row,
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
                by_row=by_row,
            )


async def _read_vault_slots(
    client: AsyncAnthropic,
    *,
    vault_id: str,
    scope: Scope,
) -> tuple[dict[str, tuple[str, str | None, str | None]], set[str]]:
    """One list call: static credentials by URL key (id, stamped version, stamped row),
    and the URL keys a person's `mcp_oauth` grant holds."""
    existing_by_url: dict[str, tuple[str, str | None, str | None]] = {}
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
            metadata.get(METADATA_ROW_KEY),
        )
    return existing_by_url, held_by_grant


async def _mirror_one(
    client: AsyncAnthropic,
    *,
    vault_id: str,
    cred: ResolvedMcpCredential,
    found: tuple[str, str | None, str | None] | None,
    held_by_grant: bool,
    scope: Scope,
    by_row: bool = False,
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
                    "metadata": _stamp(cred),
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
    credential_id, stamped_version, stamped_row = found
    if stamped_version == cred.version and (
        not by_row or cred.row is None or stamped_row == str(cred.row)
    ):
        return
    await update_credential(
        client,
        vault_id,
        credential_id,
        {
            "auth": {"type": "static_bearer", "token": cred.token},
            "metadata": _stamp(cred),
        },
        scope=scope,
    )


def _url_key(url: str) -> str:
    """Dict key: the canonical form `same_server_url` compares on."""
    return canonical_mcp_url(url)


@dataclass(frozen=True)
class KeysFileHeld:
    """The keys file (`.env`) a session mounts, by what its record says: `mounted` False
    for none, else the stamp of its bytes (`SessionSnapshot.env_sha256`), None where the
    record does not say."""

    mounted: bool
    sha256: str | None = None

    @classmethod
    def of(cls, recorded: SessionSnapshot | None) -> KeysFileHeld | None:
        """From a session's record; None where there is no record to read it from."""
        if recorded is None:
            return None
        if recorded.env_sha256 is not None:
            return cls(True, recorded.env_sha256)
        mounted = recorded.env_file_id is not None or recorded.env_resource_id is not None
        return cls(mounted)


#: A session that mounts no keys file.
NO_KEYS_FILE: Final = KeysFileHeld(False)


def _keys_file_still_reached(held: KeysFileHeld | None, reached_sha256: str | None) -> bool:
    """Whether the keys file a session mounts is still within reach: none is mounted, or
    its stamp is the stamp of the file its place reaches now. A file whose stamp is not
    known, or differs (a key out of reach now, or one changed since), is not."""
    if held is None:
        return False
    if not held.mounted:
        return True
    return held.sha256 is not None and held.sha256 == reached_sha256


async def held_keys_still_reached(
    client: AsyncAnthropic,
    *,
    session: BetaManagedAgentsSession,
    reach: KeyReach | None,
    keys_file: KeysFileHeld | None,
    reached_keys_file: str | None,
    sessionmaker: async_sessionmaker[AsyncSession],
    tenant_id: uuid.UUID,
    agent_id: uuid.UUID,
    account_id: uuid.UUID,
    scope: Scope,
) -> bool:
    """Whether every key `session` holds is one `reach` still holds, in its vaults and in
    its keys file: the test for running a move's checkpoint turn on a replaced session,
    which sends with the keys and the file that session was made with
    (`workspace_transfer.transfer_workspace`).

    The keys file (`keys_file`, from the session's record) counts as still held when none
    is mounted, or when its stamp is `reached_keys_file`, the stamp of the file the place
    reaches now (`space_reads.session_env_rows`, as `desired_snapshot_for` stamps it). A
    stamp proves the same bytes and nothing less, so a file that differs (a key out of
    reach now, or one changed since it was mounted), or one whose stamp the record lacks,
    is not.

    The vaults are read from the data the mirror uses: their own copies, against what the
    resolver names for `reach` (`space_reads.vault_key_revisions`,
    `space_reads.vault_sign_ins`). Per server the session can reach, a copy of a saved key
    is still held when `reach` holds that same saved row at the same version
    (`METADATA_ROW_KEY`, `METADATA_VERSION_KEY`); a copy of a sign-in, when `reach` holds
    the person's sign-in there. Left out by what they are, never by a server's address a
    saved key can share: a GitHub App's repository tokens (environment variables), Daimon's
    own credentials, and the GitHub credentials Daimon makes for a session
    (`mcp_vault.GITHUB_SOURCE`).
    False wherever the old contents can't be known: no value for the switch, a vault the
    provider won't list, or a copy whose key can't be told (no stamp, or no row)."""
    from anthropic.types.beta.vaults.beta_managed_agents_environment_variable_auth_response import (
        BetaManagedAgentsEnvironmentVariableAuthResponse,
    )
    from daimon.core import space_reads

    if reach is None or reach.mode == "none":
        return False
    if not _keys_file_still_reached(keys_file, reached_keys_file):
        return False
    servers = {_url_key(server.url) for server in session.agent.mcp_servers}
    async with sessionmaker() as db:
        saved = {
            (str(row), _url_key(url), at.isoformat())
            for row, url, at in await space_reads.vault_key_revisions(
                db, reach=reach, tenant_id=tenant_id, agent_id=agent_id
            )
        }
    signed_in = {
        _url_key(row.server_url)
        for row in await space_reads.vault_sign_ins(
            sessionmaker, reach=reach, tenant_id=tenant_id, agent_id=agent_id, account_id=account_id
        )
    }
    try:
        for vault_id in session.vault_ids:
            async for held in list_credentials(client, vault_id, scope=scope):
                if _made_by_daimon(held):
                    continue
                auth, metadata = held.auth, held.metadata or {}
                assert not isinstance(auth, BetaManagedAgentsEnvironmentVariableAuthResponse)
                url = _url_key(auth.mcp_server_url)
                if url not in servers:
                    continue
                stamp = metadata.get(METADATA_VERSION_KEY)
                if stamp is None:
                    return False
                if (
                    auth.type == "static_bearer"
                    and (metadata.get(METADATA_ROW_KEY), url, stamp) not in saved
                ):
                    return False
                if auth.type == "mcp_oauth" and url not in signed_in:
                    return False
    except anthropic.APIError as error:
        log.warning(
            "mcp_credentials.held_keys_unread",
            session_id=session.id,
            error=type(error).__name__,
            causes=backend_refusal_causes(error),
        )
        return False
    return True


def _made_by_daimon(held: BetaManagedAgentsCredential) -> bool:
    """Whether a vault credential is one Daimon makes that is no saved key, by what it is:
    a GitHub App's repository token (an environment variable), Daimon's own credential
    (its relay's included), or a GitHub credential Daimon made for a session
    (`mcp_vault.GITHUB_SOURCE`). Never by its server's address, which a saved key can
    share."""
    from anthropic.types.beta.vaults.beta_managed_agents_environment_variable_auth_response import (
        BetaManagedAgentsEnvironmentVariableAuthResponse,
    )

    metadata = held.metadata or {}
    return (
        isinstance(held.auth, BetaManagedAgentsEnvironmentVariableAuthResponse)
        or "daimon_chat_identity" in metadata
        or metadata.get(SOURCE_METADATA_KEY) == GITHUB_SOURCE
    )


async def _issued_to(
    sessionmaker: async_sessionmaker[AsyncSession],
    held: Sequence[BetaManagedAgentsCredential],
    *,
    owner: uuid.UUID,
    tenant_id: uuid.UUID,
    agent_id: uuid.UUID,
) -> bool:
    """Whether the vault holding `held` carries a Daimon credential Daimon's own token
    record (`stores.mcp_tokens`) says it issued to `owner`, for this agent and workspace."""
    from daimon.core.stores.mcp_tokens import get_mcp_token

    for credential in held:
        metadata = credential.metadata or {}
        jti = metadata.get("daimon_chat_jti")
        if metadata.get("daimon_chat_identity") != str(agent_id) or jti is None:
            continue
        try:
            token_id = uuid.UUID(jti)
        except ValueError:
            continue
        async with sessionmaker() as db:
            row = await get_mcp_token(db, jti=token_id)
        if (
            row is not None
            and row.account_id == owner
            and row.tenant_id == tenant_id
            and row.agent_id == str(agent_id)
        ):
            return True
    return False


async def _mounted_key_vaults(
    client: AsyncAnthropic,
    session: BetaManagedAgentsSession,
    *,
    sessionmaker: async_sessionmaker[AsyncSession],
    tenant_id: uuid.UUID,
    agent_id: uuid.UUID,
    scope: Scope,
) -> list[tuple[str, bool, uuid.UUID]]:
    """Each vault `session` mounts, by the kinds Daimon makes: the ones of the agent's keys,
    as (vault id, a shared thread's, owner), whose owner Daimon's own records confirm.

    - A person's (`daimon-mcp:`): the session's own account stamp (`MA_METADATA_KEY_ACCOUNT`,
      written when Daimon made it), or the token record of the Daimon credential inside
      it (`_issued_to`), names the owner its name gives.
    - A shared thread's (`daimon-shared:`): a shared thread still bound
      (`shared_threads.bound_shared_owners`) has that owner.
    - Any other holds no saved key, and needs no refill when keys change, when every
      credential in it is one Daimon makes that is no saved key (`_made_by_daimon`): the
      GitHub vault a session gets (`github_app_session.create_session_vault`: repository
      tokens, GitHub's credential and Daimon's, renewed by the App's own rotation) and a
      relay vault (Daimon's relay credentials, renewed by `refresh_relay_vault`).

    Anything else raises `space_reads.KeysNotRefreshed`: a vault that can hold keys whose
    owner Daimon can't confirm is never sent with. A vault gone at the provider sends
    nothing and is left out."""
    from daimon.core import space_reads
    from daimon.core.defaults.metadata import MA_METADATA_KEY_ACCOUNT
    from daimon.core.shared_threads import bound_shared_owners

    stamped = (session.metadata or {}).get(MA_METADATA_KEY_ACCOUNT)
    shared_owners: set[str] | None = None
    found: list[tuple[str, bool, uuid.UUID]] = []
    for vault_id in dict.fromkeys(session.vault_ids):
        try:
            vault = await retrieve_vault(client, vault_id, scope=scope)
        except anthropic.NotFoundError:
            continue
        held = [credential async for credential in list_credentials(client, vault_id, scope=scope)]
        owner = _agent_vault_owner(vault.display_name, agent_id=agent_id)
        if owner is not None and vault.display_name.startswith(SHARED_VAULT_PREFIX):
            if shared_owners is None:
                async with sessionmaker() as db:
                    shared_owners = await bound_shared_owners(db, tenant_id=tenant_id)
            if str(owner) in shared_owners:
                found.append((vault_id, True, owner))
                continue
        elif owner is not None:
            if stamped == str(owner) or await _issued_to(
                sessionmaker, held, owner=owner, tenant_id=tenant_id, agent_id=agent_id
            ):
                found.append((vault_id, False, owner))
                continue
        elif all(_made_by_daimon(credential) for credential in held):
            continue
        log.warning("mcp_credentials.mounted_vault_unconfirmed", session_id=session.id)
        raise space_reads.KeysNotRefreshed()
    return found


async def mirror_continued_session(
    client: AsyncAnthropic,
    *,
    session: BetaManagedAgentsSession,
    reach: KeyReach,
    sessionmaker: async_sessionmaker[AsyncSession],
    fernet: MultiFernet | None,
    mcp: McpSettings | None,
    tenant_id: uuid.UUID,
    agent_id: uuid.UUID,
    account_id: uuid.UUID | None,
    now: Callable[[], dt.datetime],
    hold: TurnHold | None = None,
    vault_ids: McpVaultIds | None = None,
    exclude_github_copilot: bool = False,
    below_on: bool = False,
) -> None:
    """Before a session is continued without being composed again (a workflow step on its
    lane's session, an agent chat, an operator's run), make its vault hold what `reach`
    names, as a chat thread's reuse does (`session_preparation`).

    A session made for other keys (`KEY_REACH_METADATA_KEY`) is refused with
    `space_reads.KeysMoved` before anything is sent: its vault can't change, and it must
    never run with keys its place no longer reaches. On, every vault the session mounts is
    classified by the kinds Daimon makes, its owner confirmed by Daimon's own records
    (`_mounted_key_vaults`), whatever account the caller has: a shared thread's session has
    none, and its vault is the thread's. Each vault of the agent's keys is filled again by
    its own id, never one found by name, a person's with its Daimon credential renewed. So
    a key removed from a Space leaves before the first send, and one added arrives. A
    mounted vault Daimon can't classify, or can't fill (no key to open the saved keys with),
    refuses the session (`space_reads.KeysNotRefreshed`). With no value for the switch
    nothing is checked or written, as at a chat turn; the clock (`now`) is read only for a
    write. Below On the path does what it did before Spaces: a mirror only where it always
    had one (`below_on`)."""
    from daimon.core import space_reads

    if reach.mode == "none":
        return
    if reach.key != (session.metadata or {}).get(KEY_REACH_METADATA_KEY):
        raise space_reads.KeysMoved()
    signs = mcp is not None and mcp.public_url is not None and mcp.jwt_secret is not None
    if reach.mode == "by agent":
        if (
            below_on
            and fernet is not None
            and account_id is not None
            and signs
            and session.vault_ids
        ):
            assert mcp is not None and mcp.public_url is not None and mcp.jwt_secret is not None
            await sync_agent_mcp_credentials(
                client,
                sessionmaker=sessionmaker,
                fernet=fernet,
                tenant_id=tenant_id,
                agent_id=agent_id,
                account_id=account_id,
                jwt_secret=mcp.jwt_secret.get_secret_value().encode(),
                public_url=str(mcp.public_url),
                now=now(),
                exclude_github_copilot=exclude_github_copilot,
                vault_ids=vault_ids,
                hold=hold,
                reach=reach,
            )
        return
    mounted = await _mounted_key_vaults(
        client,
        session,
        sessionmaker=sessionmaker,
        tenant_id=tenant_id,
        agent_id=agent_id,
        scope=resource_scope(
            tenant_id=str(tenant_id),
            account_id=str(account_id) if account_id is not None else "service",
        ),
    )
    if not mounted:
        return
    if fernet is None:
        raise space_reads.KeysNotRefreshed()
    for vault_id, shared, owner in mounted:
        # The exact vault mounted, never one found by its name: two can share a name.
        scope = resource_scope(tenant_id=str(tenant_id), account_id=str(owner))
        if not shared and signs:
            assert mcp is not None and mcp.public_url is not None and mcp.jwt_secret is not None
            await refresh_agent_mcp_vault(
                client,
                vault_id=vault_id,
                account_id=owner,
                agent_id=agent_id,
                jwt_secret=mcp.jwt_secret.get_secret_value().encode(),
                public_url=str(mcp.public_url),
                now=now(),
                session_factory=sessionmaker,
                scope=scope,
                hold=hold,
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
            exclude_github_copilot=exclude_github_copilot or shared,
            prune=shared,
            reach=reach,
        )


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
    reach: KeyReach = BY_AGENT,
) -> None:
    """Ensure this caller's vault holds the agent's external MCP credentials.

    ``reach`` is what the vault holds and which one it is (`space_reads.key_reach`). A
    switch with no value changes nothing: the session keeps its vault as it was.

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
    if reach.mode == "none":
        return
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
            reach=reach.key,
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
            reach=reach,
        )

    if vault_ids is None or hold is not None or slack_turn_context_id is not None:
        await mirror(await ensure())
        return
    key = (account_id, agent_id, public_url + reach_suffix(reach.key))
    vault_id = vault_ids.get(key)
    if vault_id is None or not await _vault_is_live(client, vault_id, scope=scope):
        vault_ids[key] = vault_id = await ensure()
    await mirror(vault_id)


async def sync_shared_mcp_credentials(
    client: AsyncAnthropic,
    *,
    sessionmaker: async_sessionmaker[AsyncSession],
    fernet: MultiFernet,
    tenant_id: uuid.UUID,
    agent_id: uuid.UUID,
    owner: uuid.UUID,
    exclude_github_copilot: bool = False,
    reach: KeyReach = BY_AGENT,
) -> str:
    """Get-or-create a shared thread's vault and fill it with the agent's shared tokens:
    below On the agent's, On the ones the thread's place reaches (``reach``).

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
        client,
        owner=owner,
        agent_id=agent_id,
        session_factory=sessionmaker,
        scope=scope,
        reach=reach.key,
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
        reach=reach,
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
    reach: KeyReach = BY_AGENT,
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
    if reach.mode == "none":
        return
    scope = resource_scope(tenant_id=str(tenant_id), account_id=str(owner))
    key = (owner, agent_id, SHARED_VAULT_PREFIX + reach_suffix(reach.key))
    mounted = tuple(dict.fromkeys(mounted_vault_ids))
    vault_id = None if vault_ids is None else vault_ids.get(key)
    if vault_id is None or vault_id not in mounted:
        vault_id = None
        name = shared_vault_name(owner, agent_id, reach.key)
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
        reach=reach,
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
    reach: KeyReach = BY_AGENT,
) -> None:
    """Copy the stored tokens ``reach`` names into ``vault_id``, read under its vault lock:
    below On the agent's, On the ones its place reaches (`space_reads.vault_contents`).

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
    Daimon holds (`mirror_grants_into_vault`), refreshed first when near expiry. On, a
    saved key copied there before that its place no longer reaches is deleted, so a
    closing edit holds from the next turn. A switch with no value writes nothing.
    """
    from daimon.core import space_reads
    from daimon.core.mcp_oauth.connector_tokens import refresh_due_grants  # import cycle

    if reach.mode == "none":
        return
    if not prune:
        await refresh_due_grants(
            sessionmaker,
            tenant_id=tenant_id,
            rows=await space_reads.vault_sign_ins(
                sessionmaker,
                reach=reach,
                tenant_id=tenant_id,
                agent_id=agent_id,
                account_id=lock_account_id,
            ),
            fernet=fernet,
        )
    async with hold_agent_vault_lock(
        sessionmaker, account_id=lock_account_id, agent_id=agent_id
    ) as locked:
        credentials, grants = await space_reads.vault_contents(
            locked,
            fernet,
            reach=reach,
            tenant_id=tenant_id,
            agent_id=agent_id,
            account_id=None if prune else lock_account_id,
        )
        if not prune:
            await mirror_grants_into_vault(
                client,
                vault_id=vault_id,
                grants=grants,
                fernet=fernet,
                scope=scope,
                keep_saved=None
                if reach.mode == "by agent"
                else frozenset(c.mcp_server_url for c in credentials),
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
            client,
            vault_id=vault_id,
            credentials=credentials,
            scope=scope,
            by_row=reach.mode != "by agent",
        )


async def mirror_grants_into_vault(
    client: AsyncAnthropic,
    *,
    vault_id: str,
    grants: Sequence[ConnectorTokenRow],
    fernet: MultiFernet,
    scope: Scope,
    keep_saved: Collection[str] | None = None,
) -> None:
    """Put each of the caller's Daimon-held OAuth grants into their vault, access token only.

    ``keep_saved`` (On) are the saved keys the vault's place reaches: a stamped copy of
    any other saved key is deleted in the same pass, with no extra list call.

    Daimon refreshes the grant, so the copy carries no refresh token for
    Anthropic to spend. Per URL, by the copy's `METADATA_VERSION_KEY` stamp:
    a copy of this grant's version is current; an older stamped copy is
    updated in place, never deleted, so a turn in another thread keeps a
    credential; an unstamped grant (Anthropic-refreshed, signed in before
    Daimon held grants) or the agent's stamped shared token is replaced, since
    a sign-in outranks both; an unstamped static token is the person's own
    pasted one and stays. Callers hold the vault lock (`mirror_stored_credentials`).

    A stamped copy whose grant is gone (a refused refresh, an erasure, a deleted
    agent) is deleted, so it never outlives the grant it copied.
    """
    from daimon.core.mcp_oauth.models import ClientRegistration, TokenResponse  # import cycle
    from daimon.core.mcp_oauth.vault import build_mcp_oauth_auth, put_mcp_oauth_credential

    granted = {_url_key(grant.server_url) for grant in grants}
    kept = None if keep_saved is None else {_url_key(url) for url in keep_saved}
    slots: dict[str, tuple[str, str, str | None]] = {}
    async for existing in list_credentials(client, vault_id, scope=scope):
        if existing.auth.type != "mcp_oauth" and existing.auth.type != "static_bearer":
            continue
        stamp = (existing.metadata or {}).get(METADATA_VERSION_KEY)
        url = _url_key(existing.auth.mcp_server_url)
        if existing.auth.type == "mcp_oauth" and stamp is not None and url not in granted:
            await delete_credential(client, vault_id, existing.id, scope=scope)
            continue
        if (
            kept is not None
            and existing.auth.type == "static_bearer"
            and stamp is not None
            and url not in kept
            and url not in granted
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


async def forget_mirrored_mcp_token(
    client: AsyncAnthropic,
    *,
    sessionmaker: async_sessionmaker[AsyncSession],
    tenant_id: uuid.UUID,
    agent_id: uuid.UUID,
    mcp_server_url: str,
) -> tuple[str, ...]:
    """Delete every vault copy of the agent's token for ``mcp_server_url``.

    Run after the stored token is deleted: the mirror only ever creates or
    updates, so the copy in each caller's vault (``daimon-mcp:<account>:<agent>``
    and its Slack-turn and held-turn variants, the submitter's included) would
    otherwise outlive the detach and authenticate a later re-attach at the
    same URL. A shared thread's vault is pruned on its next use anyway, and is
    cleared here too so nothing waits on that.

    Only this agent's vaults are read, so another agent's token for the same
    server is never touched. Only ``static_bearer`` credentials go: a person's
    own ``mcp_oauth`` sign-in at that URL is theirs, not a copy.

    Each vault is cleared under its (account, agent) vault lock, so a mirror
    already holding it finishes first. Every mirror reads the stored tokens
    under that lock (`mirror_stored_credentials`), so none writes a copy back.

    Best effort per vault: returns the ids of vaults whose copy could not be
    deleted, after trying all of them.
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
    failed: list[str] = []
    deleted = 0
    for vault_id, owner in agent_vaults:
        owner_scope = resource_scope(tenant_id=str(tenant_id), account_id=str(owner))
        try:
            async with hold_agent_vault_lock(sessionmaker, account_id=owner, agent_id=agent_id):
                # Collect first: deleting while the list paginates can skip an entry.
                copies = [
                    existing.id
                    async for existing in list_credentials(client, vault_id, scope=owner_scope)
                    if existing.auth.type == "static_bearer"
                    and same_mcp_url(existing.auth.mcp_server_url, mcp_server_url)
                ]
                for credential_id in copies:
                    try:
                        await delete_credential(client, vault_id, credential_id, scope=owner_scope)
                    except anthropic.NotFoundError:
                        continue
                    deleted += 1
        except anthropic.APIError as err:
            log.warning(
                "mcp_credentials.copy_delete_failed",
                vault_id=vault_id,
                error=type(err).__name__,
                causes=backend_refusal_causes(err),
            )
            failed.append(vault_id)
    log.info(
        "mcp_credentials.copies_deleted",
        agent_id=str(agent_id),
        deleted=deleted,
        failed=len(failed),
    )
    return tuple(failed)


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
    shared_urls: Collection[str] | None = None,
) -> frozenset[str]:
    """The servers to leave off this caller's session, read from the DB.

    `shared_urls` are the servers with a shared key, when the caller read them already
    (by place: `space_reads.hidden_server_names`); None reads the agent's own.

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
        shared = (
            [url for _, url, _ in await cred_store.list_credential_revisions(
                session, tenant_id=tenant_id, agent_id=agent_id
            )]
            if shared_urls is None
            else list(shared_urls)
        )  # fmt: skip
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
        shared_server_urls=shared,
        server_urls=server_urls,
        connector_token_urls=token_urls,
    )
