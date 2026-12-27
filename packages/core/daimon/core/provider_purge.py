"""Delete a purged account's sessions at the other model providers.

The erasure saves the OpenAI ones in its work item (`privacy_session_deletes`), and the
scheduler's sweep deletes them until they are gone (`purge.retry_account_provider_delete`).
Only OpenAI sessions can be deleted: the Gemini driver has no session delete, so its
stored interactions stay for Google's own retention, which the privacy policy says.
Each session is deleted with the key and project header it was created under
(`usage_transport`), with the keys file it mounted; a session whose key cannot be
resolved waits, logged, for the key.
"""

from __future__ import annotations

import asyncio
import uuid
from collections.abc import Callable, Iterable

import structlog
from daimon.core.channel_backend import backend_refusal_causes
from daimon.core.stores.mux_erasure import ProviderSession
from daimon.core.turn.replace_binding import ENV_FILE_REF, delete_env_file
from mux.contracts.ids import ChannelRef, ResourceRef, Scope, ThreadRef
from mux.contracts.resources import ProviderBinding
from mux.drivers.openai import (
    BindingLookup,
    MemoryRecoveryJournal,
    MemoryUsageRevisions,
    OpenAIDriver,
)
from mux.errors import MuxError, ProviderError, ScopeViolation
from mux.profiles import MANAGED_AGENTS, PERSISTENT_WORKSPACE
from mux.state.store import SESSION_REF

OPENAI = PERSISTENT_WORKSPACE.provider

log = structlog.get_logger(__name__)


def _only(scope: Scope) -> Callable[[Scope, str, str | None], bool]:
    """The driver acts for this one tenant's erasure and nothing else."""
    return lambda asked, _kind, _id: asked == scope


def _driver(
    tenant_id: uuid.UUID,
    profile: str,
    account_scope_id: str,
    session_id: str,
    *,
    openai_project: str | None,
    erased_account: uuid.UUID | None = None,
    binding: ProviderBinding | None = None,
) -> tuple[Scope, OpenAIDriver, ResourceRef] | None:
    """An OpenAI driver for the session's own key and project, or None when unresolved.

    `openai_project` is the deployment's (`TurnDeps.openai_project`): its code-default
    sessions are reached naming that project. With the `erased_account` and the session's
    saved `binding`, the driver finds the session's own MCP vault as it does in a turn.
    """
    from daimon.core.turn.openai_deployment import usage_transport

    transport = usage_transport(
        str(tenant_id), profile, account_scope_id, openai_project=openai_project
    )
    if transport is None:
        return None
    scope = Scope(
        tenant_id=str(tenant_id),
        account_id="erased" if erased_account is None else str(erased_account),
        principal_id="daimon",
        authorization_id="account-erasure",
    )
    driver = OpenAIDriver(
        transport,
        account_scope_id=account_scope_id,
        profile_id=profile,
        authorization=_only(scope),
        journal=MemoryRecoveryJournal(),
        usage_revisions=MemoryUsageRevisions(),
        binding_lookup=_lookup(scope, binding),
    )
    ref = ResourceRef(
        id=session_id,
        kind="session",
        provider=OPENAI,
        account_scope_id=account_scope_id,
        tenant_id=str(tenant_id),
        account_id=scope.account_id,
    )
    return scope, driver, ref


def _lookup(scope: Scope, binding: ProviderBinding | None) -> BindingLookup | None:
    """The saved binding, for this erasure's scope and its session only."""
    if binding is None:
        return None

    def lookup(asked: Scope, session_id: str) -> ProviderBinding | None:
        if asked != scope:
            raise ScopeViolation(session_id, "erasure binding has a foreign scope")
        return binding if binding.native_refs.get(SESSION_REF) == session_id else None

    return lookup


def _saved_binding(item: ProviderSession, account_id: uuid.UUID) -> ProviderBinding:
    """The binding the erased account's private slot had, rebuilt from its saved refs.

    Only the ids the vault check needs: the driver deletes the vault named in the refs only
    if the binding is the account's own (tenant, account, profile) and the provider still
    names the vault as that account's, under the name saved at creation.
    """
    channel = ChannelRef(tenant_id=str(item.tenant_id), platform="erasure", channel_id="erased")
    return ProviderBinding(
        id=f"erasure:{item.session_id}",
        thread=ThreadRef(channel=channel, thread_id=item.session_id),
        provider=OPENAI,
        profile=item.profile,
        native_refs=dict(item.native_refs),
        generation=0,
        config_revision=0,
        legacy_account_id=str(account_id),
    )


async def delete_released_env_file(
    tenant_id: uuid.UUID, binding: ProviderBinding, *, openai_project: str | None
) -> None:
    """Delete the keys file of the OpenAI session a thread release just let go.

    The session stays for the next provider to read (`turn.carry_over`), but nothing
    mounts its keys again, so they do not stay at the provider. Best effort, logged.
    """
    refs = binding.native_refs
    scope_id, session_id = refs.get("account_scope"), refs.get(SESSION_REF)
    if binding.provider != OPENAI or not scope_id or not session_id or ENV_FILE_REF not in refs:
        return
    opened = _driver(
        tenant_id, binding.profile, scope_id, session_id, openai_project=openai_project
    )
    if opened is None:
        log.info("release.env_file_kept", tenant_id=str(tenant_id))
        return
    scope, driver, ref = opened
    key = f"release-env:{uuid.uuid5(tenant_id, session_id)}"
    await delete_env_file(scope, driver, ref, refs, key=key)


def savable(sessions: Iterable[ProviderSession]) -> tuple[ProviderSession, ...]:
    """The conversations that can be deleted later: OpenAI's, whose key and project are known.

    The Managed Agents ones are found again by the sweep that lists them. The rest are left
    at the provider, which `PRIVACY.md` says, and logged.
    """
    saved: list[ProviderSession] = []
    for item in sessions:
        if item.provider == MANAGED_AGENTS.provider:
            continue
        if item.provider == OPENAI and item.account_scope_id is not None:
            saved.append(item)
        else:
            log.info(
                "purge.provider_session_kept", provider=item.provider, tenant_id=str(item.tenant_id)
            )
    return tuple(saved)


class ProviderNotAnswering(Exception):
    """OpenAI did not answer in time: the rest of its work waits for the next pass."""


#: How long the keys file's delete may take. The session's own delete has the driver's 30 s.
ENV_FILE_WAIT_S = 10.0
# The driver's own answers when OpenAI does not answer: its deadline, and a delete it cannot
# say the outcome of.
_NOT_ANSWERING = frozenset({"session_delete_deadline", "session_delete_outcome_unknown", "408"})


# How the driver's reasons end or begin when a session's vault is not the one the saved refs
# name: another name, or a vault the provider says another account made. It is never deleted.
def _vault_not_ours(error: ScopeViolation) -> bool:
    return error.reason.endswith("identity changed") or error.reason.startswith("foreign account")


async def delete_provider_session(
    item: ProviderSession, *, account_id: uuid.UUID, openai_project: str | None
) -> bool:
    """Delete one OpenAI conversation, its sign-in vault and its keys file. True when all are
    gone.

    A conversation the provider no longer has is gone. False, and logged, when either is
    still there or its key is not set: the work item keeps the entry, which names the keys
    file and the vault, for the next sweep. A vault the provider no longer has is gone; one
    that is not this conversation's (see `_vault_not_ours`) is left and logged. The keys
    file is deleted after a normal end and after a handled error, with a time limit of its
    own, and never while this is being cancelled.
    Raises `ProviderNotAnswering` when OpenAI does not answer: the driver's deadline or
    unknown outcome, a network failure, or the keys file's time limit.
    """
    assert item.account_scope_id is not None
    opened = _driver(
        item.tenant_id,
        item.profile,
        item.account_scope_id,
        item.session_id,
        openai_project=openai_project,
        erased_account=account_id,
        binding=_saved_binding(item, account_id),
    )
    if opened is None:
        log.warning("purge.provider_session_waiting", tenant_id=str(item.tenant_id))
        return False
    scope, driver, ref = opened
    key = f"privacy-delete:{uuid.uuid5(item.tenant_id, item.session_id)}"
    session_gone = True
    try:
        await driver.sessions.delete(scope, ref, key=key)
    except MuxError as error:
        if isinstance(error, ProviderError) and (
            error.native_code in _NOT_ANSWERING or error.category == "transient_network"
        ):
            raise ProviderNotAnswering(error.native_code or error.category) from error
        if isinstance(error, ScopeViolation) and _vault_not_ours(error):
            log.warning("purge.provider_vault_left", tenant_id=str(item.tenant_id))
        elif not (isinstance(error, ProviderError) and error.native_code == "404"):
            session_gone = False
            log.warning(
                "purge.provider_session_failed",
                provider=item.provider,
                tenant_id=str(item.tenant_id),
                error=type(error).__name__,
                causes=backend_refusal_causes(error),
            )
    # No keys stay at the provider, whether or not the session went.
    try:
        async with asyncio.timeout(ENV_FILE_WAIT_S):
            file_gone = await delete_env_file(scope, driver, ref, item.native_refs, key=key)
    except TimeoutError:
        raise ProviderNotAnswering("keys file") from None
    return session_gone and file_gone
