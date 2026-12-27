"""Find and archive orphan daimon-mcp vaults.

Handles two display-name formats:
  - Legacy per-account:  ``daimon-mcp:<account_uuid>``
  - Per-agent (current): ``daimon-mcp:<account_uuid>:<agent_uuid>``

Also archives a session's own relay vault (``daimon-relay:<account>:<agent>``)
once no live session mounts it, and deletes a shared thread's vault
(``daimon-shared:<owner>:<agent>``) once its thread has no binding slot left
(``archive_idle_relay_vaults``, scheduled).

In both cases the *account id* is the first ':'-delimited segment after
the ``daimon-mcp:`` prefix. Orphan classification is at account granularity
only: a per-agent vault whose account is live is kept even if that specific
agent has been deleted (forward-only, no per-agent reapage — see W1 in the
context doc). A per-account vault whose account is gone is an orphan.

``ensure_mcp_vault`` (now ``ensure_agent_mcp_vault``) creates one vault per
daimon agent, named ``daimon-mcp:<account_uuid>:<agent_uuid>``. When an
account row is removed from the DB (or was never persisted), its vaults
linger on MA forever — nothing ever attaches a session to them, so the
warm-path rebind never fires and stale credentials never self-heal. This
janitor archives those orphan vaults.

Pure logic lives in ``partition_orphan_vault_ids``; the shell wires the
SDK list + DB account lookup + archive calls together. CLI integration
is a separate concern (a future ``daimon mcp janitor`` command).
"""

from __future__ import annotations

import datetime as dt
import uuid
from collections.abc import Sequence
from dataclasses import dataclass
from typing import cast

import structlog
from anthropic import AsyncAnthropic
from anthropic.types.beta import BetaManagedAgentsVault
from daimon.core.anthropic_guard import anthropic_configured
from daimon.core.mcp_vault import RELAY_VAULT_PREFIX, SHARED_VAULT_PREFIX
from daimon.core.mux_backend import platform_scope
from daimon.core.mux_compat import archive_vault, delete_vault, list_vaults
from daimon.core.session_ports_compat import mounted_live_vault_ids
from daimon.core.shared_threads import bound_shared_owners
from daimon.core.stores.accounts import load_live_account_ids
from mux.contracts.ids import Scope
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

_log = structlog.get_logger(__name__)

_DISPLAY_PREFIX = "daimon-mcp:"
#: A relay vault is created just before its session; this long it is never idle.
RELAY_VAULT_GRACE = dt.timedelta(minutes=10)


@dataclass(frozen=True)
class JanitorReport:
    """One pass of the janitor.

    `orphan_vault_ids`: the canonical answer — vaults whose `account_id` is
    not in the accounts table at the moment of scan.
    `archived_vault_ids`: subset actually archived (empty in dry_run).
    `unparseable_vault_ids`: daimon-mcp:* vaults whose first suffix segment
    is not a UUID — left alone; logged for an operator to inspect.
    Handles both ``daimon-mcp:<account>`` and ``daimon-mcp:<account>:<agent>``
    formats; the account id is always the first ':'-delimited segment.
    """

    orphan_vault_ids: list[str]
    archived_vault_ids: list[str]
    unparseable_vault_ids: list[str]


def partition_orphan_vault_ids(
    vaults: list[BetaManagedAgentsVault],
    *,
    live_account_ids: set[uuid.UUID],
) -> tuple[list[str], list[str]]:
    """Pure partition: (orphans, unparseable) by display_name + live set.

    Handles two display-name formats:
      - Legacy per-account:  ``daimon-mcp:<account_uuid>``
      - Per-agent (current): ``daimon-mcp:<account_uuid>:<agent_uuid>``

    In both cases the account id is the **first** ':'-delimited segment of
    the suffix. Orphan classification is at account granularity only (W1):
    a per-agent vault whose account is live is kept even if the specific
    agent was deleted — forward-only, no per-agent reapage.

    Vaults whose ``display_name`` doesn't start with ``daimon-mcp:`` are
    irrelevant (not ours) and filtered out entirely. Of the daimon-mcp:*
    ones:
      - First suffix segment is a UUID AND uuid is in live_account_ids → not returned.
      - First suffix segment is a UUID AND uuid is NOT in live_account_ids → orphan.
      - First suffix segment isn't a UUID → unparseable.
    """
    orphans: list[str] = []
    unparseable: list[str] = []
    for v in vaults:
        if not v.display_name.startswith(_DISPLAY_PREFIX):
            continue
        suffix = v.display_name[len(_DISPLAY_PREFIX) :]
        account_segment = suffix.split(":", 1)[0]
        try:
            account_id = uuid.UUID(account_segment)
        except ValueError:
            unparseable.append(v.id)
            continue
        if account_id not in live_account_ids:
            orphans.append(v.id)
    return orphans, unparseable


def _created_at(vault: BetaManagedAgentsVault) -> dt.datetime:
    # Listed vaults are built without validation, so the time may still be text.
    value = cast(object, vault.created_at)
    return value if isinstance(value, dt.datetime) else dt.datetime.fromisoformat(str(value))


def relay_vault_candidates(
    vaults: Sequence[BetaManagedAgentsVault], *, now: dt.datetime
) -> list[str]:
    """Unarchived relay vaults older than `RELAY_VAULT_GRACE`."""
    return [
        v.id
        for v in vaults
        if v.display_name.startswith(RELAY_VAULT_PREFIX)
        and v.archived_at is None
        and _created_at(v) <= now - RELAY_VAULT_GRACE
    ]


async def _idle_relay_vault_ids(
    client: AsyncAnthropic,
    vaults: Sequence[BetaManagedAgentsVault],
    *,
    now: dt.datetime,
    scope: Scope,
) -> list[str]:
    candidates = relay_vault_candidates(vaults, now=now)
    if not candidates:
        return []
    mounted = await mounted_live_vault_ids(client, scope=scope)
    return [vault_id for vault_id in candidates if vault_id not in mounted]


async def _unbound_shared_vault_ids(
    vaults: Sequence[BetaManagedAgentsVault],
    *,
    session_factory: async_sessionmaker[AsyncSession],
    now: dt.datetime,
) -> list[str]:
    """Old shared-thread vaults whose thread has no binding slot (swept or erased).
    Matched by owner only, never by agent. They mirror stored tokens, so a thread
    that comes back gets a fresh one."""
    shared = [
        v
        for v in vaults
        if v.display_name.startswith(SHARED_VAULT_PREFIX)
        and _created_at(v) <= now - RELAY_VAULT_GRACE
    ]
    if not shared:
        return []
    async with session_factory() as session:
        owners = await bound_shared_owners(session)
    return [v.id for v in shared if v.display_name.split(":")[1] not in owners]


async def archive_idle_relay_vaults(
    client: AsyncAnthropic, *, session_factory: async_sessionmaker[AsyncSession], now: dt.datetime
) -> list[str]:
    """Archive relay vaults no live session mounts, and delete shared-thread vaults with
    no binding slot that none mounts; returns the archived relay vaults' ids.

    A keyless install has no vaults at Anthropic to list, so it makes no call."""
    if not anthropic_configured(client):
        return []
    scope = platform_scope("mcp_vault_janitor.archive_idle_relay_vaults")
    vaults = [v async for v in list_vaults(client, scope=scope)]
    relay = relay_vault_candidates(vaults, now=now)
    shared = await _unbound_shared_vault_ids(vaults, session_factory=session_factory, now=now)
    if not relay and not shared:
        return []
    mounted = await mounted_live_vault_ids(client, scope=scope)
    idle = [vault_id for vault_id in relay if vault_id not in mounted]
    for vault_id in idle:
        _log.info("mcp_vault_janitor.archive_relay", vault_id=vault_id)
        await archive_vault(client, vault_id, scope=scope)
    for vault_id in shared:
        if vault_id not in mounted:
            _log.info("mcp_vault_janitor.delete_shared", vault_id=vault_id)
            await delete_vault(client, vault_id, scope=scope)
    return idle


async def archive_orphan_mcp_vaults(
    client: AsyncAnthropic,
    *,
    session_factory: async_sessionmaker[AsyncSession],
    now: dt.datetime,
    dry_run: bool = True,
) -> JanitorReport:
    """List daimon-mcp:* vaults, cross-reference with accounts, archive orphans.

    Safe by default (`dry_run=True`): returns the orphan list without
    touching MA. Pass `dry_run=False` to actually archive.

    Read-after-write semantics: the live_account_ids set is sampled once at
    the start of the run. A race where an account is created between scan
    and archive would (worst case) archive a vault that just-now had a real
    owner — but `ensure_mcp_vault` will recreate it on first session and
    nothing is lost beyond a few credentials that the warm-path rebind
    rebuilds.
    """
    scope = platform_scope("mcp_vault_janitor.archive_orphan_mcp_vaults")
    async with session_factory() as session, session.begin():
        live_account_ids = await load_live_account_ids(session)

    vaults = [v async for v in list_vaults(client, scope=scope)]
    orphan_ids, unparseable_ids = partition_orphan_vault_ids(
        vaults, live_account_ids=live_account_ids
    )
    orphan_ids += await _idle_relay_vault_ids(client, vaults, now=now, scope=scope)

    if unparseable_ids:
        _log.warning(
            "mcp_vault_janitor.unparseable_display_names",
            count=len(unparseable_ids),
            vault_ids=unparseable_ids,
        )

    archived_ids: list[str] = []
    if not dry_run:
        for vault_id in orphan_ids:
            _log.info("mcp_vault_janitor.archive", vault_id=vault_id)
            await archive_vault(client, vault_id, scope=scope)
            archived_ids.append(vault_id)

    return JanitorReport(
        orphan_vault_ids=orphan_ids,
        archived_vault_ids=archived_ids,
        unparseable_vault_ids=unparseable_ids,
    )
