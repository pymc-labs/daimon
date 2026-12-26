"""The agent ID changes a workspace move makes for servers Daimon signs identities for.

A move gives every agent a new Anthropic ID, so its Daimon agent UUID
(`derive_agent_uuid`) changes too. `rewrite` re-keys Daimon's own database,
but a signed-identity server keeps its own record of each agent under the UUID
its tokens named. Until that server is told the new UUIDs, it treats every
moved agent as unknown. Pure: the caller reads the map, tenants and settings.
"""

from __future__ import annotations

import uuid
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass

from daimon.core.config import SignedIdentityServer
from daimon.core.stores.domain import TenantRow, WorkspaceMoveMapRow
from daimon.core.workspace_move import derived_agent_uuids


@dataclass(frozen=True, order=True)
class AgentIdChange:
    """One agent's Daimon UUID before and after the move, in one workspace."""

    #: `<platform>:<workspace id>`, as a server's `workspaces` names it.
    workspace: str
    old: uuid.UUID
    new: uuid.UUID


def external_agent_id_changes(
    rows: Iterable[WorkspaceMoveMapRow],
    tenants: Iterable[TenantRow],
    servers: Iterable[SignedIdentityServer],
    *,
    undo: bool = False,
) -> dict[str, tuple[AgentIdChange, ...]]:
    """Per server name, the agent UUID changes in every workspace that server serves.

    Every server is listed, with no changes when it serves none of the tenants.
    A server without a workspace list serves every workspace, as the identity
    relay allows. `undo` swaps old and new, as `rewrite --undo` does.
    """
    agents = {row.old_id: row.new_id for row in rows if row.kind == "agent"}
    changes = sorted(
        AgentIdChange(
            workspace=f"{tenant.platform}:{tenant.external_id}",
            old=uuid.UUID(new if undo else old),
            new=uuid.UUID(old if undo else new),
        )
        for tenant in tenants
        for old, new in derived_agent_uuids(agents, [tenant.id]).items()
    )
    return {
        server.name: tuple(
            change
            for change in changes
            if server.workspaces is None or change.workspace in server.workspaces
        )
        for server in servers
    }


def listed_agent_id_changes(
    servers: Iterable[SignedIdentityServer],
    changes: Mapping[str, Sequence[AgentIdChange]],
) -> dict[str, tuple[AgentIdChange, ...]]:
    """Per server name, the changes whose old UUID an entry of its `agents` list holds.

    A list entry that is an agent id (`SignedIdentityServer.lists_agent`) follows the agent's
    UUID, so after a move the operator replaces `old` with `new` there. Name entries survive.
    """
    found: dict[str, tuple[AgentIdChange, ...]] = {}
    for server in servers:
        hits = tuple(
            change
            for change in changes.get(server.name, ())
            if server.lists_agent(name="", agent_id=change.old)
        )
        if hits:
            found[server.name] = hits
    return found
