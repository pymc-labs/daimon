"""The agent UUID changes a workspace move makes for each signed-identity server."""

from __future__ import annotations

import uuid
from datetime import UTC, datetime

from daimon.core.config import SignedIdentityServer
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.stores.domain import TenantRow, WorkspaceMoveMapRow
from daimon.core.workspace_move_external_ids import AgentIdChange, external_agent_id_changes

NOW = datetime(2026, 12, 1, tzinfo=UTC)
OLD_AGENT = "agent_01OLDaN19jjMqbk8DbNz9H"
NEW_AGENT = "agent_01NEWaN19jjMqbk8DbNz9H"
ROWS = (
    WorkspaceMoveMapRow(kind="agent", old_id=OLD_AGENT, new_id=NEW_AGENT, source_version="3"),
    WorkspaceMoveMapRow(
        kind="environment",
        old_id="env_01OLDaN19jjMqbk8DbNz9H",
        new_id="env_01NEWaN19jjMqbk8DbNz9H",
        source_version="1",
    ),
)


def _tenant(platform: str, external_id: str) -> TenantRow:
    return TenantRow(
        id=uuid.uuid4(),
        platform=platform,
        external_id=external_id,
        provision_status="ready",
        registered_at=NOW,
        created_at=NOW,
    )


def _server(name: str, workspaces: frozenset[str] | None = None) -> SignedIdentityServer:
    return SignedIdentityServer(
        name=name,
        url=f"https://{name}.example.com/mcp",
        issuer="daimon",
        audience=name,
        workspaces=workspaces,
    )


def _change(tenant: TenantRow, old: str, new: str) -> AgentIdChange:
    return AgentIdChange(
        workspace=f"{tenant.platform}:{tenant.external_id}",
        old=derive_agent_uuid(tenant_id=tenant.id, ma_agent_id=old),
        new=derive_agent_uuid(tenant_id=tenant.id, ma_agent_id=new),
    )


def test_changes_list_only_the_workspaces_a_server_names() -> None:
    inside, outside = _tenant("discord", "1"), _tenant("slack", "T1")

    changes = external_agent_id_changes(
        ROWS, [inside, outside], [_server("example", frozenset({"discord:1"}))]
    )

    assert changes == {"example": (_change(inside, OLD_AGENT, NEW_AGENT),)}, (
        "a server hears only of agents in its own workspaces, under that tenant's UUIDs"
    )


def test_each_server_gets_its_own_changes() -> None:
    first, second = _tenant("discord", "1"), _tenant("discord", "2")

    changes = external_agent_id_changes(
        ROWS,
        [first, second],
        [
            _server("open"),
            _server("narrow", frozenset({"discord:2"})),
            _server("elsewhere", frozenset({"teams:9"})),
        ],
    )

    assert changes["open"] == tuple(
        sorted([_change(first, OLD_AGENT, NEW_AGENT), _change(second, OLD_AGENT, NEW_AGENT)])
    ), "a server without a workspace list serves every workspace"
    assert changes["narrow"] == (_change(second, OLD_AGENT, NEW_AGENT),), (
        "a listed server gets only its workspace"
    )
    assert changes["elsewhere"] == (), "a server serving no tenant is listed with no changes"


def test_undo_swaps_old_and_new() -> None:
    tenant = _tenant("discord", "1")

    changes = external_agent_id_changes(ROWS, [tenant], [_server("example")], undo=True)

    assert changes == {"example": (_change(tenant, NEW_AGENT, OLD_AGENT),)}, (
        "undo points the server back from the new UUID to the old one"
    )


def test_no_agent_copy_or_no_server_gives_no_changes() -> None:
    tenant = _tenant("discord", "1")

    assert external_agent_id_changes(ROWS[1:], [tenant], [_server("example")]) == {"example": ()}, (
        "only agent copies change an agent UUID"
    )
    assert external_agent_id_changes([], [], [_server("example")]) == {"example": ()}, (
        "an empty map changes nothing"
    )
    assert external_agent_id_changes(ROWS, [tenant], []) == {}, "no server, nothing to tell"
