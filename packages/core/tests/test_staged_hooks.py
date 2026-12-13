"""The seam hooks a staged switch's build fills: each changes nothing until its switch is On.

`switch_on` is the one test: Report only (`shadow`) counts as Off. The hooks are the key
home (`key_home`), the signed `room` claim (`signed_room`), the tools of an integration
with no key in reach (`FeatureSnapshot.integrations_saved`), and the integration table's
names and writes (`integration_registry`). The MCP packs and the scheduler loops have
their own tests in their adapters.
"""

from __future__ import annotations

import ast
import uuid
from datetime import UTC, datetime
from pathlib import Path

import pytest
from daimon.core import integration_registry, key_home, space_access, spaces, tool_safety
from daimon.core._models import AgentMcpCredential, FeatureValue
from daimon.core.features.model_input import SessionToolset
from daimon.core.features.snapshot import FeaturePlace, resolve_features
from daimon.core.features.staged import STAGED_SWITCHES, StagedSwitch, switch_on
from daimon.core.integration_registry import Integration
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.signed_room import SignedRoom, routine_room
from daimon.core.staged_tools.builtin_integrations import BUILTIN_INTEGRATION_TOOLS
from daimon.testing.factories import make_tenant
from sqlalchemy import delete
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

NOW = datetime(2026, 12, 13, tzinfo=UTC)
ROOT = Path(__file__).parents[3]

#: Every hook that a staged switch gates, by file and function. Each is tested for its
#: behaviour below or in its adapter's tests; this list is what the shape check reads.
HOOKS = {
    ("core/daimon/core/key_home.py", "key_home"): "spaces",
    ("core/daimon/core/signed_room.py", "_space_rooms"): "spaces",
    ("core/daimon/core/stores/access_policy.py", "spaces_on"): "spaces",
    ("core/daimon/core/features/snapshot.py", "resolve_features"): "builtin_integrations",
    ("adapters/mcp/daimon/adapters/mcp/staged.py", "gated"): "a pack's SWITCH",
    ("adapters/scheduler/daimon/adapters/scheduler/staged.py", "run_staged_loop"): "a loop's",
}
"""Erasure entries and the `daimon spaces` / `daimon cutover` groups are not gated: data
copied in Report only is still the person's, and the groups' steps come before On
(`packages/adapters/cli/tests/commands/test_staged_groups.py`)."""


async def _set(session: AsyncSession, tenant: uuid.UUID, key: StagedSwitch, value: str) -> None:
    session.add(
        FeatureValue(tenant_id=tenant, tier="workspace", key=key, value=value, surface="cli")
    )
    await session.flush()


async def test_a_staged_switch_counts_as_on_only_at_on(db_session: AsyncSession) -> None:
    assert set(STAGED_SWITCHES) == {
        "history_search",
        "spaces",
        "builtin_integrations",
        "github_user_access",
    }
    tenant = (await make_tenant(db_session)).id
    assert not await switch_on(db_session, tenant, "spaces"), "Off by default"
    await _set(db_session, tenant, "spaces", "shadow")
    assert not await switch_on(db_session, tenant, "spaces"), "Report only changes nothing"
    await _set(db_session, tenant, "history_search", "on")
    assert await switch_on(db_session, tenant, "history_search")
    assert not await switch_on(db_session, uuid.uuid4(), "history_search"), "no workspace"


def test_the_integration_table_is_the_one_list_of_names_tools_and_writes() -> None:
    assert frozenset(integration_registry.BY_KEY) == spaces.INTEGRATIONS
    assert frozenset(i.key_target for i in integration_registry.REGISTRY) == {
        f"daimon:integration/{key}" for key in spaces.INTEGRATIONS
    }
    for row in integration_registry.REGISTRY:
        assert all(tool.startswith(f"{row.key}_") for tool in row.tools), row.key
        assert row.writes <= row.tools and set(row.confirmed) <= row.writes, row.key
    assert BUILTIN_INTEGRATION_TOOLS == integration_registry.TOOLS
    assert integration_registry.CONFIRMED.items() <= tool_safety.CONFIRMED_DAIMON_TOOLS.items()


async def test_the_key_home_is_today_s_until_spaces_is_on_and_answered(
    db_session: AsyncSession, monkeypatch: pytest.MonkeyPatch
) -> None:
    tenant = (await make_tenant(db_session)).id
    agent = derive_agent_uuid(tenant_id=tenant, ma_agent_id="agent_a")
    for url in ("daimon:integration/hubspot", "https://elsewhere.example/mcp"):
        db_session.add(
            AgentMcpCredential(
                id=uuid.uuid4(),
                tenant_id=tenant,
                agent_id=agent,
                mcp_server_url=url,
                encrypted_token=b"k",
            )
        )
    await db_session.flush()
    at = FeaturePlace(tenant, "discord", agent_id="agent_a")
    assert await key_home.saved_integrations(db_session, at) == {"hubspot"}
    assert await key_home.saved_integrations(db_session, FeaturePlace(tenant, "discord")) == {
        "hubspot"
    }, "a place that names no agent: any agent's key"
    other = FeaturePlace(tenant, "discord", agent_id="agent_b")
    assert await key_home.saved_integrations(db_session, other) == frozenset()

    class _Spaces:
        async def saved_integrations(self, session: object, place: object) -> frozenset[str]:
            return frozenset({"google"})

    monkeypatch.setattr(space_access, "KEY_HOME", _Spaces())
    assert await key_home.saved_integrations(db_session, at) == {"hubspot"}, "spaces Off"
    await _set(db_session, tenant, "spaces", "shadow")
    assert await key_home.saved_integrations(db_session, at) == {"hubspot"}, "Report only"
    await db_session.rollback()
    tenant = (await make_tenant(db_session)).id
    await _set(db_session, tenant, "spaces", "on")
    place = FeaturePlace(tenant, "discord", agent_id="agent_a")
    assert await key_home.saved_integrations(db_session, place) == {"google"}


async def test_a_signed_room_is_the_spaces_answer_only_where_spaces_is_on(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    tenant = (await make_tenant(db_session)).id
    await db_session.commit()
    destination = {"place_type": "channel", "channel_id": "C1"}

    class _Spaces:
        async def routine_room(self, *_: object, **__: object) -> tuple[str, SignedRoom]:
            return "C1", "team"

    async def room() -> tuple[str, SignedRoom] | None:
        return await routine_room(
            db_session_factory,
            tenant_id=tenant,
            platform="slack",
            destination=destination,
            person=None,
            now=NOW,
        )

    assert await room() is None, "no hook: off Discord names no room"
    monkeypatch.setattr(space_access, "SIGNED_ROOM", _Spaces())
    assert await room() is None, "spaces Off"
    await _set(db_session, tenant, "spaces", "shadow")
    await db_session.commit()
    assert await room() is None, "Report only"
    await db_session.execute(delete(FeatureValue))
    await _set(db_session, tenant, "spaces", "on")
    await db_session.commit()
    assert await room() == ("C1", "team")


async def test_an_integration_with_no_key_in_reach_offers_no_tools_where_the_switch_is_on(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    rows = (
        Integration("hubspot", tools=frozenset({"hubspot_find"})),
        Integration("notion", tools=frozenset({"notion_find"})),
    )
    monkeypatch.setattr(integration_registry, "REGISTRY", rows)

    async def workspace(value: str) -> FeaturePlace:
        tenant = (await make_tenant(db_session, workspace_id=value)).id
        db_session.add(
            AgentMcpCredential(
                id=uuid.uuid4(),
                tenant_id=tenant,
                agent_id=derive_agent_uuid(tenant_id=tenant, ma_agent_id="agent_a"),
                mcp_server_url="daimon:integration/hubspot",
                encrypted_token=b"k",
            )
        )
        await _set(db_session, tenant, "builtin_integrations", value)
        await db_session.commit()
        return FeaturePlace(tenant, "discord", agent_id="agent_a")

    keys = ("builtin_integrations",)
    shadow = await resolve_features(db_session_factory, None, await workspace("shadow"), keys=keys)
    assert shadow.integrations_saved is None, "Report only reads no keys"
    assert SessionToolset.of(shadow, {}).keyless_tools == frozenset()

    on = await resolve_features(db_session_factory, None, await workspace("on"), keys=keys)
    assert on.integrations_saved == {"hubspot"}
    toolset = SessionToolset.of(on, {})
    assert toolset.keyless_tools == {"notion_find"}
    assert "notion_find" in toolset.hidden_daimon_tools and toolset.changes


def _is_on_test(node: ast.AST) -> bool:
    """`switch_on(...)`, or `<x>.value == "on"`."""
    if isinstance(node, ast.Call):
        return getattr(node.func, "id", getattr(node.func, "attr", None)) == "switch_on"
    return (
        isinstance(node, ast.Compare)
        and isinstance(node.left, ast.Attribute)
        and node.left.attr == "value"
        and any(isinstance(c, ast.Constant) and c.value == "on" for c in node.comparators)
    )


def test_every_staged_hook_tests_its_switch_for_on_and_not_for_on_ish() -> None:
    """A hook opens only on `value == "on"` (through `switch_on`). `.on` is true for every
    value but off and hidden, so it is true for Report only (`shadow`), which must change
    nothing."""
    for (path, name), switch in HOOKS.items():
        tree = ast.parse((ROOT / "packages" / path).read_text())
        [hook] = [
            n
            for n in ast.walk(tree)
            if isinstance(n, ast.FunctionDef | ast.AsyncFunctionDef) and n.name == name
        ]
        nodes = list(ast.walk(hook))
        assert any(_is_on_test(n) for n in nodes), f"{path}:{name} ({switch}) never tests On"
        bare = [n.lineno for n in nodes if isinstance(n, ast.Attribute) and n.attr == "on"]
        assert not bare, f"{path}:{name} reads .on at {bare}"
