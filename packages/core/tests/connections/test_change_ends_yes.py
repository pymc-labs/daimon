"""Every writer of an agent's definition ends the yeses others gave it for their private chats
(`connection_consents.end_for_change`), or is named here with why it need not. Found by AST, so
a new writer fails until it does one or the other."""

from __future__ import annotations

import ast
import uuid
from collections.abc import Awaitable, Callable
from pathlib import Path

import pytest
from daimon.core.features.service import set_agent_feature
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.stores import connection_consents, connections
from daimon.core.stores.agent_files import delete_agent_file, put_agent_file
from daimon.testing.factories import make_account, make_tenant
from sqlalchemy.ext.asyncio import AsyncSession

AGENT = "agent_1"
_PACKAGES = Path(__file__).resolve().parents[3]
_WRITES = {"update_agent", "ma_update_agent"}
#: The one mux writer each of these files imports, and why nobody's yes ends.
_NEED_NOT = {
    "core/reader_agent.py": "Daimon's own reader agent, which nobody chats with",
    "core/workspace_move_copy.py": "an operator copies a workspace",
    "core/defaults/reconcile_agents.py": "Daimon's own agents, as the deployment defines them",
    "core/defaults/rename_agents.py": "Daimon's own agents",
    "core/server_skills/anthropic.py": "ended by its callers, `follows` and `sync`",
    "core/connections/definitions.py": "a move takes servers off the agent",
    "core/skills/attachments.py": "a deleted skill leaves its agents",
    "adapters/cli/commands/cutover/swap_apply.py": "an operator's cutover",
}


def _writers() -> dict[str, bool]:
    """Each file that calls the mux writer, and whether it also ends the yeses."""
    found: dict[str, bool] = {}
    for root in (*_PACKAGES.glob("*/daimon"), *_PACKAGES.glob("adapters/*/daimon")):
        for path in root.rglob("*.py"):
            source = path.read_text(encoding="utf-8")
            if "update_agent" not in source or path.name == "mux_compat.py":
                continue
            tree = ast.parse(source, filename=str(path))
            imports = {
                alias.asname or alias.name
                for node in ast.walk(tree)
                if isinstance(node, ast.ImportFrom) and node.module == "daimon.core.mux_compat"
                for alias in node.names
            }
            called = {
                node.func.id
                for node in ast.walk(tree)
                if isinstance(node, ast.Call) and isinstance(node.func, ast.Name)
            }
            if called & _WRITES & imports or "update_agent(self._scope" in source:
                name = str(path.relative_to(root)).removeprefix("./")
                found[name] = "end_for_change" in called
    return found


def test_agent_writers_when_listed_then_each_ends_private_yeses_or_says_why_not() -> None:
    writers = _writers()
    silent = {name for name, ends in writers.items() if not ends}
    assert silent == set(_NEED_NOT), "a writer of agents neither ends yeses nor says why not"
    assert {"core/agent_editing.py", "core/skills/add.py"} <= set(writers) - silent, (
        "the walk lost the writers a member reaches"
    )


async def _put(session: AsyncSession, tenant_id: uuid.UUID, by: uuid.UUID) -> None:
    await put_agent_file(
        session, tenant_id=tenant_id, agent_id=_own_id(tenant_id), key="notes", content="Do more",
        set_by_account_id=by,
    )  # fmt: skip


async def _delete(session: AsyncSession, tenant_id: uuid.UUID, by: uuid.UUID) -> None:
    await delete_agent_file(
        session, tenant_id=tenant_id, agent_id=_own_id(tenant_id), key="notes",
        deleted_by_account_id=by,
    )  # fmt: skip


async def _switch(session: AsyncSession, tenant_id: uuid.UUID, by: uuid.UUID) -> None:
    await set_agent_feature(
        session, None, tenant_id=tenant_id, platform="discord", ma_agent_id=AGENT,
        key="tool.web_search", value="off", account_id=by, surface="web",
    )  # fmt: skip


def _own_id(tenant_id: uuid.UUID) -> uuid.UUID:
    return derive_agent_uuid(tenant_id=tenant_id, ma_agent_id=AGENT)


@pytest.mark.parametrize("change", [_put, _delete, _switch], ids=["file", "file gone", "setting"])
async def test_a_change_beside_the_definition_ends_it_too(
    db_session: AsyncSession,
    change: Callable[[AsyncSession, uuid.UUID, uuid.UUID], Awaitable[None]],
) -> None:
    """What an agent reads and may do is also in its files and settings."""
    tenant = await make_tenant(db_session)
    ana, ben = [await make_account(db_session, tenant=tenant) for _ in range(2)]
    docs = await connections.create_connection(
        db_session, tenant_id=tenant.id, key="docs", name="Docs", sign_in="none",
        url="https://docs.example.com/mcp", signed_server=None, added_by=ana.id,
    )  # fmt: skip
    for who in (ana, ben):
        key = connection_consents.private_key(
            tenant_id=tenant.id, account_id=who.id, agent_id=AGENT
        )
        await connection_consents.allow(db_session, key, docs.id)
    await change(db_session, tenant.id, ben.id)
    left = await connection_consents.list_people(db_session, tenant_id=tenant.id)
    assert left == {ben.id}, "Ana said yes to the agent as it was before Ben changed it"
