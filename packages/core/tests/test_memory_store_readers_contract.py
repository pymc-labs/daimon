"""Inventory every direct path to agent memory stores and pointer rows."""

from __future__ import annotations

import ast
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
POINTER_MODULE = "daimon.core.stores.agent_memory_stores"
HOSTED_MODULE = "daimon.core.stores.selfhosted_memory"
POINTER_MODELS = {
    "AgentMemoryStore",
    "AgentChannelMemoryStore",
    "AgentPersonalMemoryStore",
    "SelfHostedMemoryStore",
    "SelfHostedMemory",
}
READ_HELPERS = {
    "daimon.core.memory_store": {
        "AnthropicMemoryStore",
        "SelfHostedMemoryStore",
        "MemoryStore",
        "selfhosted_store",
    },
    "daimon.core.memory_view": {
        "get_own_personal_memory_store",
        "list_memory_paths",
        "get_memory_content",
        "personal_memory_reply",
        "delete_memory_records",
    },
    "daimon.core.mux_compat": {"list_memory_entries", "read_memory"},
    "daimon.core.host_memory": {"HostMemory", "choose_store"},
    "daimon.core.memory_resource": {
        "ensure_memory_store_and_mount",
        "ensure_personal_memory_store_and_mount",
        "ensure_channel_memory_store_and_mount",
        "archive_memory_store_for_agent",
        "delete_personal_memory_stores_for_account",
        "sweep_erased_personal_memory",
    },
    "daimon.core.memory_personal_scan": {"scan_shared_memory"},
    "daimon.core.profile": {"forget_personal_memory"},
}
READ_HELPER_PATHS = {
    f"{module}.{symbol}" for module, symbols in READ_HELPERS.items() for symbol in symbols
}
# A category records why the reader remains while stored notes are being erased.
# Generic wrappers name their exact symbol below; they are checked separately.
READERS = {
    "packages/core/daimon/core/agent_convert.py": "pointer retention through re-keying",
    "packages/core/daimon/core/agent_lifecycle.py": "retirement",
    "packages/core/daimon/core/channel_copies.py": "retention and transfer",
    "packages/adapters/cli/daimon/adapters/cli/commands/memory.py": "operator command",
    "packages/adapters/cli/daimon/adapters/cli/commands/memory_purge.py": "operator deletion",
    "packages/adapters/discord/daimon/adapters/discord/commands/memory.py": "forgetting",
    "packages/adapters/mcp/daimon/adapters/mcp/tools/agent_memory.py": "agent tools",
    "packages/adapters/mcp/daimon/adapters/mcp/tools/my_data.py": "forgetting",
    "packages/adapters/slack/daimon/adapters/slack/memory.py": "forgetting",
    "packages/adapters/teams/daimon/adapters/teams/memory.py": "forgetting",
    "packages/adapters/web/daimon/adapters/web/profile.py": "forgetting",
    "packages/core/daimon/core/defaults/platform_export.py": "operator export",
    "packages/core/daimon/core/erasure.py": "erasure",
    "packages/core/daimon/core/evals/runner/turns.py": "evaluation",
    "packages/core/daimon/core/host_memory.py": "agent tools",
    "packages/core/daimon/core/memory_personal_scan.py": "operator command",
    "packages/core/daimon/core/memory_resource.py": "conversation preparation and erasure",
    "packages/core/daimon/core/memory_store.py": "agent tools and forgetting",
    "packages/core/daimon/core/memory_view.py": "forgetting and operator command",
    "packages/core/daimon/core/mux_compat.py": "provider memory client",
    "packages/core/daimon/core/profile.py": "forgetting",
    "packages/core/daimon/core/purge.py": "erasure",
    "packages/core/daimon/core/session_preparation_stages.py": "conversation preparation",
    "packages/core/daimon/core/sessions.py": "conversation preparation",
    "packages/core/daimon/core/stores/agent_rekey.py": "retention and transfer",
    "packages/core/daimon/core/stores/memory_purge.py": "operator deletion",
    "packages/core/daimon/core/stores/tenant_retirement.py": "retirement",
    "packages/core/daimon/core/turn/prepare.py": "conversation preparation",
    "packages/core/daimon/core/workspace_move_copy.py": "retention and transfer",
}
# Every listed module names a concrete symbol that must still exist. These generic
# store readers cannot be detected from their method names without false positives.
SYMBOLS = {
    "packages/core/daimon/core/agent_convert.py": "_move_rows",
    "packages/core/daimon/core/agent_lifecycle.py": "archive_memory_store_best_effort",
    "packages/core/daimon/core/channel_copies.py": "archive_channel_copy",
    "packages/adapters/cli/daimon/adapters/cli/commands/memory.py": "memory_list_impl",
    "packages/adapters/cli/daimon/adapters/cli/commands/memory_purge.py": "inventory",
    "packages/adapters/discord/daimon/adapters/discord/commands/memory.py": "memory",
    "packages/adapters/mcp/daimon/adapters/mcp/tools/agent_memory.py": "open_host_memory",
    "packages/adapters/mcp/daimon/adapters/mcp/tools/my_data.py": "_forget_impl",
    "packages/adapters/slack/daimon/adapters/slack/memory.py": "handle_memory_command",
    "packages/adapters/teams/daimon/adapters/teams/memory.py": "show_memory",
    "packages/adapters/web/daimon/adapters/web/profile.py": "forget",
    "packages/core/daimon/core/defaults/platform_export.py": "export_platform",
    "packages/core/daimon/core/erasure.py": "purge_attempt",
    "packages/core/daimon/core/evals/runner/turns.py": "_seed_memory",
    "packages/core/daimon/core/host_memory.py": "view",
    "packages/core/daimon/core/memory_personal_scan.py": "scan_shared_memory",
    "packages/core/daimon/core/memory_resource.py": "delete_personal_memory_stores_for_account",
    "packages/core/daimon/core/memory_store.py": "selfhosted_store",
    "packages/core/daimon/core/memory_view.py": "personal_memory_reply",
    "packages/core/daimon/core/mux_compat.py": "list_memory_entries",
    "packages/core/daimon/core/profile.py": "forget_personal_memory",
    "packages/core/daimon/core/purge.py": "purge_account",
    "packages/core/daimon/core/session_preparation_stages.py": "_desired_memory_stores",
    "packages/core/daimon/core/sessions.py": "project_session_resources",
    "packages/core/daimon/core/stores/agent_rekey.py": "rekey_agent",
    "packages/core/daimon/core/stores/memory_purge.py": "pointer_rows",
    "packages/core/daimon/core/stores/tenant_retirement.py": "collect_upstream",
    "packages/core/daimon/core/turn/prepare.py": "create_ma_session",
    "packages/core/daimon/core/workspace_move_copy.py": "copy_memory_stores",
}
STORAGE = {
    "packages/core/daimon/core/stores/agent_memory_stores.py",
    "packages/core/daimon/core/stores/selfhosted_memory.py",
    "packages/core/daimon/core/_models.py",
}


def _imports(tree: ast.AST) -> dict[str, str]:
    aliases: dict[str, str] = {}
    for node in ast.walk(tree):
        if isinstance(node, ast.ImportFrom) and node.module:
            for item in node.names:
                aliases[item.asname or item.name] = f"{node.module}.{item.name}"
        elif isinstance(node, ast.Import):
            for item in node.names:
                aliases[item.asname or item.name.split(".")[0]] = (
                    item.name if item.asname else item.name.split(".")[0]
                )
    return aliases


def _name(node: ast.expr, aliases: dict[str, str]) -> str:
    if isinstance(node, ast.Name):
        return aliases.get(node.id, node.id)
    if isinstance(node, ast.Attribute):
        return f"{_name(node.value, aliases)}.{node.attr}"
    return ""


def _direct_reader(tree: ast.AST) -> bool:
    aliases = _imports(tree)
    if any(
        name in READ_HELPER_PATHS
        or name in {POINTER_MODULE, HOSTED_MODULE}
        or name.startswith((f"{POINTER_MODULE}.", f"{HOSTED_MODULE}."))
        for name in aliases.values()
    ):
        return True
    for node in ast.walk(tree):
        if isinstance(node, ast.Call):
            name = _name(node.func, aliases)
            if name in READ_HELPER_PATHS or name.startswith(
                (f"{POINTER_MODULE}.", f"{HOSTED_MODULE}.")
            ):
                return True
            # A provider client's memory_stores call can read a store either
            # directly or through its memories client. SDK type imports do not call it.
            if isinstance(node.func, ast.Attribute) and any(
                isinstance(part, ast.Attribute) and part.attr == "memory_stores"
                for part in ast.walk(node.func)
            ):
                return True
            if isinstance(node.func, ast.Attribute) and node.func.attr == "memory_stores":
                return True
        if isinstance(node, ast.Name | ast.Attribute) and _name(node, aliases) in {
            f"daimon.core._models.{model}" for model in POINTER_MODELS
        }:
            return True
    return False


def test_every_memory_store_reader_has_a_non_display_purpose() -> None:
    found: set[str] = set()
    for base in (ROOT / "packages/core/daimon/core", ROOT / "packages/adapters"):
        for path in base.rglob("*.py"):
            rel = path.relative_to(ROOT).as_posix()
            if "/tests/" in rel or rel in STORAGE:
                continue
            if _direct_reader(ast.parse(path.read_text())):
                found.add(rel)
    assert found <= set(READERS), f"unclassified memory reader: {sorted(found - set(READERS))}"
    assert all("shown" not in purpose for purpose in READERS.values())
    assert set(SYMBOLS) == set(READERS)
    for rel, symbol in SYMBOLS.items():
        tree = ast.parse((ROOT / rel).read_text())
        assert any(
            isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef) and node.name == symbol
            for node in ast.walk(tree)
        ), f"generic memory reader moved: {rel}:{symbol}"


def test_reader_scan_follows_imported_helpers_and_provider_store_calls() -> None:
    readers = (
        "from daimon.core.memory_store import AnthropicMemoryStore as Store",
        "from daimon.core.memory_view import list_memory_paths as paths",
        "from daimon.core.stores import agent_memory_stores as pointers",
        "from daimon.core import _models as models\nmodels.AgentPersonalMemoryStore",
        "from daimon.core import profile as p\np.forget_personal_memory()",
        "native.memory_stores(scope)",
        "native.memory_stores.memories.list(store_id)",
    )
    for source in readers:
        assert _direct_reader(ast.parse(source)), source
    assert not _direct_reader(ast.parse("unrelated.records()"))
    assert not _direct_reader(
        ast.parse("from anthropic.types.beta.memory_stores import BetaManagedAgentsMemoryStore")
    )


def test_forget_choice_surfaces_use_the_own_pointer_listing_not_the_agent_catalog() -> None:
    surfaces = (
        "packages/adapters/web/daimon/adapters/web/profile.py",
        "packages/adapters/mcp/daimon/adapters/mcp/tools/my_data.py",
    )
    for rel in surfaces:
        tree = ast.parse((ROOT / rel).read_text())
        aliases = _imports(tree)
        calls = {_name(node.func, aliases) for node in ast.walk(tree) if isinstance(node, ast.Call)}
        assert "daimon.core.profile.list_erasable_memory_agents" in calls, rel
        assert not any(
            name.startswith("daimon.core.defaults.ma_index.")
            or name.startswith("daimon.adapters.mcp.tools.agents.")
            or name.endswith(".agents.agents")
            or name.endswith(".list_agents")
            for name in (*aliases.values(), *calls)
        ), f"forget choices must not come from the agent catalog: {rel}"


_EVIDENCE_DRIVER = "packages/mux/mux/drivers/anthropic/resources/workspace_copy.py"
_EVIDENCE_HOSTS = (
    "packages/adapters/cli/daimon/adapters/cli/commands/memory_purge.py",
    "packages/core/daimon/core/workspace_move_copy.py",
)


def _evidence_bypasses(source: str, *, driver: bool) -> list[str]:
    tree = ast.parse(source)
    parents = {child: node for node in ast.walk(tree) for child in ast.iter_child_nodes(node)}
    routes = {
        "read_memory_store": "with_raw_response.retrieve",
        "list_memory_stores": "with_raw_response.list",
        "delete_memory_store": "with_raw_response.delete",
        # These are writes used during copy, or file operations within a known store.
        "create_memory_store": "create",
        "update_memory_store": "update",
        "memories": "memories.list",
        "memory_digests": "memories.list",
        "create_memory": "memories.create",
        "update_memory": "memories.update",
        "delete_memory": "memories.delete",
    }
    bypasses: list[str] = []
    for node in ast.walk(tree):
        if not isinstance(node, ast.Attribute):
            continue
        if not driver:
            if (
                node.attr == "beta"
                or node.attr == "_port"
                and isinstance(node.ctx, ast.Load)
                and not isinstance(parents.get(node), ast.Attribute)
                or node.attr in {"memory_store", "memory_stores"}
                and isinstance(node.value, ast.Attribute)
                and node.value.attr == "_port"
            ):
                bypasses.append(ast.unparse(node))
            continue
        if node.attr != "memory_stores":
            continue
        cursor: ast.AST = node
        while isinstance(parents.get(cursor), ast.Attribute):
            cursor = parents[cursor]
        chain = ast.unparse(cursor)
        parent = parents.get(cursor)
        owner = parent
        while owner is not None and not isinstance(owner, (ast.FunctionDef, ast.AsyncFunctionDef)):
            owner = parents.get(owner)
        route = (
            routes.get(owner.name)
            if isinstance(owner, (ast.FunctionDef, ast.AsyncFunctionDef))
            else None
        )
        if not (
            isinstance(parent, ast.Call)
            and parent.func is cursor
            and route is not None
            and chain.endswith(f".memory_stores.{route}")
        ):
            bypasses.append(chain)
    return bypasses


def test_workspace_driver_has_one_raw_read_and_one_mutation_route() -> None:
    source = (ROOT / _EVIDENCE_DRIVER).read_text()
    assert source.count("memory_stores.with_raw_response.retrieve") == 1
    assert source.count("memory_stores.with_raw_response.list") == 1
    assert source.count("memory_stores.with_raw_response.delete(") == 1
    assert source.count("memory_stores.delete(") == 0
    assert source.count("memory_stores.retrieve(") == 0
    assert source.count("memory_stores.list(") == 0
    assert source.count("self._evidence_client()") == 3
    reads = {"read_memory_store", "list_memory_stores"}
    for node in ast.walk(ast.parse(source)):
        if isinstance(node, ast.AsyncFunctionDef) and node.name in reads:
            assert not any(
                isinstance(call, ast.Call) and _name(call.func, {}) == "provider_iter"
                for call in ast.walk(node)
            )
    assert _evidence_bypasses(source, driver=True) == []


def test_purge_and_workspace_copy_do_not_read_memory_stores_through_sdk() -> None:
    for rel in _EVIDENCE_HOSTS:
        source = (ROOT / rel).read_text()
        assert "beta.memory_stores" not in source, rel
        assert "_port.memory_store(" not in source, rel
        assert "_port.memory_stores(" not in source, rel
        assert _evidence_bypasses(source, driver=False) == [], rel
    assert "NotFoundError" not in (ROOT / _EVIDENCE_HOSTS[0]).read_text()


def test_memory_evidence_scan_rejects_an_alias_helper_and_other_caller() -> None:
    assert _evidence_bypasses(
        "async def read_memory_store(self):\n"
        "    stores = self._client.beta.memory_stores\n"
        "    return await stores.retrieve('memstore_1')",
        driver=True,
    ) == ["self._client.beta.memory_stores"]
    assert _evidence_bypasses(
        "def read_through_helper(client):\n"
        "    return client.beta.memory_stores.with_raw_response.list()",
        driver=True,
    ) == ["client.beta.memory_stores.with_raw_response.list"]
    assert _evidence_bypasses(
        "async def suspect(workspace):\n"
        "    port = workspace._port\n"
        "    return await port.memory_stores(workspace._scope)",
        driver=False,
    ) == ["workspace._port"]
    assert _evidence_bypasses(
        "async def verify(workspace, store_id):\n"
        "    return await workspace._port.memory_store(workspace._scope, store_id)",
        driver=False,
    ) == ["workspace._port.memory_store"]

    assert _evidence_bypasses(
        "async def delete_memory_store(self, store_id):\n"
        "    stores = self._client.beta.memory_stores.with_raw_response\n"
        "    return await stores.delete(store_id)",
        driver=True,
    ) == ["self._client.beta.memory_stores.with_raw_response"]
    assert _evidence_bypasses(
        "def delete_through_helper(client, store_id):\n"
        "    return client.beta.memory_stores.with_raw_response.delete(store_id)",
        driver=True,
    ) == ["client.beta.memory_stores.with_raw_response.delete"]
    assert _evidence_bypasses(
        "async def delete_memory_store(self, store_id):\n"
        "    return await self._client.beta.memory_stores.delete(store_id)",
        driver=True,
    ) == ["self._client.beta.memory_stores.delete"]
