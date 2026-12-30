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
# A category records why the reader remains while stored notes are being erased.
# Generic wrappers name their exact symbol below; they are checked separately.
READERS = {
    "packages/adapters/cli/daimon/adapters/cli/commands/memory.py": "operator command",
    "packages/core/daimon/core/erasure.py": "erasure",
    "packages/core/daimon/core/host_memory.py": "agent tools",
    "packages/core/daimon/core/memory_carry.py": "retention and transfer",
    "packages/core/daimon/core/memory_personal_scan.py": "operator command",
    "packages/core/daimon/core/memory_resource.py": "conversation preparation and erasure",
    "packages/core/daimon/core/memory_store.py": "agent tools and forgetting",
    "packages/core/daimon/core/memory_view.py": "forgetting and operator command",
    "packages/core/daimon/core/profile.py": "forgetting",
    "packages/core/daimon/core/session_preparation_stages.py": "conversation preparation",
    "packages/core/daimon/core/sessions.py": "conversation preparation",
    "packages/core/daimon/core/stores/agent_rekey.py": "retention and transfer",
    "packages/core/daimon/core/stores/tenant_retirement.py": "retirement",
    "packages/core/daimon/core/turn/prepare.py": "conversation preparation",
}
# Every listed module names a concrete symbol that must still exist. These generic
# store readers cannot be detected from their method names without false positives.
SYMBOLS = {
    "packages/adapters/cli/daimon/adapters/cli/commands/memory.py": "memory_list_impl",
    "packages/core/daimon/core/erasure.py": "purge_attempt",
    "packages/core/daimon/core/host_memory.py": "view",
    "packages/core/daimon/core/memory_carry.py": "_listing",
    "packages/core/daimon/core/memory_personal_scan.py": "scan_shared_memory",
    "packages/core/daimon/core/memory_resource.py": "delete_personal_memory_stores_for_account",
    "packages/core/daimon/core/memory_store.py": "selfhosted_store",
    "packages/core/daimon/core/memory_view.py": "personal_memory_reply",
    "packages/core/daimon/core/profile.py": "forget_personal_memory",
    "packages/core/daimon/core/session_preparation_stages.py": "_desired_memory_stores",
    "packages/core/daimon/core/sessions.py": "project_session_resources",
    "packages/core/daimon/core/stores/agent_rekey.py": "rekey_agent",
    "packages/core/daimon/core/stores/tenant_retirement.py": "collect_upstream",
    "packages/core/daimon/core/turn/prepare.py": "create_ma_session",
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
    for node in ast.walk(tree):
        if isinstance(node, ast.Call):
            name = _name(node.func, aliases)
            if name.startswith((f"{POINTER_MODULE}.", f"{HOSTED_MODULE}.")):
                return True
            # Only a runtime client attribute chain counts. Imported SDK types live
            # under anthropic.types.beta.memory_stores but never read a store.
            if ".memory_stores." in _name(node.func, {}):
                return True
        if isinstance(node, ast.Name) and _name(node, aliases) in {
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
