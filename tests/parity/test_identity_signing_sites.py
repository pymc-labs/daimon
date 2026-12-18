"""Pin the production paths that can use the configured identity key."""

from __future__ import annotations

import ast
from collections import Counter
from pathlib import Path

_ROOT = Path(__file__).resolve().parents[2]
_IDENTITY = "daimon.core.mcp_identity"
_EXPECTED = Counter(
    {
        ("key_load", "daimon.core.mcp_identity.identity_signer"): 1,
        ("key_load", "daimon.core.config.McpIdentitySettings._readable_key"): 1,
        ("key_load", "daimon.adapters.cli.commands.mcp.mcp_identity_public_key_command"): 1,
        ("key_extract", "daimon.core.config.McpIdentitySettings._readable_key"): 1,
        ("key_extract", "daimon.core.mcp_identity.identity_signer"): 1,
        ("key_extract", "daimon.adapters.cli.commands.mcp.mcp_identity_public_key_command"): 1,
        ("signer", "daimon.core.mcp_identity.identity_signer"): 1,
        ("encode", "daimon.core.mcp_identity.IdentitySigner._encode"): 1,
        ("encoder_entry", "daimon.core.mcp_identity.IdentitySigner.token"): 1,
        ("encoder_entry", "daimon.core.mcp_identity.IdentitySigner.subject_token"): 1,
        ("identity", "daimon.adapters.mcp.identity_relay.build_identity_relay_route.handler"): 1,
        ("identity", "daimon.adapters.mcp.tools.skill_uploads._load_mcp_skill.relay_token"): 1,
        ("subject", "daimon.core.node_exchange.node_token"): 1,
        ("factory", "daimon.adapters.mcp.server.create_mcp_app"): 1,
        ("factory", "daimon.adapters.web.runtime.build_runtime"): 1,
    }
)


def _read_calls(source: str, module: str) -> Counter[tuple[str, str]]:
    tree = ast.parse(source)
    direct = (
        {name: name for name in ("load_signing_key", "IdentitySigner", "identity_signer")}
        if module == _IDENTITY
        else {}
    )
    modules: set[str] = set()
    jwt_modules = {"pyjwt"} if module == _IDENTITY else set()
    for node in ast.walk(tree):
        if isinstance(node, ast.ImportFrom) and node.module == _IDENTITY:
            direct.update({alias.asname or alias.name: alias.name for alias in node.names})
        elif isinstance(node, ast.ImportFrom) and node.module == "daimon.core":
            modules.update(
                alias.asname or alias.name for alias in node.names if alias.name == "mcp_identity"
            )
        elif isinstance(node, ast.Import):
            for alias in node.names:
                if alias.name == _IDENTITY:
                    modules.add(alias.asname or "daimon.core.mcp_identity")
                if module == _IDENTITY and alias.name == "jwt":
                    jwt_modules.add(alias.asname or "jwt")

    found: Counter[tuple[str, str]] = Counter()

    def visit(node: ast.AST, scope: tuple[str, ...], aliases: dict[str, str]) -> None:
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
            scope = (*scope, node.name)
            aliases = aliases.copy()
            if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
                if module == "daimon.core.config" and scope == (
                    "McpIdentitySettings",
                    "_readable_key",
                ):
                    aliases["value"] = "identity_key"
                for arg in (*node.args.posonlyargs, *node.args.args, *node.args.kwonlyargs):
                    if arg.annotation and any(
                        isinstance(part, ast.Name) and direct.get(part.id) == "IdentitySigner"
                        for part in ast.walk(arg.annotation)
                    ):
                        aliases[arg.arg] = "bound_signer"
        owner = module + "." + ".".join(scope) if scope else module
        if isinstance(node, (ast.Assign, ast.AnnAssign)):
            value = node.value
            targets = node.targets if isinstance(node, ast.Assign) else [node.target]
            kind = None
            if isinstance(value, ast.Name):
                kind = aliases.get(value.id)
                if value.id in direct:
                    kind = direct[value.id]
            elif isinstance(value, ast.Attribute):
                if value.attr in ("token", "subject_token"):
                    kind = value.attr
                elif value.attr == "identity_signer":
                    kind = "bound_signer"
                elif value.attr == "signing_key" and (
                    ast.unparse(value.value) == "identity"
                    or ".mcp_identity" in ast.unparse(value.value)
                ):
                    kind = "identity_key"
            elif isinstance(value, ast.Call) and isinstance(value.func, ast.Name):
                if value.func.id in ("identity_signer", "IdentitySigner"):
                    kind = "bound_signer"
            if kind is not None:
                for target in targets:
                    if isinstance(target, ast.Name):
                        aliases[target.id] = kind
            elif isinstance(value, ast.Tuple):
                for target in targets:
                    if isinstance(target, ast.Tuple):
                        for item, source in zip(target.elts, value.elts, strict=False):
                            if (
                                isinstance(item, ast.Name)
                                and isinstance(source, ast.Attribute)
                                and source.attr == "identity_signer"
                            ):
                                aliases[item.id] = "bound_signer"
        if isinstance(node, ast.Call):
            function = node.func
            kind = None
            if isinstance(function, ast.Name):
                kind = aliases.get(function.id, direct.get(function.id))
            elif isinstance(function, ast.Attribute):
                receiver = ast.unparse(function.value)
                if (
                    receiver in modules
                    and function.attr
                    in (
                        "load_signing_key",
                        "IdentitySigner",
                        "identity_signer",
                    )
                    or function.attr in ("token", "subject_token")
                    and (
                        isinstance(function.value, ast.Name)
                        and aliases.get(function.value.id) == "bound_signer"
                    )
                ):
                    kind = function.attr
                elif function.attr == "_encode" and receiver == "self":
                    kind = "_encode"
                elif function.attr == "encode" and receiver in jwt_modules:
                    kind = "jwt_encode"
                elif function.attr == "get_secret_value" and (
                    isinstance(function.value, ast.Name)
                    and aliases.get(function.value.id) == "identity_key"
                    or isinstance(function.value, ast.Attribute)
                    and function.value.attr == "signing_key"
                    and ".mcp_identity" in ast.unparse(function.value.value)
                ):
                    kind = "key_extract"
            operation = {
                "load_signing_key": "key_load",
                "IdentitySigner": "signer",
                "identity_signer": "factory",
                "token": "identity",
                "subject_token": "subject",
                "_encode": "encoder_entry",
                "jwt_encode": "encode",
                "key_extract": "key_extract",
            }.get(kind)
            if operation is not None:
                found[(operation, owner)] += 1
        for child in ast.iter_child_nodes(node):
            visit(child, scope, aliases)

    visit(tree, (), {})
    return found


def _production_calls() -> Counter[tuple[str, str]]:
    found: Counter[tuple[str, str]] = Counter()
    for path in _ROOT.glob("packages/**/*.py"):
        if "tests" in path.parts:
            continue
        parts = path.relative_to(_ROOT).parts
        module = ".".join(parts[parts.index("daimon") :] if "daimon" in parts else parts[1:])[:-3]
        found.update(_read_calls(path.read_text(), module))
    return found


def test_identity_key_issuance_sites_are_exhaustive() -> None:
    assert _production_calls() == _EXPECTED, "identity key issuance paths changed"


def test_identity_inventory_detects_aliases_and_extra_calls() -> None:
    source = (
        "from daimon.core.mcp_identity import IdentitySigner as Signer, load_signing_key as load\n"
        "def issue(signer: Signer):\n"
        "    read = load\n"
        "    read('value')\n"
        "    bound = signer.token\n"
        "    bound()\n"
        "    signer.token()\n"
    )
    assert _read_calls(source, "sample") == Counter(
        {("key_load", "sample.issue"): 1, ("identity", "sample.issue"): 2}
    )


def test_identity_inventory_detects_new_consumers_and_key_extraction() -> None:
    fourth = (
        "from daimon.core.mcp_identity import IdentitySigner\n"
        "def fourth(signer: IdentitySigner):\n"
        "    issue = signer.token\n"
        "    issue()\n"
    )
    assert _read_calls(fourth, "sample") == Counter({("identity", "sample.fourth"): 1})
    raw_key = (
        "def leak(settings):\n"
        "    key = settings.mcp_identity.signing_key\n"
        "    key.get_secret_value()\n"
    )
    assert _read_calls(raw_key, "sample") == Counter({("key_extract", "sample.leak"): 1})
    ordinary_jwt = "import jwt\ndef operator_token(key):\n    jwt.encode({'sub': 'x'}, key)\n"
    assert _read_calls(ordinary_jwt, "sample") == Counter()
