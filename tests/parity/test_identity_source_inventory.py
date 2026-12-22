"""Review key access, signer construction and receiver signing and transport entry points."""

import ast
from collections import Counter
from pathlib import Path

_PACKAGES = Path(__file__).resolve().parents[2] / "packages"
_CORE = "core/daimon/core"
_CLI = "adapters/cli/daimon/adapters/cli/commands/mcp.py"
_MCP = "adapters/mcp/daimon/adapters/mcp/server.py"
_WEB = "adapters/web/daimon/adapters/web"
_BUILDERS = {"IdentitySigner", "identity_signer"}
_RECEIVER_ENTRIES = {
    "door_token",
    "buffer_door_reply",
    "erasure_request",
    "exchange_erasure",
    "mint_door_mcp_token",
    "verify_door_mcp_token",
}
_KEY = "mcp_identity.signing_key"


def _sites(source: str) -> Counter[tuple[str, str]]:
    found: Counter[tuple[str, str]] = Counter()
    if not any(word in source for word in (*_BUILDERS, *_RECEIVER_ENTRIES, "signing_key")):
        return found

    def visit(node: ast.AST, scope: tuple[str, ...]) -> None:
        if isinstance(node, (ast.ClassDef, ast.FunctionDef, ast.AsyncFunctionDef)):
            scope = (*scope, node.name)
        owner = ".".join(scope)
        match node:
            # A renamed import can hide a later call from the direct spelling checks.
            case ast.alias(name=name, asname=str()):
                if name in _BUILDERS | _RECEIVER_ENTRIES or name == "load_signing_key":
                    found[owner, name] += 1
            case ast.Name(id="load_signing_key") | ast.Attribute(attr="load_signing_key"):
                found[owner, "load_signing_key"] += 1
            case ast.Call(func=ast.Name(id=name) | ast.Attribute(attr=name)):
                if name in _BUILDERS | _RECEIVER_ENTRIES:
                    found[owner, name] += 1
            case ast.Attribute(value=ast.Attribute(attr="mcp_identity"), attr="signing_key"):
                found[owner, _KEY] += 1
            case ast.Attribute(value=ast.Name(id="identity"), attr="signing_key"):
                if owner == "identity_signer":
                    found[owner, _KEY] += 1
        for child in ast.iter_child_nodes(node):
            visit(child, scope)

    visit(ast.parse(source), ())
    return found


def test_identity_source_inventory() -> None:
    actual = {}
    for path in _PACKAGES.rglob("*.py"):
        relative = path.relative_to(_PACKAGES)
        if "tests" not in relative.parts and (sites := _sites(path.read_text())):
            actual[relative.as_posix()] = sites
    public = "mcp_identity_public_key_command"
    factory = "identity_signer"
    assert actual == {
        _CLI: {(public, _KEY): 1, (public, "load_signing_key"): 1},
        _MCP: {("_validate_settings", _KEY): 1, ("create_mcp_app", factory): 1},
        "adapters/mcp/daimon/adapters/mcp/door_relay.py": {
            ("_verify_discovery", "verify_door_mcp_token"): 1,
            ("build_door_handler.handle_door_request", "buffer_door_reply"): 1,
            ("build_door_handler.list_for_session", "buffer_door_reply"): 1,
        },
        "adapters/mcp/daimon/adapters/mcp/door_transport.py": {
            ("buffer_door_reply", "door_token"): 1
        },
        "adapters/mcp/daimon/adapters/mcp/personal_relay.py": {
            ("exchange_personal", "buffer_door_reply"): 1
        },
        "adapters/scheduler/daimon/adapters/scheduler/main.py": {("run", factory): 1},
        f"{_WEB}/nodes/data_server.py": {("DataServerNode.from_settings", _KEY): 1},
        f"{_WEB}/runtime.py": {("build_runtime", factory): 1},
        f"{_CORE}/config.py": {("McpIdentitySettings._readable_key", "load_signing_key"): 1},
        f"{_CORE}/server_skills/node.py": {("skills_node_of", _KEY): 1},
        f"{_CORE}/mcp_identity.py": {
            (factory, _KEY): 1,
            (factory, "load_signing_key"): 1,
            (factory, "IdentitySigner"): 1,
        },
        f"{_CORE}/mcp_vault.py": {("prepare_door_slot_update", "mint_door_mcp_token"): 1},
        f"{_CORE}/door_creation.py": {("install_session_doors", "mint_door_mcp_token"): 1},
        f"{_CORE}/door_decision.py": {("decide_read", "verify_door_mcp_token"): 1},
        f"{_CORE}/erasure_fanout.py": {
            ("exchange_erasure", "erasure_request"): 1,
        },
        f"{_CORE}/erasure_queue.py": {("sweep_erasure", "exchange_erasure"): 1},
    }


def test_identity_key_sites() -> None:
    for name, change, control in (
        (_KEY, "s.mcp_identity.signing_key", "s.evals.signing_key"),
        ("load_signing_key", "from m import load_signing_key as f\nf(k)", "load_key(k)"),
        ("IdentitySigner", "mi.IdentitySigner(k, door_names=d)", "s: IdentitySigner"),
        ("identity_signer", "identity_signer(cfg)", "runtime.identity_signer.token(c)"),
    ):
        assert _sites(change) == {("", name): 1}
        assert not _sites(control)
    assert not _sites("jwt.encode(data, obj._key)\npicker.servers\nname.encode('utf8', 'ignore')")

    assert _sites("def identity_signer(identity): return identity.signing_key") == {
        ("identity_signer", _KEY): 1
    }
    assert not _sites("def identity_signer(identity): return identity.other_key")
    source = (
        "def outer():\n    def inner():\n        identity_signer(s)\n        identity_signer(s)"
    )
    assert _sites(source) == {("outer.inner", "identity_signer"): 2}


def test_receiver_entry_sites() -> None:
    for name in sorted(_RECEIVER_ENTRIES):
        assert _sites(f"signer.{name}(declaration)\nsigner.{name}(declaration)") == {("", name): 2}
        assert _sites(f"from receiver import {name} as send\nsend(declaration)") == {("", name): 1}
        assert _sites(f"def {name}(declaration): pass") == {}
