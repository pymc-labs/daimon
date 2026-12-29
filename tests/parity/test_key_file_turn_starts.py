"""Pin key-file makers and every send edge, including continued sessions.

A send has a family; forwarding calls and policy helpers are separate rows.
Adding a send or a key-file writer requires an explicit row here.
"""

from __future__ import annotations

import ast
import copy
from collections import Counter
from functools import cache
from pathlib import Path

import pytest
from daimon.core.turn.runtimes import hosted_profiles

PACKAGES = Path(__file__).resolve().parents[2] / "packages"
CORE = "core/daimon/core/"
MCP = "adapters/mcp/daimon/adapters/mcp/"
CLI = "adapters/cli/daimon/adapters/cli/"

# (module, innermost function, primitive) -> number of call sites. These rows
# make policy, forwarding and actual turn starts independently reviewable.
POLICY_HELPERS = {
    (CORE + "credential_env.py", "decide_key_file", "assemble_env_bytes"): 1,
    (CORE + "credential_env.py", "agent_key_file", "decide_key_file"): 1,
    (CORE + "credential_env.py", "upload_env_file", "assemble_env_bytes"): 1,
    (CORE + "credential_env.py", "upload_env_and_mount", "agent_key_file"): 1,
    (CORE + "credential_env.py", "upload_env_and_mount", "upload_env_file"): 1,
    (CORE + "sessions.py", "create_session", "upload_env_and_mount"): 1,
    (CORE + "session_preparation_stages.py", "desired_snapshot_for", "decide_key_file"): 1,
    (CORE + "session_update_ops.py", "_replace_env_file", "agent_key_file"): 1,
    (CORE + "session_update_ops.py", "_replace_env_file", "upload_env_file"): 1,
    (CORE + "turn/provider_env.py", "agent_env_file", "agent_key_file"): 1,
    (CORE + "turn/provider_env.py", "turn_env_file", "agent_env_file"): 1,
    (CORE + "turn_keys.py", "list_mounted_key_names", "decide_key_file"): 1,
    (CORE + "turn/prepare.py", "_env_bytes_sha256", "agent_env_file"): 1,
    (CORE + "turn/prepare.py", "create_ma_session", "_env_bytes_sha256"): 1,
    (CORE + "turn/openai_host.py", "_prepare_with_runtime", "turn_env_file"): 1,
    (CORE + "turn/gemini_prepare.py", "_prepare_gemini_turn", "turn_env_file"): 1,
    (CORE + "turn/selfhosted_host.py", "_keys_file", "turn_env_file"): 1,
}
KEY_PRIMITIVES = {row[2] for row in POLICY_HELPERS}
PROVIDERS = {
    "openai.persistent_workspace": CORE + "turn/openai_host.py",
    "gemini.inline_reuse": CORE + "turn/gemini_prepare.py",
    "selfhosted.loop": CORE + "turn/selfhosted_host.py",
}

PREPARED_SENDS = {
    CORE + "agent_chat_turns.py": {"drive_turn": 1},
    CORE + "helpers.py": {"_run": 1},
    CORE + "provider_routine.py": {"run_provider_routine": 1},
    CORE + "direct_messages.py": {"_run_admitted_dm_turn": 1},
    CORE + "evals/runner/turns.py": {"_turn": 1},
    "adapters/discord/daimon/adapters/discord/bot.py": {
        "_run_continuation_turn_observed": 1,
        "_orchestrate_observed_guarded": 1,
    },
    "adapters/discord/daimon/adapters/discord/wizard_submit.py": {
        "run_wizard_submit_turn_observed": 1,
    },
    "adapters/slack/daimon/adapters/slack/app.py": {
        "_run_thread_turn_observed_guarded": 1,
        "_run_continuation_turn_observed": 1,
    },
    "adapters/teams/daimon/adapters/teams/app.py": {"_bind_and_run": 1},
    "adapters/web/daimon/adapters/web/turns.py": {"_bind_and_run": 1},
}
DRIVER_SENDS = {
    CORE + "turn/run.py": {"_run": 2},
    CORE + "headless_runner.py": {"run_turn_impl": 1},
    CORE + "long_jobs_ma.py": {"drive": 1},
    CORE + "workspace_transfer.py": {"transfer_workspace": 1},
    CLI + "run/command.py": {"run_conversation_observed": 1},
}
EXISTING_SESSION = {
    (CORE + "headless_runner.py", "run_turn_impl"),
    (CORE + "headless_runner.py", "_continued_session"),
    (CORE + "workspace_transfer.py", "transfer_workspace"),
    (CLI + "run/command.py", "run_conversation_observed"),
    (MCP + "tools/agent_chat.py", "_continue_turn_impl"),
    (CORE + "agent_chat_turns.py", "_send"),
    (CORE + "dm_debounce.py", "offer"),
    (CORE + "turn/thread_queue.py", "offer"),
}
EXISTING_REASON = "existing non-chat sessions keep the key file mounted at creation"
TURN_IO_IMPORTERS = {
    CORE + path
    for path in (
        "long_jobs_ma.py",
        "workspace_transfer.py",
        "direct_messages.py",
        "turn/run.py",
        "turn/orphan_card.py",
        "turn/driver.py",
    )
} | {
    MCP + "tools/_conversation_calls.py",
    MCP + "tools/_agent_chat_safety.py",
}
SEND_EDGE_ROWS = {
    CORE + "turn/io.py": {"deliver": 1},
    CORE + "turn/gemini.py": {"deliver": 1, "answer_no_tools": 1},
    CORE + "turn/hosted_io.py": {
        "_deliver": 2,
        "send": 2,
        "_resolve_inputs": 1,
        "_resent": 2,
    },
    CORE + "turn/driver.py": {
        "_refuse_blocked": 1,
        "_send_decision_batch": 1,
        "_send_initial": 1,
        "_consume_with_reconnect": 1,
    },
    CORE + "long_jobs_selfhosted.py": {"drive": 1},
    MCP + "resource_ports.py": {"send_session_events": 1},
    MCP + "tools/_agent_chat_safety.py": {"_answer": 1},
    CLI + "commands/openai.py": {"_do_smoke": 1},
    "mux/mux/drivers/anthropic/turn.py": {"send": 1, "cancel": 1},
    "mux/mux/drivers/anthropic/core_admin.py": {"interrupt_orphan": 1},
    "mux/mux/drivers/anthropic/sessions_lifecycle.py": {"begin_create": 1},
    "mux/mux/drivers/anthropic/resources/_secrets.py": {"credential_request": 1},
    "mux/mux/drivers/anthropic/resources/session_tools.py": {"send": 1},
    "mux/mux/drivers/openai/turn.py": {"steer": 1},
}
DIRECT_FAMILIES = {
    (CORE + "turn/run.py", "_run"): (
        "chat turn",
        "new or adopted replacement",
        "recovery adoption",
        "backfilled snapshot",
        "unreadable snapshot",
    ),
    (CORE + "headless_runner.py", "run_turn_impl"): (
        "new Claude session",
        "existing Claude session",
    ),
    (CORE + "long_jobs_ma.py", "drive"): ("holds no agent keys",),
    (CORE + "workspace_transfer.py", "transfer_workspace"): ("existing Claude session",),
    (CLI + "run/command.py", "run_conversation_observed"): ("existing Claude session",),
    (MCP + "tools/agent_chat.py", "_start_turn_impl"): ("new Claude session",),
    (MCP + "tools/agent_chat.py", "_continue_turn_impl"): ("existing Claude session",),
    (CORE + "long_jobs_selfhosted.py", "drive"): ("holds no agent keys",),
    (CLI + "commands/openai.py", "_do_smoke"): ("holds no agent keys", "same turn"),
    (CORE + "github_reviews/workers.py", "run"): ("holds no agent keys",),
    (CORE + "agent_chat_turns.py", "_send"): ("existing Claude session",),
    (CORE + "dm_debounce.py", "offer"): ("existing Claude session",),
    (CORE + "turn/thread_queue.py", "offer"): ("existing Claude session",),
}


@cache
def _modules() -> dict[str, ast.Module]:
    result: dict[str, ast.Module] = {}
    for base in ("core/daimon", "adapters", "mux/mux/drivers"):
        for path in (PACKAGES / base).rglob("*.py"):
            if "/tests/" in str(path):
                continue
            result[str(path.relative_to(PACKAGES))] = ast.parse(path.read_text())
    return result


def _calls(tree: ast.AST, names: set[str]) -> Counter[tuple[str, str]]:
    found: Counter[tuple[str, str]] = Counter()
    stack: list[str] = []

    class Visitor(ast.NodeVisitor):
        def visit_FunctionDef(self, node: ast.FunctionDef | ast.AsyncFunctionDef) -> None:
            stack.append(node.name)
            self.generic_visit(node)
            stack.pop()

        visit_AsyncFunctionDef = visit_FunctionDef

        def visit_Call(self, node: ast.Call) -> None:
            name = (
                node.func.id
                if isinstance(node.func, ast.Name)
                else getattr(node.func, "attr", None)
            )
            if name in names:
                found[stack[-1] if stack else "<module>", name] += 1
            self.generic_visit(node)

    Visitor().visit(tree)
    return found


def _imported_aliases(tree: ast.Module, module: str, symbol: str) -> set[str]:
    return {
        alias.asname or alias.name
        for node in ast.walk(tree)
        if isinstance(node, ast.ImportFrom) and node.module == module
        for alias in node.names
        if alias.name == symbol
    }


def _attribute_chain(node: ast.expr) -> str | None:
    if isinstance(node, ast.Name):
        return node.id
    if isinstance(node, ast.Call):
        return _attribute_chain(node.func)
    if isinstance(node, ast.Attribute):
        parent = _attribute_chain(node.value)
        return f"{parent}.{node.attr}" if parent else None
    return None


def _module_aliases(tree: ast.Module, module: str) -> set[str]:
    names: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            names.update(alias.asname or module for alias in node.names if alias.name == module)
        elif isinstance(node, ast.ImportFrom) and node.module:
            prefix = node.module + "."
            if module.startswith(prefix):
                suffix = module.removeprefix(prefix)
                first, _, rest = suffix.partition(".")
                for alias in node.names:
                    if alias.name == first:
                        names.add((alias.asname or first) + (f".{rest}" if rest else ""))
    return names


def _module_name(path: str) -> str:
    return ".".join(Path(path).with_suffix("").parts[1:])


def _canonical_calls(tree: ast.Module, path: str) -> Counter[tuple[str, str]]:
    """Resolve imports and local calls to their full targets, per function."""
    current = _module_name(path)
    bindings: dict[str, str] = {}
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                bindings[alias.asname or alias.name.split(".")[0]] = (
                    alias.name if alias.asname else alias.name.split(".")[0]
                )
        elif isinstance(node, ast.ImportFrom) and node.module:
            module = node.module
            if node.level:
                base = current.split(".")[: -node.level]
                module = ".".join([*base, module])
            for alias in node.names:
                bindings[alias.asname or alias.name] = f"{module}.{alias.name}"
    # The package exports the driver's primitive under the same name.
    reexports = {"daimon.core.turn.run_turn": "daimon.core.turn.driver.run_turn"}
    found: Counter[tuple[str, str]] = Counter()
    stack: list[str] = []

    class Visitor(ast.NodeVisitor):
        def visit_FunctionDef(self, node: ast.FunctionDef | ast.AsyncFunctionDef) -> None:
            stack.append(node.name)
            self.generic_visit(node)
            stack.pop()

        visit_AsyncFunctionDef = visit_FunctionDef

        def visit_Call(self, node: ast.Call) -> None:
            chain = _attribute_chain(node.func)
            if chain:
                first, *rest = chain.split(".")
                target = ".".join([bindings.get(first, f"{current}.{first}"), *rest])
                found[stack[-1] if stack else "<module>", reexports.get(target, target)] += 1
            self.generic_visit(node)

    Visitor().visit(tree)
    return found


def _function(tree: ast.Module, name: str) -> ast.FunctionDef | ast.AsyncFunctionDef:
    return next(
        node
        for node in ast.walk(tree)
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)) and node.name == name
    )


def _imports_key_policy(tree: ast.Module) -> bool:
    return bool(_module_aliases(tree, "daimon.core.credential_env")) or any(
        isinstance(node, ast.ImportFrom) and node.module == "daimon.core.credential_env"
        for node in ast.walk(tree)
    )


def _mux_importing_senders(modules: dict[str, ast.Module]) -> set[str]:
    return {
        path
        for path, tree in modules.items()
        if any(
            (isinstance(node, ast.ImportFrom) and (node.module or "").startswith("mux.drivers"))
            or (
                isinstance(node, ast.Import)
                and any(alias.name.startswith("mux.drivers") for alias in node.names)
            )
            for node in ast.walk(tree)
        )
        and any(target.endswith(".send") for _, target in _canonical_calls(tree, path))
    }


def _existing_owner_is_unchanged(tree: ast.Module, owner: str) -> bool:
    body = _function(tree, owner)
    return not _calls(
        body,
        {
            "sync_session_key_file",
            "upload_env_file",
            "upload_env_and_mount",
            "agent_key_file",
            "decide_key_file",
            "add_session_file_record",
            "remove_session_resource_record",
        },
    ) and not any(
        isinstance(node, ast.Call)
        and isinstance(node.func, ast.Attribute)
        and node.func.attr in {"add", "delete"}
        and isinstance(node.func.value, ast.Attribute)
        and node.func.value.attr == "resources"
        for node in ast.walk(body)
    )


def _existing_owner_has_no_key_policy(tree: ast.Module, path: str, owner: str) -> bool:
    calls = _canonical_calls(tree, path)
    blocked = {
        "sync_session_key_file",
        "upload_env_file",
        "upload_env_and_mount",
        "agent_key_file",
        "decide_key_file",
        "add_session_file_record",
        "remove_session_resource_record",
    }
    for (function, target), count in calls.items():
        if function == owner and count and target.rsplit(".", 1)[-1] in blocked:
            return False
        if function == owner and count and ".agent_notices." in target:
            return False
    return _existing_owner_is_unchanged(tree, owner)


def _resolved_sends(
    modules: dict[str, ast.Module], module: str, symbol: str
) -> dict[str, Counter[str]]:
    target = f"{module}.{symbol}"
    return {
        path: Counter(
            {
                owner: count
                for (owner, name), count in _canonical_calls(tree, path).items()
                if name == target
            }
        )
        for path, tree in modules.items()
        if any(name == target for _, name in _canonical_calls(tree, path))
    }


def _initial_message_creators(modules: dict[str, ast.Module]) -> Counter[tuple[str, str]]:
    found: Counter[tuple[str, str]] = Counter()
    for path, tree in modules.items():

        class Visitor(ast.NodeVisitor):
            def __init__(self, module_path: str) -> None:
                self.path = module_path
                self.stack: list[str] = []

            def visit_FunctionDef(self, node: ast.FunctionDef | ast.AsyncFunctionDef) -> None:
                self.stack.append(node.name)
                self.generic_visit(node)
                self.stack.pop()

            visit_AsyncFunctionDef = visit_FunctionDef

            def visit_Call(self, node: ast.Call) -> None:
                chain = _attribute_chain(node.func)
                if (
                    chain
                    and (chain == "sessions.create" or chain.endswith(".sessions.create"))
                    and any(kw.arg == "initial" for kw in node.keywords)
                ):
                    found[self.path, self.stack[-1] if self.stack else "<module>"] += 1
                self.generic_visit(node)

        Visitor(path).visit(tree)
    return found


def _long_job_has_no_key_file(tree: ast.Module, owner: str) -> bool:
    for node in ast.walk(_function(tree, owner)):
        if not isinstance(node, ast.Call):
            continue
        chain = _attribute_chain(node.func) or ""
        if chain.endswith(("run_turn", "events.send", "create_isolated_session")) and any(
            kw.arg in {"keys_file", "env_file", "key_file"} for kw in node.keywords
        ):
            return False
    return True


def _prepared_owner_is_bound(tree: ast.Module, path: str, owner: str) -> bool:
    calls = _canonical_calls(tree, path)
    target = "daimon.core.turn.prepare.bind_session"
    if owner == "_run_admitted_dm_turn":
        return all(
            calls[binder, target] == 1
            for binder in ("reply_to_dm_result", "run_channel_timer", "_run_dm_fire")
        )
    return calls[owner, target] == 1


def _families_are_valid(families: dict[tuple[str, str], tuple[str, ...]]) -> bool:
    allowed = {
        "chat turn",
        "new or adopted replacement",
        "recovery adoption",
        "backfilled snapshot",
        "unreadable snapshot",
        "new Claude session",
        "existing Claude session",
        "holds no agent keys",
        "same turn",
    }
    if not all(family in allowed for names in families.values() for family in names):
        return False
    if families.get((CORE + "turn/run.py", "_run")) != (
        "chat turn",
        "new or adopted replacement",
        "recovery adoption",
        "backfilled snapshot",
        "unreadable snapshot",
    ):
        return False
    if families.get((CORE + "headless_runner.py", "run_turn_impl")) != (
        "new Claude session",
        "existing Claude session",
    ):
        return False
    if any(
        "existing Claude session" not in families.get((path, owner), ())
        for path, owner in EXISTING_SESSION
        if (path, owner) in families
    ):
        return False
    return all(
        families.get(row) == ("holds no agent keys",)
        for row in (
            (CORE + "long_jobs_ma.py", "drive"),
            (CORE + "long_jobs_selfhosted.py", "drive"),
        )
    )


def _send_counts(tree: ast.Module, path: str) -> Counter[str]:
    counts: Counter[str] = Counter()
    for (owner, target), count in _canonical_calls(tree, path).items():
        if target.endswith(".send"):
            counts[owner] += count
    return counts


def test_only_recorded_policy_helpers_make_key_files() -> None:
    modules = _modules()
    found = Counter(
        {
            (path, owner, target.rsplit(".", 1)[-1]): count
            for path, tree in modules.items()
            for (owner, target), count in _canonical_calls(tree, path).items()
            if target.rsplit(".", 1)[-1] in KEY_PRIMITIVES
        }
    )
    assert found == Counter(POLICY_HELPERS)
    assert set(hosted_profiles()) == PROVIDERS.keys()
    for path in PROVIDERS.values():
        assert any(
            target == "daimon.core.turn.provider_env.turn_env_file"
            for _, target in _canonical_calls(modules[path], path)
        )
    for path, tree in modules.items():
        if _imports_key_policy(tree):
            assert not _calls(tree, {"download"}), path
    assert "sync_session_key_file" not in (PACKAGES / CORE / "session_update_ops.py").read_text()


def test_every_driver_and_prepared_send_has_a_family() -> None:
    modules = _modules()
    assert _resolved_sends(modules, "daimon.core.turn.driver", "run_turn") == {
        path: Counter(owners) for path, owners in DRIVER_SENDS.items()
    }
    assert _resolved_sends(modules, "daimon.core.turn.run", "run_prepared_turn") == {
        path: Counter(owners) for path, owners in PREPARED_SENDS.items()
    }
    for path, owners in PREPARED_SENDS.items():
        for owner in owners:
            assert _prepared_owner_is_bound(modules[path], path, owner), (path, owner)
    # The two sends in turn/run.py are distinct: normal chat and recovery.
    assert _calls(modules[CORE + "turn/run.py"], {"run_turn"})[("_run", "run_turn")] == 2


def test_non_chat_sends_and_forwarders_are_accounted_for() -> None:
    modules = _modules()
    mcp = modules[MCP + "tools/agent_chat.py"]
    assert _calls(mcp, {"_send_billed"}) == Counter(
        {
            ("_start_turn_impl", "_send_billed"): 1,
            ("_continue_turn_impl", "_send_billed"): 1,
        }
    )
    assert _calls(mcp, {"send_session_events"}) == Counter(
        {
            ("_send_billed", "send_session_events"): 1,
            ("_cancel_turn_impl", "send_session_events"): 1,
        }
    )
    assert _resolved_sends(
        modules, "daimon.adapters.mcp.resource_ports", "send_session_events"
    ) == {MCP + "tools/agent_chat.py": Counter({"_send_billed": 1, "_cancel_turn_impl": 1})}
    for path, owners in SEND_EDGE_ROWS.items():
        assert _send_counts(modules[path], path) == Counter(owners), path
    # A new module with a turn IO, or a new send in one already using it, fails.
    importers = {
        path
        for path, tree in modules.items()
        if _imported_aliases(tree, "daimon.core.turn.io", "turn_io")
    }
    assert importers == TURN_IO_IMPORTERS
    for path in importers:
        if path not in SEND_EDGE_ROWS:
            assert not _calls(modules[path], {"send"}), path
    # Mux wire sends and the direct self-hosted send are forwarding calls,
    # except the listed long-job turn. A new mux sender gets a new row.
    mux_senders = {
        path
        for path, tree in modules.items()
        if path.startswith("mux/mux/drivers/") and _calls(tree, {"send"})
    }
    assert mux_senders == {path for path in SEND_EDGE_ROWS if path.startswith("mux/")}
    assert _mux_importing_senders(modules) <= SEND_EDGE_ROWS.keys()
    assert _calls(modules[CLI + "commands/openai.py"], {"create"})[("_do_smoke", "create")] >= 1
    assert _calls(modules[CORE + "github_reviews/workers.py"], {"create"})[("run", "create")] == 1
    assert _resolved_sends(modules, "daimon.core.turn.steering", "offer") == {
        CORE + "turn/thread_queue.py": Counter({"offer": 1}),
        CORE + "dm_debounce.py": Counter({"offer": 1}),
        CORE + "agent_chat_turns.py": Counter({"_send": 1}),
    }
    for path, owner in EXISTING_SESSION:
        assert _existing_owner_has_no_key_policy(modules[path], path, owner), (
            path,
            owner,
            EXISTING_REASON,
        )


def test_each_entry_family_keeps_its_file_boundary() -> None:
    modules = _modules()
    direct = (
        {(path, owner) for path, owners in DRIVER_SENDS.items() for owner in owners}
        | {
            (MCP + "tools/agent_chat.py", name)
            for name in ("_start_turn_impl", "_continue_turn_impl")
        }
        | {
            (CORE + "long_jobs_selfhosted.py", "drive"),
            (CLI + "commands/openai.py", "_do_smoke"),
            (CORE + "github_reviews/workers.py", "run"),
            (CORE + "agent_chat_turns.py", "_send"),
            (CORE + "dm_debounce.py", "offer"),
            (CORE + "turn/thread_queue.py", "offer"),
        }
    )
    assert direct == DIRECT_FAMILIES.keys()
    assert _families_are_valid(DIRECT_FAMILIES)
    mcp_calls = _canonical_calls(modules[MCP + "tools/agent_chat.py"], MCP + "tools/agent_chat.py")
    for symbol in ("create_session", "create_isolated_session"):
        assert mcp_calls["_start_turn_impl", f"daimon.core.sessions.{symbol}"] == 1
    headless_calls = _canonical_calls(
        modules[CORE + "headless_runner.py"], CORE + "headless_runner.py"
    )
    assert headless_calls["_assemble_session", "daimon.core.sessions.create_session"] == 1
    run_calls = _canonical_calls(modules[CORE + "turn/run.py"], CORE + "turn/run.py")
    assert (
        run_calls["_replace_dead_session_locked", "daimon.core.turn.prepare.create_ma_session"] == 1
    )
    assert not any(
        target == "daimon.core.sessions.create_session"
        for _, target in _canonical_calls(
            modules[CORE + "long_jobs_ma.py"], CORE + "long_jobs_ma.py"
        )
    )
    for path in (CORE + "long_jobs_ma.py", CORE + "long_jobs_selfhosted.py"):
        assert _long_job_has_no_key_file(modules[path], "drive"), path
    for path in PROVIDERS.values():
        assert _calls(modules[path], {"turn_env_file"})
    # OpenAI smoke makes its turn with an initial message; its later send is
    # only a tool result. Gemini's raw review call has no agent key file.
    assert _initial_message_creators(modules) == Counter(
        {(CLI + "commands/openai.py", "_do_smoke"): 1}
    )
    assert _calls(modules[CORE + "github_reviews/workers.py"], {"create"})[("run", "create")] == 1


@pytest.mark.parametrize(
    "source",
    (
        "from daimon.core.turn import driver\nasync def extra(): await driver.run_turn()",
        "import daimon.core.turn.driver\nasync def extra(): await daimon.core.turn.driver.run_turn()",
        "from daimon.core.turn.driver import run_turn as drive\nasync def extra(): await drive()",
        "import daimon.core.turn.driver as drive\nasync def extra(): await drive.run_turn()",
    ),
)
def test_unlisted_module_import_send_is_detected(source: str) -> None:
    changed = {**_modules(), "probe.py": ast.parse(source)}
    assert _resolved_sends(changed, "daimon.core.turn.driver", "run_turn")["probe.py"] == {
        "extra": 1
    }
    with pytest.raises(AssertionError):
        assert _resolved_sends(changed, "daimon.core.turn.driver", "run_turn") == {
            path: Counter(owners) for path, owners in DRIVER_SENDS.items()
        }


def test_missing_continuation_binding_is_detected_in_its_own_function() -> None:
    path = "adapters/discord/daimon/adapters/discord/bot.py"
    probe = copy.deepcopy(_modules()[path])
    owner = _function(probe, "_run_continuation_turn_observed")

    class RemoveBinding(ast.NodeTransformer):
        def visit_Call(self, node: ast.Call) -> ast.expr:
            if isinstance(node.func, ast.Name) and node.func.id == "bind_session":
                return ast.Constant(value=None)
            return self.generic_visit(node)  # type: ignore[return-value]

    RemoveBinding().visit(owner)
    assert _calls(probe, {"bind_session"}), "another function still binds in this module"
    assert (
        _resolved_sends({path: probe}, "daimon.core.turn.run", "run_prepared_turn")[path][
            owner.name
        ]
        == 1
    )
    assert not _prepared_owner_is_bound(probe, path, owner.name)


def test_initial_message_session_in_another_module_is_detected() -> None:
    changed = {
        **_modules(),
        "probe.py": ast.parse("async def extra(sessions): await sessions.create(initial='hello')"),
    }
    assert _initial_message_creators(changed)["probe.py", "extra"] == 1
    assert _initial_message_creators(changed) != Counter(
        {(CLI + "commands/openai.py", "_do_smoke"): 1}
    )


def test_renamed_key_policy_call_is_detected() -> None:
    path = "probe.py"
    probe = ast.parse(
        "from daimon.core.credential_env import decide_key_file as choose\ndef extra(): choose()"
    )
    assert not _calls(probe, KEY_PRIMITIVES), "the spelled-name scan misses this call"
    assert _canonical_calls(probe, path)["extra", "daimon.core.credential_env.decide_key_file"] == 1


def test_renamed_mux_send_is_detected() -> None:
    path = "probe.py"
    changed = {
        **_modules(),
        path: ast.parse(
            "from mux.drivers.anthropic import send as wire\nasync def extra(): await wire()"
        ),
    }
    assert not _calls(changed[path], {"send"}), "the spelled-name scan misses this call"
    assert path in _mux_importing_senders(changed)


def test_family_value_change_is_detected() -> None:
    changed = {**DIRECT_FAMILIES, (CORE + "long_jobs_ma.py", "drive"): ("new Claude session",)}
    assert changed.keys() == DIRECT_FAMILIES.keys()
    assert not _families_are_valid(changed)


@pytest.mark.parametrize(
    "source",
    (
        "from daimon.core.session_update_ops import add_session_file_record as add_key\nadd_key()",
        "import daimon.core.session_update_ops as ops\nops.remove_session_resource_record()",
        "from daimon.core.turn import agent_notices as notices\nnotices.unavailable()",
    ),
)
def test_headless_existing_turn_rejects_resource_changes_and_notices(source: str) -> None:
    path, owner = CORE + "headless_runner.py", "run_turn_impl"
    probe = copy.deepcopy(_modules()[path])
    _function(probe, owner).body.extend(ast.parse(source).body)
    assert not _existing_owner_has_no_key_policy(probe, path, owner)


@pytest.mark.parametrize("path", (CORE + "long_jobs_ma.py", CORE + "long_jobs_selfhosted.py"))
def test_long_job_send_rejects_a_key_file_argument(path: str) -> None:
    probe = copy.deepcopy(_modules()[path])
    _function(probe, "drive").body.append(ast.parse("await run_turn(keys_file='secret')").body[0])
    assert not _long_job_has_no_key_file(probe, "drive")


def test_download_after_package_import_is_detected() -> None:
    probe = ast.parse(
        "from daimon.core import credential_env\nasync def extra(): await files.download()"
    )
    assert _imports_key_policy(probe)
    with pytest.raises(AssertionError):
        assert not _calls(probe, {"download"})


@pytest.mark.parametrize("name", ("add_session_file_record", "remove_session_resource_record"))
def test_existing_session_resource_mutation_is_detected(name: str) -> None:
    path, owner = CORE + "workspace_transfer.py", "transfer_workspace"
    probe = copy.deepcopy(_modules()[path])
    _function(probe, owner).body.append(ast.parse(f"{name}()").body[0])
    with pytest.raises(AssertionError):
        assert _existing_owner_is_unchanged(probe, owner)


def test_unlisted_steering_offer_is_detected() -> None:
    changed = {
        **_modules(),
        "probe.py": ast.parse(
            "from daimon.core.turn import steering\nasync def extra(): await steering.offer()"
        ),
    }
    found = _resolved_sends(changed, "daimon.core.turn.steering", "offer")
    assert found["probe.py"] == {"extra": 1}
    with pytest.raises(AssertionError):
        assert set(found) == {
            CORE + "turn/thread_queue.py",
            CORE + "dm_debounce.py",
            CORE + "agent_chat_turns.py",
        }


@pytest.mark.parametrize(
    "source",
    (
        "from mux.drivers import selfhosted\nasync def extra(): await driver.send()",
        "import mux.drivers.selfhosted\nasync def extra(): await driver.send()",
    ),
)
def test_unlisted_mux_importing_sender_is_detected(source: str) -> None:
    changed = {**_modules(), "probe.py": ast.parse(source)}
    assert "probe.py" in _mux_importing_senders(changed)
    with pytest.raises(AssertionError):
        assert _mux_importing_senders(changed) <= SEND_EDGE_ROWS.keys()


@pytest.mark.parametrize(
    ("path", "source", "blocked"),
    (
        (CORE + "long_jobs_ma.py", "create_session()", "create_session"),
        (CORE + "long_jobs_selfhosted.py", "run(keys_file='secret')", "keys_file"),
    ),
)
def test_long_job_key_file_violation_is_detected(path: str, source: str, blocked: str) -> None:
    probe = copy.deepcopy(_modules()[path])
    probe.body.extend(ast.parse(source).body)
    if blocked == "create_session":
        with pytest.raises(AssertionError):
            assert not _calls(probe, {blocked})
    else:
        with pytest.raises(AssertionError):
            assert not any(
                isinstance(node, ast.keyword) and node.arg == blocked for node in ast.walk(probe)
            )


def test_backend_preview_reads_personal_github_mode() -> None:
    preview = _function(_modules()[CORE + "turn/admission.py"], "_capture_backend_source")
    places = [
        node
        for node in ast.walk(preview)
        if isinstance(node, ast.Call) and getattr(node.func, "id", None) == "place_features"
    ]
    assert any(
        len(call.args) >= 4 and "GITHUB_PERSON_ACCESS_KEY" in ast.unparse(call.args[3])
        for call in places
    )
