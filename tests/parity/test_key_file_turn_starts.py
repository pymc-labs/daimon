"""Pin key-file makers and every send edge, including continued sessions.

A send has a family; forwarding calls and policy helpers are separate rows.
Adding a send or a key-file writer requires an explicit row here.
"""

from __future__ import annotations

import ast
from collections import Counter
from functools import cache
from pathlib import Path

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
    (CORE + "turn_keys.py", "list_mounted_key_names", "assemble_env_bytes"): 1,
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
    (CORE + "headless_runner.py", "_continued_session"),
    (CORE + "workspace_transfer.py", "transfer_workspace"),
    (CLI + "run/command.py", "run_conversation_observed"),
    (MCP + "tools/agent_chat.py", "_continue_turn_impl"),
    (CORE + "agent_chat_turns.py", "_send"),
    (CORE + "dm_debounce.py", "offer"),
    (CORE + "turn/thread_queue.py", "offer"),
}
EXISTING_REASON = (
    "file fixed at creation; continued under On only under the recorded switch-on (6a rule 3)"
)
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
    (CORE + "turn/run.py", "_run"): ("chat turn", "new or adopted replacement"),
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
    result = {}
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


def _function(tree: ast.Module, name: str) -> ast.FunctionDef | ast.AsyncFunctionDef:
    return next(
        node
        for node in ast.walk(tree)
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)) and node.name == name
    )


def _resolved_sends(
    modules: dict[str, ast.Module], module: str, symbol: str
) -> dict[str, Counter[str]]:
    result = {}
    for path, tree in modules.items():
        aliases = _imported_aliases(tree, module, symbol)
        if symbol == "run_turn":
            aliases |= _imported_aliases(tree, "daimon.core.turn", symbol)
        # An imported module can also be used as driver.run_turn(...).
        module_aliases = {
            alias.asname or alias.name.rsplit(".", 1)[-1]
            for node in ast.walk(tree)
            if isinstance(node, ast.Import)
            for alias in node.names
            if alias.name == module
        }

        class Visitor(ast.NodeVisitor):
            def __init__(self, names: set[str], module_names: set[str]) -> None:
                self.found: Counter[str] = Counter()
                self.stack: list[str] = []
                self.aliases = names
                self.module_aliases = module_names

            def visit_FunctionDef(self, node: ast.FunctionDef | ast.AsyncFunctionDef) -> None:
                self.stack.append(node.name)
                self.generic_visit(node)
                self.stack.pop()

            visit_AsyncFunctionDef = visit_FunctionDef

            def visit_Call(self, node: ast.Call) -> None:
                direct = isinstance(node.func, ast.Name) and node.func.id in self.aliases
                qualified = (
                    isinstance(node.func, ast.Attribute)
                    and node.func.attr == symbol
                    and isinstance(node.func.value, ast.Name)
                    and node.func.value.id in self.module_aliases
                )
                if direct or qualified:
                    self.found[self.stack[-1] if self.stack else "<module>"] += 1
                self.generic_visit(node)

        visitor = Visitor(aliases, module_aliases)
        visitor.visit(tree)
        if visitor.found:
            result[path] = visitor.found
    return result


def test_only_recorded_policy_helpers_make_key_files() -> None:
    modules = _modules()
    found = Counter(
        {
            (path, owner, primitive): count
            for path, tree in modules.items()
            for (owner, primitive), count in _calls(tree, KEY_PRIMITIVES).items()
        }
    )
    assert found == Counter(POLICY_HELPERS)
    assert set(hosted_profiles()) == PROVIDERS.keys()
    for path in PROVIDERS.values():
        assert _calls(modules[path], {"turn_env_file"})
    for path, tree in modules.items():
        imports_key_policy = any(
            (isinstance(node, ast.ImportFrom) and node.module == "daimon.core.credential_env")
            or (
                isinstance(node, ast.Import)
                and any(alias.name == "daimon.core.credential_env" for alias in node.names)
            )
            for node in ast.walk(tree)
        )
        if imports_key_policy:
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
    for path in PREPARED_SENDS:
        assert _calls(modules[path], {"bind_session"}), path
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
        assert Counter(
            {owner: count for (owner, _), count in _calls(modules[path], {"send"}).items()}
        ) == Counter(owners), path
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
    mux_importing_senders = {
        path
        for path, tree in modules.items()
        if any(
            isinstance(node, ast.ImportFrom) and (node.module or "").startswith("mux.drivers.")
            for node in ast.walk(tree)
        )
        and _calls(tree, {"send"})
    }
    assert mux_importing_senders <= SEND_EDGE_ROWS.keys()
    assert _calls(modules[CLI + "commands/openai.py"], {"create"})[("_do_smoke", "create")] >= 1
    assert _calls(modules[CORE + "github_reviews/workers.py"], {"create"})[("run", "create")] == 1
    assert _calls(modules[CORE + "turn/thread_queue.py"], {"offer"})[("offer", "offer")] == 1
    assert _calls(modules[CORE + "dm_debounce.py"], {"offer"})[("offer", "offer")] == 1
    assert _calls(modules[CORE + "agent_chat_turns.py"], {"offer"})[("_send", "offer")] == 1
    for path, owner in EXISTING_SESSION:
        tree = _function(modules[path], owner)
        assert not _calls(
            tree,
            {
                "sync_session_key_file",
                "upload_env_file",
                "upload_env_and_mount",
                "agent_key_file",
                "decide_key_file",
            },
        ), (path, owner, EXISTING_REASON)
        assert not any(
            isinstance(node, ast.Call)
            and isinstance(node.func, ast.Attribute)
            and node.func.attr in {"add", "delete"}
            and isinstance(node.func.value, ast.Attribute)
            and node.func.value.attr == "resources"
            for node in ast.walk(tree)
        ), (path, owner, EXISTING_REASON)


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
    assert _calls(modules[MCP + "tools/agent_chat.py"], {"create_session"})
    assert _calls(modules[CORE + "headless_runner.py"], {"create_session"})
    assert _calls(modules[CORE + "turn/run.py"], {"create_ma_session"})
    for path in PROVIDERS.values():
        assert _calls(modules[path], {"turn_env_file"})
    # OpenAI smoke makes its turn with an initial message; its later send is
    # only a tool result. Gemini's raw review call has no agent key file.
    openai = modules[CLI + "commands/openai.py"]
    assert (
        sum(
            isinstance(node, ast.Call)
            and getattr(node.func, "attr", None) == "create"
            and any(keyword.arg == "initial" for keyword in node.keywords)
            for node in ast.walk(openai)
        )
        == 1
    )
    assert _calls(modules[CORE + "github_reviews/workers.py"], {"create"})[("run", "create")] == 1
