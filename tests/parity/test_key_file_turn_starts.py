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
    (CORE + "headless_runner.py", "_continued_session"),
    (CORE + "workspace_transfer.py", "transfer_workspace"),
    (CLI + "run/command.py", "run_conversation_observed"),
    (MCP + "tools/agent_chat.py", "_continue_turn_impl"),
    (CORE + "agent_chat_turns.py", "_send"),
    (CORE + "dm_debounce.py", "offer"),
    (CORE + "turn/thread_queue.py", "offer"),
}
EXISTING_REASON = "existing non-chat sessions keep the key file mounted at creation"
NOTICE_CALLS = {
    (CORE + "turn/run.py", "run_prepared_turn"): {
        "access_on",
        "key_file_mounted",
        "key_file_enabled",
        "isolated",
        "self_helper",
    },
    (CORE + "headless_runner.py", "run_turn_impl"): {
        "access_on",
        "key_file_mounted",
        "key_file_enabled",
        "feature_place",
    },
    (CLI + "run/command.py", "run_conversation_observed"): {
        "key_file_mounted",
        "key_file_enabled",
        "feature_place",
    },
    (MCP + "tools/agent_chat.py", "_start_turn_impl"): {
        "key_file_mounted",
        "key_file_enabled",
        "isolated",
    },
    (MCP + "tools/agent_chat.py", "_continue_turn_impl"): {
        "key_file_mounted",
        "key_file_enabled",
        "feature_place",
    },
}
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


def _attribute_chain(node: ast.expr) -> str | None:
    if isinstance(node, ast.Name):
        return node.id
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
        and _calls(tree, {"send"})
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


def _resolved_sends(
    modules: dict[str, ast.Module], module: str, symbol: str
) -> dict[str, Counter[str]]:
    result = {}
    for path, tree in modules.items():
        aliases = _imported_aliases(tree, module, symbol)
        if symbol == "run_turn":
            aliases |= _imported_aliases(tree, "daimon.core.turn", symbol)
        # An imported module can also be used as driver.run_turn(...).
        module_aliases = _module_aliases(tree, module)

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
                    and _attribute_chain(node.func.value) in self.module_aliases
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
    assert _mux_importing_senders(modules) <= SEND_EDGE_ROWS.keys()
    assert _calls(modules[CLI + "commands/openai.py"], {"create"})[("_do_smoke", "create")] >= 1
    assert _calls(modules[CORE + "github_reviews/workers.py"], {"create"})[("run", "create")] == 1
    assert _resolved_sends(modules, "daimon.core.turn.steering", "offer") == {
        CORE + "turn/thread_queue.py": Counter({"offer": 1}),
        CORE + "dm_debounce.py": Counter({"offer": 1}),
        CORE + "agent_chat_turns.py": Counter({"_send": 1}),
    }
    for path, owner in EXISTING_SESSION:
        assert _existing_owner_is_unchanged(modules[path], owner), (path, owner, EXISTING_REASON)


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
    assert not _calls(modules[CORE + "long_jobs_ma.py"], {"create_session"})
    assert not any(
        isinstance(node, ast.keyword) and node.arg == "keys_file"
        for node in ast.walk(modules[CORE + "long_jobs_selfhosted.py"])
    )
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


def _notice_call_sites(modules: dict[str, ast.Module]) -> dict[tuple[str, str], list[ast.Call]]:
    found: dict[tuple[str, str], list[ast.Call]] = {}
    for path, tree in modules.items():
        direct = _imported_aliases(
            tree, "daimon.core.turn.agent_notices", "message_with_github_key_notice"
        )
        modules_named = _module_aliases(tree, "daimon.core.turn.agent_notices")
        for node in ast.walk(tree):
            if not isinstance(node, ast.Call):
                continue
            if not (
                isinstance(node.func, ast.Name)
                and node.func.id in direct
                or isinstance(node.func, ast.Attribute)
                and node.func.attr == "message_with_github_key_notice"
                and _attribute_chain(node.func.value) in modules_named
            ):
                continue
            owner = next(
                (
                    function.name
                    for function in ast.walk(tree)
                    if isinstance(function, (ast.FunctionDef, ast.AsyncFunctionDef))
                    and node in ast.walk(function)
                ),
                "<module>",
            )
            found.setdefault((path, owner), []).append(node)
    return found


def test_every_key_notice_uses_the_mounted_file_boundary() -> None:
    calls = _notice_call_sites(_modules())
    assert calls.keys() == NOTICE_CALLS.keys()
    for (path, owner), owner_calls in calls.items():
        assert len(owner_calls) == 1, (path, owner)
        assert NOTICE_CALLS[path, owner] <= {keyword.arg for keyword in owner_calls[0].keywords}, (
            path,
            owner,
        )
    notice = _modules()[CORE + "turn/agent_notices.py"]
    lookup = _function(notice, "github_key_notice_for")
    assert _calls(lookup, {"_withheld_for_turn"}) == {
        ("github_key_notice_for", "_withheld_for_turn"): 1
    }
    assert _calls(notice, {"github_withheld_keys_notice"}) == {
        ("github_key_notice_for", "github_withheld_keys_notice"): 1
    }
    direct = _resolved_sends(_modules(), "daimon.core.turn.agent_notices", "github_key_notice_for")
    assert direct == {}
    assert _calls(notice, {"github_key_notice_for"}) == {
        ("message_with_github_key_notice", "github_key_notice_for"): 1
    }


def _assert_provider_key_file_answers(modules: dict[str, ast.Module]) -> None:
    expected = {
        CORE + "session_preparation.py",
        CORE + "turn/openai_host.py",
        CORE + "turn/gemini_prepare.py",
        CORE + "turn/selfhosted_host.py",
    }
    found = {
        path: [
            node
            for node in ast.walk(tree)
            if isinstance(node, ast.Call) and getattr(node.func, "id", None) == "PreparedTurn"
        ]
        for path, tree in modules.items()
    }
    found = {path: calls for path, calls in found.items() if calls}
    assert found.keys() == expected
    for path, constructors in found.items():
        assert len(constructors) == 1, path
        assert (
            sum(keyword.arg == "key_file_carried" for keyword in constructors[0].keywords) == 1
        ), path
    run = _function(modules[CORE + "turn/run.py"], "run_prepared_turn")
    calls = [
        node
        for node in ast.walk(run)
        if isinstance(node, ast.Call)
        and isinstance(node.func, ast.Name)
        and node.func.id == "message_with_github_key_notice"
    ]
    assert len(calls) == 1
    carried = next(
        keyword.value for keyword in calls[0].keywords if keyword.arg == "key_file_mounted"
    )
    assert isinstance(carried, ast.Call)
    assert isinstance(carried.func, ast.Name) and carried.func.id == "_prepared_key_file_carried"
    assert len(carried.args) == 1 and isinstance(carried.args[0], ast.Name)
    assert carried.args[0].id == "prepared"
    helper = _function(modules[CORE + "turn/run.py"], "_prepared_key_file_carried")
    assert len(helper.body) == 2  # docstring, then the one prepared answer
    result = helper.body[1]
    assert isinstance(result, ast.Return) and isinstance(result.value, ast.Attribute)
    assert isinstance(result.value.value, ast.Name) and result.value.value.id == "prepared"
    assert result.value.attr == "key_file_carried"


def test_every_provider_prepares_one_key_file_answer_for_the_shared_notice() -> None:
    _assert_provider_key_file_answers(_modules())


def test_missing_provider_key_file_answer_is_detected() -> None:
    path = CORE + "turn/gemini_prepare.py"
    changed = copy.deepcopy(_modules()[path])
    constructor = next(
        node
        for node in ast.walk(changed)
        if isinstance(node, ast.Call) and getattr(node.func, "id", None) == "PreparedTurn"
    )
    constructor.keywords = [
        keyword for keyword in constructor.keywords if keyword.arg != "key_file_carried"
    ]
    with pytest.raises(AssertionError):
        _assert_provider_key_file_answers({**_modules(), path: changed})


def test_new_notice_path_without_a_file_decision_is_detected() -> None:
    changed = {
        **_modules(),
        "probe.py": ast.parse(
            "from daimon.core.turn.agent_notices import message_with_github_key_notice\n"
            "async def new_turn(): await message_with_github_key_notice('hello', db, tenant, agent)"
        ),
    }
    with pytest.raises(AssertionError):
        assert _notice_call_sites(changed).keys() == NOTICE_CALLS


def test_module_qualified_notice_path_is_detected() -> None:
    changed = {
        **_modules(),
        "probe.py": ast.parse(
            "from daimon.core.turn import agent_notices\n"
            "async def new_turn(): await agent_notices.message_with_github_key_notice('hello', db, tenant, agent)"
        ),
    }
    assert ("probe.py", "new_turn") in _notice_call_sites(changed)


def test_second_notice_in_an_existing_turn_is_detected() -> None:
    path = CORE + "turn/run.py"
    probe = copy.deepcopy(_modules()[path])
    extra = ast.parse(
        "async def extra(): await message_with_github_key_notice('hello', db, tenant, agent)"
    )
    _function(probe, "run_prepared_turn").body.append(extra.body[0])
    calls = _notice_call_sites({**_modules(), path: probe})
    with pytest.raises(AssertionError):
        assert all(len(owner_calls) == 1 for owner_calls in calls.values())


@pytest.mark.parametrize(
    "source",
    (
        "from daimon.core.turn import driver\nasync def extra(): await driver.run_turn()",
        "import daimon.core.turn.driver\nasync def extra(): await daimon.core.turn.driver.run_turn()",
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
