"""Every provider turn and direct Managed Agents send decides its key file."""

from __future__ import annotations

import ast
from pathlib import Path

from daimon.core.turn.runtimes import hosted_profiles

ROOT = Path(__file__).resolve().parents[2]
PACKAGES = ROOT / "packages"
DIRECT_SENDS = {
    "adapters/cli/daimon/adapters/cli/run/command.py": (
        "run_conversation_observed",
        "sync_session_key_file",
    ),
    "core/daimon/core/headless_runner.py": ("run_turn_impl", "sync_session_key_file"),
    "core/daimon/core/long_jobs_ma.py": ("drive", "sync_session_key_file"),
    "core/daimon/core/workspace_transfer.py": ("transfer_workspace", "sync_session_key_file"),
    "core/daimon/core/turn/run.py": ("run_prepared_turn_impl", "prepared"),
}
PREPARED_SENDS = {
    "core/daimon/core/agent_chat_turns.py": {"drive_turn"},
    "core/daimon/core/helpers.py": {"_run"},
    "core/daimon/core/provider_routine.py": {"run_provider_routine"},
    "core/daimon/core/direct_messages.py": {"_run_admitted_dm_turn"},
    "core/daimon/core/evals/runner/turns.py": {"_turn"},
    "adapters/discord/daimon/adapters/discord/bot.py": {
        "_run_continuation_turn_observed",
        "_orchestrate_observed_guarded",
    },
    "adapters/discord/daimon/adapters/discord/wizard_submit.py": {
        "run_wizard_submit_turn_observed"
    },
    "adapters/slack/daimon/adapters/slack/app.py": {
        "_run_thread_turn_observed_guarded",
        "_run_continuation_turn_observed",
    },
    "adapters/teams/daimon/adapters/teams/app.py": {"_bind_and_run"},
    "adapters/web/daimon/adapters/web/turns.py": {"_bind_and_run"},
}
PROVIDERS = {
    "openai.persistent_workspace": "core/daimon/core/turn/openai_host.py",
    "gemini.inline_reuse": "core/daimon/core/turn/gemini_prepare.py",
    "selfhosted.loop": "core/daimon/core/turn/selfhosted_host.py",
}


def _tree(relative: str) -> ast.Module:
    return ast.parse((PACKAGES / relative).read_text())


def _calls(tree: ast.AST) -> set[str]:
    return {
        name
        for node in ast.walk(tree)
        if isinstance(node, ast.Call)
        for name in (
            node.func.id if isinstance(node.func, ast.Name) else getattr(node.func, "attr", None),
        )
        if name is not None
    }


def _direct_sends() -> dict[str, set[str]]:
    found: dict[str, set[str]] = {}
    for root in (PACKAGES / "core/daimon", PACKAGES / "adapters"):
        for path in root.rglob("*.py"):
            if "/tests/" in str(path):
                continue
            tree = ast.parse(path.read_text())
            aliases = {
                alias.asname or alias.name
                for node in ast.walk(tree)
                if isinstance(node, ast.ImportFrom) and node.module == "daimon.core.turn.driver"
                for alias in node.names
                if alias.name == "run_turn"
            }
            if not aliases:
                continue

            class Visitor(ast.NodeVisitor):
                def __init__(self, names: set[str]) -> None:
                    self.names = names
                    self.owner: str | None = None
                    self.sends: set[str] = set()

                def visit_AsyncFunctionDef(self, node: ast.AsyncFunctionDef) -> None:
                    prior = self.owner
                    self.owner = prior or node.name
                    self.generic_visit(node)
                    self.owner = prior

                def visit_Call(self, node: ast.Call) -> None:
                    if isinstance(node.func, ast.Name) and node.func.id in self.names:
                        self.sends.add(self.owner or "<module>")
                    self.generic_visit(node)

            visitor = Visitor(aliases)
            visitor.visit(tree)
            if visitor.sends:
                found[str(path.relative_to(PACKAGES))] = visitor.sends
    return found


def test_every_direct_session_send_is_accounted_for() -> None:
    assert _direct_sends() == {relative: {owner} for relative, (owner, _) in DIRECT_SENDS.items()}
    for relative, (owner, decision) in DIRECT_SENDS.items():
        function = next(
            node
            for node in ast.walk(_tree(relative))
            if isinstance(node, ast.AsyncFunctionDef) and node.name == owner
        )
        assert decision in {
            name
            for node in ast.walk(function)
            for name in (node.id if isinstance(node, ast.Name) else getattr(node, "attr", None),)
            if name is not None
        }, relative


def test_every_prepared_session_send_is_accounted_for() -> None:
    found: dict[str, set[str]] = {}
    for root in (PACKAGES / "core/daimon", PACKAGES / "adapters"):
        for path in root.rglob("*.py"):
            if "/tests/" in str(path):
                continue

            class Visitor(ast.NodeVisitor):
                def __init__(self) -> None:
                    self.owner: str | None = None
                    self.sends: set[str] = set()

                def visit_AsyncFunctionDef(self, node: ast.AsyncFunctionDef) -> None:
                    prior = self.owner
                    self.owner = prior or node.name
                    self.generic_visit(node)
                    self.owner = prior

                def visit_Call(self, node: ast.Call) -> None:
                    if isinstance(node.func, ast.Name) and node.func.id == "run_prepared_turn":
                        self.sends.add(self.owner or "<module>")
                    self.generic_visit(node)

            visitor = Visitor()
            visitor.visit(ast.parse(path.read_text()))
            if visitor.sends:
                found[str(path.relative_to(PACKAGES))] = visitor.sends
    assert found == PREPARED_SENDS
    assert "decide_key_file" in _calls(_tree("core/daimon/core/session_preparation_stages.py"))


def test_every_provider_prepares_its_file_through_the_shared_decision() -> None:
    assert set(hosted_profiles()) == PROVIDERS.keys()
    for relative in PROVIDERS.values():
        assert "turn_env_file" in _calls(_tree(relative)), relative
    assert "agent_key_file" in _calls(_tree("core/daimon/core/turn/provider_env.py"))


def test_new_and_refreshed_ma_files_share_the_decision() -> None:
    for relative, expected in (
        ("core/daimon/core/credential_env.py", "decide_key_file"),
        ("core/daimon/core/session_preparation_stages.py", "decide_key_file"),
        ("core/daimon/core/session_update_ops.py", "agent_key_file"),
    ):
        assert expected in _calls(_tree(relative)), relative
