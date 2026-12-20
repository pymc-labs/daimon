"""Executable record of how a self-hosted agent gets files and keys, on every path.

`daimon.core.media.files.workspace_file_blocks` is the one rule for files: every
attachment, saved as bytes in the agent's workspace, within one set of caps.
`provider_env.turn_env_file` is the one rule for the keys file, shared with OpenAI and
Gemini. Found from the code: every turn call that takes attachments, every host that
calls the keys helper, and every self-hosted carry-over call.
"""

from __future__ import annotations

import ast
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]
PACKAGES = REPO_ROOT / "packages"
TURN_ENTRIES = frozenset({"run_prepared_turn", "reply_to_dm_result"})
ATTACHMENT_KEYWORDS = {"image_blocks", "video_attachments", "workspace_files"}

#: Chat paths that take attachments and so must pass `workspace_files`.
TAKING_FILES = {
    "discord/daimon/adapters/discord/bot.py",
    "discord/daimon/adapters/discord/commands/direct_messages.py",
    "slack/daimon/adapters/slack/app.py",
    "slack/daimon/adapters/slack/direct_messages.py",
    "teams/daimon/adapters/teams/app.py",
    "web/daimon/adapters/web/turns.py",
}

#: Paths that take no attachment at all, and why: a prompt or a stored routine has none.
NO_ATTACHMENTS: dict[str, str] = {
    "mcp": "an MCP client sends text; files travel as its own tool calls",
    "cli": "the CLI sends text",
    "scheduler": "a routine's step is text",
}


def _keywords(path: Path, entries: frozenset[str]) -> list[set[str]]:
    found: list[set[str]] = []
    for node in ast.walk(ast.parse(path.read_text())):
        if not isinstance(node, ast.Call):
            continue
        func = node.func
        name = func.attr if isinstance(func, ast.Attribute) else getattr(func, "id", "")
        if name in entries:
            found.append({k.arg for k in node.keywords if k.arg})
    return found


def test_every_chat_path_that_takes_attachments_passes_them_as_files() -> None:
    adapters = PACKAGES / "adapters"
    taking: set[str] = set()
    for path in sorted(adapters.glob("*/daimon/**/*.py")):
        for keywords in _keywords(path, TURN_ENTRIES):
            if keywords & ATTACHMENT_KEYWORDS:
                assert "workspace_files" in keywords, f"{path} passes attachments but no files"
                taking.add(str(path.relative_to(adapters)))
    assert taking == TAKING_FILES


def test_every_core_path_that_takes_attachments_passes_them_as_files() -> None:
    for path in sorted((PACKAGES / "core/daimon").glob("**/*.py")):
        for keywords in _keywords(path, TURN_ENTRIES | {"_run_dm_turn", "reply_to_dm"}):
            if "video_attachments" in keywords:
                assert "workspace_files" in keywords, f"{path} passes clips but no files"


def test_paths_without_attachments_stay_without_them() -> None:
    for adapter in NO_ATTACHMENTS:
        for path in sorted((PACKAGES / "adapters" / adapter / "daimon").glob("**/*.py")):
            for keywords in _keywords(path, TURN_ENTRIES):
                assert not keywords & ATTACHMENT_KEYWORDS, (
                    f"{path} now takes attachments: wire it through `workspace_files`"
                )


def test_every_provider_host_takes_its_keys_file_from_the_one_helper() -> None:
    for module in ("openai_host", "gemini_prepare", "selfhosted_host"):
        path = PACKAGES / "core/daimon/core/turn" / f"{module}.py"
        assert _keywords(path, frozenset({"turn_env_file"})), f"{module} skips the keys file"


def test_a_self_hosted_move_holds_the_conversations_files() -> None:
    path = PACKAGES / "core/daimon/core/turn/selfhosted_host.py"
    for entry in ("carry_on_adoption", "replace_binding"):
        [keywords] = _keywords(path, frozenset({entry}))
        assert {"target_artifacts", "files_dir"} <= keywords, f"{entry} drops the files"
