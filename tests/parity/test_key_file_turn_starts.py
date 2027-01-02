"""Pin mentions at every turn boundary without resolving imports.

This name scan cannot see names built at run time, a binding passed to another
function (the binding itself is pinned), a turn IO handed to a module with no
listed context name, or a raw provider call that has no listed name.
The one test that reads the tree takes about 8 seconds because the scan parses every
eligible module once; the synthetic cases do not pay for it.
"""

from __future__ import annotations

import ast
from collections import Counter
from collections.abc import Iterator
from dataclasses import dataclass
from pathlib import Path

import pytest

PACKAGES = Path(__file__).resolve().parents[2] / "packages"

START = {
    "run_turn",
    "run_turn_impl",
    "run_prepared_turn",
    "run_prepared_turn_impl",
    "bind_session",
    "bind_session_impl",
    "send_session_events",
    "turn_io",
    "create_session",
    "create_isolated_session",
    "create_session_record",
    "create_ma_session",
    "TurnOptions",
    "kw:initial",
    "_send_billed",
    "_run_admitted_dm_turn",
    "_run_unattended_turn",
}
KEY = {
    "upload_env_file",
    "upload_env_and_mount",
    "assemble_env_bytes",
    "decide_key_file",
    "agent_key_file",
    "agent_env_file",
    "turn_env_file",
    "withheld_keys",
    "_env_bytes_sha256",
    "_keys_file",
    "_replace_env_file",
    "EnvFile",
    "_with_env",
    "_delete_env",
    "kw:keys_file",
    "kw:key_file",
    "kw:provider_keys_file",
    "kw:env_file",
}
CHANGE = {"sync_session_key_file", "add_session_file_record", "remove_session_resource_record"}
NAMES = START | KEY | CHANGE | {"agent_notices"}
IO = {
    "turn_io",
    "TurnIO",
    "MuxTurnIO",
    "GeminiTurnIO",
    "HostedTurnIO",
    "OpenAITurnIO",
    "SelfHostedTurnIO",
}
KEYWORDS = {"kw:keys_file", "kw:key_file", "kw:provider_keys_file", "kw:env_file"}


def files() -> Iterator[tuple[str, ast.Module]]:
    root = PACKAGES
    for base in (root / "core/daimon", root / "adapters", root / "mux"):
        for path in sorted(base.rglob("*.py")):
            rel = path.relative_to(root).as_posix()
            if (
                "/tests/" in rel
                or rel.startswith("mux/mux/testing/")
                or path.name.startswith("test_")
            ):
                continue
            yield rel, ast.parse(path.read_text())


def scan_one(path: str, tree: ast.Module) -> Counter[tuple[str, str, str]]:
    aliases: dict[str, str] = {}
    mentions: set[str] = set()
    imports_mux = False
    events: list[tuple[str, str, bool]] = []
    result: Counter[tuple[str, str, str]] = Counter()

    def normalize(name: str) -> str:
        return aliases.get(name, name)

    class Walker(ast.NodeVisitor):
        def __init__(self) -> None:
            self.owner: str = "<module>"
            self.classes: list[str] = []

        def visit_ClassDef(self, node: ast.ClassDef) -> None:
            self.classes.append(node.name)
            self.generic_visit(node)
            self.classes.pop()

        def _visit_function(self, node: ast.FunctionDef | ast.AsyncFunctionDef) -> None:
            prior = self.owner
            if prior == "<module>":
                self.owner = ".".join([*self.classes, node.name])
            self.generic_visit(node)
            self.owner = prior

        def visit_FunctionDef(self, node: ast.FunctionDef) -> None:
            self._visit_function(node)

        def visit_AsyncFunctionDef(self, node: ast.AsyncFunctionDef) -> None:
            self._visit_function(node)

        def emit(self, name: str, *, is_attr: bool = False) -> None:
            events.append((self.owner, name, is_attr))

        def visit_Name(self, node: ast.Name) -> None:
            name = node.id
            mentions.add(name)
            self.emit(name)

        def visit_Attribute(self, node: ast.Attribute) -> None:
            mentions.add(node.attr)
            self.emit(node.attr, is_attr=True)
            if (
                node.attr in {"add", "delete"}
                and isinstance(node.value, (ast.Name, ast.Attribute))
                and getattr(node.value, "id", getattr(node.value, "attr", None)) == "resources"
            ):
                self.emit("resources." + node.attr)
            self.generic_visit(node)

        def visit_Call(self, node: ast.Call) -> None:
            if (
                path == "core/daimon/core/github_reviews/workers.py"
                and self.owner == "NeonWorker.run"
                and isinstance(node.func, ast.Attribute)
                and node.func.attr == "create"
                and isinstance(node.func.value, ast.Name)
                and node.func.value.id == "transport"
            ):
                result[path, self.owner, "raw provider call"] += 1
            self.generic_visit(node)

        def visit_keyword(self, node: ast.keyword) -> None:
            if node.arg:
                self.emit("kw:" + node.arg)
            self.generic_visit(node)

        def visit_Constant(self, node: ast.Constant) -> None:
            if isinstance(node.value, str):
                mentions.add(node.value)
            if isinstance(node.value, str):
                self.emit(node.value)

        def visit_Import(self, node: ast.Import) -> None:
            nonlocal imports_mux
            for entry in node.names:
                components = entry.name.split(".")
                mentions.update(components)
                imports_mux |= "mux" in components
                if entry.asname and (
                    components[-1] in NAMES
                    or components[-1] == "send"
                    and path.startswith("mux/mux/drivers/")
                ):
                    aliases[entry.asname] = components[-1]
                for component in components:
                    self.emit(component)

        def visit_ImportFrom(self, node: ast.ImportFrom) -> None:
            nonlocal imports_mux
            components = (node.module or "").split(".")
            mentions.update(components)
            imports_mux |= "mux" in components
            for component in components:
                self.emit(component)
            for entry in node.names:
                imported = entry.name.split(".")
                mentions.update(imported)
                imports_mux |= "mux" in imported
                if entry.asname and (
                    imported[-1] in NAMES
                    or imported[-1] == "send"
                    and path.startswith("mux/mux/drivers/")
                ):
                    aliases[entry.asname] = imported[-1]
                for component in imported:
                    self.emit(component)

    Walker().visit(tree)
    mentions = {normalize(name) for name in mentions}
    send_scope = path.startswith("mux/mux/drivers/") or imports_mux or bool(IO & mentions)
    offer_scope = bool({"steering", "_steer"} & mentions)
    for owner, raw_name, is_attr in events:
        name = normalize(raw_name)
        if name not in NAMES | {
            "send",
            "offer",
            "offer_for_answer",
            "download",
            "resources.add",
            "resources.delete",
        }:
            continue
        if (
            name in {"send", "offer", "offer_for_answer", "download"}
            and not is_attr
            and not (name == "send" and path.startswith("mux/mux/drivers/"))
        ):
            continue
        # Config fields reuse key-file keyword names for settings.
        if path == "core/daimon/core/config.py" and name in KEYWORDS:
            continue
        if name == "send" and not send_scope:
            continue
        if name == "offer" and not offer_scope:
            continue
        if name == "download" and "credential_env" not in mentions:
            continue
        if name == "send" and path.startswith(
            ("adapters/discord/", "adapters/slack/", "adapters/teams/")
        ):
            result[path, "<module>", "send"] = 0
            continue
        result[path, owner, name] += 1
    return result


@pytest.fixture(scope="module")
def scan() -> Counter[tuple[str, str, str]]:
    result: Counter[tuple[str, str, str]] = Counter()
    for path, tree in files():
        result.update(scan_one(path, tree))
    return result


@dataclass(frozen=True)
class Row:
    count: int
    families: frozenset[str]
    reason: str
    maker: str | None = None


# One table is the exact output of the scanner and the reviewed family of each row.
# A chat adapter's module-level `send` row uses zero as the uncounted marker:
# those sends post to people, and the module's turn boundary has separate rows.
TABLE: dict[tuple[str, str, str], Row] = {
    (
        "adapters/cli/daimon/adapters/cli/commands/github.py",
        "render_people_reports",
        "withheld_keys",
    ): Row(1, frozenset(["same name, not this"]), "Displays the report field name."),
    (
        "adapters/cli/daimon/adapters/cli/commands/github_people_report.py",
        "<module>",
        "withheld_keys",
    ): Row(1, frozenset(["policy helper"]), "Imports the key-name reader for the report."),
    (
        "adapters/cli/daimon/adapters/cli/commands/github_people_report.py",
        "report_agent",
        "withheld_keys",
    ): Row(2, frozenset(["policy helper"]), "Lists withheld key names without making a file."),
    (
        "adapters/cli/daimon/adapters/cli/commands/openai.py",
        "openai_smoke_command",
        "kw:initial",
    ): Row(
        1,
        frozenset(["holds no agent keys", "same turn, already running"]),
        "Smoke sends one already running turn without agent keys.",
    ),
    ("adapters/cli/daimon/adapters/cli/commands/openai.py", "openai_smoke_command", "send"): Row(
        1,
        frozenset(["holds no agent keys", "same turn, already running"]),
        "Smoke sends one already running turn without agent keys.",
    ),
    ("adapters/cli/daimon/adapters/cli/commands/sessions.py", "<module>", "create_session"): Row(
        1, frozenset(["policy helper"]), "Makes, uploads, mounts, or compares a key file."
    ),
    (
        "adapters/cli/daimon/adapters/cli/commands/sessions.py",
        "sessions_create",
        "create_session",
    ): Row(1, frozenset(["policy helper"]), "Makes, uploads, mounts, or compares a key file."),
    ("adapters/cli/daimon/adapters/cli/commands/spaces.py", "<module>", "agent_notices"): Row(
        1,
        frozenset(["same name, not this"]),
        "Import, export, or declaration mentions the name without starting a turn.",
    ),
    ("adapters/cli/daimon/adapters/cli/commands/spaces.py", "spaces_apply", "agent_notices"): Row(
        2,
        frozenset(["same name, not this"]),
        "This operation uses the same name but does not make or change an agent key file.",
    ),
    ("adapters/cli/daimon/adapters/cli/commands/spaces.py", "spaces_check", "agent_notices"): Row(
        2,
        frozenset(["same name, not this"]),
        "This operation uses the same name but does not make or change an agent key file.",
    ),
    ("adapters/cli/daimon/adapters/cli/run/command.py", "<module>", "run_turn"): Row(
        1,
        frozenset(["same name, not this"]),
        "Import, export, or declaration mentions the name without starting a turn.",
    ),
    (
        "adapters/cli/daimon/adapters/cli/run/command.py",
        "run_conversation_observed",
        "run_turn",
    ): Row(
        1,
        frozenset(["a turn on an existing Claude session outside chat"]),
        "Continues an existing session without changing its file.",
    ),
    ("adapters/discord/daimon/adapters/discord/agent_setup/add_skill.py", "<module>", "send"): Row(
        0,
        frozenset(["same name, not this"]),
        "Chat adapter sends messages to people; provider turns use the shared turn boundary.",
    ),
    ("adapters/discord/daimon/adapters/discord/bot.py", "<module>", "bind_session"): Row(
        1,
        frozenset(["same name, not this"]),
        "Import, export, or declaration mentions the name without starting a turn.",
    ),
    ("adapters/discord/daimon/adapters/discord/bot.py", "<module>", "run_prepared_turn"): Row(
        1,
        frozenset(["same name, not this"]),
        "Import, export, or declaration mentions the name without starting a turn.",
    ),
    ("adapters/discord/daimon/adapters/discord/bot.py", "<module>", "send"): Row(
        0,
        frozenset(["same name, not this"]),
        "Chat adapter sends messages to people; provider turns use the shared turn boundary.",
    ),
    (
        "adapters/discord/daimon/adapters/discord/bot.py",
        "DaimonBot._queue_behind_inflight_turn",
        "offer_for_answer",
    ): Row(2, frozenset(["same turn, already running"]), "Offers to a running reply."),
    (
        "adapters/discord/daimon/adapters/discord/bot.py",
        "DaimonBot._orchestrate_observed_guarded",
        "bind_session",
    ): Row(1, frozenset(["chat turn"]), "Chat turn binds the session before sending."),
    (
        "adapters/discord/daimon/adapters/discord/bot.py",
        "DaimonBot._orchestrate_observed_guarded",
        "run_prepared_turn",
    ): Row(1, frozenset(["chat turn"]), "Chat turn binds the session before sending."),
    (
        "adapters/discord/daimon/adapters/discord/bot.py",
        "DaimonBot._go_on_in_private",
        "run_turn",
    ): Row(1, frozenset(["same name, not this"]), "A local DM continuation callback."),
    (
        "adapters/discord/daimon/adapters/discord/bot.py",
        "DaimonBot._run_channel_timer",
        "run_turn",
    ): Row(
        1,
        frozenset(["same name, not this"]),
        "This operation uses the same name but does not make or change an agent key file.",
    ),
    (
        "adapters/discord/daimon/adapters/discord/bot.py",
        "DaimonBot._run_continuation_turn_observed",
        "bind_session",
    ): Row(1, frozenset(["chat turn"]), "Chat turn binds the session before sending."),
    (
        "adapters/discord/daimon/adapters/discord/bot.py",
        "DaimonBot._run_continuation_turn_observed",
        "run_prepared_turn",
    ): Row(1, frozenset(["chat turn"]), "Chat turn binds the session before sending."),
    ("adapters/discord/daimon/adapters/discord/bot.py", "DaimonBot._run_dm_timer", "run_turn"): Row(
        1,
        frozenset(["same name, not this"]),
        "This operation uses the same name but does not make or change an agent key file.",
    ),
    (
        "adapters/discord/daimon/adapters/discord/bot.py",
        "DaimonBot._run_watch_report",
        "run_turn",
    ): Row(
        1,
        frozenset(["same name, not this"]),
        "This operation uses the same name but does not make or change an agent key file.",
    ),
    (
        "adapters/discord/daimon/adapters/discord/commands/direct_messages.py",
        "<module>",
        "send",
    ): Row(
        0,
        frozenset(["same name, not this"]),
        "Chat adapter sends messages to people; provider turns use the shared turn boundary.",
    ),
    (
        "adapters/discord/daimon/adapters/discord/commands/direct_messages.py",
        "DirectMessageCog.on_message",
        "offer_for_answer",
    ): Row(1, frozenset(["same turn, already running"]), "Offers to a running DM reply."),
    ("adapters/discord/daimon/adapters/discord/provider_actions.py", "<module>", "send"): Row(
        0,
        frozenset(["same name, not this"]),
        "Chat adapter sends messages to people; provider turns use the shared turn boundary.",
    ),
    ("adapters/discord/daimon/adapters/discord/timer_delivery.py", "_deliver", "run_turn"): Row(
        1,
        frozenset(["same name, not this"]),
        "This operation uses the same name but does not make or change an agent key file.",
    ),
    (
        "adapters/discord/daimon/adapters/discord/timer_delivery.py",
        "deliver_channel_timer",
        "run_turn",
    ): Row(
        1,
        frozenset(["same name, not this"]),
        "This operation uses the same name but does not make or change an agent key file.",
    ),
    (
        "adapters/discord/daimon/adapters/discord/timer_delivery.py",
        "deliver_dm_timer",
        "run_turn",
    ): Row(
        1,
        frozenset(["same name, not this"]),
        "This operation uses the same name but does not make or change an agent key file.",
    ),
    ("adapters/discord/daimon/adapters/discord/tool_confirmation.py", "<module>", "send"): Row(
        0,
        frozenset(["same name, not this"]),
        "Chat adapter sends messages to people; provider turns use the shared turn boundary.",
    ),
    (
        "adapters/discord/daimon/adapters/discord/watch_delivery.py",
        "<module>",
        "agent_notices",
    ): Row(
        2,
        frozenset(["same name, not this"]),
        "Import, export, or declaration mentions the name without starting a turn.",
    ),
    (
        "adapters/discord/daimon/adapters/discord/watch_delivery.py",
        "deliver_dm_report",
        "run_turn",
    ): Row(
        1,
        frozenset(["same name, not this"]),
        "This operation uses the same name but does not make or change an agent key file.",
    ),
    ("adapters/discord/daimon/adapters/discord/wizard_submit.py", "<module>", "bind_session"): Row(
        1,
        frozenset(["same name, not this"]),
        "Import, export, or declaration mentions the name without starting a turn.",
    ),
    (
        "adapters/discord/daimon/adapters/discord/wizard_submit.py",
        "<module>",
        "run_prepared_turn",
    ): Row(
        1,
        frozenset(["same name, not this"]),
        "Import, export, or declaration mentions the name without starting a turn.",
    ),
    ("adapters/discord/daimon/adapters/discord/wizard_submit.py", "<module>", "send"): Row(
        0,
        frozenset(["same name, not this"]),
        "Chat adapter sends messages to people; provider turns use the shared turn boundary.",
    ),
    (
        "adapters/discord/daimon/adapters/discord/wizard_submit.py",
        "run_wizard_submit_turn_observed",
        "bind_session",
    ): Row(1, frozenset(["chat turn"]), "Chat turn binds the session before sending."),
    (
        "adapters/discord/daimon/adapters/discord/wizard_submit.py",
        "run_wizard_submit_turn_observed",
        "run_prepared_turn",
    ): Row(1, frozenset(["chat turn"]), "Chat turn binds the session before sending."),
    ("adapters/mcp/daimon/adapters/mcp/resource_ports.py", "send_session_events", "send"): Row(
        1,
        frozenset(["forwarding"]),
        "Forwards MCP events to the managed session port.",
    ),
    ("adapters/mcp/daimon/adapters/mcp/tools/_agent_chat_safety.py", "<module>", "turn_io"): Row(
        1,
        frozenset(["same name, not this"]),
        "Import, export, or declaration mentions the name without starting a turn.",
    ),
    (
        "adapters/mcp/daimon/adapters/mcp/tools/_agent_chat_safety.py",
        "TurnFeed.open",
        "turn_io",
    ): Row(1, frozenset(["forwarding"]), "Opens the shared turn IO."),
    ("adapters/mcp/daimon/adapters/mcp/tools/_agent_chat_safety.py", "_answer", "send"): Row(
        1, frozenset(["forwarding"]), "Uses the shared turn IO."
    ),
    ("adapters/mcp/daimon/adapters/mcp/tools/_agent_chat_safety.py", "_answer", "turn_io"): Row(
        1, frozenset(["forwarding"]), "Uses the shared turn IO."
    ),
    ("adapters/mcp/daimon/adapters/mcp/tools/_conversation_calls.py", "<module>", "turn_io"): Row(
        1,
        frozenset(["same name, not this"]),
        "Import, export, or declaration mentions the name without starting a turn.",
    ),
    (
        "adapters/mcp/daimon/adapters/mcp/tools/_conversation_calls.py",
        "get_conversation_calls",
        "turn_io",
    ): Row(1, frozenset(["forwarding"]), "Reads calls through the shared turn IO."),
    (
        "adapters/mcp/daimon/adapters/mcp/tools/agent_chat.py",
        "<module>",
        "create_isolated_session",
    ): Row(
        1,
        frozenset(["same name, not this"]),
        "Import, export, or declaration mentions the name without starting a turn.",
    ),
    ("adapters/mcp/daimon/adapters/mcp/tools/agent_chat.py", "<module>", "create_session"): Row(
        1,
        frozenset(["same name, not this"]),
        "Import, export, or declaration mentions the name without starting a turn.",
    ),
    (
        "adapters/mcp/daimon/adapters/mcp/tools/agent_chat.py",
        "<module>",
        "send_session_events",
    ): Row(
        1,
        frozenset(["same name, not this"]),
        "Import, export, or declaration mentions the name without starting a turn.",
    ),
    (
        "adapters/mcp/daimon/adapters/mcp/tools/agent_chat.py",
        "_cancel_turn_impl",
        "send_session_events",
    ): Row(1, frozenset(["same turn, already running"]), "Cancels an already running turn."),
    (
        "adapters/mcp/daimon/adapters/mcp/tools/agent_chat.py",
        "_continue_turn_impl",
        "_send_billed",
    ): Row(
        1,
        frozenset(["a turn on an existing Claude session outside chat"]),
        "Existing session is sent without changing its file.",
    ),
    (
        "adapters/mcp/daimon/adapters/mcp/tools/agent_chat.py",
        "_send_billed",
        "send_session_events",
    ): Row(1, frozenset(["forwarding"]), "Existing session is sent without changing its file."),
    (
        "adapters/mcp/daimon/adapters/mcp/tools/agent_chat.py",
        "_start_turn_impl",
        "_send_billed",
    ): Row(1, frozenset(["new Claude session made here"]), "MCP starts a new session here."),
    (
        "adapters/mcp/daimon/adapters/mcp/tools/agent_chat.py",
        "_start_turn_impl",
        "create_isolated_session",
    ): Row(1, frozenset(["new Claude session made here"]), "MCP starts a new session here."),
    (
        "adapters/mcp/daimon/adapters/mcp/tools/agent_chat.py",
        "_start_turn_impl",
        "create_session",
    ): Row(1, frozenset(["new Claude session made here"]), "MCP starts a new session here."),
    ("adapters/mcp/daimon/adapters/mcp/tools/watches.py", "private_owner_message", "send"): Row(
        1,
        frozenset(["same name, not this"]),
        "This operation uses the same name but does not make or change an agent key file.",
    ),
    ("adapters/scheduler/daimon/adapters/scheduler/main.py", "<module>", "run_turn"): Row(
        1,
        frozenset(["same name, not this"]),
        "Import, export, or declaration mentions the name without starting a turn.",
    ),
    ("adapters/scheduler/daimon/adapters/scheduler/main.py", "_fire_deps", "run_turn"): Row(
        1, frozenset(["forwarding"]), "Forwards to the headless turn runner."
    ),
    (
        "adapters/scheduler/daimon/adapters/scheduler/workflows/lane_turn.py",
        "<module>",
        "run_turn",
    ): Row(
        1,
        frozenset(["same name, not this"]),
        "Import, export, or declaration mentions the name without starting a turn.",
    ),
    (
        "adapters/scheduler/daimon/adapters/scheduler/workflows/lane_turn.py",
        "HeadlessLaneTurn.__call__",
        "run_turn",
    ): Row(1, frozenset(["forwarding"]), "Forwards to the headless turn runner."),
    ("adapters/slack/daimon/adapters/slack/app.py", "<module>", "bind_session"): Row(
        1,
        frozenset(["same name, not this"]),
        "Import, export, or declaration mentions the name without starting a turn.",
    ),
    ("adapters/slack/daimon/adapters/slack/app.py", "<module>", "run_prepared_turn"): Row(
        1,
        frozenset(["same name, not this"]),
        "Import, export, or declaration mentions the name without starting a turn.",
    ),
    (
        "adapters/slack/daimon/adapters/slack/app.py",
        "SlackApp._orchestrate",
        "offer_for_answer",
    ): Row(1, frozenset(["same turn, already running"]), "Offers to a running reply."),
    (
        "adapters/slack/daimon/adapters/slack/app.py",
        "SlackApp._offer",
        "offer_for_answer",
    ): Row(1, frozenset(["same turn, already running"]), "Offers to a running reply."),
    (
        "adapters/slack/daimon/adapters/slack/app.py",
        "SlackApp._run_continuation_turn_observed",
        "bind_session",
    ): Row(1, frozenset(["chat turn"]), "Chat turn binds the session before sending."),
    (
        "adapters/slack/daimon/adapters/slack/app.py",
        "SlackApp._run_continuation_turn_observed",
        "run_prepared_turn",
    ): Row(1, frozenset(["chat turn"]), "Chat turn binds the session before sending."),
    (
        "adapters/slack/daimon/adapters/slack/app.py",
        "SlackApp._run_thread_turn_observed_guarded",
        "bind_session",
    ): Row(1, frozenset(["chat turn"]), "Chat turn binds the session before sending."),
    (
        "adapters/slack/daimon/adapters/slack/app.py",
        "SlackApp._run_thread_turn_observed_guarded",
        "run_prepared_turn",
    ): Row(1, frozenset(["chat turn"]), "Chat turn binds the session before sending."),
    (
        "adapters/slack/daimon/adapters/slack/direct_messages.py",
        "go_on_in_private",
        "run_turn",
    ): Row(1, frozenset(["same name, not this"]), "A local DM continuation callback."),
    (
        "adapters/slack/daimon/adapters/slack/direct_messages.py",
        "handle_direct_message",
        "offer_for_answer",
    ): Row(
        1,
        frozenset(["same turn, already running"]),
        "Offers the message to a running DM burst.",
    ),
    ("adapters/slack/daimon/adapters/slack/tool_confirmation.py", "<module>", "send"): Row(
        0,
        frozenset(["same name, not this"]),
        "Chat adapter sends messages to people; provider turns use the shared turn boundary.",
    ),
    ("adapters/teams/daimon/adapters/teams/app.py", "<module>", "bind_session"): Row(
        1,
        frozenset(["same name, not this"]),
        "Import, export, or declaration mentions the name without starting a turn.",
    ),
    ("adapters/teams/daimon/adapters/teams/app.py", "<module>", "run_prepared_turn"): Row(
        1,
        frozenset(["same name, not this"]),
        "Import, export, or declaration mentions the name without starting a turn.",
    ),
    ("adapters/teams/daimon/adapters/teams/app.py", "<module>", "send"): Row(
        0,
        frozenset(["same name, not this"]),
        "Chat adapter sends messages to people; provider turns use the shared turn boundary.",
    ),
    (
        "adapters/teams/daimon/adapters/teams/app.py",
        "TeamsApp._orchestrate",
        "offer_for_answer",
    ): Row(2, frozenset(["same turn, already running"]), "Offers to a running reply."),
    (
        "adapters/teams/daimon/adapters/teams/app.py",
        "TeamsApp._queue_row",
        "offer_for_answer",
    ): Row(1, frozenset(["same turn, already running"]), "Offers to a running reply."),
    ("adapters/teams/daimon/adapters/teams/app.py", "TeamsApp._bind_and_run", "bind_session"): Row(
        1, frozenset(["chat turn"]), "Chat turn binds the session before sending."
    ),
    (
        "adapters/teams/daimon/adapters/teams/app.py",
        "TeamsApp._bind_and_run",
        "run_prepared_turn",
    ): Row(1, frozenset(["chat turn"]), "Chat turn binds the session before sending."),
    ("adapters/teams/daimon/adapters/teams/app.py", "TeamsApp._run_turns", "kw:initial"): Row(
        1,
        frozenset(["same name, not this"]),
        "This operation uses the same name but does not make or change an agent key file.",
    ),
    ("adapters/teams/daimon/adapters/teams/lifecycle.py", "<module>", "send"): Row(
        0,
        frozenset(["same name, not this"]),
        "Chat adapter sends messages to people; provider turns use the shared turn boundary.",
    ),
    ("adapters/teams/daimon/adapters/teams/output_delivery.py", "<module>", "send"): Row(
        0,
        frozenset(["same name, not this"]),
        "Chat adapter sends messages to people; provider turns use the shared turn boundary.",
    ),
    ("adapters/teams/daimon/adapters/teams/provider_actions.py", "<module>", "send"): Row(
        0,
        frozenset(["same name, not this"]),
        "Chat adapter sends messages to people; provider turns use the shared turn boundary.",
    ),
    ("adapters/teams/daimon/adapters/teams/tool_confirmation.py", "<module>", "send"): Row(
        0,
        frozenset(["same name, not this"]),
        "Chat adapter sends messages to people; provider turns use the shared turn boundary.",
    ),
    ("adapters/web/daimon/adapters/web/auth.py", "auth_router", "create_session"): Row(
        1,
        frozenset(["same name, not this"]),
        "This operation uses the same name but does not make or change an agent key file.",
    ),
    ("adapters/web/daimon/adapters/web/invites.py", "invites_router", "create_session"): Row(
        1,
        frozenset(["same name, not this"]),
        "This operation uses the same name but does not make or change an agent key file.",
    ),
    ("adapters/web/daimon/adapters/web/turns.py", "<module>", "bind_session"): Row(
        1,
        frozenset(["same name, not this"]),
        "Import, export, or declaration mentions the name without starting a turn.",
    ),
    ("adapters/web/daimon/adapters/web/turns.py", "<module>", "run_prepared_turn"): Row(
        1,
        frozenset(["same name, not this"]),
        "Import, export, or declaration mentions the name without starting a turn.",
    ),
    ("adapters/web/daimon/adapters/web/turns.py", "WebTurns._bind_and_run", "bind_session"): Row(
        1, frozenset(["chat turn"]), "Chat turn binds the session before sending."
    ),
    (
        "adapters/web/daimon/adapters/web/turns.py",
        "WebTurns._bind_and_run",
        "run_prepared_turn",
    ): Row(1, frozenset(["chat turn"]), "Chat turn binds the session before sending."),
    ("core/daimon/core/_models.py", "<module>", "agent_notices"): Row(
        1,
        frozenset(["same name, not this"]),
        "Import, export, or declaration mentions the name without starting a turn.",
    ),
    ("core/daimon/core/accounting_outbox.py", "apply_usage_outbox", "kw:initial"): Row(
        1,
        frozenset(["same name, not this"]),
        "This operation uses the same name but does not make or change an agent key file.",
    ),
    ("core/daimon/core/agent_chat_turns.py", "<module>", "bind_session"): Row(
        1,
        frozenset(["same name, not this"]),
        "Import, export, or declaration mentions the name without starting a turn.",
    ),
    ("core/daimon/core/agent_chat_turns.py", "<module>", "run_prepared_turn"): Row(
        1,
        frozenset(["same name, not this"]),
        "Import, export, or declaration mentions the name without starting a turn.",
    ),
    ("core/daimon/core/agent_chat_turns.py", "AgentChats._send", "offer"): Row(
        1,
        frozenset(["a turn on an existing Claude session outside chat"]),
        "Existing session is sent without changing its file.",
    ),
    ("core/daimon/core/agent_chat_turns.py", "drive_turn", "bind_session"): Row(
        1, frozenset(["chat turn"]), "Chat turn binds the session before sending."
    ),
    ("core/daimon/core/agent_chat_turns.py", "drive_turn", "run_prepared_turn"): Row(
        1, frozenset(["chat turn"]), "Chat turn binds the session before sending."
    ),
    ("core/daimon/core/dm_debounce.py", "DmBurst.offer", "offer_for_answer"): Row(
        1, frozenset(["same turn, already running"]), "Delegates an offer to a running reply."
    ),
    ("core/daimon/core/dm_debounce.py", "DmBurst.offer_for_answer", "offer_for_answer"): Row(
        1, frozenset(["same turn, already running"]), "Fences an offer to a running DM reply."
    ),
    (
        "core/daimon/core/continuity/private_chats.py",
        "dispatch_private_continuations",
        "run_turn",
    ): Row(1, frozenset(["same name, not this"]), "Calls the supplied DM continuation callback."),
    ("core/daimon/core/credential_env.py", "agent_key_file", "decide_key_file"): Row(
        1, frozenset(["policy helper"]), "Makes, uploads, mounts, or compares a key file."
    ),
    ("core/daimon/core/credential_env.py", "assemble_env_bytes", "withheld_keys"): Row(
        1, frozenset(["policy helper"]), "Makes, uploads, mounts, or compares a key file."
    ),
    ("core/daimon/core/credential_env.py", "decide_key_file", "assemble_env_bytes"): Row(
        1, frozenset(["policy helper"]), "Makes, uploads, mounts, or compares a key file."
    ),
    ("core/daimon/core/credential_env.py", "decide_key_file", "withheld_keys"): Row(
        1, frozenset(["policy helper"]), "Makes, uploads, mounts, or compares a key file."
    ),
    ("core/daimon/core/credential_env.py", "upload_env_and_mount", "agent_key_file"): Row(
        1, frozenset(["policy helper"]), "Makes, uploads, mounts, or compares a key file."
    ),
    ("core/daimon/core/credential_env.py", "upload_env_and_mount", "upload_env_file"): Row(
        1, frozenset(["policy helper"]), "Makes, uploads, mounts, or compares a key file."
    ),
    ("core/daimon/core/credential_env.py", "upload_env_file", "assemble_env_bytes"): Row(
        1, frozenset(["policy helper"]), "Makes, uploads, mounts, or compares a key file."
    ),
    ("core/daimon/core/direct_messages.py", "<module>", "bind_session"): Row(
        1,
        frozenset(["same name, not this"]),
        "Import, export, or declaration mentions the name without starting a turn.",
    ),
    ("core/daimon/core/direct_messages.py", "<module>", "run_prepared_turn"): Row(
        1,
        frozenset(["same name, not this"]),
        "Import, export, or declaration mentions the name without starting a turn.",
    ),
    ("core/daimon/core/direct_messages.py", "<module>", "turn_io"): Row(
        1,
        frozenset(["same name, not this"]),
        "Import, export, or declaration mentions the name without starting a turn.",
    ),
    ("core/daimon/core/direct_messages.py", "_quarantine", "turn_io"): Row(
        1, frozenset(["forwarding"]), "Reads turn state through shared IO."
    ),
    ("core/daimon/core/direct_messages.py", "_run_admitted_dm_turn", "run_prepared_turn"): Row(
        1, frozenset(["chat turn"]), "Chat binding is held by callers."
    ),
    ("core/daimon/core/direct_messages.py", "_run_dm_fire", "_run_unattended_turn"): Row(
        1, frozenset(["chat turn"]), "Chat turn binds the session before sending."
    ),
    ("core/daimon/core/direct_messages.py", "_run_dm_fire", "bind_session"): Row(
        1, frozenset(["chat turn"]), "Chat turn binds the session before sending."
    ),
    ("core/daimon/core/direct_messages.py", "_run_unattended_turn", "_run_admitted_dm_turn"): Row(
        1, frozenset(["chat turn"]), "Chat binding is held by callers."
    ),
    ("core/daimon/core/direct_messages.py", "reply_to_dm_result", "_run_admitted_dm_turn"): Row(
        1, frozenset(["chat turn"]), "Chat turn binds the session before sending."
    ),
    ("core/daimon/core/direct_messages.py", "reply_to_dm_result", "bind_session"): Row(
        1, frozenset(["chat turn"]), "Chat turn binds the session before sending."
    ),
    ("core/daimon/core/direct_messages.py", "run_channel_timer", "_run_unattended_turn"): Row(
        1, frozenset(["chat turn"]), "Chat turn binds the session before sending."
    ),
    ("core/daimon/core/direct_messages.py", "run_channel_timer", "bind_session"): Row(
        1, frozenset(["chat turn"]), "Chat turn binds the session before sending."
    ),
    ("core/daimon/core/evals/runner/turns.py", "<module>", "bind_session"): Row(
        1,
        frozenset(["same name, not this"]),
        "Import, export, or declaration mentions the name without starting a turn.",
    ),
    ("core/daimon/core/evals/runner/turns.py", "<module>", "run_prepared_turn"): Row(
        1,
        frozenset(["same name, not this"]),
        "Import, export, or declaration mentions the name without starting a turn.",
    ),
    ("core/daimon/core/evals/runner/turns.py", "EvalTurns._turn", "bind_session"): Row(
        1, frozenset(["chat turn"]), "Chat turn binds the session before sending."
    ),
    ("core/daimon/core/evals/runner/turns.py", "EvalTurns._turn", "run_prepared_turn"): Row(
        1, frozenset(["chat turn"]), "Chat turn binds the session before sending."
    ),
    ("core/daimon/core/features/model_input.py", "<module>", "agent_env_file"): Row(
        1,
        frozenset(["same name, not this"]),
        "Import, export, or declaration mentions the name without starting a turn.",
    ),
    ("core/daimon/core/features/model_input.py", "SessionToolset.of", "agent_env_file"): Row(
        1,
        frozenset(["same name, not this"]),
        "This operation uses the same name but does not make or change an agent key file.",
    ),
    ("core/daimon/core/features/model_input.py", "SessionToolset.of", "kw:env_file"): Row(
        1,
        frozenset(["same name, not this"]),
        "This operation uses the same name but does not make or change an agent key file.",
    ),
    ("core/daimon/core/features/registry.py", "<module>", "agent_env_file"): Row(
        1,
        frozenset(["same name, not this"]),
        "Import, export, or declaration mentions the name without starting a turn.",
    ),
    ("core/daimon/core/fire/run.py", "<module>", "run_turn"): Row(
        3,
        frozenset(["same name, not this"]),
        "Import, export, or declaration mentions the name without starting a turn.",
    ),
    ("core/daimon/core/fire/run.py", "fire_turn", "run_turn"): Row(
        1, frozenset(["forwarding"]), "Forwards to the headless turn runner."
    ),
    ("core/daimon/core/github_reviews/workers.py", "NeonWorker.resume", "kw:initial"): Row(
        1,
        frozenset(["holds no agent keys"]),
        "Review worker uses an isolated provider call without agent keys.",
    ),
    ("core/daimon/core/github_reviews/workers.py", "NeonWorker.run", "raw provider call"): Row(
        1, frozenset(["holds no agent keys"]), "Raw provider call has no listed name."
    ),
    ("core/daimon/core/headless_runner.py", "<module>", "create_session"): Row(
        1,
        frozenset(["same name, not this"]),
        "Import, export, or declaration mentions the name without starting a turn.",
    ),
    ("core/daimon/core/headless_runner.py", "<module>", "run_turn"): Row(
        1,
        frozenset(["same name, not this"]),
        "Import, export, or declaration mentions the name without starting a turn.",
    ),
    ("core/daimon/core/headless_runner.py", "run_turn", "run_turn_impl"): Row(
        2, frozenset(["forwarding"]), "Forwards to run_turn_impl."
    ),
    ("core/daimon/core/headless_runner.py", "run_turn_impl", "create_session"): Row(
        1,
        frozenset(
            ["a turn on an existing Claude session outside chat", "new Claude session made here"]
        ),
        "New session is made in nested _assemble_session; continued path retains its file.",
    ),
    ("core/daimon/core/headless_runner.py", "run_turn_impl", "run_turn"): Row(
        1,
        frozenset(
            ["a turn on an existing Claude session outside chat", "new Claude session made here"]
        ),
        "New session is made in nested _assemble_session; continued path retains its file.",
    ),
    ("core/daimon/core/helpers.py", "_Desk._run", "bind_session"): Row(
        2, frozenset(["chat turn"]), "Chat turn binds the session before sending."
    ),
    ("core/daimon/core/helpers.py", "_Desk._run", "run_prepared_turn"): Row(
        2, frozenset(["chat turn"]), "Chat turn binds the session before sending."
    ),
    ("core/daimon/core/long_jobs_ma.py", "<module>", "create_session_record"): Row(
        1,
        frozenset(["holds no agent keys"]),
        "Long-job module imports the turn primitive without agent keys.",
    ),
    ("core/daimon/core/long_jobs_ma.py", "<module>", "run_turn"): Row(
        1,
        frozenset(["holds no agent keys"]),
        "Long-job module imports the turn primitive without agent keys.",
    ),
    ("core/daimon/core/long_jobs_ma.py", "<module>", "turn_io"): Row(
        1,
        frozenset(["holds no agent keys"]),
        "Long-job module imports the turn primitive without agent keys.",
    ),
    (
        "core/daimon/core/long_jobs_ma.py",
        "ManagedLongJobPort.create_or_find",
        "create_session_record",
    ): Row(1, frozenset(["holds no agent keys"]), "Long-job port does not mount agent keys."),
    ("core/daimon/core/long_jobs_ma.py", "ManagedLongJobPort.drive", "run_turn"): Row(
        1, frozenset(["holds no agent keys"]), "Long-job port does not mount agent keys."
    ),
    ("core/daimon/core/long_jobs_ma.py", "ManagedLongJobPort.has_started", "turn_io"): Row(
        1, frozenset(["holds no agent keys"]), "Long-job port does not mount agent keys."
    ),
    ("core/daimon/core/long_jobs_ma.py", "ManagedLongJobPort.interrupt", "turn_io"): Row(
        1, frozenset(["holds no agent keys"]), "Long-job port does not mount agent keys."
    ),
    ("core/daimon/core/long_jobs_selfhosted.py", "<module>", "TurnOptions"): Row(
        1,
        frozenset(["holds no agent keys"]),
        "Long-job module imports the turn primitive without agent keys.",
    ),
    (
        "core/daimon/core/long_jobs_selfhosted.py",
        "SelfHostedLongJobPort._worker",
        "TurnOptions",
    ): Row(1, frozenset(["holds no agent keys"]), "Long-job port does not mount agent keys."),
    ("core/daimon/core/long_jobs_selfhosted.py", "SelfHostedLongJobPort.drive", "send"): Row(
        1, frozenset(["holds no agent keys"]), "Long-job port does not mount agent keys."
    ),
    ("core/daimon/core/provider_routine.py", "<module>", "bind_session"): Row(
        1,
        frozenset(["same name, not this"]),
        "Import, export, or declaration mentions the name without starting a turn.",
    ),
    ("core/daimon/core/provider_routine.py", "<module>", "run_prepared_turn"): Row(
        1,
        frozenset(["same name, not this"]),
        "Import, export, or declaration mentions the name without starting a turn.",
    ),
    ("core/daimon/core/provider_routine.py", "run_provider_routine", "bind_session"): Row(
        1, frozenset(["chat turn"]), "Chat turn binds the session before sending."
    ),
    ("core/daimon/core/provider_routine.py", "run_provider_routine", "run_prepared_turn"): Row(
        1, frozenset(["chat turn"]), "Chat turn binds the session before sending."
    ),
    ("core/daimon/core/session_preparation_stages.py", "<module>", "decide_key_file"): Row(
        1, frozenset(["policy helper"]), "Makes, uploads, mounts, or compares a key file."
    ),
    (
        "core/daimon/core/session_preparation_stages.py",
        "desired_snapshot_for",
        "decide_key_file",
    ): Row(1, frozenset(["policy helper"]), "Makes, uploads, mounts, or compares a key file."),
    ("core/daimon/core/session_update_ops.py", "<module>", "add_session_file_record"): Row(
        1, frozenset(["policy helper"]), "Makes, uploads, mounts, or compares a key file."
    ),
    ("core/daimon/core/session_update_ops.py", "<module>", "agent_key_file"): Row(
        1, frozenset(["policy helper"]), "Makes, uploads, mounts, or compares a key file."
    ),
    ("core/daimon/core/session_update_ops.py", "<module>", "remove_session_resource_record"): Row(
        1, frozenset(["policy helper"]), "Makes, uploads, mounts, or compares a key file."
    ),
    ("core/daimon/core/session_update_ops.py", "<module>", "upload_env_file"): Row(
        1, frozenset(["policy helper"]), "Makes, uploads, mounts, or compares a key file."
    ),
    ("core/daimon/core/session_update_ops.py", "_replace_env_file", "add_session_file_record"): Row(
        1, frozenset(["policy helper"]), "Makes, uploads, mounts, or compares a key file."
    ),
    ("core/daimon/core/session_update_ops.py", "_replace_env_file", "agent_key_file"): Row(
        1, frozenset(["policy helper"]), "Makes, uploads, mounts, or compares a key file."
    ),
    (
        "core/daimon/core/session_update_ops.py",
        "_replace_env_file",
        "remove_session_resource_record",
    ): Row(1, frozenset(["policy helper"]), "Makes, uploads, mounts, or compares a key file."),
    ("core/daimon/core/session_update_ops.py", "_replace_env_file", "upload_env_file"): Row(
        1, frozenset(["policy helper"]), "Makes, uploads, mounts, or compares a key file."
    ),
    ("core/daimon/core/session_update_ops.py", "apply_update_ops", "_replace_env_file"): Row(
        1, frozenset(["policy helper"]), "Makes, uploads, mounts, or compares a key file."
    ),
    ("core/daimon/core/sessions.py", "<module>", "create_isolated_session"): Row(
        1, frozenset(["policy helper"]), "Makes, uploads, mounts, or compares a key file."
    ),
    ("core/daimon/core/sessions.py", "<module>", "create_session"): Row(
        1, frozenset(["policy helper"]), "Makes, uploads, mounts, or compares a key file."
    ),
    ("core/daimon/core/sessions.py", "<module>", "create_session_record"): Row(
        1, frozenset(["policy helper"]), "Makes, uploads, mounts, or compares a key file."
    ),
    ("core/daimon/core/sessions.py", "<module>", "upload_env_and_mount"): Row(
        1, frozenset(["policy helper"]), "Makes, uploads, mounts, or compares a key file."
    ),
    ("core/daimon/core/sessions.py", "<module>", "withheld_keys"): Row(
        1, frozenset(["policy helper"]), "Makes, uploads, mounts, or compares a key file."
    ),
    ("core/daimon/core/sessions.py", "create_isolated_session", "create_session_record"): Row(
        1, frozenset(["policy helper"]), "Makes, uploads, mounts, or compares a key file."
    ),
    ("core/daimon/core/sessions.py", "_mail_decision_session", "create_session_record"): Row(
        1, frozenset(["policy helper"]), "Creates a deciding session with no key file resources."
    ),
    ("core/daimon/core/sessions.py", "create_session", "create_session_record"): Row(
        1, frozenset(["policy helper"]), "Makes, uploads, mounts, or compares a key file."
    ),
    ("core/daimon/core/sessions.py", "create_session", "upload_env_and_mount"): Row(
        1, frozenset(["policy helper"]), "Makes, uploads, mounts, or compares a key file."
    ),
    ("core/daimon/core/sessions.py", "project_session_resources", "withheld_keys"): Row(
        1, frozenset(["policy helper"]), "Makes, uploads, mounts, or compares a key file."
    ),
    ("core/daimon/core/smoke.py", "<module>", "run_turn"): Row(
        1,
        frozenset(["same name, not this"]),
        "Import, export, or declaration mentions the name without starting a turn.",
    ),
    ("core/daimon/core/smoke.py", "run_smoke_check", "run_turn"): Row(
        1, frozenset(["forwarding"]), "Forwards to the headless turn runner."
    ),
    ("core/daimon/core/stores/agent_rekey.py", "<module>", "agent_notices"): Row(
        1,
        frozenset(["same name, not this"]),
        "Import, export, or declaration mentions the name without starting a turn.",
    ),
    ("core/daimon/core/turn/__init__.py", "<module>", "bind_session"): Row(
        2,
        frozenset(["same name, not this"]),
        "Import, export, or declaration mentions the name without starting a turn.",
    ),
    ("core/daimon/core/turn/__init__.py", "<module>", "run_prepared_turn"): Row(
        2,
        frozenset(["same name, not this"]),
        "Import, export, or declaration mentions the name without starting a turn.",
    ),
    ("core/daimon/core/turn/__init__.py", "<module>", "run_turn"): Row(
        2,
        frozenset(["same name, not this"]),
        "Import, export, or declaration mentions the name without starting a turn.",
    ),
    ("core/daimon/core/turn/driver.py", "<module>", "turn_io"): Row(
        1,
        frozenset(["same name, not this"]),
        "Import, export, or declaration mentions the name without starting a turn.",
    ),
    ("core/daimon/core/turn/driver.py", "_consume_with_reconnect", "send"): Row(
        1, frozenset(["forwarding"]), "Forwards a provider event or owns the provider boundary."
    ),
    ("core/daimon/core/turn/driver.py", "_refuse_blocked", "send"): Row(
        1, frozenset(["forwarding"]), "Forwards a provider event or owns the provider boundary."
    ),
    ("core/daimon/core/turn/driver.py", "_send_decision_batch", "send"): Row(
        1, frozenset(["forwarding"]), "Forwards a provider event or owns the provider boundary."
    ),
    ("core/daimon/core/turn/driver.py", "run_turn", "send"): Row(
        1, frozenset(["forwarding"]), "Forwards a provider event or owns the provider boundary."
    ),
    ("core/daimon/core/turn/driver.py", "run_turn", "turn_io"): Row(
        1, frozenset(["forwarding"]), "Forwards a provider event or owns the provider boundary."
    ),
    ("core/daimon/core/turn/gemini.py", "GeminiTurnIO.answer_no_tools", "send"): Row(
        1, frozenset(["forwarding"]), "Forwards a provider event or owns the provider boundary."
    ),
    ("core/daimon/core/turn/gemini.py", "GeminiTurnIO.send", "send"): Row(
        1, frozenset(["forwarding"]), "Forwards a provider event or owns the provider boundary."
    ),
    ("core/daimon/core/turn/gemini_prepare.py", "<module>", "agent_notices"): Row(
        2, frozenset(["same name, not this"]), "Imports skill notices for provider preparation."
    ),
    ("core/daimon/core/turn/gemini_prepare.py", "<module>", "turn_env_file"): Row(
        1, frozenset(["policy helper"]), "Makes, uploads, mounts, or compares a key file."
    ),
    ("core/daimon/core/turn/gemini_prepare.py", "_prepare_gemini_turn", "turn_env_file"): Row(
        1, frozenset(["provider turn"]), "Provider preparation reads the turn key file."
    ),
    ("core/daimon/core/turn/host_spend_cap.py", "spend_cap_notifier", "agent_notices"): Row(
        1,
        frozenset(["same name, not this"]),
        "This operation uses the same name but does not make or change an agent key file.",
    ),
    ("core/daimon/core/turn/hosted_io.py", "HostedTurnIO._deliver", "send"): Row(
        2, frozenset(["forwarding"]), "Forwards a provider event or owns the provider boundary."
    ),
    ("core/daimon/core/turn/hosted_io.py", "OpenAITurnIO.send", "send"): Row(
        1, frozenset(["forwarding"]), "Forwards a provider event or owns the provider boundary."
    ),
    ("core/daimon/core/turn/hosted_io.py", "SelfHostedTurnIO._resolve_inputs", "send"): Row(
        1, frozenset(["forwarding"]), "Forwards a provider event or owns the provider boundary."
    ),
    ("core/daimon/core/turn/hosted_io.py", "SelfHostedTurnIO.send", "send"): Row(
        1, frozenset(["forwarding"]), "Forwards a provider event or owns the provider boundary."
    ),
    ("core/daimon/core/turn/io.py", "MuxTurnIO.send", "send"): Row(
        1, frozenset(["forwarding"]), "Forwards a provider event or owns the provider boundary."
    ),
    ("core/daimon/core/turn/message_queue.py", "MessageQueue.offer_for_answer", "offer"): Row(
        1, frozenset(["same turn, already running"]), "Fences an offer to a running reply."
    ),
    ("core/daimon/core/turn/openai_host.py", "<module>", "EnvFile"): Row(
        1, frozenset(["policy helper"]), "Makes, uploads, mounts, or compares a key file."
    ),
    ("core/daimon/core/turn/openai_host.py", "<module>", "turn_env_file"): Row(
        1, frozenset(["policy helper"]), "Makes, uploads, mounts, or compares a key file."
    ),
    ("core/daimon/core/turn/openai_host.py", "_create", "EnvFile"): Row(
        1,
        frozenset(["policy helper"]),
        "Provider-owned upload and mount, not agent key-file mutation.",
    ),
    ("core/daimon/core/turn/openai_host.py", "_create", "_with_env"): Row(
        1,
        frozenset(["policy helper"]),
        "Provider-owned upload and mount, not agent key-file mutation.",
    ),
    ("core/daimon/core/turn/openai_host.py", "_prepare_openai", "_delete_env"): Row(
        1,
        frozenset(["policy helper"]),
        "Provider-owned upload and mount, not agent key-file mutation.",
    ),
    ("core/daimon/core/turn/openai_host.py", "_prepare_with_runtime", "turn_env_file"): Row(
        1, frozenset(["provider turn"]), "Provider preparation reads the turn key file."
    ),
    ("core/daimon/core/turn/openai_host.py", "_with_env", "EnvFile"): Row(
        1,
        frozenset(["policy helper"]),
        "Provider-owned upload and mount, not agent key-file mutation.",
    ),
    ("core/daimon/core/turn/orphan_card.py", "<module>", "turn_io"): Row(
        1,
        frozenset(["same name, not this"]),
        "Import, export, or declaration mentions the name without starting a turn.",
    ),
    ("core/daimon/core/turn/orphan_card.py", "read_orphan_turn", "turn_io"): Row(
        1, frozenset(["forwarding"]), "Reads orphan turn state through shared IO."
    ),
    ("core/daimon/core/turn/prepare.py", "<module>", "agent_key_file"): Row(
        1,
        frozenset(["same name, not this"]),
        "Import, export, or declaration mentions the name without starting a turn.",
    ),
    ("core/daimon/core/turn/prepare.py", "<module>", "agent_notices"): Row(
        2,
        frozenset(["same name, not this"]),
        "Import, export, or declaration mentions the name without starting a turn.",
    ),
    ("core/daimon/core/turn/prepare.py", "<module>", "bind_session"): Row(
        1,
        frozenset(["same name, not this"]),
        "Import, export, or declaration mentions the name without starting a turn.",
    ),
    ("core/daimon/core/turn/prepare.py", "<module>", "create_ma_session"): Row(
        1,
        frozenset(["same name, not this"]),
        "Import, export, or declaration mentions the name without starting a turn.",
    ),
    ("core/daimon/core/turn/prepare.py", "<module>", "create_session"): Row(
        1,
        frozenset(["same name, not this"]),
        "Import, export, or declaration mentions the name without starting a turn.",
    ),
    ("core/daimon/core/turn/prepare.py", "bind_session", "bind_session_impl"): Row(
        2, frozenset(["forwarding"]), "Forwards to the bound session implementation."
    ),
    ("core/daimon/core/turn/prepare.py", "bind_session_impl", "bind_session"): Row(
        1, frozenset(["policy helper"]), "Binds or creates a chat session."
    ),
    ("core/daimon/core/turn/prepare.py", "create_fresh_session", "create_ma_session"): Row(
        1, frozenset(["policy helper"]), "Calls the session maker after admission."
    ),
    ("core/daimon/core/turn/prepare.py", "create_ma_session", "agent_key_file"): Row(
        1, frozenset(["policy helper"]), "Makes a session from one key-file decision."
    ),
    ("core/daimon/core/turn/prepare.py", "create_ma_session", "create_session"): Row(
        1, frozenset(["policy helper"]), "Makes a session from one key-file decision."
    ),
    ("core/daimon/core/turn/provider_env.py", "<module>", "agent_key_file"): Row(
        1, frozenset(["policy helper"]), "Makes, uploads, mounts, or compares a key file."
    ),
    ("core/daimon/core/turn/provider_env.py", "agent_env_file", "EnvFile"): Row(
        2, frozenset(["policy helper"]), "Makes, uploads, mounts, or compares a key file."
    ),
    ("core/daimon/core/turn/provider_env.py", "agent_env_file", "agent_key_file"): Row(
        1, frozenset(["policy helper"]), "Makes, uploads, mounts, or compares a key file."
    ),
    ("core/daimon/core/turn/provider_env.py", "turn_env_file", "EnvFile"): Row(
        1, frozenset(["policy helper"]), "Makes, uploads, mounts, or compares a key file."
    ),
    ("core/daimon/core/turn/provider_env.py", "turn_env_file", "agent_env_file"): Row(
        1, frozenset(["policy helper"]), "Makes, uploads, mounts, or compares a key file."
    ),
    ("core/daimon/core/turn/run.py", "<module>", "agent_notices"): Row(
        2,
        frozenset(["same name, not this"]),
        "Import, export, or declaration mentions the name without starting a turn.",
    ),
    ("core/daimon/core/turn/run.py", "<module>", "create_ma_session"): Row(
        1,
        frozenset(["same name, not this"]),
        "Import, export, or declaration mentions the name without starting a turn.",
    ),
    ("core/daimon/core/turn/run.py", "<module>", "run_prepared_turn"): Row(
        1,
        frozenset(["same name, not this"]),
        "Import, export, or declaration mentions the name without starting a turn.",
    ),
    ("core/daimon/core/turn/run.py", "<module>", "run_turn"): Row(
        1,
        frozenset(["same name, not this"]),
        "Import, export, or declaration mentions the name without starting a turn.",
    ),
    ("core/daimon/core/turn/run.py", "<module>", "turn_io"): Row(
        1,
        frozenset(["same name, not this"]),
        "Import, export, or declaration mentions the name without starting a turn.",
    ),
    ("core/daimon/core/turn/run.py", "_archive_orphaned_session", "turn_io"): Row(
        1, frozenset(["forwarding"]), "Reads provider state during recovery."
    ),
    ("core/daimon/core/turn/run.py", "_replace_dead_session_locked", "create_ma_session"): Row(
        1, frozenset(["policy helper"]), "Makes a replacement session using main chat comparison."
    ),
    ("core/daimon/core/turn/run.py", "_replace_dead_session_locked", "turn_io"): Row(
        3, frozenset(["policy helper"]), "Makes a replacement session using main chat comparison."
    ),
    ("core/daimon/core/turn/run.py", "run_prepared_turn", "run_prepared_turn_impl"): Row(
        1, frozenset(["forwarding"]), "Forwards to the prepared turn implementation."
    ),
    ("core/daimon/core/turn/run.py", "run_prepared_turn_impl", "run_prepared_turn"): Row(
        1,
        frozenset(["chat turn", "new Claude session made here"]),
        "Chat binding is held by callers; replacement is made in _replace_dead_session_locked.",
        "_replace_dead_session_locked",
    ),
    ("core/daimon/core/turn/run.py", "run_prepared_turn_impl", "run_turn"): Row(
        2,
        frozenset(["chat turn", "new Claude session made here"]),
        "Chat binding is held by callers; replacement is made in _replace_dead_session_locked.",
        "_replace_dead_session_locked",
    ),
    ("core/daimon/core/turn/selfhosted_host.py", "<module>", "TurnOptions"): Row(
        1, frozenset(["policy helper"]), "Makes, uploads, mounts, or compares a key file."
    ),
    ("core/daimon/core/turn/selfhosted_host.py", "<module>", "turn_env_file"): Row(
        1, frozenset(["policy helper"]), "Makes, uploads, mounts, or compares a key file."
    ),
    ("core/daimon/core/turn/selfhosted_host.py", "_keys_file", "turn_env_file"): Row(
        1, frozenset(["provider turn"]), "Provider preparation reads the turn key file."
    ),
    ("core/daimon/core/turn/selfhosted_host.py", "_prepare_selfhosted", "_keys_file"): Row(
        1, frozenset(["policy helper"]), "Makes, uploads, mounts, or compares a key file."
    ),
    ("core/daimon/core/turn/selfhosted_host.py", "_prepare_selfhosted", "kw:keys_file"): Row(
        2, frozenset(["policy helper"]), "Makes, uploads, mounts, or compares a key file."
    ),
    ("core/daimon/core/turn/selfhosted_host.py", "driver", "TurnOptions"): Row(
        1, frozenset(["policy helper"]), "Provider preparation passes one key file."
    ),
    ("core/daimon/core/turn/selfhosted_host.py", "driver", "kw:keys_file"): Row(
        1, frozenset(["policy helper"]), "Provider preparation passes one key file."
    ),
    ("core/daimon/core/turn/session_skills.py", "<module>", "agent_notices"): Row(
        2,
        frozenset(["same name, not this"]),
        "Import, export, or declaration mentions the name without starting a turn.",
    ),
    ("core/daimon/core/turn/steering.py", "offer", "offer"): Row(
        1, frozenset(["same turn, already running"]), "Offers control to the already running turn."
    ),
    (
        "core/daimon/core/turn/thread_queue.py",
        "HeldThreads.offer_for_answer",
        "offer_for_answer",
    ): Row(1, frozenset(["same turn, already running"]), "Fences an offer to a running reply."),
    ("core/daimon/core/turn/thread_queue.py", "HeldThreads.offer", "offer"): Row(
        1,
        frozenset(["a turn on an existing Claude session outside chat"]),
        "Queue offers an existing turn without changing its file.",
    ),
    ("core/daimon/core/turn/unattended_capabilities.py", "send_capabilities", "send"): Row(
        1,
        frozenset(["same name, not this"]),
        "This operation uses the same name but does not make or change an agent key file.",
    ),
    ("core/daimon/core/turn_keys.py", "<module>", "decide_key_file"): Row(
        1, frozenset(["policy helper"]), "Makes, uploads, mounts, or compares a key file."
    ),
    ("core/daimon/core/turn_keys.py", "list_mounted_key_names", "decide_key_file"): Row(
        1, frozenset(["policy helper"]), "Makes, uploads, mounts, or compares a key file."
    ),
    ("core/daimon/core/workspace_transfer.py", "<module>", "run_turn"): Row(
        1,
        frozenset(["same name, not this"]),
        "Import, export, or declaration mentions the name without starting a turn.",
    ),
    ("core/daimon/core/workspace_transfer.py", "<module>", "turn_io"): Row(
        1,
        frozenset(["same name, not this"]),
        "Import, export, or declaration mentions the name without starting a turn.",
    ),
    ("core/daimon/core/workspace_transfer.py", "transfer_workspace", "run_turn"): Row(
        1,
        frozenset(["a turn on an existing Claude session outside chat"]),
        "Continues an existing session without changing its file.",
    ),
    ("core/daimon/core/workspace_transfer.py", "transfer_workspace", "turn_io"): Row(
        1,
        frozenset(["a turn on an existing Claude session outside chat"]),
        "Continues an existing session without changing its file.",
    ),
    ("mux/mux/drivers/anthropic/core_admin.py", "AnthropicCoreAdmin.interrupt_orphan", "send"): Row(
        1, frozenset(["forwarding"]), "Forwards a provider event or owns the provider boundary."
    ),
    ("mux/mux/drivers/anthropic/resources/_secrets.py", "credential_request", "send"): Row(
        1, frozenset(["forwarding"]), "Forwards a provider event or owns the provider boundary."
    ),
    (
        "mux/mux/drivers/anthropic/resources/artifacts.py",
        "AnthropicArtifacts.upload_credential_file",
        "send",
    ): Row(
        1, frozenset(["forwarding"]), "Forwards a provider event or owns the provider boundary."
    ),
    (
        "mux/mux/drivers/anthropic/resources/session_tools.py",
        "AnthropicSessionTools.send",
        "send",
    ): Row(
        1, frozenset(["forwarding"]), "Forwards a provider event or owns the provider boundary."
    ),
    (
        "mux/mux/drivers/anthropic/resources/sessions_admin.py",
        "AnthropicSessionAdmin.add",
        "resources.add",
    ): Row(
        1, frozenset(["forwarding"]), "Forwards a provider event or owns the provider boundary."
    ),
    (
        "mux/mux/drivers/anthropic/resources/sessions_admin.py",
        "AnthropicSessionAdmin.add_file",
        "resources.add",
    ): Row(
        1, frozenset(["forwarding"]), "Forwards a provider event or owns the provider boundary."
    ),
    (
        "mux/mux/drivers/anthropic/resources/sessions_admin.py",
        "AnthropicSessionAdmin.remove",
        "resources.delete",
    ): Row(
        1, frozenset(["forwarding"]), "Forwards a provider event or owns the provider boundary."
    ),
    (
        "mux/mux/drivers/anthropic/resources/sessions_admin.py",
        "AnthropicSessionAdmin.rotate_repo_token",
        "send",
    ): Row(
        1, frozenset(["forwarding"]), "Forwards a provider event or owns the provider boundary."
    ),
    (
        "mux/mux/drivers/anthropic/sessions_lifecycle.py",
        "AnthropicSessions.begin_create",
        "send",
    ): Row(
        2, frozenset(["forwarding"]), "Forwards a provider event or owns the provider boundary."
    ),
    (
        "mux/mux/drivers/anthropic/sessions_lifecycle.py",
        "AnthropicSessions.create",
        "kw:initial",
    ): Row(
        1, frozenset(["forwarding"]), "Forwards a provider event or owns the provider boundary."
    ),
    ("mux/mux/drivers/anthropic/turn.py", "AnthropicEvents.cancel", "send"): Row(
        1, frozenset(["forwarding"]), "Forwards a provider event or owns the provider boundary."
    ),
    ("mux/mux/drivers/anthropic/turn.py", "AnthropicEvents.send", "send"): Row(
        1, frozenset(["forwarding"]), "Forwards a provider event or owns the provider boundary."
    ),
    ("mux/mux/drivers/openai/turn.py", "OpenAIEvents.steer", "send"): Row(
        1, frozenset(["forwarding"]), "Forwards a provider event or owns the provider boundary."
    ),
    ("mux/mux/drivers/selfhosted/__init__.py", "<module>", "TurnOptions"): Row(
        2,
        frozenset(["same name, not this"]),
        "Import, export, or declaration mentions the name without starting a turn.",
    ),
    ("mux/mux/drivers/selfhosted/__init__.py", "SelfHostedDriver.__init__", "TurnOptions"): Row(
        1, frozenset(["forwarding"]), "Forwards a provider event or owns the provider boundary."
    ),
    ("mux/mux/drivers/selfhosted/events.py", "<module>", "TurnOptions"): Row(
        1,
        frozenset(["same name, not this"]),
        "Import, export, or declaration mentions the name without starting a turn.",
    ),
    ("mux/mux/drivers/selfhosted/events.py", "SelfHostedEvents.__init__", "TurnOptions"): Row(
        2, frozenset(["forwarding"]), "Forwards a provider event or owns the provider boundary."
    ),
    ("mux/mux/drivers/selfhosted/events.py", "SelfHostedEvents._request", "kw:keys_file"): Row(
        1, frozenset(["forwarding"]), "Forwards a provider event or owns the provider boundary."
    ),
}

FAMILIES = {
    "chat turn",
    "provider turn",
    "new Claude session made here",
    "a turn on an existing Claude session outside chat",
    "holds no agent keys",
    "same turn, already running",
    "forwarding",
    "policy helper",
    "same name, not this",
}
MAKERS = {"create_session", "create_isolated_session", "create_ma_session"}
SEND_NAMES = {
    "run_turn",
    "run_turn_impl",
    "run_prepared_turn",
    "run_prepared_turn_impl",
    "send_session_events",
    "_send_billed",
    "_run_admitted_dm_turn",
    "_run_unattended_turn",
    "kw:initial",
    "send",
}


def check_family(
    module: str,
    owner: str,
    row: Row,
    found: Counter[tuple[str, str, str]],
    table: dict[tuple[str, str, str], Row],
) -> None:
    """Apply every declared family to one complete outermost function."""
    assert row.families and row.families <= FAMILIES
    assert row.reason
    if "held by callers" in row.reason:
        assert owner.rsplit(".", 1)[-1] in START
    own = {name for path, function, name in found if path == module and function == owner}
    module_names = {name for path, _, name in found if path == module}
    if "chat turn" in row.families:
        assert "bind_session" in own or "held by callers" in row.reason
    if "provider turn" in row.families:
        assert "turn_env_file" in own
    if "new Claude session made here" in row.families:
        maker = row.maker or owner
        assert any((module, maker, name) in table for name in MAKERS)
    if "a turn on an existing Claude session outside chat" in row.families:
        assert not own.intersection(KEY | CHANGE | {"resources.add", "resources.delete"})
        assert "agent_notices" not in module_names
    if "holds no agent keys" in row.families:
        assert not own.intersection(KEY | {"create_session", "create_ma_session"})
        if module.endswith(("long_jobs_ma.py", "long_jobs_selfhosted.py")):
            assert not module_names.intersection({"kw:keys_file", "kw:env_file", "kw:key_file"})
            if module.endswith("long_jobs_ma.py"):
                assert "create_session" not in module_names
    if owner != "<module>" and own.intersection(MAKERS) and own.intersection(SEND_NAMES):
        assert "new Claude session made here" in row.families


def check_table(
    found: Counter[tuple[str, str, str]],
    table: dict[tuple[str, str, str], Row],
) -> None:
    for (module, owner, _), row in table.items():
        check_family(module, owner, row, found, table)
    actual = dict(found)
    expected = {key: row.count for key, row in table.items()}
    assert actual == expected, (
        "Name scan differs from the classified table:\n"
        f"added: {sorted(actual.keys() - expected.keys())}\n"
        f"missing: {sorted(expected.keys() - actual.keys())}\n"
        f"changed: {[(key, expected[key], actual[key]) for key in actual.keys() & expected.keys() if actual[key] != expected[key]]}"
    )


def test_every_key_file_turn_boundary_is_classified(scan: Counter[tuple[str, str, str]]) -> None:
    check_table(scan, TABLE)


def _synthetic_table(found: Counter[tuple[str, str, str]]) -> dict[tuple[str, str, str], Row]:
    return {
        key: Row(count, frozenset({"same name, not this"}), "A pinned synthetic mention.")
        for key, count in found.items()
    }


@pytest.mark.parametrize(
    ("source", "owner", "name", "count"),
    [
        ("def f():\n    run_turn()\n", "f", "run_turn", 1),
        ("def f():\n    x.run_turn()\n", "f", "run_turn", 1),
        ("def f():\n    x(initial=1)\n", "f", "kw:initial", 1),
        ('def f():\n    x = "run_turn"\n', "f", "run_turn", 1),
        ("import daimon.core.run_turn\n", "<module>", "run_turn", 1),
        ("from daimon.core import run_turn\n", "<module>", "run_turn", 1),
        ("import daimon.core.run_turn as drive\ndef f():\n    drive()\n", "f", "run_turn", 1),
        ("from daimon.core import run_turn as drive\ndef f():\n    drive()\n", "f", "run_turn", 1),
        ("def f():\n    def inner():\n        run_turn()\n", "f", "run_turn", 1),
        ("run_turn()\n", "<module>", "run_turn", 1),
    ],
)
def test_each_mention_form_is_detected(source: str, owner: str, name: str, count: int) -> None:
    path = "core/daimon/core/synthetic.py"
    baseline = scan_one(path, ast.parse("def baseline():\n    run_turn()\n"))
    table = _synthetic_table(baseline)
    check_table(baseline, table)
    found = scan_one(path, ast.parse("def baseline():\n    run_turn()\n" + source))
    row = Row(count, frozenset({"same name, not this"}), "Synthetic name mention.")
    check_family(path, owner, row, found, {(path, owner, name): row})
    assert found[path, owner, name] == count
    with pytest.raises(AssertionError, match="added"):
        check_table(found, table)


@pytest.mark.parametrize("use", ["worker.drive_turn()", 'item = "drive_turn"', "drive_turn()"])
def test_import_alias_uses_are_pinned_in_every_mention_form(use: str) -> None:
    path = "core/daimon/core/synthetic.py"
    imported = "from daimon.core.turn import run_turn as drive_turn\n"
    baseline = scan_one(path, ast.parse(imported + "def baseline():\n    pass\n"))
    table = _synthetic_table(baseline)
    check_table(baseline, table)
    found = scan_one(path, ast.parse(imported + f"def f():\n    {use}\n"))
    row = Row(1, frozenset({"same name, not this"}), "Alias use is a pinned mention.")
    check_family(path, "f", row, found, {(path, "f", "run_turn"): row})
    with pytest.raises(AssertionError, match="added"):
        check_table(found, table)


def test_import_alias_in_module_export_is_pinned() -> None:
    path = "core/daimon/core/synthetic.py"
    imported = "from daimon.core.turn import run_turn as drive_turn\n"
    baseline = scan_one(path, ast.parse(imported))
    table = _synthetic_table(baseline)
    check_table(baseline, table)
    found = scan_one(path, ast.parse(imported + '__all__ = ["drive_turn"]\n'))
    row = Row(2, frozenset({"same name, not this"}), "Import and module export.")
    check_family(path, "<module>", row, found, {(path, "<module>", "run_turn"): row})
    with pytest.raises(AssertionError, match="changed"):
        check_table(found, table)


def test_held_by_callers_requires_its_own_name_on_the_list() -> None:
    path = "core/daimon/core/synthetic.py"
    found = scan_one(path, ast.parse("def unlisted():\n    run_prepared_turn()\n"))
    row = Row(1, frozenset({"chat turn"}), "Chat binding is held by callers.")
    with pytest.raises(AssertionError):
        check_table(found, {(path, "unlisted", "run_prepared_turn"): row})


def test_download_scope_uses_a_credential_env_mention() -> None:
    path = "core/daimon/core/synthetic.py"
    baseline_source = "from daimon import core\ndef baseline():\n    run_turn()\n"
    baseline = scan_one(path, ast.parse(baseline_source))
    table = _synthetic_table(baseline)
    check_table(baseline, table)
    found = scan_one(
        path,
        ast.parse(baseline_source + "def f():\n    core.credential_env\n    files.download(id)\n"),
    )
    row = Row(1, frozenset({"same name, not this"}), "Download is a pinned mention.")
    check_family(path, "f", row, found, {(path, "f", "download"): row})
    with pytest.raises(AssertionError, match="added"):
        check_table(found, table)


@pytest.mark.parametrize(
    ("source", "name"),
    [
        (
            "async def f():\n    await (client.beta.sessions.resources\n        .add(session_id))\n",
            "resources.add",
        ),
        ('def f():\n    value = "\\x72un_turn"\n', "run_turn"),
        ('def f():\n    value = f"ru" "n_turn"\n', "run_turn"),
        ('def f():\n    value = "kw:env_file"\n', "kw:env_file"),
        ('def f(flag):\n    return "other" if flag else "run_turn"\n', "run_turn"),
        ('def f():\n    value = "ru\\\nn_turn"\n', "run_turn"),
    ],
)
def test_ast_mentions_are_pinned(source: str, name: str) -> None:
    path = "core/daimon/core/synthetic.py"
    found = scan_one(path, ast.parse(source))
    row = Row(1, frozenset({"same name, not this"}), "A synthetic AST mention.")
    table = {(path, "f", name): row}
    check_family(path, "f", row, found, table)
    check_table(found, table)


@pytest.mark.parametrize(
    "send",
    [
        "run_turn_impl()",
        "run_prepared_turn_impl()",
        "_run_admitted_dm_turn()",
        "_run_unattended_turn()",
        "x(initial=1)",
    ],
)
def test_every_send_primitive_rejects_a_wrong_new_session_family(send: str) -> None:
    path = "core/daimon/core/synthetic.py"
    found = scan_one(path, ast.parse(f"def f():\n    create_session()\n    {send}\n"))
    table = {
        key: Row(count, frozenset({"forwarding"}), "Wrong family for this turn.")
        for key, count in found.items()
    }
    with pytest.raises(AssertionError):
        check_table(found, table)


@pytest.mark.parametrize(
    ("source", "family"),
    [
        ("def f():\n    run_prepared_turn()\n", "chat turn"),
        ("def f():\n    run_turn()\n", "provider turn"),
        ("def f():\n    run_turn()\n", "new Claude session made here"),
        ("def f():\n    agent_key_file()\n", "a turn on an existing Claude session outside chat"),
        ("def f():\n    agent_key_file()\n", "holds no agent keys"),
    ],
)
def test_wrong_family_is_rejected(source: str, family: str) -> None:
    path = "core/daimon/core/synthetic.py"
    found = scan_one(path, ast.parse(source))
    row = Row(1, frozenset({family}), "Synthetic boundary.")
    with pytest.raises(AssertionError):
        check_family(path, "f", row, found, {(path, "f", name): row for _, _, name in found})


def test_empty_family_is_rejected() -> None:
    path = "core/daimon/core/synthetic.py"
    found = scan_one(path, ast.parse("def f():\n    run_turn()\n"))
    with pytest.raises(AssertionError):
        check_family(path, "f", Row(1, frozenset(), "Empty family."), found, {})


def test_valid_but_wrong_family_is_rejected() -> None:
    path = "core/daimon/core/synthetic.py"
    found = scan_one(path, ast.parse("def f():\n    create_session()\n    run_turn()\n"))
    row = Row(1, frozenset({"forwarding"}), "Wrong family.")
    with pytest.raises(AssertionError):
        check_family(path, "f", row, found, {})


@pytest.mark.parametrize(
    "family", ["same turn, already running", "forwarding", "policy helper", "same name, not this"]
)
def test_reason_only_families_require_a_reason(family: str) -> None:
    path = "core/daimon/core/synthetic.py"
    found = scan_one(path, ast.parse("def f():\n    run_turn()\n"))
    with pytest.raises(AssertionError):
        check_family(path, "f", Row(1, frozenset({family}), ""), found, {})


@pytest.mark.parametrize("keyword", ["keys_file", "env_file", "key_file"])
def test_long_job_rejects_any_key_file_keyword(keyword: str) -> None:
    path = "core/daimon/core/long_jobs_ma.py"
    found = scan_one(
        path, ast.parse(f"def f():\n    run_turn()\ndef elsewhere():\n    x({keyword}=None)\n")
    )
    row = Row(1, frozenset({"holds no agent keys"}), "Long job owns no agent key file.")
    with pytest.raises(AssertionError):
        check_family(path, "f", row, found, {})


def test_long_job_rejects_session_creation_elsewhere_in_module() -> None:
    path = "core/daimon/core/long_jobs_ma.py"
    found = scan_one(
        path, ast.parse("def f():\n    run_turn()\ndef elsewhere():\n    create_session()\n")
    )
    row = Row(1, frozenset({"holds no agent keys"}), "Long job owns no agent key file.")
    with pytest.raises(AssertionError):
        check_family(path, "f", row, found, {})


def test_existing_session_rejects_notice_module_mention() -> None:
    path = "core/daimon/core/synthetic.py"
    found = scan_one(
        path, ast.parse("from daimon.core import agent_notices\ndef f():\n    run_turn()\n")
    )
    row = Row(
        1, frozenset({"a turn on an existing Claude session outside chat"}), "Continues a session."
    )
    with pytest.raises(AssertionError):
        check_family(path, "f", row, found, {})


@pytest.mark.parametrize("action", ["add", "delete"])
def test_existing_session_rejects_resource_mutation(action: str) -> None:
    path = "core/daimon/core/synthetic.py"
    found = scan_one(path, ast.parse(f"def f():\n    resources.{action}(x)\n"))
    assert found[path, "f", f"resources.{action}"] == 1
    row = Row(
        1, frozenset({"a turn on an existing Claude session outside chat"}), "Continues a session."
    )
    with pytest.raises(AssertionError):
        check_family(path, "f", row, found, {})


def test_provider_owned_bare_send_is_pinned() -> None:
    path = "mux/mux/drivers/synthetic.py"
    baseline_source = "def baseline():\n    run_turn()\n"
    baseline = scan_one(path, ast.parse(baseline_source))
    table = _synthetic_table(baseline)
    check_table(baseline, table)
    found = scan_one(path, ast.parse(baseline_source + "def f():\n    send(x)\n"))
    row = Row(1, frozenset({"forwarding"}), "Provider wire send.")
    check_family(path, "f", row, found, {**table, (path, "f", "send"): row})
    assert found[path, "f", "send"] == 1
    with pytest.raises(AssertionError, match="added"):
        check_table(found, table)


@pytest.mark.parametrize("alias", ["send", "offer", "download"])
def test_listed_name_alias_is_pinned_before_scope_filter(alias: str) -> None:
    path = "core/daimon/core/synthetic.py"
    imported = f"from daimon.core.turn import run_turn as {alias}\n"
    baseline = scan_one(path, ast.parse(imported))
    table = _synthetic_table(baseline)
    check_table(baseline, table)
    found = scan_one(path, ast.parse(imported + f"def f():\n    {alias}()\n"))
    assert found[path, "f", "run_turn"] == 1
    with pytest.raises(AssertionError, match="added"):
        check_table(found, table)


@pytest.mark.parametrize(
    "imported", ["from .wire import send as dispatch", "import mux.wire.send as dispatch"]
)
def test_provider_send_alias_is_pinned(imported: str) -> None:
    path = "mux/mux/drivers/synthetic.py"
    baseline = scan_one(path, ast.parse(imported + "\n"))
    table = _synthetic_table(baseline)
    check_table(baseline, table)
    found = scan_one(path, ast.parse(imported + "\ndef f():\n    dispatch()\n"))
    assert found[path, "f", "send"] == 1
    with pytest.raises(AssertionError, match="added"):
        check_table(found, table)


def test_download_is_scanned_with_credential_module() -> None:
    path = "core/daimon/core/synthetic.py"
    baseline_source = "from daimon.core import credential_env\ndef baseline():\n    run_turn()\n"
    baseline = scan_one(path, ast.parse(baseline_source))
    table = _synthetic_table(baseline)
    check_table(baseline, table)
    found = scan_one(path, ast.parse(baseline_source + "def f():\n    x.download()\n"))
    row = Row(1, frozenset({"policy helper"}), "Download mention is forbidden here.")
    check_family(path, "f", row, found, {**table, (path, "f", "download"): row})
    assert found[path, "f", "download"] == 1
    with pytest.raises(AssertionError, match="added"):
        check_table(found, table)


def test_offer_is_scanned_with_steering_context() -> None:
    path = "core/daimon/core/synthetic.py"
    baseline_source = "from x import steering\ndef baseline():\n    run_turn()\n"
    baseline = scan_one(path, ast.parse(baseline_source))
    table = _synthetic_table(baseline)
    check_table(baseline, table)
    found = scan_one(path, ast.parse(baseline_source + "def f():\n    steering.offer(x)\n"))
    row = Row(1, frozenset({"same turn, already running"}), "Steers a live turn.")
    check_family(path, "f", row, found, {**table, (path, "f", "offer"): row})
    assert found[path, "f", "offer"] == 1
    with pytest.raises(AssertionError, match="added"):
        check_table(found, table)


def test_offer_for_answer_is_scanned_without_an_import_hint() -> None:
    path = "adapters/slack/daimon/adapters/slack/synthetic.py"
    baseline = scan_one(path, ast.parse("def baseline():\n    run_turn()\n"))
    table = _synthetic_table(baseline)
    check_table(baseline, table)
    found = scan_one(path, ast.parse("def f():\n    joined.offer_for_answer(x)\n"))
    row = Row(1, frozenset({"same turn, already running"}), "Offers to a live turn.")
    check_family(path, "f", row, found, {**table, (path, "f", "offer_for_answer"): row})
    assert found[path, "f", "offer_for_answer"] == 1
    with pytest.raises(AssertionError, match="added"):
        check_table(found, table)
