"""Configured names, recorded ids, and running names keep their separate meanings."""

from __future__ import annotations

import ast
from pathlib import Path

from daimon.core._models import Base
from daimon.core.stores.agent_rekey import KEPT, REKEYED

ROOT = Path(__file__).parents[3]

# These are the routing and policy readers that interpret configured agent names.
# An exception identifies an authorization or migration comparison whose semantics
# are fixed elsewhere, rather than silently dropping it from the scan.
NAME_READERS = (
    "packages/core/daimon/core/who_answers.py",
    "packages/core/daimon/core/turn/prepare.py",
    "packages/core/daimon/core/agent_lifecycle.py",
    "packages/core/daimon/core/agent_space_references.py",
    "packages/core/daimon/core/channel_copies.py",
    "packages/core/daimon/core/answering_map.py",
    "packages/core/daimon/core/stores/answering.py",
    "packages/core/daimon/core/scope.py",
    "packages/core/daimon/core/stores/agent_rename.py",
    "packages/core/daimon/core/turn/admission.py",
    "packages/core/daimon/core/channel_rules.py",
    "packages/core/daimon/core/access_policy.py",
    "packages/core/daimon/core/permissions.py",
    "packages/core/daimon/core/agent_view.py",
    "packages/core/daimon/core/dm_settings.py",
    "packages/core/daimon/core/channel_settings.py",
    "packages/core/daimon/core/personal_access.py",
    "packages/adapters/cli/daimon/adapters/cli/commands/spaces.py",
)

NAME_EXCEPTIONS = {
    # Admission's authorization gates retain their own mainline evidence and
    # compare a resolved target, not a Space or policy configuration name.
    ("packages/core/daimon/core/turn/admission.py", "channel.agent_name == target.name"),
    ("packages/core/daimon/core/turn/admission.py", "config.agent_name == source.name"),
    # A missing provider resource is checked against the exact policy key still
    # stored for its former name. Editing this old rule must not choose another.
    ("packages/core/daimon/core/channel_rules.py", "agent_name not in policy.agent_rules"),
    ("packages/core/daimon/core/channel_rules.py", "agent_name in agent_aliases"),
    ("packages/core/daimon/core/channel_rules.py", "name == agent_name"),
    # These compare complete stored values to decide whether to write a changed
    # spelling or invalidate a prepared snapshot; neither chooses an agent.
    ("packages/core/daimon/core/dm_settings.py", "(agent, locked) != (before.agent_name"),
    ("packages/core/daimon/core/channel_settings.py", "prior != agent_name"),
    (
        "packages/core/daimon/core/personal_access.py",
        "(config.agent_name, config.agent_name_tier) !=",
    ),
}

LOOKUP_EXCEPTIONS = {
    # This map is keyed by normalize_agent_name(space.agent), not by its spelling.
    ("packages/core/daimon/core/who_answers.py", "agents.get(key, space.agent)"),
    # These are old exact policy-rule edits. They do not select a turn's answer;
    # the editor operates on the policy key it was shown.
    ("packages/core/daimon/core/channel_rules.py", "policy.agent_rules.get(agent_name"),
    ("packages/core/daimon/core/channel_rules.py", "policy.agent_rules[name]"),
    ("packages/core/daimon/core/channel_rules.py", "policy.agent_rules.get(name"),
    ("packages/core/daimon/core/channel_rules.py", "updated.agent_rules.get(agent_name"),
    # Preview reads the same exact authorization key as runtime. A Space's
    # configured name has already been resolved to the catalog spelling.
    (
        "packages/adapters/cli/daimon/adapters/cli/commands/spaces.py",
        "policy.agent_rules.get(space.agent)",
    ),
    ("packages/core/daimon/core/channel_copies.py", "policy.agent_rules.get(each)"),
    # Main's authorization gates use exact policy keys and retain their
    # separate inputs. Routing's normalized answer may not change those gates.
    ("packages/core/daimon/core/access_policy.py", "policy.agent_rules.get(name)"),
    ("packages/core/daimon/core/permissions.py", "policy.agent_rules[name]"),
    ("packages/core/daimon/core/agent_view.py", "policy.agent_rules.get(name)"),
}


# Every direct caller of the provider archive primitive or the policy-rule
# clearer has a decision. Only the two live, person-facing archive paths can
# retire an agent that a stored Space currently names. Maintenance paths have
# the stated, narrower lifecycle; adding another caller fails this inventory.
ARCHIVE_CALLERS = {
    ("agent_lifecycle.py", "_discard_created", "archive_agent"): (
        "unpublished",
        "Discards a creation that did not publish an agent.",
    ),
    ("agent_lifecycle.py", "archive_agent_and_cleanup", "archive_agent"): (
        "guarded",
        "Archives an existing agent only after checking stored Spaces.",
    ),
    ("agent_lifecycle.py", "_forget_archived_agent", "without_agent_rules"): (
        "guarded caller",
        "Only archive_agent_and_cleanup calls this policy cleanup after its Space guard.",
    ),
    ("agent_rename.py", "_archive_retired", "archive_agent"): (
        "renamed",
        "Retires seeded provider records after the rename has moved their references.",
    ),
    ("agent_convert.py", "convert_agent_to_daimon", "agents.archive"): (
        "conversion",
        "Retires the old provider resource after converting its agent id.",
    ),
    ("channel_copies.py", "archive_channel_copy", "archive_agent"): (
        "guarded",
        "Archives an existing copy only after checking stored Spaces.",
    ),
    ("channel_copies.py", "archive_channel_copy", "without_agent_rules"): (
        "guarded",
        "Clears the copy's rule only after the same Space guard.",
    ),
    ("defaults/preflight.py", "check_model_accepted", "archive_agent"): (
        "probe",
        "Retires its temporary provider probe, which is not a tenant answer.",
    ),
    ("defaults/reconcile_agents.py", "reconcile_agent", "archive_agent"): (
        "duplicate",
        "Retires a duplicate while keeping the canonical agent under the configured name.",
    ),
    ("defaults/sweep.py", "sweep_removed_agents", "archive_agent"): (
        "unused sweep",
        "No product caller invokes this defaults sweep; only isolated maintenance tests do.",
    ),
    ("tenant_retirement.py", "deleters.agents", "archive_agent"): (
        "tenant deletion",
        "Retires all agents as their entire tenant and policy are deleted.",
    ),
    ("ma.py", "delete_entire_workspace_for_testing", "agents.archive"): (
        "test cleanup",
        "Removes agents in a disposable test workspace.",
    ),
    ("mux_compat.py", "archive_agent", "agents.archive"): (
        "provider bridge",
        "Implements the provider archive primitive inventoried at its callers.",
    ),
    ("workspace_move_copy.py", "archive_agent", "archive_agent"): (
        "provider bridge",
        "Forwards a workspace-copy retirement to the provider port.",
    ),
    ("workspace_move_copy.py", "retire_dropped_copies", "archive_agent"): (
        "copy cleanup",
        "Retires copies dropped while moving a workspace.",
    ),
    ("evals/runner/turns.py", "_opened", "partial:archive_agent"): (
        "evaluation cleanup",
        "Registers cleanup of a disposable evaluation agent.",
    ),
    ("evals/runner/turns.py", "_own", "partial:archive_agent"): (
        "evaluation cleanup",
        "Registers cleanup of a disposable evaluation fork.",
    ),
}


def _archive_calls(source: str) -> dict[tuple[str, str], list[int]]:
    found: dict[tuple[str, str], list[int]] = {}

    class Walker(ast.NodeVisitor):
        def __init__(self) -> None:
            self.functions: list[str] = []

        def _function(self, node: ast.FunctionDef | ast.AsyncFunctionDef) -> None:
            self.functions.append(node.name)
            self.generic_visit(node)
            self.functions.pop()

        def visit_FunctionDef(self, node: ast.FunctionDef) -> None:
            self._function(node)

        def visit_AsyncFunctionDef(self, node: ast.AsyncFunctionDef) -> None:
            self._function(node)

        def visit_Call(self, node: ast.Call) -> None:
            name = (
                node.func.id
                if isinstance(node.func, ast.Name)
                else (node.func.attr if isinstance(node.func, ast.Attribute) else None)
            )
            if (
                name == "archive"
                and isinstance(node.func, ast.Attribute)
                and isinstance(node.func.value, ast.Attribute)
                and node.func.value.attr == "agents"
            ):
                name = "agents.archive"
            if (
                name == "partial"
                and node.args
                and isinstance(node.args[0], ast.Name)
                and node.args[0].id
                in {
                    "archive_agent",
                    "archive_agent_and_cleanup",
                    "archive_channel_copy",
                }
            ):
                name = f"partial:{node.args[0].id}"
            if self.functions and name in {
                "archive_agent",
                "without_agent_rules",
                "space_archive_refusal",
                "archive_refusal",
                "_forget_archived_agent",
                "archive_agent_and_cleanup",
                "archive_channel_copy",
                "agents.archive",
                "partial:archive_agent",
                "partial:archive_agent_and_cleanup",
                "partial:archive_channel_copy",
            }:
                found.setdefault((".".join(self.functions), name), []).append(node.lineno)
            self.generic_visit(node)

    Walker().visit(ast.parse(source))
    return found


def _guarded_archive(calls: dict[tuple[str, str], list[int]], owner: str, primitive: str) -> bool:
    guard = calls.get((owner, "space_archive_refusal"))
    action = calls.get((owner, primitive))
    return bool(guard and action and guard[0] < action[0])


def _archive_import_aliases(source: str) -> set[str]:
    return {
        imported.asname
        for node in ast.walk(ast.parse(source))
        if isinstance(node, ast.ImportFrom)
        for imported in node.names
        if imported.name
        in {
            "archive_agent",
            "without_agent_rules",
            "archive_agent_and_cleanup",
            "archive_channel_copy",
        }
        and imported.asname is not None
    }


def test_every_agent_archive_and_rule_clear_has_a_space_decision() -> None:
    core = ROOT / "packages/core/daimon/core"
    aliases: dict[str, set[str]] = {}
    for path in (ROOT / "packages").rglob("*.py"):
        if "tests" in path.parts:
            continue
        if hidden := _archive_import_aliases(path.read_text()):
            aliases[path.relative_to(ROOT).as_posix()] = hidden
    assert not aliases, f"archive primitive aliases bypass the caller inventory: {aliases}"
    calls = {
        (path.relative_to(core).as_posix(), owner, primitive): lines
        for path in core.rglob("*.py")
        if "tests" not in path.parts
        for (owner, primitive), lines in _archive_calls(path.read_text()).items()
        if primitive
        in {
            "archive_agent",
            "without_agent_rules",
            "agents.archive",
            "partial:archive_agent",
        }
    }
    assert calls.keys() == ARCHIVE_CALLERS.keys(), (
        f"unclassified archive paths: {calls.keys() - ARCHIVE_CALLERS.keys()}; "
        f"gone: {ARCHIVE_CALLERS.keys() - calls.keys()}"
    )
    adapter_primitives = {
        (path.relative_to(ROOT).as_posix(), owner, primitive)
        for base in (ROOT / "packages/adapters", ROOT / "packages/testing")
        for path in base.rglob("*.py")
        if "tests" not in path.parts
        for (owner, primitive) in _archive_calls(path.read_text())
        if primitive in {"archive_agent", "without_agent_rules", "partial:archive_agent"}
    }
    assert not adapter_primitives, "an adapter or test helper bypasses the core archive guard"
    for (path, owner, primitive), (decision, reason) in ARCHIVE_CALLERS.items():
        assert reason
        if decision != "guarded":
            continue
        sites = _archive_calls((core / path).read_text())
        if path == "channel_copies.py":
            assert sites[(owner, "archive_refusal")][0] < sites[(owner, primitive)][0]
        else:
            assert _guarded_archive(sites, owner, primitive), (path, owner, primitive)
    pure = _archive_calls((core / "channel_copies.py").read_text())
    assert ("archive_refusal", "space_archive_refusal") in pure
    lifecycle = _archive_calls((core / "agent_lifecycle.py").read_text())
    callers = {owner for owner, name in lifecycle if name == "_forget_archived_agent"}
    assert callers == {"archive_agent_and_cleanup"}
    sweep_callers = [
        path
        for base in (ROOT / "packages/core/daimon", ROOT / "packages/adapters")
        for path in base.rglob("*.py")
        if path != core / "defaults/sweep.py"
        and "tests" not in path.parts
        and any(
            isinstance(node, ast.Call)
            and isinstance(node.func, ast.Name)
            and node.func.id == "sweep_removed_agents"
            for node in ast.walk(ast.parse(path.read_text()))
        )
    ]
    assert not sweep_callers, "a product sweep would need the live Space guard"
    assert not _guarded_archive(
        _archive_calls("async def bad():\n    await archive_agent(client, id)\n"),
        "bad",
        "archive_agent",
    )
    assert _archive_import_aliases(
        "from daimon.core.mux_compat import archive_agent as hidden"
    ) == {"hidden"}
    assert _archive_calls("def cleanup():\n    partial(archive_agent, client, id)\n") == {
        ("cleanup", "partial:archive_agent"): [2]
    }
    assert _archive_calls("async def cleanup():\n    await backend.agents.archive(id)\n") == {
        ("cleanup", "agents.archive"): [2]
    }


# Every product caller of the two guarded archive functions has an outward
# refusal path. The two testing helpers are not person-facing surfaces.
ARCHIVE_ENTRIES = {
    ("packages/core/daimon/core/agent_admin.py", "archive", "archive_agent_and_cleanup"): (
        "web agent editor",
        "AgentEditError becomes HTTP 409 for a Space and 503 for unavailable policy.",
    ),
    (
        "packages/adapters/cli/daimon/adapters/cli/commands/agents.py",
        "agents_archive",
        "archive_agent_and_cleanup",
    ): ("CLI", "run_cli prints each DaimonError and exits 1."),
    (
        "packages/adapters/mcp/daimon/adapters/mcp/tools/agents.py",
        "_archive_agent_impl",
        "archive_agent_and_cleanup",
    ): ("agent tool", "ToolError carries the Space sentence or policy refusal."),
    (
        "packages/adapters/slack/daimon/adapters/slack/agent_setup/write.py",
        "delete_agent",
        "archive_agent_and_cleanup",
    ): (
        "dormant Slack write helper",
        "No product caller; if used, the three DaimonErrors reach Slack's error-card renderer.",
    ),
    (
        "packages/core/daimon/core/channel_settings.py",
        "retire_channel_copy",
        "archive_channel_copy",
    ): (
        "web channel editor",
        "channel_refusals gives HTTP 422 for a Space and 503 for unavailable policy.",
    ),
    (
        "packages/adapters/mcp/daimon/adapters/mcp/tools/channel_copies.py",
        "_archive_channel_copy_impl",
        "archive_channel_copy",
    ): ("channel-copy tool", "ToolError carries the Space sentence or policy refusal."),
    (
        "packages/testing/daimon/testing/anthropic_admin.py",
        "_archive_fork",
        "archive_channel_copy",
    ): ("test cleanup", "Retires a disposable fork; no person-facing surface."),
    (
        "packages/testing/daimon/testing/admin_resources.py",
        "_archive",
        "archive_channel_copy",
    ): ("test cleanup", "Retires a disposable resource; no person-facing surface."),
}


def test_every_archive_entry_has_a_refusal_boundary() -> None:
    found = {
        (path.relative_to(ROOT).as_posix(), owner, action)
        for path in (ROOT / "packages").rglob("*.py")
        if "tests" not in path.parts
        for (owner, action) in _archive_calls(path.read_text())
        if action
        in {
            "archive_agent_and_cleanup",
            "archive_channel_copy",
            "partial:archive_agent_and_cleanup",
            "partial:archive_channel_copy",
        }
    }
    assert found == ARCHIVE_ENTRIES.keys(), (
        f"unclassified archive entries: {found - ARCHIVE_ENTRIES.keys()}; "
        f"gone: {ARCHIVE_ENTRIES.keys() - found}"
    )
    assert all(surface and reason for surface, reason in ARCHIVE_ENTRIES.values())
    assert _archive_calls(
        "def missed():\n    partial(archive_channel_copy, client, sessions)\n"
    ) == {("missed", "partial:archive_channel_copy"): [2]}
    assert _archive_calls(
        "async def missed():\n    await service.archive_agent_and_cleanup()\n"
    ) == {("missed", "archive_agent_and_cleanup"): [2]}
    assert (
        "except (AccessPolicyUnreadable, PolicyBusyError)"
        in (ROOT / "packages/core/daimon/core/agent_admin.py").read_text()
    )
    assert (
        "except UserFacingError" in (ROOT / "packages/core/daimon/core/agent_admin.py").read_text()
    )
    for path in (
        "packages/adapters/mcp/daimon/adapters/mcp/tools/agents.py",
        "packages/adapters/mcp/daimon/adapters/mcp/tools/channel_copies.py",
    ):
        source = (ROOT / path).read_text()
        assert "except AccessPolicyUnreadable" in source
        assert "except PolicyBusyError" in source
        assert "ToolError" in source
    assert (
        "except UserFacingError"
        in (ROOT / "packages/adapters/mcp/daimon/adapters/mcp/tools/agents.py").read_text()
    )
    assert (
        "except ChannelCopyArchiveRefused"
        in (ROOT / "packages/adapters/mcp/daimon/adapters/mcp/tools/channel_copies.py").read_text()
    )
    assert (
        "with channel_refusals():\n            await retire_channel_copy("
        in (ROOT / "packages/adapters/web/daimon/adapters/web/channel_settings.py").read_text()
    )
    web_channels = (ROOT / "packages/adapters/web/daimon/adapters/web/channels.py").read_text()
    assert "except PolicyBusyError" in web_channels
    assert "except AccessPolicyUnreadable" in web_channels
    assert "except DaimonError" in web_channels
    assert (
        "run_cli(_with_defaults(), console=console)"
        in (ROOT / "packages/adapters/cli/daimon/adapters/cli/commands/agents.py").read_text()
    )
    assert (
        "except DaimonError"
        in (ROOT / "packages/adapters/cli/daimon/adapters/cli/errors.py").read_text()
    )
    slack = ROOT / "packages/adapters/slack/daimon/adapters/slack"
    assert not any(
        "delete_agent(" in path.read_text()
        for path in slack.rglob("*.py")
        if path.name != "write.py"
    ), "the dormant Slack delete helper gained a product caller without a surface check"
    slack_errors = (slack / "errors.py").read_text()
    assert "isinstance(exc, UserFacingError)" in slack_errors
    assert "isinstance(exc, (PolicyBusyError, FenceUnavailable))" in slack_errors


def test_spaces_apply_reads_the_catalog_only_under_agent_then_policy_locks() -> None:
    source = ROOT / "packages/adapters/cli/daimon/adapters/cli/commands/spaces.py"
    apply = next(
        node
        for node in ast.walk(ast.parse(source.read_text()))
        if isinstance(node, ast.AsyncFunctionDef) and node.name == "spaces_apply"
    )
    order = (
        "lock_agent_names",
        "lock_policy_writes_exclusive_retrying",
        "list_agents_by_tenant",
        "_plan",
        "set_access_policy",
    )
    lines = {
        name: [
            node.lineno
            for node in ast.walk(apply)
            if isinstance(node, ast.Call)
            and isinstance(node.func, ast.Name)
            and node.func.id == name
        ]
        for name in order
    }
    assert all(len(lines[name]) == 1 for name in order), lines
    assert [lines[name][0] for name in order] == sorted(lines[name][0] for name in order)


def test_replacement_notice_uses_admissions_ownership_decision() -> None:
    source = ROOT / "packages/core/daimon/core/turn/prepare.py"
    tree = ast.parse(source.read_text())
    notice = next(
        node
        for node in ast.walk(tree)
        if isinstance(node, ast.AsyncFunctionDef) and node.name == "record_changed_answer_notices"
    )
    assert any(
        isinstance(node, ast.Attribute)
        and isinstance(node.value, ast.Name)
        and node.value.id == "admission"
        and node.attr == "model_fell_back"
        for node in ast.walk(notice)
    )
    assert not any(
        isinstance(node, ast.Call)
        and isinstance(node.func, ast.Name)
        and node.func.id == "get_thread_choice"
        for node in ast.walk(tree)
    ), "preparation must use admission's owned-pick decision"


def _name_value(node: ast.AST) -> bool:
    return any(
        isinstance(part, ast.Attribute)
        and part.attr in {"agent_name", "responder_name", "dm_agent_name"}
        or isinstance(part, ast.Attribute)
        and part.attr == "agent"
        and isinstance(part.value, ast.Name)
        and part.value.id == "space"
        or isinstance(part, ast.Name)
        and part.id in {"agent_name", "responder_name", "dm_agent_name"}
        for part in ast.walk(node)
    )


def _raw_name_comparisons(source: str) -> list[str]:
    found: list[str] = []
    for node in ast.walk(ast.parse(source)):
        if not isinstance(node, ast.Compare) or not any(
            isinstance(op, (ast.Eq, ast.NotEq, ast.In, ast.NotIn)) for op in node.ops
        ):
            continue
        operands = (node.left, *node.comparators)
        if not any(_name_value(part) for part in operands):
            continue
        if any(isinstance(part, ast.Constant) and part.value is None for part in operands):
            continue
        if any(
            isinstance(call, ast.Call)
            and isinstance(call.func, ast.Name)
            and call.func.id in {"same_configured_agent", "catalog_agent_spelling"}
            for call in ast.walk(node)
        ):
            continue
        found.append(ast.get_source_segment(source, node) or "")
    return found


def _raw_name_lookups(source: str) -> list[str]:
    found: list[str] = []
    for node in ast.walk(ast.parse(source)):
        if (
            isinstance(node, ast.Call)
            and isinstance(node.func, ast.Attribute)
            and node.func.attr == "get"
        ):
            if not node.args or not (
                _name_value(node.args[0])
                or isinstance(node.func.value, ast.Attribute)
                and node.func.value.attr == "agent_rules"
            ):
                continue
        elif isinstance(node, ast.Subscript):
            if not (
                _name_value(node.slice)
                or isinstance(node.value, ast.Attribute)
                and node.value.attr == "agent_rules"
            ):
                continue
        else:
            continue
        expression = ast.get_source_segment(source, node) or ""
        if (
            "agent_rules" in expression
            or expression.startswith("agents.get")
            or expression.startswith("index.get")
        ):
            found.append(expression)
    return found


def test_configured_name_comparisons_have_one_rule() -> None:
    discovered = {
        path.relative_to(ROOT).as_posix()
        for base in (
            ROOT / "packages/core/daimon/core",
            ROOT / "packages/adapters/cli/daimon/adapters/cli/commands",
        )
        for path in base.rglob("*.py")
        if path.name != "agent_names.py"
        and any(
            token in path.read_text()
            for token in ("space.agent", "same_configured_agent", "catalog_agent_spelling")
        )
    }
    assert discovered <= set(NAME_READERS), sorted(discovered - set(NAME_READERS))
    unreviewed = {
        (path, expression)
        for path in NAME_READERS
        for expression in _raw_name_comparisons((ROOT / path).read_text())
        if not any(
            path == allowed_path and expression.startswith(allowed)
            for allowed_path, allowed in NAME_EXCEPTIONS
        )
    }
    assert not unreviewed, sorted(unreviewed)
    assert _raw_name_comparisons("def bad(agent_name, other): return agent_name == other")
    assert not _raw_name_comparisons(
        "def good(agent_name, other): return same_configured_agent(agent_name, other)"
    )
    unreviewed_lookups = {
        (path, expression)
        for path in NAME_READERS
        for expression in _raw_name_lookups((ROOT / path).read_text())
        if not any(
            path == allowed_path and expression.startswith(allowed)
            for allowed_path, allowed in LOOKUP_EXCEPTIONS
        )
    }
    assert not unreviewed_lookups, sorted(unreviewed_lookups)
    assert _raw_name_lookups(
        "def bad(policy, agent_name): return policy.agent_rules.get(agent_name)"
    )


RECORDED_IDS = {
    ("thread_model_settings", "agent_id"),
    ("thread_agent_bindings", "responder_ma_agent_id"),
    ("pending_carry_overs", "agent_id"),
    ("thread_sessions", "ma_agent_id"),
}


def test_recorded_responder_and_model_owner_are_read_by_id() -> None:
    columns = {
        (table.name, column.name)
        for table in Base.metadata.tables.values()
        for column in table.columns
    }
    assert columns >= RECORDED_IDS
    preview = (
        ROOT / "packages/adapters/cli/daimon/adapters/cli/commands/who_answers.py"
    ).read_text()
    tree = ast.parse(preview)
    existing = next(
        node
        for node in ast.walk(tree)
        if isinstance(node, ast.AsyncFunctionDef) and node.name == "inspect_answer"
    )
    attributes = {node.attr for node in ast.walk(existing) if isinstance(node, ast.Attribute)}
    assert "responder_ma_agent_id" in attributes
    assert "responder_name" not in attributes, "a saved private binding selects by id"
    store = (ROOT / "packages/core/daimon/core/stores/thread_models.py").read_text()
    assert "if agent_id is None:" in store
    assert 'raise ValueError("a new conversation model pick needs its answering agent id")' in store
    assert 'changes["agent_id"] = None' not in store
    assert "agent_id=None" not in store
    assert ("thread_model_settings", "agent_id") in REKEYED
    assert ("thread_model_settings", "agent_id") not in KEPT


OFFER_CALLS = {
    "packages/adapters/discord/daimon/adapters/discord/bot.py": 1,
    "packages/adapters/discord/daimon/adapters/discord/commands/direct_messages.py": 1,
    "packages/adapters/slack/daimon/adapters/slack/app.py": 1,
    "packages/adapters/slack/daimon/adapters/slack/direct_messages.py": 1,
    "packages/adapters/teams/daimon/adapters/teams/app.py": 2,
}

# The PR's agent-reference table is rendered from these checked source anchors.
# Each row is a kind, source, source marker, and why that value is used.
REFERENCE_ROWS = (
    (
        1,
        "packages/core/daimon/core/agent_names.py",
        "def same_configured_agent",
        "One normalized comparison for configured names.",
    ),
    (
        1,
        "packages/core/daimon/core/agent_names.py",
        "def catalog_agent_spelling",
        "A configured name resolves to one catalog spelling.",
    ),
    (
        1,
        "packages/core/daimon/core/who_answers.py",
        "agents.get(key",
        "Space names are grouped by normalized key; unmatched spellings have a stable order.",
    ),
    (
        1,
        "packages/core/daimon/core/stores/answering.py",
        "def setup_from_rows",
        "Stored place and Space names choose an answer.",
    ),
    (
        1,
        "packages/core/daimon/core/answering_map.py",
        "agent_name=space.agent,",
        "The answer map carries the Space's configured name.",
    ),
    (
        1,
        "packages/core/daimon/core/turn/prepare.py",
        "same_configured_agent(room_config",
        "A Space answer shares a room slot only for the same configured agent.",
    ),
    (
        1,
        "packages/core/daimon/core/turn/admission.py",
        "config.agent_name == source.name",
        "The authorization gate keeps its resolved target comparison separate from answer routing.",
    ),
    (
        1,
        "packages/core/daimon/core/channel_rules.py",
        "policy.agent_rules.get(agent_name",
        "Policy edits use the exact key shown to the operator; they do not choose a turn's answer.",
    ),
    (
        1,
        "packages/core/daimon/core/access_policy.py",
        "policy.agent_rules.get(name)",
        "The authorization gate keeps its exact stored policy-key lookup.",
    ),
    (
        1,
        "packages/core/daimon/core/permissions.py",
        "policy.agent_rules[name]",
        "Agent permissions retain the authorization policy's exact key.",
    ),
    (
        1,
        "packages/core/daimon/core/agent_view.py",
        "policy.agent_rules.get(name)",
        "The agent detail view reads the exact authorization rule key.",
    ),
    (
        1,
        "packages/core/daimon/core/dm_settings.py",
        "(agent, locked) != (before.agent_name",
        "A direct-message policy edit compares full stored values before writing.",
    ),
    (
        1,
        "packages/core/daimon/core/channel_settings.py",
        "prior != agent_name",
        "A place-setting edit compares full stored values before writing.",
    ),
    (
        1,
        "packages/core/daimon/core/personal_access.py",
        "(config.agent_name, config.agent_name_tier) !=",
        "A prepared snapshot checks exact stored fields for invalidation.",
    ),
    (
        1,
        "packages/core/daimon/core/scope.py",
        "same_configured_agent(row.agent_name",
        "Reachability treats configured case and width variants as one agent.",
    ),
    (
        1,
        "packages/core/daimon/core/agent_lifecycle.py",
        "space_archive_refusal(policy",
        "Agent archive checks the shared Space refusal before the provider write.",
    ),
    (
        1,
        "packages/core/daimon/core/agent_space_references.py",
        "same_configured_agent(space.agent",
        "One core reader finds stored Spaces naming the agent under any spelling.",
    ),
    (
        1,
        "packages/core/daimon/core/channel_copies.py",
        "space_archive_refusal(policy",
        "Channel-copy archive uses the same Space refusal before the provider write.",
    ),
    (
        1,
        "packages/core/daimon/core/stores/agent_rename.py",
        "_POLICY_AGENT_VALUE_PATHS",
        "Rename moves Space agent names and counts them in preview.",
    ),
    (
        1,
        "packages/adapters/cli/daimon/adapters/cli/commands/spaces.py",
        "catalog_agent_spelling(configured",
        "Applying Spaces stores the catalog agent's spelling.",
    ),
    (
        1,
        "packages/adapters/cli/daimon/adapters/cli/commands/spaces.py",
        "same_configured_agent(old.agent",
        "Space access changes compare names in one form.",
    ),
    (
        2,
        "packages/core/daimon/core/_models.py",
        "class ThreadModelSetting",
        "A saved model pick records its owner's id.",
    ),
    (
        2,
        "packages/core/daimon/core/stores/thread_models.py",
        "async def set_thread_model",
        "A new model pick requires an agent id; deletion keeps that id.",
    ),
    (
        2,
        "packages/core/daimon/core/stores/agent_rekey.py",
        '("thread_model_settings", "agent_id")',
        "Conversion moves the saved model owner's id.",
    ),
    (
        2,
        "packages/adapters/cli/daimon/adapters/cli/commands/who_answers.py",
        "binding.responder_ma_agent_id",
        "An existing private conversation selects its saved responder by id.",
    ),
    (
        2,
        "packages/core/daimon/core/turn/binding_origin.py",
        "binding_origin",
        "A binding's responder origin is read by profile.",
    ),
    (
        2,
        "packages/core/daimon/core/turn/continuity_decision.py",
        "may_carry",
        "Carry-over compares recorded responder ids.",
    ),
    (
        2,
        "packages/core/daimon/core/turn/carry_over.py",
        "released_origin.agent",
        "A predecessor's recorded responder controls carried work.",
    ),
    (
        2,
        "packages/core/daimon/core/turn/openai_host.py",
        '"answers": current.agent.id',
        "A hosted binding records the responder id at creation.",
    ),
    (
        2,
        "packages/core/daimon/core/turn/gemini_prepare.py",
        '"answers": admission.agent.id',
        "A hosted binding records the responder id at creation.",
    ),
    (
        2,
        "packages/core/daimon/core/turn/selfhosted_host.py",
        "await binding_origin(",
        "Self-hosted preparation reads a binding's recorded responder.",
    ),
    (
        2,
        "packages/core/daimon/core/stores/selfhosted_answering.py",
        'ANSWERS_REF = "answers"',
        "Self-hosted binding references hold the responder id.",
    ),
    (
        2,
        "packages/core/daimon/core/stores/thread_sessions.py",
        "row.ma_agent_id is None",
        "The first provider's session row is its recorded responder.",
    ),
    (
        2,
        "packages/core/daimon/core/shared_threads.py",
        "source = await binding_origin",
        "A shared slot reads its predecessor's recorded responder.",
    ),
    (
        2,
        "packages/core/daimon/core/session_preparation.py",
        "may_carry(source",
        "Session replacement checks the origin id before carrying work.",
    ),
    (
        2,
        "packages/core/daimon/core/turn/replace_binding.py",
        "source = await binding_origin",
        "Binding replacement reads the predecessor's recorded responder.",
    ),
    (
        2,
        "packages/core/daimon/core/turn/run.py",
        "clean_start = not may_carry",
        "Recovery and adoption compare concrete responder ids.",
    ),
    (
        2,
        "packages/core/daimon/core/turn/prepare.py",
        "admission.config.responder_ma_agent_id == admission.agent.id",
        "A prepared turn checks a recorded responder id.",
    ),
    (
        2,
        "packages/core/daimon/core/session_compat.py",
        '"agent_identity"',
        "Compatibility names a responder change after the id decision.",
    ),
    (
        2,
        "packages/core/daimon/core/stores/pending_carry_overs.py",
        "agent_id",
        "Pending framing records the responder id.",
    ),
    (
        3,
        "packages/core/daimon/core/stores/answering.py",
        "async def current_answer_name",
        "Queued steering reads the current configured answer.",
    ),
    (
        3,
        "packages/core/daimon/core/turn/thread_queue.py",
        "def set_responder",
        "A running reply records its configured name.",
    ),
    (
        3,
        "packages/core/daimon/core/dm_debounce.py",
        "async def offer_for_answer",
        "A missing running identity cannot steer.",
    ),
    (
        3,
        "packages/adapters/discord/daimon/adapters/discord/bot.py",
        "self._processing.offer_for_answer",
        "Discord room ingress supplies a current answer lookup.",
    ),
    (
        3,
        "packages/adapters/discord/daimon/adapters/discord/commands/direct_messages.py",
        "burst.offer_for_answer",
        "Discord private ingress supplies a current answer lookup.",
    ),
    (
        3,
        "packages/adapters/slack/daimon/adapters/slack/app.py",
        "self._processing.offer_for_answer",
        "Slack room ingress supplies a current answer lookup.",
    ),
    (
        3,
        "packages/adapters/slack/daimon/adapters/slack/direct_messages.py",
        "burst.answer_identity = DmAnswerIdentity",
        "Slack private replies record the admitted answer name.",
    ),
    (
        3,
        "packages/adapters/slack/daimon/adapters/slack/direct_messages.py",
        "joined.offer_for_answer",
        "Slack private ingress supplies a current answer lookup.",
    ),
    (
        3,
        "packages/adapters/teams/daimon/adapters/teams/app.py",
        "self._processing.offer_for_answer",
        "Teams ingress supplies a current answer lookup.",
    ),
)


def reference_table() -> str:
    lines = ["| Kind | Stored or compared at | Meaning |", "| --- | --- | --- |"]
    covered: set[tuple[int, str, int]] = set()
    for kind, path, marker, meaning in REFERENCE_ROWS:
        source = (ROOT / path).read_text()
        assert marker in source, (path, marker)
        line = source[: source.index(marker)].count("\n") + 1
        covered.add((kind, path, line))
        lines.append(f"| {kind} | `{path}:{line}` | {meaning} |")
    # Discover every shared name comparison and platform offer, including calls
    # added after the prose rows were written. The PR table is rendered from this
    # function, so a new source site receives a row without a second hand list.
    for kind, paths, function_names, meaning in (
        (
            1,
            NAME_READERS,
            {"same_configured_agent", "catalog_agent_spelling"},
            "Configured names use the shared comparison or catalog lookup.",
        ),
        (3, tuple(OFFER_CALLS), {"offer_for_answer"}, "Ingress checks the running answer name."),
    ):
        for path in paths:
            for node in ast.walk(ast.parse((ROOT / path).read_text())):
                if not isinstance(node, ast.Call):
                    continue
                name = (
                    node.func.id
                    if isinstance(node.func, ast.Name)
                    else (node.func.attr if isinstance(node.func, ast.Attribute) else None)
                )
                key = (kind, path, node.lineno)
                if name in function_names and key not in covered:
                    covered.add(key)
                    lines.append(f"| {kind} | `{path}:{node.lineno}` | {meaning} |")
    return "\n".join(lines)


def test_reference_table_covers_every_scanned_site() -> None:
    present = {(kind, path) for kind, path, _marker, _meaning in REFERENCE_ROWS}
    assert {(1, path) for path in NAME_READERS} <= present
    assert {(3, path) for path in OFFER_CALLS} <= present
    assert {
        (2, path)
        for path in (
            "packages/core/daimon/core/_models.py",
            "packages/core/daimon/core/stores/thread_models.py",
            "packages/core/daimon/core/stores/agent_rekey.py",
            "packages/adapters/cli/daimon/adapters/cli/commands/who_answers.py",
        )
    } <= present
    assert len(reference_table().splitlines()) >= len(REFERENCE_ROWS) + 2


def test_every_chat_offer_supplies_the_configured_answer_lookup() -> None:
    for path, count in OFFER_CALLS.items():
        source = (ROOT / path).read_text()
        calls = [
            node
            for node in ast.walk(ast.parse(source))
            if isinstance(node, ast.Call)
            and isinstance(node.func, ast.Attribute)
            and node.func.attr == "offer_for_answer"
        ]
        assert len(calls) == count, (path, len(calls))
        for call in calls:
            assert any(word.arg == "answer" for word in call.keywords) or len(call.args) >= 3, (
                path,
                call.lineno,
            )
    slack = (ROOT / "packages/adapters/slack/daimon/adapters/slack/direct_messages.py").read_text()
    assert "burst.answer_identity = DmAnswerIdentity(" in slack
    assert "on_agent=on_agent" in slack
