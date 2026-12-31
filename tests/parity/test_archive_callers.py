"""Archive decisions and their refusal boundaries across packages."""

from __future__ import annotations

import ast
from pathlib import Path

ROOT = Path(__file__).parents[2]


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
    ("agent_convert.py", "convert_agent_to_anthropic", "SelfHostedAgents.archive"): (
        "conversion",
        "Retires the old self-hosted resource after conversion.",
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


_ARCHIVE_PRIMITIVES = {
    "archive_agent",
    "without_agent_rules",
    "agents.archive",
    "SelfHostedAgents.archive",
}
_ARCHIVE_ENTRIES = {
    "archive_agent_and_cleanup",
    "archive_channel_copy",
    "agent_admin.archive",
    "retire_channel_copy",
    "delete_agent",
}
_ARCHIVE_NAMES = (
    _ARCHIVE_PRIMITIVES
    | _ARCHIVE_ENTRIES
    | {
        "space_archive_refusal",
        "archive_refusal",
        "_forget_archived_agent",
        "own_agent_names",
        "archive_names_are_locked",
    }
)


def _archive_calls(source: str) -> dict[tuple[str, str], list[int]]:
    found: dict[tuple[str, str], list[int]] = {}
    tree = ast.parse(source)
    admin_imports = {
        name.asname or name.name
        for node in ast.walk(tree)
        if isinstance(node, ast.ImportFrom) and node.module == "daimon.core.agent_admin"
        for name in node.names
        if name.name == "archive"
    }

    class Walker(ast.NodeVisitor):
        def __init__(self) -> None:
            self.functions: list[str] = []
            self.self_hosted: set[str] = set()

        def _function(self, node: ast.FunctionDef | ast.AsyncFunctionDef) -> None:
            self.functions.append(node.name)
            previous, self.self_hosted = self.self_hosted, self.self_hosted.copy()
            self.generic_visit(node)
            self.self_hosted = previous
            self.functions.pop()

        def visit_FunctionDef(self, node: ast.FunctionDef) -> None:
            self._function(node)

        def visit_AsyncFunctionDef(self, node: ast.AsyncFunctionDef) -> None:
            self._function(node)

        def _name(self, node: ast.expr) -> str:
            if isinstance(node, ast.Name):
                return "agent_admin.archive" if node.id in admin_imports else node.id
            if isinstance(node, ast.Attribute):
                receiver = node.value
                if node.attr == "archive":
                    if isinstance(receiver, ast.Attribute):
                        return f"{receiver.attr}.archive"
                    if isinstance(receiver, ast.Name):
                        if receiver.id in self.self_hosted:
                            return "SelfHostedAgents.archive"
                        return f"{receiver.id}.archive"
                    if (
                        isinstance(receiver, ast.Call)
                        and self._name(receiver.func) == "SelfHostedAgents"
                    ):
                        return "SelfHostedAgents.archive"
                return node.attr
            return ""

        def _record(self, name: str, line: int) -> None:
            found.setdefault((".".join(self.functions), name), []).append(line)

        def visit_Assign(self, node: ast.Assign) -> None:
            for target in node.targets:
                pairs = (
                    zip(target.elts, node.value.elts, strict=False)
                    if isinstance(target, (ast.Tuple, ast.List))
                    and isinstance(node.value, (ast.Tuple, ast.List))
                    else ((target, node.value),)
                )
                for alias, value in pairs:
                    if (
                        isinstance(alias, ast.Name)
                        and isinstance(value, ast.Call)
                        and self._name(value.func) == "SelfHostedAgents"
                    ):
                        self.self_hosted.add(alias.id)
                    if self._name(value) in _ARCHIVE_PRIMITIVES | _ARCHIVE_ENTRIES:
                        self._record(f"alias:{self._name(value)}", node.lineno)
            self.generic_visit(node)

        def visit_Call(self, node: ast.Call) -> None:
            name = self._name(node.func)
            if name in _ARCHIVE_NAMES:
                self._record(name, node.lineno)
            if name == "partial" and node.args:
                target = self._name(node.args[0])
                if target in _ARCHIVE_NAMES:
                    self._record(f"partial:{target}", node.lineno)
            self.generic_visit(node)

    Walker().visit(tree)
    return found


def _archive_reference(name: str) -> str:
    return name.rsplit(":", 1)[-1]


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
        if imported.asname is not None
        and imported.name in _ARCHIVE_NAMES | {"agent_admin", "SelfHostedAgents"}
    }


_TEST_PROVIDER_CLEANUP = {
    (
        "packages/testing/daimon/testing/anthropic_live_cases.py",
        "f2_default.retire",
        "agents.archive",
    ): "Retires the agent created by the live default test.",
    (
        "packages/testing/daimon/testing/anthropic_live.py",
        "run_live.orphan_cleanup",
        "agents.archive",
    ): "Cleans orphaned live test resources.",
    (
        "packages/testing/daimon/testing/anthropic_ledger.py",
        "_remove",
        "agents.archive",
    ): "Retires test resources recorded in the cleanup ledger.",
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
        if _archive_reference(primitive) in _ARCHIVE_PRIMITIVES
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
        if _archive_reference(primitive) in _ARCHIVE_PRIMITIVES
        and (path.relative_to(ROOT).as_posix(), owner, primitive) not in _TEST_PROVIDER_CLEANUP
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
    copies = (core / "channel_copies.py").read_text()
    pure = next(
        node
        for node in ast.parse(copies).body
        if isinstance(node, ast.FunctionDef) and node.name == "archive_refusal"
    )
    assert [
        ast.unparse(node)
        for node in ast.walk(pure)
        if isinstance(node, ast.Call)
        and isinstance(node.func, ast.Name)
        and node.func.id in {"space_archive_refusal", "own_agent_names", "agent_pin_names"}
    ] == ["space_archive_refusal(policy, name=name, aliases=names)"]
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
    (
        "packages/adapters/web/daimon/adapters/web/agent_lifecycle.py",
        "agent_lifecycle_router.archive",
        "agent_admin.archive",
    ): (
        "web agent route",
        "The route maps AgentEditError to its HTTP status and message.",
    ),
    (
        "packages/adapters/web/daimon/adapters/web/channel_settings.py",
        "channel_settings_router.post_copy_retire",
        "retire_channel_copy",
    ): (
        "web channel-copy route",
        "The route runs inside channel_refusals.",
    ),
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
        if _archive_reference(action) in _ARCHIVE_ENTRIES
    }
    assert found == ARCHIVE_ENTRIES.keys(), (
        f"unclassified archive entries: {found - ARCHIVE_ENTRIES.keys()}; "
        f"gone: {ARCHIVE_ENTRIES.keys() - found}"
    )
    assert all(surface and reason for surface, reason in ARCHIVE_ENTRIES.values())
    for source, violation in (
        (
            "retire = agent_admin.archive\nasync def route(): await retire()",
            ("", "alias:agent_admin.archive"),
        ),
        (
            "def helper(): return partial(copies.archive_channel_copy, client)",
            ("helper", "partial:archive_channel_copy"),
        ),
        (
            "async def another_route(): await retire_channel_copy()",
            ("another_route", "retire_channel_copy"),
        ),
        (
            "async def cleanup(): await SelfHostedAgents(sessions).archive(scope, ref)",
            ("cleanup", "SelfHostedAgents.archive"),
        ),
    ):
        assert violation in _archive_calls(source)

    for path, owner, reads in (
        (
            "packages/core/daimon/core/agent_admin.py",
            "archive",
            {"load_admin_target", "archive_sealed_refusal", "archive_agent_and_cleanup"},
        ),
        (
            "packages/adapters/mcp/daimon/adapters/mcp/tools/agents.py",
            "_archive_agent_impl",
            {
                "resolve_setup_agent",
                "require_unsealed_agent",
                "archive_sealed_refusal",
                "archive_agent_and_cleanup",
            },
        ),
        (
            "packages/adapters/mcp/daimon/adapters/mcp/tools/channel_copies.py",
            "_archive_channel_copy_impl",
            {"archive_channel_copy"},
        ),
    ):
        tree = ast.parse((ROOT / path).read_text())
        entry = next(
            node
            for node in tree.body
            if isinstance(node, ast.AsyncFunctionDef) and node.name == owner
        )

        def covered_reads(nodes: list[ast.stmt], reads: set[str] = reads) -> set[int]:
            return {
                node.lineno
                for statement in nodes
                for node in ast.walk(statement)
                if isinstance(node, ast.Call)
                and isinstance(node.func, ast.Name)
                and node.func.id in reads
            }

        handlers = [
            node
            for node in entry.body
            if isinstance(node, ast.Try)
            and {"AccessPolicyUnreadable", "PolicyBusyError"}
            <= {
                name.id
                for handler in node.handlers
                if handler.type is not None
                for name in ast.walk(handler.type)
                if isinstance(name, ast.Name)
            }
        ]
        assert len(handlers) == 1
        assert covered_reads(entry.body) <= covered_reads(handlers[0].body), owner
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


def _has_one_archive_names_source(source: str, owner: str, decision: str, cleanup: str) -> bool:
    tree = ast.parse(source)
    entry = next(
        node for node in tree.body if isinstance(node, ast.AsyncFunctionDef) and node.name == owner
    )
    calls = [
        node
        for node in ast.walk(entry)
        if isinstance(node, ast.Call) and isinstance(node.func, ast.Name)
    ]
    name_reads = [
        node
        for node in calls
        if isinstance(node.func, ast.Name) and node.func.id == "own_agent_names"
    ]
    # One target read locks its aliases. Other records only tell us what names they keep.
    if sorted(ast.unparse(node) for node in name_reads) != [
        "own_agent_names('', other)",
        "own_agent_names(name, agent)",
    ]:
        return False
    if (
        sum(
            ast.unparse(node.value) == "tuple((alias for alias in names if alias not in used))"
            for node in ast.walk(entry)
            if isinstance(node, ast.Assign)
            and any(
                isinstance(target, ast.Name) and target.id == "remaining" for target in node.targets
            )
        )
        != 1
    ):
        return False
    checks = [
        ast.unparse(node)
        for node in calls
        if isinstance(node.func, ast.Name) and node.func.id == decision
    ]
    writes = [node for node in calls if isinstance(node.func, ast.Name) and node.func.id == cleanup]
    return (
        len(checks) == 1
        and ("aliases=remaining" in checks[0] or "names=remaining" in checks[0])
        and len(writes) == 1
        and (
            "names=remaining" in ast.unparse(writes[0])
            or ast.unparse(writes[0]) == "without_agent_rules(policy, remaining)"
        )
    )


def test_archive_refusal_and_cleanup_use_one_name_set() -> None:
    core = ROOT / "packages/core/daimon/core"
    for path, owner, decision, cleanup in (
        (
            "agent_lifecycle.py",
            "archive_agent_and_cleanup",
            "space_archive_refusal",
            "_forget_archived_agent",
        ),
        ("channel_copies.py", "archive_channel_copy", "archive_refusal", "without_agent_rules"),
    ):
        source = (core / path).read_text()
        assert _has_one_archive_names_source(source, owner, decision, cleanup), owner
        mutation = source.replace(
            "remaining = tuple(", "own_agent_names(name, live)\n        remaining = tuple(", 1
        )
        assert not _has_one_archive_names_source(mutation, owner, decision, cleanup)
