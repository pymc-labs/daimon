"""Archive decisions and their refusal boundaries across packages."""

from __future__ import annotations

import ast
from pathlib import Path

ROOT = Path(__file__).parents[2]


# Every product request reaches mux_compat.archive_agent. Only tenant removal
# passes deleting_tenant, including the guarded wipe of a disposable workspace.
ARCHIVE_CALLERS = {
    ("agent_lifecycle.py", "_discard_created", "archive_agent"): "Failed creation.",
    ("agent_lifecycle.py", "archive_agent_and_cleanup", "archive_agent"): "Agent administration.",
    ("agent_rename.py", "_archive_retired", "archive_agent"): "Retired name after rename.",
    (
        "agent_convert.py",
        "convert_agent_to_daimon",
        "archive_agent",
    ): "Converted provider resource.",
    ("agent_convert.py", "convert_agent_to_anthropic", "archive_agent"): "Converted local record.",
    ("channel_copies.py", "archive_channel_copy", "archive_agent"): "Channel-copy administration.",
    ("defaults/preflight.py", "check_model_accepted", "archive_agent"): "Fresh untagged probe.",
    (
        "defaults/reconcile_agents.py",
        "reconcile_agent",
        "archive_agent",
    ): "Duplicate defaults agent.",
    (
        "defaults/sweep.py",
        "sweep_removed_agents",
        "archive_agent",
    ): "Defaults removed from the spec.",
    ("evals/runner/turns.py", "_opened", "partial:archive_agent"): "Evaluation agent cleanup.",
    ("evals/runner/turns.py", "_own", "partial:archive_agent"): "Evaluation fork cleanup.",
    ("workspace_move_copy.py", "retire_agent", "archive_agent"): "Dropped workspace copy.",
    (
        "tenant_retirement.py",
        "deleters.agents",
        "tenant-removal:archive_agent",
    ): "Deletes the whole tenant.",
    (
        "ma.py",
        "delete_entire_workspace_for_testing",
        "tenant-removal:archive_agent",
    ): "Deletes all tenants in a workspace verified as disposable.",
}

# These two driver methods implement the provider ports. Product code must
# reach the ports through the single guard. Live test cleanup owns no routing.
_PORT_WRITES = {
    ("packages/core/daimon/core/mux_compat.py", "archive_agent.commit", "agents.archive"),
    ("packages/mux/mux/drivers/anthropic/resources/agents.py", "archive", "agents.archive"),
    (
        "packages/mux/mux/drivers/anthropic/resources/workspace_copy.py",
        "archive_agent",
        "agents.archive",
    ),
}

_ARCHIVE_PRIMITIVES = {
    "archive_agent",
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
        "require_agent_unclaimed_by_spaces",
    }
)


def _archive_calls(
    source: str, *, supplied_policy: list[int] | None = None
) -> dict[tuple[str, str], list[int]]:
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
            self.ports: set[str] = set()

        def _function(self, node: ast.FunctionDef | ast.AsyncFunctionDef) -> None:
            self.functions.append(node.name)
            previous, self.self_hosted = self.self_hosted, self.self_hosted.copy()
            previous_ports, self.ports = self.ports, self.ports.copy()
            self.generic_visit(node)
            self.ports = previous_ports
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
                        if receiver.id in self.ports:
                            return "agents.archive"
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
                    if isinstance(alias, ast.Name) and self._name(value) == "agents":
                        self.ports.add(alias.id)
                    if self._name(value) in _ARCHIVE_PRIMITIVES | _ARCHIVE_ENTRIES:
                        self._record(f"alias:{self._name(value)}", node.lineno)
            self.generic_visit(node)

        def visit_Call(self, node: ast.Call) -> None:
            name = self._name(node.func)
            partial = name == "partial" and bool(node.args)
            target = self._name(node.args[0]) if partial else name
            if target == "archive_agent" and supplied_policy is not None:
                options = {
                    "scope",
                    "deleting_tenant",
                    "wait_for_names",
                    "created_name",
                    "reference_name",
                    "validate",
                    "key",
                    "dry_run",
                    "around",
                    "discard_native",
                }
                if (
                    len(node.args) > 2 + int(partial)
                    or any(keyword.arg not in options for keyword in node.keywords)
                    or any(isinstance(arg, ast.Starred) for arg in node.args)
                ):
                    supplied_policy.append(node.lineno)
            if name in _ARCHIVE_NAMES:
                flag = any(kw.arg in ("deleting_tenant", None) for kw in node.keywords)
                self._record(
                    f"tenant-removal:{name}" if name == "archive_agent" and flag else name,
                    node.lineno,
                )
            if name == "partial" and node.args:
                target = self._name(node.args[0])
                if target in _ARCHIVE_NAMES:
                    flag = any(kw.arg in ("deleting_tenant", None) for kw in node.keywords)
                    kind = "tenant-removal:partial" if flag else "partial"
                    self._record(f"{kind}:{target}", node.lineno)
            self.generic_visit(node)

    Walker().visit(tree)
    return found


def _archive_reference(name: str) -> str:
    return name.rsplit(":", 1)[-1]


def _archive_import_aliases(source: str) -> set[str]:
    return {
        imported.asname
        for node in ast.walk(ast.parse(source))
        if isinstance(node, (ast.ImportFrom, ast.Import))
        for imported in node.names
        if imported.asname is not None
        and imported.name.split(".")[-1] in _ARCHIVE_NAMES | {"agent_admin", "SelfHostedAgents"}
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


def _unexpected_provider_writes(source: str, *, path: str) -> set[tuple[str, str, str]]:
    return (
        {
            (path, owner, primitive)
            for owner, primitive in _archive_calls(source)
            if _archive_reference(primitive) in {"agents.archive", "SelfHostedAgents.archive"}
        }
        - _PORT_WRITES
        - _TEST_PROVIDER_CLEANUP.keys()
    )


def test_only_the_shared_archive_boundary_calls_the_provider() -> None:
    core = ROOT / "packages/core/daimon/core"
    callers: set[tuple[str, str, str]] = set()
    bypasses: set[tuple[str, str, str]] = set()
    for path in (ROOT / "packages").rglob("*.py"):
        if "tests" in path.parts:
            continue
        source = path.read_text()
        if not any(token in source for token in ("archive", "SelfHostedAgents")):
            continue
        assert not _archive_import_aliases(source), path
        supplied_policy: list[int] = []
        archive_calls = _archive_calls(source, supplied_policy=supplied_policy)
        assert not supplied_policy, (
            f"archive callers supply their own policy source in {path}:{supplied_policy}"
        )
        bypasses.update(_unexpected_provider_writes(source, path=path.relative_to(ROOT).as_posix()))
        callers.update(
            (
                path.relative_to(core).as_posix()
                if path.is_relative_to(core)
                else path.relative_to(ROOT).as_posix(),
                owner,
                action,
            )
            for owner, action in archive_calls
            if _archive_reference(action) == "archive_agent"
        )
    assert bypasses == set()
    assert callers == ARCHIVE_CALLERS.keys(), (
        callers - ARCHIVE_CALLERS.keys(),
        ARCHIVE_CALLERS.keys() - callers,
    )


def test_archive_scan_rejects_an_alias_a_helper_and_another_caller() -> None:
    path = "agent_tasks.py"
    assert _unexpected_provider_writes(
        "async def cleanup():\n    port = backend.agents\n    retire = port.archive\n    await retire(scope, ref)",
        path=path,
    ) == {(path, "cleanup", "alias:agents.archive")}
    assert _unexpected_provider_writes(
        "def helper():\n    return partial(backend.agents.archive, scope, ref)",
        path=path,
    ) == {(path, "helper", "partial:agents.archive")}
    assert _unexpected_provider_writes(
        "async def another():\n    await SelfHostedAgents(sessions).archive(scope, ref)",
        path=path,
    ) == {(path, "another", "SelfHostedAgents.archive")}
    assert _archive_calls(
        "def helper(): return partial(mux.archive_agent, client, id, deleting_tenant=True)"
    ) == {("helper", "tenant-removal:partial:archive_agent"): [1]}
    assert _archive_import_aliases(
        "from daimon.core.mux_compat import archive_agent as retire"
    ) == {"retire"}
    for source in (
        "def helper(): return partial(mux.archive_agent, client, id, session=tx)",
        "async def other(): await archive_agent(client, id, scope=scope, records=store)",
        "async def other(): await archive_agent(client, id, scope=scope, **policy_source)",
    ):
        supplied_policy: list[int] = []
        _archive_calls(source, supplied_policy=supplied_policy)
        assert supplied_policy == [1]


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


def test_archive_checks_policy_at_the_provider_boundary() -> None:
    source = (ROOT / "packages/core/daimon/core/mux_compat.py").read_text()
    archive = next(
        node
        for node in ast.parse(source).body
        if isinstance(node, ast.AsyncFunctionDef) and node.name == "archive_agent"
    )
    owned = next(
        node
        for node in ast.walk(archive)
        if isinstance(node, ast.AsyncWith)
        and any(ast.unparse(item.context_expr) == "archive_database()" for item in node.items)
    )
    assert any(ast.unparse(item.context_expr) == "factory.begin()" for item in owned.items)

    def awaits(node: ast.AST) -> list[tuple[int, str]]:
        return sorted(
            (call.lineno, ast.unparse(call.value.func))
            for call in ast.walk(node)
            if isinstance(call, ast.Await) and isinstance(call.value, ast.Call)
        )

    check = next(
        node
        for node in owned.body
        if isinstance(node, ast.AsyncFunctionDef) and node.name == "check"
    )
    assert [name for _, name in awaits(check)] == [
        "find",
        "validate",
        "require_agent_unclaimed_by_spaces",
    ]
    assert [name for _, name in awaits(owned)] == [
        "find",
        "lock_agent_names",
        "lock_policy_writes_exclusive_retrying",
        "find",
        "validate",
        "require_agent_unclaimed_by_spaces",
        "check",
        "commit",
        "check",
        "commit",
    ]
