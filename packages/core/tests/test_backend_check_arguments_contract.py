"""The switch check passes stored facts to the decisions it asks."""

from __future__ import annotations

import ast
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]

DECISIONS: dict[str, tuple[str, ...]] = {
    "routine_subject": ("row",),
    "is_routine_parent_unknown": ("row",),
    "routine_fire_provider": ("session", "row", "platform", "home"),
    "routine_fire_resolution": ("session", "row", "platform", "home"),
    "admission_channel_pin": ("session", "channel", "selection_enabled"),
    "decide_turn_backend": ("session", "channel", "agent", "validate_origin", "thread"),
    "private_job_save_allowed": ("session", "row"),
    "agent_may_hold_private_job": ("session", "tenant_id", "agent_id", "agent_name"),
    "signed_pairs_for_agent": ("rt", "tenant", "agent", "session", "revisions"),
    "revision_view": ("session", "revision"),
    "provider_dm_binding_enabled": ("provider", "settings", "profile"),
    "wake_profile_supported": ("profile", "reason"),
    "watch_report_supported": ("profile",),
    "provider_pin_matches_run_agent": ("pin", "provider", "agent_id"),
    "provider_pin_allows_tools": ("pin", "provider", "agent_id", "guardrail_on"),
    "builtins_allowed": (
        "session_factory",
        "settings",
        "tenant_id",
        "platform",
        "agent_id",
        "session",
    ),
    "shell_always_on": ("profile_id",),
    "is_provider_profile": ("profile",),
    "routine_sandbox_profile": ("revision",),
    "opted_in_by_many": ("session", "rows", "platform"),
    "pinned_opt_in": ("session", "row", "platform"),
    "revision_selection": ("revision",),
    "stored_revision_selection": ("revision",),
    "require_routine_sandbox": ("profile_id", "opted_in", "refusal"),
    "require_agent_shared_thread": ("profile",),
    "plan_revision": (
        "session",
        "agent",
        "backend",
        "expected_revision",
        "operation",
        "model",
        "settings",
        "captured",
        "preview_out",
    ),
}

# These parameters are documented optional inputs that the check deliberately omits.
OMITTED: dict[str, frozenset[str]] = {
    "plan_revision": frozenset({"settings", "captured", "preview_out"}),
    "signed_pairs_for_agent": frozenset({"revisions"}),
    "decide_turn_backend": frozenset({"thread"}),
    "require_routine_sandbox": frozenset({"refusal"}),
}

# The check passes only stored values or values the live path's builders return.
BUILT_INPUTS: dict[str, frozenset[str]] = {
    # A session is supplied below; None selects the same-session read overload.
    "builtins_allowed": frozenset({"session_factory"}),
}
READ_PRODUCERS = frozenset(
    {
        "get_tenant",
        "list_routines_for_tenant",
        "find_agent_or_builtin",
        "load_backend_agent",
        "read_job_admitted_agent",
        "preview",
        "current_backend_revision",
        "plan_revision",
        "revision_selection",
        "stored_revision_selection",
        "routine_subject",
        "routine_fire_provider",
        "routine_fire_resolution",
        "admission_channel_pin",
        "decide_turn_backend",
        "channel_ref",
        "routine_scope_channel",
        "has_thread_kept_state",
        "stored_pin",
        "pinned_opt_in",
        "provider_pin_allows_tools",
        "builtins_allowed",
        "job_admission_facts",
        "read_cached_job_facts",
        "shell_always_on",
        "routine_sandbox_profile",
    }
)


def _call_name(call: ast.Call) -> str | None:
    if isinstance(call.func, ast.Name):
        return call.func.id
    return call.func.attr if isinstance(call.func, ast.Attribute) else None


def _tree(source: str, function: str | None) -> ast.AST:
    tree: ast.AST = ast.parse(source)
    if function is not None:
        matches = [
            node
            for node in ast.walk(tree)
            if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)) and node.name == function
        ]
        assert len(matches) == 1, function
        tree = matches[0]
    return tree


def _decision_calls(
    tree: ast.AST, decisions: dict[str, tuple[str, ...]]
) -> list[tuple[str, ast.Call]]:
    return [
        (name, call)
        for call in (node for node in ast.walk(tree) if isinstance(node, ast.Call))
        if (name := _call_name(call)) is not None and name in decisions
    ]


def decision_calls(
    source: str,
    *,
    decisions: dict[str, tuple[str, ...]] = DECISIONS,
    function: str | None = None,
) -> list[tuple[str, ast.Call]]:
    return _decision_calls(_tree(source, function), decisions)


def _scope(node: ast.AST, parents: dict[ast.AST, ast.AST]) -> ast.AST | None:
    cursor: ast.AST | None = node
    while cursor is not None:
        if isinstance(cursor, (ast.FunctionDef, ast.AsyncFunctionDef)):
            return cursor
        cursor = parents.get(cursor)
    return None


def _read_value(
    node: ast.expr,
    *,
    scope: ast.AST | None,
    parents: dict[ast.AST, ast.AST],
    before: int,
    seen: frozenset[str] = frozenset(),
) -> bool:
    if isinstance(node, ast.Attribute):
        return _read_value(node.value, scope=scope, parents=parents, before=before, seen=seen)
    if isinstance(node, ast.Await):
        return _read_value(node.value, scope=scope, parents=parents, before=before, seen=seen)
    if isinstance(node, ast.Call):
        if (
            _call_name(node) == "partial"
            and len(node.args) == 1
            and isinstance(node.args[0], ast.Name)
            and node.args[0].id == "_require_backend_origin"
            and len(node.keywords) == 1
            and node.keywords[0].arg == "agent_backends"
        ):
            return _read_value(
                node.keywords[0].value,
                scope=scope,
                parents=parents,
                before=before,
                seen=seen,
            )
        return _call_name(node) in READ_PRODUCERS
    if not isinstance(node, ast.Name):
        return False
    if node.id in seen:
        return False
    if scope is None:
        return True
    assignments: list[ast.expr] = []
    for candidate in ast.walk(scope):
        if (
            _scope(candidate, parents) is not scope
            or getattr(candidate, "lineno", before) >= before
        ):
            continue
        if isinstance(candidate, ast.Assign) and any(
            isinstance(target, ast.Name) and target.id == node.id for target in candidate.targets
        ):
            assignments.append(candidate.value)
        elif isinstance(candidate, ast.AnnAssign) and (
            isinstance(candidate.target, ast.Name) and candidate.target.id == node.id
        ):
            if candidate.value is not None:
                assignments.append(candidate.value)
        elif isinstance(candidate, ast.NamedExpr) and (
            isinstance(candidate.target, ast.Name) and candidate.target.id == node.id
        ):
            assignments.append(candidate.value)
    if not assignments:
        return True  # a parameter or a value yielded by a row reader
    values = [
        value
        for value in assignments
        if not (isinstance(value, ast.Constant) and value.value is None)
    ]
    return bool(values) and all(
        _read_value(value, scope=scope, parents=parents, before=before, seen=seen | {node.id})
        for value in values
    )


def argument_violations(
    source: str,
    *,
    decisions: dict[str, tuple[str, ...]] = DECISIONS,
    omitted: dict[str, frozenset[str]] = OMITTED,
    function: str | None = None,
) -> list[str]:
    tree = _tree(source, function)
    parents = {child: parent for parent in ast.walk(tree) for child in ast.iter_child_nodes(parent)}
    problems: list[str] = []
    for name, call in _decision_calls(tree, decisions):
        params = decisions[name]
        supplied = set(params[: len(call.args)]) | {kw.arg for kw in call.keywords if kw.arg}
        scope = _scope(call, parents)
        arguments = [
            *(zip(params, call.args, strict=False)),
            *((kw.arg, kw.value) for kw in call.keywords),
        ]
        for parameter, value in arguments:
            if parameter in BUILT_INPUTS.get(name, frozenset()):
                continue
            if not _read_value(value, scope=scope, parents=parents, before=call.lineno):
                problems.append(f"{name}:{call.lineno}: argument is built in the check")
        for missing in set(params) - supplied - omitted.get(name, frozenset()):
            problems.append(f"{name}:{call.lineno}: missing {missing}")
    return problems


def test_check_decision_arguments_are_read_values() -> None:
    core = ROOT / "packages/core/daimon/core/backend_check.py"
    cli = ROOT / "packages/adapters/cli/daimon/adapters/cli/commands/agents.py"
    core_source = core.read_text()
    cli_source = cli.read_text()
    assert argument_violations(core_source) == []
    assert argument_violations(cli_source, function="agents_backend_check_command") == []
    assert sum(name == "agent_may_hold_private_job" for name, _ in decision_calls(core_source)) == 1
    assert {"builtins_allowed": frozenset({"session_factory"})} == BUILT_INPUTS
    assert "provider_pin_allows_tools(pin, after, admitted_id, guardrail_on)" in core_source
    assert "routine_sandbox_profile(selected)" in core_source
    assert "preview.setting_revision" in cli_source
    assert "preview.target_model" in cli_source
    assert "channel_backend.SET_BACKEND_OPERATION" in cli_source
    assert "_require_offered_backend_model(target, model)" in cli_source
    assert (
        "_require_offered_backend_model(target, model)"
        in cli_source[cli_source.index("async def agents_backend_change(") :]
    )


def test_admission_calls_use_saved_profiles_and_the_live_kind_arguments() -> None:
    source = (ROOT / "packages/core/daimon/core/backend_check.py").read_text()
    calls = decision_calls(source)
    sandbox = [call for name, call in calls if name == "require_routine_sandbox"]
    shared = [call for name, call in calls if name == "require_agent_shared_thread"]
    assert len(sandbox) == len(shared) == 1
    assert [ast.unparse(arg) for arg in sandbox[0].args] == ["profile"]
    assert {kw.arg: ast.unparse(kw.value) for kw in sandbox[0].keywords} == {"opted_in": "opted_in"}
    assert "provider_pin_allows_tools(pin, after, admitted_id, guardrail_on)" in source
    assert "if opted_in and shell_always_on(profile):" in source
    assert [ast.unparse(arg) for arg in shared[0].args] == ["profile"]
    assert shared[0].keywords == []
    assert "selection = revision_selection(proposed)" in source
    assert "current_selection = stored_revision_selection(context.current)" in source
    live = (ROOT / "packages/core/daimon/core/turn/prepare.py").read_text()
    assert (
        'admission.shared_owner is not None and admission.backend_revision_origin == "agent"'
        in live
    )
    assert "require_agent_shared_thread(profile)" in live


def test_argument_scan_rejects_built_values_and_missing_defaults() -> None:
    decisions = {"decide": ("value", "mode")}
    cases = (
        "decide(value, mode=True)",
        "decide(value, mode=mode or fallback)",
        "decide(value, mode=settings.get('mode'))",
        "decide(value)",
    )
    for call in cases:
        assert argument_violations(
            f"def check():\n    {call}\n",
            decisions=decisions,
            omitted={},
        ), call
    defaulted = (
        "def decide(value, mode='default'):\n    return value\ndef check():\n    decide(value)\n"
    )
    assert argument_violations(defaulted, decisions=decisions, omitted={}, function="check") == [
        "decide:4: missing mode"
    ]
    for assignment in (
        "built = True",
        "built = value or fallback",
        "built = settings.get('value')",
        "built = value if ready else fallback",
    ):
        source = f"def check(value, fallback, settings, ready):\n    {assignment}\n    decide(built, mode)\n"
        assert any(
            "argument is built" in item
            for item in argument_violations(source, decisions=decisions, omitted={})
        ), assignment


def test_shared_reader_calls_reject_built_arguments() -> None:
    for call in (
        "private_job_save_allowed(session, row or other)",
        "agent_may_hold_private_job(session, tenant_id=tenant_id or other, agent_id=agent_id, agent_name=agent_name)",
        "signed_pairs_for_agent(rt, tenant, agent, session=session or other)",
    ):
        assert any(
            "argument is built" in problem
            for problem in argument_violations(f"def check():\n    {call}\n")
        ), call
