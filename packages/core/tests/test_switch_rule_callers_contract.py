"""Each listed extracted switch decision remains wired into its live path."""

from __future__ import annotations

import ast
import re
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[3]

LIVE_CALLERS = (
    ("packages/core/daimon/core/direct_messages.py", "require_private_job_provider"),
    ("packages/core/daimon/core/direct_messages.py", "dm_turn_profile_supported"),
    ("packages/core/daimon/core/continuity/timers.py", "wake_profile_supported"),
    ("packages/core/daimon/core/routine_sandbox.py", "provider_pin_matches_provider"),
    ("packages/core/daimon/core/turn/unattended.py", "automatic_native_tools_refused"),
    ("packages/core/daimon/core/turn/unattended_capabilities.py", "session_skills_allowed"),
    ("packages/core/daimon/core/stores/routines.py", "private_job_provider_allowed"),
    ("packages/core/daimon/core/stores/routines.py", "private_job_save_allowed"),
    ("packages/core/daimon/core/provider_routine.py", "require_routine_sandbox"),
    ("packages/core/daimon/core/turn/run.py", "require_unattended_work"),
    ("packages/core/daimon/core/turn/run.py", "wake_profile_supported"),
    ("packages/core/daimon/core/turn/prepare.py", "require_shared_agent_thread"),
    ("packages/core/daimon/core/turn/prepare.py", "provider_dm_binding_enabled"),
    ("packages/core/daimon/core/turn/gemini_prepare.py", "require_shared_agent_thread"),
    ("packages/core/daimon/core/fire/run.py", "routine_uses_dm_fire"),
    ("packages/core/daimon/core/fire/admit.py", "routine_fire_provider"),
    ("packages/adapters/discord/daimon/adapters/discord/bot.py", "timer_dispatch_scope"),
    ("packages/adapters/discord/daimon/adapters/discord/bot.py", "watch_delivery_scope"),
    (
        "packages/adapters/scheduler/daimon/adapters/scheduler/workflows/lane_turn.py",
        "code_worker_available",
    ),
)

# (definition module, exported decision) -> (live caller module, enclosing function).
# An internal caller is listed only when that enclosing function reaches a live path.
CORE = "packages/core/daimon/core/"
SWITCH_EXPORTS = {
    (CORE + "channel_backend.py", "decide_turn_backend"): (
        CORE + "channel_backend.py",
        "resolve_turn_backend",
    ),
    (CORE + "channel_backend.py", "record_turn_backend"): (
        CORE + "channel_backend.py",
        "resolve_turn_backend",
    ),
    (CORE + "turn/admission.py", "admission_channel_pin"): (
        CORE + "turn/admission.py",
        "_admit_gates",
    ),
    (CORE + "provider_switch_rules.py", "private_job_provider_allowed"): (
        CORE + "stores/routines.py",
        "agent_may_hold_private_job",
    ),
    (CORE + "stores/routines.py", "agent_may_hold_private_job"): (
        CORE + "stores/routines.py",
        "private_job_save_allowed",
    ),
    (CORE + "stores/routines.py", "private_job_save_allowed"): (
        CORE + "stores/routines.py",
        "_private_can_run",
    ),
    (CORE + "provider_switch_rules.py", "require_private_job_provider"): (
        CORE + "direct_messages.py",
        "_run_dm_fire",
    ),
    (CORE + "provider_switch_rules.py", "watch_report_supported"): (
        CORE + "provider_switch_rules.py",
        "wake_profile_supported",
    ),
    (CORE + "provider_switch_rules.py", "job_wake_supported"): (
        CORE + "provider_switch_rules.py",
        "wake_profile_supported",
    ),
    (CORE + "provider_switch_rules.py", "wake_profile_supported"): (
        CORE + "turn/run.py",
        "run_prepared_turn_impl",
    ),
    (CORE + "provider_switch_rules.py", "dm_turn_profile_supported"): (
        CORE + "direct_messages.py",
        "_run_dm_fire",
    ),
    (CORE + "provider_switch_rules.py", "code_worker_available"): (
        "packages/adapters/scheduler/daimon/adapters/scheduler/workflows/lane_turn.py",
        "_claude_agent",
    ),
    (CORE + "provider_switch_rules.py", "provider_dm_binding_enabled"): (
        CORE + "turn/prepare.py",
        "owner_dm_binding_enabled",
    ),
    (CORE + "routine_provider.py", "routine_uses_dm_fire"): (CORE + "fire/run.py", "fire_turn"),
    (CORE + "routine_provider.py", "routine_fire_provider"): (
        CORE + "fire/admit.py",
        "admit_place",
    ),
    (CORE + "routine_sandbox.py", "provider_pin_matches_provider"): (
        CORE + "routine_sandbox.py",
        "provider_run_matches_pin",
    ),
    (CORE + "continuity/timers.py", "timer_dispatch_scope"): (
        "packages/adapters/discord/daimon/adapters/discord/bot.py",
        "_open_wake_thread",
    ),
    (CORE + "continuity/watch_turn.py", "watch_delivery_scope"): (
        "packages/adapters/discord/daimon/adapters/discord/bot.py",
        "_run_watch_report",
    ),
    (CORE + "turn/runtimes.py", "shared_agent_thread_supported"): (
        CORE + "turn/runtimes.py",
        "require_shared_agent_thread",
    ),
    (CORE + "turn/runtimes.py", "require_shared_agent_thread"): (
        CORE + "turn/prepare.py",
        "bind_session_impl",
    ),
    (CORE + "turn/unattended.py", "automatic_native_tools_refused"): (
        CORE + "turn/unattended.py",
        "require_native_unattended_capabilities",
    ),
    (CORE + "turn/unattended.py", "unattended_spec_required"): (
        CORE + "turn/unattended.py",
        "require_unattended_send",
    ),
    (CORE + "turn/unattended.py", "require_unattended_send"): (
        CORE + "turn/unattended.py",
        "require_unattended_work",
    ),
    (CORE + "turn/unattended.py", "require_unattended_work"): (
        CORE + "turn/run.py",
        "run_prepared_turn_impl",
    ),
    (CORE + "turn/unattended_capabilities.py", "session_skills_allowed"): (
        CORE + "turn/unattended_capabilities.py",
        "require_allowed_capabilities",
    ),
    (CORE + "provider_routine.py", "require_routine_sandbox"): (
        CORE + "provider_routine.py",
        "with_routine_sandbox",
    ),
}


def test_each_listed_extracted_switch_decision_has_a_live_caller() -> None:
    rules_path = CORE + "provider_switch_rules.py"
    rules = ast.parse((ROOT / rules_path).read_text())
    public = {
        node.name
        for node in rules.body
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef))
        and not node.name.startswith("_")
    }
    assert public == {name for path, name in SWITCH_EXPORTS if path == rules_path}
    for (definition_path, decision), (caller_path, caller_name) in SWITCH_EXPORTS.items():
        defined = ast.parse((ROOT / definition_path).read_text())
        assert any(
            isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)) and node.name == decision
            for node in defined.body
        ), f"{decision} is not exported by {definition_path}"
        caller = ast.parse((ROOT / caller_path).read_text())
        enclosing = next(
            (
                node
                for node in ast.walk(caller)
                if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef))
                and node.name == caller_name
            ),
            None,
        )
        assert enclosing is not None, f"{caller_name} is missing from {caller_path}"
        assert any(
            isinstance(node, ast.Call)
            and isinstance(node.func, ast.Name)
            and node.func.id == decision
            for node in ast.walk(enclosing)
        ), f"{caller_path}:{caller_name} does not call {decision}"


def test_live_backend_selection_locks_then_decides_then_records() -> None:
    tree = ast.parse((ROOT / CORE / "channel_backend.py").read_text())
    functions = {
        node.name: node
        for node in tree.body
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef))
    }
    live = functions["resolve_turn_backend"]
    calls = [
        (node.lineno, node.func.id)
        for node in ast.walk(live)
        if isinstance(node, ast.Call) and isinstance(node.func, ast.Name)
    ]
    sequence = [
        name for _, name in sorted(calls) if name in {"decide_turn_backend", "record_turn_backend"}
    ]
    assert sequence == ["decide_turn_backend", "record_turn_backend"]
    lock = next(
        node.lineno
        for node in ast.walk(live)
        if isinstance(node, ast.Call)
        and isinstance(node.func, ast.Attribute)
        and node.func.attr == "lock_policy_writes_shared"
    )
    assert lock < next(line for line, name in calls if name == "decide_turn_backend")
    for name in ("resolve_turn_backend", "decide_turn_backend", "record_turn_backend"):
        writes = [
            node
            for node in ast.walk(functions[name])
            if isinstance(node, ast.Call)
            and isinstance(node.func, ast.Attribute)
            and node.func.attr == "put_config_revision"
        ]
        assert len(writes) == (1 if name == "record_turn_backend" else 0)


@pytest.mark.parametrize(
    "path,function",
    [
        ("channel_backend.py", "thread_follow"),
        ("channel_backend.py", "effective_thread_backend"),
        ("continuity/timers.py", "provider_at_fire"),
        ("routine_provider.py", "place_provider"),
        ("routine_provider.py", "routine_fire_provider"),
        ("workflows/preflight.py", "provider_refusals"),
        ("workflows/preflight.py", "step_provider"),
        ("workflows/preflight.py", "_provider"),
    ],
)
def test_live_readers_have_no_proposal_override_arguments(path: str, function: str) -> None:
    tree = ast.parse((ROOT / CORE / path).read_text())
    reader = next(
        node
        for node in tree.body
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)) and node.name == function
    )
    names = {
        arg.arg for arg in (*reader.args.posonlyargs, *reader.args.args, *reader.args.kwonlyargs)
    }
    assert names.isdisjoint({"agent_provider", "agent_model", "agent_providers"})


def _production_python() -> list[Path]:
    """Runtime Python in packages and apps; text scans cannot see names built at run time."""
    paths: list[Path] = []
    for base in (ROOT / "packages", ROOT / "apps"):
        if not base.exists():
            continue
        paths.extend(
            path
            for path in base.rglob("*.py")
            if not {"tests", "testing", "alembic", "migrations", "__pycache__"}.intersection(
                path.relative_to(ROOT).parts
            )
        )
    return paths


def test_revision_view_key_is_set_only_by_its_context_manager() -> None:
    store = CORE + "stores/agent_backends.py"
    mentions = {
        path.relative_to(ROOT).as_posix()
        for path in _production_python()
        if "agent_backend_revision_view" in path.read_text() or "_REVISION_VIEW" in path.read_text()
    }
    assert mentions == {store}
    source = (ROOT / store).read_text()
    assert source.count("agent_backend_revision_view") == 1
    assert source.count("_REVISION_VIEW") == 6
    view = source.split("async def revision_view(", 1)[1].split("\ndef _view_row(", 1)[0]
    reader = source.split("def _view_row(", 1)[1].split("\nasync def actor_exists(", 1)[0]
    writer = source.split("async def put_revision(", 1)[1].split("\nasync def save_revision(", 1)[0]
    assert view.count("_REVISION_VIEW") == 3
    assert "session.info[_REVISION_VIEW] = row" in view
    assert "del session.info[_REVISION_VIEW]" in view
    assert reader.count("_REVISION_VIEW") == 1 and "session.info.get(_REVISION_VIEW)" in reader
    assert writer.count("_REVISION_VIEW") == 1 and "if _REVISION_VIEW in session.info:" in writer


def test_revision_table_has_two_direct_users_outside_its_store() -> None:
    # The catalog asks about pin history; the rename counts and updates references.
    table_name = re.compile(r"\b(?:AgentBackendRevisionRecord|agent_backend_revision)\b", re.I)
    mentions = {
        path.relative_to(ROOT).as_posix()
        for path in _production_python()
        if table_name.search(path.read_text())
    }
    assert mentions == {
        CORE + "_models.py",
        CORE + "stores/agent_backends.py",
        CORE + "stores/selfhosted_catalog.py",
        CORE + "stores/agent_rename.py",
        # A re-key allow-list names the table but neither reads nor writes its rows.
        CORE + "stores/agent_rekey.py",
    }
    direct = mentions - {
        CORE + "_models.py",
        CORE + "stores/agent_backends.py",
        CORE + "stores/agent_rekey.py",
    }
    assert direct == {CORE + "stores/selfhosted_catalog.py", CORE + "stores/agent_rename.py"}
    rekey = (ROOT / CORE / "stores/agent_rekey.py").read_text()
    assert len(table_name.findall(rekey)) == 1
    assert '("agent_backend_revision", "agent_id")' in rekey.split("KEPT: Final", 1)[1]


def _isolated_production_tree(root: Path) -> Path:
    """Copy only the expected production files for negative scanner cases."""
    for relative in (
        CORE + "_models.py",
        CORE + "stores/agent_backends.py",
        CORE + "stores/selfhosted_catalog.py",
        CORE + "stores/agent_rename.py",
        CORE + "stores/agent_rekey.py",
    ):
        destination = root / relative
        destination.parent.mkdir(parents=True, exist_ok=True)
        destination.write_text((ROOT / relative).read_text())
    return root


def test_view_guard_rejects_a_factory_info_argument_outside_the_store(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    root = _isolated_production_tree(tmp_path)
    injected = root / "packages/adapters/cli/daimon/adapters/cli/foreign.py"
    injected.parent.mkdir(parents=True)
    injected.write_text(
        'sessions = async_sessionmaker(info={"agent_backend_revision_view": row})\n'
    )
    monkeypatch.setitem(globals(), "ROOT", root)
    with pytest.raises(AssertionError):
        test_revision_view_key_is_set_only_by_its_context_manager()


def test_view_guard_rejects_an_info_update_in_the_store(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    root = _isolated_production_tree(tmp_path)
    store = root / CORE / "stores/agent_backends.py"
    store.write_text(
        store.read_text()
        + "\ndef injected(session, row):\n    session.info.update({_REVISION_VIEW: row})\n"
    )
    monkeypatch.setitem(globals(), "ROOT", root)
    with pytest.raises(AssertionError):
        test_revision_view_key_is_set_only_by_its_context_manager()


def test_view_guard_rejects_a_keyword_info_update(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    root = _isolated_production_tree(tmp_path)
    store = root / CORE / "stores/agent_backends.py"
    store.write_text(
        store.read_text()
        + "\ndef injected(session, row):\n    session.info.update(agent_backend_revision_view=row)\n"
    )
    monkeypatch.setitem(globals(), "ROOT", root)
    with pytest.raises(AssertionError):
        test_revision_view_key_is_set_only_by_its_context_manager()


def test_table_guard_rejects_raw_sql_in_an_adapter(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    root = _isolated_production_tree(tmp_path)
    injected = root / "packages/adapters/cli/daimon/adapters/cli/foreign.py"
    injected.parent.mkdir(parents=True)
    injected.write_text("query = text('SELECT * FROM agent_backend_revision')\n")
    monkeypatch.setitem(globals(), "ROOT", root)
    with pytest.raises(AssertionError):
        test_revision_table_has_two_direct_users_outside_its_store()


def test_table_guard_rejects_uppercase_raw_sql_in_an_adapter(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    root = _isolated_production_tree(tmp_path)
    injected = root / "packages/adapters/cli/daimon/adapters/cli/foreign.py"
    injected.parent.mkdir(parents=True)
    injected.write_text('query = text("SELECT * FROM AGENT_BACKEND_REVISION")\n')
    monkeypatch.setitem(globals(), "ROOT", root)
    with pytest.raises(AssertionError):
        test_revision_table_has_two_direct_users_outside_its_store()


def test_table_guard_rejects_an_extra_rekey_query(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    root = _isolated_production_tree(tmp_path)
    rekey = root / CORE / "stores/agent_rekey.py"
    rekey.write_text(rekey.read_text() + "\nquery = text('SELECT * FROM agent_backend_revision')\n")
    monkeypatch.setitem(globals(), "ROOT", root)
    with pytest.raises(AssertionError):
        test_revision_table_has_two_direct_users_outside_its_store()


def test_wake_rule_caller_uses_the_refusing_branches() -> None:
    tree = ast.parse((ROOT / CORE / "turn/run.py").read_text())
    run = next(
        node
        for node in tree.body
        if isinstance(node, ast.AsyncFunctionDef) and node.name == "run_prepared_turn_impl"
    )
    reasons = {
        node.args[1].value
        for node in ast.walk(run)
        if isinstance(node, ast.Call)
        and isinstance(node.func, ast.Name)
        and node.func.id == "wake_profile_supported"
        and len(node.args) > 1
        and isinstance(node.args[1], ast.Constant)
    }
    assert {"job_finished", "watch_report"} <= reasons


def test_dm_fire_routing_precedes_the_admitted_provider_branch() -> None:
    tree = ast.parse((ROOT / CORE / "fire/run.py").read_text())
    fire = next(
        node
        for node in tree.body
        if isinstance(node, ast.AsyncFunctionDef) and node.name == "fire_turn"
    )
    dm = next(
        node
        for node in ast.walk(fire)
        if isinstance(node, ast.If)
        and isinstance(node.test, ast.Call)
        and isinstance(node.test.func, ast.Name)
        and node.test.func.id == "routine_uses_dm_fire"
    )
    native = next(
        node
        for node in ast.walk(fire)
        if isinstance(node, ast.If)
        and isinstance(node.test, ast.Compare)
        and isinstance(node.test.left, ast.Attribute)
        and node.test.left.attr == "native"
    )
    assert dm.lineno < native.lineno
    assert any(isinstance(node, ast.Return) for node in dm.body)


@pytest.mark.parametrize("path,decision", LIVE_CALLERS)
def test_live_path_calls_shared_switch_decision(path: str, decision: str) -> None:
    tree = ast.parse((ROOT / path).read_text())
    assert any(
        isinstance(node, ast.Call) and isinstance(node.func, ast.Name) and node.func.id == decision
        for node in ast.walk(tree)
    ), f"{path} does not call {decision}"


@pytest.mark.parametrize(
    "path,name",
    [
        ("packages/core/daimon/core/routine_sandbox.py", "provider_pin_matches_provider"),
        ("packages/core/daimon/core/continuity/timers.py", "timer_dispatch_scope"),
    ],
)
def test_switch_decision_is_in_module_exports(path: str, name: str) -> None:
    tree = ast.parse((ROOT / path).read_text())
    exports = next(
        node.value
        for node in tree.body
        if isinstance(node, ast.Assign)
        and any(isinstance(target, ast.Name) and target.id == "__all__" for target in node.targets)
    )
    assert isinstance(exports, (ast.List, ast.Tuple))
    assert name in [item.value for item in exports.elts if isinstance(item, ast.Constant)]
