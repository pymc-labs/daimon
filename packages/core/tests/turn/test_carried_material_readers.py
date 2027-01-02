"""Every carried-material reader is named, and its origin gate stays at the read.

This name scan also pins the two private-chat readers that do not yet record an
origin. Synthetic modules prove that a newly added reader cannot hide in the tree.
"""

from __future__ import annotations

import ast
from dataclasses import dataclass
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2] / "daimon/core"
READ_NAMES = {
    "get_pending_carry_over",
    "take_carry_over",
    "take_handoff_summary",
    "read_turns",
    "carry_workspace",
    "carry_framing",
    "PreparedReplacement",
}
Key = tuple[str, str, str]


@dataclass(frozen=True)
class Row:
    reason: str
    guarded: bool = False


ROWS: dict[Key, Row] = {
    ("direct_messages.py", "start_cold_dm", "take_carry_over"): Row(
        "Private-chat import has no recorded source origin; its next change owns that reader."
    ),
    ("direct_messages.py", "reply_to_dm_result", "conversation.history/context"): Row(
        "Private-chat rendering has no recorded source origin; its next change owns that reader."
    ),
    ("session_preparation.py", "_run_replacement", "PreparedReplacement"): Row(
        "The transfer is checked before its checkpoint and transcript read.", True
    ),
    ("session_preparation.py", "_replaced_outcome", "PreparedReplacement"): Row(
        "The outcome uses the same predicate as the transfer reader.", True
    ),
    ("session_preparation_stages.py", "WorkspaceTransfer.__call__", "PreparedReplacement"): Row(
        "Protocol return type; _run_replacement gates the implementation before calling it."
    ),
    ("turn/carry_over.py", "carry_over", "read_turns"): Row(
        "The predecessor's origin is checked before its turns or files are read.", True
    ),
    ("turn/carry_over.py", "carry_over", "carry_framing"): Row(
        "Framing is built only after the predecessor's origin check.", True
    ),
    ("turn/replace_binding.py", "replace_binding", "read_turns"): Row(
        "The old binding supplies the origin before any conversation read.", True
    ),
    ("turn/replace_binding.py", "replace_binding", "carry_workspace"): Row(
        "The old binding supplies the origin before any workspace read.", True
    ),
    ("turn/replace_binding.py", "replace_binding", "carry_framing"): Row(
        "Framing is built only after the old binding's origin check.", True
    ),
    ("turn/run.py", "_with_handoff_summary", "take_handoff_summary"): Row(
        "Historical room hand-offs are refused before this read; private chats wait for their change."
    ),
    ("turn/run.py", "_with_pending_carry_over", "get_pending_carry_over"): Row(
        "A predecessor's pending row is checked; the same session's own row is exempt.", True
    ),
    ("turn/run.py", "_replay_previous_session", "turn_io.replay"): Row(
        "Recovery checks the dead session's origin before calling this transcript reader."
    ),
    ("turn/selfhosted_host.py", "_prepare_selfhosted", "carry_workspace"): Row(
        "Defines a reader passed to replace_binding, which gates before calling it."
    ),
    ("workspace_transfer.py", "transfer_workspace", "turn_io.replay"): Row(
        "_run_replacement gates this transfer before its first checkpoint."
    ),
    ("workspace_transfer.py", "as_prepared_replacement", "PreparedReplacement"): Row(
        "Purely formats an already read transfer."
    ),
    ("workspace_transfer.py", "WorkspaceTransferRunner.__call__", "PreparedReplacement"): Row(
        "Transfer hook called only by _run_replacement after its origin check."
    ),
}

PINNED_EXCLUSIONS = {
    "stores/pending_carry_overs.py": "store read and sweep functions never merge material",
    "stores/dm_carry_overs.py": "store take function is owned by the private-chat reader above",
    "stores/thread_agent_bindings.py": "store take function is owned by the summary reader above",
    "turn/run.py": "recovery reuses its own turn's approved calls and built context",
}


def _owners(tree: ast.Module) -> list[tuple[str, ast.FunctionDef | ast.AsyncFunctionDef]]:
    owners: list[tuple[str, ast.FunctionDef | ast.AsyncFunctionDef]] = []
    for node in tree.body:
        if isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef):
            owners.append((node.name, node))
        elif isinstance(node, ast.ClassDef):
            owners.extend(
                (f"{node.name}.{method.name}", method)
                for method in node.body
                if isinstance(method, ast.FunctionDef | ast.AsyncFunctionDef)
            )
    return owners


def scan_one(path: str, tree: ast.Module) -> tuple[set[Key], set[tuple[str, str]]]:
    found: set[Key] = set()
    guarded: set[tuple[str, str]] = set()
    for owner, function in _owners(tree):
        nodes = tuple(ast.walk(function))
        mentions = {node.id for node in nodes if isinstance(node, ast.Name)} | {
            node.attr for node in nodes if isinstance(node, ast.Attribute)
        }
        for name in READ_NAMES & mentions:
            found.add((path, owner, name))
        decision_gate = any(
            isinstance(node, ast.Call)
            and isinstance(node.func, ast.Attribute)
            and node.func.attr == "permits"
            and (
                isinstance(node.func.value, ast.Name)
                and node.func.value.id == "continuity_decision"
                or isinstance(node.func.value, ast.Attribute)
                and isinstance(node.func.value.value, ast.Name)
                and node.func.value.value.id == "request"
                and node.func.value.attr == "continuity"
            )
            for node in nodes
        )
        if "may_carry" in mentions or decision_gate:
            guarded.add((path, owner))
        if (
            path == "workspace_transfer.py"
            and owner == "transfer_workspace"
            and any(
                isinstance(node, ast.Call)
                and isinstance(node.func, ast.Attribute)
                and node.func.attr == "replay"
                and isinstance(node.func.value, ast.Call)
                and isinstance(node.func.value.func, ast.Name)
                and node.func.value.func.id == "turn_io"
                for node in nodes
            )
        ):
            found.add((path, owner, "turn_io.replay"))
        if (
            path == "turn/run.py"
            and owner == "_replay_previous_session"
            and any(
                isinstance(node, ast.Call)
                and isinstance(node.func, ast.Attribute)
                and node.func.attr == "replay"
                for node in nodes
            )
        ):
            found.add((path, owner, "turn_io.replay"))
        if (
            path == "direct_messages.py"
            and owner == "reply_to_dm_result"
            and {"history", "context"}
            <= {
                node.attr
                for node in nodes
                if isinstance(node, ast.Attribute)
                and isinstance(node.value, ast.Name)
                and node.value.id == "conversation"
            }
        ):
            found.add((path, owner, "conversation.history/context"))
    return found, guarded


def check_table(found: set[Key], guarded: set[tuple[str, str]], rows: dict[Key, Row]) -> None:
    assert found == rows.keys(), (
        f"unclassified readers: {sorted(found - rows.keys())}; "
        f"missing readers: {sorted(rows.keys() - found)}"
    )
    assert all(row.reason for row in rows.values())
    for (path, owner, name), row in rows.items():
        if row.guarded:
            assert (path, owner) in guarded, f"{path}:{owner} reads {name} without a carry decision"


def test_every_carried_material_reader_is_classified_and_guarded() -> None:
    found: set[Key] = set()
    guarded: set[tuple[str, str]] = set()
    for path in sorted(ROOT.rglob("*.py")):
        relative = path.relative_to(ROOT).as_posix()
        one, gates = scan_one(relative, ast.parse(path.read_text()))
        found.update(one)
        guarded.update(gates)
    check_table(found, guarded, ROWS)
    for path, reason in PINNED_EXCLUSIONS.items():
        assert reason and (ROOT / path).is_file()
    policy = ast.parse((ROOT / "turn/continuity_decision.py").read_text())
    permits = next(
        function for owner, function in _owners(policy) if owner == "ContinuityDecision.permits"
    )
    assert any(
        isinstance(node, ast.Call)
        and isinstance(node.func, ast.Name)
        and node.func.id == "may_carry"
        for node in ast.walk(permits)
    ), "the shared decision must still check recorded responders"
    first = permits.body[0]
    assert isinstance(first, ast.If) and ast.unparse(first.test) == "not same_hold(source, now)", (
        "the hold is asked before any answer that returns early"
    )


@pytest.mark.parametrize("guarded", [False, True])
def test_carried_material_scan_detects_a_synthetic_new_reader(guarded: bool) -> None:
    source = "async def unexpected():\n"
    if guarded:
        source += "    request.continuity.permits(old.binding, source, now)\n"
    source += "    return await read_turns(scope, old)\n"
    found, gates = scan_one("synthetic.py", ast.parse(source))
    with pytest.raises(AssertionError, match="unclassified readers"):
        check_table(found, gates, {})
    if not guarded:
        with pytest.raises(AssertionError, match="without a carry decision"):
            check_table(
                found,
                gates,
                {("synthetic.py", "unexpected", "read_turns"): Row("new reader", True)},
            )


ORIGIN_REFS = {"answers", "space_binding", "credential_hold"}


def direct_binding_origin_reads(tree: ast.Module) -> list[int]:
    """Find reads that bypass the profile-aware binding origin reader."""
    aliases: set[str] = set()
    assignments = [node for node in ast.walk(tree) if isinstance(node, (ast.Assign, ast.AnnAssign))]
    for _ in range(len(assignments) + 1):
        before = len(aliases)
        for node in assignments:
            value = node.value
            if value is None or not (
                isinstance(value, ast.Attribute)
                and value.attr == "native_refs"
                or isinstance(value, ast.Name)
                and value.id in aliases
            ):
                continue
            targets = node.targets if isinstance(node, ast.Assign) else [node.target]
            aliases.update(target.id for target in targets if isinstance(target, ast.Name))
        if len(aliases) == before:
            break

    def native_refs(value: ast.expr) -> bool:
        return (
            isinstance(value, ast.Attribute)
            and value.attr == "native_refs"
            or (isinstance(value, ast.Name) and value.id in aliases)
        )

    found: list[int] = []
    for node in ast.walk(tree):
        if (
            isinstance(node, ast.Call)
            and isinstance(node.func, ast.Attribute)
            and (
                node.func.attr == "get"
                and native_refs(node.func.value)
                and node.args
                and isinstance(node.args[0], ast.Constant)
                and node.args[0].value in ORIGIN_REFS
            )
        ):
            found.append(node.lineno)
        if isinstance(node, ast.Subscript) and (
            native_refs(node.value)
            and isinstance(node.slice, ast.Constant)
            and node.slice.value in ORIGIN_REFS
        ):
            found.append(node.lineno)
    return found


#: Where a recorded origin is read back, and the one place a turn's own is built.
ORIGIN_BUILDERS = {
    ("turn/origin_now.py", "origin_now"): "the turn's own side, for every reader",
    ("stores/thread_sessions.py", "claude_session_origin"): "a Claude session's row",
    ("turn/binding_origin.py", "binding_origin"): "a hosted conversation's binding",
    ("stores/pending_carry_overs.py", "pending_carry_over_origin"): "a kept framing's row",
    ("turn/run.py", "_in_flight_origin"): "a dead session whose row names no responder",
}


def origin_builders(tree: ast.Module) -> set[str]:
    """The top-level functions and classes that build a `who_answers.Origin`, aliases included."""
    names: set[str] = set()
    modules: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.ImportFrom) and node.module == "daimon.core.who_answers":
            names.update(a.asname or a.name for a in node.names if a.name == "Origin")
        elif isinstance(node, ast.ImportFrom) and node.module == "daimon.core":
            modules.update(a.asname or a.name for a in node.names if a.name == "who_answers")
        elif isinstance(node, ast.Import):
            modules.update(
                a.asname or a.name for a in node.names if a.name == "daimon.core.who_answers"
            )
    return {
        getattr(owner, "name", "<module>")
        for owner in tree.body
        for node in ast.walk(owner)
        if isinstance(node, ast.Call)
        and (
            isinstance(node.func, ast.Name)
            and node.func.id in names
            or isinstance(node.func, ast.Attribute)
            and node.func.attr == "Origin"
            and ast.unparse(node.func.value) in modules
        )
    }


def test_only_the_constructor_builds_a_turns_own_origin() -> None:
    paths = (
        *((ROOT, path) for path in sorted(ROOT.rglob("*.py"))),
        *(
            (ROOT.parents[2] / "adapters", path)
            for path in sorted((ROOT.parents[2] / "adapters").rglob("*.py"))
            if "tests" not in path.parts
        ),
    )
    found = {
        (path.relative_to(base).as_posix(), owner)
        for base, path in paths
        for owner in origin_builders(ast.parse(path.read_text()))
    }
    assert found == ORIGIN_BUILDERS.keys(), (
        "build a turn's own origin with `origin_now(admission, space)`, which names its hold"
    )


@pytest.mark.parametrize(
    "source",
    [
        "from daimon.core.who_answers import Origin\ndef reader(a):\n    return Origin(a.id, None, None)",
        "from daimon.core.who_answers import Origin as O\ndef reader(a):\n    return O(a.id, None, None)",
        "from daimon.core import who_answers\ndef reader(a):\n    return who_answers.Origin(a.id)",
        "import daimon.core.who_answers\ndef reader(a):\n"
        "    return daimon.core.who_answers.Origin(a.id)",
    ],
)
def test_a_reader_that_builds_its_own_side_by_hand_is_found(source: str) -> None:
    assert origin_builders(ast.parse(source)) == {"reader"}


def test_binding_origin_has_one_reader_for_every_provider() -> None:
    paths = (
        *sorted(ROOT.rglob("*.py")),
        *sorted((ROOT.parents[2] / "adapters").rglob("*.py")),
    )
    bypasses = {
        str(path): direct_binding_origin_reads(ast.parse(path.read_text()))
        for path in paths
        if path.name != "binding_origin.py" and "tests" not in path.parts
    }
    assert not {path: lines for path, lines in bypasses.items() if lines}
    assert direct_binding_origin_reads(
        ast.parse('def bypass(binding):\n    return binding.native_refs.get("answers")')
    )
    assert direct_binding_origin_reads(
        ast.parse('def bypass(binding):\n    return binding.native_refs["space_binding"]')
    )
    assert direct_binding_origin_reads(
        ast.parse(
            "def bypass(binding):\n    refs = binding.native_refs\n    copy = refs\n"
            '    return copy.get("space_binding")'
        )
    )


def test_both_dead_session_recovery_branches_use_the_same_carry_predicate() -> None:
    tree = ast.parse((ROOT / "turn/run.py").read_text())
    function = next(
        node
        for node in tree.body
        if isinstance(node, ast.AsyncFunctionDef) and node.name == "_replace_dead_session_locked"
    )
    decisions = [
        node.value
        for node in ast.walk(function)
        if isinstance(node, ast.Assign)
        and any(
            isinstance(target, ast.Name) and target.id == "clean_start" for target in node.targets
        )
    ]
    assert len(decisions) == 2
    assert all(
        isinstance(value, ast.UnaryOp)
        and isinstance(value.op, ast.Not)
        and isinstance(value.operand, ast.Call)
        and isinstance(value.operand.func, ast.Name)
        and value.operand.func.id == "may_carry"
        for value in decisions
    )
