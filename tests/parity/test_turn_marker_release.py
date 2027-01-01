"""One rule for the marker that says a turn is running: it is one object, and its turn
releases it.

The caller of `run_prepared_turn` creates a `TurnMarker`, writes it with `write_turn_marker`,
gives it to the turn, whose recovery notes a replacement record on it, and releases it with
`release_turn_marker` in a `finally` that encloses the write. A release takes the object and
no message id, so no caller can clear a marker other than its own. The callers are found from
the code here, so a new one has to join the rule. Real turns run in
`test_turn_marker_ownership.py`, and each end of a recovered one in
`packages/core/tests/test_recovery_send_races.py`.
"""

from __future__ import annotations

import ast
import inspect
from collections.abc import Callable, Iterator
from pathlib import Path

import pytest
from daimon.core.turn.bookkeeping import release_turn_marker

_ROOT = Path(__file__).resolve().parents[2]

_DISCORD = "packages/adapters/discord/daimon/adapters/discord"
_SLACK = "packages/adapters/slack/daimon/adapters/slack"
_TEAMS = "packages/adapters/teams/daimon/adapters/teams"
_WEB = "packages/adapters/web/daimon/adapters/web"
_BOOKKEEPING = "packages/core/daimon/core/turn/bookkeeping.py"

#: Callers that write a marker, with the function that creates it, the call its `try`
#: guards, and the call in its `finally` that releases.
_MARKS = {
    (f"{_DISCORD}/bot.py", "_orchestrate_observed_guarded"): None,
    (f"{_DISCORD}/bot.py", "_run_continuation_turn_observed"): None,
    (f"{_DISCORD}/wizard_submit.py", "run_wizard_submit_turn_observed"): None,
    (f"{_SLACK}/app.py", "_run_thread_turn_observed_guarded"): None,
    (f"{_SLACK}/app.py", "_run_continuation_turn_observed"): None,
    (f"{_TEAMS}/app.py", "_bind_and_run"): (
        "_run_turn_observed_guarded",
        "_bind_and_run",
        "_settle",
    ),
    (f"{_WEB}/turns.py", "_bind_and_run"): ("_admitted", "_bind_and_run", "release_turn_marker"),
}

#: Who may touch the stored marker directly, and why.
_STORE_USERS = {
    "mark_turn_active": {(_BOOKKEEPING, "write_turn_marker"): "the one write"},
    "transfer_active_turn": {
        ("packages/core/daimon/core/turn/run.py", "_move_turn_marker"): "the one move"
    },
    "clear_active_turn_if_message_id": {
        (_BOOKKEEPING, "release_turn_marker"): "the one release",
        (_BOOKKEEPING, "retire_orphan_marker"): "a boot sweep, on the marker it read",
        (f"{_DISCORD}/bot.py", "release"): "a boot sweep, on the marker it read",
        (f"{_SLACK}/boot_sweep.py", "_clear_open_rows"): "a boot sweep, on the marker it read",
    },
    "clear_active_turn": {
        (f"{_DISCORD}/bot.py", "_retire_thread_sessions"): (
            "the thread was deleted: every session in it ends, whoever was running"
        )
    },
}

#: A cancel in a module that runs marked turns, of tasks that are not turns.
_CANCELS_NO_TURN = {
    (f"{_TEAMS}/app.py", "drain", "pollers"),
    (f"{_TEAMS}/app.py", "_drain_writer", "pollers"),
    (f"{_TEAMS}/app.py", "_drain_writer", "ending"),
}

#: Callers with nothing to release: their turns have no card, so they write no marker.
_WRITE_NO_MARKER = {
    ("packages/core/daimon/core/agent_chat_turns.py", "drive_turn"),
    ("packages/core/daimon/core/direct_messages.py", "_run_admitted_dm_turn"),
    ("packages/core/daimon/core/evals/runner/turns.py", "_turn"),
    ("packages/core/daimon/core/helpers.py", "_run"),
    ("packages/core/daimon/core/provider_routine.py", "run_provider_routine"),
}


def _called(node: ast.AST) -> str | None:
    if not isinstance(node, ast.Call):
        return None
    if isinstance(node.func, ast.Name):
        return node.func.id
    return node.func.attr if isinstance(node.func, ast.Attribute) else None


def _shipped() -> Iterator[tuple[str, str]]:
    """Each file of the shipped code with its source."""
    for path in sorted(_ROOT.glob("packages/**/daimon/**/*.py")):
        relative = path.relative_to(_ROOT)
        if "tests" not in relative.parts and relative.parts[1] != "testing":
            yield str(relative), path.read_text()


def _callers(name: str) -> set[tuple[str, str]]:
    """Each (file, innermost function) of the shipped code that calls `name`."""
    return {
        (path, function)
        for path, source in _shipped()
        if name in source
        for function in _functions_calling(source, name)
    }


def _users(name: str) -> set[tuple[str, str]]:
    """Each (file, innermost function) that names `name`, called or passed on."""
    return {
        (path, function)
        for path, source in _shipped()
        if name in source
        for function in _functions_using(source, name)
    }


def _nodes(tree: ast.AST) -> Iterator[tuple[ast.AST, str]]:
    """Each node with the name of the innermost function around it."""
    pending: list[tuple[ast.AST, str]] = [(tree, "")]
    while pending:
        node, function = pending.pop()
        if isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef):
            function = node.name
        yield node, function
        pending.extend((child, function) for child in ast.iter_child_nodes(node))


def _references(tree: ast.AST, name: str) -> Iterator[tuple[ast.AST, str]]:
    """Each expression that stands for `name`, under any name a module imports it by or as a
    module's attribute, with its innermost function."""
    names = {name} | {
        alias.asname
        for node in ast.walk(tree)
        if isinstance(node, ast.ImportFrom)
        for alias in node.names
        if alias.name == name and alias.asname
    }
    for node, function in _nodes(tree):
        if (isinstance(node, ast.Name) and node.id in names) or (
            isinstance(node, ast.Attribute) and node.attr == name
        ):
            yield node, function


def _functions_using(source: str, name: str) -> Iterator[str]:
    for _, function in _references(ast.parse(source), name):
        yield function


def _functions_calling(source: str, name: str) -> Iterator[str]:
    tree = ast.parse(source)
    called = {id(node.func) for node in ast.walk(tree) if isinstance(node, ast.Call)}
    for node, function in _references(tree, name):
        if id(node) in called:
            yield function


@pytest.mark.parametrize(
    ("finds", "name", "source", "expected"),
    [
        (
            _functions_calling,
            "run_prepared_turn",
            "from daimon.core.turn import run_prepared_turn as run\n"
            "async def new_adapter(): await run()\n",
            {"new_adapter"},
        ),
        (
            _functions_calling,
            "run_prepared_turn",
            "async def known_caller():\n"
            "    async def dispatch(): await turn.run_prepared_turn()\n"
            "    await dispatch()\n",
            {"dispatch"},
        ),
        (
            _functions_calling,
            "run_prepared_turn",
            "async def known_caller(): await run_prepared_turn()\n"
            "async def queued_followup(): await run_prepared_turn()\n",
            {"queued_followup"},
        ),
        (
            _functions_using,
            "clear_active_turn",
            "from daimon.core.stores.thread_sessions import clear_active_turn as wipe\n"
            "async def new_adapter(): await wipe(session, id=row.id)\n",
            {"new_adapter"},
        ),
        (
            _functions_using,
            "clear_active_turn",
            "import daimon.core.stores.thread_sessions as store\n"
            "async def new_adapter(): await store.clear_active_turn(session, id=row.id)\n"
            "async def passes_it_on(): await sweep(clear=store.clear_active_turn)\n",
            {"new_adapter", "passes_it_on"},
        ),
    ],
    ids=["import-alias", "nested-helper", "additional-caller", "store-alias", "module-alias"],
)
def test_the_inventory_finds_unlisted_callers(
    finds: Callable[[str, str], Iterator[str]], name: str, source: str, expected: set[str]
) -> None:
    assert set(finds(source, name)) - {"known_caller"} == expected


def test_every_caller_of_a_turn_is_in_the_rule() -> None:
    assert _callers("run_prepared_turn") == set(_MARKS) | _WRITE_NO_MARKER


def _function(path: str, name: str) -> ast.AsyncFunctionDef:
    [function] = [
        node
        for node in ast.walk(ast.parse((_ROOT / path).read_text()))
        if isinstance(node, ast.AsyncFunctionDef) and node.name == name
    ]
    return function


def _calls(nodes: list[ast.stmt], name: str) -> list[ast.Call]:
    return [
        child
        for node in nodes
        for child in ast.walk(node)
        if isinstance(child, ast.Call) and _called(child) == name
    ]


def _passes_the_marker(call: ast.Call) -> bool:
    passed = [*call.args, *(keyword.value for keyword in call.keywords)]
    return any(isinstance(value, ast.Name) and value.id == "marker" for value in passed)


_each_caller = pytest.mark.parametrize("caller", sorted(_MARKS), ids=":".join)


@_each_caller
def test_the_caller_that_creates_a_marker_releases_it_however_the_turn_ends(
    caller: tuple[str, str],
) -> None:
    path, runs = caller
    owner, guarded, release = _MARKS[caller] or (runs, "write_turn_marker", "release_turn_marker")
    function = _function(path, owner)
    assert _calls(function.body, "TurnMarker"), "the marker is created by who releases it"
    guards = [
        node
        for node in ast.walk(function)
        if isinstance(node, ast.Try)
        and any(map(_passes_the_marker, _calls(node.finalbody, release)))
    ]
    assert guards, "nothing releases the marker when the turn raises"
    assert any(
        len(_calls(node.body, guarded)) == len(_calls(function.body, guarded)) > 0
        for node in guards
    ), "a failure between the marker's write and the `try` leaves the marker"


@pytest.mark.parametrize(
    ("path", "function", "release"),
    sorted(
        {(*caller, "release_turn_marker") for caller in _callers("release_turn_marker")}
        | {(path, named[0], named[2]) for (path, _), named in _MARKS.items() if named}
    ),
)
def test_nothing_awaited_before_the_release_can_skip_it(
    path: str, function: str, release: str
) -> None:
    """A `finally` that awaits first, as to retire a card, releases in a `finally` of its own."""
    before = [
        node.finalbody[:index]
        for node in ast.walk(_function(path, function))
        if isinstance(node, ast.Try)
        for index, statement in enumerate(node.finalbody)
        if not isinstance(statement, ast.Try) and _calls([statement], release)
    ]
    assert before, "the release is in no `finally`"
    awaited = [
        ast.unparse(child)
        for statements in before
        for statement in statements
        for child in ast.walk(statement)
        if isinstance(child, ast.Await)
    ]
    assert not awaited, "its failure leaves the marker"


@_each_caller
def test_the_turn_gets_the_marker_object_its_caller_wrote(caller: tuple[str, str]) -> None:
    path, runs = caller
    function = _function(path, runs)
    for name in ("write_turn_marker", "run_prepared_turn"):
        calls = _calls(function.body, name)
        assert calls and all(map(_passes_the_marker, calls)), f"{name} gets another marker"
    for name in {runs, (_MARKS[caller] or (runs,))[0]}:
        for node in ast.walk(_function(path, name)):
            if isinstance(node, ast.Assign | ast.AnnAssign):
                targets = node.targets if isinstance(node, ast.Assign) else [node.target]
                if "marker" in {t.id for t in targets if isinstance(t, ast.Name)}:
                    none = isinstance(node.value, ast.Constant) and node.value.value is None
                    assert none or _called(node.value or node) == "TurnMarker"


def test_a_release_takes_the_marker_and_no_message_id() -> None:
    assert list(inspect.signature(release_turn_marker).parameters) == [
        "sessionmaker",
        "running_turns",
        "marker",
        "turn_finished",
    ]


@pytest.mark.parametrize("store_function", sorted(_STORE_USERS))
def test_only_the_listed_code_touches_a_stored_marker(store_function: str) -> None:
    assert _users(store_function) == set(_STORE_USERS[store_function])


def test_the_other_callers_write_no_marker() -> None:
    assert not {path for path, _ in _callers("write_turn_marker")} & {
        path for path, _ in _WRITE_NO_MARKER
    }


def _cancelling_loops(function: ast.AsyncFunctionDef) -> Iterator[ast.For]:
    for node in ast.walk(function):
        if isinstance(node, ast.For):
            targets = {n.id for n in ast.walk(node.target) if isinstance(n, ast.Name)}
            for call in _calls(node.body, "cancel"):
                if (
                    isinstance(call.func, ast.Attribute)
                    and isinstance(call.func.value, ast.Name)
                    and call.func.value.id in targets
                ):
                    yield node
                    break


@pytest.mark.parametrize("path", sorted({path for path, _ in _MARKS}))
def test_a_module_that_cancels_its_turns_begins_a_shutdown_first(path: str) -> None:
    """Without it a cancelled turn looks ended, and its marker goes while its session runs."""
    for function in ast.walk(ast.parse((_ROOT / path).read_text())):
        if isinstance(function, ast.AsyncFunctionDef):
            for loop in _cancelling_loops(function):
                if (path, function.name, ast.unparse(loop.iter)) not in _CANCELS_NO_TURN:
                    begins = _calls(function.body, "begin_shutdown")
                    assert any(call.lineno < loop.lineno for call in begins), function.name


def test_every_release_passes_whether_the_provider_finished() -> None:
    """From the lifecycle that owns the card, never a constant."""
    passed = [
        (path, function, {k.arg: ast.unparse(k.value) for k in node.keywords}.get("turn_finished"))
        for path, source in _shipped()
        if "release_turn_marker" in source
        for tree in [ast.parse(source)]
        for named in [{id(n) for n, _ in _references(tree, "release_turn_marker")}]
        for node, function in _nodes(tree)
        if isinstance(node, ast.Call) and id(node.func) in named
    ]
    held = "lifecycle_holder[0].turn_finished"
    assert sorted(passed) == [
        (f"{_DISCORD}/bot.py", "_orchestrate_observed_guarded", held),
        (f"{_DISCORD}/bot.py", "_run_continuation_turn_observed", held),
        (f"{_DISCORD}/wizard_submit.py", "run_wizard_submit_turn_observed", held),
        (f"{_SLACK}/app.py", "_run_continuation_turn_observed", held),
        (f"{_SLACK}/app.py", "_run_thread_turn_observed_guarded", held),
        (f"{_SLACK}/app.py", "_run_thread_turn_observed_guarded", held),
        (f"{_TEAMS}/app.py", "_settle", "turn_finished"),
        (f"{_WEB}/turns.py", "_admitted", "lifecycle.turn_finished"),
    ]


_STOP_PATHS = {
    "packages/adapters/discord/daimon/adapters/discord/bot.py": "_drain_and_close",
    "packages/adapters/slack/daimon/adapters/slack/app.py": "drain_and_close",
    "packages/adapters/teams/daimon/adapters/teams/app.py": "drain",
    "packages/adapters/web/daimon/adapters/web/turns.py": "drain",
}


@pytest.mark.parametrize(("path", "stop"), sorted(_STOP_PATHS.items()))
def test_a_process_marks_its_end_before_it_stops_or_waits_for_anything(
    path: str, stop: str
) -> None:
    [method] = [
        member
        for node in ast.parse((_ROOT / path).read_text()).body
        if isinstance(node, ast.ClassDef)
        for member in node.body
        if isinstance(member, ast.AsyncFunctionDef) and member.name == stop
    ]
    _docstring, first, *_rest = method.body
    assert _calls([first], "begin_shutdown")


def test_every_adapter_that_marks_turns_can_shut_down() -> None:
    begin = _callers("begin_shutdown") | _callers("cancel_for_shutdown")
    assert {Path(path).parent for path, _ in _MARKS} <= {Path(path).parent for path, _ in begin}
