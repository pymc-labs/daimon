"""Find every cold DM start caller, including wrappers that pass its result on."""

from __future__ import annotations

import ast
from collections import Counter
from collections.abc import Mapping
from dataclasses import dataclass
from functools import cache
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
DISCORD = "packages/adapters/discord/daimon/adapters/discord/commands/direct_messages.py"
SLACK = "packages/adapters/slack/daimon/adapters/slack/direct_messages.py"
CORE = "packages/core/daimon/core/direct_messages.py"
DEBOUNCE = "packages/core/daimon/core/dm_debounce.py"
TEAMS = "packages/adapters/teams/daimon/adapters/teams/app.py"
TEAMS_PICK = "packages/adapters/teams/daimon/adapters/teams/personal_chat.py"

# Raw reads identify the current route. Their callers below must check a held
# scope or workspace before using that row for a queued message.
RAW_CURRENT_READS = {
    f"{DISCORD}:DirectMessageCog._conversation": "identify the current route; callers check a held scope or workspace",
    f"{DISCORD}:DirectMessageCog._current_card": "show the active DM's server before a new choice",
    f"{DISCORD}:DirectMessageCog.start_private_answer": "compare the existing scope before replacing it",
}

CONVERSATION_READERS = {
    f"{DISCORD}:DirectMessageCog._show_form": "show the current route before a new choice",
    f"{DISCORD}:DirectMessageCog._make_move": "compare the requested move with the current scope",
    f"{DISCORD}:DirectMessageCog._restart": "read the scope the person asked to restart",
    f"{DISCORD}:DirectMessageCog.go_on": "require the continuation's saved scope",
    f"{DISCORD}:DirectMessageCog.on_message": "initial read, or compare the selected pick scope",
    f"{DISCORD}:DirectMessageCog._tell_refused": "avoid editing a card for a replaced scope",
    f"{DISCORD}:DirectMessageCog._reply": "require the held burst's workspace before each group",
}

# One row per settlement call shape; the count keeps repeated call sites visible.
BURST_SETTLEMENTS = Counter(
    {
        f"{DISCORD}:DirectMessageCog.on_message:self._bursts.end(burst)": 2,
        f"{DISCORD}:DirectMessageCog._finish_picker:burst.claim_pick(outcome, clicked=clicked)": 1,
        f"{DISCORD}:DirectMessageCog._finish_picker:self._bursts.detach(burst)": 1,
        f"{DISCORD}:DirectMessageCog._finish_picker:detached.release()": 1,
        f"{DISCORD}:DirectMessageCog._finish_picker.deliver:detached.close()": 1,
        f"{DISCORD}:DirectMessageCog._release_unsent_pick:self._bursts.detach(burst)": 1,
        f"{DISCORD}:DirectMessageCog._release_unsent_pick:burst.release()": 1,
        f"{DISCORD}:DirectMessageCog._release_unsent_pick.deliver:burst.close()": 1,
        f"{DISCORD}:DirectMessageCog._settle_lost_start:self._bursts.detach(burst)": 1,
        f"{DISCORD}:DirectMessageCog._settle_lost_start:detached.close()": 1,
        f"{SLACK}:handle_direct_message:bursts.end(burst)": 2,
        f"{SLACK}:_answer_burst:runtime.dm_bursts.end(burst)": 2,
        f"{SLACK}:_tell_lost_cold_start:runtime.dm_bursts.detach(burst)": 1,
        f"{SLACK}:_tell_lost_cold_start:detached.close()": 1,
        f"{SLACK}:_finish_picker:bursts.claim_card(card, burst, outcome, clicked=clicked)": 1,
        f"{SLACK}:_finish_picker.deliver:bursts.end(burst)": 1,
        f"{SLACK}:_finish_picker:bursts.detach(burst)": 1,
        f"{SLACK}:_finish_picker:burst.release()": 1,
        f"{TEAMS}:TeamsApp._answer_burst:self._dm_bursts.end(burst)": 2,
        f"{TEAMS}:TeamsApp.finish_dm_pick:self._dm_bursts.claim_card(card, burst, outcome, clicked=True)": 1,
        f"{TEAMS}:TeamsApp.finish_dm_pick:self._dm_bursts.refuse(burst)": 1,
        f"{TEAMS_PICK}:route_personal_chat:bursts.claim_card(card, burst, outcome)": 1,
        f"{TEAMS_PICK}:route_personal_chat:burst.end()": 1,
        f"{DEBOUNCE}:DmBursts.claim_card:burst.claim_pick(outcome)": 1,
        f"{DEBOUNCE}:DmBursts.claim_card:burst.claim_pick(outcome, clicked=True)": 1,
        f"{DEBOUNCE}:DmBursts.end:burst.close()": 1,
        f"{DEBOUNCE}:DmBursts.refuse:burst.refuse()": 1,
        f"{DEBOUNCE}:DmBursts.detach:burst.refuse()": 1,
        f"{DEBOUNCE}:DmBursts.detach:burst.end()": 1,
        f"{DEBOUNCE}:DmBursts.detach_card:burst.refuse()": 1,
        f"{DEBOUNCE}:DmBurst.refuse:self.end()": 1,
        f"{DEBOUNCE}:DmBurst.close:self.release()": 1,
        f"{DEBOUNCE}:DmBurst.release:self.end()": 1,
        f"{DEBOUNCE}:DmBurst._take:self.end()": 1,
    }
)

# Each adapter settlement owner must trace its object to an opened burst or
# the exact picker card. The settlement inventory above counts its call sites.
SETTLEMENT_ORIGINS = {
    f"{DISCORD}:DirectMessageCog.on_message": ("burst = self._bursts.open(burst_key, message)",),
    f"{DISCORD}:DirectMessageCog._finish_picker": ("burst = pending.burst",),
    f"{DISCORD}:DirectMessageCog._finish_picker.deliver": ("detached.close()",),
    f"{DISCORD}:DirectMessageCog._release_unsent_pick": ("burst: DmBurst",),
    f"{DISCORD}:DirectMessageCog._release_unsent_pick.deliver": ("burst.close()",),
    f"{DISCORD}:DirectMessageCog._settle_lost_start": ("self._bursts.detach(burst)",),
    f"{SLACK}:handle_direct_message": ("burst = bursts.open(key, event)",),
    f"{SLACK}:_answer_burst": ("burst: DmBurst",),
    f"{SLACK}:_tell_lost_cold_start": ("runtime.dm_bursts.detach(burst)",),
    f"{SLACK}:_finish_picker": ("bursts.claim_card(card, burst, outcome, clicked=clicked)",),
    f"{SLACK}:_finish_picker.deliver": ("bursts.end(burst)",),
    f"{TEAMS}:TeamsApp._answer_burst": ("burst = self._dm_bursts.open(key, held[0])",),
    f"{TEAMS}:TeamsApp.finish_dm_pick": ("card = (chat, pick_id)",),
    f"{TEAMS_PICK}:route_personal_chat": ("card = (chat, pick_id)",),
}


def _flow(owner: str, target: str, source: str, path: str = DISCORD) -> str:
    return f"{path}:{owner}->{path}:{target}:{source}"


# These are the argument edges between a held object's open/card binding and
# every helper that can end it. The scan below discovers the target methods
# from their DmBurst parameter, so a new forwarding call needs a row.
BURST_FORWARDING = Counter(
    {
        _flow("DirectMessageCog._discover", "DirectMessageCog._offer", "burst"): 1,
        _flow("DirectMessageCog._make_move", "DirectMessageCog._settle_lost_start", "burst"): 1,
        _flow("DirectMessageCog.on_message", "DirectMessageCog._open", "burst"): 1,
        _flow("DirectMessageCog.on_message", "DirectMessageCog._release_unsent_pick", "burst"): 1,
        _flow("DirectMessageCog.on_message.answer", "DirectMessageCog._answer", "burst"): 1,
        _flow("DirectMessageCog.on_message", "DirectMessageCog._settle_lost_start", "burst"): 1,
        _flow("DirectMessageCog._open", "DirectMessageCog._discover", "burst"): 1,
        _flow("DirectMessageCog._answer", "DirectMessageCog._reply", "burst"): 1,
        _flow("DirectMessageCog._reply", "DirectMessageCog._settle_lost_start", "burst"): 2,
        _flow("DirectMessageCog._reply", "DirectMessageCog._turns", "burst"): 1,
        _flow("DirectMessageCog._turns", "DirectMessageCog._make_move", "burst"): 1,
        _flow("handle_direct_message", "_answer_burst", "burst", SLACK): 1,
        _flow("_answer_burst", "_pick", "burst", SLACK): 1,
        _flow("_answer_burst", "_tell_lost_cold_start", "burst", SLACK): 1,
        _flow("_pick", "_finish_picker", "burst", SLACK): 3,
        _flow("handle_dm_agent_pick", "_finish_picker", "held", SLACK): 1,
        _flow("handle_dm_agent_pick.complete", "_finish_picker", "held", SLACK): 1,
        f"{TEAMS}:TeamsApp._answer_burst->{TEAMS_PICK}:route_personal_chat:burst": 1,
    }
)
OMITTED_BURST_ARGUMENTS = {
    (f"{DISCORD}:DirectMessageCog._pick", f"{DISCORD}:DirectMessageCog._make_move"),
    (f"{DISCORD}:DirectMessageCog.start_private_answer", f"{DISCORD}:DirectMessageCog._turns"),
}
BURST_BINDINGS = {
    f"{DISCORD}:DirectMessageCog._finish_picker": {"burst = pending.burst"},
    f"{TEAMS_PICK}:TeamsDmPick._on_action": {"burst = self._held(chat, pick_id)"},
    f"{DISCORD}:DirectMessageCog.on_message": {
        "burst := self._bursts.join(burst_key, message)",
        "burst = self._bursts.open(burst_key, message)",
    },
    f"{SLACK}:handle_direct_message": {"burst = bursts.open(key, event)"},
    f"{SLACK}:handle_dm_agent_pick": {"held = bursts.card_burst(card)"},
    f"{TEAMS}:TeamsApp._answer_burst": {"burst = self._dm_bursts.open(key, held[0])"},
}

# Every end is verified below against its actual handling code. A new caller
# must be classified before it can silently drop a lost result.
CALLER_ENDS = {
    f"{DISCORD}:DirectMessageCog._start": "passes loss onward; waiting messages released, person told once, loss logged at the end",
    f"{DISCORD}:DirectMessageCog._discover": "passes loss onward; waiting messages released, person told once, loss logged at the end",
    f"{DISCORD}:DirectMessageCog._open": "passes loss onward; waiting messages released, person told once, loss logged at the end",
    f"{DISCORD}:DirectMessageCog.on_message": "releases waiting messages, tells once, logs",
    f"{DISCORD}:DirectMessageCog._offer.start_pick": "passes lost to the picker settlement; releases, tells once, logs",
    f"{DISCORD}:DirectMessageCog._make_move": "releases waiting messages, tells once, logs",
    f"{DISCORD}:DirectMessageCog._restart": "no waiting messages; the restart card tells and the loss is logged",
    f"{DISCORD}:DirectMessageCog.start_private_answer": "no waiting messages; presser sees busy and its outcome is logged",
    f"{SLACK}:_start_cold": "passes loss onward; waiting messages released, person told once, loss logged at the end",
    f"{SLACK}:_answer_burst": "releases waiting messages, tells once, logs",
    f"{SLACK}:_start_dm_pick": "passes loss to the claimed picker ending",
}


@dataclass(frozen=True)
class Call:
    owner: str
    target: str
    node: ast.Call
    parent: ast.AST


def _production_sources() -> dict[str, str]:
    adapters = ROOT / "packages/adapters"
    paths = [
        path for path in adapters.rglob("*.py") if "daimon" in path.relative_to(adapters).parts
    ]
    paths += list((ROOT / "packages/core/daimon").rglob("*.py"))
    return {str(path.relative_to(ROOT)): path.read_text(encoding="utf-8") for path in paths}


def _module(path: str) -> str:
    parts = Path(path).parts
    return ".".join(parts[parts.index("daimon") :]).removesuffix(".py").removesuffix(".__init__")


def _import_names(node: ast.Import | ast.ImportFrom, path: str) -> dict[str, str]:
    if isinstance(node, ast.Import):
        return {
            alias.asname or alias.name.split(".")[0]: alias.name
            if alias.asname
            else alias.name.split(".")[0]
            for alias in node.names
        }
    module = node.module or ""
    if node.level:
        base = _module(path).split(".")[: -node.level]
        module = ".".join([*base, *([module] if module else [])])
    return {alias.asname or alias.name: f"{module}.{alias.name}" for alias in node.names}


def _analyze(sources: Mapping[str, str]) -> tuple[dict[str, ast.AST], list[Call], set[str]]:
    funcs: dict[str, ast.AST] = {}
    calls: list[Call] = []
    module_paths = {_module(path): path for path in sources if "daimon" in Path(path).parts}
    for path, source in sources.items():
        tree = ast.parse(source, filename=path)

        class Visit(ast.NodeVisitor):
            def __init__(self, path: str) -> None:
                self.path = path
                self.aliases: list[dict[str, str]] = [{}]
                self.scope: list[str] = []
                self.parents: list[ast.AST] = []

            def visit_ClassDef(self, node: ast.ClassDef) -> None:
                self.scope.append(node.name)
                self.aliases.append(self.aliases[-1].copy())
                self.generic_visit(node)
                self.aliases.pop()
                self.scope.pop()

            def visit_FunctionDef(self, node: ast.FunctionDef | ast.AsyncFunctionDef) -> None:
                self.scope.append(node.name)
                self.aliases.append(self.aliases[-1].copy())
                funcs[f"{self.path}:{'.'.join(self.scope)}"] = node
                self.generic_visit(node)
                self.aliases.pop()
                self.scope.pop()

            visit_AsyncFunctionDef = visit_FunctionDef

            def visit_Import(self, node: ast.Import) -> None:
                self.aliases[-1].update(_import_names(node, self.path))

            def visit_ImportFrom(self, node: ast.ImportFrom) -> None:
                self.aliases[-1].update(_import_names(node, self.path))

            def visit_Assign(self, node: ast.Assign) -> None:
                self.generic_visit(node)
                for target in node.targets:
                    if isinstance(target, ast.Name):
                        scope = f"{self.path}:{'.'.join(self.scope)}"
                        if isinstance(node.value, (ast.Name, ast.Attribute)):
                            self.aliases[-1][target.id] = _resolve(
                                node.value, scope, self.aliases[-1], module_paths
                            )
                        else:
                            self.aliases[-1].pop(target.id, None)

            def generic_visit(self, node: ast.AST) -> None:
                self.parents.append(node)
                super().generic_visit(node)
                self.parents.pop()

            def visit_Call(self, node: ast.Call) -> None:
                owner = f"{self.path}:{'.'.join(self.scope)}"
                target = _resolve(node.func, owner, self.aliases[-1], module_paths)
                statement = next(
                    (p for p in reversed(self.parents) if isinstance(p, ast.stmt)), node
                )
                calls.append(Call(owner, target, node, statement))
                self.generic_visit(node)

        Visit(path).visit(tree)

    # Resolve a call to a nested local wrapper from its nearest enclosing scope.
    resolved: list[Call] = []
    for call in calls:
        path, scope = call.owner.split(":", 1)
        if not isinstance(call.node.func, ast.Name) or call.target != f"{path}:{call.node.func.id}":
            resolved.append(call)
            continue
        name = call.node.func.id
        parents = scope.split(".")[:-1]
        candidates = [
            f"{path}:{'.'.join([*parents[:depth], name])}" for depth in range(len(parents), 0, -1)
        ]
        target = next((candidate for candidate in candidates if candidate in funcs), call.target)
        resolved.append(Call(call.owner, target, call.node, call.parent))
    calls = resolved

    seed = f"{CORE}:start_cold_dm"
    wrappers = {seed}
    by_owner: dict[str, list[Call]] = {}
    for call in calls:
        by_owner.setdefault(call.owner, []).append(call)
    # Reach a fixed point: wrapper of wrapper, including a wrapper in another module.
    while True:
        found = {
            key
            for key, owned in by_owner.items()
            if key in funcs
            and key not in wrappers
            and any(call.target in wrappers for call in owned)
            and not any(
                call.target.endswith(("._settle_lost_start", ":_tell_lost_cold_start"))
                for call in owned
            )
            and _returns_result(funcs[key], owned, wrappers)
        }
        if not found:
            break
        wrappers.update(found)
    return funcs, calls, wrappers


def _resolve(
    func: ast.expr, owner: str, aliases: Mapping[str, str], modules: Mapping[str, str]
) -> str:
    path, scope = owner.split(":", 1)
    if isinstance(func, ast.Name):
        name = func.id
        imported = aliases.get(name)
        if imported:
            if ":" in imported:
                return imported
            mod, _, member = imported.rpartition(".")
            if mod in modules:
                return f"{modules[mod]}:{member}"
        return f"{path}:{name}"
    if isinstance(func, ast.Attribute):
        chain: list[str] = []
        value: ast.expr = func
        while isinstance(value, ast.Attribute):
            chain.append(value.attr)
            value = value.value
        if isinstance(value, ast.Name):
            chain.append(value.id)
            chain.reverse()
            if chain[0] in {"self", "cls"} and len(chain) == 2:
                return f"{path}:{scope.split('.')[0]}.{chain[1]}"
            qualified = ".".join([aliases.get(chain[0], chain[0]), *chain[1:]])
            mod, _, member = qualified.rpartition(".")
            if mod in modules:
                return f"{modules[mod]}:{member}"
        return f"{path}:{ast.unparse(func)}"
    return f"{path}:{ast.unparse(func)}"


def _local_nodes(node: ast.AST) -> list[ast.AST]:
    result: list[ast.AST] = []

    def walk(item: ast.AST) -> None:
        result.append(item)
        for child in ast.iter_child_nodes(item):
            if isinstance(child, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
                continue
            walk(child)

    walk(node)
    return result


def _returns_result(node: ast.AST, calls: list[Call], wrappers: set[str]) -> bool:
    local = _local_nodes(node)
    source_calls = {id(call.node) for call in calls if call.target in wrappers}
    if not source_calls:
        return False
    variables: set[str] = set()

    def carries(value: ast.AST) -> bool:
        return any(
            id(item) in source_calls or isinstance(item, ast.Name) and item.id in variables
            for item in _local_nodes(value)
        )

    for item in local:
        if isinstance(item, ast.Assign) and carries(item.value):
            targets = item.targets
        elif (
            isinstance(item, (ast.AnnAssign, ast.NamedExpr))
            and item.value is not None
            and carries(item.value)
        ):
            targets = [item.target]
        else:
            continue
        variables.update(
            name.id
            for target in targets
            for name in _local_nodes(target)
            if isinstance(name, ast.Name)
        )

    def returned(value: ast.AST) -> bool:
        if isinstance(value, ast.Name):
            return value.id in variables
        if isinstance(value, ast.Call):
            return id(value) in source_calls
        if isinstance(value, ast.Await):
            return returned(value.value)
        if isinstance(value, ast.IfExp):
            return returned(value.body) or returned(value.orelse)
        return False

    return any(
        isinstance(item, ast.Return) and item.value is not None and returned(item.value)
        for item in local
    )


def _call_is_discarded(call: Call) -> bool:
    # An awaited call used as a statement also discards its result.
    value = call.parent.value if isinstance(call.parent, ast.Expr) else None
    return value is call.node or isinstance(value, ast.Await) and value.value is call.node


def _end_for(key: str, funcs: Mapping[str, ast.AST], calls: list[Call], wrappers: set[str]) -> str:
    node = funcs[key]
    local = _local_nodes(node)
    targets = {call.target for call in calls if call.owner == key}
    if key in wrappers and key != f"{CORE}:start_cold_dm":
        return "passes loss onward; waiting messages released, person told once, loss logged at the end"
    if any(
        target.endswith(("._settle_lost_start", ":_tell_lost_cold_start", ":_finish_picker"))
        for target in targets
    ):
        if key.endswith("._offer.start_pick"):
            return "passes lost to the picker settlement; releases, tells once, logs"
        return "releases waiting messages, tells once, logs"
    if key.endswith("._offer.start_pick"):
        # The nested choose() settles this pick through the picker ending.
        prefix = key.rsplit(".", 1)[0]
        if any(
            call.owner == f"{prefix}.choose.complete" and call.target.endswith("._settle")
            for call in calls
        ):
            return "passes lost to the picker settlement; releases, tells once, logs"
    if key == f"{SLACK}:_start_dm_pick":
        assert (
            "if started is None:\n        return (PickOutcome.LOST, COLD_DM_START_LOST)"
            in ast.unparse(node)
        )
        assert any(
            call.owner == f"{SLACK}:handle_dm_agent_pick.complete"
            and call.target == f"{SLACK}:_finish_picker"
            for call in calls
        )
        return "passes loss to the claimed picker ending"
    if key.endswith("._restart") and any(target.endswith("._suppress") for target in targets):
        return "no waiting messages; the restart card tells and the loss is logged"
    if key.endswith(".start_private_answer") and any(
        isinstance(item, ast.Constant) and item.value == "busy" for item in local
    ):
        presser = funcs[
            "packages/adapters/discord/daimon/adapters/discord/private_answer.py:press_private_answer"
        ]
        presser_code = ast.unparse(presser)
        assert "outcome == 'busy'" in presser_code and "private_answer.pressed" in presser_code
        return "no waiting messages; presser sees busy and its outcome is logged"
    raise AssertionError(f"{key} has no code-backed end for a lost start")


def _check_sources(sources: Mapping[str, str], expected: Mapping[str, str]) -> None:
    funcs, calls, wrappers = _analyze(sources)
    _check_inventory(funcs, calls, wrappers, expected)


def _check_inventory(
    funcs: Mapping[str, ast.AST], calls: list[Call], wrappers: set[str], expected: Mapping[str, str]
) -> None:
    followed = [call for call in calls if call.target in wrappers]
    discarded = [call.owner for call in followed if _call_is_discarded(call)]
    assert not discarded, f"lost start result discarded: {discarded}"
    actual = {call.owner for call in followed}
    assert actual == set(expected), f"unlisted cold start callers: {actual ^ set(expected)}"
    assert {key: _end_for(key, funcs, calls, wrappers) for key in actual} == expected


@cache
def _inventory() -> tuple[dict[str, ast.AST], list[Call], set[str]]:
    return _analyze(_production_sources())


def test_every_cold_start_caller_carries_its_lost_result() -> None:
    funcs, calls, wrappers = _inventory()
    _check_inventory(funcs, calls, wrappers, CALLER_ENDS)


def test_private_adapters_list_every_raw_route_read() -> None:
    _, calls, _ = _inventory()
    actual = {
        call.owner
        for call in calls
        if call.target.endswith(":get_conversation")
        and call.owner.split(":", 1)[0] in {DISCORD, SLACK}
    }
    assert actual == set(RAW_CURRENT_READS)


def test_every_raw_conversation_reader_has_a_scope_or_workspace_end() -> None:
    funcs, calls, _ = _inventory()
    actual = {
        call.owner for call in calls if call.target == f"{DISCORD}:DirectMessageCog._conversation"
    }
    assert actual == set(CONVERSATION_READERS)
    reply = ast.unparse(funcs[f"{DISCORD}:DirectMessageCog._reply"])
    assert "conversation.tenant_id != tenant_id" in reply
    assert "await self._settle_lost_start(" in reply
    on_message = ast.unparse(funcs[f"{DISCORD}:DirectMessageCog.on_message"])
    assert "found.scope_id != selected_scope" in on_message


def _settlement_calls(calls: list[Call]) -> Counter[str]:
    actual: Counter[str] = Counter()
    for call in calls:
        func = call.node.func
        if not isinstance(func, ast.Attribute):
            continue
        receiver = ast.unparse(func.value)
        manager = receiver.endswith(("bursts", "_bursts"))
        object_call = receiver in {"burst", "detached"} or (
            receiver == "self" and call.owner.startswith(f"{DEBOUNCE}:DmBurst.")
        )
        settling = manager and func.attr in {
            "end",
            "detach",
            "refuse",
            "refuse_card",
            "detach_card",
            "refuse_and_end",
            "claim_card",
        }
        direct = object_call and func.attr in {"end", "close", "release", "refuse", "claim_pick"}
        if not (settling or direct):
            continue
        if settling:
            card = func.attr.endswith("_card")
            assert len(call.node.args) == (3 if func.attr == "claim_card" else 2 if card else 1)
            held = call.node.args[1 if card else 0]
            assert isinstance(held, ast.Name) and held.id in {"burst", "held"}, (
                f"burst settlement must carry its object: {call.owner}:{call.node.lineno}"
            )
        else:
            assert len(call.node.args) == (1 if func.attr == "claim_pick" else 0)
        actual[f"{call.owner}:{ast.unparse(call.node)}"] += 1
    return actual


def _burst_parameter(node: ast.AST) -> int | None:
    assert isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef))
    positional = node.args.posonlyargs + node.args.args
    all_args = positional + node.args.kwonlyargs
    if not any(
        arg.arg == "burst"
        and arg.annotation is not None
        and "DmBurst" in ast.unparse(arg.annotation)
        for arg in all_args
    ):
        return None
    return next((index for index, arg in enumerate(positional) if arg.arg == "burst"), -1)


def _burst_argument(call: Call, node: ast.AST) -> ast.expr | None:
    named = next((kw.value for kw in call.node.keywords if kw.arg == "burst"), None)
    if named is not None:
        return named
    index = _burst_parameter(node)
    if index is None or index < 0:
        return None
    if (
        isinstance(call.node.func, ast.Attribute)
        and isinstance(call.node.func.value, ast.Name)
        and call.node.func.value.id in {"self", "cls"}
    ):
        index -= 1  # a bound method does not pass its self argument
    return call.node.args[index] if 0 <= index < len(call.node.args) else None


def _burst_assignments(node: ast.AST) -> set[str]:
    found: set[str] = set()
    for item in _local_nodes(node):
        if isinstance(item, ast.NamedExpr) and isinstance(item.target, ast.Name):
            if item.target.id in {"burst", "held"}:
                found.add(f"{item.target.id} := {ast.unparse(item.value)}")
        elif isinstance(item, (ast.Assign, ast.AnnAssign)):
            targets = item.targets if isinstance(item, ast.Assign) else [item.target]
            if any(
                isinstance(target, ast.Name) and target.id in {"burst", "held"}
                for target in targets
            ):
                found.add(ast.unparse(item))
    return found


def _assert_burst_flow(funcs: Mapping[str, ast.AST], calls: list[Call]) -> None:
    actual: Counter[str] = Counter()
    omitted: set[tuple[str, str]] = set()
    for call in calls:
        target = funcs.get(call.target)
        if target is None or _burst_parameter(target) is None:
            continue
        if not call.owner.startswith((f"{DISCORD}:", f"{SLACK}:", f"{TEAMS}:", f"{TEAMS_PICK}:")):
            continue
        argument = _burst_argument(call, target)
        if argument is None:
            omitted.add((call.owner, call.target))
        else:
            actual[f"{call.owner}->{call.target}:{ast.unparse(argument)}"] += 1
    expected = Counter(
        {
            edge: count
            for edge, count in BURST_FORWARDING.items()
            if edge.split(":", 1)[0] in {path.split(":", 1)[0] for path in funcs}
        }
    )
    assert actual == expected, (
        f"held-burst forwarding changed: {actual - expected}, {expected - actual}"
    )
    assert omitted == {
        edge
        for edge in OMITTED_BURST_ARGUMENTS
        if edge[0].split(":", 1)[0] in {path.split(":", 1)[0] for path in funcs}
    }
    owners = {edge.split("->", 1)[0] for edge in actual} | (
        funcs.keys() & SETTLEMENT_ORIGINS.keys()
    )
    for owner in owners:
        assert _burst_assignments(funcs[owner]) == BURST_BINDINGS.get(owner, set()), owner
    # A pick's pending object is built from the offered burst and is the same
    # object handed into the settle helper after its click.
    if f"{DISCORD}:DirectMessageCog._offer" in funcs:
        offer = ast.unparse(funcs[f"{DISCORD}:DirectMessageCog._offer"])
        assert "_PendingSelection(message, monotonic() + SELECTION_SECONDS, burst=burst)" in offer
        assert "self._settle(pending, row, clicked=True)" in offer


def test_every_burst_settlement_holds_its_own_object() -> None:
    funcs, calls, _ = _inventory()
    assert _settlement_calls(calls) == BURST_SETTLEMENTS
    _assert_burst_flow(funcs, calls)
    owners = {
        entry.rsplit(":", 1)[0]
        for entry in _settlement_calls(calls)
        if not entry.startswith(f"{DEBOUNCE}:")
    }
    assert owners == set(SETTLEMENT_ORIGINS)
    for owner, source_steps in SETTLEMENT_ORIGINS.items():
        code = ast.unparse(funcs[owner])
        for step in source_steps:
            assert step in code, f"{owner} lost its held-object source: {step}"

    slack_handler = ast.unparse(funcs[f"{SLACK}:handle_direct_message"])
    slack_answer = ast.unparse(funcs[f"{SLACK}:_answer_burst"])
    slack_pick = ast.unparse(funcs[f"{SLACK}:_pick"])
    assert "_answer_burst(runtime, client, burst, key" in slack_handler
    assert "_pick(runtime, client, burst, key" in slack_answer
    assert "runtime.dm_bursts.remember_card(card, burst)" in slack_pick
    _assert_slack_card_origin(funcs[f"{SLACK}:handle_dm_agent_pick"])

    discord_offer = ast.unparse(funcs[f"{DISCORD}:DirectMessageCog._offer"])
    discord_settle = ast.unparse(funcs[f"{DISCORD}:DirectMessageCog._settle"])
    assert "burst=burst" in discord_offer
    assert "self._finish_picker(pending," in discord_settle
    teams_pick = ast.unparse(funcs[f"{TEAMS_PICK}:TeamsDmPick._on_action"])
    assert "burst = self._held(chat, pick_id)" in teams_pick
    assert "self._finish(chat, pick_id, burst, outcome)" in teams_pick
    teams_getter = ast.unparse(funcs[f"{TEAMS}:TeamsApp.held_dm_pick"])
    assert "self._dm_bursts.card_burst((chat, pick_id))" in teams_getter
    teams_offer = ast.unparse(funcs[f"{TEAMS_PICK}:route_personal_chat"])
    assert "pick_id = uuid.uuid4().hex" in teams_offer
    assert "pick_id=pick_id" in teams_offer
    assert "bursts.remember_card(card, burst)" in teams_offer
    assert "bursts.forget_card(card, burst)" in teams_offer


def _assert_slack_card_origin(handler: ast.AST) -> None:
    code = ast.unparse(handler)
    assert "card = (team_id, channel_id, user_id, message_ts)" in code
    assert "held = bursts.card_burst(card)" in code
    assert "_finish_picker(runtime, client, card, held," in code


def test_a_by_person_slack_pick_lookup_fails_the_source_scan() -> None:
    source = (ROOT / SLACK).read_text(encoding="utf-8")
    mutated = source.replace(
        "held = bursts.card_burst(card)",
        "held = bursts._open.get((team_id, channel_id, user_id))",
    )
    assert mutated != source
    funcs, _, _ = _analyze({SLACK: mutated})
    with pytest.raises(AssertionError):
        _assert_slack_card_origin(funcs[f"{SLACK}:handle_dm_agent_pick"])


@pytest.mark.parametrize("forwarder", ["_reply", "_answer", "_settle_lost_start"])
def test_a_discord_registry_lookup_cannot_replace_the_forwarded_burst(forwarder: str) -> None:
    source = (ROOT / DISCORD).read_text(encoding="utf-8")
    if forwarder == "_reply":
        old = "burst=burst,\n                )\n                return expected_scope_id, tenant_id"
        new = "burst=self._bursts._open.get((message.author.id, message.channel.id)),\n                )\n                return expected_scope_id, tenant_id"
    elif forwarder == "_settle_lost_start":
        old = "detached = self._bursts.detach(burst) if burst is not None else None"
        new = (
            "burst = self._bursts._open.get((message.author.id, message.channel.id))\n        "
            + old
        )
    else:
        old = "burst=burst,\n                follow=follow,"
        new = "burst=self._bursts._open.get((first.author.id, first.channel.id)),\n                follow=follow,"
    mutated = source.replace(old, new, 1)
    assert mutated != source
    funcs, calls, _ = _analyze({DISCORD: mutated})
    with pytest.raises(AssertionError):
        _assert_burst_flow(funcs, calls)


def test_a_settled_burst_cannot_dispatch_another_selected_group() -> None:
    funcs, _, _ = _inventory()
    join = ast.unparse(funcs[f"{DEBOUNCE}:DmBursts.join"])
    add = ast.unparse(funcs[f"{DEBOUNCE}:DmBurst.add"])
    assert "burst.closed" in join
    assert "if self.closed:" in add
    transition = ast.unparse(funcs[f"{DEBOUNCE}:DmBurst._transition"])
    assert "(self._phase, phase) not in" in transition
    assert "(BurstPhase.WAITING, BurstPhase.ANSWERING)" in transition
    assert "(BurstPhase.WAITING, BurstPhase.ENDED)" in transition
    assert "(BurstPhase.ANSWERING, BurstPhase.ENDED)" in transition
    assert "self._phase = phase" in transition
    card_burst = ast.unparse(funcs[f"{DEBOUNCE}:DmBursts.card_burst"])
    refuse_card = ast.unparse(funcs[f"{DEBOUNCE}:DmBursts.refuse_card"])
    detach_card = ast.unparse(funcs[f"{DEBOUNCE}:DmBursts.detach_card"])
    detach = ast.unparse(funcs[f"{DEBOUNCE}:DmBursts.detach"])
    assert "burst.phase is BurstPhase.WAITING" in card_burst
    assert "self.card_burst(card) is not burst" in refuse_card
    assert "self.card_burst(card) is not burst" in detach_card
    assert "burst.end()" in detach and "self._remove(burst)" in detach
    take = ast.unparse(funcs[f"{DEBOUNCE}:DmBurst._take"])
    assert "if self.closed:" in take and "return []" in take
    assert "self.end()" in take
    answer = funcs[f"{DEBOUNCE}:DmBurst.answer"]
    assert isinstance(answer, ast.AsyncFunctionDef)
    answer_text = ast.unparse(answer)
    assert answer_text.index("await self._take(seconds)") < answer_text.index(
        "_transition(BurstPhase.ANSWERING)"
    )
    loops = [
        item
        for item in _local_nodes(answer)
        if isinstance(item, ast.For) and "split_approvals" in ast.unparse(item.iter)
    ]
    assert len(loops) == 1
    body = loops[0].body
    assert isinstance(body[0], ast.If) and ast.unparse(body[0].test) == "self.closed"
    dispatch = next(
        index
        for index, item in enumerate(body)
        if isinstance(item, ast.Expr) and "answer_group(group)" in ast.unparse(item)
    )
    after = ast.unparse(ast.Module(body=body[dispatch + 1 :], type_ignores=[]))
    assert after.index("self.unanswered =") < after.rindex("if self.closed:")


def test_discord_keeps_the_held_workspace_until_a_requested_move() -> None:
    funcs, calls, _ = _inventory()
    first = ast.unparse(funcs[f"{DISCORD}:DirectMessageCog.on_message"])
    reply = ast.unparse(funcs[f"{DISCORD}:DirectMessageCog._reply"])
    assert "scope_id, tenant_id = await self._answer(" in first
    assert "conversation.tenant_id != tenant_id" in reply
    assert "return (answered.scope_id, answered.tenant_id)" in reply
    picker = f"{DISCORD}:DirectMessageCog._offer.start_pick"
    targets = {call.target for call in calls if call.owner == picker}
    assert f"{CORE}:winning_cold_dm" in targets
    assert f"{DISCORD}:DirectMessageCog._conversation" not in targets


def test_by_key_burst_settlement_fails_the_scan() -> None:
    source = {
        "packages/adapters/slack/daimon/extra.py": """
async def caller(bursts, key):
    await bursts.end(key)
"""
    }
    _, calls, _ = _analyze(source)
    with pytest.raises(AssertionError, match="burst settlement must carry its object"):
        _settlement_calls(calls)


def test_lost_settlers_detach_every_index_before_awaiting() -> None:
    funcs, calls, _ = _inventory()
    for key in (f"{DISCORD}:DirectMessageCog._settle_lost_start", f"{SLACK}:_tell_lost_cold_start"):
        node = funcs[key]
        statements = _local_nodes(node)
        first_await = min(item.lineno for item in statements if isinstance(item, ast.Await))
        targets = {
            call.target for call in calls if call.owner == key and call.node.lineno < first_await
        }
        assert any(target.endswith(".detach") for target in targets), key


def test_lost_paths_only_use_the_shared_settlers() -> None:
    funcs, calls, _ = _inventory()
    # Each lost branch owns a single settlement call. Its release and notice
    # happen in that helper, before the first await.
    for key, marker, helper in (
        (f"{DISCORD}:DirectMessageCog.on_message", "lost_start is not None", "_settle_lost_start"),
        (f"{DISCORD}:DirectMessageCog._make_move", "lost or failed", "_settle_lost_start"),
        (f"{SLACK}:_answer_burst", "conversation is None", "_tell_lost_cold_start"),
    ):
        branches = [
            item
            for item in _local_nodes(funcs[key])
            if isinstance(item, ast.If) and marker in ast.unparse(item.test)
        ]
        assert branches, key
        for branch in branches:
            body_ids = {id(item) for statement in branch.body for item in _local_nodes(statement)}
            names = [
                call.target.rsplit(".", 1)[-1].rsplit(":", 1)[-1]
                for call in calls
                if call.owner == key and id(call.node) in body_ids
            ]
            assert helper in names, key
            assert not ({"_drop", "_tell_dropped", "detach"} & set(names)), key

    for key, claim in (
        (f"{DISCORD}:DirectMessageCog._finish_picker", "burst.claim_pick"),
        (f"{SLACK}:_finish_picker", "bursts.claim_card"),
    ):
        node = funcs[key]
        first_await = min(n.lineno for n in _local_nodes(node) if isinstance(n, ast.Await))
        assert any(
            ast.unparse(call.node.func) == claim and call.node.lineno < first_await
            for call in calls
            if call.owner == key
        ), key


def test_new_transitive_wrapper_needs_an_end_row() -> None:
    source = {
        CORE: "async def start_cold_dm(): pass",
        "packages/adapters/slack/daimon/extra.py": """
from daimon.core.direct_messages import start_cold_dm
async def first(): return await start_cold_dm()
async def second():
    found: object = await first()
    return found
async def caller():
    if (result := await second()) is None: return None
    return result
""",
    }
    try:
        _check_sources(source, {})
    except AssertionError as exc:
        assert "unlisted cold start callers" in str(exc)
    else:
        raise AssertionError("a new wrapper was not found")


def test_discarded_transitive_wrapper_result_fails() -> None:
    source = {
        CORE: "async def start_cold_dm(): pass",
        "packages/adapters/slack/daimon/extra.py": """
from daimon.core.direct_messages import start_cold_dm
async def first(): return await start_cold_dm()
""",
        "packages/adapters/slack/daimon/forward.py": """
from .extra import first
async def second(): return await first()
async def caller(): await second()
""",
    }
    try:
        _check_sources(source, {})
    except AssertionError as exc:
        assert "lost start result discarded" in str(exc)
    else:
        raise AssertionError("a discarded wrapper result was not found")


@pytest.mark.parametrize(
    "body",
    [
        """async def caller():
    from daimon.core.direct_messages import start_cold_dm
    await start_cold_dm()
""",
        """import daimon.core.direct_messages
async def caller():
    await daimon.core.direct_messages.start_cold_dm()
""",
    ],
    ids=["function-local-import", "fully-qualified-call"],
)
def test_discarded_import_forms_fail(body: str) -> None:
    source = {
        CORE: "async def start_cold_dm(): pass",
        "packages/adapters/slack/daimon/extra.py": body,
    }
    with pytest.raises(AssertionError, match="lost start result discarded"):
        _check_sources(source, {})


_PICK_WRITERS = {
    f"{DISCORD}:DirectMessageCog._offer.start_pick": f"{DISCORD}:DirectMessageCog._offer.choose.complete",
    f"{SLACK}:_start_dm_pick": f"{SLACK}:handle_dm_agent_pick.complete",
    f"{TEAMS_PICK}:TeamsDmPick._start_pick": f"{TEAMS_PICK}:TeamsDmPick._on_action.complete",
}
_PICK_RESERVATIONS = {
    f"{DISCORD}:DirectMessageCog._offer.choose": "burst.begin_pick()",
    f"{SLACK}:handle_dm_agent_pick": "bursts.begin_card_pick(card, held)",
    f"{TEAMS_PICK}:TeamsDmPick._on_action": "self._begin(chat, pick_id, burst)",
}


def _assert_picker_writers(funcs: Mapping[str, ast.AST], calls: list[Call]) -> None:
    for writer, allowed in _PICK_WRITERS.items():
        assert [call.owner for call in calls if call.target == writer] == [allowed], writer
    assert {call.owner for call in calls if call.target == f"{TEAMS_PICK}:_pin"} == {
        f"{TEAMS_PICK}:route_personal_chat",
        f"{TEAMS_PICK}:TeamsDmPick._start_pick",
    }
    for handler, reserve in _PICK_RESERVATIONS.items():
        statements = _local_nodes(funcs[handler])
        retained = [
            node
            for node in statements
            if isinstance(node, ast.Call) and ast.unparse(node) == "retain_pick(complete())"
        ]
        guards = [
            node
            for node in statements
            if isinstance(node, ast.If) and ast.unparse(node.test) == f"not {reserve}"
        ]
        assert len(guards) == len(retained) == 1, handler
        assert isinstance(guards[0].body[-1], ast.Return), handler
        assert guards[0].lineno < retained[0].lineno, handler


def test_only_the_reserved_click_can_call_each_picker_writer() -> None:
    funcs, calls, _ = _inventory()
    _assert_picker_writers(funcs, calls)


@pytest.mark.parametrize(
    "extra",
    [
        """async def another_handler(runtime, client, card):
    write = _start_dm_pick
    await write(runtime, client, card, "daimon")
""",
        """async def helper(runtime, client, card):
    await _start_dm_pick(runtime, client, card, "daimon")
async def another_handler(runtime, client, card):
    await helper(runtime, client, card)
""",
        """async def another_handler(runtime, client, card):
    await _start_dm_pick(runtime, client, card, "daimon")
""",
    ],
    ids=["aliased-writer", "helper", "another-caller"],
)
def test_picker_writer_scan_rejects_an_unreserved_call(extra: str) -> None:
    sources = {
        path: (ROOT / path).read_text(encoding="utf-8") for path in (DISCORD, SLACK, TEAMS_PICK)
    }
    sources[SLACK] += "\n" + extra
    funcs, calls, _ = _analyze(sources)
    with pytest.raises(AssertionError, match="_start_dm_pick"):
        _assert_picker_writers(funcs, calls)
