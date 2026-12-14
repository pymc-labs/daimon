"""Every writer of the tool rule table goes through `daimon.core.rule_settings`.

Found from the code (AST), outside the store and `rule_settings`: each call of the rule
store's writers (through any import, alias or assignment, called or passed as a value); each
insert, update or delete of the rule models and each construction of one (through any
import, alias or assignment); and each string that names a rule table as a word (SQL text,
f-string parts included; docstrings excepted). Each fails unless listed with its reason.
`rule_settings.save` and `copy_rules` read the switch, so a writer through them goes by Space
at On and by agent below it (the behaviour is in `test_space_reads.py`).

Not found: a write of a row object fetched elsewhere (`session.delete(row)`, an attribute set
on a loaded row), a table name assembled from pieces at run time, and the sweeps over every
table of a workspace (`stores.tenant_retirement`), which remove or scrub all its rows.

Each chat app's "Always allow" press saves through one helper,
`posted_controls.tool_rule_confirmation.save_always_allow`, which decides the card's place
again at the press (`rule_settings.card_home`): every adapter module that posts a card
with a rule on it calls that helper and writes no rule itself.
"""

from __future__ import annotations

import ast
import re
from pathlib import Path

ROOT = Path(__file__).parents[3] / "packages"
STORE = "daimon.core.stores.agent_tool_rules"
#: The rule store's writers.
WRITERS = frozenset({"set_rule", "clear_rule", "copy_rules", "set_space_rule"})
TABLES = ("agent_tool_rules", "agent_tool_rule_history")
_TABLE_WORD = re.compile(r"\b(" + "|".join(TABLES) + r")\b")
MODELS = frozenset({"AgentToolRuleRecord", "AgentToolRuleHistoryRecord"})
_SQL_WRITES = frozenset({"insert", "update", "delete"})
#: Where the writers may be called: the store, and the one home of rule settings.
HOMES = frozenset(
    {"core/daimon/core/stores/agent_tool_rules.py", "core/daimon/core/rule_settings.py"}
)

#: Writers of the rule rows that keep the agent key, and why. Each follows an agent that
#: already owns its rows; none decides where a rule holds.
KEPT: dict[tuple[str, str], str] = {
    ("core/daimon/core/stores/agent_rekey.py", "agent_tool_rules"): (
        "an agent's new provider id: its rows keep their Space and follow the agent"
    ),
    ("core/daimon/core/stores/agent_rekey.py", "agent_tool_rule_history"): (
        "named only to be left as it is: the history keeps the agent id it was written with"
    ),
    ("core/daimon/core/stores/agent_rename.py", "agent_tool_rules"): (
        "an agent's new name on its rows: the Space and the rules are unchanged"
    ),
}

#: Where a table is named in a string without being written, and why.
NAMES_ONLY: dict[str, str] = {"core/daimon/core/_models.py": "the models' own table names"}


def _product_files() -> list[Path]:
    return [
        *(ROOT / "core").glob("daimon/**/*.py"),
        *(ROOT / "adapters").glob("*/daimon/**/*.py"),
    ]


def _module(path: Path) -> str:
    parts = path.relative_to(ROOT).parts
    return ".".join(parts[parts.index("daimon") :])[:-3]


def _docstrings(tree: ast.Module) -> set[int]:
    found: set[int] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Module | ast.ClassDef | ast.FunctionDef | ast.AsyncFunctionDef):
            first = node.body[0] if node.body else None
            if isinstance(first, ast.Expr) and isinstance(first.value, ast.Constant):
                found.add(id(first.value))
    return found


class _Writes(ast.NodeVisitor):
    """A module's writes of the rule table (see the module docstring)."""

    def __init__(self, module: str, is_package: bool, docstrings: set[int]) -> None:
        self.module, self.is_package, self.docstrings = module, is_package, docstrings
        self.bound: dict[str, str] = {}
        self.found: list[str] = []

    def visit_Import(self, node: ast.Import) -> None:
        for alias in node.names:
            self.bound[alias.asname or alias.name.partition(".")[0]] = (
                alias.name if alias.asname else alias.name.partition(".")[0]
            )

    def visit_ImportFrom(self, node: ast.ImportFrom) -> None:
        base = node.module or ""
        if node.level:
            package = self.module.split(".")
            package = package if self.is_package else package[:-1]
            package = package[: len(package) - node.level + 1]
            base = ".".join([*package, *([base] if base else [])])
        for alias in node.names:
            self.bound[alias.asname or alias.name] = f"{base}.{alias.name}"

    def _bind(self, target: ast.expr, value: ast.expr | None) -> None:
        if isinstance(target, ast.Name) and value is not None:
            dotted = self._dotted(value)
            if dotted is not None:
                self.bound[target.id] = dotted

    def visit_Assign(self, node: ast.Assign) -> None:
        for target in node.targets:
            self._bind(target, node.value)
        self.generic_visit(node)

    def visit_AnnAssign(self, node: ast.AnnAssign) -> None:
        self._bind(node.target, node.value)
        self.generic_visit(node)

    def _dotted(self, node: ast.expr) -> str | None:
        parts: list[str] = []
        while isinstance(node, ast.Attribute):
            parts.append(node.attr)
            node = node.value
        if not isinstance(node, ast.Name):
            return None
        root = self.bound.get(node.id, node.id if node.id in MODELS else None)
        return None if root is None else ".".join([root, *reversed(parts)])

    def _writer(self, node: ast.expr) -> str | None:
        dotted = self._dotted(node) or ""
        module, _, name = dotted.rpartition(".")
        return name if module == STORE and name in WRITERS else None

    def _model(self, node: ast.expr) -> str | None:
        """The rule model `node` names, through any alias, or its `__table__`."""
        dotted = (self._dotted(node) or "").removesuffix(".__table__")
        name = dotted.rpartition(".")[2]
        return name if name in MODELS else None

    def visit_Call(self, node: ast.Call) -> None:
        func = node.func
        if (name := self._writer(func)) is not None:
            self.found.append(name)
        callee = func.attr if isinstance(func, ast.Attribute) else ""
        callee = callee or (func.id if isinstance(func, ast.Name) else "")
        if callee in _SQL_WRITES:
            # `update(Model)`, or `Model.__table__.update()`.
            target = isinstance(func, ast.Attribute) and self._model(func.value)
            for model in [target] if target else [self._model(a) for a in node.args]:
                if model:
                    self.found.append(f"{callee}({model})")
        if (model := self._model(func)) is not None:
            self.found.append(f"{model}(...)")
        if callee == "getattr" and node.args and self._dotted(node.args[0]) == STORE:
            self.found.append("getattr")
        self.generic_visit(node)

    def visit_Attribute(self, node: ast.Attribute) -> None:
        # A writer passed as a value, not called.
        if isinstance(node.ctx, ast.Load) and (name := self._writer(node)) is not None:
            self.found.append(f"{name} (as a value)")
        self.generic_visit(node)

    def visit_Constant(self, node: ast.Constant) -> None:
        if isinstance(node.value, str) and id(node) not in self.docstrings:
            self.found.extend(_TABLE_WORD.findall(node.value))


def _writes(path: Path, module: str | None = None) -> list[str]:
    tree = ast.parse(path.read_text())
    scan = _Writes(module or _module(path), path.name == "__init__.py", _docstrings(tree))
    scan.visit(tree)
    # A call is also an attribute load: count each writer once per call.
    calls = [w for w in scan.found if not w.endswith("(as a value)")]
    values = [w for w in scan.found if w.endswith("(as a value)")]
    passed = [v for v in values if v.removesuffix(" (as a value)") not in calls]
    return calls + passed


def _scan(tmp_path: Path, source: str) -> list[str]:
    path = tmp_path / "daimon" / "core" / "hiding.py"
    path.parent.mkdir(parents=True)
    path.write_text(source)
    return sorted(_writes(path, "daimon.core.hiding"))


def test_the_scan_finds_the_stores_writers_through_any_alias(tmp_path: Path) -> None:
    found = _scan(
        tmp_path,
        "from daimon.core.stores import agent_tool_rules as rules\n"
        "from .stores.agent_tool_rules import clear_rule\n"
        "write = rules.set_rule\n"
        "async def a(s):\n"
        "    await write()\n"
        "    await clear_rule()\n"
        "    hook(rules.copy_rules)\n"
        "    return getattr(rules, 'set_space_rule')\n",
    )
    assert found == sorted(["set_rule", "clear_rule", "copy_rules (as a value)", "getattr"])


def test_the_scan_finds_a_writer_that_only_writes_sql(tmp_path: Path) -> None:
    """A table named as a word inside SQL text, an f-string's literal part included; a
    docstring that names it is not a write."""
    found = _scan(
        tmp_path,
        '"""Moves rows of agent_tool_rules."""\n'
        "from sqlalchemy import text\n"
        "async def a(s, x):\n"
        '    """Writes agent_tool_rules."""\n'
        "    await s.execute(text(\"UPDATE agent_tool_rules SET rule = 'allow'\"))\n"
        '    await s.execute(text(f"DELETE FROM agent_tool_rule_history WHERE id = {x}"))\n'
        '    await s.execute(text("UPDATE my_agent_tool_rules_copy SET x = 1"))\n',
    )
    assert found == ["agent_tool_rule_history", "agent_tool_rules"]


def test_the_scan_finds_a_writer_through_an_aliased_model(tmp_path: Path) -> None:
    found = _scan(
        tmp_path,
        "from daimon.core._models import AgentToolRuleRecord as Row\n"
        "from daimon.core import _models\n"
        "from sqlalchemy import insert, update\n"
        "Same = Row\n"
        "Kept: type = _models.AgentToolRuleHistoryRecord\n"
        "async def a(s):\n"
        "    await s.execute(update(Row))\n"
        "    s.add(Same(rule='allow'))\n"
        "    await s.execute(insert(Kept))\n"
        "    await s.execute(Row.__table__.delete())\n",
    )
    assert found == sorted(
        [
            "update(AgentToolRuleRecord)",
            "AgentToolRuleRecord(...)",
            "insert(AgentToolRuleHistoryRecord)",
            "delete(AgentToolRuleRecord)",
        ]
    )


def test_the_scan_finds_a_writer_through_the_plain_model(tmp_path: Path) -> None:
    found = _scan(
        tmp_path,
        "from daimon.core._models import AgentToolRuleRecord\n"
        "from sqlalchemy import delete, select\n"
        "async def a(s):\n"
        "    s.add(AgentToolRuleRecord(rule='deny'))\n"
        "    await s.execute(delete(AgentToolRuleRecord))\n"
        "    return await s.scalars(select(AgentToolRuleRecord))\n",
    )
    assert found == sorted(["AgentToolRuleRecord(...)", "delete(AgentToolRuleRecord)"])


def test_every_writer_of_the_rule_table_goes_through_rule_settings() -> None:
    """Every rule editor (the agent page, the room settings, the approval card, the MCP
    tools, the CLI, the agent setup apply, the copy of an agent) writes through
    `rule_settings`, which goes by Space at On and by agent below it."""
    unlisted: dict[str, list[str]] = {}
    kept_seen: set[tuple[str, str]] = set()
    for path in _product_files():
        rel = str(path.relative_to(ROOT))
        text = path.read_text()
        if rel in HOMES or not any(
            w in text for w in (*WRITERS, *TABLES, *MODELS, "agent_tool_rules")
        ):
            continue
        left: list[str] = []
        for w in _writes(path):
            if (rel, w) in KEPT:
                kept_seen.add((rel, w))
            elif not (w in TABLES and rel in NAMES_ONLY):
                left.append(w)
        if left:
            unlisted[rel] = left
    assert not unlisted, f"write tool rules through daimon.core.rule_settings: {unlisted}"
    assert kept_seen == set(KEPT), f"no longer writes: {set(KEPT) - kept_seen}"


#: The chat apps whose approval card offers "Always allow".
CARD_APPS = frozenset({"discord", "slack", "teams", "web"})


def test_each_chat_apps_always_allow_press_saves_through_the_one_helper() -> None:
    """Found from the code: a module that posts a card with a rule on it (it calls
    `snapshot_tool_rule`) is a press path. Each such app calls `save_always_allow`, which
    re-decides the place at the press, and calls no other rule writer: the writer contract
    above already fails on a store write, and this fails on `rule_settings.save`."""
    posting: dict[str, set[str]] = {}
    for path in (ROOT / "adapters").glob("*/daimon/**/*.py"):
        calls = [n for n in ast.walk(ast.parse(path.read_text())) if isinstance(n, ast.Call)]
        called = {
            n.func.attr if isinstance(n.func, ast.Attribute) else n.func.id
            for n in calls
            if isinstance(n.func, ast.Attribute | ast.Name)
        }
        if "snapshot_tool_rule" not in called:
            continue
        posting.setdefault(path.relative_to(ROOT / "adapters").parts[0], set()).update(called)
        own = [
            n.func.attr
            for n in calls
            if isinstance(n.func, ast.Attribute)
            and isinstance(n.func.value, ast.Name)
            and n.func.value.id == "rule_settings"
        ]
        assert not own, f"{path}: a card's rule is saved only through save_always_allow: {own}"
    assert set(posting) == CARD_APPS
    assert {app for app, called in posting.items() if "save_always_allow" in called} == CARD_APPS
