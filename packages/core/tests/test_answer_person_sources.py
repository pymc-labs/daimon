"""Pin the single answer-rule person and Discord event-role readers by name."""

from __future__ import annotations

import ast
from collections import Counter
from pathlib import Path

PACKAGES = Path(__file__).resolve().parents[2]

# Evidence becomes a Person only in the shared reader. The second allowed site
# restores a Person from fields the reader already settled for a scoped read.
PERSON_CALLS = Counter(
    {
        ("core/daimon/core/stores/answering.py", "_person_of"): 3,
        ("core/daimon/core/stores/answering.py", "person_from_fields"): 1,
    }
)

# These reads sync or display Discord state, or compare gateway changes. A turn
# obtains event roles only through checks.event_roles/member_role_ids.
ROLE_READS = Counter(
    {
        ("adapters/discord/daimon/adapters/discord/checks.py", "member_role_ids"): 1,
        ("adapters/discord/daimon/adapters/discord/member_sync.py", "member_state"): 1,
        ("adapters/discord/daimon/adapters/discord/outsiders.py", "audience_member"): 1,
        ("adapters/discord/daimon/adapters/discord/outsiders.py", "guild_rooms"): 1,
        ("adapters/discord/daimon/adapters/discord/audience_sync.py", "AudienceSync.tick"): 1,
        (
            "adapters/discord/daimon/adapters/discord/audience_sync.py",
            "AudienceSync._close_once",
        ): 1,
        ("adapters/discord/daimon/adapters/discord/agent_setup/roster_view.py", "_denial"): 2,
        ("adapters/discord/daimon/adapters/discord/bot.py", "DaimonBot.on_member_update"): 4,
    }
)


def scan(path: str, source: str) -> tuple[Counter[tuple[str, str]], Counter[tuple[str, str]]]:
    tree = ast.parse(source)
    person_names = {
        alias.asname or alias.name
        for node in ast.walk(tree)
        if isinstance(node, ast.ImportFrom) and node.module == "daimon.core.who_answers"
        for alias in node.names
        if alias.name == "Person"
    }
    person_calls: Counter[tuple[str, str]] = Counter()
    role_reads: Counter[tuple[str, str]] = Counter()
    module_names = {
        alias.asname or "daimon.core.who_answers"
        for node in ast.walk(tree)
        if isinstance(node, ast.Import)
        for alias in node.names
        if alias.name == "daimon.core.who_answers"
    }
    module_names |= {
        alias.asname or "who_answers"
        for node in ast.walk(tree)
        if isinstance(node, ast.ImportFrom) and node.module == "daimon.core"
        for alias in node.names
        if alias.name == "who_answers"
    }

    def dotted(node: ast.expr) -> str | None:
        if isinstance(node, ast.Name):
            return node.id
        if isinstance(node, ast.Attribute):
            parent = dotted(node.value)
            return f"{parent}.{node.attr}" if parent is not None else None
        return None

    class Visitor(ast.NodeVisitor):
        def __init__(self) -> None:
            self.names: list[str] = []

        def visit_ClassDef(self, node: ast.ClassDef) -> None:
            self.names.append(node.name)
            self.generic_visit(node)
            self.names.pop()

        def visit_FunctionDef(self, node: ast.FunctionDef | ast.AsyncFunctionDef) -> None:
            self.names.append(node.name)
            self.generic_visit(node)
            self.names.pop()

        visit_AsyncFunctionDef = visit_FunctionDef

        def visit_Call(self, node: ast.Call) -> None:
            if (
                isinstance(node.func, ast.Name)
                and node.func.id in person_names
                or isinstance(node.func, ast.Attribute)
                and node.func.attr == "Person"
                and dotted(node.func.value) in module_names
            ):
                person_calls[path, ".".join(self.names)] += 1
            self.generic_visit(node)

        def visit_Attribute(self, node: ast.Attribute) -> None:
            if node.attr == "roles" and path.startswith("adapters/discord/"):
                role_reads[path, ".".join(self.names)] += 1
            self.generic_visit(node)

    Visitor().visit(tree)
    return person_calls, role_reads


def test_answer_person_and_event_role_reads_are_pinned() -> None:
    people: Counter[tuple[str, str]] = Counter()
    roles: Counter[tuple[str, str]] = Counter()
    for file in PACKAGES.rglob("*.py"):
        if "tests" in file.relative_to(PACKAGES).parts:
            continue
        found_people, found_roles = scan(file.relative_to(PACKAGES).as_posix(), file.read_text())
        people.update(found_people)
        roles.update(found_roles)
    assert people == PERSON_CALLS
    assert roles == ROLE_READS
    admission = ast.parse((PACKAGES / "core/daimon/core/turn/admission.py").read_text())
    gates = next(
        node
        for node in admission.body
        if isinstance(node, ast.AsyncFunctionDef) and node.name == "_admit_gates"
    )
    names = {node.id for node in ast.walk(gates) if isinstance(node, ast.Name)}
    assert "person_for_request" not in names
    assert "person_standing" not in names


def test_scan_detects_new_person_and_role_read() -> None:
    people, roles = scan(
        "adapters/discord/daimon/adapters/discord/new.py",
        "from daimon.core.who_answers import Person as AnswerPerson\n"
        "def start(member):\n"
        "    return AnswerPerson(True, frozenset(member.roles))\n",
    )
    assert people == Counter({("adapters/discord/daimon/adapters/discord/new.py", "start"): 1})
    assert roles == Counter({("adapters/discord/daimon/adapters/discord/new.py", "start"): 1})
    people, _ = scan(
        "adapters/mcp/daimon/adapters/mcp/new.py",
        "import daimon.core.who_answers as answers\n"
        "def start():\n"
        "    return answers.Person(None, None)\n",
    )
    assert people == Counter({("adapters/mcp/daimon/adapters/mcp/new.py", "start"): 1})


def low_level_answer_builders(path: str, source: str) -> list[tuple[str, int]]:
    """Find direct and aliased low-level answer-person builders outside their owner."""
    tree = ast.parse(source)
    builders = {"_person_of", "person_of", "person_for_request", "person_from_fields"}
    direct = {
        alias.asname or alias.name: alias.name
        for node in ast.walk(tree)
        if isinstance(node, ast.ImportFrom) and node.module == "daimon.core.stores.answering"
        for alias in node.names
        if alias.name in builders
    }
    module_aliases = {
        alias.asname or alias.name
        for node in ast.walk(tree)
        if isinstance(node, ast.Import)
        for alias in node.names
        if alias.name == "daimon.core.stores.answering"
    }
    found: list[tuple[str, int]] = []
    for node in ast.walk(tree):
        if not isinstance(node, ast.Call):
            continue
        name = direct.get(node.func.id) if isinstance(node.func, ast.Name) else None
        if (
            name is None
            and isinstance(node.func, ast.Attribute)
            and node.func.attr in builders
            and isinstance(node.func.value, ast.Name)
            and node.func.value.id in module_aliases
        ):
            name = node.func.attr
        if name is not None:
            found.append((name, node.lineno))
    return found


def test_only_the_shared_reader_builds_answer_people() -> None:
    found: list[tuple[str, str, int]] = []
    for file in PACKAGES.rglob("*.py"):
        if "tests" in file.relative_to(PACKAGES).parts:
            continue
        path = file.relative_to(PACKAGES).as_posix()
        found.extend(
            (path, name, line) for name, line in low_level_answer_builders(path, file.read_text())
        )
    assert [(path, name) for path, name, _ in found] == [
        ("core/daimon/core/stores/scoped_config_read.py", "person_from_fields")
    ], "scoped_config_read only restores the reader's already-settled fields"
    assert low_level_answer_builders(
        "synthetic.py",
        "from daimon.core.stores.answering import person_for_request as hidden\n"
        "def route(): return hidden()\n",
    )
