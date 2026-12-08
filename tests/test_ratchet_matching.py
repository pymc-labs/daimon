"""scripts/ratchet.py: which definitions it reads, what it measures each against, and the
files it cannot read.

Each variant of a name is its own definition: a property's getter and setter, each
overload, each conditional alternative, wherever it sits (an `except` handler, a `case`). A
nested function's signature is judged too; its size counts in the function around it. A head
definition is matched in its own file first, and in another file only through a move map or
when the base one is gone from its file (a real move); a moved definition brings its loose
dicts and `anthropic` imports with it. An adapter names its own platform's SDK types. A file
that does not parse is one finding, and a base that does not parse is no base.
"""

import importlib.util
import sys
from pathlib import Path
from textwrap import indent
from typing import Any

_ROOT = Path(__file__).resolve().parents[1]
_spec = importlib.util.spec_from_file_location("ratchet", _ROOT / "scripts/ratchet.py")
assert _spec and _spec.loader
r = importlib.util.module_from_spec(_spec)
sys.modules["ratchet"] = r
_spec.loader.exec_module(r)

LIM = {"length": 80, "complexity": 15, "parameters": 6}
IDS = 'import uuid\nfrom typing import NewType\n\nTenantId = NewType("TenantId", uuid.UUID)\n'


def _measure(
    base: dict[str, str], head: dict[str, str], moves: dict[str, str] | None = None, **context: Any
) -> tuple[list[Any], dict[str, str]]:
    return r.measure(base, head, moves, context=r.Context(LIM, **context))


def _rules(findings: list[Any]) -> list[tuple[str, str]]:
    return sorted((f.qualname, f.rule) for f in findings)


def _fn(name: str, lines: int, branches: int = 0) -> str:
    """A function of exactly `lines` lines with C901 complexity `1 + branches`."""
    body = "".join(f"    if x == {i}:\n        x = {i}\n" for i in range(branches))
    filler = "".join(f"    x = x + {i}\n" for i in range(lines - 2 - 2 * branches))
    return f"def {name}(x):\n{body}{filler}    return x\n"


# --- every variant is a definition -----------------------------------------------------------


def _property(getter_lines: int) -> str:
    filler = "".join(f"        x = x + {i}\n" for i in range(getter_lines - 4))
    return (
        "class Record:\n"
        "    @property\n"
        "    def admin(self) -> int:\n"
        "        x = 0\n"
        f"{filler}"
        "        return x\n\n"
        "    @admin.setter\n"
        "    def admin(self, value: int) -> None:\n"
        "        self._admin = value\n"
    )


def test_a_getter_and_its_setter_are_two_definitions_and_the_getter_s_growth_fails() -> None:
    assert sorted(r.definitions("m.py", _property(78))) == ["Record.admin", "Record.admin (setter)"]
    found, _ = _measure({"m.py": _property(78)}, {"m.py": _property(82)})
    assert _rules(found) == [("Record.admin", "length")]


VARIANTS = """\
import sys
from typing import Any, cast, overload


@overload
def f(x: int) -> int: ...
@overload
def f(x: str) -> str: ...
def f(x):
    return x


if sys.version_info >= (3, 13):
    def g() -> int:
        return 1
else:
    def g() -> int:
        return 2


try:
    import tomllib
except ImportError:
    def load(text: str) -> int:
        return 0


match sys.platform:
    case "linux":
        def where() -> str:
            return "linux"
    case _:
        def where() -> str:
            return "elsewhere"
"""


def test_overloads_alternatives_and_definitions_in_handlers_and_cases_are_each_measured() -> None:
    assert sorted(r.definitions("v.py", VARIANTS)) == [
        "f",
        "f (overload 2)",
        "f (overload)",
        "g",
        "g (2)",
        "load",
        "where",
        "where (2)",
    ]
    head = (
        VARIANTS.replace("def f(x: str)", "def f(x: Any)")
        .replace("return 2", "return 2  # type: ignore")
        .replace("load(text: str)", "load(text: Any)")
        .replace('return "elsewhere"', 'return cast(str, "elsewhere")')
    )
    assert _rules(_measure({"v.py": VARIANTS}, {"v.py": head})[0]) == [
        ("f (overload 2)", "any"),
        ("g (2)", "suppressions"),
        ("load", "any"),
        ("where (2)", "cast"),
    ]


def test_a_nested_function_s_signature_is_judged_and_its_size_counts_in_the_outer_one() -> None:
    nested = (
        "import uuid\n\n\ndef outer() -> None:\n"
        "    def inner(tenant_id: uuid.UUID, kind: str) -> None:\n"
        "        pass\n\n"
        "    inner(uuid.uuid4(), 'a')\n"
    )
    assert _rules(_measure({}, {"n.py": nested}, ids=IDS)[0]) == [
        ("outer.<locals>.inner", "closed set"),
        ("outer.<locals>.inner", "typed id"),
    ]
    filler = "".join(f"        y = y + {i}\n" for i in range(85))
    big = f"def outer(y: int) -> int:\n    def inner(y: int) -> int:\n{filler}        return y\n\n    return inner(y)\n"
    assert _rules(_measure({}, {"n.py": big})[0]) == [("outer", "length")]


def test_deleting_the_first_of_two_alternatives_leaves_the_untouched_one_as_it_was() -> None:
    small, big = indent(_fn("f", 3), "    "), indent(_fn("f", 120, branches=3), "    ")
    base = f"import sys\n\nif sys.version_info >= (3, 13):\n{small}else:\n{big}"
    head = f"import sys\n\nif sys.version_info < (3, 13):\n{big}"
    assert _measure({"v.py": base}, {"v.py": head})[0] == []


OVERLOADS = (
    "from typing import Any, overload\n\n\n"
    "@overload\ndef f(x: int) -> int: ...\n"
    "@overload\ndef f(x: Any) -> Any: ...\n"
    "def f(x):\n    return x\n"
)


def test_an_inserted_or_reordered_overload_moves_no_budget_between_signatures() -> None:
    first = "@overload\ndef f(x: int) -> int: ...\n"
    second = "@overload\ndef f(x: Any) -> Any: ...\n"
    inserted = OVERLOADS.replace(first, "@overload\ndef f(x: bytes) -> bytes: ...\n" + first)
    found, judged = _measure({"o.py": OVERLOADS}, {"o.py": inserted})
    assert found == []
    assert judged["o.py::f (overload)"] == "new"  # the inserted one, now first
    assert judged["o.py::f (overload 3)"] == "moved from o.py::f (overload 2)"
    reordered = OVERLOADS.replace(first + second, second + first)
    assert _measure({"o.py": OVERLOADS}, {"o.py": reordered})[0] == []


# --- matching ----------------------------------------------------------------------------------


def test_a_new_function_is_not_matched_to_a_same_named_one_that_stays_in_another_file() -> None:
    old = _fn("f", 120, branches=3)  # over the length limit: an allowance a match would lend
    kept = old.replace("    return x\n", "    return x + 0\n")
    found, judged = _measure({"pkg/a.py": old}, {"pkg/a.py": kept, "pkg/b.py": _fn("f", 85)})
    assert judged["pkg/b.py::f"] == "new"
    assert _rules(found) == [("f", "length")]
    # two base files that keep their own `f` make no ambiguous move of a third
    base = {"pkg/a.py": old, "pkg/c.py": old}
    head = {"pkg/a.py": kept, "pkg/c.py": kept, "pkg/b.py": _fn("f", 5)}
    found, judged = _measure(base, head)
    assert (found, judged["pkg/b.py::f"]) == ([], "new")
    # gone from its base file, it moved
    found, judged = _measure(
        {"pkg/a.py": old + "\n\n" + _fn("g", 3)}, {"pkg/a.py": _fn("g", 3), "pkg/b.py": old}
    )
    assert (found, judged["pkg/b.py::f"]) == ([], "moved from pkg/a.py::f")


KEEP = "def keep() -> int:\n    return 1\n"
LOAD = (
    "def load(x: dict[str, Any]) -> int:\n"
    "    import anthropic\n\n"
    "    return len(x) + len(dir(anthropic))\n"
)
TYPING = "from typing import Any\n\n\n"


def test_a_moved_definition_brings_its_loose_dicts_and_anthropic_imports_but_not_patches() -> None:
    base = {"pkg/a.py": TYPING + KEEP + "\n\n" + LOAD}
    assert _measure(base, {"pkg/a.py": KEEP, "pkg/b.py": TYPING + LOAD})[0] == []
    renamed = TYPING + LOAD.replace("def load", "def load_all")
    found, _ = _measure(base, {"pkg/a.py": KEEP, "pkg/b.py": renamed}, {"load_all": "load"})
    assert found == []
    grown = LOAD.replace("x: dict[str, Any])", "x: dict[str, Any], y: dict[str, Any])")
    found, _ = _measure(base, {"pkg/a.py": KEEP, "pkg/b.py": TYPING + grown})
    assert _rules(found) == [("", "loose dict")]
    patched = 'def go() -> None:\n    patch("daimon.core.turn.run")\n'
    found, _ = _measure(
        {"pkg/a.py": KEEP + "\n\n" + patched}, {"pkg/a.py": KEEP, "pkg/b.py": patched}
    )
    assert _rules(found) == [("", "string patch")]


READ = "def _read(path: str) -> str:\n    return path\n"


def test_a_move_map_entry_applies_only_where_no_same_file_base_is() -> None:
    own = _fn("load", 120, branches=3)  # pkg/c.py's own `load`, over the length limit
    base = {"pkg/a.py": KEEP + "\n\n" + READ, "pkg/c.py": own}
    head = {
        "pkg/a.py": KEEP,
        "pkg/b.py": READ.replace("_read", "load"),
        "pkg/c.py": own.replace("    return x\n", "    return x + 0\n"),
    }
    found, judged = _measure(base, head, {"load": "_read"})
    assert found == []
    assert judged["pkg/c.py::load"] == "moved from pkg/c.py::load"
    assert judged["pkg/b.py::load"] == "moved from pkg/a.py::_read"
    # two head definitions the entry could mean: a finding, applied to neither
    two = {**head, "pkg/d.py": READ.replace("_read", "load")}
    found, judged = _measure(base, two, {"load": "_read"})
    assert [(f.rule, f.path) for f in found] == [("move map", "pkg/b.py")]
    assert "ambiguous move-map entry" in found[0].detail
    assert judged["pkg/b.py::load"] == judged["pkg/d.py::load"] == "new"
    # an entry qualified with its file means that one
    found, judged = _measure(base, two, {"pkg/b.py::load": "_read"})
    assert (found, judged["pkg/d.py::load"]) == ([], "new")
    assert judged["pkg/b.py::load"] == "moved from pkg/a.py::_read"


def test_a_counted_occurrence_is_credited_once_however_the_definition_is_split() -> None:
    whole = "def load(x: dict[str, Any], y: int) -> int:\n    return len(x) + y\n"
    base = {"pkg/a.py": TYPING + KEEP + "\n\n" + whole}
    part = TYPING + "def {name}(x: dict[str, Any]) -> int:\n    return len(x)\n"
    split = {"load_x": "load", "load_y": "load"}
    honest = {
        "pkg/a.py": KEEP,
        "pkg/b.py": part.format(name="load_x"),
        "pkg/c.py": "def load_y(y: int) -> int:\n    return y\n",
    }
    assert _measure(base, honest, split)[0] == []
    twice = {**honest, "pkg/c.py": part.format(name="load_y")}
    assert _rules(_measure(base, twice, split)[0]) == [("", "loose dict")]
    # a nested definition moves inside the one around it: its occurrence is still one
    was = "def load() -> int:\n    def inner(y: dict[str, Any]) -> int:\n        return len(y)\n\n    return inner({})\n"
    now = was.replace("    def inner", "    x: dict[str, Any] = {}\n\n    def inner").replace(
        "inner({})", "inner(x)"
    )
    found, _ = _measure({"pkg/a.py": TYPING + was}, {"pkg/b.py": TYPING + now})
    assert _rules(found) == [("", "loose dict")]


CALL = "def call() -> object:\n    return anthropic.Anthropic\n"
PROVIDER_BASE = {"pkg/a.py": "import anthropic\n\n\n" + KEEP + "\n\n" + CALL}
RENAME = {"call_model": "call"}


def test_a_new_file_keeps_the_provider_import_a_map_moved_definition_had() -> None:
    head = {
        "pkg/a.py": KEEP,
        "pkg/b.py": "import anthropic\n\n\n" + CALL.replace("call", "call_model"),
    }
    assert _measure(PROVIDER_BASE, head, RENAME)[0] == []


def test_a_different_provider_import_in_the_new_file_is_not_excused() -> None:
    moved = CALL.replace("call", "call_model").replace("anthropic.Anthropic", "Message")
    head = {"pkg/a.py": KEEP, "pkg/b.py": "from anthropic.types import Message\n\n\n" + moved}
    assert _rules(_measure(PROVIDER_BASE, head, RENAME)[0]) == [("", "anthropic import")]


def test_a_new_file_without_a_map_moved_definition_gets_no_provider_import() -> None:
    alone = {**PROVIDER_BASE, "pkg/c.py": "import anthropic\n\n\nX = anthropic.Anthropic\n"}
    assert _rules(_measure(PROVIDER_BASE, alone)[0]) == [("", "anthropic import")]
    # a definition gone from its file (moved without the map) does not excuse it either
    gone = {"pkg/a.py": KEEP, "pkg/b.py": "import anthropic\n\n\n" + CALL}
    assert _rules(_measure(PROVIDER_BASE, gone)[0]) == [("", "anthropic import")]


# --- SDK types ---------------------------------------------------------------------------------

DISCORD = "packages/adapters/discord/daimon/adapters/discord/replies.py"
CORE = "packages/core/daimon/core/replies.py"
OWN = "import discord\n\n\ndef reply(message: discord.Message) -> None:\n    pass\n"


def test_an_adapter_names_its_own_platform_s_sdk_types_and_no_other_s() -> None:
    assert _measure({}, {DISCORD: OWN})[0] == []
    other = "import slack_sdk\n\n\ndef reply(client: slack_sdk.WebClient) -> None:\n    pass\n"
    assert _rules(_measure({}, {DISCORD: other})[0]) == [("reply", "sdk type")]
    assert _rules(_measure({}, {CORE: OWN})[0]) == [("reply", "sdk type")]


def test_a_parameter_a_change_adds_follows_the_sdk_type_rule() -> None:
    old = "import discord\n\n\ndef reply(text: str) -> None:\n    pass\n"
    added = old.replace("text: str)", "text: str, message: discord.Message)")
    assert _rules(_measure({CORE: old}, {CORE: added})[0]) == [("reply", "sdk type")]
    assert _measure({DISCORD: old}, {DISCORD: added})[0] == []


# --- files that do not parse ---------------------------------------------------------------


def test_a_file_that_does_not_parse_is_one_finding_and_a_base_that_does_not_is_no_base() -> None:
    broken = "def f(:\n    pass\n"
    for path in ("pkg/a.py", "tests/test_a.py"):
        found = _measure({}, {path: broken})[0]
        assert [(f.rule, f.path, f.line) for f in found] == [("syntax", path, 1)], path
    good = TYPING + "def f(x: Any) -> int:\n    return 1\n"
    found = _measure({"pkg/a.py": broken}, {"pkg/a.py": good})[0]
    assert _rules(found) == [("f", "any")]
    assert "its base does not parse, so it is measured as new code" in found[0].detail
