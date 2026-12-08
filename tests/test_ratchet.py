"""scripts/ratchet.py: new code against old code, measured from two commits.

A change fails only when a new function breaks a limit, an old function crosses a limit it
was under, or an old function already over the length or complexity limit grows in
complexity at all or by more than five lines. A definition the base has, found by qualified
name or through a move map, is measured against its base. The per-file counts (loose dicts,
`anthropic` imports, string patches, module-level `Any`, `cast(` and suppressions) fail when
the head has more than the base. These cases measure in-memory modules;
`test_ratchet_command.py` runs the script on temporary git repos.
"""

import ast
import importlib.util
import json
import sys
from pathlib import Path
from typing import Any

_ROOT = Path(__file__).resolve().parents[1]
_spec = importlib.util.spec_from_file_location("ratchet", _ROOT / "scripts/ratchet.py")
assert _spec and _spec.loader
r = importlib.util.module_from_spec(_spec)
sys.modules["ratchet"] = r
_spec.loader.exec_module(r)

#: The limits the made-up cases use, so they do not depend on the repo's configuration.
LIM = {"length": 80, "complexity": 15, "parameters": 6}
SDK_PORTS = "packages/core/daimon/core/turn/sdk_ports.py"
IDS = 'import uuid\nfrom typing import NewType\n\nTenantId = NewType("TenantId", uuid.UUID)\n'


def _measure(
    base: dict[str, str], head: dict[str, str], moves: dict[str, str] | None = None, **context: Any
) -> tuple[list[Any], dict[str, str]]:
    return r.measure(base, head, moves, context=r.Context(LIM, **context))


def _rules(findings: list[Any]) -> list[tuple[str, str]]:
    return sorted((f.qualname, f.rule) for f in findings)


def _fn(name: str, lines: int, branches: int = 0, params: str = "x") -> str:
    """A function of exactly `lines` lines with C901 complexity `1 + branches`."""
    body = [f"    if x == {i}:\n        x = {i}\n" for i in range(branches)]
    pad = lines - 2 - 2 * branches
    assert pad >= 0
    filler = "".join(f"    x = x + {i}\n" for i in range(pad))
    return f"def {name}({params}):\n" + "".join(body) + filler + "    return x\n"


def _grow(source: str, name: str) -> str:
    """`source` with one more branch at the top of function `name`'s body."""
    fn = next(
        n for n in ast.walk(ast.parse(source)) if isinstance(n, ast.FunctionDef) and n.name == name
    )
    first = fn.body[0]
    pad = " " * first.col_offset
    lines = source.splitlines()
    lines[first.lineno - 1 : first.lineno - 1] = [
        f"{pad}if not x:",
        f"{pad}    raise ValueError(x)",
    ]
    return "\n".join(lines) + "\n"


# --- moved code ----------------------------------------------------------------------------

SPLIT_BASE = {
    "pkg/day.py": "from typing import Any\n\n\n"
    + _fn("flip_all", 120, branches=4)
    + "\n\n"
    + _fn("_table_exists", 6)
    + "\n\n"
    + _fn("_acceptance_changed", 5, params="x: Any"),
}
SPLIT_HEAD = {
    "pkg/day/flips.py": _fn("flip_all", 120, branches=4),
    "pkg/day/tables.py": _fn("table_exists", 6),
    "pkg/day/pilot.py": "from typing import Any\n\n\n"
    + _fn("acceptance_changed", 5, params="x: Any"),
}
SPLIT_MOVES = {"table_exists": "_table_exists", "acceptance_changed": "_acceptance_changed"}


def test_a_split_is_a_pure_move_and_passes_with_its_move_map() -> None:
    findings, judged = _measure(SPLIT_BASE, SPLIT_HEAD, SPLIT_MOVES)
    assert findings == []
    assert judged == {
        "pkg/day/flips.py::flip_all": "moved from pkg/day.py::flip_all",
        "pkg/day/pilot.py::acceptance_changed": "moved from pkg/day.py::_acceptance_changed",
        "pkg/day/tables.py::table_exists": "moved from pkg/day.py::_table_exists",
    }


def test_a_moved_function_that_grew_by_a_branch_fails_on_complexity_only() -> None:
    head = {**SPLIT_HEAD, "pkg/day/flips.py": _grow(SPLIT_HEAD["pkg/day/flips.py"], "flip_all")}
    findings, _ = _measure(SPLIT_BASE, head, SPLIT_MOVES)
    # two more lines is within the five an over-limit function may grow; a branch is not
    assert _rules(findings) == [("flip_all", "complexity")]
    assert "against 5 at its base (pkg/day.py::flip_all)" in findings[0].detail


def test_a_renamed_function_without_the_move_map_is_judged_as_new_code() -> None:
    findings, judged = _measure(SPLIT_BASE, SPLIT_HEAD)
    assert judged["pkg/day/pilot.py::acceptance_changed"] == "new"
    assert judged["pkg/day/flips.py::flip_all"] == "moved from pkg/day.py::flip_all"
    assert _rules(findings) == [("acceptance_changed", "any")]


BIG = "def gates(x):\n" + "".join(f"    x = x + {i}\n" for i in range(90)) + "    return x\n"


def test_a_carved_function_passes_while_its_parts_stay_within_the_base() -> None:
    part_a = (
        "def part_a(x):\n" + "".join(f"    x = x + {i}\n" for i in range(45)) + "    return x\n"
    )
    part_b = (
        "def part_b(x):\n" + "".join(f"    x = x + {i}\n" for i in range(45, 90)) + "    return x\n"
    )
    rest = "def gates(x):\n    return part_b(part_a(x))\n"
    carve = {"part_a": "gates", "part_b": "gates"}
    head = {"m/a.py": part_a, "m/b.py": part_b, "m/__init__.py": rest}
    assert _measure({"m.py": BIG}, head, carve)[0] == []
    more = "".join(f"    x = x * {i}\n" for i in range(12))
    grown = part_b.replace("    return x\n", more + "    return x\n")
    findings, _ = _measure({"m.py": BIG}, {**head, "m/b.py": grown}, carve)
    assert [f.rule for f in findings] == ["carved length"]


# --- complexity is ruff's C901 -------------------------------------------------------------

C901_CASES = """\
def plain(x):
    with open(x) as f:
        assert f
        return [y for y in f if y] if (x or f) and x else None


def branches(xs):
    for x in xs:
        if x:
            pass
        elif x is None:
            pass
    while xs:
        break
    try:
        pass
    except ValueError:
        pass
    return xs


def outer(x):
    def inner(y):
        if y:
            return 1
        return 2
    return inner


class K:
    def m(self, x):
        if x:
            return 1
        return 2
"""


def test_complexity_is_ruff_c901_with_no_second_measure() -> None:
    got = {q: d.metrics["complexity"] for q, d in r.definitions("c.py", C901_CASES).items()}
    # ruff gives `with`, `assert`, `and`/`or`, a comprehension and a conditional nothing,
    # and counts a nested function in the one around it as well as on its own
    assert got == {"plain": 1, "branches": 6, "outer": 3, "outer.<locals>.inner": 2, "K.m": 2}


def test_the_complexity_limit_is_the_repo_s_ruff_setting(tmp_path: Path) -> None:
    (tmp_path / "pyproject.toml").write_text("[tool.ruff.lint.mccabe]\nmax-complexity = 12\n")
    assert r.limits(tmp_path)["complexity"] == 12
    (tmp_path / "pyproject.toml").write_text("[tool.ruff]\nline-length = 100\n")
    assert r.limits(tmp_path)["complexity"] == r.RUFF_DEFAULT_COMPLEXITY
    assert r.limits(_ROOT)["complexity"] == 15  # this repo's setting


# --- when a change fails -------------------------------------------------------------------


def test_an_ordinary_one_line_edit_to_an_over_limit_function_passes() -> None:
    base = _fn("gates", 120, branches=20)  # over both limits
    edited = base.replace("    x = x + 3\n", "    x = (deps.port or port)(x)\n")
    assert _measure({"a.py": base}, {"a.py": edited})[0] == []
    wrapped = base.replace("    x = x + 3\n", "    x = deps.port(\n        x, y=3\n    )\n")
    assert _measure({"a.py": base}, {"a.py": wrapped})[0] == []  # a formatter's wrap


def test_an_old_function_over_a_limit_fails_on_any_complexity_growth_or_more_than_five_lines() -> (
    None
):
    base = _fn("gates", 120, branches=3)  # over the length limit only
    plus5 = base.replace(
        "    return x\n", "".join(f"    x = x * {i}\n" for i in range(5)) + "    return x\n"
    )
    plus6 = base.replace(
        "    return x\n", "".join(f"    x = x * {i}\n" for i in range(6)) + "    return x\n"
    )
    branch = base.replace("    return x\n", "    if x:\n        x = 0\n    return x\n")
    assert _measure({"a.py": base}, {"a.py": plus5})[0] == []
    assert _rules(_measure({"a.py": base}, {"a.py": plus6})[0]) == [("gates", "length")]
    # complexity 4 to 5 is far under 15, but the function is over a limit: it may not grow
    assert _rules(_measure({"a.py": base}, {"a.py": branch})[0]) == [("gates", "complexity")]


def test_an_old_function_under_the_limits_fails_only_when_it_crosses_one() -> None:
    base = _fn("f", 70, branches=13)  # complexity 14, 70 lines
    grown = base.replace(
        "    return x\n", "".join(f"    x = x * {i}\n" for i in range(10)) + "    return x\n"
    )
    assert _measure({"a.py": base}, {"a.py": grown})[0] == []  # 80 lines: at the limit
    branch = base.replace("    return x\n", "    if x:\n        x = 0\n    return x\n")
    assert _measure({"a.py": base}, {"a.py": branch})[0] == []  # complexity 15: at the limit
    crossed = grown.replace("    return x\n", "    x = 1\n    return x\n")
    assert _rules(_measure({"a.py": base}, {"a.py": crossed})[0]) == [("f", "length")]
    two = branch.replace("    return x\n", "    if x:\n        x = 1\n    return x\n")
    assert _rules(_measure({"a.py": base}, {"a.py": two})[0]) == [("f", "complexity")]
    at = _fn("f", 80)  # at the limit is under it: one more line crosses
    assert _rules(_measure({"a.py": at}, {"a.py": _fn("f", 81)})[0]) == [("f", "length")]


def test_untouched_old_code_never_fails() -> None:
    ugly = (
        "from typing import Any, cast\n\n\n"
        "def old(a, b, c, d, e, f, g, h: Any):  # type: ignore[no-untyped-def]\n"
        "    return cast(int, a)\n\n\n"
    )
    base = ugly + _fn("gates", 120, branches=20) + "\n\n" + _fn("small", 5)
    head = ugly + _fn("gates", 120, branches=20) + "\n\n" + _fn("small", 7)
    # `old` breaks five rules and `gates` two limits; neither is touched, `small` passes
    assert _measure({"a.py": base}, {"a.py": head})[0] == []
    filler = "".join(f"X{i} = {i}\n" for i in range(900))  # the same in a file over 800 lines
    assert _measure({"a.py": base + filler}, {"a.py": head + filler})[0] == []


def test_the_fail_line_is_one_number_a_value_over_the_limit() -> None:
    def new(src: str) -> list[tuple[str, str]]:
        return _rules(_measure({}, {"n.py": src})[0])

    assert new(_fn("f", 80)) == []
    assert new(_fn("f", 81)) == [("f", "length")]
    assert new(_fn("f", 40, branches=14)) == []
    assert new(_fn("f", 40, branches=15)) == [("f", "complexity")]
    assert new(_fn("f", 5, params="a, b, c, d, e, x")) == []
    assert new(_fn("f", 5, params="a, b, c, d, e, g, x")) == [("f", "parameters")]
    assert new("\n".join(f"X{i} = {i}" for i in range(r.FILE_LIMIT)) + "\n") == []
    assert new("\n".join(f"X{i} = {i}" for i in range(r.FILE_LIMIT + 1)) + "\n") == [
        ("", "file length")
    ]
    finding = _measure({}, {"n.py": _fn("f", 81)})[0][0]
    assert "81 lines, over the limit of 80" in finding.detail


def test_an_old_file_is_never_failed_on_its_length() -> None:
    base = "".join(f"X{i} = {i}\n" for i in range(900))
    assert _measure({"a.py": base}, {"a.py": base + "Y = 1\n" * 40})[0] == []
    near = "".join(f"X{i} = {i}\n" for i in range(790))
    assert _measure({"a.py": near}, {"a.py": near + "Y = 1\n" * 40})[0] == []


def test_new_code_meets_the_budgets_outright() -> None:
    assert _rules(_measure({}, {"n.py": BIG})[0]) == [("gates", "length")]
    src = "from typing import Any\n\n\ndef f(x: Any) -> int:  # type: ignore\n    return x\n"
    assert _rules(_measure({}, {"n.py": src})[0]) == [("f", "any"), ("f", "suppressions")]


# --- signatures ----------------------------------------------------------------------------


def test_signature_rules_bind_new_signatures_and_what_a_change_adds() -> None:
    old = "import uuid\n\n\ndef f(a, b, c, d, e, g, h, tenant_id: uuid.UUID, kind: str):\n    return a\n"
    body = old.replace("    return a\n", "    if a:\n        return b\n    return a\n")
    assert _measure({"a.py": old}, {"a.py": body}, ids=IDS)[0] == []  # unchanged signature
    added = old.replace("kind: str)", "kind: str, account_tenant: int, platform: str)")
    # `platform: str` is a closed set; 9 to 11 parameters was over the limit before, so the
    # count does not fail (crossing a limit is what fails)
    assert _rules(_measure({"a.py": old}, {"a.py": added}, ids=IDS)[0]) == [("f", "closed set")]
    new = "import uuid\n\n\ndef g(tenant_id: uuid.UUID, reason: str) -> None:\n    pass\n"
    assert _rules(_measure({}, {"n.py": new}, ids=IDS)[0]) == [
        ("g", "closed set"),
        ("g", "typed id"),
    ]
    typed = (
        "from typing import Literal\nfrom daimon.core.ids import TenantId\n\n\n"
        "def g(tenant_id: TenantId, reason: Literal['spent']) -> None:\n    pass\n"
    )
    assert _measure({}, {"n.py": typed}, ids=IDS)[0] == []


def test_a_closed_set_parameter_typed_str_fails_in_a_new_signature() -> None:
    for name in ("platform", "origin", "reason", "kind"):
        src = f"def f({name}: str | None = None) -> None:\n    pass\n"
        assert _rules(_measure({}, {"n.py": src})[0]) == [("f", "closed set")], name
    fine = "from typing import Literal\n\n\ndef f(platform: Literal['discord'], name: str) -> None:\n    pass\n"
    assert _measure({}, {"n.py": fine})[0] == []
    # in a new subpackage, against the repo's own ids file
    ids, fresh = (_ROOT / r.IDS_FILE).read_text(), "packages/core/daimon/core/fresh/rooms.py"
    raw = "import uuid\n\n\ndef f(tenant_id: uuid.UUID, platform: str) -> None:\n    pass\n"
    assert _rules(_measure({}, {fresh: raw}, ids=ids)[0]) == [
        ("f", "closed set"),
        ("f", "typed id"),
    ]
    typed = raw.replace("uuid.UUID", "TenantId").replace("platform: str", "platform: Platform")
    assert _measure({}, {fresh: typed}, ids=ids)[0] == []


def test_only_the_named_sdk_client_ports_name_an_sdk_type() -> None:
    port = (
        "from typing import Protocol\nfrom anthropic import AsyncAnthropic\n\n\n"
        "class AgentResolution(Protocol):\n"
        "    async def resolve_agent(self, client: AsyncAnthropic) -> str: ...\n"
    )
    assert sorted(r.SDK_CLIENT_PORTS) == ["AgentResolution", "ModelCall", "SessionCreation"]
    assert _measure({}, {SDK_PORTS: port})[0] == []
    fourth = port.replace("AgentResolution", "Retrieval")
    assert _rules(_measure({}, {SDK_PORTS: fourth})[0]) == [("Retrieval.resolve_agent", "sdk type")]
    elsewhere = "packages/core/daimon/core/turn/ports.py"
    assert _rules(_measure({}, {elsewhere: port})[0]) == [
        ("", "anthropic import"),
        ("AgentResolution.resolve_agent", "sdk type"),
    ]


def test_a_named_port_over_an_unchanged_signature_waits_and_one_that_differs_does_not() -> None:
    params = "a: int, b: int, c: int, d: int, e: int, f: int, tenant_id: uuid.UUID | None = None"
    old_fn = (
        "import uuid\nfrom anthropic import AsyncAnthropic\n\n\n"
        f"async def create_session(anthropic: AsyncAnthropic, *, {params}) -> str:\n    return ''\n"
    )
    sessions = "packages/core/daimon/core/sessions.py"
    port = (
        "import uuid\nfrom typing import Protocol\nfrom anthropic import AsyncAnthropic\n\n\n"
        "class SessionCreation(Protocol):\n"
        f"    async def __call__(self, anthropic: AsyncAnthropic, *, {params}) -> str: ...\n"
    )
    over = {"SessionCreation": {"__call__": f"{sessions}::create_session"}}
    trees = {"base": {sessions: old_fn}, "head": {sessions: old_fn}}
    found, _ = _measure({}, {SDK_PORTS: port}, ids=IDS, ports=over, trees=trees)
    assert found == []  # 8 parameters and a raw tenant id: the signature it stands over
    drift = port.replace("f: int, tenant", "f: int, g: int, tenant")
    found, _ = _measure({}, {SDK_PORTS: drift}, ids=IDS, ports=over, trees=trees)
    assert _rules(found) == [
        ("SessionCreation.__call__", "parameters"),
        ("SessionCreation.__call__", "typed id"),
    ]
    assert all("differs from" in f.detail for f in found)


# --- ids and core modules ------------------------------------------------------------------


def test_the_ids_file_is_open_to_additions_and_an_existing_id_never_changes() -> None:
    added = IDS + 'EnvironmentId = NewType("EnvironmentId", str)\n'
    assert r.ids_frozen(IDS, added) == []
    assert [f.rule for f in r.ids_frozen(IDS, IDS.replace("uuid.UUID)", "str)"))] == ["ids frozen"]
    assert [f.rule for f in r.ids_frozen(IDS, "")] == ["ids frozen"]
    # a later id is a typed id from the commit that adds it
    new = "def h(environment_id: str) -> None:\n    pass\n"
    assert _rules(_measure({}, {"n.py": new}, ids=added)[0]) == [("h", "typed id")]


def test_a_new_module_directly_in_core_needs_an_allow_entry() -> None:
    core = "packages/core/daimon/core/"
    added = [core + "codes.py", core + "identity/keys.py", core + "disclosure.py"]
    got = r.new_core_modules(added, allow=[core + "disclosure.py"])
    assert [(f.path, f.rule) for f in got] == [(core + "codes.py", "core module")]
    assert r.new_core_modules(added, allow=[core + "codes.py", core + "disclosure.py"]) == []
    # the committed list: sorted, and each line a module directly in core the check would fail
    allow = json.loads((_ROOT / r.CORE_ALLOW).read_text())
    assert [f.path for f in r.new_core_modules(allow, allow=[])] == allow


# --- the per-file counts -------------------------------------------------------------------


def test_a_new_loose_dict_fails_and_its_any_is_not_also_counted() -> None:
    old = "def f(x: int) -> int:\n    return x\n"
    loose = "from typing import Any\n\n\ndef f(x: dict[str, Any]) -> int:\n    return 1\n"
    assert _rules(_measure({"a.py": old}, {"a.py": loose})[0]) == [("", "loose dict")]
    as_object = "Payload = dict[str, object]\n\n\n" + old
    assert _rules(_measure({"a.py": old}, {"a.py": as_object})[0]) == [("", "loose dict")]
    quoted = "def f(x: 'dict[str, object]') -> int:\n    return 1\n"
    assert _rules(_measure({"a.py": old}, {"a.py": quoted})[0]) == [("", "loose dict")]
    assert _measure({"a.py": loose}, {"a.py": loose.replace("return 1", "return 2")})[0] == []


def test_a_module_level_cast_fails_and_one_in_a_function_is_judged_per_definition() -> None:
    old = "from typing import cast\n\nX = 1\n\n\ndef f(x: object) -> int:\n    return 1\n"
    top = old.replace("X = 1", "X = cast(int, 1)")
    got = _measure({"a.py": old}, {"a.py": top})[0]
    assert _rules(got) == [("", "module cast")] and got[0].line == 3
    inside = old.replace("return 1", "return cast(int, x)")
    assert _rules(_measure({"a.py": old}, {"a.py": inside})[0]) == [("f", "cast")]
    # an old definition fails on any increase, not only from none to some
    twice = inside.replace("cast(int, x)", "cast(int, x) + cast(int, x)")
    assert _rules(_measure({"a.py": inside}, {"a.py": twice})[0]) == [("f", "cast")]
    alias = old.replace("X = 1", "from typing import Any\nX: Any = 1  # type: ignore")
    assert _rules(_measure({"a.py": old}, {"a.py": alias})[0]) == [
        ("", "module any"),
        ("", "module suppressions"),
    ]


def test_an_anthropic_import_counts_in_a_type_checking_block_and_a_function_body() -> None:
    old = "from typing import TYPE_CHECKING\n\n\ndef f() -> None:\n    pass\n"
    typing_only = old + "\n\nif TYPE_CHECKING:\n    from anthropic import AsyncAnthropic\n"
    assert _rules(_measure({"a.py": old}, {"a.py": typing_only})[0]) == [("", "anthropic import")]
    in_body = old.replace("    pass\n", "    import anthropic\n\n    del anthropic\n")
    assert _rules(_measure({"a.py": old}, {"a.py": in_body})[0]) == [("", "anthropic import")]
    in_mux = "packages/mux/mux/drivers/anthropic/x.py"
    assert _measure({in_mux: old}, {in_mux: in_body})[0] == []


def test_a_conftest_binds_only_the_patch_count() -> None:
    ugly = "from typing import Any, cast\n\n\n" + _fn("fixture", 120, branches=20, params="x: Any")
    for path in ("packages/core/tests/conftest.py", "tests/test_x.py", "qa/live/helper.py"):
        assert _measure({}, {path: ugly})[0] == [], path
        patched = ugly + '\n\n@patch("daimon.core.turn.run.run_turn")\ndef test_y(m):\n    pass\n'
        got = _measure({path: ugly}, {path: patched})[0]
        assert [(f.rule, f.line) for f in got] == [("string patch", 126)], path


def test_a_string_patch_counts_its_call_forms() -> None:
    forms = (
        'mock.patch("daimon.a.b")',
        'patch(target="daimon.a.b")',
        'monkeypatch.setattr("daimon.a.b", 1)',
        'mocker.patch("daimon.a.b", 1)',
    )
    for form in forms:
        got = _measure({}, {"tests/test_x.py": f"def test_x():\n    {form}\n"})[0]
        assert [f.rule for f in got] == ["string patch"], form
    others = (
        'patch.object(module, "b")',
        'monkeypatch.setattr(module, "b", 1)',
        'mock.patch("mux.a.b")',
    )
    for form in others:
        assert _measure({}, {"tests/test_x.py": f"def test_x():\n    {form}\n"})[0] == [], form
