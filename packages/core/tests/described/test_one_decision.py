"""One decision for Daimon's own tools, read from their descriptions, and who may read it.

About 3.5 s in all: the operator's deny grid calls both checks about 120,000 times (1 s),
and the sweep for readers of today's facts parses every product file that names them (2 s).
"""

import ast
from collections.abc import Iterator
from dataclasses import replace
from pathlib import Path

from daimon.core.changes.decide import LEAVES_COMPANY
from daimon.core.confirmation import confirmed_tools_for_turn
from daimon.core.described.decide import CallFacts, decide, strictest
from daimon.core.described.facts import Today
from daimon.core.described.shape import Args, Described, Part
from daimon.core.described.table import TABLE
from daimon.core.described.views import (
    CONFIRMED_DAIMON_TOOLS,
    DELETE_APPROVAL_TOOLS,
    REACH_APPROVAL_TOOLS,
    backend_switch_tools,
    microsoft_send_tools,
)
from daimon.core.extend import NOT_UNDOABLE, OpDecl, OpDestination, ToolDecl
from daimon.core.tool_safety import (
    DAIMON_SERVER_NAME,
    ToolCall,
    ToolSafetyPolicy,
    ToolVerdict,
    decide_tool_call,
)
from daimon.core.turn.unattended_capabilities import protected_tools
from daimon.testing.builders import plain_turn_deps
from mux.testing.drivers.anthropic.ma import build_stub_anthropic
from sqlalchemy.ext.asyncio import async_sessionmaker

from .test_call_sites import PRODUCT, ROOT
from .test_decision_grid import CHECKED, DENY_CONTEXTS, compare, decision_cases, report

TRUSTED = frozenset({DAIMON_SERVER_NAME})
DESCRIBED = ROOT / "packages/core/daimon/core/described"
TOOL_SAFETY = ROOT / "packages/core/daimon/core/tool_safety.py"
FACTS = "daimon.core.described.facts"

# ---- a made-up tool on the owner's rule ----------------------------------------------------

MADE_UP = "send_made_up_note"
MADE_UP_FEATURE = "made_up_owner_rule"


def _op(code: str, destination: OpDestination) -> OpDecl:
    return OpDecl("send", code, NOT_UNDOABLE, destination=destination)


def _made_up_part(arguments: Args) -> str:
    """Only `to="inside"` tells; anything else is the part that leaves the company."""
    return "inside" if arguments.get("to") == "inside" else "outside"


MADE_UP_TOOL = Described(
    tool=ToolDecl(MADE_UP, "Send a note.", _op("note_outside", "recipients")),
    family="made_up",
    today=Today(confirming="confirm", card="carded"),
    owner_feature=MADE_UP_FEATURE,
    parts=(
        Part("inside", _op("note_inside", "target"), rule="owner"),
        Part("outside", _op("note_outside", "recipients"), rule="owner"),
    ),
    pick=_made_up_part,
)
"""Not in the table: a test passes it to the check as its own table."""

MADE_UP_TABLE = {MADE_UP: MADE_UP_TOOL}
ON = ToolSafetyPolicy(enabled=True, agent_rules=True)


def made_up_verdict(
    to: str, *, attended: bool, owner_rule: bool = True, policy: ToolSafetyPolicy = ON
) -> ToolVerdict:
    """The check's verdict on a confirmed call of the made-up tool, which the caller holds."""
    call = ToolCall(
        tool_use_id="t",
        server_name=DAIMON_SERVER_NAME,
        tool_name=MADE_UP,
        input={"to": to, "confirm": "x"},
    )
    return decide_tool_call(
        policy,
        call,
        attended=attended,
        trusted_servers=TRUSTED,
        confirmed_tools=frozenset({MADE_UP}),
        owner_features=frozenset({MADE_UP_FEATURE}) if owner_rule else frozenset(),
        table=MADE_UP_TABLE,
    )


def answer(verdict: ToolVerdict) -> tuple[str, str, str]:
    return verdict.outcome, verdict.reason, verdict.effect


def test_a_made_up_tool_on_the_owners_rule() -> None:
    """Leaving the company, it asks a person who is there, and the decision says why.
    Nobody watching, it gets today's answer. Inside the company, it acts."""
    asked = made_up_verdict("outside", attended=True)
    assert answer(asked) == ("ask", "owner_rule_ask", "write")
    facts = CallFacts(
        arguments={"to": "outside"},
        attended=True,
        tool_safety=True,
        held=True,
        skipped=False,
        rule="owner",
    )
    decision = decide(MADE_UP_TOOL, facts)
    assert (decision.basis, decision.part, decision.whys) == ("owner", "outside", {LEAVES_COMPANY})

    for policy in (ON, ToolSafetyPolicy()):
        todays = made_up_verdict("outside", attended=False, owner_rule=False, policy=policy)
        unattended = made_up_verdict("outside", attended=False, policy=policy)
        assert answer(unattended) == answer(todays) == ("deny", "unattended_write", "write")

    assert answer(made_up_verdict("inside", attended=True)) == ("allow", "not_attached", "write")
    assert answer(made_up_verdict("outside", attended=True, owner_rule=False)) == (
        "ask",
        "write_needs_confirmation",
        "write",
    ), "with the owner's feature off, today's rule decides"


# ---- the operator's deny -------------------------------------------------------------------


def _attribute_reads(root: Path, attribute: str) -> Iterator[str]:
    for file in sorted(root.rglob("*.py")):
        for node in ast.walk(ast.parse(file.read_text())):
            if isinstance(node, ast.Attribute) and node.attr == attribute:
                yield f"{file.relative_to(ROOT)}:{node.lineno}"


def test_the_operator_deny_is_mains() -> None:
    """Every own tool, in every context of the grid where the operator denies it, answers as
    main's check at the stack's base: the deny stops an own tool only on a confirmed write.
    With main's fix of its deny, every own tool refuses; the oracle is then taken again.

    The deny is main's alone: neither the descriptions nor the decision read it."""
    compared = compare(decision_cases(DENY_CONTEXTS), CHECKED)
    assert not compared.differences, report("deny grid", compared, len(DENY_CONTEXTS))
    assert ("deny", "denied_by_operator", "write") in compared.by_answer
    assert ("allow", "not_attached", "read") in compared.by_answer, "not every own tool refuses"
    assert list(_attribute_reads(DESCRIBED, "denied")) == []


# ---- who reads today's facts ---------------------------------------------------------------


def _product_trees(*words: str) -> Iterator[tuple[Path, ast.Module]]:
    """Each product file, tests left out, whose text names one of `words`, parsed. Every way
    to import a module or read an attribute names it somewhere in the file."""
    for package in PRODUCT:
        for file in package.rglob("*.py"):
            if "tests" in file.relative_to(package).parts:
                continue
            text = file.read_text()
            if any(word in text for word in words):
                yield file, ast.parse(text)


def _module(file: Path) -> str:
    parts = file.relative_to(ROOT).with_suffix("").parts
    dotted = parts[parts.index("daimon") :]
    return ".".join(dotted[:-1] if dotted[-1] == "__init__" else dotted)


def _imports_facts(tree: ast.Module) -> bool:
    for node in ast.walk(tree):
        if isinstance(node, ast.Import) and any(a.name == FACTS for a in node.names):
            return True
        if isinstance(node, ast.ImportFrom) and (
            node.module == FACTS
            or (
                node.module == "daimon.core.described"
                and any(a.name == "facts" for a in node.names)
            )
        ):
            return True
    return False


def _reads_today(tree: ast.Module) -> bool:
    """A read of an attribute `today` that is not called (`date.today()` is a call)."""
    called = {id(node.func) for node in ast.walk(tree) if isinstance(node, ast.Call)}
    return any(
        isinstance(node, ast.Attribute) and node.attr == "today" and id(node) not in called
        for node in ast.walk(tree)
    )


def _allowed_reader(module: str) -> bool:
    described = "daimon.core.described."
    return module in {
        f"{described}table",
        f"{described}views",
        f"{described}shape",
        f"{described}decide",
    } or module.startswith(f"{described}families.")


def test_only_views_and_decide_read_todays_facts() -> None:
    """Two writers (the table and the families), the description's type (`shape`), and two
    readers (`views` and `decide`): no other product module imports today's facts or reads
    a description's `today`. `lint-imports` enforces the same five."""
    found = {
        _module(file)
        for file, tree in _product_trees("facts", "today")
        if _imports_facts(tree) or _reads_today(tree)
    }
    assert {"daimon.core.described.views", "daimon.core.described.decide"} <= found
    assert sorted(module for module in found if not _allowed_reader(module)) == []


# ---- the old branches and the one caller ---------------------------------------------------


def test_the_old_branches_are_gone() -> None:
    tree = ast.parse(TOOL_SAFETY.read_text())
    functions = {
        node.name: node
        for node in ast.walk(tree)
        if isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef)
    }
    assert "_confirmed_daimon_write" not in functions
    names = {
        node.id if isinstance(node, ast.Name) else node.attr
        for node in ast.walk(functions["_decide_tool_call"])
        if isinstance(node, ast.Name | ast.Attribute)
    }
    assert not names & {"is_publish_call", "approval_skipped_tools", "_confirmed_daimon_write"}


def _decide_callers(file: Path, tree: ast.Module) -> Iterator[str]:
    """Each call of `daimon.core.described.decide.decide` in `file`, by any import."""
    functions: set[str] = set()
    modules: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.ImportFrom) and node.module == "daimon.core.described.decide":
            functions |= {a.asname or a.name for a in node.names if a.name == "decide"}
        if isinstance(node, ast.ImportFrom) and node.module == "daimon.core.described":
            modules |= {a.asname or a.name for a in node.names if a.name == "decide"}
        if isinstance(node, ast.Import):
            modules |= {
                a.asname
                for a in node.names
                if a.name == "daimon.core.described.decide" and a.asname
            }
    for node in ast.walk(tree):
        if not isinstance(node, ast.Call):
            continue
        func = node.func
        if (isinstance(func, ast.Name) and func.id in functions) or (
            isinstance(func, ast.Attribute)
            and func.attr == "decide"
            and isinstance(func.value, ast.Name)
            and func.value.id in modules
        ):
            yield f"{file.relative_to(ROOT)}:{node.lineno}"


def test_no_runner_decides() -> None:
    """The check before the tool is the one place a call of Daimon's own tool is decided:
    no runner, adapter or other module calls the decision."""
    calls = [
        call
        for file, tree in _product_trees("daimon.core.described")
        for call in _decide_callers(file, tree)
    ]
    assert calls and all(
        call.startswith("packages/core/daimon/core/tool_safety.py") for call in calls
    )


# ---- the two unattended sets ---------------------------------------------------------------


def test_the_two_unattended_sets_stay_as_they_are() -> None:
    """A routine's chat turn holds the cards of the reach and delete tools with tool safety
    off, and the headless runner does not; the runner holds the provider, Microsoft and lead
    intake cards whatever the settings. Both sets stay: in the runner those two tools still
    refuse by their own card check, so the runner's `disabled` answer runs nothing."""
    off = ToolSafetyPolicy()
    deps = plain_turn_deps(
        build_stub_anthropic(),
        async_sessionmaker(),
        tool_safety=off,
        channel_backends=False,
        microsoft_send=False,
    )
    chat = confirmed_tools_for_turn(deps)
    runner = protected_tools(off)
    only_in_chat = REACH_APPROVAL_TOOLS | DELETE_APPROVAL_TOOLS
    assert {"approve_reach", "delete_post"} <= only_in_chat <= chat
    assert not only_in_chat & runner
    always = (
        backend_switch_tools(enabled=True)
        | microsoft_send_tools(enabled=True)
        | {"lead_intake_resolve"}
    )
    for policy in (off, ToolSafetyPolicy(enabled=True)):
        assert always <= protected_tools(policy)

    for name in sorted(only_in_chat):
        call = ToolCall(
            tool_use_id="t",
            server_name=DAIMON_SERVER_NAME,
            tool_name=name,
            input={CONFIRMED_DAIMON_TOOLS[name]: "x"},
        )

        def verdict(held: frozenset[str], call: ToolCall = call) -> tuple[str, str, str]:
            return answer(
                decide_tool_call(
                    off, call, attended=False, trusted_servers=TRUSTED, confirmed_tools=held
                )
            )

        assert verdict(chat) == ("deny", "unattended_write", "write"), name
        assert verdict(runner) == ("allow", "disabled", "read"), name


# ---- the strictest part --------------------------------------------------------------------


def test_every_tool_with_parts_repeats_its_strictest_part() -> None:
    """A tool's own op is its strictest part's (`strictest`), so a reader that forgets the
    parts errs towards asking. Strictest: a part the owner's rule asks on, then anyone,
    recipients and target, then publish, send, configure, write and read. Of equally strict
    parts it is the first listed, so the table reads the same on every run."""
    wrong = {
        name: (description.tool.op.code, strictest(description.parts).op.code)
        for name, description in sorted(TABLE.items())
        if description.parts and description.tool.op is not strictest(description.parts).op
    }
    assert wrong == {}


def test_the_strictest_part_puts_the_owners_ask_first() -> None:
    quiet = Part("quiet", OpDecl("publish", "quiet", NOT_UNDOABLE, destination="target"))
    opens = Part(
        "opens", OpDecl("write", "opens", NOT_UNDOABLE, destination="target", opens_access=True)
    )
    assert strictest((quiet, opens)) == opens
    assert strictest(MADE_UP_TOOL.parts).name == "outside"
    assert strictest((replace(quiet, name="first"), quiet)).name == "first"


# ---- nobody swaps the table ----------------------------------------------------------------

_TABLE_TAKERS = (
    "decide_tool_call",
    "tool_call_verdict",
    "interactive_decider",
    "unattended_decider",
)
_TABLE_HOMES = ("daimon/core/tool_safety.py", "daimon/core/turn/approvals.py")


def _files_naming_a_taker() -> list[tuple[str, ast.Module]]:
    root = Path(__file__).resolve().parents[4]
    found: list[tuple[str, ast.Module]] = []
    for path in sorted((root / "packages").rglob("*.py")):
        relative = path.relative_to(root).as_posix()
        if "/tests/" in relative or "/testing/" in relative:
            continue
        text = path.read_text()
        if any(name in text for name in _TABLE_TAKERS):
            found.append((relative, ast.parse(text)))
    return found


def _called(call: ast.Call) -> str:
    func = call.func
    return func.attr if isinstance(func, ast.Attribute) else getattr(func, "id", "")


def test_no_product_caller_swaps_the_table_the_check_decides_from() -> None:
    """The four entries of the safety check take `table` so a test can decide a made-up
    tool. It is keyword-only, and in product code only the entries themselves pass it, each
    handing on the one it was given: a caller that could swap the table could go round the
    check."""
    takers: dict[str, bool] = {}
    passed: list[str] = []
    for relative, tree in _files_naming_a_taker():
        home = relative.endswith(_TABLE_HOMES)
        for node in ast.walk(tree):
            if isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef):
                if home and node.name in _TABLE_TAKERS:
                    takers[node.name] = "table" in {a.arg for a in node.args.kwonlyargs}
            elif isinstance(node, ast.Call) and _called(node) in _TABLE_TAKERS:
                for keyword in node.keywords:
                    value = keyword.value
                    handed_on = isinstance(value, ast.Name) and value.id == "table"
                    if keyword.arg == "table" and not (home and handed_on):
                        passed.append(f"{relative}:{node.lineno}")
    assert takers == dict.fromkeys(_TABLE_TAKERS, True)
    assert passed == []
