"""CEL expressions inside `${{ }}` templates: parsing, references and bounded evaluation.

A string holding one expression and nothing else keeps the value's type; text around
expressions makes a string. Evaluation is bounded three ways, since authors (and the
agents that edit drafts) write expressions that run unattended: source length, tree
depth (checked after parsing, before any recursion over the tree) and a step budget
shared with the sub-evaluators macros create. cel-python has no cost tracking of its
own, so the budget lives in `_BoundedEvaluator`.
"""

from __future__ import annotations

import dataclasses
import json
import math
import operator
import re
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from functools import cache
from typing import Final, override

import celpy
import lark
from celpy import celtypes
from celpy.adapter import json_to_cel
from celpy.celparser import CELParseError
from celpy.evaluation import (
    Activation,
    CELEvalError,
    CELFunction,
    CELUnsupportedError,
    Evaluator,
    Result,
    base_functions,
)
from pydantic import JsonValue

MAX_SOURCE: Final = 4096
MAX_DEPTH: Final = 200
MAX_STEPS: Final = 50_000
MAX_STRING: Final = 1 << 20
#: Names an expression may start from. `payload` (trigger mappings), `event` (event
#: matches), `message` and `thread` (mention triggers) and `result` (poll waits) exist only
#: where the spec says.
NAMESPACES: Final = frozenset(
    {
        "inputs",
        "trigger",
        "steps",
        "item",
        "index",
        "run",
        "workflow",
        "payload",
        "event",
        "message",
        "thread",
        "result",
    }
)

#: Every function an expression may call, with how many values it takes (the receiver of a
#: method call counts, so `size(x)` and `x.size()` are both 1) as a least and a most. The
#: validator refuses a name outside it; a contract test keeps it equal to what runs.
FUNCTIONS: Final[Mapping[str, tuple[int, int]]] = {
    "size": (1, 1),
    "contains": (2, 2),
    "type": (1, 1),
    "startsWith": (2, 2),
    "endsWith": (2, 2),
    "matches": (2, 2),
    "getDate": (1, 2),
    "getDayOfMonth": (1, 2),
    "getDayOfWeek": (1, 2),
    "getDayOfYear": (1, 2),
    "getFullYear": (1, 2),
    "getMonth": (1, 2),
    "getHours": (1, 2),
    "getMilliseconds": (1, 2),
    "getMinutes": (1, 2),
    "getSeconds": (1, 2),
    "bool": (1, 1),
    "bytes": (1, 1),
    "double": (1, 1),
    "duration": (1, 1),
    "int": (1, 1),
    "list": (1, 1),
    "null_type": (1, 1),
    "string": (1, 1),
    "timestamp": (1, 1),
    "uint": (1, 1),
    "lowerAscii": (1, 1),
    "upperAscii": (1, 1),
    "trim": (1, 1),
    "join": (1, 2),
    "last": (2, 2),
    "now": (0, 0),
    # Macros: the receiver, the loop variable and the body (map may filter first).
    "all": (3, 3),
    "exists": (3, 3),
    "exists_one": (3, 3),
    "filter": (3, 3),
    "map": (3, 4),
    "has": (1, 1),
    "dyn": (1, 1),
}
_MACROS: Final = frozenset({"all", "exists", "exists_one", "filter", "map"})

_EXPR = re.compile(r"\$\{\{(.*?)\}\}", re.DOTALL)


class ExpressionError(ValueError):
    """An expression that does not parse, exceeds a bound or fails to evaluate."""


@dataclass(frozen=True)
class Ref:
    """A dotted path an expression reads, such as `("steps", "draft", "output", "body")`."""

    path: tuple[str, ...]
    guarded: bool = False
    #: The whole chain, where `path` stops at a computed index: that one shows as `[]`.
    full: tuple[str, ...] = dataclasses.field(default=(), compare=False)


def expressions_in(text: str) -> list[str]:
    """The CEL sources inside a template string's `${{ }}` markers."""
    return [m.group(1).strip() for m in _EXPR.finditer(text)]


def is_single_expression(text: str) -> bool:
    match = _EXPR.fullmatch(text.strip())
    return match is not None and "${{" not in match.group(1)


@cache
def _environment() -> celpy.Environment:
    # Environment() raises the process recursion limit to 2500 once; one shared copy.
    return celpy.Environment()


@dataclass(frozen=True)
class _Node:
    """A parse tree node with plain types: rule name, then child nodes or token text."""

    data: str
    children: tuple[_Node | str, ...]

    def walk(self) -> list[_Node]:
        """This node and every node under it, outermost first."""
        out: list[_Node] = [self]
        for child in self.children:
            if isinstance(child, _Node):
                out.extend(child.walk())
        return out


def _plain(tree: lark.Tree[str]) -> _Node:
    return _Node(
        str(tree.data),
        tuple(_plain(c) if isinstance(c, lark.Tree) else str(c) for c in tree.children),
    )


def _depth(node: _Node) -> int:
    return 1 + max((_depth(c) for c in node.children if isinstance(c, _Node)), default=0)


@dataclass(frozen=True)
class _Compiled:
    tree: lark.Tree[Result]
    syntax: _Node


@cache
def _compile(source: str) -> _Compiled:
    if len(source) > MAX_SOURCE:
        raise ExpressionError(f"Expression is longer than {MAX_SOURCE} characters")
    try:
        # cel-python types its trees `lark.Tree` with no leaf type; leaves are tokens.
        tree = _environment().compile(source)  # pyright: ignore[reportUnknownMemberType, reportUnknownVariableType]
        syntax = _plain(tree)  # pyright: ignore[reportUnknownArgumentType]
        too_deep = _depth(syntax) > MAX_DEPTH
    except CELParseError as err:
        first_line = str(err.args[0]).splitlines()[0]
        raise ExpressionError(f"Expression does not parse: {first_line}") from err
    except RecursionError as err:
        raise ExpressionError("Expression is nested too deeply") from err
    if too_deep:
        raise ExpressionError("Expression is nested too deeply")
    return _Compiled(tree, syntax)  # pyright: ignore[reportUnknownArgumentType]


def check_expression(source: str) -> None:
    """Raise `ExpressionError` when `source` does not parse or breaks a static bound."""
    _compile(source)


def check_template(text: str) -> None:
    """Raise `ExpressionError` for the first expression in `text` that does not compile."""
    for source in expressions_in(text):
        _compile(source)


def _path(member: _Node) -> tuple[tuple[str, ...], tuple[str, ...]] | None:
    """The dotted path of a `member` chain rooted at a namespace, and the whole chain, or None.

    A string-literal index (`x['k']`) extends the path; a computed one ends it there, and
    shows as `[]` in the whole chain.
    """
    names: list[str] = []
    chain: list[str] = []
    node = member
    while True:
        head = node.children[0] if node.children else None
        if not isinstance(head, _Node):
            return None
        if node.data == "member" and len(node.children) == 1:
            node = head
        elif node.data in ("member_dot", "member_index"):
            key = node.children[1]
            name = str(key) if node.data == "member_dot" else _string_literal(key)
            names = [] if name is None else [name, *names]
            chain = [name or "[]", *chain]
            node = head
        elif node.data == "primary" and head.data == "ident":
            root = str(head.children[0])
            return ((root, *names), (root, *chain)) if root in NAMESPACES else None
        else:
            return None


def _string_literal(node: _Node | str) -> str | None:
    tokens = (
        [c for n in node.walk() for c in n.children if isinstance(c, str)]
        if isinstance(node, _Node)
        else [node]
    )
    text = tokens[0] if len(tokens) == 1 else ""
    return text[1:-1] if text[:1] in ("'", '"') else None


def expression_refs(source: str) -> list[Ref]:
    """Every namespace path the expression reads; paths under `has()` are guards."""
    refs: list[Ref] = []
    guarded: set[int] = set()
    consumed: set[int] = set()
    for node in _compile(source).syntax.walk():
        if node.data == "ident_arg" and node.children[0] == "has":
            guarded.update(id(n) for n in node.walk())
        if node.data != "member" or id(node) in consumed:
            continue
        found = _path(node)
        if found is not None:
            consumed.update(id(n) for n in node.walk())
            ref = Ref(found[0], guarded=id(node) in guarded, full=found[1])
            if ref not in refs:
                refs.append(ref)
    return refs


def identifiers(source: str) -> list[str]:
    """Every name the expression reads from its context, in order of first use. A macro's
    loop variable (`x` in `list.all(x, ...)`) is not one inside its body."""
    found: list[str] = []

    def visit(node: _Node, bound: frozenset[str]) -> None:
        head = node.children[0] if node.children else None
        if node.data == "primary" and isinstance(head, _Node) and head.data == "ident":
            name = str(head.children[0])
            if name not in bound and name not in found:
                found.append(name)
            return
        if (
            node.data == "member_dot_arg"
            and node.children[1] in _MACROS
            and len(node.children) == 3
            and isinstance(node.children[2], _Node)
            and isinstance(node.children[0], _Node)
        ):
            visit(node.children[0], bound)
            args = [c for c in node.children[2].children if isinstance(c, _Node)]
            variable = next((n for n in args[0].walk() if n.data == "ident"), None)
            inner = bound | {str(variable.children[0])} if variable else bound
            for arg in args[1:]:
                visit(arg, inner)
            return
        for child in node.children:
            if isinstance(child, _Node):
                visit(child, bound)

    visit(_compile(source).syntax, frozenset())
    return found


def calls(source: str) -> set[str]:
    """The names of the functions and methods the expression calls."""
    return {
        str(n.children[1 if n.data == "member_dot_arg" else 0])
        for n in _compile(source).syntax.walk()
        if n.data in ("ident_arg", "member_dot_arg")
    }


def call_problems(source: str) -> list[str]:
    """Calls to a function that does not exist, or with a count of values it does not take."""
    problems: list[str] = []
    for node in _compile(source).syntax.walk():
        if node.data not in ("ident_arg", "member_dot_arg"):
            continue
        method = node.data == "member_dot_arg"
        name = str(node.children[1 if method else 0])
        args = next((c for c in node.children[1:] if isinstance(c, _Node)), None)
        count = sum(isinstance(c, _Node) for c in args.children) if args else 0
        count += method
        if name not in FUNCTIONS:
            problems.append(f"Unknown function: {name}")
            continue
        low, high = FUNCTIONS[name]
        if not low <= count <= high:
            wanted = str(low) if low == high else f"{low} to {high}"
            problems.append(f"{name} takes {wanted} values here, not {count}")
    return problems


def template_refs(text: str) -> list[Ref]:
    return [ref for source in expressions_in(text) for ref in expression_refs(source)]


_NO_SEPARATOR: Final = celtypes.StringType("")


class _Budget:
    def __init__(self, steps: int) -> None:
        self.left = steps


class _BoundedEvaluator(Evaluator):
    def __init__(self, ast: lark.Tree[Result], activation: Activation, budget: _Budget) -> None:
        super().__init__(ast, activation=activation)  # pyright: ignore[reportUnknownMemberType]  # untyped lark.Tree
        self.budget = budget

    @override
    def sub_evaluator(self, ast: lark.Tree[Result]) -> Evaluator:
        return _BoundedEvaluator(ast, self.activation, self.budget)

    # lark calls `_visit_tree` for every node (`visit` only for the root), so the budget is here.
    @override
    def _visit_tree(self, tree: lark.Tree[Result]) -> Result:
        self.budget.left -= 1
        if self.budget.left < 0:
            raise ExpressionError("Expression is too costly to evaluate")
        value: Result = super()._visit_tree(tree)  # pyright: ignore[reportUnknownVariableType]  # lark.Interpreter generics
        if isinstance(value, celtypes.StringType | celtypes.BytesType) and len(value) > MAX_STRING:
            raise ExpressionError("Expression builds a value that is too large")
        return value  # pyright: ignore[reportUnknownVariableType]  # Result holds an untyped Tree


class _NotJson(ExpressionError):
    """A result that is no JSON value: `evaluate` adds the expression to the message."""


class _Fail(TypeError):
    """A function or operator that cannot take its values. A `TypeError` so the evaluator
    turns it into an error value; `evaluate` shows its message as written."""


_NUMBERS: Final = (celtypes.IntType, celtypes.UintType, celtypes.DoubleType)
_KINDS: Final = {
    "NullType": "null",
    "NoneType": "null",
    "BoolType": "boolean",
    "IntType": "number",
    "UintType": "number",
    "DoubleType": "number",
    "StringType": "string",
    "BytesType": "bytes",
    "ListType": "list",
    "MapType": "map",
    "TimestampType": "timestamp",
    "DurationType": "duration",
}
_SYMBOLS: Final = {
    "relation_lt": "<",
    "relation_le": "<=",
    "relation_gt": ">",
    "relation_ge": ">=",
    "relation_in": "in",
    "addition_add": "+",
    "addition_sub": "-",
    "multiplication_mul": "*",
    "multiplication_div": "/",
    "multiplication_mod": "%",
    "unary_neg": "-",
    "unary_not": "!",
}


def _kind(value: object) -> str:
    if value is None:
        return "null"
    if isinstance(value, bool):
        return "boolean"
    name = type(value).__name__
    if name in _KINDS:
        return _KINDS[name]
    return {
        "str": "string",
        "int": "number",
        "float": "number",
        "list": "list",
        "dict": "map",
        "bytes": "bytes",
    }.get(name, name)


def _is_null(value: object) -> bool:
    return value is None or isinstance(value, celtypes.NullType)


def _show(value: object) -> str:
    """A value for an error message: its JSON text, cut short."""
    try:
        text = json.dumps(_to_json(value), ensure_ascii=False)
    except (ExpressionError, TypeError, ValueError):
        return _kind(value)
    return text if len(text) <= 40 else text[:37] + "..."


def _same(a: object, b: object) -> bool:
    """JSON equality: numbers by value whatever their type, other types equal only to their
    own kind, lists and maps deep. CEL would raise on `1 == 'a'`; a workflow author expects
    false."""
    if _is_null(a) or _is_null(b):
        return _is_null(a) and _is_null(b)
    if isinstance(a, celtypes.BoolType) or isinstance(b, celtypes.BoolType):
        return isinstance(a, celtypes.BoolType) and isinstance(b, celtypes.BoolType) and a == b
    if isinstance(a, _NUMBERS) and isinstance(b, _NUMBERS):
        return (float(a) if isinstance(a, celtypes.DoubleType) else int(a)) == (
            float(b) if isinstance(b, celtypes.DoubleType) else int(b)
        )
    if isinstance(a, celtypes.ListType) and isinstance(b, celtypes.ListType):
        return len(a) == len(b) and all(_same(x, y) for x, y in zip(a, b, strict=True))
    if isinstance(a, celtypes.MapType) and isinstance(b, celtypes.MapType):
        return a.keys() == b.keys() and all(_same(v, b[k]) for k, v in a.items())
    if isinstance(a, celtypes.StringType) and isinstance(b, celtypes.StringType):
        return str(a) == str(b)
    return type(a) is type(b) and bool(a == b)


def _operator(symbol: str, base: CELFunction) -> CELFunction:
    """An operator that treats int and double as one number type (the result of a mix is a
    double) and names its operands when it cannot apply. Errors pass through untouched."""

    def run(a: Result, b: Result) -> Result:
        if isinstance(a, CELEvalError) or isinstance(b, CELEvalError):
            return base(a, b)
        if (
            isinstance(a, _NUMBERS)
            and isinstance(b, _NUMBERS)
            and isinstance(a, celtypes.DoubleType) != isinstance(b, celtypes.DoubleType)
        ):
            a, b = celtypes.DoubleType(float(a)), celtypes.DoubleType(float(b))
        if symbol == "%" and isinstance(a, celtypes.DoubleType):
            if float(b) == 0:  # pyright: ignore[reportArgumentType]
                raise _Fail("% divides by zero")
            return celtypes.DoubleType(math.fmod(float(a), float(b)))  # pyright: ignore[reportArgumentType]
        try:
            return base(a, b)
        except TypeError as err:
            raise _Fail(f"{symbol} cannot take {_kind(a)} and {_kind(b)}") from err

    return run


def _plain_text(value: object) -> str:
    """A string as itself, anything else as its compact JSON text."""
    plain = _to_json(value)
    return (
        plain
        if isinstance(plain, str)
        else json.dumps(plain, separators=(",", ":"), ensure_ascii=False)
    )


def _guard(name: str, function: CELFunction) -> CELFunction:
    """A built-in whose failures say which function and which value."""

    def run(*args: Result) -> Result:
        try:
            out = function(*args)
        except _Fail:
            raise
        except (ValueError, OverflowError, ZeroDivisionError) as err:
            shown = ", ".join(_show(a) for a in args)
            raise _Fail(f"{name}({shown}) is not valid") from err
        except (TypeError, AttributeError) as err:
            shown = " and ".join(_kind(a) for a in args)
            raise _Fail(f"{name} cannot take {shown}") from err
        if isinstance(out, CELEvalError):
            shown = ", ".join(_show(a) for a in args)
            raise _Fail(f"{name}({shown}) is not valid") from None
        return out

    return run


def _string_arg(name: str, value: object) -> str:
    if not isinstance(value, celtypes.StringType):
        raise _Fail(f"{name} needs a string, not {_kind(value)} {_show(value)}")
    return str(value)


def _contains(item: Result, container: Result) -> Result:
    if isinstance(item, CELEvalError):
        return item
    if isinstance(container, CELEvalError):
        return container
    if not isinstance(container, celtypes.ListType | celtypes.MapType):
        raise _Fail(f"in cannot take {_kind(item)} and {_kind(container)}")
    return celtypes.BoolType(any(_same(c, item) for c in container))


def _index(container: Result, key: Result) -> Result:
    try:
        return operator.getitem(container, key)  # pyright: ignore[reportCallIssue, reportArgumentType, reportUnknownVariableType]
    except IndexError as err:
        count = len(container) if isinstance(container, celtypes.ListType) else 0
        raise _Fail(f"Index {_show(key)} is out of range: the list has {count} items") from err
    except KeyError as err:
        raise _Fail(f"No key {_show(key)} in the map") from err
    except TypeError as err:
        raise _Fail(f"[ ] cannot take {_kind(container)} and {_kind(key)}") from err


def _functions(now: datetime) -> dict[str, CELFunction]:
    def lower_ascii(value: celtypes.Value) -> celtypes.Value:
        return celtypes.StringType(_string_arg("lowerAscii", value).lower())

    def upper_ascii(value: celtypes.Value) -> celtypes.Value:
        return celtypes.StringType(_string_arg("upperAscii", value).upper())

    def trim(value: celtypes.Value) -> celtypes.Value:
        return celtypes.StringType(_string_arg("trim", value).strip())

    def join(values: celtypes.Value, separator: celtypes.Value = _NO_SEPARATOR) -> celtypes.Value:
        if not isinstance(values, list):
            raise _Fail(f"join needs a list, not {_kind(values)} {_show(values)}")
        return celtypes.StringType(
            _string_arg("join", separator).join(_plain_text(v) for v in values)
        )

    def last(values: celtypes.Value, count: celtypes.Value) -> celtypes.Value:
        if not isinstance(values, list) or not isinstance(
            count, celtypes.IntType | celtypes.UintType
        ):
            raise _Fail(
                f"last needs a list and a whole number, not {_kind(values)} and {_kind(count)}"
            )
        return celtypes.ListType(values[max(len(values) - int(count), 0) :])

    def current_time() -> celtypes.Value:
        return celtypes.TimestampType(now)

    def string(value: celtypes.Value) -> celtypes.Value:
        return celtypes.StringType(_plain_text(value))

    # Everything but the operators and the macros, which the evaluator runs itself.
    guarded = {
        name: _guard(name, function)
        for name, function in base_functions.items()
        if not name.startswith("_") and not name.endswith("_")
    }
    operators = {
        symbol: _operator(symbol, base_functions[f"_{symbol}_"])
        for symbol in ("<", "<=", ">", ">=", "+", "-", "*", "/", "%")
    }

    def equal(a: Result, b: Result) -> Result:
        if isinstance(a, CELEvalError) or isinstance(b, CELEvalError):
            return a if isinstance(a, CELEvalError) else b
        return celtypes.BoolType(_same(a, b))

    def not_equal(a: Result, b: Result) -> Result:
        out = equal(a, b)
        return out if isinstance(out, CELEvalError) else celtypes.BoolType(not out)

    return {
        **guarded,
        **{f"_{symbol}_": function for symbol, function in operators.items()},
        "lowerAscii": lower_ascii,
        "upperAscii": upper_ascii,
        "trim": trim,
        "join": join,
        "last": last,
        "now": current_time,
        "string": string,
        "_==_": equal,
        "_!=_": not_equal,
        "_in_": _contains,
        "_[_]": _index,
    }


def _to_json(value: object) -> JsonValue:
    match value:
        case celtypes.BoolType() | bool():
            return bool(value)
        case celtypes.TimestampType():
            return value.astimezone(UTC).isoformat().replace("+00:00", "Z")
        case celtypes.DurationType() | timedelta():
            return f"{value.total_seconds():g}s"
        case celtypes.NullType() | None:
            return None
        case celtypes.DoubleType() | float():
            if not math.isfinite(value):
                raise _NotJson("gives a number that is not finite")
            return float(value)
        case celtypes.IntType() | celtypes.UintType() | int():
            return int(value)
        case str():
            return str(value)
        case bytes():
            return value.decode("utf-8", errors="replace")
        case celtypes.MapType() | dict():
            return {str(k): _to_json(v) for k, v in value.items()}  # pyright: ignore[reportUnknownVariableType, reportUnknownArgumentType]
        case celtypes.ListType() | list():
            return [_to_json(v) for v in value]  # pyright: ignore[reportUnknownVariableType, reportUnknownArgumentType]
        case _:
            raise _NotJson(f"gives a {_kind(value)}, which is not JSON")


_UNDECLARED: Final = re.compile(r"undeclared reference to '?(\w+)'?")
_MEMBER: Final = re.compile(r"no such member in mapping: '(.*)'")
_OVERLOAD: Final = re.compile(
    r"no matching overload for (?:Token\('RULE', )?'?(\w+)'?\)? applied to"
)
_CLASS: Final = re.compile(r"<class '[\w.]*?(\w+)'>")
_SELECTION: Final = re.compile(r"with type: '<class '[\w.]*?(\w+)'>' does not support field")


def _explain(err: Exception) -> str:
    """Why an evaluation failed, in a sentence: no activation dump, no library wording."""
    cause = err.__cause__
    if isinstance(cause, _Fail):
        return str(cause)
    text = str(err.args[0]) if err.args else ""
    if found := _UNDECLARED.match(text):
        return f"{found[1]} is not a name or function available here"
    if found := _MEMBER.match(text):
        return f"there is no field {found[1]}"
    if found := _SELECTION.search(text):
        return f"a field was read from a {_KINDS.get(found[1], found[1])}, which has none"
    if found := _OVERLOAD.search(text):
        symbol = _SYMBOLS.get(found[1], found[1])
        kinds = " and ".join(_KINDS.get(c, c) for c in map(str, _CLASS.findall(text)))
        return f"{symbol} cannot take {kinds}"
    if text == "no such overload":
        return "it was called with values it does not take"
    if "division by zero" in text or isinstance(cause, ZeroDivisionError):
        return "it divides by zero"
    return text.splitlines()[0][:120] if text else "it could not be evaluated"


def _brief(source: str) -> str:
    return f"`{source if len(source) <= 80 else source[:77] + '...'}`"


def evaluate(
    source: str, context: Mapping[str, JsonValue], *, now: datetime, steps: int = MAX_STEPS
) -> JsonValue:
    """Evaluate one CEL source against JSON `context`, within the step budget."""
    tree = _compile(source).tree
    environment = _environment()
    runner = celpy.InterpretedRunner(environment, tree, _functions(now))
    evaluator = _BoundedEvaluator(tree, runner.new_activation(), _Budget(steps))
    try:
        # Inside the try: a deeply nested payload overflows the converter, too.
        activation: dict[str, celtypes.Value] = {k: json_to_cel(v) for k, v in context.items()}
        return _to_json(evaluator.evaluate(activation))
    except (CELEvalError, CELUnsupportedError) as err:
        raise ExpressionError(f"Expression {_brief(source)} failed: {_explain(err)}") from err
    except _NotJson as err:
        raise ExpressionError(f"Expression {_brief(source)} {err}") from err
    except RecursionError as err:
        raise ExpressionError("Expression is nested too deeply") from err


def render(
    value: JsonValue,
    context: Mapping[str, JsonValue],
    *,
    now: datetime,
    steps: int = MAX_STEPS,
    field: str = "",
) -> JsonValue:
    """Evaluate every template string inside `value` (dicts and lists walked). A failure
    names the field it sits in, as `field` and the keys down to it (`set.url`)."""
    if isinstance(value, dict):
        return {
            k: render(v, context, now=now, steps=steps, field=f"{field}.{k}" if field else k)
            for k, v in value.items()
        }
    if isinstance(value, list):
        return [
            render(v, context, now=now, steps=steps, field=f"{field}.{i}" if field else str(i))
            for i, v in enumerate(value)
        ]
    if not isinstance(value, str) or "${{" not in value:
        return value

    def piece(match: re.Match[str]) -> str:
        result = evaluate(match.group(1).strip(), context, now=now, steps=steps)
        return result if isinstance(result, str) else _text(result)

    try:
        if is_single_expression(value):
            return evaluate(expressions_in(value)[0], context, now=now, steps=steps)
        return _EXPR.sub(piece, value)
    except ExpressionError as err:
        if not field:
            raise
        raise ExpressionError(f"{field}: {err}") from err


def _text(value: JsonValue) -> str:
    return "" if value is None else json.dumps(value, separators=(",", ":"), ensure_ascii=False)
