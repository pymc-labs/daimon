from __future__ import annotations

from datetime import UTC, datetime

import pytest
from celpy.evaluation import base_functions
from daimon.core.workflows import expressions
from daimon.core.workflows.expressions import (
    FUNCTIONS,
    MAX_DEPTH,
    MAX_SOURCE,
    ExpressionError,
    Ref,
    call_problems,
    check_expression,
    evaluate,
    expression_refs,
    identifiers,
    render,
)
from pydantic import JsonValue

NOW = datetime(2026, 11, 20, 12, tzinfo=UTC)
CONTEXT: dict[str, JsonValue] = {
    "inputs": {"n": 2, "tags": ["a", "b"]},
    "steps": {"draft": {"output": {"body": "Hi"}}},
}


def test_refs_follow_dots_and_literal_indexes_and_mark_has_guards() -> None:
    refs = expression_refs(
        "has(steps.draft.output) ? steps['draft'].output.body : inputs.tags[0] + x.y"
    )

    assert refs == [
        Ref(("steps", "draft", "output"), guarded=True),
        Ref(("steps", "draft", "output", "body")),
        Ref(("inputs", "tags")),
    ], "paths rooted at namespaces only, guards marked"


def test_render_keeps_the_type_of_a_lone_expression_and_joins_text() -> None:
    assert render("${{ inputs.n * 2 }}", CONTEXT, now=NOW) == 4, "a lone int stays an int"
    assert render({"to": ["${{ inputs.tags }}"]}, CONTEXT, now=NOW) == {"to": [["a", "b"]]}, "walks"
    assert render("n=${{ inputs.n }} ${{ inputs.tags }}", CONTEXT, now=NOW) == 'n=2 ["a","b"]', (
        "text around expressions makes a string"
    )
    assert render("${{ now() }}", CONTEXT, now=NOW) == "2026-11-20T12:00:00Z", "now() is injected"
    assert render("${{ lowerAscii(steps.draft.output.body) }}", CONTEXT, now=NOW) == "hi", "funcs"


def test_last_takes_the_final_items_of_a_list() -> None:
    assert render("${{ last(inputs.tags, 1) }}", CONTEXT, now=NOW) == ["b"], "the final one"
    assert render("${{ last(inputs.tags, 5) }}", CONTEXT, now=NOW) == ["a", "b"], "all when short"
    assert render("${{ last(inputs.tags, 0) }}", CONTEXT, now=NOW) == [], "none"


@pytest.mark.parametrize(
    ("source", "message"),
    [
        ("inputs.n +", "does not parse"),
        ("1" + " + 1" * MAX_SOURCE, "longer than"),
        ("(" * MAX_DEPTH + "1" + ")" * MAX_DEPTH, "nested too deeply"),
    ],
    ids=["parse", "length", "depth"],
)
def test_static_bounds_refuse_before_evaluating(source: str, message: str) -> None:
    with pytest.raises(ExpressionError, match=message):
        check_expression(source)


def test_step_budget_covers_macros() -> None:
    source = "[1,2,3,4,5,6,7,8,9,10].all(a, [1,2,3,4,5,6,7,8,9,10].all(b, a + b > 0))"

    assert evaluate(source, {}, now=NOW) is True, "fits the default budget"
    with pytest.raises(ExpressionError, match="too costly"):
        evaluate(source, {}, now=NOW, steps=100)


def test_runtime_errors_become_expression_errors() -> None:
    with pytest.raises(ExpressionError, match="failed"):
        evaluate("inputs.n / 0", CONTEXT, now=NOW)


def test_a_context_nested_past_the_stack_is_an_expression_error() -> None:
    deep: JsonValue = 1
    for _ in range(3000):
        deep = {"a": deep}

    with pytest.raises(ExpressionError, match="nested too deeply"):
        evaluate("inputs.n", {"inputs": deep}, now=NOW)


def test_any_value_compares_with_null_and_a_missing_field_still_fails() -> None:
    """CEL's heterogeneous equality: null equals only null, whatever the other side's type."""
    context: dict[str, JsonValue] = {"m": {"a": 1}, "n": None}
    for source, want in [("m != null", True), ("m.a != null", True), ("null == m", False)]:
        assert evaluate(source, context, now=NOW) is want, source
    assert evaluate("n != null", context, now=NOW) is False, "null equals null"
    with pytest.raises(ExpressionError):
        evaluate("m.b != null", context, now=NOW)


NUMBERS: dict[str, JsonValue] = {"n": 3, "d": 2.5, "whole": 3.0, "l": [1, 2], "m": {"a": 1}}


@pytest.mark.parametrize(
    ("source", "want"),
    [
        ("n > 2.5", True),
        ("d < n", True),
        ("n == whole", True),
        ("d == 2", False),
        ("n + d", 5.5),
        ("n * d", 7.5),
        ("n / 2.0", 1.5),
        ("d % 2", 0.5),
        ("[1] == [1.0]", True),
        ("m == {'a': 1.0}", True),
        ("1 in [1.0, 'x']", True),
        ("n / 2", 1),
    ],
)
def test_numeric_mixes_int_and_double_as_json_numbers(source: str, want: JsonValue) -> None:
    """Deliberate deviation from strict CEL, which refuses `3 > 2.5`: every JSON number is one
    type, a mix gives a double, and two ints keep CEL's whole-number division."""
    got = evaluate(source, NUMBERS, now=NOW)

    assert got == want and type(got) is type(want), f"{source} gave {got!r}"


@pytest.mark.parametrize(
    ("source", "want"),
    [
        ("1 == 'a'", False),
        ("1 != 'a'", True),
        ("true == 1", False),
        ("'a' == 'a'", True),
        ("[1, 'a'] == [1, 'a']", True),
        ("m == l", False),
    ],
)
def test_equality_between_different_types_is_false(source: str, want: bool) -> None:
    assert evaluate(source, NUMBERS, now=NOW) is want, source


def test_results_that_are_doubles_lists_and_maps_are_json() -> None:
    assert evaluate("d + 1", NUMBERS, now=NOW) == 3.5, "a double"
    assert evaluate("l + [3]", NUMBERS, now=NOW) == [1, 2, 3], "a concatenated list"
    assert evaluate("{'k': [1, 2.5]}", NUMBERS, now=NOW) == {"k": [1, 2.5]}, "a map literal"
    with pytest.raises(ExpressionError, match="not finite"):
        evaluate("d / 0", NUMBERS, now=NOW)


def test_string_gives_json_text_and_string_functions_refuse_other_types() -> None:
    null: dict[str, JsonValue] = {"z": None, "t": True, "l": [1, "a"]}
    assert evaluate("string(z)", null, now=NOW) == "null", "not Python's None"
    assert evaluate("string(t)", null, now=NOW) == "true", "not Python's True"
    assert evaluate("string(l)", null, now=NOW) == '[1,"a"]', "not a repr of CEL types"
    assert evaluate("join(l, '-')", null, now=NOW) == "1-a", "join shows items as text"
    with pytest.raises(ExpressionError, match="lowerAscii needs a string, not number 3"):
        evaluate("lowerAscii(n)", NUMBERS, now=NOW)


@pytest.mark.parametrize(
    ("source", "message"),
    [
        ("int('x')", 'int\\("x"\\) is not valid'),
        ("l[5]", "Index 5 is out of range: the list has 2 items"),
        ("m['b']", 'No key "b" in the map'),
        ("m.b", "there is no field b"),
        ("n.f", "a field was read from a number"),
        ("'a' < 1", "< cannot take string and number"),
        ("split('a', 'b')", "split is not a name or function"),
    ],
)
def test_errors_name_the_function_and_value_without_a_dump(source: str, message: str) -> None:
    with pytest.raises(ExpressionError, match=message) as caught:
        evaluate(source, NUMBERS, now=NOW)

    assert "activation" not in str(caught.value), "no activation dump"
    assert len(str(caught.value)) < 160, "short enough to read"


def test_render_names_the_field_an_error_sits_in() -> None:
    with pytest.raises(ExpressionError, match=r"^set\.rows\.1: Expression `m.b`"):
        render({"rows": ["fine", "${{ m.b }}"]}, NUMBERS, now=NOW, field="set")


def test_functions_table_lists_everything_that_runs() -> None:
    """The validator's list of known functions is what the evaluator really offers."""
    operators = {name for name in expressions._functions(NOW) if name.startswith("_")}  # pyright: ignore[reportPrivateUsage]
    ours = set(expressions._functions(NOW)) - operators  # pyright: ignore[reportPrivateUsage]
    builtin = {n for n in base_functions if not n.startswith("_") and not n.endswith("_")}
    macros = {"all", "exists", "exists_one", "filter", "map", "has", "dyn"}

    assert set(FUNCTIONS) == ours | builtin | macros, (
        "FUNCTIONS differs from what the evaluator runs"
    )


def test_identifiers_skip_macro_variables_and_calls_check_names_and_counts() -> None:
    assert identifiers("l.map(v, v + w).size() + inputs.x") == ["l", "w", "inputs"], "macro var"
    assert identifiers("has(steps.a.output.b)") == ["steps"], "has() names a path"
    assert call_problems("split(a, 'x')") == ["Unknown function: split"]
    assert call_problems("a.join(',', 1)") == ["join takes 1 to 2 values here, not 3"]
    assert call_problems("l.all(v, v > 1) && a.trim()") == [], "macros and methods pass"
