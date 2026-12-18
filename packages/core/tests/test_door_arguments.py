"""Catch changes to what a person approves and what the receiver reads."""

import itertools
import uuid
from dataclasses import replace
from decimal import Decimal
from typing import cast

import pytest
from daimon.core.door_approval import Decision, decide, decision_id, proof_id, run_id
from daimon.core.door_arguments import prepare_arguments
from daimon_door import ToolKind, strict_json
from hypothesis import given
from hypothesis import strategies as st


@given(st.dictionaries(st.sampled_from(["α", "é", "w"]), st.integers(), min_size=1))
def test_permutations_preserve_the_face_and_match_every_member(values: dict[str, int]) -> None:
    original = prepare_arguments("sample", "change", {"outer": [values, {}], "empty": []})
    for items in itertools.permutations(values.items()):
        candidate = prepare_arguments("sample", "change", {"empty": [], "outer": [dict(items), {}]})
        decoded = strict_json(candidate.ordered)
        assert isinstance(decoded, dict) and list(decoded) == ["empty", "outer"]
        outer = decoded["outer"]
        assert isinstance(outer, list) and isinstance(outer[0], dict)
        assert list(outer[0].items()) == list(items)
        assert decoded == {"empty": [], "outer": [values, {}]}
        assert candidate.matches(original)
    for key in values:
        changed = values | {key: values[key] + 1}
        assert not original.matches(
            prepare_arguments("sample", "change", {"outer": [changed, {}], "empty": []})
        )


def test_exact_digests_and_scale() -> None:
    args = prepare_arguments("sample", "change", b'{"b":20e-1,"a":1.0,"z":-0.00}')
    assert args.ordered == '{"b":2.0,"a":1.0,"z":-0.00}'
    assert args.comparison == b'["sample","change",{"a":1e0,"b":2e0,"z":0}]'
    assert args.match_hash == "n5AJ0rQ52Pq7SO-Bu1_tx1ebm3MMuXND6-lkkGnWHzc"
    assert args.op == "P3zQpqO8HJ6k3VviMtsTV1JXVwtGNKLkXloWWv_hwZ8"
    assert not args.matches(replace(args, comparison=b'["sample","change",{}]'))
    assert not args.matches(replace(args, match_hash="different"))


@pytest.mark.parametrize(
    ("raw", "ordered", "comparison"),
    [
        (b'{"x":-0}', '{"x":0}', b'["sample","change",{"x":0}]'),
        (b'{"x":1.2300e-3}', '{"x":0.0012300}', b'["sample","change",{"x":123e-5}]'),
        (b'{"x":1e3}', '{"x":1000.0}', b'["sample","change",{"x":1e3}]'),
    ],
)
def test_number_spelling_preserves_fractional_scale(
    raw: bytes, ordered: str, comparison: bytes
) -> None:
    args = prepare_arguments("sample", "change", raw)
    assert args.ordered == ordered, "the stored number preserves fractional scale"
    assert args.comparison == comparison, "equivalent spellings compare by value"


@pytest.mark.parametrize(
    "raw",
    [
        b'{"a":1,"\\u0061":2}',
        b'{"x":"\\ud800"}',
        b'{"x":"\xff"}',
        b'{"x":NaN}',
        b'{"x":1e400}',
        b'{"x":1e-400}',
        b'{"x":9007199254740993.0}',
        pytest.param(b'{"x":1000000000000000100.0}', id="rounded-integral-decimal"),
        pytest.param({"x": 1000000000000000100.0}, id="rounded-integral-float"),
        b'{"x":0.10000000000000001}',
        b'{"x":0e-100000000}',
        b'{"x":{"access_token":"example"}}',
        pytest.param({"access_token": "example"}, id="access-token-key"),
        pytest.param({"sessions_access_token": "example"}, id="session-token-key"),
        pytest.param({"x": [{"sessions_access_token": "example"}]}, id="nested-session-token-key"),
        pytest.param({"cache_access_token": "example"}, id="cache-access-token-key"),
        pytest.param({"x": "A\u034fB"}, id="invisible-joiner-value"),
        pytest.param({"pass\u034fword": "example"}, id="invisible-joiner-key"),
        pytest.param({"x": "A\ufe0f"}, id="invisible-variation-selector"),
        pytest.param({"x": "a\x00b"}, id="nul-value"),
        pytest.param({"x": "a\x08b"}, id="backspace-value"),
        pytest.param({"x": "a\x1bb"}, id="escape-value"),
        pytest.param({"x\t": "example"}, id="tab-key"),
        pytest.param({"x\r": "example"}, id="carriage-return-key"),
        {"x": "\u0085"},
        {"\u202e": "x"},
        {"x[0]": "forged path"},
        {"x": "é" * 8001},
        {"x": ["雪" * 8000] * 7},
        b'{"x":' + b"[" * 9 + b"0" + b"]" * 9 + b"}",
        b" " * (128 * 1024) + b"{}",
        b'{"x":1}{}',
        b"[]",
        b"null",
        None,
        {"x": (1,)},
        {"x": Decimal("1.2")},
    ],
)
def test_refuses_unrepresentable_values(raw: object) -> None:
    with pytest.raises(ValueError):
        prepare_arguments("sample", "change", raw)


def test_native_values_and_unicode() -> None:
    args = prepare_arguments(
        "sample",
        "change",
        {"max_tokens": 2, "text": "e\u0301\r\n\t\u2028\u2029", "author_name": "Ada"},
    )
    assert (
        args.ordered == '{"max_tokens":2,"text":"e\u0301\\n\\t\\u2028\\u2029","author_name":"Ada"}'
    )
    assert strict_json(args.ordered) == {
        "max_tokens": 2,
        "text": "e\u0301\n\t\u2028\u2029",
        "author_name": "Ada",
    }
    assert (
        prepare_arguments("sample", "change", {"cache_read_input_tokens": 2}).ordered
        == '{"cache_read_input_tokens":2}'
    ), "named cache counts are ordinary metadata"
    assert prepare_arguments("sample", "change").ordered == "{}"
    for first, second in (
        (9007199254740992, 9007199254740993),
        (True, 1),
        (1, "1"),
        ("é", "e\u0301"),
        ([1, 2], [2, 1]),
    ):
        assert not prepare_arguments("sample", "change", {"x": first}).matches(
            prepare_arguments("sample", "change", {"x": second})
        )


def test_large_integer_stays_exact() -> None:
    args = prepare_arguments("sample", "change", b'{"x":1000000000000000100}')
    assert args.ordered == '{"x":1000000000000000100}'
    assert strict_json(args.ordered) == {"x": 1000000000000000100}
    assert args.matches(prepare_arguments("sample", "change", {"x": 1000000000000000100}))


def test_display_boundary_and_quoted_keys() -> None:
    value = "雪" * 8000
    args = prepare_arguments("sample", "change.v2", {'x."y"': value, "max_tokens": 2})
    assert args.ordered == '{"x.\\"y\\"":"' + value + '","max_tokens":2}'
    assert prepare_arguments("sample", "change.v2", args.ordered.encode()) == args


@pytest.mark.parametrize(("server", "tool"), [("Upper", "change"), ("sample", "*"), ("a\n", "b")])
def test_names_follow_registration_and_toolset(server: str, tool: str) -> None:
    with pytest.raises(ValueError):
        prepare_arguments(server, tool)


def test_decision_identity_preserves_unicode() -> None:
    tenant = uuid.UUID("12345678-1234-5678-9234-567812345678")
    run = run_id(tenant, "guild", "parent", "thread", "café")
    assert str(run) == "593019fe-5bd0-559e-8448-60eefc449b1c"
    decision = decision_id("session-é", "use-雪")
    assert decision == '["managed_agents","session-é","use-雪"]'
    assert str(proof_id(tenant, run, decision)) == "a747833f-4d69-57e1-84c4-6a16668d358c"


@pytest.mark.parametrize(
    ("declared", "overrides", "expected"),
    [
        ("write", {"reserved": False, "verified": False}, Decision.ORDINARY),
        ("read", {"verified": False}, Decision.REFUSE),
        (None, {}, Decision.UNDECLARED),
        (cast("ToolKind", "unknown"), {"automatic": False}, Decision.REFUSE),
        ("needs_a_person", {"denied": True, "explicit_ask": True}, Decision.REFUSE),
        ("write", {"read_only": True, "explicit_ask": True}, Decision.REFUSE),
        ("read", {"read_only": True, "attended_write": False}, Decision.READ),
        ("read", {"explicit_ask": True}, Decision.REFUSE),
        ("read", {"operator_write": True}, Decision.REFUSE),
        ("needs_a_person", {"attended_write": False}, Decision.REFUSE),
        ("needs_a_person", {}, Decision.ASK),
        ("write", {"explicit_ask": True}, Decision.ASK),
        ("write", {}, Decision.AUTOMATIC_UNAVAILABLE),
        ("write", {"automatic": False}, Decision.ASK),
    ],
)
def test_signed_policy_order(
    declared: ToolKind | None, overrides: dict[str, bool], expected: Decision
) -> None:
    facts = {
        "reserved": True,
        "verified": True,
        "denied": False,
        "read_only": False,
        "explicit_ask": False,
        "operator_write": False,
        "attended_write": True,
        "automatic": True,
    }
    assert decide(declared=declared, **(facts | overrides)) is expected
