import json
from pathlib import Path
from typing import cast

import pytest
from daimon.adapters.mcp.personal_access import (
    personal_read_names,
    personal_tool_decision,
    personal_tool_refusal,
)
from daimon.core.config import DoorSettings
from daimon.core.door_approval import Decision
from daimon_door import JsonValue, ToolKind
from hypothesis import given
from hypothesis import strategies as st

ROOT = Path(__file__).parents[4]
FIXTURE = ROOT / "packages/testing/daimon/testing/door_fixtures/card/personal-write-refused.json"


@pytest.fixture
def declaration() -> DoorSettings:
    return DoorSettings(
        tools=(
            ("records_search", "read"),
            ("records_add", "write"),
            ("records_share", "needs_a_person"),
        )
    )


@pytest.fixture
def unrestricted() -> dict[str, frozenset[str]]:
    return {"denied": frozenset(), "asks": frozenset(), "operator_writes": frozenset()}


@pytest.fixture
def frozen_refusals() -> dict[str, JsonValue]:
    return json.loads(FIXTURE.read_text(encoding="utf-8"))


def test_personal_list_and_write_refusal_match_the_frozen_contract(
    declaration, unrestricted, frozen_refusals
):
    undeclared = frozen_refusals["tool_in_neither_list"]
    assert isinstance(undeclared, dict), "the frozen example includes an undeclared call"

    visible = personal_read_names(declaration, **unrestricted)
    write_refusal = personal_tool_refusal(7, declaration, "records_add", **unrestricted)
    restricted = unrestricted | {"denied": frozenset({"records_unlisted"})}
    undeclared_refusal = personal_tool_refusal(8, declaration, "records_unlisted", **restricted)

    assert list(visible) == frozen_refusals["tools_list_shows"], "discovery must match the record"
    assert write_refusal == frozen_refusals["response"], "a direct write must match the record"
    assert undeclared_refusal == undeclared["response"], "undeclared must precede denial"


@given(
    st.lists(
        st.tuples(
            st.integers(min_value=0, max_value=99),
            st.sampled_from(("read", "write", "needs_a_person")),
            st.booleans(),
            st.booleans(),
            st.booleans(),
        ),
        unique_by=lambda row: row[0],
        max_size=8,
    )
)
def test_personal_list_and_call_always_agree(
    rows: list[tuple[int, ToolKind, bool, bool, bool]],
) -> None:
    """Direct admission and discovery agree in declaration order, within the read policy."""
    tools = tuple((f"tool-{number}", kind) for number, kind, _, _, _ in rows)
    door = DoorSettings(tools=tools)
    denied = frozenset(f"tool-{number}" for number, _, blocked, _, _ in rows if blocked)
    asks = frozenset(f"tool-{number}" for number, _, _, ask, _ in rows if ask)
    operator_writes = frozenset(f"tool-{number}" for number, _, _, _, write in rows if write)
    policy = {"denied": denied, "asks": asks, "operator_writes": operator_writes}

    visible = personal_read_names(door, **policy)
    callable_in_order = tuple(
        name for name, _ in tools if personal_tool_decision(door, name, **policy) is Decision.READ
    )
    assert visible == callable_in_order, "discovery must match direct admission in declared order"
    declared_reads = {name for name, kind in tools if kind == "read"}
    restricted_names = denied | asks | operator_writes
    assert set(visible) <= declared_reads, "only declared reads may be visible"
    assert restricted_names.isdisjoint(visible), "restricted reads must be hidden"
    assert declared_reads - set(visible) <= restricted_names, "unrestricted reads must be visible"


@pytest.mark.parametrize("name", ["records_add", "records_share"])
@pytest.mark.parametrize("ask", [False, True])
def test_both_write_kinds_refuse_without_a_confirmation_path(declaration, unrestricted, name, ask):
    if ask:
        unrestricted["asks"] = frozenset({name})

    assert personal_tool_decision(declaration, name, **unrestricted) is Decision.REFUSE, (
        "personal writes must refuse with or without a request for approval"
    )


def test_denial_precedes_the_personal_write_explanation(declaration, unrestricted, frozen_refusals):
    write_without_denial = personal_tool_refusal(7, declaration, "records_share", **unrestricted)
    restricted = unrestricted | {"denied": frozenset({"records_share"})}
    denied_write = personal_tool_refusal(7, declaration, "records_share", **restricted)

    assert write_without_denial == frozen_refusals["response"], (
        "a personal write must direct people to chat"
    )
    assert denied_write == {
        "jsonrpc": "2.0",
        "id": 7,
        "error": {"code": -32000, "message": "You can't use this tool here."},
    }, "an explicit denial must take precedence over the chat explanation"


@pytest.mark.parametrize(
    ("restriction", "message"),
    [
        ("asks", "This tool needs approval. Ask in a Daimon chat."),
        ("denied", "You can't use this tool here."),
        ("operator_writes", "You can't use this tool here."),
    ],
)
def test_personal_read_respects_ask_disabled_and_operator_write(
    declaration, unrestricted, restriction, message
):
    policy = unrestricted | {restriction: frozenset({"records_search"})}

    assert personal_tool_decision(declaration, "records_search", **policy) is Decision.REFUSE, (
        "a restricted read must refuse even when called by name"
    )
    assert personal_read_names(declaration, **policy) == (), "a restricted read must be hidden"
    assert personal_tool_refusal(7, declaration, "records_search", **policy) == {
        "jsonrpc": "2.0",
        "id": 7,
        "error": {"code": -32000, "message": message},
    }, "a restricted read must return the corresponding generic refusal"


@pytest.mark.parametrize("name", ["list_items", "", "Records_search", "records_search "])
def test_undeclared_names_never_become_reads(declaration, unrestricted, frozen_refusals, name):
    undeclared = frozen_refusals["tool_in_neither_list"]
    assert isinstance(undeclared, dict), "the frozen example includes an undeclared call"
    assert personal_tool_decision(declaration, name, **unrestricted) is Decision.UNDECLARED, (
        "only an exact declared name may be classified as a read"
    )
    assert personal_tool_refusal(8, declaration, name, **unrestricted) == undeclared["response"], (
        "all unrecognized names must return the recorded refusal"
    )


def test_personal_refusal_preserves_request_id_and_owns_its_response(
    declaration, unrestricted, frozen_refusals
):
    for request_id in (0, "7", "例"):
        response = personal_tool_refusal(request_id, declaration, "records_add", **unrestricted)
        assert response["id"] == request_id, "the refusal must preserve the request ID value"
        assert type(response["id"]) is type(request_id), "the refusal must preserve the ID type"

    for invalid_id in (True, None):
        with pytest.raises(ValueError):
            personal_tool_refusal(
                cast("int | str", invalid_id), declaration, "records_add", **unrestricted
            )

    response = personal_tool_refusal(7, declaration, "records_add", **unrestricted)
    error = response["error"]
    assert isinstance(error, dict), "the refusal contains an error object"
    refusal_data = error["data"]
    assert isinstance(refusal_data, dict), "the write refusal contains structured data"
    response["id"] = 0
    error["message"] = "example"
    refusal_data["changed"] = True

    following = personal_tool_refusal(7, declaration, "records_add", **unrestricted)
    assert following is not response, "each call must return its own response object"
    assert following == frozen_refusals["response"], (
        "editing one refusal must leave later refusals intact, including their nested data"
    )


def test_personal_refusal_cannot_be_rendered_for_an_admitted_read(declaration, unrestricted):
    with pytest.raises(ValueError):
        personal_tool_refusal(7, declaration, "records_search", **unrestricted)


def test_empty_declaration_exposes_nothing(unrestricted):
    door = DoorSettings(tools=())

    assert personal_read_names(door, **unrestricted) == (), "an empty declaration exposes no reads"
    assert personal_tool_decision(door, "records_search", **unrestricted) is Decision.UNDECLARED, (
        "direct calls still require a declared tool"
    )
