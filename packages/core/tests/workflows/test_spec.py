from __future__ import annotations

import copy
import json
from pathlib import Path
from typing import Any

import pytest
from daimon.core.workflows.spec import (
    can_spend,
    dump_spec,
    parse_duration,
    parse_spec,
    spec_hash,
    spec_json_schema,
)
from pydantic import ValidationError

FIXTURES = Path(__file__).parents[4] / "web/src/modules/workflows/fixtures/validation.json"
SEEDS: list[dict[str, Any]] = [
    c["spec"] for c in json.loads(FIXTURES.read_text())["cases"] if "seed" in c
]


def test_every_seed_spec_dumps_back_to_what_its_author_wrote() -> None:
    assert SEEDS, "the fixtures carry the mock seed specs"
    for document in SEEDS:
        assert dump_spec(parse_spec(document)) == document, f"{document['name']} round trip"


def test_spec_hash_ignores_key_order_but_not_content() -> None:
    document = SEEDS[0]
    reordered = dict(reversed(list(document.items())))
    changed = copy.deepcopy(document) | {"name": "Other"}

    assert spec_hash(parse_spec(reordered)) == spec_hash(parse_spec(document)), "key order"
    assert spec_hash(parse_spec(changed)) != spec_hash(parse_spec(document)), "content"


def test_unknown_fields_and_two_wait_modes_are_refused() -> None:
    document = copy.deepcopy(SEEDS[0]) | {"surprise": True}
    with pytest.raises(ValidationError):
        parse_spec(document)
    wait = {"kind": "wait", "for": "1h", "until": "${{ inputs.at }}"}
    two_modes = copy.deepcopy(SEEDS[0]) | {"nodes": {"pause": wait}, "start": "pause"}
    with pytest.raises(ValidationError, match="exactly one"):
        parse_spec(two_modes)


def test_json_schema_uses_the_authored_names() -> None:
    schema = json.dumps(spec_json_schema())

    for alias in ('"schema"', '"else"', '"for"', '"as"', '"with"', '"maxLength"'):
        assert alias in schema, f"{alias} in the JSON Schema"
    assert "schema_" not in schema and "else_" not in schema, "no Python field names leak"


def test_parse_duration_adds_its_parts() -> None:
    assert parse_duration("1h30m").total_seconds() == 5400, "1h30m"
    assert parse_duration("2d").days == 2, "2d"


def test_nested_properties_required_and_spend_cap_parse_and_are_checked() -> None:
    from daimon.core.workflows.brief import check_output
    from daimon.core.workflows.spec import SchemaField

    user = SchemaField.model_validate(
        {
            "type": "object",
            "properties": {"id": {"type": "integer"}, "tag": {"type": "string"}},
            "required": ["id"],
        }
    )
    _, errors = check_output({"u": user}, {"u": {"id": 3.0}})
    assert errors == [], "a whole number is an integer; tag is optional"
    _, errors = check_output({"u": user}, {"u": {"id": 3.5, "x": 1}})
    assert errors == ["output.u.x is not in the contract", "output.u.id must be a integer"]
    _, errors = check_output({"u": user, "v": SchemaField()}, {"u": {"id": 1}}, ["u"])
    assert errors == [], "v is not listed as required"
    _, errors = check_output({"u": user}, {"u": {"tag": "a"}})
    assert errors == ["output.u.id is missing"], "a nested required field"

    with pytest.raises(ValidationError, match="required names a field"):
        SchemaField.model_validate({"type": "object", "properties": {}, "required": ["a"]})
    mention = {"id": "m", "kind": "mention", "channels": ["C1"], "spend_cap_usd": 5}
    document = copy.deepcopy(SEEDS[0]) | {"triggers": [mention]}
    assert parse_spec(document).triggers is not None, "a mention trigger takes a spend cap"


POLL = {"agent": "helper", "tool": "x/y", "every": "5m", "until": "true"}
EACH = {"kind": "for_each", "items": "${{ [] }}", "next": "f"}


@pytest.mark.parametrize(
    ("node", "spends"),
    [
        ({"kind": "approval", "approvers": ["owner"], "next": "f"}, False),
        ({"kind": "wait", "for": "1h", "next": "f"}, False),
        ({"kind": "wait", "poll": POLL, "next": "f"}, False),
        ({"kind": "action", "tool": "daimon-mcp/read_window", "next": "f"}, False),
        ({"kind": "action", "tool": "daimon-actions/company_emails", "next": "f"}, False),
        ({"kind": "code", "source": "pass", "next": "f"}, True),
        ({"kind": "workflow", "workflow": "w", "next": "f"}, True),
        (EACH | {"do": {"kind": "agent", "instructions": "x"}}, True),
        (EACH | {"do": {"kind": "post", "to": "home", "message": "x"}}, False),
        (EACH | {"do": {"kind": "approval", "approvers": ["owner"]}}, False),
        (EACH | {"do": {"kind": "action", "tool": "daimon-mcp/read_window"}}, False),
    ],
)
def test_a_spec_spends_only_through_a_step_that_costs(node: dict[str, Any], spends: bool) -> None:
    nodes = {"a": node, "f": {"kind": "finish"}}
    document = {"schema": "daimon.workflow/v1", "name": "T", "start": "a", "nodes": nodes}
    assert can_spend(parse_spec(document)) is spends, node


def test_a_step_kind_nobody_listed_as_free_counts_as_costing() -> None:
    nodes = {"f": {"kind": "finish"}}
    spec = parse_spec({"schema": "daimon.workflow/v1", "name": "T", "start": "f", "nodes": nodes})
    assert not can_spend(spec), "a finish alone is free"
    spec.nodes["f"] = spec.nodes["f"].model_copy(update={"kind": "a_kind_added_later"})
    assert can_spend(spec), "a new kind can't skip the spend gate by being forgotten"
