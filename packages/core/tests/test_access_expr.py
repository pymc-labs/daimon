"""The access expression the data store interns: canonical, storable, round-trips."""

from __future__ import annotations

import uuid

import pytest
from daimon.core.audience import NOBODY_EXPR, PUBLIC_EXPR, AccessExpr, BadAccessExpr
from daimon.core.ids import SourceId


def test_an_expression_is_canonical_whatever_order_it_is_built_in() -> None:
    a = AccessExpr.of(["r:discord:1", "g:b"], ["g:a"], ["g:a", "g:b", "r:discord:1"])
    b = AccessExpr.of(["g:a"], ["g:b", "r:discord:1"])
    assert a == b, "a clause that contains another is absorbed"
    assert a.ordered() == [["g:a"], ["g:b", "r:discord:1"]]
    source_id = SourceId(uuid.uuid4())
    assert a.key_hash(source_id) == b.key_hash(source_id)
    assert a.key_hash(source_id) != a.key_hash(SourceId(uuid.uuid4())), "the key names the source"


def test_public_and_nobody_and_bad_holders() -> None:
    assert AccessExpr.of(["public", "g:a"]) == PUBLIC_EXPR
    assert AccessExpr.of([]) == NOBODY_EXPR
    with pytest.raises(BadAccessExpr, match="bad holder key") as bad:
        AccessExpr.of(["everyone"])
    assert bad.value.code == "bad_holder"


def test_only_untimed_lists_of_at_most_eight_clauses_are_storable() -> None:
    assert AccessExpr.of(["r:discord:1"]).storable
    assert not AccessExpr.of(["r:discord:1@2026-12-01T00:00:00Z"]).storable
    assert not AccessExpr.of(*([f"g:{i}"] for i in range(9))).storable


@pytest.mark.parametrize("text", ["{}", "[1]", '[["g:a", 2]]', "not json"])
def test_an_expression_round_trips_through_json(text: str) -> None:
    e = AccessExpr.of(["g:a", "p:discord:g:1"], ["r:discord:1"])
    assert AccessExpr.from_json(e.canonical_json()) == e
    assert AccessExpr.from_json(e.ordered()) == e
    with pytest.raises(BadAccessExpr, match="list of clauses") as bad:
        AccessExpr.from_json(text)
    assert bad.value.code == "not_clauses"
