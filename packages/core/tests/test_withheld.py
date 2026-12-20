from __future__ import annotations

import json
from pathlib import Path
from typing import cast

import pytest
from daimon.core.withheld import withheld_on_read
from daimon_door import CardWrite, Document, JsonValue, Own, Placed, document_text, read_document

EXAMPLES = Path(__file__).resolve().parents[3] / "packages/testing/daimon/testing/door_fixtures"


def _example(path: Path) -> dict[str, JsonValue]:
    return cast("dict[str, JsonValue]", json.loads(path.read_text(encoding="utf-8")))


def _recorded_document(name: str) -> Document:
    text = _example(EXAMPLES / name)["document"]
    assert isinstance(text, str), f"{name} contains a recorded document"
    return read_document(text)


@pytest.fixture
def positive_answer() -> dict[str, JsonValue]:
    return {
        "jsonrpc": "2.0",
        "id": "request-1",
        "result": {
            "content": [{"type": "text", "text": "Shared answer"}],
            "isError": False,
            "_meta": {"daimon/withheld": True, "example/keep": True},
        },
    }


@pytest.mark.parametrize(
    ("fields", "expected"),
    [
        pytest.param({}, False, id="absent-metadata"),
        pytest.param({"_meta": None}, False, id="null-metadata"),
        pytest.param({"_meta": [True]}, False, id="list-metadata"),
        pytest.param({"_meta": {}}, False, id="absent-flag"),
        pytest.param({"_meta": {"daimon/withheld": None}}, False, id="null"),
        pytest.param({"_meta": {"daimon/withheld": False}}, False, id="false"),
        pytest.param({"_meta": {"daimon/withheld": True}}, True, id="true"),
        pytest.param({"_meta": {"daimon/withheld": 1}}, False, id="one"),
        pytest.param({"_meta": {"daimon/withheld": "true"}}, False, id="string-true"),
        pytest.param({"_meta": {"daimon/withheld": {"count": 1}}}, False, id="object"),
        pytest.param({"_meta": {"daimon/withheld": [True]}}, False, id="list"),
    ],
)
def test_only_literal_true_on_a_successful_shared_read_qualifies(
    fields: dict[str, JsonValue], expected: bool
) -> None:
    document = _recorded_document("room-with-own.json")
    answer: dict[str, JsonValue] = {"result": {"content": [], **fields}}
    assert withheld_on_read(document, answer) is expected, "only the Boolean true signals"


def test_private_comparison_must_have_been_made(positive_answer: dict[str, JsonValue]) -> None:
    document = _recorded_document("staff-room-search.json")
    assert withheld_on_read(document, positive_answer) is False, "the shared read lacks Own"


def test_empty_successful_own_is_a_real_comparison(positive_answer: dict[str, JsonValue]) -> None:
    document = _recorded_document("room-search.json")
    assert isinstance(document.place, Placed) and document.place.own == Own(), "empty Own"
    assert withheld_on_read(document, positive_answer) is True, "an empty comparison qualifies"


@pytest.mark.parametrize(
    "answer",
    [
        pytest.param({"error": {"code": -32603, "message": "Read failed"}}, id="error-answer"),
        pytest.param(
            {"error": None, "result": {"content": [], "_meta": {"daimon/withheld": True}}},
            id="error-key-with-result",
        ),
        pytest.param({"result": [{"_meta": {"daimon/withheld": True}}]}, id="list-result"),
        pytest.param(
            {"result": {"content": [], "_meta": {"daimon/withheld": True}, "isError": True}},
            id="is-error-true",
        ),
        pytest.param(
            {"result": {"content": [], "_meta": {"daimon/withheld": True}, "isError": None}},
            id="is-error-null",
        ),
        pytest.param(
            {"result": {"content": [], "_meta": {"daimon/withheld": True}, "isError": 0}},
            id="is-error-zero",
        ),
    ],
)
def test_errors_and_malformed_tool_results_cannot_signal(answer: dict[str, JsonValue]) -> None:
    document = _recorded_document("room-with-own.json")
    assert withheld_on_read(document, answer) is False, "the answer must carry a successful result"


def test_a_real_placed_write_cannot_signal(positive_answer: dict[str, JsonValue]) -> None:
    document = _recorded_document("write-card.json")
    assert isinstance(document.operation, CardWrite) and isinstance(document.place, Placed), (
        "the recorded write has a place"
    )
    assert withheld_on_read(document, positive_answer) is False, "a placed write cannot signal"


@pytest.mark.parametrize("name", ["dm-search.json", "routine-without-a-destination.json"])
def test_private_and_unattended_calls_cannot_signal(
    name: str, positive_answer: dict[str, JsonValue]
) -> None:
    document = _recorded_document(name)
    assert withheld_on_read(document, positive_answer) is False, f"{name} cannot signal"


def test_withholding_decision_does_not_modify_the_buffer(
    positive_answer: dict[str, JsonValue],
) -> None:
    document = _recorded_document("room-with-own.json")
    original_document = document_text(document)
    original_answer = json.dumps(positive_answer)

    assert withheld_on_read(document, positive_answer) is True, "the buffered answer qualifies"
    assert json.dumps(positive_answer) == original_answer, "the entire answer stays intact"
    assert document_text(document) == original_document, "the entire document stays intact"


def test_existing_valid_documents_have_the_expected_withholding_eligibility(
    positive_answer: dict[str, JsonValue],
) -> None:
    document_count = 0
    eligible: set[str] = set()
    for path in sorted(EXAMPLES.glob("*.json")):
        example = _example(path)
        text = example.get("document")
        if not isinstance(text, str):
            continue
        outcome = example["expected"]
        assert isinstance(outcome, dict), f"{path.name} records an expected outcome"
        if outcome["outcome"] == "refused":
            continue
        document_count += 1
        if withheld_on_read(read_document(text), positive_answer):
            eligible.add(path.name)

    assert document_count == 32, "all qualifying recorded documents were checked"
    assert eligible == {"room-search.json", "room-with-own.json", "outside-with-own.json"}, (
        "only the recorded comparisons qualify"
    )
