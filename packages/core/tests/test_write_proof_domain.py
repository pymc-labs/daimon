"""Catch approval evidence or receipts that the typed record would otherwise accept loosely."""

from datetime import UTC, datetime
from uuid import uuid4

import pytest
from daimon.core.mcp_rpc import MAX_RESPONSE_BYTES
from daimon.core.stores.domain import (
    INDISTINGUISHABLE_DESTINATION,
    ProofCard,
    ProofEvidence,
    ProofReceipt,
    WriteProofRow,
)
from pydantic import ValidationError

from .factories.write_proofs import proof_evidence, proof_values


def test_record_round_trips_without_coercions() -> None:
    evidence = proof_evidence(uuid4())
    evidence["execution"]["recovery_deadline"] = "2026-01-15T00:05:00.123456Z"
    values = proof_values(uuid4(), uuid4(), uuid4()) | {"evidence": evidence}
    row = WriteProofRow.model_validate(values)
    assert row.arguments == '{"name":"example"}'
    assert row.evidence.authority.destination_key == INDISTINGUISHABLE_DESTINATION
    assert row.evidence.execution.recovery_deadline == datetime(
        2026, 1, 15, 0, 5, microsecond=123456, tzinfo=UTC
    ), "the stored UTC deadline preserves its microseconds"
    assert WriteProofRow.model_validate_json(row.model_dump_json()) == row
    assert ProofCard(message_ids=("first", "second"), posted=True).message_ids == (
        "first",
        "second",
    )


@pytest.mark.parametrize(
    ("group", "field", "bad"),
    [
        ("source", "message_id", ""),
        ("source", "provider_session_id", " "),
        ("source", "principal_id", "AAAAAAAA-AAAA-4AAA-8AAA-AAAAAAAAAAAA"),
        ("source", "unexpected", "extra"),
        ("execution", "attempt_digest", "A" * 42 + "B"),
        ("execution", "recovery_deadline", "2026-02-30T00:00:00Z"),
        ("execution", "recovery_deadline", "2026-01-15T19:00:00+01:00"),
        ("attachment", "upstream_url", "https://user:example@receiver.example/tools"),
        ("attachment", "upstream_url", "https://receiver.example/tools?key=example"),
        ("attachment", "relay_url", "https://service.example/tools#example"),
        ("attachment", "relay_url", "https://service.example:99999/tools"),
        ("attachment", "registration_digest", "short"),
        ("authority", "authority_digest", "short"),
        ("authority", "destination_key", ""),
        ("declaration", "cannot_undo", "false"),
    ],
)
def test_malformed_evidence_is_refused(group: str, field: str, bad: str) -> None:
    evidence = proof_evidence(uuid4())
    evidence[group][field] = bad
    with pytest.raises(ValidationError):
        ProofEvidence.model_validate(evidence)


@pytest.mark.parametrize("ids", [[], ["first", ""], {"first", "second"}])
def test_posted_card_requires_ordered_complete_locators(ids: object) -> None:
    with pytest.raises(ValidationError):
        ProofCard.model_validate({"message_ids": ids, "posted": True})


def test_receipt_bound_includes_encoded_text_and_reason() -> None:
    reason = "abandoned"
    receipt = ProofReceipt(reason=reason, text="x" * (MAX_RESPONSE_BYTES - 35))
    assert ProofReceipt.model_validate_json(receipt.model_dump_json(exclude_none=True)) == receipt
    with pytest.raises(ValidationError):
        ProofReceipt(reason=reason, text="é" * (MAX_RESPONSE_BYTES // 2))
    with pytest.raises(ValidationError):
        ProofReceipt(reason=reason, text="\0")
    with pytest.raises(ValidationError):
        ProofReceipt.model_validate({"text": None})
