"""The locked authority and durable outcome of each dispatcher event."""

from dataclasses import replace

import pytest
from daimon.core.stores import write_proofs as proofs

from .write_proof_support import LIVE, Case, at, only, press, settlement
from .write_proof_support import case as case

# Cells are ordered by execution (live, expired, invalidated, unknown), then
# proof comparison (live, missing, invalidated). Each checks the returned
# outcome, whether it includes the record, and the durable state.
Outcome = proofs.Outcome
_REPLAY_APPROVED = (Outcome.REPLAYED, True, "approved")
_REPLAY_RETIRED = (Outcome.REPLAYED, True, "retired")
_POSTED = (Outcome.POSTED, True, "pending")
_DISABLE_PENDING = (Outcome.DISABLE, True, "pending")
_RETIRED = (Outcome.RETIRED, True, "retired")
_RETIRED_HIDDEN = (Outcome.RETIRED, False, "retired")
_APPROVED = (Outcome.UNCHANGED, True, "approved")
_NO_ANSWER = (Outcome.UNCHANGED, False, "pending")
_REFUSED_RETIRED = (Outcome.REFUSED, False, "retired")
_EXPIRED = (Outcome.EXPIRED, True, "expired")


@pytest.mark.parametrize(
    ("handler", "expected"),
    [
        (
            "replay",
            (
                _REPLAY_APPROVED,
                _REPLAY_APPROVED,
                _REPLAY_RETIRED,
                *(_REPLAY_RETIRED,) * 6,
                _REPLAY_APPROVED,
                _REPLAY_APPROVED,
                _REPLAY_RETIRED,
            ),
        ),
        (
            "post",
            (
                _POSTED,
                _DISABLE_PENDING,
                _RETIRED,
                *(_RETIRED,) * 6,
                _DISABLE_PENDING,
                _DISABLE_PENDING,
                _RETIRED,
            ),
        ),
        (
            "post_repeat",
            (
                (Outcome.UNCHANGED, True, "pending"),
                _DISABLE_PENDING,
                _RETIRED,
                *(_RETIRED,) * 6,
                _DISABLE_PENDING,
                _DISABLE_PENDING,
                _RETIRED,
            ),
        ),
        (
            "enable",
            (
                (Outcome.ENABLED, True, "pending"),
                _DISABLE_PENDING,
                (Outcome.DISABLE, True, "retired"),
                *((Outcome.DISABLE, True, "retired"),) * 6,
                _DISABLE_PENDING,
                _DISABLE_PENDING,
                (Outcome.DISABLE, True, "retired"),
            ),
        ),
        (
            "press",
            (
                (Outcome.ANSWERED, True, "approved"),
                _NO_ANSWER,
                _RETIRED,
                *(_RETIRED,) * 6,
                _NO_ANSWER,
                _NO_ANSWER,
                _RETIRED,
            ),
        ),
        (
            "press_repeat",
            (
                _APPROVED,
                (Outcome.UNCHANGED, False, "approved"),
                _RETIRED,
                *(_RETIRED,) * 6,
                (Outcome.UNCHANGED, False, "approved"),
                (Outcome.UNCHANGED, False, "approved"),
                _RETIRED,
            ),
        ),
        (
            "confirm_unknown",
            (
                (Outcome.UNCHANGED, False, "approved"),
                (Outcome.UNCHANGED, False, "approved"),
                _RETIRED,
                *(_RETIRED,) * 6,
                (Outcome.UNCHANGED, False, "approved"),
                (Outcome.UNCHANGED, False, "approved"),
                _RETIRED,
            ),
        ),
        (
            "claim",
            (
                (Outcome.CLAIMED, True, "claimed"),
                (Outcome.PROOF_UNVERIFIED, False, "approved"),
                (Outcome.UNCHANGED, False, "retired"),
                *(_REFUSED_RETIRED,) * 6,
                (Outcome.REFUSED, False, "approved"),
                (Outcome.REFUSED, False, "approved"),
                _REFUSED_RETIRED,
            ),
        ),
        ("post_failed", (_RETIRED,) * 12),
        ("enable_failed", (_RETIRED,) * 12),
        ("confirm_failed", (_RETIRED,) * 12),
        ("stop", (_RETIRED_HIDDEN,) * 12),
        ("expire", (_EXPIRED,) * 12),
        ("settle", ((Outcome.SETTLED, True, "done"),) * 12),
        ("sweep", (_EXPIRED,) * 12),
    ],
)
@pytest.mark.parametrize(
    "execution_index", range(4), ids=["live", "expired", "invalidated", "unknown"]
)
@pytest.mark.parametrize("proof_index", range(3), ids=["live", "missing", "invalidated"])
async def test_dispatcher_authority_and_record_outcomes(
    case: Case,
    handler: str,
    expected: tuple[tuple[proofs.Outcome, bool, str], ...],
    execution_index: int,
    proof_index: int,
) -> None:
    if handler in {
        "replay",
        "press_repeat",
        "confirm_unknown",
        "claim",
        "confirm_failed",
        "settle",
    }:
        row = await case.answered()
    else:
        row = await case.issue_row()
    if handler in {"post_repeat", "enable", "press", "enable_failed"}:
        await case.post(row)
    if handler == "settle":
        row = await case.claimed()
    now = 20 if handler in {"expire", "sweep"} else 4
    execution = (
        LIVE,
        replace(LIVE, lease_expires_at=at(4)),
        proofs.Unavailable.INVALIDATED,
        proofs.Unavailable.UNKNOWN,
    )[execution_index]
    per_proof = ({row.id: LIVE}, {}, {row.id: proofs.Unavailable.INVALIDATED})[proof_index]
    check = only(execution, per_proof)
    events: dict[str, proofs.Event] = {
        "replay": replace(case.issue(), compare=check),
        "post": proofs.Post(row.id, 0, "part-one", True, compare=check),
        "post_repeat": proofs.Post(row.id, 0, f"card-{row.id}", True, compare=check),
        "enable": proofs.EnableAck(row.id, compare=check),
        "press": replace(press(row), compare=check),
        "press_repeat": replace(press(row, proofs.Answer.DENY), compare=check),
        "confirm_unknown": proofs.ConfirmUnknown(row.id, compare=check),
        "claim": replace(case.claim(), compare=check),
        "post_failed": proofs.PostFailed(row.id),
        "enable_failed": proofs.EnableFailed(row.id),
        "confirm_failed": proofs.ConfirmFailed(row.id),
        "stop": proofs.Stop(case.subject.evidence.execution),
        "expire": proofs.Expire(row.id),
        "sweep": proofs._Sweep(row.id),  # pyright: ignore[reportPrivateUsage]
    }
    incoming = settlement(row, proofs.Success("result")) if handler == "settle" else events[handler]
    result = await case.commit(incoming, seconds=now)
    stored = (await case.rows())[row.id]
    outcome, returned, status = expected[execution_index * 3 + proof_index]
    assert (result.outcome, result.row, stored.status) == (
        outcome,
        stored if returned else None,
        status,
    )
    if row.answered_at is not None:
        assert stored.answered_at == row.answered_at
    if handler == "post":
        assert stored.card.message_ids == ("part-one",)
        assert stored.card.posted is (outcome == Outcome.POSTED)


@pytest.mark.parametrize("replay", [False, True])
async def test_repeated_decision_expires_without_changing_original_answer(
    case: Case, replay: bool
) -> None:
    row = await case.answered()
    event = case.issue() if replay else press(row, proofs.Answer.DENY)
    result = await case.commit(event, seconds=20)
    assert result.outcome is (Outcome.REPLAYED if replay else Outcome.EXPIRED)
    assert result.row is not None
    assert (result.row.status, result.row.answered_at, result.row.finished_at) == (
        "expired",
        at(2),
        at(20),
    )
    assert await case.rows() == {row.id: result.row}
