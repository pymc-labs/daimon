"""One assertion for a private-message loss while its notice is still blocked."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import Any

from daimon.core.dm_debounce import DmBurst


def assert_lost_barrier(
    *,
    old_burst: DmBurst[Any],
    open_bursts: Mapping[object, DmBurst[Any]],
    old_key: object,
    notice_attempts: Sequence[str],
    expected_notice: str,
    logs: Sequence[dict[str, Any]],
    loss_event: str,
    loss_reason: str | None = None,
    pending: object | None = None,
    pending_index: Mapping[object, object] | None = None,
    pending_key: object | None = None,
    retry_outcomes: Sequence[str] | None = None,
    expected_retry: str | None = None,
) -> None:
    """The old request is detached, told and logged once; a resend gets its own end."""
    assert old_burst.closed and old_burst.refused
    assert open_bursts.get(old_key) is not old_burst, "the resend must not join the old burst"
    assert not old_burst.unanswered
    if pending is not None:
        assert pending_index is not None
        assert pending_index.get(pending_key) is not pending, "the resend must not join the pick"
    assert list(notice_attempts).count(expected_notice) == 1, "edit or post one loss notice"
    assert (
        sum(
            row.get("event") == loss_event
            and (loss_reason is None or row.get("reason") == loss_reason)
            for row in logs
        )
        == 1
    ), "log the lost request once"
    if expected_retry is not None:
        assert retry_outcomes == [expected_retry], "the resend needs its own visible outcome"
