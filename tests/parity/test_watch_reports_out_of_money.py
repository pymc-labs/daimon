"""Executable record: where a finished watch report goes when only its money is in question.

A report in direct messages still arrives: its runner takes the answer from the state the turn
returns, which a money question leaves whole whether it was refused or could not be answered
(`LastCheck`). A watch that answers in a Discord, Slack or Teams thread, or in a web chat,
posts through the turn's lifecycle, and nothing passes that once the last check raised, money's
question included. That is how those platforms have always worked and is deliberate for now.
Posting there needs every access check, the adapter's own too, to run before the money one.
Discord's thread check runs after it. Change this record with that order.
"""

from __future__ import annotations

from unittest.mock import AsyncMock

import pytest
from daimon.core.turn.errors import AdmissionDenied
from daimon.core.turn.output import LastCheck
from daimon.core.turn.run import (
    _DeferredFailureLifecycle,  # pyright: ignore[reportPrivateUsage]
)
from daimon.core.turn.state import TextBlock, TurnState


@pytest.mark.parametrize(
    "raised", [AdmissionDenied(reason="balance_depleted"), OSError("the budget could not be read")]
)
async def test_money_keeps_the_answer_for_a_direct_message_and_from_a_thread(
    raised: Exception, monkeypatch: pytest.MonkeyPatch
) -> None:
    thread = AsyncMock()
    turn = _DeferredFailureLifecycle(
        inner=thread,
        authorize_final=AsyncMock(side_effect=raised),
        last_check=LastCheck("money"),
    )
    state = TurnState(content=[TextBlock(kind="text", text="rows")])
    with monkeypatch.context() as quick:
        quick.setattr("daimon.core.turn.output.FINAL_CHECK_RETRY_S", (0.0, 0.0))
        await turn.on_terminal_success(state)
    assert turn.outcome(state).content == [TextBlock(kind="text", text="rows")]
    thread.on_terminal_success.assert_not_awaited()
    thread.on_output_refused.assert_awaited_once_with()
