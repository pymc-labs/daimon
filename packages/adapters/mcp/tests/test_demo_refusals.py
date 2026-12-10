"""Every reason Server history's tools answer without copied content has a class and words,
and no answer that waiting will not change says to try again.

A call's answer for each reason, through the real tool, is the table's:
`test_demo_workspace_tool.py` for Server history's words, and
`test_an_add_on_refused_before_it_shares_says_so_in_its_own_words` for an add-on read's.
"""

from __future__ import annotations

import re
from typing import Literal, TypeAliasType, get_args, get_origin

import pytest
from daimon.adapters.mcp.middleware import capability_gate as gate
from daimon.adapters.mcp.tools import _channel_policy, _copied_content
from daimon.adapters.mcp.tools.demo_refusals import REFUSALS, Reason
from daimon.adapters.mcp.tools.demo_workspace import READ_TOOL

#: The words of each reason that is worded where it is decided, not in the table.
ELSEWHERE: dict[Reason, str] = {
    "failed": _copied_content.FAILED,
    "held_unclear": _channel_policy._AMBIGUOUS_HOLD_MSG,  # pyright: ignore[reportPrivateUsage]
    "switch_unreadable": gate._UNREADABLE,  # pyright: ignore[reportPrivateUsage]
    "switch_off": gate.off_refusal(READ_TOOL, "server_history"),
    "elsewhere": gate._elsewhere_refusal(READ_TOOL, "server_history"),  # pyright: ignore[reportPrivateUsage]
    "not_set_up": gate._unset_refusal(READ_TOOL, "server_history"),  # pyright: ignore[reportPrivateUsage]
}

TRY_AGAIN = re.compile(r"\b(try|retry)\b.*\bagain\b|\btry again\b", re.IGNORECASE)
TO_A_PERSON = re.compile(r"whoever runs Daimon|a server admin|an admin", re.IGNORECASE)


def _flat(kind: object) -> set[str]:
    if isinstance(kind, TypeAliasType):
        return _flat(kind.__value__)
    if get_origin(kind) is Literal:
        return {str(arg) for arg in get_args(kind)}
    return {name for arg in get_args(kind) for name in _flat(arg)}


def test_every_reason_has_a_class_and_words() -> None:
    """Each reason has one entry, and words in the table or where it is decided; ``kept``
    reads, so it has none."""
    assert set(REFUSALS) == _flat(Reason)
    assert {r for r, e in REFUSALS.items() if not e.words and r not in ELSEWHERE} == {"kept"}


@pytest.mark.parametrize("reason", sorted(REFUSALS))
def test_an_answer_waiting_will_not_change_never_says_to_try_again(reason: Reason) -> None:
    """Only a reason that passes by itself may say to try again, never "shortly", and an
    answer that sends to a person never does, but for an error the tool did not expect,
    which most often passes. The table's words name no code (a tool, an argument, a setting
    key) and say 'whoever runs Daimon' and 'a server admin', not other names."""
    entry = REFUSALS[reason]
    table = [*entry.words, *([entry.addon] if entry.addon else [])]
    for said in [*table, *([ELSEWHERE[reason]] if reason in ELSEWHERE else [])]:
        assert "shortly" not in said, said
        if entry.klass != "passes" or (TO_A_PERSON.search(said) and reason != "failed"):
            assert not TRY_AGAIN.search(said), said
    for said in table:
        assert not re.search(r"\b\w+_\w+\b|\boperator\b|\badministrator\b", said), said
