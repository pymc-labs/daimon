"""One home for the per-turn wall-clock ceiling, deadline arithmetic and error constructor.

Pure module -- no I/O, no clock reads of its own. `turn_deadline` and
`remaining_s` both take `now` explicitly so this stays clockless per
`guideline:architecture`; callers own the clock read.
"""

from __future__ import annotations

from contextvars import ContextVar
from datetime import datetime, timedelta

from daimon.core.errors import TurnError

__all__ = [
    "TURN_CEILING_S",
    "LONGEST_TURN_CEILING_S",
    "PROVIDER_TURN_TOKEN_MAX_TTL_S",
    "PINNED_CHAT_TOKEN_MAX_TTL_S",
    "current_turn_deadline",
    "turn_deadline",
    "ahead_of",
    "helper_deadline",
    "remaining_s",
    "CEILING_MESSAGE",
    "ceiling_error",
]

# Wall-clock backstop on a single turn -- not a latency target. Legitimate
# agentic turns run many minutes (notebooks, model fits), so this is set well
# above the longest real turn and exists only to bound the pathological case:
# an MA session that never leaves `running` (e.g. a tool call whose result
# never comes back), or any other await this ceiling wraps that never
# resolves. This value used to live only in Discord's `bot.py` as
# `_TURN_DEADLINE_S`, wrapping just `run_prepared_turn`; it is now the single
# core-owned value enforced at both `bind_session` and `run_prepared_turn`.
#
# The old Discord comment carried a "ponytail" note proposing an upgrade to a
# liveness deadline (time-since-last-event) instead of a flat wall-clock one.
# That upgrade is now obsolete: the driver's eventless-cycle reconnect loop is
# status-checked (it asks MA whether the session is still `running` before
# reconnecting, rather than trusting silence). Idempotent reads also have
# their own short budgets, but repeated unknown probes, reconnects or a session
# MA keeps reporting as `running` can last forever: no server-side wall-clock
# kill exists. The ceiling caps the whole turn, independently of those call
# budgets, so a flat deadline is still the right shape.
TURN_CEILING_S: float = 45.0 * 60.0

#: The longest a time limit setting (chat or unattended) may extend one turn. Kept at the
#: standard 45 minutes: before it grows, the vault MCP token life and refresh margin, the
#: verifier cap, Slack's turn context TTL, Gemini's storage credential check and GitHub's
#: fixed 46 minute windows must all grow with it.
LONGEST_TURN_CEILING_S: float = TURN_CEILING_S

# A provider turn can use its tools until the deadline, with a minute for clock skew.
PROVIDER_TURN_TOKEN_MAX_TTL_S: int = int(LONGEST_TURN_CEILING_S) + 60
# Operator-pinned credential files are independent of the turn's lifetime.
PINNED_CHAT_TOKEN_MAX_TTL_S: int = 15 * 60


def limit_ceiling_s(minutes: int | None) -> float:
    """A time limit setting in seconds, never past the longest; None keeps the standard 45."""
    return TURN_CEILING_S if minutes is None else min(minutes * 60.0, LONGEST_TURN_CEILING_S)


#: The running turn's deadline, for anything inside it that must not promise a
#: time past it (an approval card's expiry). None outside a turn.
current_turn_deadline: ContextVar[datetime | None] = ContextVar(
    "current_turn_deadline", default=None
)

# The clamp floor for remaining_s -- see its docstring for why a floor exists.
_MIN_REMAINING_S: float = 0.001


def turn_deadline(
    *,
    now: datetime,
    ceiling_s: float = TURN_CEILING_S,
    deadline: datetime | None = None,
    authority_deadline: datetime | None = None,
) -> datetime:
    """Use the caller's bound or the default, capped by retained authority."""
    bound = deadline if deadline is not None else now + timedelta(seconds=ceiling_s)
    return min(bound, authority_deadline) if authority_deadline is not None else bound


#: How long before its asking turn's deadline a helper ends, so the agent can still answer
#: with what it has. A short turn keeps less: a fifth of its time.
HELPER_MARGIN_S: float = 3.0 * 60.0


def ahead_of(deadline: datetime, margin_s: float, *, now: datetime) -> datetime:
    """`margin_s` before `deadline`, or a fifth of the time left when that is less."""
    left = max((deadline - now).total_seconds(), 0.0)
    return deadline - timedelta(seconds=min(margin_s, left / 5))


def helper_deadline(deadline: datetime, *, now: datetime) -> datetime:
    """When the helpers of a turn that ends at `deadline` run out of time."""
    return ahead_of(deadline, HELPER_MARGIN_S, now=now)


def remaining_s(deadline: datetime, *, now: datetime, refuse_expired: bool = False) -> float:
    """Seconds left until `deadline`, optionally refusing exhausted authority.

    The default keeps the existing positive-floor behavior.

    `asyncio.wait_for` requires a positive timeout -- zero or a negative
    value raises `ValueError` before the wrapped coroutine gets a chance to
    run at all. Clamping to `_MIN_REMAINING_S` means an already-exhausted
    deadline still produces a legal timeout, one that fires at the wrapped
    coroutine's first await point rather than crashing the caller outright.
    """
    if refuse_expired and now >= deadline:
        raise ceiling_error()
    return max((deadline - now).total_seconds(), _MIN_REMAINING_S)


# Rendered through the adapters' existing generic error path, both of
# which truncate to `str(err)[:100]`. `TurnError.__str__` is `f"{kind}: {msg}"`,
# so this message must leave room for the "ceiling: " prefix -- see
# `ceiling_error`.
CEILING_MESSAGE: str = "this reply stopped responding and was dropped — send a new message"


def ceiling_error() -> TurnError:
    """Build the one ceiling `TurnError` both enforcement sites raise/return.

    A single constructor so `bind_session` and `run_prepared_turn` cannot
    drift on kind or message.
    """
    return TurnError(kind="ceiling", message=CEILING_MESSAGE)
