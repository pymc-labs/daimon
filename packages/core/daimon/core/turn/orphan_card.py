"""What a restart does with the card of a turn that died with its process.

Discord and Slack both ask `decide_orphan_card` for one of three answers: leave
the card alone, put the finished answer on it, or mark it cut off. Neither
sends or bills another turn.
"""

import asyncio
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Literal

import anthropic
import httpx
import structlog
from anthropic import AsyncAnthropic
from anthropic._models import construct_type_unchecked
from anthropic.types.beta import BetaManagedAgentsSession
from daimon.core.channel_backend import backend_refusal_causes
from daimon.core.errors import DaimonError
from daimon.core.mux_backend import managed_agents, resource_ref
from daimon.core.mux_compat import legacy_call
from daimon.core.session_ports_compat import session_scope
from daimon.core.stores.domain import ThreadSessionRow
from daimon.core.stores.thread_sessions import thread_had_receiver
from daimon.core.turn.driver import current_turn_events
from daimon.core.turn.io import TurnConnectionLost, turn_io
from daimon.core.turn.reducers import apply
from daimon.core.turn.state import TurnState, extract_final_response
from mux.drivers.anthropic import SessionReads
from mux.errors import MuxError
from sqlalchemy.ext.asyncio import AsyncSession

log = structlog.get_logger()
ORPHAN_RESULT_READ_TIMEOUT_S = 5.0


@dataclass(frozen=True)
class OrphanTurn:
    """What the provider says of a dead process's turn.

    `finished`: its session is idle and waits for nothing, so there is nothing to interrupt.
    `text`: the answer of a successful current turn, if it holds one. `known`: true only when
    the provider said the turn runs or waits for approval. A terminated or unreported
    session, or a failed read, is not known: its card may still hold the answer.
    """

    finished: bool
    text: str | None = None
    known: bool = True


async def read_orphan_turn(anthropic_client: AsyncAnthropic, row: ThreadSessionRow) -> OrphanTurn:
    """Read the turn's session: idle or not, and a successful current answer; bounded reads."""
    try:
        async with asyncio.timeout(ORPHAN_RESULT_READ_TIMEOUT_S):
            scope = session_scope(
                tenant_id=row.tenant_id,
                account_id=row.account_id,
                call_site=f"{row.platform}:completed_orphan_text",
            )
            backend = managed_agents(
                anthropic_client,
                scope=scope,
                resources=frozenset({("session", row.ma_session_id)}),
            )
            reads = backend.extension(SessionReads, namespace="anthropic.session_reads", version=1)
            native = await legacy_call(
                reads.read_native(
                    scope, resource_ref(backend, "session", row.ma_session_id, scope=scope)
                )
            )
            # Match SDK partial replies; recovery consumes only status here.
            session = construct_type_unchecked(value=native, type_=BetaManagedAgentsSession)
            if session.status != "idle":
                # Only a positive "running" counts as known: a card may still
                # hold a finished answer under a terminated or unreported session.
                return OrphanTurn(False, known=session.status in ("running", "rescheduling"))
            events = await turn_io(anthropic_client, row.ma_session_id, scope=scope).replay(
                timeout_s=4
            )
            current = current_turn_events(events)
            state = TurnState()
            for event in current:
                state = apply(state, event)
            if state.stop_reason is not None and state.stop_reason.type == "requires_action":
                # Idle, but held open for an approval nobody can give now: it needs the interrupt.
                return OrphanTurn(False)
            # A marker committed before the user.message send can coexist with
            # an idle previous turn. Never deliver that old answer as this one.
            user_events = [event for event in current if event.type == "user.message"]
            if not user_events or row.active_turn_started_at is None:
                return OrphanTurn(True)
            processed_at = getattr(user_events[-1], "processed_at", None)
            if isinstance(processed_at, str):
                processed_at = datetime.fromisoformat(processed_at.replace("Z", "+00:00"))
            if (
                not isinstance(processed_at, datetime)
                or processed_at.astimezone(UTC) < row.active_turn_started_at
            ):
                return OrphanTurn(True)
            if (
                state.error is not None
                or state.stop_reason is None
                or state.stop_reason.type != "end_turn"
            ):
                return OrphanTurn(True)
            return OrphanTurn(True, extract_final_response(state.content, display=True) or None)
    # The event replay raises mux errors (a malformed event, an unsupported profile) and
    # lost connections (a raw httpx error, `TurnConnectionLost`):
    # an unreadable result must not fail the orphan sweep, which then reruns every turn.
    except (
        anthropic.APIError,
        httpx.HTTPError,
        TimeoutError,
        DaimonError,
        MuxError,
        TurnConnectionLost,
    ) as err:
        log.warning(
            "turn.orphan_result_read_failed",
            thread_id=row.thread_id,
            error_type=type(err).__name__,
            causes=backend_refusal_causes(err),
        )
        return OrphanTurn(False, known=False)


@dataclass(frozen=True)
class OrphanCardDecision:
    """`leave`: the card is already final. `deliver`: put `text` on it. `cut_off`: say so."""

    action: Literal["leave", "deliver", "cut_off"]
    text: str | None = None


async def decide_orphan_card(
    session: AsyncSession,
    row: ThreadSessionRow,
    *,
    card_is_working: bool,
    read: Callable[[], Awaitable[OrphanTurn]],
) -> OrphanCardDecision:
    """Finish, mark cut off, or leave alone. `read` asks the provider, only when it must.

    A card that is not showing work already holds its answer or its own notice,
    so it is never overwritten. A working card gets the finished answer when the
    provider holds one, and the cut-off notice otherwise. The people a signed
    read was checked for are lost with the process, so in a thread that had one no
    answer is posted, and `read` is not called.
    """
    if not card_is_working:
        return OrphanCardDecision("leave")
    if await thread_had_receiver(
        session, tenant_id=row.tenant_id, platform=row.platform, thread_id=row.thread_id
    ):
        return OrphanCardDecision("cut_off")
    text = (await read()).text
    return OrphanCardDecision("deliver", text) if text else OrphanCardDecision("cut_off")
