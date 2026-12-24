"""Claim a Discord room approval and settle the original write attempt."""

from __future__ import annotations

import asyncio
from dataclasses import dataclass
from math import isfinite

import structlog
from anthropic import AsyncAnthropic
from daimon.core import door_issue
from daimon.core.caller_proof import (
    REFUSE_DISCORD_ACCESS_UNAVAILABLE,
    REFUSE_UNVERIFIED_COMPANY_EMAIL,
    REFUSE_WRITE_NEEDS_PERSON,
)
from daimon.core.company_data_calls import note
from daimon.core.config import DoorServer, Settings
from daimon.core.db import read_only_snapshot
from daimon.core.db_transient import is_database_io_failure
from daimon.core.discord_admission import DiscordAdmission
from daimon.core.door_approval import WRITE_ALREADY_DONE, WRITE_CHECK_FIRST
from daimon.core.door_arguments import ExactArguments, prepare_arguments
from daimon.core.door_decision import ReadRefused
from daimon.core.door_execution import (
    LEASE_MARGIN,
    ExecutionFacts,
    ExecutionPin,
    ExecutionRefused,
    Sessions,
    run_proof_transaction,
)
from daimon.core.door_issue import (
    WriteAuthorityRefused,
    WriteDocument,
    identify_write,
    write_comparison,
)
from daimon.core.door_registration import DoorRegistration
from daimon.core.door_teams import TEAM_LEFT
from daimon.core.door_write_face import Refusal
from daimon.core.mcp_auth import SessionCredential
from daimon.core.session_fence_retry import retry_fences
from daimon.core.stores import UnflushedReadState, mux_state, write_proofs
from daimon.core.stores.audience_facts import FACTS_WAIT_S
from daimon.core.stores.domain import WriteProofRow
from daimon.core.turn.errors import AdmissionDenied
from daimon_door import CardWrite, Document
from sqlalchemy.exc import MultipleResultsFound

log = structlog.get_logger(__name__)


@dataclass(frozen=True, repr=False)
class ClaimedWrite:
    row: WriteProofRow
    pin: ExecutionPin
    server: DoorServer
    workspace: str
    document: Document
    arguments: ExactArguments
    dispatch_deadline: float


WRITE_NOT_SENT = "Couldn't save the change. Ask again to retry."
_CONFIRM_IN_CHAT = "A person needs to request and confirm this in chat."


def refuse_write(reason: str, message: str = REFUSE_WRITE_NEEDS_PERSON) -> Refusal:
    log.info("door.write_refused", reason=reason)
    note("failed" if reason in ("unavailable", "claim_not_sent") else "refused", reason)
    return Refusal(message, "")


def may_send_write(credential: SessionCredential) -> bool:
    """A person's own turn in a room or private chat. A routine's credential is neither."""
    return (
        (
            credential.session_kind == "room"
            or (credential.session_kind == "private" and door_issue.PRIVATE_WRITES_OPEN)
        )
        and credential.hold is None
        and credential.routine_execution is None
    )


async def claim_write(
    sessions: Sessions,
    *,
    settings: Settings,
    discord: DiscordAdmission,
    client: AsyncAnthropic,
    credential: SessionCredential,
    registration: DoorRegistration,
    tool: str,
    arguments: ExactArguments,
    deadline: float,
) -> ClaimedWrite | Refusal:
    """Return a send candidate only after the claim's commit is acknowledged."""
    if not may_send_write(credential):
        return refuse_write("ineligible_session")
    if not isfinite(deadline):
        return refuse_write("invalid", _CONFIRM_IN_CHAT)

    ready_by = min(deadline, asyncio.get_running_loop().time() + FACTS_WAIT_S)
    confirmed: tuple[WriteDocument, float, ExecutionFacts] | None = None
    acknowledged: WriteProofRow | None = None

    def remember(build: WriteDocument, cutoff: float, current: ExecutionFacts) -> None:
        nonlocal confirmed
        confirmed = build, cutoff, current

    def committed(row: WriteProofRow) -> None:
        nonlocal acknowledged
        acknowledged = row

    try:
        async with asyncio.timeout_at(ready_by):
            async with read_only_snapshot(sessions) as db:
                target = await identify_write(
                    db,
                    settings=settings,
                    registration=registration,
                    credential=credential,
                    tool=tool,
                    arguments=arguments,
                )
            observe, confirm = await write_comparison(
                target,
                settings=settings,
                discord=discord,
                client=client,
                policy=settings.tool_safety,
                deadline=ready_by,
                turn_ends_at=ready_by,
                on_confirm=remember,
            )

        def build(compare: write_proofs.CompareAuthority) -> write_proofs.Claim:
            return write_proofs.Claim(target.subject, arguments.ordered.encode(), compare=compare)

        result = await run_proof_transaction(
            sessions,
            pin=target.pin,
            owner=target.original.lease,
            run=target.run,
            deadline=ready_by,
            build=build,
            observe=observe,
            confirm=confirm,
            claim_committed=committed,
        )
        if result.outcome is not write_proofs.Outcome.CLAIMED:
            message = {
                write_proofs.Outcome.WAIT: WRITE_CHECK_FIRST,
                write_proofs.Outcome.UNCONFIRMED: WRITE_CHECK_FIRST,
                write_proofs.Outcome.ALREADY_DONE: WRITE_ALREADY_DONE,
            }.get(result.outcome, _CONFIRM_IN_CHAT)
            return refuse_write(result.outcome.value, message)

        row = acknowledged
        if row is None or row.claimed_at is None or confirmed is None:
            raise ValueError("incomplete write claim")
        document_for, cutoff, current = confirmed
        # The store matched canonical values. The proof and wire use the exact
        # representation displayed on the approval card.
        stored = prepare_arguments(row.server, row.tool, row.arguments.encode())
        if stored.ordered != row.arguments:
            raise ValueError("stored write arguments changed during encoding")
        document = document_for(CardWrite(str(row.id), stored.op))
        authority_expiry = min(row.expires_at, current.lease.expires_at - LEASE_MARGIN)
        dispatch_deadline = min(
            cutoff,
            current.sampled_at + (authority_expiry - current.checked_at).total_seconds(),
        )
        return ClaimedWrite(
            row,
            target.pin.execution,
            target.server,
            f"discord:{row.evidence.source.guild_id}",
            document,
            stored,
            dispatch_deadline,
        )
    except asyncio.CancelledError:
        if acknowledged is not None and acknowledged.claimed_at is not None:
            await settle_write(sessions, acknowledged, write_proofs.WriteResolution.SUPPRESSED)
        raise
    except Exception as error:
        if acknowledged is not None:
            if acknowledged.claimed_at is not None:
                await settle_write(sessions, acknowledged, write_proofs.WriteResolution.SUPPRESSED)
            return refuse_write("claim_not_sent", WRITE_NOT_SENT)
        if isinstance(
            error, (ExecutionRefused, ReadRefused, AdmissionDenied, WriteAuthorityRefused)
        ):
            return refuse_write(
                error.reason,
                {
                    "unavailable": REFUSE_DISCORD_ACCESS_UNAVAILABLE,
                    door_issue.NO_COMPANY_EMAIL: REFUSE_UNVERIFIED_COMPANY_EMAIL,
                    "team_left": TEAM_LEFT,
                }.get(error.reason, _CONFIRM_IN_CHAT),
            )
        if isinstance(error, (UnflushedReadState, MultipleResultsFound, ValueError)):
            return refuse_write("invalid", _CONFIRM_IN_CHAT)
        if is_database_io_failure(error):
            # Nothing is sent before the claim's commit is acknowledged.
            return refuse_write("unavailable", REFUSE_DISCORD_ACCESS_UNAVAILABLE)
        raise


async def settle_write(
    sessions: Sessions,
    row: WriteProofRow,
    resolution: write_proofs.Success | write_proofs.WriteResolution,
) -> None:
    """Record the outcome independently of the turn, which may have stopped."""
    if row.claimed_at is None:
        raise ValueError("settlement requires a claim")
    event = write_proofs.Settlement(
        row.id,
        row.claimed_at,
        row.evidence.execution.attempt_digest,
        resolution,
    )

    async def attempt() -> None:
        while True:
            try:
                async with sessions.begin() as db:
                    await write_proofs.apply(
                        db,
                        tenant=row.tenant_id,
                        run=row.run_id,
                        event=event,
                        clock=mux_state.database_clock,
                    )
                return
            except write_proofs.Rediscover:
                continue

    async def persist() -> None:
        try:
            async with asyncio.timeout(5):
                await retry_fences(attempt, label="write_settlement")
        except Exception as error:
            # A claim whose settlement could not commit remains single use. The
            # sweep marks it unconfirmed if it cannot recover a definitive result.
            log.warning("door.write_settlement_unavailable", error_type=type(error).__name__)

    # Waiting does not cancel the bounded database task, even if a second
    # cancellation arrives while settling the first.
    cleanup = asyncio.create_task(persist())
    cancelled: asyncio.CancelledError | None = None
    while not cleanup.done():
        try:
            await asyncio.wait({cleanup})
        except asyncio.CancelledError as error:
            cancelled = error
    cleanup.result()
    if cancelled is not None:
        raise cancelled
