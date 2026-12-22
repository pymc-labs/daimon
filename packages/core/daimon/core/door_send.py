"""Claim a Discord room approval and settle the original write attempt."""

from __future__ import annotations

import asyncio
from dataclasses import dataclass, replace
from math import isfinite

import structlog
from anthropic import AsyncAnthropic
from daimon.core.caller_proof import REFUSE_WRITE_NEEDS_PERSON
from daimon.core.config import DoorServer, Settings
from daimon.core.db import read_only_snapshot
from daimon.core.db_transient import is_database_io_failure
from daimon.core.discord_admission import DiscordAdmission
from daimon.core.door_arguments import ExactArguments, prepare_arguments
from daimon.core.door_comparison import read_document_for
from daimon.core.door_decision import ReadRefused
from daimon.core.door_execution import (
    LEASE_MARGIN,
    ExecutionPin,
    ExecutionRefused,
    Sessions,
    run_proof_transaction,
)
from daimon.core.door_issue import WriteAuthorityRefused, identify_write, write_comparison
from daimon.core.door_registration import DoorRegistration
from daimon.core.door_write_face import Refusal
from daimon.core.mcp_auth import SessionCredential
from daimon.core.session_fence_retry import FenceUnavailable, retry_fences
from daimon.core.signed_evidence import SignedEvidence
from daimon.core.stores import UnflushedReadState, mux_state, write_proofs
from daimon.core.stores.audience_facts import FACTS_WAIT_S
from daimon.core.stores.domain import WriteProofRow
from daimon.core.turn.errors import AdmissionDenied, SessionBusyError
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


def refuse_write(reason: str) -> Refusal:
    log.info("door.write_refused", reason=reason)
    return Refusal(REFUSE_WRITE_NEEDS_PERSON, "")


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
    if credential.session_kind != "room" or credential.hold is not None:
        return refuse_write("ineligible_session")
    if not isfinite(deadline):
        return refuse_write("invalid")
    loop = asyncio.get_running_loop()
    try:
        async with asyncio.timeout_at(min(deadline, loop.time() + FACTS_WAIT_S)):
            async with read_only_snapshot(sessions) as db:
                target = await identify_write(
                    db,
                    settings=settings,
                    registration=registration,
                    credential=credential,
                    tool=tool,
                    arguments=arguments,
                )
            confirmed: tuple[SignedEvidence, float] | None = None

            def remember(evidence: SignedEvidence, cutoff: float) -> None:
                nonlocal confirmed
                confirmed = evidence, cutoff

            ready_by = min(deadline, target.original.sampled_at + FACTS_WAIT_S)
            observe, confirm = await write_comparison(
                target,
                settings=settings,
                discord=discord,
                client=client,
                policy=settings.tool_safety,
                deadline=ready_by,
                turn_ends_at=deadline,
                on_confirm=remember,
            )

            def build(compare: write_proofs.CompareAuthority) -> write_proofs.Claim:
                return write_proofs.Claim(
                    target.subject, arguments.ordered.encode(), compare=compare
                )

            result = await run_proof_transaction(
                sessions,
                pin=target.pin,
                owner=target.original.lease,
                run=target.run,
                deadline=ready_by,
                build=build,
                observe=observe,
                confirm=confirm,
            )
    except (ExecutionRefused, ReadRefused, AdmissionDenied, WriteAuthorityRefused) as refused:
        return refuse_write(refused.reason)
    except (UnflushedReadState, MultipleResultsFound, ValueError):
        return refuse_write("invalid")
    except TimeoutError:
        return refuse_write("unavailable")
    except Exception as error:
        if not is_database_io_failure(error):
            raise
        return refuse_write("unavailable")

    row = result.row
    if result.outcome is not write_proofs.Outcome.CLAIMED or row is None:
        return refuse_write(result.outcome.value)
    # The store compared the canonical values. The proof and wire use the exact
    # representation that was stored and displayed on the approval card.
    try:
        if confirmed is None or row.claimed_at is None:
            raise ValueError("incomplete write claim")
        evidence, cutoff = confirmed
        stored = prepare_arguments(row.server, row.tool, row.arguments.encode())
        document = replace(read_document_for(evidence), operation=CardWrite(str(row.id), stored.op))
        original = target.original
        authority_expiry = min(row.expires_at, original.lease.expires_at - LEASE_MARGIN)
        dispatch_deadline = min(
            cutoff,
            original.sampled_at + (authority_expiry - original.checked_at).total_seconds(),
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
    except ValueError:
        await settle_write(sessions, row, write_proofs.WriteResolution.SUPPRESSED)
        return refuse_write("invalid_claim")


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

    try:
        async with asyncio.timeout(5):
            await retry_fences(attempt, label="write_settlement")
    except Exception as error:
        if not isinstance(
            error, (TimeoutError, FenceUnavailable, SessionBusyError)
        ) and not is_database_io_failure(error):
            raise
        # A claim whose settlement could not commit remains single use. The sweep
        # marks it unconfirmed if it cannot recover a definitive result.
        log.warning("door.write_settlement_unavailable")
