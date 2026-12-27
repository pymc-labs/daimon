"""What a credential form submission does once the platform has read the form.

The platform checks the clicker, reads the value and decides the role-based
gates; from the write onward core owns the order and the copy. The platform
supplies a `CredentialPort`: where a private reply goes, how the posted card
is edited and how the waiting thread resumes. Logs carry key names and
counts only, never a value.
"""

from __future__ import annotations

from collections.abc import Sequence
from datetime import UTC, datetime
from typing import Protocol, TypedDict, Unpack

import structlog
from anthropic.types.beta import BetaManagedAgentsAgent
from daimon.core.agent_pins import FormPinRefused
from daimon.core.continuity.messages import ConfigurationChange
from daimon.core.credential_requests import (
    availability_for_request,
)
from daimon.core.credential_submit import (
    EnvSubmitPlan,
    apply_env_file_submit,
    apply_env_submit,
)
from daimon.core.env_file import EnvEntry, env_collision_line
from daimon.core.posted_controls import (
    NO_LONGER_VALID_MESSAGE,
    CardState,
    RefusalReason,
    card_for_request,
    card_text,
)
from daimon.core.stores import credential_requests
from daimon.core.stores.agent_files import AgentEnvEncryptionRequiredError
from daimon.core.stores.domain import ChatPlatform, CredentialRequestRow
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

log = structlog.get_logger()

WRITE_FAILED_MESSAGE = "Something went wrong — please try again."
#: How many colliding keys a whole-file refusal names before it summarises the rest,
#: matching what `render_env_import_rejected` shows for a rejected file.
_COLLISIONS_SHOWN = 3


class CardEdit(TypedDict, total=False):
    """What a card edit may carry besides its state (`card_for_request`'s fields)."""

    outcome: ConfigurationChange | None
    refusal: RefusalReason | None
    refusal_lines: Sequence[str]
    replaces: str | None
    retry_reason: str | None
    saving_notice: str | None


class CredentialPort(Protocol):
    """One submission's platform: its private reply, its card and its resume."""

    @property
    def platform(self) -> ChatPlatform: ...

    @property
    def sessionmaker(self) -> async_sessionmaker[AsyncSession]: ...

    @property
    def log_prefix(self) -> str: ...

    def location_verified(self, row: CredentialRequestRow) -> bool:
        """True when this submission just proved it came from the place the form was posted.

        It decides the inside-only rule of a private channel's agent. A port that checks
        nothing says False: that proves no place, so the submitter counts as outside.
        """
        ...

    async def reply(self, text: str) -> None:
        """Tell only the submitter. A no-op where the form has closed with no reply path."""
        ...

    async def edit_card(
        self, row: CredentialRequestRow, state: CardState, **card: Unpack[CardEdit]
    ) -> None:
        """Edit the posted card in place. Never raises: the outcome is already durable."""
        ...

    async def resume(self, row: CredentialRequestRow) -> None:
        """Start the continuation the save queued in the request's origin thread."""
        ...

    def write_failed(
        self, kind: str, err: Exception, *, key: str | None = None, key_count: int | None = None
    ) -> None:
        """Record a failed write. The error may quote the value: never log its text."""
        ...


def collision_lines(collisions: Sequence[EnvEntry], held: frozenset[str]) -> tuple[str, ...]:
    """The keys a whole-file import would replace: names and line numbers, no values."""
    lines = [env_collision_line(entry, held) for entry in collisions[:_COLLISIONS_SHOWN]]
    if len(collisions) > _COLLISIONS_SHOWN:
        lines.append(f"…and {len(collisions) - _COLLISIONS_SHOWN} more.")
    return tuple(lines)


def _nothing_changed(platform: ChatPlatform, row: CredentialRequestRow) -> str:
    if platform == "discord":
        return "Nothing was changed. Take them out of the file, or ask to replace them by name."
    responder = row.responder_name or "Daimon"
    return f"Nothing was changed. Ask {responder} to replace a key you already have."


async def submit_env(
    port: CredentialPort,
    *,
    row: CredentialRequestRow,
    agent: BetaManagedAgentsAgent,
    value: str,
    plan: EnvSubmitPlan,
) -> None:
    """Consume, write and queue in one transaction, then walk the card to its end."""
    try:
        result = await apply_env_submit(
            port.sessionmaker,
            row=row,
            agent=agent,
            platform=port.platform,
            value=value,
            plan=plan,
            now=datetime.now(UTC),
            location_verified=port.location_verified(row),
        )
    except FormPinRefused as refused:
        # Decided with the consume: rolled back, nothing stored.
        return await port.reply(refused.refusal)
    except AgentEnvEncryptionRequiredError as err:
        # Rolled back with the consume: nothing stored, the request stays live.
        log.error(f"{port.log_prefix}.env_write_refused_no_crypto_keys")
        return await port.reply(str(err))
    except Exception as err:  # the submit's boundary: the person gets a reply
        port.write_failed("env", err, key=row.target)
        return await port.reply(WRITE_FAILED_MESSAGE)
    consumed, state = result.consumed, result.state
    if consumed is None:
        return await port.reply(NO_LONGER_VALID_MESSAGE)
    log.info(f"{port.log_prefix}.env.submit", key=consumed.target, state=state)
    # First: if the terminal edit fails, a card saying "Saving…" is a better
    # last state than one still offering a button that can only be refused.
    await port.edit_card(consumed, "received")
    if state != "applied":
        refusal: RefusalReason | None = None
        replaces = None
        if state == "refused":
            refusal, replaces = "replacement_admin_required", plan.shadowed
        await port.edit_card(consumed, state, refusal=refusal, replaces=replaces)
        card = card_for_request(consumed, state=state, refusal=refusal, replaces=replaces)
        return await port.reply(card_text(card))
    # The card is the receipt: no reply beside it.
    change = ConfigurationChange(
        target_name=consumed.target_name or "this agent",
        kind="key",
        detail=consumed.target,
        availability=availability_for_request(consumed),
    )
    await port.edit_card(consumed, "applied", outcome=change)
    if result.queued:
        await port.resume(consumed)


async def submit_env_file(
    port: CredentialPort,
    *,
    row: CredentialRequestRow,
    agent: BetaManagedAgentsAgent,
    entries: tuple[EnvEntry, ...],
) -> None:
    """Whole-file in both directions: a key already held, by name or alias, writes nothing."""
    try:
        consumed, collisions, queued, held = await apply_env_file_submit(
            port.sessionmaker,
            row=row,
            agent=agent,
            platform=port.platform,
            entries=entries,
            now=datetime.now(UTC),
            location_verified=port.location_verified(row),
        )
    except FormPinRefused as refused:
        return await port.reply(refused.refusal)
    except AgentEnvEncryptionRequiredError as err:
        log.error(f"{port.log_prefix}.env_file_refused_no_crypto_keys")
        return await port.reply(str(err))
    except Exception as err:  # the submit's boundary: the person gets a reply
        port.write_failed("env_file", err, key_count=len(entries))
        return await port.reply(WRITE_FAILED_MESSAGE)
    if consumed is None:
        return await port.reply(NO_LONGER_VALID_MESSAGE)
    # The save already finished, so the card goes straight to its final state.
    agent_name = consumed.target_name or "the agent"
    if collisions:
        lines = (*collision_lines(collisions, held), _nothing_changed(port.platform, consumed))
        log.info(
            f"{port.log_prefix}.env_file_collision",
            key_count=len(entries),
            collision_count=len(collisions),
        )
        await port.edit_card(consumed, "refused", refusal="env_file_invalid", refusal_lines=lines)
        return await port.reply("\n".join((f"No keys were saved for {agent_name}.", *lines)))
    log.info(
        f"{port.log_prefix}.env_file.submit",
        key_count=len(entries),
        keys=[entry.name for entry in entries],
    )
    change = ConfigurationChange(
        target_name=agent_name,
        kind="keys_bulk",
        availability=availability_for_request(consumed),
        count=len(entries),
    )
    await port.edit_card(consumed, "applied", outcome=change)
    if queued:
        await port.resume(consumed)


async def refuse_spent(
    port: CredentialPort, row: CredentialRequestRow, reason: RefusalReason
) -> None:
    """Close a spent request that wrote nothing; no work resumes on it.

    Leaving the card on `received` would have it say "Saving…" about a save
    that stopped, and nothing is known to have reached a store, so it ends
    `refused` rather than `partial`.
    """
    async with port.sessionmaker.begin() as session:
        await credential_requests.set_credential_request_outcome(
            session, token=row.token, outcome="write_failed"
        )
    await port.edit_card(row, "refused", refusal=reason)
