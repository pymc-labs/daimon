"""Store for agent_google_binding.

Holds the operator-configured Google Workspace identity overlay for an
agent: which email and scope set the token broker mints for, either by
refreshing the operator's authorized-user credential (when the email matches
``credentials.google_user_email``) or via domain-wide delegation against the
tenant service account. Written by
the admin CLI (`daimon agents bind-google`); read by the GWS token
broker provider.

No agent acts as a mailbox lead intake reads: binding one is refused, and a binding saved
before lead intake read it mints nothing (`lead_intake_mailbox_refusal`).
"""

from __future__ import annotations

import uuid
from collections.abc import Sequence

from daimon.core._models import AgentGoogleBinding, LeadIntakeConfig
from daimon.core.errors import StoreError
from daimon.core.lead_intake import IntakeConfig
from daimon.core.stores.domain import AgentGoogleBindingRow
from pydantic import ValidationError
from sqlalchemy import func, select
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession

LEAD_INTAKE_MAILBOX = (
    "lead intake reads that mailbox, so no agent may act as it: bind the agent to "
    "another Google address"
)
LEAD_INTAKE_UNREADABLE = (
    "lead intake's mailboxes could not be read, so no Google identity is bound or used "
    "until its setting is fixed"
)


def _addresses(config: object) -> set[str] | None:
    """The addresses a lead intake setting reads mail at, as lead intake itself loads the
    setting (`IntakeConfig`); None when it could not load it, or it names no mailbox."""
    try:
        setting = IntakeConfig.model_validate(config)
    except ValidationError:
        return None
    if not setting.gmail_mailbox.strip():
        return None
    return {address.strip().casefold() for address in [setting.gmail_mailbox, *setting.recipients]}


async def lead_intake_mailbox_refusal(session: AsyncSession, email: str) -> str | None:
    """Why `email` may not be an agent's Google identity, or None when it may.

    Every workspace's lead intake counts: its mailbox and the addresses it reads mail to.
    A setting that cannot be read refuses every address rather than guess.
    """
    reserved: set[str] = set()
    for config in await session.scalars(select(LeadIntakeConfig.config)):
        addresses = _addresses(config)
        if addresses is None:
            return LEAD_INTAKE_UNREADABLE
        reserved |= addresses
    return LEAD_INTAKE_MAILBOX if email.strip().casefold() in reserved else None


async def get_agent_google_binding(
    session: AsyncSession,
    *,
    agent_id: uuid.UUID,
) -> AgentGoogleBindingRow | None:
    """Return the per-agent Google binding, or None when unbound."""
    orm = await session.get(AgentGoogleBinding, agent_id)
    if orm is None:
        return None
    return AgentGoogleBindingRow.model_validate(orm)


async def upsert_agent_google_binding(
    session: AsyncSession,
    *,
    agent_id: uuid.UUID,
    email: str,
    scopes: Sequence[str],
) -> AgentGoogleBindingRow:
    """Upsert the Google identity overlay for `agent_id`. Last-write-wins.

    Returns the post-write row. Uses `.returning(...)` + `scalar_one()` so the
    cursor — not the identity map — is the source of truth, mirroring
    `agent_files.put_agent_file`.
    """
    if len(scopes) == 0:
        raise StoreError("scopes must not be empty")
    refusal = await lead_intake_mailbox_refusal(session, email)
    if refusal is not None:
        raise StoreError(refusal)

    stmt = (
        pg_insert(AgentGoogleBinding)
        .values(
            agent_id=agent_id,
            email=email,
            scopes=list(scopes),
        )
        .on_conflict_do_update(
            constraint="agent_google_binding_pkey",
            set_={
                "email": email,
                "scopes": list(scopes),
                "updated_at": func.now(),
            },
        )
        .returning(AgentGoogleBinding)
    )
    result = await session.execute(stmt)
    orm = result.scalar_one()
    await session.flush()
    return AgentGoogleBindingRow.model_validate(orm)
