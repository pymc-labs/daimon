"""Async store for credential_requests — the credential-button handshake.

No try/except anywhere in this module — exceptions propagate to the adapter
boundary. `consume_credential_request`'s single atomic UPDATE is the entire
single-use gate: its own row lock serializes concurrent clicks, so no
advisory lock (unlike the vault get-or-create critical section in
`mcp_vault.py`, which needs one because it spans a read-then-create) is
needed here.
"""

from __future__ import annotations

import uuid
from datetime import datetime
from typing import Any, cast

from daimon.core._models import CredentialRequest, McpOAuthFlow, Tenant
from daimon.core.credential_requests import (
    DEFAULT_TTL,
    CredentialRequestKind,
    CredentialRequestOutcome,
)
from daimon.core.stores.domain import CredentialRequestRow
from sqlalchemy import CursorResult, DateTime, delete, exists, func, select, update
from sqlalchemy import cast as sql_cast
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.sql.elements import ColumnElement


async def create_credential_request(
    session: AsyncSession,
    *,
    token: str,
    kind: CredentialRequestKind,
    tenant_id: uuid.UUID,
    agent_id: uuid.UUID,
    account_id: uuid.UUID,
    target: str,
    mcp_server_url: str | None,
    requester_platform_user_id: str,
    channel_id: str,
    expires_at: datetime,
    idempotency_key: uuid.UUID,
    target_ma_agent_id: str,
    target_name: str,
    requested_work: str | None,
    responder_name: str | None = None,
    responder_agent_id: str | None = None,
    replaces_updated_at: datetime | None = None,
    platform: str | None = None,
    parent_channel_id: str | None = None,
    origin_thread_id: str | None = None,
    posted_message_id: str | None = None,
    connection_id: uuid.UUID | None = None,
    shown: dict[str, Any] | None = None,
    own_turn: bool = False,
) -> CredentialRequestRow:
    """Insert a fresh, unused credential-request row and return it.

    `idempotency_key`, `target_ma_agent_id`, `target_name` and
    `requested_work` have no defaults: provenance must be stated, not
    defaulted into. A mint site that does not know which agent the control
    targets, or what work is waiting on it, is a mint site that should not be
    posting a control — and `requested_work=None` said explicitly is the
    legitimate way to record "nothing was waiting", the same discipline
    `agent_repo_binding.set_binding` applies to `proof`.
    """
    orm = CredentialRequest(
        token=token,
        kind=kind,
        tenant_id=tenant_id,
        agent_id=agent_id,
        account_id=account_id,
        target=target,
        mcp_server_url=mcp_server_url,
        requester_platform_user_id=requester_platform_user_id,
        channel_id=channel_id,
        expires_at=expires_at,
        idempotency_key=idempotency_key,
        target_ma_agent_id=target_ma_agent_id,
        target_name=target_name,
        requested_work=requested_work,
        responder_name=responder_name,
        responder_agent_id=responder_agent_id,
        replaces_updated_at=replaces_updated_at,
        platform=platform,
        parent_channel_id=parent_channel_id,
        origin_thread_id=origin_thread_id,
        posted_message_id=posted_message_id,
        connection_id=connection_id,
        shown=shown,
        own_turn=own_turn,
    )
    session.add(orm)
    await session.flush()
    return CredentialRequestRow.model_validate(orm)


async def peek_credential_request(
    session: AsyncSession,
    *,
    token: str,
) -> CredentialRequestRow | None:
    """Return the row for `token`, or None if it was never minted.

    Deliberately applies no lifecycle filter (unused/unexpired) — mirrors
    `github_oauth_states.get_by_state`'s rationale: the caller needs to tell
    "expired", "already used", and "unknown token" apart, which requires the
    full row, not a filtered read that collapses all three into None.
    """
    orm = await session.get(CredentialRequest, token)
    if orm is None:
        return None
    return CredentialRequestRow.model_validate(orm)


async def get_credential_request_by_idempotency_key(
    session: AsyncSession, *, idempotency_key: uuid.UUID
) -> CredentialRequestRow | None:
    """The row minted under `idempotency_key`, used or not; None once erased."""
    orm = await session.scalar(
        select(CredentialRequest).where(CredentialRequest.idempotency_key == idempotency_key)
    )
    return None if orm is None else CredentialRequestRow.model_validate(orm)


async def consume_credential_request(
    session: AsyncSession,
    *,
    token: str,
    now: datetime,
) -> CredentialRequestRow | None:
    """Atomically mark `token` used, iff it is unused and unexpired.

    One statement is the authoritative single-use gate: the UPDATE's own row
    lock serializes concurrent consumers, so the loser's WHERE clause simply
    matches zero rows — no advisory lock needed. Returns None for "not
    consumable" (unknown token, already used, or expired); the caller cannot
    and must not distinguish those cases from this return value alone (use
    `peek_credential_request` for that).
    """
    stmt = (
        update(CredentialRequest)
        .where(
            CredentialRequest.token == token,
            CredentialRequest.used_at.is_(None),
            CredentialRequest.expires_at > now,
        )
        .values(used_at=now, outcome=None)
        .returning(CredentialRequest)
    )
    result = await session.execute(stmt)
    orm = result.scalar_one_or_none()
    await session.flush()
    if orm is None:
        return None
    return CredentialRequestRow.model_validate(orm)


async def list_live_credential_requests(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    agent_id: uuid.UUID,
    requester_platform_user_id: str,
    origin_thread_id: str,
    now: datetime,
) -> list[CredentialRequestRow]:
    """Return the still-clickable requests one person left open in one thread.

    Live means exactly what `consume_credential_request` will accept: unused
    and unexpired. The four predicates together are the supersede scope — the
    same requester, the same thread, the same agent — so a second person's
    form, another agent's form, and a form in another thread are never
    returned and never retired.
    """
    stmt = (
        select(CredentialRequest)
        .where(
            CredentialRequest.tenant_id == tenant_id,
            CredentialRequest.agent_id == agent_id,
            CredentialRequest.requester_platform_user_id == requester_platform_user_id,
            CredentialRequest.origin_thread_id == origin_thread_id,
            CredentialRequest.used_at.is_(None),
            CredentialRequest.expires_at > now,
        )
        .order_by(CredentialRequest.created_at)
    )
    rows = (await session.execute(stmt)).scalars().all()
    return [CredentialRequestRow.model_validate(orm) for orm in rows]


async def list_saved_key_urls(
    session: AsyncSession, *, tenant_id: uuid.UUID, agent_id: uuid.UUID
) -> frozenset[str]:
    """The servers whose shared key was sent through a card and saved for this agent, one
    removed since included, until retention deletes the request."""
    rows = await session.scalars(
        select(CredentialRequest.mcp_server_url).where(
            CredentialRequest.tenant_id == tenant_id,
            CredentialRequest.agent_id == agent_id,
            CredentialRequest.kind == "mcp",
            CredentialRequest.outcome == "applied",
        )
    )
    return frozenset(url for url in rows if url is not None)


async def supersede_credential_request(
    session: AsyncSession,
    *,
    token: str,
    now: datetime,
) -> CredentialRequestRow | None:
    """Retire an unclicked request because a newer one replaced it.

    Spends the row the same way a click would — one UPDATE, guarded by
    `used_at IS NULL`, so a form someone is submitting right now wins and this
    returns None. The recorded outcome says which of the two happened without
    a second read.
    """
    stmt = (
        update(CredentialRequest)
        .where(CredentialRequest.token == token, CredentialRequest.used_at.is_(None))
        .values(used_at=now, outcome="replaced_by_newer")
        .returning(CredentialRequest)
    )
    result = await session.execute(stmt)
    orm = result.scalar_one_or_none()
    await session.flush()
    if orm is None:
        return None
    return CredentialRequestRow.model_validate(orm)


async def expire_unclicked_credential_requests(
    session: AsyncSession,
    *,
    platform: str,
    now: datetime,
    limit: int = 20,
) -> list[CredentialRequestRow]:
    """Spend posted requests on `platform` whose deadline passed unclicked.

    The sweep counterpart of `supersede_credential_request`: the same
    `used_at IS NULL` guard, so a form being submitted right now wins, and the
    recorded outcome is what lets the caller re-render each returned card as
    expired exactly once. Newest first, so a backlog never delays the card
    someone may still be looking at.
    """
    due = (
        select(CredentialRequest.token)
        .where(
            CredentialRequest.platform == platform,
            CredentialRequest.posted_message_id.is_not(None),
            CredentialRequest.used_at.is_(None),
            CredentialRequest.expires_at <= now,
        )
        .order_by(CredentialRequest.expires_at.desc())
        .limit(limit)
        .with_for_update(skip_locked=True)
    )
    stmt = (
        update(CredentialRequest)
        .where(CredentialRequest.token.in_(due.scalar_subquery()))
        .values(used_at=now, outcome="expired")
        .returning(CredentialRequest)
    )
    rows = (await session.execute(stmt)).scalars().all()
    return [CredentialRequestRow.model_validate(orm) for orm in rows]


def _link_ran_out(now: datetime) -> tuple[ColumnElement[bool], ...]:
    """Pressed, never finished, and every sign-in link given for it past its time."""
    flows = McpOAuthFlow.request_token == CredentialRequest.token
    return (
        CredentialRequest.used_at.is_not(None),
        CredentialRequest.outcome.is_(None),
        exists().where(flows, McpOAuthFlow.completed_at.is_(None)),
        ~exists().where(flows, McpOAuthFlow.expires_at > now),
    )


async def sign_in_link_ran_out(session: AsyncSession, *, token: str, now: datetime) -> bool:
    """Whether the person was given a sign-in link for this request that ran out unused."""
    found = select(CredentialRequest.token).where(
        CredentialRequest.token == token, *_link_ran_out(now)
    )
    return await session.scalar(found) is not None


async def expire_lapsed_sign_in_cards(
    session: AsyncSession,
    *,
    platform: str,
    kinds: tuple[str, ...],
    now: datetime,
    limit: int = 20,
) -> list[CredentialRequestRow]:
    """End the posted cards of `kinds` on `platform` whose person was given a sign-in link that
    ran out unused. Each is returned once, as expired, for its card to be drawn so."""
    due = (
        select(CredentialRequest.token)
        .where(
            CredentialRequest.platform == platform,
            CredentialRequest.kind.in_(kinds),
            CredentialRequest.posted_message_id.is_not(None),
            *_link_ran_out(now),
        )
        .order_by(CredentialRequest.expires_at.desc())
        .limit(limit)
        .with_for_update(skip_locked=True)
    )
    stmt = (
        update(CredentialRequest)
        .where(CredentialRequest.token.in_(due.scalar_subquery()))
        .values(outcome="expired")
        .returning(CredentialRequest)
    )
    rows = (await session.execute(stmt)).scalars().all()
    return [CredentialRequestRow.model_validate(orm) for orm in rows]


async def set_credential_request_outcome(
    session: AsyncSession,
    *,
    token: str,
    outcome: CredentialRequestOutcome,
) -> None:
    """Record how the consumed request actually ended. Idempotent; no raise if absent.

    Written after `consume_credential_request` has already spent the row, so
    this never gates anything — it is the durable trace of what the click did
    ("applied", "stale_replacement", "write_failed"), which the posted card's
    final state is rendered from.
    """
    await session.execute(
        update(CredentialRequest).where(CredentialRequest.token == token).values(outcome=outcome)
    )


def _pressed_at() -> ColumnElement[datetime]:
    return sql_cast(CredentialRequest.shown["pressed_at"].astext, DateTime(timezone=True))


async def hold_press(
    session: AsyncSession, *, token: str, choice: str, now: datetime, stale: datetime
) -> bool:
    """Save on an open card what was pressed and when, before it is acted on. False where a
    press since `stale` is still being answered, or the card is over."""
    held = await session.scalar(
        update(CredentialRequest)
        .where(
            CredentialRequest.token == token,
            CredentialRequest.used_at.is_(None),
            CredentialRequest.expires_at > now,
            _pressed_at().is_(None) | (_pressed_at() <= stale),
        )
        .values(
            shown=CredentialRequest.shown.concat({"pressed": choice, "pressed_at": now.isoformat()})
        )
        .returning(CredentialRequest.token)
    )
    return held is not None


async def drop_press(session: AsyncSession, *, token: str) -> None:
    """The held press failed and changed nothing: the card can be pressed again."""
    await session.execute(
        update(CredentialRequest)
        .where(CredentialRequest.token == token)
        .values(shown=CredentialRequest.shown.concat({"pressed": None, "pressed_at": None}))
    )


async def claim_held_presses(
    session: AsyncSession, *, platform: str, now: datetime, stale: datetime, limit: int = 20
) -> list[CredentialRequestRow]:
    """The open cards whose press was held at `stale` or before and never answered, each given to
    one caller, who holds it anew."""
    due = (
        select(CredentialRequest.token)
        .where(
            CredentialRequest.platform == platform,
            CredentialRequest.used_at.is_(None),
            CredentialRequest.expires_at > now,
            _pressed_at() <= stale,
        )
        .limit(limit)
        .with_for_update(skip_locked=True)
    )
    rows = await session.scalars(
        update(CredentialRequest)
        .where(CredentialRequest.token.in_(due.scalar_subquery()))
        .values(shown=CredentialRequest.shown.concat({"pressed_at": now.isoformat()}))
        .returning(CredentialRequest)
        .execution_options(populate_existing=True)
    )
    return [CredentialRequestRow.model_validate(orm) for orm in rows]


async def record_press(
    session: AsyncSession,
    *,
    token: str,
    connection_id: uuid.UUID,
    shown: dict[str, Any],
    mcp_server_url: str | None = None,
    outcome: CredentialRequestOutcome | None = None,
) -> CredentialRequestRow:
    """What the press on a connection's card did: the connection it saved, what the card shows
    from now on, and the address its person signs in at."""
    orm = await session.scalar(
        update(CredentialRequest)
        .where(CredentialRequest.token == token)
        .values(
            connection_id=connection_id,
            shown=shown,
            mcp_server_url=mcp_server_url,
            outcome=outcome,
        )
        .returning(CredentialRequest)
        .execution_options(populate_existing=True)
    )
    assert orm is not None, "the caller spent this row in this transaction"
    return CredentialRequestRow.model_validate(orm)


async def delete_credential_requests_for_platform_user(
    session: AsyncSession,
    *,
    platform_user_id: str,
    tenant_id: uuid.UUID | None = None,
) -> int:
    """Delete ALL credential-request rows for `platform_user_id`. Idempotent.

    Deliberately applies no lifecycle filter — used and expired rows still
    carry `requester_platform_user_id` PII and must be erased, mirroring
    `github_oauth_states.delete_states_for_platform_user`.

    Callers should always pass `tenant_id`: a platform user id is not
    globally unique (e.g. Discord snowflakes are scoped to the platform, not
    globally deduped across a hypothetical re-key), so a tenant-agnostic
    delete risks erasing another tenant's in-flight handshake rows.
    """
    predicates = [CredentialRequest.requester_platform_user_id == platform_user_id]
    if tenant_id is not None:
        predicates.append(CredentialRequest.tenant_id == tenant_id)
    result = await session.execute(delete(CredentialRequest).where(*predicates))
    rowcount = cast(CursorResult[Any], result).rowcount
    await session.flush()
    return rowcount


async def count_credential_requests_for_platform_user(
    session: AsyncSession,
    *,
    platform_user_id: str,
    tenant_id: uuid.UUID | None = None,
) -> int:
    """Count credential-request rows that `delete_credential_requests_for_platform_user`
    would delete. Read-only. Pass the SAME `tenant_id` the delete caller uses,
    or the preview diverges from the purge (parity contract in daimon.core.privacy).
    """
    predicates = [CredentialRequest.requester_platform_user_id == platform_user_id]
    if tenant_id is not None:
        predicates.append(CredentialRequest.tenant_id == tenant_id)
    stmt = select(func.count()).select_from(CredentialRequest).where(*predicates)
    return int((await session.execute(stmt)).scalar_one())


async def update_credential_request_message(
    session: AsyncSession, *, token: str, posted_message_id: str
) -> None:
    """Save the posted card identity for outcomes after the origin has expired."""
    await session.execute(
        update(CredentialRequest)
        .where(CredentialRequest.token == token)
        .values(posted_message_id=posted_message_id)
    )


async def release_failed_credential_request(
    session: AsyncSession,
    *,
    row: CredentialRequestRow,
    outcome: CredentialRequestOutcome,
) -> CredentialRequestRow | None:
    """Release only this failed attempt; a later attempt must never be reset.

    Retain the failure outcome until the next atomic consume clears it.
    Successful and superseded requests are never made reusable.
    """
    if row.used_at is None:
        raise ValueError("releasing a credential save requires a consumed attempt")
    stmt = (
        update(CredentialRequest)
        .where(
            CredentialRequest.token == row.token,
            CredentialRequest.used_at == row.used_at,
            CredentialRequest.outcome.is_(None)
            | CredentialRequest.outcome.in_(("write_failed", "token_rejected")),
        )
        .values(
            used_at=None,
            outcome=outcome,
            expires_at=func.greatest(CredentialRequest.expires_at, func.now() + DEFAULT_TTL),
        )
        .returning(CredentialRequest)
    )
    orm = (await session.execute(stmt)).scalar_one_or_none()
    return None if orm is None else CredentialRequestRow.model_validate(orm)


def _expiry_card_scope(tenant_id: uuid.UUID | None) -> tuple[ColumnElement[bool], ...]:
    predicates = (
        CredentialRequest.platform == "discord",
        CredentialRequest.tenant_id.in_(select(Tenant.id).where(Tenant.platform == "discord")),
        CredentialRequest.origin_thread_id.is_not(None),
        CredentialRequest.origin_thread_id != "",
        CredentialRequest.posted_message_id.is_not(None),
        CredentialRequest.posted_message_id != "",
    )
    return (
        predicates if tenant_id is None else (*predicates, CredentialRequest.tenant_id == tenant_id)
    )


async def retire_expired_credential_requests(
    session: AsyncSession,
    *,
    now: datetime,
    tenant_id: uuid.UUID | None = None,
    limit: int = 20,
) -> int:
    """Spend unused expired cards under the same row lock as a real consume.

    A consumer/superseder holding the row first wins. The pending outcome is
    committed by the caller before any HTTP, so a restart cannot lose the edit.
    """
    due = (
        select(CredentialRequest.token)
        .where(
            *_expiry_card_scope(tenant_id),
            CredentialRequest.used_at.is_(None),
            CredentialRequest.outcome.is_(None),
            CredentialRequest.expires_at <= now,
        )
        .order_by(CredentialRequest.expires_at, CredentialRequest.token)
        .limit(limit)
        .with_for_update(skip_locked=True)
    )
    tokens = await session.scalars(
        update(CredentialRequest)
        .where(
            CredentialRequest.token.in_(due),
            CredentialRequest.used_at.is_(None),
            CredentialRequest.outcome.is_(None),
        )
        .values(used_at=now, outcome="expired_card_pending")
        .returning(CredentialRequest.token)
    )
    return len(tokens.all())


async def list_pending_credential_card_expiries(
    session: AsyncSession,
    *,
    now: datetime,
    tenant_id: uuid.UUID | None = None,
    limit: int = 20,
    after_token: str | None = None,
) -> list[CredentialRequestRow]:
    """A bounded keyset page; callers retain the cursor so failed cards cannot starve others."""
    stmt = select(CredentialRequest).where(
        *_expiry_card_scope(tenant_id),
        CredentialRequest.used_at.is_not(None),
        CredentialRequest.outcome == "expired_card_pending",
        CredentialRequest.expires_at <= now,
    )
    if after_token is not None:
        stmt = stmt.where(CredentialRequest.token > after_token)
    rows = await session.scalars(stmt.order_by(CredentialRequest.token).limit(limit))
    return [CredentialRequestRow.model_validate(row) for row in rows]


async def acknowledge_credential_card_expiry(
    session: AsyncSession, *, row: CredentialRequestRow
) -> bool:
    """Retire exactly the pending card identity whose edit was acknowledged."""
    token = await session.scalar(
        update(CredentialRequest)
        .where(
            CredentialRequest.token == row.token,
            CredentialRequest.tenant_id == row.tenant_id,
            CredentialRequest.platform == "discord",
            CredentialRequest.outcome == "expired_card_pending",
            CredentialRequest.used_at.is_not(None),
            CredentialRequest.used_at >= CredentialRequest.expires_at,
            CredentialRequest.used_at == row.used_at,
            CredentialRequest.expires_at == row.expires_at,
            CredentialRequest.origin_thread_id == row.origin_thread_id,
            CredentialRequest.posted_message_id == row.posted_message_id,
            CredentialRequest.parent_channel_id == row.parent_channel_id,
        )
        .values(outcome="expired_card_updated")
        .returning(CredentialRequest.token)
    )
    return token is not None
