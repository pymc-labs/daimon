"""Durable account-level Managed Agents erasure work."""

from __future__ import annotations

import json
import uuid
from dataclasses import dataclass

from daimon.core._models import PrivacySessionDelete
from daimon.core.stores.mux_erasure import ProviderSession
from mux.profiles import PERSISTENT_WORKSPACE
from sqlalchemy import delete, select, text
from sqlalchemy.ext.asyncio import AsyncSession

# A key of `pending_session_ids` that is no tenant's: the account's vaults are still to be
# deleted. Every version finishes a row only when no key holds anything, and reads the other
# keys by tenant id, so a version that knows nothing of vaults keeps the row for one that does.
_VAULTS = "vaults"
# Another key that is no tenant's: the conversations the account kept at OpenAI, one JSON text
# each (`_session_entry`), saved in the transaction that erases the account because nothing
# else names them afterwards. A version that does not know the key still keeps the row while
# one is left, as for the vaults.
_OPENAI = PERSISTENT_WORKSPACE.provider
# Another key that is no tenant's: Anthropic's conversations were all found and deleted. The
# purge leaves it out (absent means not done), and the sweep sets it to an empty list, which
# an older release reads as nothing left, so it never holds a row. A row written before the
# mark has none, and finishes once a sweep has set it.
_SESSIONS = "conversations"


@dataclass(frozen=True)
class PrivacySessionDeleteRow:
    account_id: uuid.UUID
    tenant_ids: tuple[uuid.UUID, ...]
    pending_session_ids: dict[str, list[str]]

    @property
    def openai_sessions(self) -> tuple[ProviderSession, ...]:
        """The OpenAI conversations still to be deleted."""
        return tuple(_session(entry) for entry in self.pending_session_ids.get(_OPENAI, []))

    @property
    def sessions_gone(self) -> bool:
        """Anthropic's conversations were listed completely and none is left."""
        return self.pending_session_ids.get(_SESSIONS) == []

    @property
    def complete(self) -> bool:
        """Nothing is left anywhere: the row can go."""
        return (
            self.vaults_gone and self.sessions_gone and not any(self.pending_session_ids.values())
        )

    @property
    def vaults_gone(self) -> bool:
        """They were checked and none is left. A row of an older version has no mark."""
        return self.pending_session_ids.get(_VAULTS) == []


def _session_entry(item: ProviderSession) -> str:
    return json.dumps(
        {
            "tenant_id": str(item.tenant_id),
            "provider": item.provider,
            "session_id": item.session_id,
            "account_scope_id": item.account_scope_id,
            "profile": item.profile,
            "native_refs": dict(item.native_refs),
        },
        sort_keys=True,
    )


def _session(entry: str) -> ProviderSession:
    data = json.loads(entry)
    return ProviderSession(
        uuid.UUID(data["tenant_id"]),
        data["provider"],
        data["session_id"],
        data["account_scope_id"],
        data["profile"],
        data["native_refs"],
    )


def _row(model: PrivacySessionDelete) -> PrivacySessionDeleteRow:
    return PrivacySessionDeleteRow(
        model.account_id,
        tuple(uuid.UUID(value) for value in model.tenant_ids),
        model.pending_session_ids,
    )


async def ensure_work(
    session: AsyncSession, *, account_id: uuid.UUID, tenant_ids: set[uuid.UUID]
) -> None:
    """Called inside the local purge transaction, before account deletion. The vaults are owed."""
    row = await session.get(PrivacySessionDelete, account_id, with_for_update=True)
    if row is None:
        session.add(
            PrivacySessionDelete(
                account_id=account_id,
                tenant_ids=sorted(str(value) for value in tenant_ids),
                pending_session_ids={_VAULTS: ["owed"]},
            )
        )
    else:
        row.tenant_ids = sorted(set(row.tenant_ids) | {str(value) for value in tenant_ids})
        # A new erasure has conversations the earlier listing could not have found.
        row.pending_session_ids = {
            key: value for key, value in row.pending_session_ids.items() if key != _SESSIONS
        } | {_VAULTS: ["owed"]}
    await session.flush()


async def set_vaults_owed(session: AsyncSession, *, account_id: uuid.UUID, owed: bool) -> None:
    row = await session.get(PrivacySessionDelete, account_id, with_for_update=True)
    if row is None:
        return
    row.pending_session_ids = row.pending_session_ids | {_VAULTS: ["owed"] if owed else []}
    await session.flush()
    await finish_work(session, account_id=account_id)


async def add_provider_sessions(
    session: AsyncSession, *, account_id: uuid.UUID, sessions: tuple[ProviderSession, ...]
) -> None:
    """Save the OpenAI conversations to delete. Called in the local purge transaction, so a
    crash after the commit loses none of them. Creates the work item if it is not there yet."""
    if not sessions:
        return
    await ensure_work(session, account_id=account_id, tenant_ids={s.tenant_id for s in sessions})
    row = await session.get(PrivacySessionDelete, account_id, with_for_update=True)
    assert row is not None
    saved = set(row.pending_session_ids.get(_OPENAI, []))
    row.pending_session_ids = row.pending_session_ids | {
        _OPENAI: sorted(saved | {_session_entry(item) for item in sessions})
    }
    await session.flush()


async def remove_provider_session(
    session: AsyncSession, *, account_id: uuid.UUID, item: ProviderSession
) -> None:
    """Forget one OpenAI conversation: it and its keys file are gone at the provider."""
    row = await session.get(PrivacySessionDelete, account_id, with_for_update=True)
    if row is None:
        return
    left = set(row.pending_session_ids.get(_OPENAI, [])) - {_session_entry(item)}
    row.pending_session_ids = row.pending_session_ids | {_OPENAI: sorted(left)}
    await session.flush()
    await finish_work(session, account_id=account_id)


async def set_sessions_gone(session: AsyncSession, *, account_id: uuid.UUID) -> None:
    """Anthropic's conversations were listed completely, with no failure, and none is left."""
    row = await session.get(PrivacySessionDelete, account_id, with_for_update=True)
    if row is None:
        return
    row.pending_session_ids = row.pending_session_ids | {_SESSIONS: []}
    await session.flush()
    await finish_work(session, account_id=account_id)


async def lock_account(session: AsyncSession, *, account_id: uuid.UUID) -> None:
    """Serialize local purge and retries for this account across processes."""
    await session.execute(
        text("SELECT pg_advisory_xact_lock(hashtextextended(:account_id, 0))"),
        {"account_id": str(account_id)},
    )


async def try_lock_account(session: AsyncSession, *, account_id: uuid.UUID, kind: str = "") -> bool:
    """Take `lock_account`'s lock if it is free, without waiting.

    A `kind` is a lock of its own for one provider's sweep, so a slow sweep of one provider
    never holds back another's. It does not exclude the purge, which locks the account.
    """
    return bool(
        await session.scalar(
            text("SELECT pg_try_advisory_xact_lock(hashtextextended(:key, 0))"),
            {"key": f"{account_id}{kind}"},
        )
    )


async def get_work(
    session: AsyncSession, *, account_id: uuid.UUID
) -> PrivacySessionDeleteRow | None:
    row = await session.get(PrivacySessionDelete, account_id)
    return _row(row) if row is not None else None


async def list_work(session: AsyncSession) -> list[PrivacySessionDeleteRow]:
    result = await session.execute(
        select(PrivacySessionDelete).order_by(PrivacySessionDelete.created_at)
    )
    return [_row(row) for row in result.scalars()]


async def add_pending(
    session: AsyncSession, *, account_id: uuid.UUID, tenant_id: uuid.UUID, session_ids: set[str]
) -> None:
    row = await session.get(PrivacySessionDelete, account_id, with_for_update=True)
    if row is None:
        return
    pending = dict(row.pending_session_ids)
    key = str(tenant_id)
    pending[key] = sorted(set(pending.get(key, [])) | session_ids)
    row.pending_session_ids = pending
    await session.flush()


async def remove_pending(
    session: AsyncSession, *, account_id: uuid.UUID, tenant_id: uuid.UUID, session_id: str
) -> None:
    row = await session.get(PrivacySessionDelete, account_id, with_for_update=True)
    if row is None:
        return
    pending = dict(row.pending_session_ids)
    key = str(tenant_id)
    pending[key] = sorted(set(pending.get(key, [])) - {session_id})
    row.pending_session_ids = pending
    await session.flush()


async def finish_work(session: AsyncSession, *, account_id: uuid.UUID) -> None:
    """Remove the row once its vaults are gone, its conversations were listed and deleted, and
    nothing is pending. Before the listing nothing is pending, so the mark is what says so.

    Whoever writes the last missing fact calls this in the same transaction: the three
    writes above do, and so does the sweep for a row already complete."""
    row = await session.get(PrivacySessionDelete, account_id, with_for_update=True)
    if (
        row is not None
        and _row(row).vaults_gone
        and _row(row).sessions_gone
        and not any(row.pending_session_ids.values())
    ):
        await session.execute(
            delete(PrivacySessionDelete).where(PrivacySessionDelete.account_id == account_id)
        )
