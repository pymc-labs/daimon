"""Personas' logins to eval suites' live targets: ciphertext only, never returned to a caller
outside the relay. No try/except: DB errors propagate."""

from __future__ import annotations

import uuid
from collections.abc import Collection
from datetime import UTC, datetime

from daimon.core._models import EvalTargetLogin
from sqlalchemy import delete, select
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession


async def upsert_login(
    session: AsyncSession, *, tenant_id: uuid.UUID, suite_id: uuid.UUID, url: str, profile: str,
    encrypted_token: bytes,
) -> None:  # fmt: skip
    now = datetime.now(UTC)
    await session.execute(
        pg_insert(EvalTargetLogin)
        .values(
            tenant_id=tenant_id,
            suite_id=suite_id,
            url=url,
            profile=profile,
            encrypted_token=encrypted_token,
            updated_at=now,
        )  # fmt: skip
        .on_conflict_do_update(
            index_elements=["suite_id", "url", "profile"],
            set_={"encrypted_token": encrypted_token, "updated_at": now},
        )
    )


async def delete_login(
    session: AsyncSession, *, suite_id: uuid.UUID, url: str, profile: str
) -> None:
    await session.execute(
        delete(EvalTargetLogin).where(
            EvalTargetLogin.suite_id == suite_id,
            EvalTargetLogin.url == url,
            EvalTargetLogin.profile == profile,
        )
    )


async def delete_other_urls(
    session: AsyncSession, *, suite_id: uuid.UUID, keep: Collection[str]
) -> None:
    """Drop the suite's logins for every URL but `keep`: a target whose URL changed or went."""
    await session.execute(
        delete(EvalTargetLogin).where(
            EvalTargetLogin.suite_id == suite_id, EvalTargetLogin.url.not_in(list(keep))
        )
    )


async def list_set(session: AsyncSession, *, suite_id: uuid.UUID) -> set[tuple[str, str]]:
    """The (url, profile) pairs that have a login."""
    rows = await session.execute(
        select(EvalTargetLogin.url, EvalTargetLogin.profile).where(
            EvalTargetLogin.suite_id == suite_id
        )
    )
    return {(url, profile) for url, profile in rows}


async def list_tokens(session: AsyncSession, *, suite_id: uuid.UUID, url: str) -> dict[str, bytes]:
    """Encrypted tokens by profile for one target, for the relay only."""
    rows = await session.execute(
        select(EvalTargetLogin.profile, EvalTargetLogin.encrypted_token).where(
            EvalTargetLogin.suite_id == suite_id, EvalTargetLogin.url == url
        )
    )
    return {profile: token for profile, token in rows}
