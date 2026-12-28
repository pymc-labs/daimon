"""Async store for the model a conversation's people chose (`thread_model_settings`),
and each agent's consent to run it on another provider (`thread_model_consents`).

Callers own the transaction; every write ends with `await session.flush()`.
No try/except -- exceptions propagate to the adapter boundary.
"""

from __future__ import annotations

import uuid
from collections.abc import Sequence

from daimon.core._models import ThreadModelConsent, ThreadModelSetting
from daimon.core.stores.domain import AgentBackendRevision
from mux.contracts.config import DEFAULT_BACKEND
from mux.contracts.ids import ModelRef, Provider
from pydantic import TypeAdapter
from sqlalchemy import delete, func, select, update
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession


async def get_thread_model(
    session: AsyncSession, *, tenant_id: uuid.UUID, platform: str, thread_id: str
) -> str | None:
    """The model id chosen for this conversation, or None for the agent's own."""
    return await session.scalar(
        select(ThreadModelSetting.model).where(
            ThreadModelSetting.tenant_id == tenant_id,
            ThreadModelSetting.platform == platform,
            ThreadModelSetting.thread_id == thread_id,
        )
    )


_PROVIDER: TypeAdapter[Provider] = TypeAdapter(Provider)


async def get_thread_choice(
    session: AsyncSession, *, tenant_id: uuid.UUID, platform: str, thread_id: str
) -> ModelRef | None:
    """The model chosen for this conversation with its provider; a legacy row is Claude's."""
    row = (
        await session.execute(
            select(ThreadModelSetting.model, ThreadModelSetting.provider).where(
                ThreadModelSetting.tenant_id == tenant_id,
                ThreadModelSetting.platform == platform,
                ThreadModelSetting.thread_id == thread_id,
            )
        )
    ).one_or_none()
    if row is None or row.model is None:
        return None
    provider = _PROVIDER.validate_python(row.provider or DEFAULT_BACKEND)
    return ModelRef(provider=provider, id=row.model)


async def get_thread_choices(
    session: AsyncSession, *, tenant_id: uuid.UUID, platform: str, thread_ids: Sequence[str]
) -> dict[str, ModelRef]:
    """`get_thread_choice` for many conversations in one read; one with no pick is absent."""
    if not thread_ids:
        return {}
    rows = await session.execute(
        select(
            ThreadModelSetting.thread_id, ThreadModelSetting.model, ThreadModelSetting.provider
        ).where(
            ThreadModelSetting.tenant_id == tenant_id,
            ThreadModelSetting.platform == platform,
            ThreadModelSetting.thread_id.in_(list(thread_ids)),
            ThreadModelSetting.model.is_not(None),
        )
    )
    return {
        row.thread_id: ModelRef(
            provider=_PROVIDER.validate_python(row.provider or DEFAULT_BACKEND), id=row.model
        )
        for row in rows
    }


async def get_thread_effort(
    session: AsyncSession, *, tenant_id: uuid.UUID, platform: str, thread_id: str
) -> str | None:
    """The effort chosen for this conversation, or None for the agent's own."""
    return await session.scalar(
        select(ThreadModelSetting.effort).where(
            ThreadModelSetting.tenant_id == tenant_id,
            ThreadModelSetting.platform == platform,
            ThreadModelSetting.thread_id == thread_id,
        )
    )


async def get_thread_model_agent(
    session: AsyncSession, *, tenant_id: uuid.UUID, platform: str, thread_id: str
) -> uuid.UUID | None:
    """The agent for whom the explicit choice was made; old rows have none."""
    return await session.scalar(
        select(ThreadModelSetting.agent_id).where(
            ThreadModelSetting.tenant_id == tenant_id,
            ThreadModelSetting.platform == platform,
            ThreadModelSetting.thread_id == thread_id,
        )
    )


async def set_thread_model(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    platform: str,
    thread_id: str,
    model: str | None = None,
    provider: Provider | None = None,
    agent_id: uuid.UUID | None = None,
    effort: str | None = None,
    reset_effort: bool = False,
) -> None:
    """Choose `model` and/or `effort`; what is not given stays as it was.

    `provider` None (or Claude's) keeps the legacy Claude-only row. `reset_effort`
    returns the effort to the agent's own.
    """
    stored = None if provider in (None, DEFAULT_BACKEND) else provider
    chosen_effort = None if reset_effort else effort
    changes: dict[str, object] = {"updated_at": func.now()}
    if model is not None:
        changes |= {"model": model, "provider": stored}
    if model is not None and agent_id is not None:
        changes["agent_id"] = agent_id
    if reset_effort or effort is not None:
        changes["effort"] = chosen_effort
    stmt = (
        pg_insert(ThreadModelSetting)
        .values(
            tenant_id=tenant_id,
            platform=platform,
            thread_id=thread_id,
            model=model,
            provider=stored if model is not None else None,
            agent_id=agent_id,
            effort=chosen_effort,
            updated_at=func.now(),
        )
        .on_conflict_do_update(constraint="pk_thread_model_settings", set_=changes)
    )
    await session.execute(stmt)
    # A row with neither a model nor an effort says nothing the absent row does not.
    await session.execute(
        delete(ThreadModelSetting).where(
            ThreadModelSetting.tenant_id == tenant_id,
            ThreadModelSetting.platform == platform,
            ThreadModelSetting.thread_id == thread_id,
            ThreadModelSetting.model.is_(None),
            ThreadModelSetting.effort.is_(None),
        )
    )
    await session.flush()


async def get_thread_consent(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    platform: str,
    thread_id: str,
    agent_id: uuid.UUID,
) -> AgentBackendRevision | None:
    """The agent's consent to this conversation's model, as a backend revision."""
    raw = await session.scalar(
        select(ThreadModelConsent.revision).where(
            ThreadModelConsent.tenant_id == tenant_id,
            ThreadModelConsent.platform == platform,
            ThreadModelConsent.thread_id == thread_id,
            ThreadModelConsent.agent_id == agent_id,
        )
    )
    return AgentBackendRevision.model_validate(raw) if raw is not None else None


async def named_thread_consent(
    session: AsyncSession, *, tenant_id: uuid.UUID, platform: str, thread_id: str, agent_name: str
) -> AgentBackendRevision | None:
    """The consent here of an agent named `agent_name`, as `agent_backends.current_by_name`."""
    raw = await session.scalar(
        select(ThreadModelConsent.revision)
        .where(
            ThreadModelConsent.tenant_id == tenant_id,
            ThreadModelConsent.platform == platform,
            ThreadModelConsent.thread_id == thread_id,
            ThreadModelConsent.revision["agent_name"].astext == agent_name,
        )
        .order_by(ThreadModelConsent.created_at.desc())
        .limit(1)
    )
    return AgentBackendRevision.model_validate(raw) if raw is not None else None


async def put_thread_consent(
    session: AsyncSession, *, platform: str, thread_id: str, revision: AgentBackendRevision
) -> None:
    """Record (or replace) `revision.agent_id`'s consent for this conversation."""
    body = revision.model_dump(mode="json")
    stmt = (
        pg_insert(ThreadModelConsent)
        .values(
            tenant_id=revision.tenant_id,
            platform=platform,
            thread_id=thread_id,
            agent_id=revision.agent_id,
            revision=body,
            digest=revision.digest,
        )
        .on_conflict_do_update(
            constraint="pk_thread_model_consents",
            set_={"revision": body, "digest": revision.digest, "created_at": func.now()},
        )
    )
    await session.execute(stmt)
    await session.flush()


async def clear_thread_model(
    session: AsyncSession, *, tenant_id: uuid.UUID, platform: str, thread_id: str
) -> None:
    """Back to the agent's own model; every agent's consent for it goes too."""
    await session.execute(
        delete(ThreadModelSetting).where(
            ThreadModelSetting.tenant_id == tenant_id,
            ThreadModelSetting.platform == platform,
            ThreadModelSetting.thread_id == thread_id,
        )
    )
    await session.execute(
        delete(ThreadModelConsent).where(
            ThreadModelConsent.tenant_id == tenant_id,
            ThreadModelConsent.platform == platform,
            ThreadModelConsent.thread_id == thread_id,
        )
    )
    await session.flush()


async def delete_consents_for_agent(session: AsyncSession, *, agent_id: uuid.UUID) -> None:
    """A deleted agent's thread consents: no agents table cascades them."""
    await session.execute(delete(ThreadModelConsent).where(ThreadModelConsent.agent_id == agent_id))
    await session.execute(
        update(ThreadModelSetting)
        .where(ThreadModelSetting.agent_id == agent_id)
        .values(agent_id=None)
    )
