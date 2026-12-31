"""Tenant and location scoped setup conversations, shared by their participants."""

from __future__ import annotations

import json
import uuid
from collections.abc import Collection
from datetime import datetime
from typing import Literal, cast

from daimon.core._models import ThreadAgentBinding
from daimon.core.continuity.handoff import HandoffRefusedInSetupThread
from daimon.core.session_compat import work_may_enter
from daimon.core.stores.direct_messages import DM_SCOPE_PREFIX
from daimon.core.stores.domain import ThreadAgentBindingRow
from sqlalchemy import func, or_, select, update
from sqlalchemy.ext.asyncio import AsyncSession


def answers_here(binding: ThreadAgentBindingRow | None, thread_id: str) -> bool:
    """Whether a stored thread binding still chooses its answering agent.

    Room hand-offs and owner records are historical. A private hand-off still
    owns its private conversation; setup and web bindings retain their purpose.
    """
    if binding is None:
        return False
    if binding.kind in ("setup", "web"):
        return True
    if binding.kind == "handoff":
        from daimon.core.session_seal import is_private_conversation

        return is_private_conversation(thread_id)
    return False


async def create_binding(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    platform: str,
    parent_channel_id: str,
    thread_id: str,
    responder_ma_agent_id: str,
    responder_name: str,
    configuration_target_ma_agent_id: str | None = None,
    configuration_target_name: str | None = None,
    creator_account_id: uuid.UUID | None = None,
    kind: Literal["setup", "handoff", "owner", "web"] = "setup",
) -> ThreadAgentBindingRow:
    """Bind a thread to a responder.

    `kind` says why the binding exists: `'setup'` is a setup conversation,
    `'handoff'` records that a task in an ordinary thread was handed to a
    different agent. They share the table because both answer the same
    question — who replies in this thread — but only setup bindings are
    setup conversations, which is why `list_active_bindings` filters on it.
    """
    binding = ThreadAgentBinding(
        tenant_id=tenant_id,
        platform=platform,
        parent_channel_id=parent_channel_id,
        thread_id=thread_id,
        kind=kind,
        responder_ma_agent_id=responder_ma_agent_id,
        responder_name=responder_name,
        configuration_target_ma_agent_id=configuration_target_ma_agent_id,
        configuration_target_name=configuration_target_name,
        creator_account_id=creator_account_id,
    )
    session.add(binding)
    await session.flush()
    return ThreadAgentBindingRow.model_validate(binding)


async def get_binding(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    platform: str,
    parent_channel_id: str,
    thread_id: str,
) -> ThreadAgentBindingRow | None:
    binding = (
        await session.execute(
            select(ThreadAgentBinding).where(
                ThreadAgentBinding.tenant_id == tenant_id,
                ThreadAgentBinding.platform == platform,
                ThreadAgentBinding.parent_channel_id == parent_channel_id,
                ThreadAgentBinding.thread_id == thread_id,
            )
        )
    ).scalar_one_or_none()
    return ThreadAgentBindingRow.model_validate(binding) if binding is not None else None


async def lock_binding(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    platform: str,
    parent_channel_id: str,
    thread_id: str,
) -> ThreadAgentBindingRow | None:
    """`get_binding` under `FOR UPDATE`, held to the end of the caller's transaction.

    A thread with no binding row locks nothing; a switch that will insert
    one is serialized by the tenant policy lock it already holds.
    """
    binding = (
        await session.execute(
            select(ThreadAgentBinding)
            .where(
                ThreadAgentBinding.tenant_id == tenant_id,
                ThreadAgentBinding.platform == platform,
                ThreadAgentBinding.parent_channel_id == parent_channel_id,
                ThreadAgentBinding.thread_id == thread_id,
            )
            .with_for_update()
        )
    ).scalar_one_or_none()
    return ThreadAgentBindingRow.model_validate(binding) if binding is not None else None


async def get_binding_by_id(
    session: AsyncSession, *, id: uuid.UUID
) -> ThreadAgentBindingRow | None:
    """Read a binding the config cascade already resolved, by its row id.

    The turn pipeline carries `thread_binding_id` on the resolved config, so a
    caller that needs the binding itself (to see whether this thread's task was
    handed over) has the id and not the location the location-scoped
    `get_binding` above requires.
    """
    binding = await session.get(ThreadAgentBinding, id)
    return ThreadAgentBindingRow.model_validate(binding) if binding is not None else None


async def list_active_bindings(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    platform: str,
    parent_channel_id: str,
    limit: int = 10,
) -> list[ThreadAgentBindingRow]:
    """Live setup conversations under a channel.

    Setup only, by design: every caller of this lists setup conversations to a
    user. A handoff binding is a fact about one ordinary thread, not a setup
    conversation, and surfacing it here would misdescribe the thread.
    """
    bindings = (
        await session.execute(
            select(ThreadAgentBinding)
            .where(
                ThreadAgentBinding.tenant_id == tenant_id,
                ThreadAgentBinding.platform == platform,
                ThreadAgentBinding.parent_channel_id == parent_channel_id,
                ThreadAgentBinding.kind == "setup",
                ThreadAgentBinding.archived.is_(False),
                ThreadAgentBinding.locked.is_(False),
                ThreadAgentBinding.deleted.is_(False),
            )
            .order_by(ThreadAgentBinding.updated_at.desc(), ThreadAgentBinding.id)
            .limit(min(limit, 10))
        )
    ).scalars()
    return [ThreadAgentBindingRow.model_validate(binding) for binding in bindings]


async def list_active_setup_bindings_for_tenant(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    platform: str,
    limit: int = 10,
) -> tuple[list[ThreadAgentBindingRow], bool]:
    """Live setup conversations anywhere in one tenant, newest first.

    The tenant-wide sibling of `list_active_bindings`: same filters minus the
    channel, because a reader asking where setup is happening is asking about
    the whole install, not one channel. Setup only, for the reason
    `list_active_bindings` gives.

    Reads one row past `limit` so the second element of the return can say
    whether more live conversations exist without a second COUNT query; the
    extra row is dropped from the list.
    """
    bindings = (
        (
            await session.execute(
                select(ThreadAgentBinding)
                .where(
                    ThreadAgentBinding.tenant_id == tenant_id,
                    ThreadAgentBinding.platform == platform,
                    ThreadAgentBinding.kind == "setup",
                    ThreadAgentBinding.archived.is_(False),
                    ThreadAgentBinding.locked.is_(False),
                    ThreadAgentBinding.deleted.is_(False),
                )
                .order_by(ThreadAgentBinding.updated_at.desc(), ThreadAgentBinding.id)
                .limit(limit + 1)
            )
        )
        .scalars()
        .all()
    )
    rows = [ThreadAgentBindingRow.model_validate(binding) for binding in bindings[:limit]]
    return rows, len(bindings) > limit


async def list_bound_parent_channel_ids(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    responder_names: Collection[str],
    responder_ma_agent_id: str | None = None,
) -> list[str]:
    """Parent channels of every thread that answers as one of `responder_names`, sorted.

    A thread bound to `responder_ma_agent_id` counts under any name, so a
    rename since the binding cannot hide it.

    Archived and locked setup conversations count. Historical room hand-overs
    and deleted threads do not. DM scopes are left out; see `list_dm_bindings`.
    """
    rows = await session.execute(
        select(ThreadAgentBinding).where(
            ThreadAgentBinding.tenant_id == tenant_id,
            or_(
                ThreadAgentBinding.responder_name.in_(responder_names),
                ThreadAgentBinding.responder_ma_agent_id == responder_ma_agent_id,
            ),
            ThreadAgentBinding.deleted.is_(False),
            ThreadAgentBinding.thread_id.not_like(f"{DM_SCOPE_PREFIX}%"),
        )
    )
    return sorted(
        {
            row.parent_channel_id
            for row in rows.scalars()
            if answers_here(ThreadAgentBindingRow.model_validate(row), row.thread_id)
        }
    )


async def list_handoff_bindings(
    session: AsyncSession, *, tenant_id: uuid.UUID, platform: str, parent_channel_id: str
) -> list[ThreadAgentBindingRow]:
    """Live hand-overs under a channel: threads answered by an agent handed to them."""
    rows = (
        await session.execute(
            select(ThreadAgentBinding)
            .where(
                ThreadAgentBinding.tenant_id == tenant_id,
                ThreadAgentBinding.platform == platform,
                ThreadAgentBinding.parent_channel_id == parent_channel_id,
                ThreadAgentBinding.kind == "handoff",
                ThreadAgentBinding.archived.is_(False),
                ThreadAgentBinding.deleted.is_(False),
            )
            .order_by(ThreadAgentBinding.thread_id)
        )
    ).scalars()
    return [ThreadAgentBindingRow.model_validate(row) for row in rows]


async def list_answering_bindings(
    session: AsyncSession, *, tenant_id: uuid.UUID, platform: str
) -> list[ThreadAgentBindingRow]:
    """Every binding that still answers in one server, by parent then thread.

    Archived and locked setup conversations count. Historical room hand-overs,
    deleted bindings and DM scopes do not.
    """
    bindings = await session.execute(
        select(ThreadAgentBinding)
        .where(
            ThreadAgentBinding.tenant_id == tenant_id,
            ThreadAgentBinding.platform == platform,
            ThreadAgentBinding.deleted.is_(False),
            ThreadAgentBinding.thread_id.not_like(f"{DM_SCOPE_PREFIX}%"),
        )
        .order_by(ThreadAgentBinding.parent_channel_id, ThreadAgentBinding.thread_id)
    )
    rows = [ThreadAgentBindingRow.model_validate(binding) for binding in bindings.scalars()]
    return [row for row in rows if answers_here(row, row.thread_id)]


async def list_dm_bindings(
    session: AsyncSession, *, tenant_id: uuid.UUID
) -> list[tuple[str, str, str, str]]:
    """`(dm_channel_id, scope_id, responder_name, responder_ma_agent_id)` of every DM scope."""
    rows = await session.execute(
        select(
            ThreadAgentBinding.parent_channel_id,
            ThreadAgentBinding.thread_id,
            ThreadAgentBinding.responder_name,
            ThreadAgentBinding.responder_ma_agent_id,
        ).where(
            ThreadAgentBinding.tenant_id == tenant_id,
            ThreadAgentBinding.deleted.is_(False),
            ThreadAgentBinding.thread_id.like(f"{DM_SCOPE_PREFIX}%"),
        )
    )
    return list(rows.tuples())


async def update_target(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    platform: str,
    parent_channel_id: str,
    thread_id: str,
    configuration_target_ma_agent_id: str,
    configuration_target_name: str,
) -> ThreadAgentBindingRow | None:
    binding = (
        await session.execute(
            update(ThreadAgentBinding)
            .where(
                ThreadAgentBinding.tenant_id == tenant_id,
                ThreadAgentBinding.platform == platform,
                ThreadAgentBinding.parent_channel_id == parent_channel_id,
                ThreadAgentBinding.thread_id == thread_id,
                ThreadAgentBinding.deleted.is_(False),
            )
            .values(
                configuration_target_ma_agent_id=configuration_target_ma_agent_id,
                configuration_target_name=configuration_target_name,
                updated_at=func.now(),
            )
            .returning(ThreadAgentBinding)
        )
    ).scalar_one_or_none()
    await session.flush()
    return ThreadAgentBindingRow.model_validate(binding) if binding is not None else None


async def update_lifecycle(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    platform: str,
    parent_channel_id: str,
    thread_id: str,
    archived: bool | None = None,
    locked: bool | None = None,
    deleted: bool | None = None,
) -> None:
    values: dict[str, object] = {"updated_at": func.now()}
    for name, value in (("archived", archived), ("locked", locked), ("deleted", deleted)):
        if value is not None:
            values[name] = value
    if archived or deleted:
        values["handoff_summary"] = None  # a released binding hands nothing on
    if deleted:
        await _delete_shared_copies(
            session,
            tenant_id=tenant_id,
            platform=platform,
            parent_channel_id=parent_channel_id,
            thread_ids=[thread_id],
        )
    await session.execute(
        update(ThreadAgentBinding)
        .where(
            ThreadAgentBinding.tenant_id == tenant_id,
            ThreadAgentBinding.platform == platform,
            ThreadAgentBinding.parent_channel_id == parent_channel_id,
            ThreadAgentBinding.thread_id == thread_id,
            ThreadAgentBinding.deleted.is_(False),
        )
        .values(**values)
    )
    await session.flush()


async def _delete_shared_copies(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    platform: str,
    parent_channel_id: str,
    thread_ids: Collection[str],
) -> None:
    """A deleted thread's shared owner (no account row) keeps no catalogue copies."""
    # Imported here: `shared_threads` reaches the backend service, which reaches stores.
    from daimon.core.shared_threads import shared_owner, shared_slot
    from daimon.core.stores.neutral_catalog import delete_owner_rows

    for thread_id in thread_ids:
        owner = shared_owner(shared_slot(tenant_id, platform, parent_channel_id, thread_id))
        await delete_owner_rows(session, tenant_id=tenant_id, owner_id=owner)


async def update_channel_lifecycle(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    platform: str,
    parent_channel_id: str,
    archived: bool | None = None,
    deleted: bool | None = None,
) -> None:
    values: dict[str, object] = {"updated_at": func.now()}
    if archived is not None:
        values["archived"] = archived
    if deleted is not None:
        values["deleted"] = deleted
    if archived or deleted:
        values["handoff_summary"] = None  # a released binding hands nothing on
    if deleted:
        await _delete_shared_copies(
            session,
            tenant_id=tenant_id,
            platform=platform,
            parent_channel_id=parent_channel_id,
            thread_ids=tuple(
                await session.scalars(
                    select(ThreadAgentBinding.thread_id).where(
                        ThreadAgentBinding.tenant_id == tenant_id,
                        ThreadAgentBinding.platform == platform,
                        ThreadAgentBinding.parent_channel_id == parent_channel_id,
                        ThreadAgentBinding.deleted.is_(False),
                    )
                )
            ),
        )
    await session.execute(
        update(ThreadAgentBinding)
        .where(
            ThreadAgentBinding.tenant_id == tenant_id,
            ThreadAgentBinding.platform == platform,
            ThreadAgentBinding.parent_channel_id == parent_channel_id,
            ThreadAgentBinding.deleted.is_(False),
        )
        .values(**values)
    )
    await session.flush()


async def upsert_responder_binding(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    platform: str,
    parent_channel_id: str,
    thread_id: str,
    responder_ma_agent_id: str,
    responder_name: str,
    created_by_account_id: uuid.UUID | None,
    now: datetime,
    kind: Literal["handoff", "owner"] = "handoff",
) -> ThreadAgentBindingRow:
    """Record that this thread's task was handed to `responder_ma_agent_id`.

    `kind='owner'` is a hand-off to the caller's own private agent: it answers only
    `created_by_account_id` (`scoped_config_read.resolve`).

    The location row is taken `FOR UPDATE` first, so two handoffs racing in one
    thread serialize instead of colliding on the unique location constraint,
    and a setup conversation opened in between is still seen. Over a
    `kind='setup'` row this raises `HandoffRefusedInSetupThread`: a setup
    conversation has to answer as the built-in Daimon, and overwriting its
    responder would break the admission path that asserts exactly that.

    Handing a task on again just rewrites the existing handoff row, and clears
    its configuration target -- a target belongs to a setup conversation, and a
    stale one here would tell the next turn to configure an agent nobody chose.
    """
    existing = (
        await session.execute(
            select(ThreadAgentBinding)
            .where(
                ThreadAgentBinding.tenant_id == tenant_id,
                ThreadAgentBinding.platform == platform,
                ThreadAgentBinding.parent_channel_id == parent_channel_id,
                ThreadAgentBinding.thread_id == thread_id,
            )
            .with_for_update()
        )
    ).scalar_one_or_none()
    if existing is not None and existing.kind == "setup":
        raise HandoffRefusedInSetupThread(
            "This is a setup conversation; it always answers as Daimon."
        )
    if existing is None:
        return await create_binding(
            session,
            tenant_id=tenant_id,
            platform=platform,
            parent_channel_id=parent_channel_id,
            thread_id=thread_id,
            responder_ma_agent_id=responder_ma_agent_id,
            responder_name=responder_name,
            creator_account_id=created_by_account_id,
            kind=kind,
        )
    updated = (
        await session.execute(
            update(ThreadAgentBinding)
            .where(ThreadAgentBinding.id == existing.id)
            .values(
                responder_ma_agent_id=responder_ma_agent_id,
                responder_name=responder_name,
                kind=kind,
                # An owner binding answers only its owner, so it names them.
                **({"creator_account_id": created_by_account_id} if kind == "owner" else {}),
                configuration_target_ma_agent_id=None,
                configuration_target_name=None,
                # A summary belongs to the hand-off that wrote it, never a later one.
                handoff_summary=None,
                deleted=False,
                updated_at=now,
            )
            .returning(ThreadAgentBinding)
        )
    ).scalar_one()
    await session.flush()
    return ThreadAgentBindingRow.model_validate(updated)


async def set_handoff_summary(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    platform: str,
    parent_channel_id: str,
    thread_id: str,
    responder_ma_agent_id: str,
    account_id: uuid.UUID,
    from_name: str,
    summary: str,
    space_binding: str | None = None,
) -> None:
    """Leave `summary` for `responder_ma_agent_id`'s first turn with `account_id` here.

    Written in the hand-off's own transaction, onto the row it just bound, so
    it can never land on another responder's binding; and it is the handing
    person's conversation, so only their turn takes it.
    """
    await session.execute(
        update(ThreadAgentBinding)
        .where(
            ThreadAgentBinding.tenant_id == tenant_id,
            ThreadAgentBinding.platform == platform,
            ThreadAgentBinding.parent_channel_id == parent_channel_id,
            ThreadAgentBinding.thread_id == thread_id,
            ThreadAgentBinding.responder_ma_agent_id == responder_ma_agent_id,
            ThreadAgentBinding.deleted.is_(False),
            # An archived conversation is over: nothing is left for it, nor put back.
            ThreadAgentBinding.archived.is_(False),
        )
        .values(
            handoff_summary=json.dumps(
                {
                    "from": from_name,
                    "summary": summary,
                    "account": str(account_id),
                    **({"space_binding": space_binding} if space_binding is not None else {}),
                }
            )
        )
    )
    await session.flush()


async def take_handoff_summary(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    platform: str,
    parent_channel_id: str,
    thread_id: str,
    responder_ma_agent_id: str,
    account_id: uuid.UUID,
    space_binding: str | None = None,
    omitted: list[str] | None = None,
) -> tuple[str, str, str | None] | None:
    """(from, summary, recorded Space) waiting here, cleared as read.

    Another participant's turn in the same thread leaves it waiting. The row is
    locked first, so two first turns racing take it once between them.
    """
    row = (
        await session.execute(
            select(ThreadAgentBinding)
            .where(
                ThreadAgentBinding.tenant_id == tenant_id,
                ThreadAgentBinding.platform == platform,
                ThreadAgentBinding.parent_channel_id == parent_channel_id,
                ThreadAgentBinding.thread_id == thread_id,
                ThreadAgentBinding.responder_ma_agent_id == responder_ma_agent_id,
                ThreadAgentBinding.deleted.is_(False),
                ThreadAgentBinding.handoff_summary.is_not(None),
            )
            .with_for_update()
        )
    ).scalar_one_or_none()
    if row is None or row.handoff_summary is None:
        return None
    try:
        data = json.loads(row.handoff_summary)
    except ValueError:
        data = None
    record = cast("dict[str, object]", data) if isinstance(data, dict) else {}
    if record and record.get("account") != str(account_id):
        return None  # someone else's conversation: theirs to take
    row.handoff_summary = None
    await session.flush()
    recorded = record.get("space_binding")
    recorded_space = recorded if isinstance(recorded, str) else None
    if not work_may_enter(recorded_space, space_binding):
        if omitted is not None:
            omitted.append("hand-off summary")
        return None
    origin, summary = record.get("from"), record.get("summary")
    if not isinstance(origin, str) or not isinstance(summary, str) or not summary:
        return None
    return origin, summary, recorded_space
