"""Last-known names of a tenant's people and channels, as their platform gave them.

A person's name is only stored while they have a platform principal in that
tenant: the write locks their principal row, and a privacy purge deletes the
name after the principal, so a write racing the purge either lands first and is
deleted with it or finds no principal and stores nothing. Someone with no
principal (no account here, or one erased) therefore never has a stored name,
which keeps `/privacy`'s "no data on file" true.

No try/except: exceptions propagate to the caller, which for a name is the
best-effort recorder in `daimon.core.platform_names`. Callers own the
transaction; every write ends with `await session.flush()`.
"""

from __future__ import annotations

import dataclasses
import uuid
from collections.abc import Collection, Mapping
from datetime import UTC, datetime
from typing import Any, Literal, cast

from daimon.core._models import (
    PlatformChannelName,
    PlatformPrincipal,
    PlatformUserName,
    WorkspaceMember,
)
from daimon.core.ids import AccountId, PlatformKey, TenantId
from daimon.core.stores.domain import ChannelNameRow
from sqlalchemy import CursorResult, delete, func, or_, select, update
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession


@dataclasses.dataclass(frozen=True)
class KnownName:
    """What a platform calls a person: a display name, a handle, or both."""

    display_name: str | None = None
    handle: str | None = None

    @property
    def label(self) -> str | None:
        """The display name, else the handle; None when neither is known."""
        return self.display_name or self.handle


def _clean(value: object) -> str | None:
    """One line of text, or None for a blank name or anything that is not text."""
    text = " ".join(value.split()) if isinstance(value, str) else ""
    return text or None


async def upsert_user_names(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    platform: str,
    names: Mapping[str, KnownName],
) -> frozenset[str]:
    """Store the name of each person who has a principal here; return whose were stored.

    A part not given (None) keeps the stored one. Blank names are dropped, a
    person with neither part is skipped, and so is anyone without a principal
    in this tenant on this platform (see the module docstring).
    """
    wanted = sorted(user_id for user_id in names if user_id)
    if not wanted:
        return frozenset()
    known = set(
        await session.scalars(
            select(PlatformPrincipal.external_id)
            .where(
                PlatformPrincipal.tenant_id == tenant_id,
                PlatformPrincipal.platform == platform,
                PlatformPrincipal.external_id.in_(wanted),
            )
            .with_for_update(read=True)
        )
    )
    now = datetime.now(UTC)
    values: list[dict[str, object]] = []
    for user_id in wanted:
        name = names[user_id]
        display, handle = _clean(name.display_name), _clean(name.handle)
        if user_id in known and (display is not None or handle is not None):
            values.append(
                {
                    "tenant_id": tenant_id,
                    "platform": platform,
                    "platform_user_id": user_id,
                    "display_name": display,
                    "handle": handle,
                    "updated_at": now,
                }
            )
    if not values:
        return frozenset()
    stmt = pg_insert(PlatformUserName).values(values)
    stmt = stmt.on_conflict_do_update(
        index_elements=[
            PlatformUserName.tenant_id,
            PlatformUserName.platform,
            PlatformUserName.platform_user_id,
        ],
        set_={
            "display_name": func.coalesce(
                stmt.excluded.display_name, PlatformUserName.display_name
            ),
            "handle": func.coalesce(stmt.excluded.handle, PlatformUserName.handle),
            "updated_at": now,
        },
    )
    await session.execute(stmt)
    await session.flush()
    return frozenset(str(value["platform_user_id"]) for value in values)


async def get_user_names(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    platform: str,
    user_ids: Collection[str],
) -> dict[str, KnownName]:
    """The stored name of each of ``user_ids`` that has one."""
    if not user_ids:
        return {}
    rows = await session.execute(
        select(
            PlatformUserName.platform_user_id,
            PlatformUserName.display_name,
            PlatformUserName.handle,
        ).where(
            PlatformUserName.tenant_id == tenant_id,
            PlatformUserName.platform == platform,
            PlatformUserName.platform_user_id.in_(list(user_ids)),
        )
    )
    return {user_id: KnownName(display, handle) for user_id, display, handle in rows.all()}


async def search_user_names(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    platform: str,
    query: str,
    members_only: bool = False,
    limit: int,
) -> dict[str, KnownName]:
    """Up to `limit` people whose stored display name or handle contains `query`, ignoring
    case, by id; ordered by label so a page of them is stable.

    `members_only` keeps those the workspace's member list has: pass it only when that
    list was loaded in full, or it would hide people the platform never listed.
    """
    stmt = select(
        PlatformUserName.platform_user_id, PlatformUserName.display_name, PlatformUserName.handle
    ).where(
        PlatformUserName.tenant_id == tenant_id,
        PlatformUserName.platform == platform,
        or_(
            PlatformUserName.display_name.icontains(query, autoescape=True),
            PlatformUserName.handle.icontains(query, autoescape=True),
        ),
    )
    if members_only:
        stmt = stmt.where(
            select(WorkspaceMember.platform_user_id)
            .where(
                WorkspaceMember.tenant_id == tenant_id,
                WorkspaceMember.platform_user_id == PlatformUserName.platform_user_id,
            )
            .exists()
        )
    stmt = stmt.order_by(
        func.lower(func.coalesce(PlatformUserName.display_name, PlatformUserName.handle)),
        PlatformUserName.platform_user_id,
    ).limit(limit)
    rows = await session.execute(stmt)
    return {user_id: KnownName(display, handle) for user_id, display, handle in rows.all()}


@dataclasses.dataclass(frozen=True)
class Unresolved:
    """A name that names nobody here: a username `never_seen`, a username `several_people`
    hold (each in `holders`, by platform id and the handle they were seen with), or a person
    seen with `no_account` in the workspace."""

    name: str
    why: Literal["never_seen", "several_people", "no_account"]
    holders: tuple[tuple[PlatformKey, str], ...] = ()


def unresolved_sentence(found: Unresolved) -> str:
    """Why a written name names nobody here, in one sentence an operator can act on."""
    match found.why:
        case "never_seen":
            return f"No one here has been seen with the username {found.name}."
        case "several_people":
            each = ", ".join(f"{key.key()} ({handle})" for key, handle in found.holders)
            return (
                f"{len(found.holders)} people here have been seen with the username "
                f"{found.name}: {each}; write the one you mean as their platform id."
            )
        case "no_account":
            return f"{found.name} has no account here."


@dataclasses.dataclass(frozen=True)
class FoundPerson:
    """The person a written name means: their account, their platform's own id for them and
    the name they were last seen with (display text only)."""

    account_id: AccountId
    platform_id: PlatformKey
    name: str | None


async def find_person(
    session: AsyncSession, tenant_id: TenantId, name: str
) -> FoundPerson | Unresolved:
    """Who `name` means in the workspace, read fresh.

    A name with a ':' is a platform id (`discord:<user id>`; a Discord username never holds a
    colon) and is that person's account here. Any other name is a username: the handle a
    platform last gave someone, matched without regard to case, which can change and be
    reused, so it resolves only while exactly one person here holds it, in any case; when
    several do, every one is named and none is taken. A malformed platform
    id raises `InvalidId`. Reads `platform_user_names` and `platform_principals`, nothing else.
    """
    if ":" in name:
        key = PlatformKey.parse(name, kind="person")
        account = await session.scalar(
            select(PlatformPrincipal.account_id).where(
                PlatformPrincipal.tenant_id == tenant_id,
                PlatformPrincipal.platform == key.platform,
                PlatformPrincipal.external_id == key.external_id,
            )
        )
        if account is None:
            return Unresolved(name, "no_account")
        known = await get_user_names(
            session, tenant_id=tenant_id, platform=key.platform, user_ids=[key.external_id]
        )
        label = known.get(key.external_id, KnownName())
        return FoundPerson(AccountId(account), key, label.handle or label.display_name)
    rows = (
        await session.execute(
            select(
                PlatformUserName.platform,
                PlatformUserName.platform_user_id,
                PlatformUserName.handle,
                PlatformPrincipal.account_id,
            )
            .outerjoin(
                PlatformPrincipal,
                (PlatformPrincipal.tenant_id == PlatformUserName.tenant_id)
                & (PlatformPrincipal.platform == PlatformUserName.platform)
                & (PlatformPrincipal.external_id == PlatformUserName.platform_user_id),
            )
            .where(
                PlatformUserName.tenant_id == tenant_id,
                func.lower(PlatformUserName.handle) == name.lower(),
            )
            .order_by(PlatformUserName.platform, PlatformUserName.platform_user_id)
        )
    ).all()
    if not rows:
        return Unresolved(name, "never_seen")
    if len(rows) > 1:
        holders = tuple(
            (PlatformKey.parse(f"{p}:{u}", kind="person"), h or "") for p, u, h, _ in rows
        )
        return Unresolved(name, "several_people", holders)
    platform, user_id, handle, account = rows[0]
    if account is None:
        return Unresolved(name, "no_account")
    return FoundPerson(
        AccountId(account), PlatformKey.parse(f"{platform}:{user_id}", kind="person"), handle
    )


async def resolve_person(
    session: AsyncSession, tenant_id: TenantId, name: str
) -> AccountId | Unresolved:
    """The account `name` (a username or a platform id) means in the workspace, read fresh;
    see `find_person`."""
    found = await find_person(session, tenant_id, name)
    return found if isinstance(found, Unresolved) else found.account_id


async def delete_user_names_for_platform_user(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    platform: str,
    platform_user_id: str,
) -> int:
    """Forget one person's stored name in one tenant. Idempotent."""
    result = await session.execute(
        delete(PlatformUserName).where(
            PlatformUserName.tenant_id == tenant_id,
            PlatformUserName.platform == platform,
            PlatformUserName.platform_user_id == platform_user_id,
        )
    )
    await session.flush()
    return cast(CursorResult[Any], result).rowcount


async def count_user_names_for_platform_user(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    platform: str,
    platform_user_id: str,
) -> int:
    """How many rows `delete_user_names_for_platform_user` would delete (0 or 1)."""
    stmt = (
        select(func.count())
        .select_from(PlatformUserName)
        .where(
            PlatformUserName.tenant_id == tenant_id,
            PlatformUserName.platform == platform,
            PlatformUserName.platform_user_id == platform_user_id,
        )
    )
    return int((await session.execute(stmt)).scalar_one())


@dataclasses.dataclass(frozen=True)
class ChannelSighting:
    """What an adapter knows of a channel it saw: its name and, where it has them, its
    kind and its parent (a Discord category or a Teams team)."""

    name: str
    kind: str | None = None
    parent_id: str | None = None
    parent_name: str | None = None
    archived: bool | None = None
    """As the platform reports it; None when the sighting can't tell."""

    @property
    def label(self) -> str | None:
        return _clean(self.name)


async def upsert_channel_names(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    platform: str,
    names: Mapping[str, str | ChannelSighting],
) -> None:
    """Store each channel's name and when it was seen.

    A part a sighting lacks (kind, parent) keeps the stored one. A sighting with no name
    stores nothing new: it only fills in the parent of a channel already stored.
    """
    now = datetime.now(UTC)
    values: list[dict[str, object]] = []
    for channel_id, given in sorted(names.items()):
        sighting = given if isinstance(given, ChannelSighting) else ChannelSighting(given)
        clean = sighting.label
        if not channel_id:
            continue
        if clean is None:
            await _fill_parent(session, tenant_id, platform, channel_id, sighting)
            continue
        values.append(
            {
                "tenant_id": tenant_id,
                "platform": platform,
                "channel_id": channel_id,
                "name": clean,
                "kind": _clean(sighting.kind),
                "parent_id": _clean(sighting.parent_id),
                "parent_name": _clean(sighting.parent_name),
                "archived": sighting.archived,
                "updated_at": now,
                "last_seen_at": now,
            }
        )
    if not values:
        return
    stmt = pg_insert(PlatformChannelName).values(values)
    stmt = stmt.on_conflict_do_update(
        index_elements=[
            PlatformChannelName.tenant_id,
            PlatformChannelName.platform,
            PlatformChannelName.channel_id,
        ],
        set_={
            "name": stmt.excluded.name,
            "updated_at": now,
            "last_seen_at": now,
            # A platform that names a channel still has it.
            "status": "named",
            **{
                column: func.coalesce(
                    getattr(stmt.excluded, column), getattr(PlatformChannelName, column)
                )
                for column in ("kind", "parent_id", "parent_name", "archived")
            },
        },
    )
    await session.execute(stmt)
    await session.flush()


async def _fill_parent(
    session: AsyncSession,
    tenant_id: uuid.UUID,
    platform: str,
    channel_id: str,
    sighting: ChannelSighting,
) -> None:
    """Give a stored channel the kind and parent a nameless sighting carries, leaving its
    name and status as they are. A channel not stored is not created."""
    kind = _clean(sighting.kind)
    parent_id, parent_name = _clean(sighting.parent_id), _clean(sighting.parent_name)
    if parent_id is None and parent_name is None:
        return
    await session.execute(
        update(PlatformChannelName)
        .where(
            PlatformChannelName.tenant_id == tenant_id,
            PlatformChannelName.platform == platform,
            PlatformChannelName.channel_id == channel_id,
        )
        .values(
            kind=func.coalesce(kind, PlatformChannelName.kind),
            parent_id=func.coalesce(parent_id, PlatformChannelName.parent_id),
            parent_name=func.coalesce(parent_name, PlatformChannelName.parent_name),
        )
    )
    await session.flush()


async def mark_channel_status(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    platform: str,
    statuses: Mapping[str, Literal["gone", "direct"]],
) -> None:
    """Record that the platform no longer has these channels, or that they are direct messages.

    A channel not stored yet gets a row with an empty name; a stored one keeps its name.
    """
    now = datetime.now(UTC)
    values = [
        {
            "tenant_id": tenant_id,
            "platform": platform,
            "channel_id": channel_id,
            "name": "",
            "status": status,
            "updated_at": now,
        }
        for channel_id, status in sorted(statuses.items())
        if channel_id
    ]
    if not values:
        return
    stmt = pg_insert(PlatformChannelName).values(values)
    stmt = stmt.on_conflict_do_update(
        index_elements=[
            PlatformChannelName.tenant_id,
            PlatformChannelName.platform,
            PlatformChannelName.channel_id,
        ],
        set_={"status": stmt.excluded.status, "updated_at": now},
    )
    await session.execute(stmt)
    await session.flush()


async def list_channel_names(
    session: AsyncSession, *, tenant_id: uuid.UUID, platform: str, unnamed: bool = False
) -> list[ChannelNameRow]:
    """Every channel of the tenant on `platform` that an adapter has named.

    `unnamed` also returns the rows that hold only a status (a gone or direct channel).
    """
    stmt = select(PlatformChannelName).where(
        PlatformChannelName.tenant_id == tenant_id, PlatformChannelName.platform == platform
    )
    if not unnamed:
        stmt = stmt.where(PlatformChannelName.name != "")
    rows = await session.scalars(stmt)
    return [ChannelNameRow.model_validate(row) for row in rows]


async def get_channel_row(
    session: AsyncSession, *, tenant_id: uuid.UUID, platform: str, channel_id: str
) -> ChannelNameRow | None:
    """What was last recorded of one channel, or None; one indexed read."""
    stmt = select(PlatformChannelName).where(
        PlatformChannelName.tenant_id == tenant_id,
        PlatformChannelName.platform == platform,
        PlatformChannelName.channel_id == channel_id,
    )
    row = await session.scalar(stmt)
    return None if row is None else ChannelNameRow.model_validate(row)


async def get_channel_statuses(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    platform: str,
    channel_ids: Collection[str],
) -> dict[str, str]:
    """The recorded status (`gone` or `direct`) of each of ``channel_ids`` that has one."""
    if not channel_ids:
        return {}
    rows = await session.execute(
        select(PlatformChannelName.channel_id, PlatformChannelName.status).where(
            PlatformChannelName.tenant_id == tenant_id,
            PlatformChannelName.platform == platform,
            PlatformChannelName.channel_id.in_(list(channel_ids)),
            PlatformChannelName.status.in_(("gone", "direct")),
        )
    )
    return {channel_id: status for channel_id, status in rows.all()}


async def get_channel_names(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    platform: str,
    channel_ids: Collection[str],
) -> dict[str, str]:
    """The stored name of each of ``channel_ids`` that has one."""
    if not channel_ids:
        return {}
    rows = await session.execute(
        select(PlatformChannelName.channel_id, PlatformChannelName.name).where(
            PlatformChannelName.tenant_id == tenant_id,
            PlatformChannelName.platform == platform,
            PlatformChannelName.channel_id.in_(list(channel_ids)),
            PlatformChannelName.name != "",
        )
    )
    return {channel_id: name for channel_id, name in rows.all()}


async def get_channel_name_any_platform(
    session: AsyncSession, *, tenant_id: uuid.UUID, channel_id: str
) -> str | None:
    """The stored name of one channel on whichever platform the tenant named it, or None."""
    return await session.scalar(
        select(PlatformChannelName.name)
        .where(
            PlatformChannelName.tenant_id == tenant_id,
            PlatformChannelName.channel_id == channel_id,
            PlatformChannelName.name != "",
        )
        .limit(1)
    )
