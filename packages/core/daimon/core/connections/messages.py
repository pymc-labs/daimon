"""Who gets the private messages about connections and workflow publish requests, and how anyone
stops them.

Six kinds of message exist. Admins pick who gets the first four, and until they do nobody does;
the last two reach the person they are about. Everyone can turn any kind off for themselves: that
wins over being picked, and an admin cannot turn it back on for them. Whether a person is still here
and an admin, and the workspace's and deployment's private-message policy, are checked at each
send, so a message never goes to someone who left, was suspended or may not be messaged. Someone
picked gets what comes up from then on, nothing older. What a message is about waits in the web app
and in Daimon's list either way. The web app and the chat tools call the functions here.
"""

from __future__ import annotations

import uuid
from dataclasses import dataclass
from datetime import datetime
from typing import Final, TypeGuard, get_args

from daimon.core.config import Settings
from daimon.core.connections.model import (
    ADMIN_ONLY,
    MESSAGE_LABELS,
    Actor,
    AdminKind,
    Done,
    MessageKind,
    PersonalKind,
    Refused,
)
from daimon.core.stores import message_choices as store
from daimon.core.stores import workflow_publish_requests as publish_requests
from daimon.core.stores.workspace_members import list_chat_standings
from daimon.core.workflows import views
from daimon.core.workflows.access import may_decide_publish
from sqlalchemy.ext.asyncio import AsyncSession

Kind = MessageKind
LABELS: Final = MESSAGE_LABELS

ADMIN_KINDS: Final[tuple[AdminKind, ...]] = get_args(AdminKind)
KINDS: Final[tuple[Kind, ...]] = (*ADMIN_KINDS, *get_args(PersonalKind))

#: The button "Stop these": its action on a card, by the kind it stops.
STOPS: Final[dict[str, Kind]] = {f"stop-{kind}": kind for kind in KINDS}
STOPPED: Final = "You won't get these any more. To turn them on again, ask Daimon{web}."
NOT_AN_ADMIN: Final = (
    "That person is not an admin here, so they cannot be picked. An admin can pick another."
)
CANNOT_BE_MESSAGED: Final = (
    "{name} cannot get private messages from Daimon here. An admin can pick another."
)
CANNOT_BE_MESSAGED_YOU: Final = "You cannot get private messages from Daimon here."
TURNED_OFF: Final = "{name} turned these off, so they get nothing until they turn them on."


def is_admin_kind(kind: str) -> TypeGuard[AdminKind]:
    return kind in ADMIN_KINDS


def stopped(*, web: bool) -> str:
    """What the button "Stop these" answers, to the person who pressed it."""
    return STOPPED.format(web=" or open Messages in the web app" if web else "")


@dataclass(frozen=True, slots=True)
class Mine:
    """A kind as one person sees it: whether they get it, and whether they can choose."""

    kind: Kind
    label: str
    on: bool
    shown: bool
    """False for an admin kind they do not get as an admin picked for it: nothing to switch."""


@dataclass(frozen=True, slots=True)
class Picked:
    account_id: uuid.UUID
    name: str
    off: bool


@dataclass(frozen=True, slots=True)
class Recipient:
    """An admin to message: their account, and the chat id to message them at."""

    account_id: uuid.UUID
    user: str


@dataclass(frozen=True, slots=True)
class Row:
    kind: AdminKind
    label: str
    people: list[Picked]


@dataclass(frozen=True, slots=True)
class Overview:
    mine: list[Mine]
    who: list[Row] | None
    """Who gets each admin kind; only an admin sees it."""


async def available(session: AsyncSession, tenant_id: uuid.UUID) -> bool:
    """Whether the workspace allows Daimon's private messages at all."""
    return await views.dm_platform(session, tenant_id) is not None


async def overview(session: AsyncSession, actor: Actor) -> Overview | None:
    """What the person gets and, for an admin, who gets each admin kind. None where the
    workspace allows no private messages."""
    person = actor.person
    if not await available(session, person.tenant_id):
        return None
    own = await store.of_person(session, person.account_id)
    mine: list[Mine] = []
    for kind in KINDS:
        choice = own.get(kind)
        off = choice is not None and choice.off
        if is_admin_kind(kind):
            picked = actor.admin and choice is not None and choice.picked_at is not None
            mine.append(Mine(kind, LABELS[kind], picked and not off, picked))
        else:
            mine.append(Mine(kind, LABELS[kind], not off, True))
    if not actor.admin:
        return Overview(mine, None)
    rows: list[Row] = []
    for kind in ADMIN_KINDS:
        chosen = [
            c
            for c in await store.of_kind(session, tenant_id=person.tenant_id, kind=kind)
            if await _admin_here(session, person.tenant_id, c.account_id)
        ]
        names = await views.names_of(session, person.tenant_id, [c.account_id for c in chosen])
        rows.append(
            Row(
                kind,
                LABELS[kind],
                [Picked(c.account_id, n, c.off) for c, n in zip(chosen, names, strict=True)],
            )
        )
    return Overview(mine, rows)


async def turn(
    session: AsyncSession, settings: Settings, actor: Actor, kind: Kind, *, on: bool
) -> Done | Refused:
    """Turn a kind off or on for the person themselves. An admin turning an admin kind on also
    picks themselves, if they can be messaged; nobody else can get one."""
    person = actor.person
    pick = on and is_admin_kind(kind)
    if pick and not actor.admin:
        return Refused(ADMIN_ONLY)
    if pick and await _reachable(session, settings, person.tenant_id, person.account_id) is None:
        return Refused(CANNOT_BE_MESSAGED_YOU)
    await store.change(
        session,
        tenant_id=person.tenant_id,
        account_id=person.account_id,
        kind=kind,
        off=not on,
        picked=True if pick else None,
    )
    return Done(f"{LABELS[kind]}: {'on' if on else 'off'}.")


async def stop(
    session: AsyncSession, person_tenant: uuid.UUID, account_id: uuid.UUID, kind: Kind
) -> None:
    """The button "Stop these": that kind off, for the person who pressed it."""
    await store.change(session, tenant_id=person_tenant, account_id=account_id, kind=kind, off=True)


async def left(session: AsyncSession, tenant_id: uuid.UUID, account_id: uuid.UUID) -> bool:
    """The workspace's member list is known and no longer has them."""
    key = (tenant_id, account_id)
    standing = (await list_chat_standings(session, people=[key])).get(key)
    return standing is not None and standing.synced and not standing.member


async def _admin_here(session: AsyncSession, tenant_id: uuid.UUID, account_id: uuid.UUID) -> bool:
    return await may_decide_publish(session, tenant_id, account_id) and not await left(
        session, tenant_id, account_id
    )


async def _reachable(
    session: AsyncSession, settings: Settings, tenant_id: uuid.UUID, account_id: uuid.UUID
) -> str | None:
    """The chat id to message an admin at, where they may be one now and may be messaged."""
    if not await _admin_here(session, tenant_id, account_id):
        return None
    return await views.requester_dm(
        session, settings.direct_message_policies, tenant_id, account_id
    )


async def pick(
    session: AsyncSession, settings: Settings, actor: Actor, kind: AdminKind, account_id: uuid.UUID
) -> Done | Refused:
    """An admin picks an admin, themselves or another, to get a kind."""
    tenant_id = actor.person.tenant_id
    if not actor.admin:
        return Refused(ADMIN_ONLY)
    if not await _admin_here(session, tenant_id, account_id):
        return Refused(NOT_AN_ADMIN)
    (name,) = await views.names_of(session, tenant_id, [account_id])
    if await _reachable(session, settings, tenant_id, account_id) is None:
        return Refused(CANNOT_BE_MESSAGED.format(name=name))
    await store.change(session, tenant_id=tenant_id, account_id=account_id, kind=kind, picked=True)
    if await store.is_off(session, account_id=account_id, kind=kind):
        return Done(TURNED_OFF.format(name=name))
    return Done(f"{name} gets {LABELS[kind].lower()}.")


async def drop(
    session: AsyncSession, actor: Actor, kind: AdminKind, account_id: uuid.UUID
) -> Done | Refused:
    """An admin takes a person off a kind."""
    if not actor.admin:
        return Refused(ADMIN_ONLY)
    tenant_id = actor.person.tenant_id
    await store.change(session, tenant_id=tenant_id, account_id=account_id, kind=kind, picked=False)
    (name,) = await views.names_of(session, tenant_id, [account_id])
    return Done(f"{name} does not get {LABELS[kind].lower()}.")


async def addable(
    session: AsyncSession, actor: Actor, kind: AdminKind, *, query: str, limit: int
) -> list[tuple[uuid.UUID, str]]:
    """The admins whose name holds `query` who are not picked for `kind` yet, by name."""
    tenant_id = actor.person.tenant_id
    platform = await views.dm_platform(session, tenant_id)
    if not actor.admin or platform is None:
        return []
    taken = {c.account_id for c in await store.of_kind(session, tenant_id=tenant_id, kind=kind)}
    listed = await publish_requests.list_admin_candidates(
        session, tenant_id=tenant_id, platform=platform, exclude=None
    )
    ids = [a for a in dict.fromkeys(a for a, _ in listed) if a not in taken]
    names = await views.names_of(session, tenant_id, ids)
    needle = query.strip().lower()
    found: list[tuple[uuid.UUID, str]] = []
    for account_id, name in sorted(zip(ids, names, strict=True), key=lambda each: each[1].lower()):
        if len(found) == limit:
            break
        if needle in name.lower() and await _admin_here(session, tenant_id, account_id):
            found.append((account_id, name))
    return found


async def admins_to_tell(
    session: AsyncSession,
    settings: Settings,
    tenant_id: uuid.UUID,
    kind: AdminKind,
    *,
    raised: datetime,
    leaving: uuid.UUID | None = None,
) -> list[Recipient]:
    """The admins who get by private message what came up at `raised`: those picked for `kind` by
    then who did not turn it off, are an admin here now, and may be messaged. Nobody until an admin
    picks; `leaving` is never one (the person a request is from)."""
    told: list[Recipient] = []
    for choice in await store.of_kind(session, tenant_id=tenant_id, kind=kind):
        if choice.off or choice.picked_at is None or choice.picked_at > raised:
            continue
        if choice.account_id == leaving:
            continue
        user = await _reachable(session, settings, tenant_id, choice.account_id)
        if user is not None:
            told.append(Recipient(choice.account_id, user))
    return told


async def wants(session: AsyncSession, account_id: uuid.UUID | None, kind: PersonalKind) -> bool:
    """Whether the person it is about has not turned `kind` off."""
    return account_id is None or not await store.is_off(session, account_id=account_id, kind=kind)


__all__ = [
    "ADMIN_KINDS",
    "KINDS",
    "LABELS",
    "STOPS",
    "AdminKind",
    "Kind",
    "Mine",
    "Overview",
    "PersonalKind",
    "Picked",
    "Recipient",
    "Row",
    "addable",
    "admins_to_tell",
    "available",
    "drop",
    "is_admin_kind",
    "left",
    "overview",
    "pick",
    "stop",
    "stopped",
    "turn",
    "wants",
]
