"""Saving an agent's keys (its `.env`) where the person is, when Spaces is On.

The one home of a person's key writes by Space and of the key lists beside them. Each path
that lists, saves, replaces or removes a person's keys asks `space_reads.key_mode` first:

- "by agent" (Off, Report only): the path runs today's code, unchanged, and never calls here.
- "none" (a switch with no value): no write and no list. The path says so in the one
  wording: `space_reads.unknown_key_text` to the agent, `SWITCH_UNREAD_WHAT` and
  `SWITCH_UNREAD_STEP` where a person reads it.
- "by place": this module.

Where a key goes (`Here.target`): in a room, the room's Space; in a private place (a direct
message, the web app), the person's one Space, or the one they choose ("Who can use this
key") when they are in more than one. No choice is made for them.

Who may change keys in a Space: a workspace admin, in any Space's room they are in; anyone
else needs the path's own rule (today's, checked by the path) and to be a member of that
Space. A guest role never makes a member (`spaces.save_standing`). A key shared across
Spaces is changed by an admin only, from any place. A saved value never comes back, so
saving gives an admin no read.

A list (`listed`) shows what the place reaches, by the `.env` rule
(`space_access.resolve_env`), each key with its version. The web app's agent page lists
each of the person's Spaces' copies instead (`each_space`), so a name two of their Spaces
hold shows once per Space and each copy is changed where it lives. A replace acts only on
the version it was given, and a save with no version only adds: a key changed since it was
listed is never overwritten, and a name a Space already holds is never replaced unseen.

`tests/test_key_saves.py` finds every writer and list of an agent's keys in the code and
fails on one that neither asks the switch, waits with a reason, nor keeps its key by agent.
"""

from __future__ import annotations

import uuid
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass
from datetime import datetime
from typing import TYPE_CHECKING, Final, Literal

import structlog
from daimon.core import space_access
from daimon.core.env_file import env_alias_shadowed
from daimon.core.spaces import UNREADABLE, WORKSPACE, Audience, SaveStanding
from daimon.core.stores import agent_files
from daimon.core.stores.domain import AgentFileRow
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

if TYPE_CHECKING:
    from daimon.core.call_place import CallPlace

log = structlog.get_logger(__name__)

RefusalKind = Literal["forbidden", "choose", "stale"]

#: What a list says of a key only an admin may change.
SHARED_NOTE: Final = "Shared with every Space. Only an admin can change it."


class KeySaveRefused(Exception):
    """A key change refused by Space, as one line of what happened and one of what to do."""

    def __init__(self, what: str, step: str, *, kind: RefusalKind = "forbidden") -> None:
        super().__init__(f"{what} {step}")
        self.what, self.step, self.kind = what, step, kind


def _stale(key: str) -> KeySaveRefused:
    return KeySaveRefused(f"{key} changed meanwhile.", "Reload and try again.", kind="stale")


def _shared(key: str) -> KeySaveRefused:
    return KeySaveRefused(f"{key} is shared with every Space.", "Only an admin can change it.")


def _exists(key: str, where: str) -> KeySaveRefused:
    return KeySaveRefused(
        f"{key} is already saved for {where}.", "To change it, replace it from the list."
    )


def _in_several(key: str) -> KeySaveRefused:
    return KeySaveRefused(
        f"{key} is saved in more than one of your Spaces, so Daimon can't tell which one.",
        "Remove it from a room of the Space that holds it.",
    )


@dataclass(frozen=True)
class Choice:
    """A Space a key saved here can go into, named by its effect."""

    space_id: uuid.UUID
    label: str


@dataclass(frozen=True)
class Listed:
    """A key a list shows, never its value: its version, and whether this person may
    replace or remove it here, with why not in one line."""

    key: str
    updated_at: datetime
    version: str
    space_id: uuid.UUID
    changeable: bool
    note: str | None = None


@dataclass(frozen=True)
class Here:
    """Where a person is, for their keys, with Spaces On."""

    tenant_id: uuid.UUID
    admin: bool
    in_room: bool
    place: space_access.Place
    """The place, with the Spaces this person may change keys in as its standing."""
    spaces: space_access.Spaces
    order: tuple[uuid.UUID, ...]
    """Those Spaces, first one first: what a list shows and a key may be saved into."""
    kept_apart: bool
    room_space: uuid.UUID | None
    """In a room: its Space, whoever asks; None outside every Space."""
    names: Mapping[uuid.UUID, str]
    why: str
    decided: bool = True
    """Daimon proved the place and made its Spaces decision."""

    def label(self, space: uuid.UUID) -> str:
        name = self.names.get(space)
        return f"People in {name}" if name else "Everyone on the team"

    @property
    def choices(self) -> tuple[Choice, ...]:
        """Where a key saved here can go: a room's Space, or each of the person's own."""
        if self.in_room:
            room = self.room_space
            return (Choice(room, self.label(room)),) if room in self.order and room else ()
        return tuple(Choice(s, self.label(s)) for s in self.order)

    def target(self, chosen: uuid.UUID | None) -> uuid.UUID:
        """The Space a key saved here goes into: the room's, or the person's one Space, or
        the one they chose of theirs. Refused when there is none, the person is not a member
        of the room's Space (and not an admin), or they are in several and chose none."""
        if not self.decided:
            raise KeySaveRefused(
                "Daimon couldn't tell where you are, so it saved nothing.",
                "Try again in a moment, from a room of the Space that needs the key.",
            )
        if self.in_room:
            if self.room_space is None:
                raise KeySaveRefused(
                    "This room isn't in a Space, so a key saved here would reach nobody.",
                    "Save it in a room of the Space that needs it, or ask an admin.",
                )
            if self.room_space not in self.order:
                name = self.names.get(self.room_space, "this room's Space")
                raise KeySaveRefused(
                    f"Only people in {name} can change keys here.",
                    f"Ask someone in {name}, or an admin.",
                )
            return self.room_space
        if not self.order:
            raise KeySaveRefused(
                "You aren't in a Space, so a key you save would reach nobody.",
                "Ask an admin to add you to a Space.",
            )
        if chosen is not None and chosen in self.order:
            return chosen
        if chosen is None and len(self.order) == 1:
            return self.order[0]
        raise KeySaveRefused(
            "Choose who can use this key.", "Pick one of your Spaces, then save.", kind="choose"
        )


def _place(call: CallPlace, names: tuple[str, ...], why: str) -> space_access.Place:
    kind = "space" if call.room_id is not None else "private"
    return space_access.Place.of(call, Audience(kind, names, (), (), why))


async def here_at(
    sessions: async_sessionmaker[AsyncSession], call: CallPlace, *, admin: bool
) -> Here:
    """Where `call`'s person is, for their keys (Spaces On). A place Daimon cannot prove, a
    policy it cannot read, or a decision that fails, is nowhere: nothing listed, nothing
    saved."""
    from daimon.core.place_audience import save_standing_at

    standing, decided = SaveStanding((), (), "a place Daimon cannot prove"), False
    if call.known:
        try:
            standing = await save_standing_at(sessions, call)
            decided = standing.why != UNREADABLE
        except Exception:  # named boundary: a decision that fails is nowhere
            log.warning("key_saves.decision_failed", exc_info=True)
            standing = SaveStanding((), (), "the Spaces decision failed")
    async with sessions() as session:
        found = await space_access.load_spaces(session, call.tenant_id, on=True)
    place = _place(call, standing.spaces if admin else standing.member, standing.why)
    visible = space_access.visible_spaces(place, found)
    room_space = None
    if call.room_id is not None:
        whole = space_access.visible_spaces(_place(call, standing.spaces, standing.why), found)
        room_space = whole.order[0] if whole.order else None
    names = {space: name for name, space in found.named.items() if name != WORKSPACE}
    return Here(
        tenant_id=call.tenant_id,
        admin=admin,
        in_room=call.room_id is not None,
        place=place,
        spaces=found,
        order=visible.order,
        kept_apart=visible.kept_apart,
        room_space=room_space,
        names=names,
        why=standing.why,
        decided=decided,
    )


async def _reached(
    session: AsyncSession, here: Here, *, each_space: bool = False
) -> list[agent_files.SpaceFile]:
    if not here.order:
        return []
    workspace = here.spaces.workspace
    found = await agent_files.list_space_files(
        session,
        tenant_id=here.tenant_id,
        space_ids=here.order,
        shared_from=(workspace,) if here.kept_apart and workspace is not None else (),
    )
    if not each_space:
        return space_access.resolve_env(here.place, here.spaces, found)
    rank = {space: i for i, space in enumerate(here.order)}
    return sorted(found, key=lambda f: (f.key.encode(), rank.get(f.space_id, len(rank))))


async def listed(session: AsyncSession, here: Here, *, each_space: bool = False) -> list[Listed]:
    """The keys the place reaches, by name in byte order, each with its version and whether
    this person may change it here. With `each_space`, every copy in the person's Spaces,
    a name two of them hold once per Space, first Space first."""
    return [
        Listed(f.key, f.updated_at, f.version, f.space_id, True)
        if here.admin or not f.shared_across_spaces
        else Listed(f.key, f.updated_at, f.version, f.space_id, False, SHARED_NOTE)
        for f in await _reached(session, here, each_space=each_space)
    ]


async def save(
    sessions: async_sessionmaker[AsyncSession],
    here: Here,
    *,
    key: str,
    content: str,
    set_by: uuid.UUID | None,
    space: uuid.UUID | None,
    version: str | None,
    allowed: Callable[[bool], None],
    audited: Callable[[AsyncSession], Awaitable[None]] | None = None,
) -> AgentFileRow:
    """Save `key` into the Space `here.target(space)` names. `allowed(replaces)` is the
    path's own rule, told whether this replaces a key (the same name, or one it would
    shadow); it raises to refuse. With `version`, only over that copy of the key; with
    none, only as a new name in that Space."""
    target = here.target(space)
    async with sessions() as session, session.begin():
        await agent_files.lock_space_keys(session, tenant_id=here.tenant_id, space_id=target)
        held = {
            f.key: f
            for f in await agent_files.list_space_files(
                session, tenant_id=here.tenant_id, space_ids=[target], shared_from=()
            )
        }
        was = held.get(key)
        if was is not None and was.shared_across_spaces and not here.admin:
            raise _shared(key)
        allowed(was is not None or env_alias_shadowed(key, held) is not None)
        if was is not None and version is None:
            name = here.names.get(target)
            raise _exists(key, f"people in {name}" if name else "everyone on the team")
        if version is not None and (was is None or was.version != version):
            raise _stale(key)
        row = await agent_files.put_space_file(
            session,
            tenant_id=here.tenant_id,
            space_id=target,
            key=key,
            content=content,
            set_by_account_id=set_by,
            expected_updated_at=None if was is None else was.updated_at,
        )
        if row is None:
            raise _stale(key)
        if audited is not None:
            await audited(session)
    return row


async def remove(
    sessions: async_sessionmaker[AsyncSession],
    here: Here,
    *,
    key: str,
    version: str | None,
    audited: Callable[[AsyncSession], Awaitable[None]] | None = None,
) -> bool:
    """Remove a copy of `key`; whether one was there. With `version` (a list's), exactly
    that copy, in whichever of the person's Spaces holds it; without, the copy the place's
    list shows, never one of two it hides."""
    async with sessions() as session, session.begin():
        if version is not None:
            copies = [e for e in await listed(session, here, each_space=True) if e.key == key]
            entry = next((e for e in copies if e.version == version), None)
            if entry is None:
                if copies:
                    raise _stale(key)
                return False
        else:
            entry = next((e for e in await listed(session, here) if e.key == key), None)
            if entry is None:
                held = await listed(session, here, each_space=True)
                if sum(e.key == key for e in held) > 1:
                    raise _in_several(key)
                return False
        if not entry.changeable:
            raise _shared(key)
        if not await agent_files.delete_space_file(
            session,
            tenant_id=here.tenant_id,
            space_id=entry.space_id,
            key=key,
            updated_at=entry.updated_at,
        ):
            raise _stale(key)
        if audited is not None:
            await audited(session)
    return True


__all__ = [
    "SHARED_NOTE",
    "Choice",
    "Here",
    "KeySaveRefused",
    "Listed",
    "here_at",
    "listed",
    "remove",
    "save",
]
