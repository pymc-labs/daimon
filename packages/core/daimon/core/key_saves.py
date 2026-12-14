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

import dataclasses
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
from daimon.core.stores.access_policy import lock_access_policy, policy_revision
from daimon.core.stores.domain import AgentFileRow
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

if TYPE_CHECKING:
    from daimon.core.call_place import CallPlace

log = structlog.get_logger(__name__)

RefusalKind = Literal["forbidden", "choose", "stale", "unread"]

#: What a list says of a key only an admin may change.
SHARED_NOTE: Final = "Shared with every Space. Only an admin can change it."


class KeySaveRefused(Exception):
    """A key change refused by Space, as one line of what happened and one of what to do."""

    def __init__(self, what: str, step: str, *, kind: RefusalKind = "forbidden") -> None:
        super().__init__(f"{what} {step}")
        self.what, self.step, self.kind = what, step, kind


class SwitchUnread(KeySaveRefused):
    """A key change or list held back because the Spaces switch had no value: the one
    wording a person reads for it (`turn.approvals.SWITCH_UNREAD_WHAT`)."""

    def __init__(self) -> None:
        from daimon.core.turn.approvals import SWITCH_UNREAD_STEP, SWITCH_UNREAD_WHAT

        super().__init__(SWITCH_UNREAD_WHAT, SWITCH_UNREAD_STEP, kind="unread")


def _stale(key: str) -> KeySaveRefused:
    return KeySaveRefused(f"{key} changed meanwhile.", "Reload and try again.", kind="stale")


def _shared(key: str) -> KeySaveRefused:
    return KeySaveRefused(f"{key} is shared with every Space.", "Only an admin can change it.")


def _exists(key: str, where: str, step: str) -> KeySaveRefused:
    return KeySaveRefused(f"{key} is already saved for {where}.", step)


#: What to do about a name a Space already holds, on the list that can replace it.
REPLACE_FROM_LIST: Final = "To change it, replace it from the list."


def _moved(done: str) -> KeySaveRefused:
    return KeySaveRefused(
        f"Who can use keys here changed just now, so nothing was {done}.",
        "Do it again now.",
        kind="stale",
    )


async def _current(session: AsyncSession, here: Here, done: str) -> None:
    """Takes the workspace's policy lock to the end of the transaction, then refuses when
    the policy changed since `here` was decided: a policy edit saved first is seen and
    refuses; one saved later waits for this transaction. A place with no decision reaches
    no Space, so there is nothing to check."""
    if not here.decided:
        return
    await lock_access_policy(session, tenant_id=here.tenant_id)
    if here.revision is None or await policy_revision(session, tenant_id=here.tenant_id) != (
        here.revision
    ):
        raise _moved(done)


async def _still_in(here: Here, space: uuid.UUID, done: str) -> None:
    """Under the lock `_current` took, decides the place again on the stored member facts as
    they are now (`Here.again`, the same rule) and refuses when it no longer reaches `space`,
    which it did: a person who left a Space since saves nothing there. A role change the chat
    app has not yet delivered to Daimon is not seen."""
    if here.again is None or space not in here.order:
        return
    if space not in (await here.again()).order:
        raise _moved(done)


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
    revision: int | None = None
    """The access policy revision the decision was made on: a change saved after it is
    refused (`held_in`, `remove`), never acted on with a decision made before it."""
    again: Callable[[], Awaitable[Here]] | None = dataclasses.field(
        default=None, compare=False, repr=False
    )
    """The same decision made again on the stored facts as they are now (`here_at`)."""

    def label(self, space: uuid.UUID) -> str:
        return space_label(self.names, space)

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


def space_label(names: Mapping[uuid.UUID, str], space: uuid.UUID) -> str:
    """Who a Space's keys and tool rules are for, in the one wording every page uses:
    "People in <its name>", or "Everyone on the team" for the workspace's own Space.
    `names` are the named Spaces by id (`Here.names`)."""
    name = names.get(space)
    return f"People in {name}" if name else "Everyone on the team"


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
    revision: int | None = None
    if call.known:
        try:
            standing, revision = await save_standing_at(sessions, call)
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
        revision=revision,
        again=lambda: here_at(sessions, call, admin=admin),
    )


async def form_here(
    sessions: async_sessionmaker[AsyncSession], call: CallPlace, *, admin: bool
) -> Here:
    """Where a key form's person is (`call_place.of_form`). In a room, as `here_at`.
    Privately, the Spaces they are a member of whatever their role, so the Spaces a form
    offers and the one it saves into agree; an admin still changes a key shared with every
    Space."""
    if call.room_id is not None:
        return await here_at(sessions, call, admin=admin)
    here = await here_at(sessions, call, admin=False)
    return dataclasses.replace(here, admin=True) if admin else here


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


async def asked_version(
    sessions: async_sessionmaker[AsyncSession], here: Here, key: str
) -> datetime | None:
    """For a private form whose person chooses among several Spaces: the exact version of
    the one copy of `key` among them (its change time), or None when none holds it, so the
    form replaces that copy only as it stands now, and adds where there is none
    (`replaces`). With a copy in two or more of them, one form cannot keep each copy's
    version: refused, pointing at the room of the Space that holds the one to replace."""
    async with sessions() as session:
        found = [
            f
            for f in await agent_files.list_space_files(
                session, tenant_id=here.tenant_id, space_ids=here.order, shared_from=()
            )
            if f.key == key
        ]
    if len(found) > 1:
        raise KeySaveRefused(
            f"{key} is saved in more than one of your Spaces.",
            "To replace one, ask for it in a room of the Space that holds it.",
        )
    return found[0].updated_at if found else None


def replaces(held: agent_files.SpaceFile | None, asked: datetime | None) -> bool:
    """Whether a form asked for the copy that changed at `asked` (`asked_version`, or the one
    copy's change time) replaces `held`: exactly that version. Any other copy is not the
    one asked for: a newer one, or one added since."""
    return held is not None and asked is not None and held.updated_at == asked


async def held_in(
    session: AsyncSession, here: Here, space: uuid.UUID, *, lock: bool = False
) -> dict[str, agent_files.SpaceFile]:
    """The keys `space` itself holds, by name, without their values. With `lock` (before a
    write), first refuses a decision the policy has moved past (`Here.revision`) under the
    policy lock, and a Space the person has left since (`_still_in`), then takes the
    Space's key lock; both locks are held to the end of the transaction, so every check and
    write after it sees the same keys and Spaces."""
    if lock:
        await _current(session, here, "saved")
        await _still_in(here, space, "saved")
        await agent_files.lock_space_keys(session, tenant_id=here.tenant_id, space_id=space)
    found = await agent_files.list_space_files(
        session, tenant_id=here.tenant_id, space_ids=[space], shared_from=()
    )
    return {f.key: f for f in found}


def may_change(here: Here, held: agent_files.SpaceFile | None) -> None:
    """Refuses a change to a key shared with every Space, unless an admin makes it."""
    if held is not None and held.shared_across_spaces and not here.admin:
        raise _shared(held.key)


def adds_only(
    here: Here,
    target: uuid.UUID,
    held: agent_files.SpaceFile | None,
    *,
    step: str = REPLACE_FROM_LIST,
) -> None:
    """Refuses a save with no version (a new name) over a key `target` already holds;
    `step` says where it can be replaced from."""
    if held is not None:
        name = here.names.get(target)
        raise _exists(held.key, f"people in {name}" if name else "everyone on the team", step)


async def save_in(
    session: AsyncSession,
    here: Here,
    *,
    target: uuid.UUID,
    key: str,
    content: str,
    set_by: uuid.UUID | None,
    version: str | None,
    allowed: Callable[[bool], None],
    asked: datetime | None = None,
    step: str = REPLACE_FROM_LIST,
) -> AgentFileRow:
    """`save` inside the caller's transaction, into `target` (`Here.target`): the key form
    writes in the transaction that spends the form. A form gives `asked` for `version`: it
    replaces exactly the copy it was asked for (`replaces`), or adds a new name; `step` is
    what its refusal of a name already there says to do."""
    held = await held_in(session, here, target, lock=True)
    was = held.get(key)
    if asked is not None:
        if was is not None and not replaces(was, asked):
            raise _stale(key)
        version = None if was is None else was.version
    may_change(here, was)
    allowed(was is not None or env_alias_shadowed(key, held) is not None)
    if version is None:
        adds_only(here, target, was, step=step)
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
    return row


async def add_in(
    session: AsyncSession,
    here: Here,
    *,
    target: uuid.UUID,
    key: str,
    content: str,
    set_by: uuid.UUID | None,
) -> bool:
    """Add `key` to `target` as a new name, inside the caller's transaction, under the lock
    `held_in(lock=True)` took; False when the name appeared there meanwhile."""
    row = await agent_files.put_space_file(
        session,
        tenant_id=here.tenant_id,
        space_id=target,
        key=key,
        content=content,
        set_by_account_id=set_by,
        expected_updated_at=None,
    )
    return row is not None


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
        row = await save_in(
            session,
            here,
            target=target,
            key=key,
            content=content,
            set_by=set_by,
            version=version,
            allowed=allowed,
        )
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
        await _current(session, here, "removed")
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
        await _still_in(here, entry.space_id, "removed")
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
    "adds_only",
    "asked_version",
    "Choice",
    "Here",
    "KeySaveRefused",
    "Listed",
    "SwitchUnread",
    "add_in",
    "form_here",
    "held_in",
    "here_at",
    "listed",
    "may_change",
    "remove",
    "replaces",
    "save",
    "save_in",
]
