"""Where a workspace's saved keys are: the key home's port.

Core and the built-in integrations ask the key home four things: which integrations have a
key in reach of someone somewhere (`KeyAsk`), the saved key one integration's call uses
there, which of an agent's tool servers have a saved key, and which tool rules an agent's
page shows. A renewed key is written back through it too.

While the workspace's `spaces` switch is not On, or the Spaces build has not answered yet
(`daimon.core.space_access.KEY_HOME`), the answer is today's (`AGENT_KEY_HOME`): servers
and rules by agent, and no integration key anywhere, since none is saved before Spaces. At
On it is the Spaces one, which reads who asks as well as where: two people in the same
private room may reach different Spaces' keys.

Two reads are for a whole workspace and no place: the keys the history copy holds
(`copy_key`), and the workspace's one company page key the posts copy reads
(`workspace_page_key`).
"""

from __future__ import annotations

import uuid
from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any, Final, Literal, Protocol

from daimon.core.features.staged import switch_on
from daimon.core.stores import agent_mcp_credentials, agent_tool_rules
from sqlalchemy.ext.asyncio import AsyncSession

if TYPE_CHECKING:
    from daimon.core.features.snapshot import FeaturePlace
    from daimon.core.stores.agent_tool_rules import AgentToolRule


class KeyAsk(Protocol):
    """Who asks and where, as the key home reads it. The agent that runs is deliberately
    absent: a key belongs to where and for whom, never to an agent.

    A tool call's `daimon.core.call_place.CallPlace` satisfies it, and so does the Spaces
    build's place; `KeyPlace` is the one a caller with no tool call builds.
    """

    @property
    def known(self) -> bool:
        """Daimon placed the call. An unknown place reaches no key at all."""
        ...

    @property
    def tenant_id(self) -> uuid.UUID: ...

    @property
    def platform(self) -> str:
        """The chat app the room is in (`web` for the web app)."""
        ...

    @property
    def room_id(self) -> str | None:
        """The room whose keys apply: a thread's parent channel. None for a direct message,
        or for a call that is in no room."""
        ...

    @property
    def person(self) -> uuid.UUID | None:
        """The account the call is for. None for an unattended run with no owner, or for a
        listing that is for nobody in particular."""
        ...

    @property
    def hide_personal(self) -> bool:
        """Others read the answer (a shared thread, a routine posting to a room): shared
        keys only, never the person's own sign-in."""
        ...


@dataclass(frozen=True)
class KeyPlace:
    """A `KeyAsk` built from what a session or a page knows, with no tool call in hand."""

    tenant_id: uuid.UUID
    platform: str
    room_id: str | None
    person: uuid.UUID | None
    hide_personal: bool = False
    known: bool = True

    @classmethod
    def listing(cls, place: FeaturePlace) -> KeyPlace:
        """The session's tools at `place`: for whoever speaks there, so shared keys only."""
        return cls(place.tenant_id, place.platform, place.channel_id, None, hide_personal=True)


@dataclass(frozen=True)
class SavedKey:
    """One integration's saved key, opened, for one call. Its values are never in its
    representation, so a log line or an error that shows it shows no secret."""

    values: Mapping[str, Any] = field(repr=False)
    whose: Literal["person", "shared"]
    """A person's own sign-in, or a key saved for everyone who may use it there."""
    version: str
    """Which saved copy this is; `replace_key` writes only over this one."""


@dataclass(frozen=True)
class NoKey:
    """No key for the integration in reach of the ask."""

    kept_apart: bool = False
    """The room is kept apart and has no key of its own: an admin connects it there."""


UNPLACED: Final = (
    "Daimon couldn't tell where this request comes from, so it used no {name} account. "
    "Ask again in a chat with Daimon."
)
NOT_CONNECTED: Final = "{name} isn't connected here. Ask an admin to connect it."
KEPT_APART: Final = (
    "This conversation is kept apart and has no {name} account of its own. Ask an admin to "
    "connect {name} here."
)


def no_key_text(name: str, ask: KeyAsk, found: NoKey) -> str:
    """Why a call has no key for `name` (the name a person says), and what they can do: the
    one wording every path that finds no key uses. A place Daimon couldn't establish says
    so; a room kept apart says it has no account of its own."""
    if not ask.known:
        return UNPLACED.format(name=name)
    return (KEPT_APART if found.kept_apart else NOT_CONNECTED).format(name=name)


class KeyHome(Protocol):
    """What core and the built-in integrations ask the key home."""

    async def saved_integrations(self, session: AsyncSession, ask: KeyAsk) -> frozenset[str]:
        """The integrations with a key in reach of `ask`."""
        ...

    async def saved_key(
        self, session: AsyncSession, ask: KeyAsk, integration: str
    ) -> SavedKey | NoKey:
        """The key a call of `integration` uses for `ask`: the person's own sign-in where the
        integration has one and `ask` allows it, else the shared key in reach."""
        ...

    async def replace_key(
        self, session: AsyncSession, ask: KeyAsk, integration: str, old: SavedKey,
        values: Mapping[str, Any],
    ) -> bool:  # fmt: skip
        """Write renewed `values` over `old`, only if `old` is still the saved copy. False
        when something else wrote first: read the key again and renew that one."""
        ...

    async def credential_urls(
        self,
        session: AsyncSession,
        tenant_id: uuid.UUID,
        agents: Mapping[uuid.UUID, Iterable[str]],
    ) -> dict[uuid.UUID, frozenset[str]]:
        """Per agent (its uuid to its servers' URLs), which servers have a saved key."""
        ...

    async def tool_rules(
        self, session: AsyncSession, tenant_id: uuid.UUID, agents: Mapping[str, str]
    ) -> list[AgentToolRule]:
        """The tool rules each agent's page shows (`agents`: agent id to name)."""
        ...


class _AgentKeyHome:
    """Today's key home: servers' keys and rules belong to an agent, and no built-in
    integration has a key."""

    async def saved_integrations(self, session: AsyncSession, ask: KeyAsk) -> frozenset[str]:
        return frozenset()

    async def saved_key(
        self, session: AsyncSession, ask: KeyAsk, integration: str
    ) -> SavedKey | NoKey:
        return NoKey()

    async def replace_key(
        self, session: AsyncSession, ask: KeyAsk, integration: str, old: SavedKey,
        values: Mapping[str, Any],
    ) -> bool:  # fmt: skip
        return False

    async def credential_urls(
        self,
        session: AsyncSession,
        tenant_id: uuid.UUID,
        agents: Mapping[uuid.UUID, Iterable[str]],
    ) -> dict[uuid.UUID, frozenset[str]]:
        rows = await agent_mcp_credentials.list_credentials_many(
            session, tenant_id=tenant_id, agent_ids=list(agents)
        )
        return {agent: frozenset(r.mcp_server_url for r in rows.get(agent, ())) for agent in agents}

    async def tool_rules(
        self, session: AsyncSession, tenant_id: uuid.UUID, agents: Mapping[str, str]
    ) -> list[AgentToolRule]:
        return await agent_tool_rules.list_rules(
            session, tenant_id=tenant_id, agent_ids=list(agents)
        )


AGENT_KEY_HOME: Final[KeyHome] = _AgentKeyHome()


async def key_home(session: AsyncSession, tenant_id: uuid.UUID) -> KeyHome:
    """The key home that answers for the workspace now."""
    from daimon.core import space_access

    if space_access.KEY_HOME is not None and await switch_on(session, tenant_id, "spaces"):
        return space_access.KEY_HOME
    return AGENT_KEY_HOME


async def decided(session: AsyncSession, ask: KeyAsk) -> KeyAsk:
    """`ask` with its Spaces decision made, for a call that reads its key more than once
    (the read, then a renewal's read and write): pass it to `saved_key` and `replace_key`
    in place of `ask`, and the decision is made here once instead of on every read.

    Where the Spaces home answers (`key_home`), it is the place that home decides
    (`space_access.decided_place`), which the home then reads as it is. Anywhere else, or
    for a place Daimon could not establish, it is `ask` unchanged, and each read answers
    exactly as it would for `ask`."""
    from daimon.core import space_access

    if not ask.known:
        return ask
    if not isinstance(await key_home(session, ask.tenant_id), space_access.SpaceKeyHome):
        return ask
    place = await space_access.decided_place(session, ask)
    return ask if place is None else place


async def saved_integrations(session: AsyncSession, ask: KeyAsk) -> frozenset[str]:
    """The integrations with a key in reach of `ask`, from the home that answers. None for
    an unknown place."""
    if not ask.known:
        return frozenset()
    return await (await key_home(session, ask.tenant_id)).saved_integrations(session, ask)


async def saved_key(session: AsyncSession, ask: KeyAsk, integration: str) -> SavedKey | NoKey:
    """The key a call of `integration` uses for `ask`, from the home that answers. No key
    for an unknown place."""
    if not ask.known:
        return NoKey()
    return await (await key_home(session, ask.tenant_id)).saved_key(session, ask, integration)


async def replace_key(
    session: AsyncSession, ask: KeyAsk, integration: str, old: SavedKey, values: Mapping[str, Any]
) -> bool:
    """Write a renewed key over `old` at the home that answers; False if another write won,
    or for an unknown place."""
    if not ask.known:
        return False
    home = await key_home(session, ask.tenant_id)
    return await home.replace_key(session, ask, integration, old, values)


# ---- Keys the history copy holds for a whole workspace ----------------------------------


async def copy_key(session: AsyncSession, tenant_id: uuid.UUID, name: str) -> SavedKey | NoKey:
    """The workspace's key `name` that the history copy holds (`integration_registry.
    COPY_KEYS`): read at the workspace's own address, for the workspace and nothing else,
    whatever the switches. Never a call's key: no place reaches it. A key saved that can't
    be opened raises `space_keys.CopyKeyUnreadable`, never `NoKey`, so a caller that removes
    what the copy keeps on `NoKey` keeps it. Only the history copy worker, the meetings
    webhook and the Drive copy's reader call this (a contract test lists them)."""
    from daimon.core.stores import space_keys

    found = await space_keys.read_copy_key(session, tenant_id=tenant_id, name=name)
    return NoKey() if found is None else SavedKey(found[0], "shared", found[1])


async def replace_copy_key(
    session: AsyncSession,
    tenant_id: uuid.UUID,
    name: str,
    old: SavedKey,
    values: Mapping[str, Any],
) -> bool:
    """Write `values` over the workspace's copy key `name` only while `old` is still the
    saved copy; False when another write won. Same callers as `copy_key`."""
    from daimon.core.stores import space_keys

    return await space_keys.replace_copy_key(
        session, tenant_id=tenant_id, name=name, version=old.version, values=values
    )


# ---- The workspace's one company page key, for the posts copy ----------------------------


async def workspace_page_key(
    session: AsyncSession, tenant_id: uuid.UUID
) -> SavedKey | Literal["no_key", "two_pages"]:
    """The workspace's one LinkedIn key, read for the workspace and nothing else: never a
    call's key, and no place reaches it here. Only `history_copy.company_page_key` calls
    this (a contract test lists it).

    The keys read are the ones saved for everyone at LinkedIn's exact address
    (`space_keys.read_shared_keys`) in the workspace's own Space, the Spaces its access
    policy names now, and the rooms kept apart (`space_access.load_spaces`), whatever the
    `spaces` and `builtin_integrations` switches. A person's own sign-in is never read.

    - The key saved in the workspace's own Space, when there is one.
    - Else the key of the one Space that holds one. Keys in several Spaces for the same
      page (`token_renewal.linkedin_page`) are one page: the key of the Space with the lowest id
      is used, so every pass reads, and renews, the same one.
    - `"two_pages"`: Spaces hold keys for different pages, or a key whose page can't be
      read beside a key for a page.
    - `"no_key"`: no such Space holds a LinkedIn key.

    A key that can't be opened comes back with no values: its page can't be read."""
    from daimon.core import space_access
    from daimon.core.stores import space_keys
    from daimon.core.token_renewal import linkedin_page

    spaces = await space_access.load_spaces(session, tenant_id, on=True)
    live = {*spaces.named.values(), *spaces.pinned.values()}
    if spaces.workspace is not None:
        live.add(spaces.workspace)
    rows = await space_keys.read_shared_keys(
        session, tenant_id=tenant_id, integration="linkedin", spaces=live
    )
    keys = {space: SavedKey(values or {}, "shared", version) for space, values, version in rows}
    if spaces.workspace is not None and spaces.workspace in keys:
        return keys[spaces.workspace]
    if not keys:
        return "no_key"
    pages = {linkedin_page(key.values) for key in keys.values()}
    if len(pages) > 1:
        return "two_pages"
    return keys[min(keys)]
