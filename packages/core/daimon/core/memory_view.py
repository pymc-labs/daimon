"""The memory stores behind a chat's agent, for the `memory` commands.

The shared store is read-only here. The caller's OWN personal store can also be
listed, read and cleared: it is always resolved from the account of the person
who typed the command, and no argument can name another person, so nobody can
see or clear anyone else's.

Command grammar, the same on Discord, Slack and Teams (`parse_memory_args`):

- `memory` / `memory <path>`: the shared store, as before; in a held place (the
  channel is shared with another organisation, or the person asking is from one)
  the channel's own store, the only memory a turn there mounts.
- `memory mine` / `memory mine <path>`: the caller's personal store.
  In a held place personal memory is not used, so both answer that and touch nothing.
- `memory forget-mine`: shows what would be deleted and a confirmation code.
- `memory forget-mine <code>`: deletes exactly the memories that were shown,
  only when the code still matches the store as listed (ids, paths and
  content hashes), so a stale or guessed code deletes nothing, and a memory
  written or changed meanwhile is kept and reported.

An agent whose turns here run self-hosted shows Daimon's own stores (`memory_store`).
"""

from __future__ import annotations

import hashlib
import uuid
from dataclasses import dataclass
from typing import Literal

from anthropic import AsyncAnthropic
from daimon.core.agent_pins import agent_pin_names
from daimon.core.channel_audience import settled_audience
from daimon.core.channel_backend import current_agent_backend, effective_thread_backend
from daimon.core.defaults.ma_index import find_agent_by_daimon_tag
from daimon.core.errors import DaimonError
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.memory_store import (
    AnthropicMemoryStore,
    MemoryRecord,
    MemoryStore,
    selfhosted_store,
)
from daimon.core.mux_backend import resource_scope
from daimon.core.rule_views import is_memory_hidden
from daimon.core.scope import DeploymentDefault, ScopeContext
from daimon.core.stores.access_policy import load_access_policy
from daimon.core.stores.agent_memory_stores import (
    get_channel_memory_store_id,
    get_memory_store_id,
    get_personal_memory_store_id,
)
from daimon.core.stores.domain import Platform
from daimon.core.stores.identity import get_or_create_platform_principal
from daimon.core.stores.scoped_config_read import resolve as resolve_config
from daimon.core.stores.selfhosted_memory import SHARED_SCOPE, channel_scope, personal_scope
from daimon.core.turn_hold import RequesterOrg, TurnHold
from mux.contracts.ids import Scope
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker


@dataclass(frozen=True, slots=True)
class ChannelAgent:
    """The agent answering at a place, and who asked."""

    agent_name: str
    tenant_id: uuid.UUID
    agent_id: uuid.UUID
    account_id: uuid.UUID
    # The place is held (`daimon.core.turn_hold`): its memory is the channel's
    # own and personal memory is not used there.
    hold: TurnHold | None = None
    # Its turns here run self-hosted: its memory is Daimon's own store (`runs_selfhosted`).
    selfhosted: bool = False


async def runs_selfhosted(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    ma_agent_id: str,
    platform: str | None = None,
    channel_id: str | None = None,
    thread_id: str | None = None,
    caller_id: str | None = None,
) -> bool:
    """Whether the agent's turns here run self-hosted, so its memory is Daimon's own store: a
    self-hosted agent, or the backend its turns get here (`effective_thread_backend`), or with
    no place its own choice of backend."""
    if ma_agent_id.startswith("sh_agent_"):
        return True
    agent_id = derive_agent_uuid(tenant_id=tenant_id, ma_agent_id=ma_agent_id)
    if platform is None or channel_id is None:
        own = await current_agent_backend(session, tenant_id, agent_id)
        return own is not None and own.backend == "selfhosted"
    backend = await effective_thread_backend(
        session,
        tenant_id=tenant_id,
        platform=platform,
        channel_id=channel_id,
        thread_id=thread_id,
        caller_id=caller_id,
        agent_id=agent_id,
    )
    return backend == "selfhosted"


async def held_place(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    platform: str,
    channel_id: str,
    foreign_home_id: str | None,
    requester_org: RequesterOrg,
    channel_shared: bool | None,
) -> TurnHold | None:
    """The hold a turn here would get; None only when the place is proven unheld.

    Unheld needs all of: the platform vouched the asker is a member of the
    workspace (`RequesterOrg.HOST`), nothing records them as from another
    organisation, the platform's live signal does not say the channel is shared
    (None is no signal) and the channel is not recorded as shared. Anything
    else, an unknown asker included, is held: reading memory fails closed.
    Nothing is recorded here, so an `UNKNOWN` asker marks nothing.
    `channel_id` is the parent channel. Every caller's `session` already holds the
    asker's principal write (`get_or_create_platform_principal`), so the room is judged
    on its first read, with no wait for a republish of the server's facts: in that gap
    the place is held.
    """
    client = requester_org is not RequesterOrg.HOST or foreign_home_id is not None
    if (
        client
        or channel_shared is True
        or (
            await settled_audience(
                session,
                tenant_id=tenant_id,
                platform=platform,
                channel_id=channel_id,
                wait=False,
            )
        ).contained
    ):
        return TurnHold(platform, channel_id, client)
    return None


async def resolve_channel_agent(
    sessionmaker: async_sessionmaker[AsyncSession],
    anthropic: AsyncAnthropic,
    *,
    tenant_id: uuid.UUID,
    platform: Platform,
    user_id: str,
    channel_id: str,
    default: DeploymentDefault,
    requester_org: RequesterOrg,
    channel_shared: bool | None,
    thread_id: str | None = None,
) -> ChannelAgent | None:
    """The agent answering in `channel_id` (or `thread_id` under it) for `user_id`.

    None when no agent is configured there or its pin or channel isolation
    hides it from that place. Raises DaimonError when the configured agent is
    missing on the MA side.
    """
    # Never committed: a first-contact principal only scopes this read.
    async with sessionmaker() as session:
        principal = await get_or_create_platform_principal(
            session, tenant_id=tenant_id, platform=platform, external_id=user_id
        )
        scope = ScopeContext(
            account_id=principal.account_id,
            tenant_id=tenant_id,
            channel_id=channel_id,
            platform=platform,
            thread_id=thread_id,
        )
        config = await resolve_config(session, context=scope, default=default)
        policy = await load_access_policy(session, tenant_id=tenant_id)
        hold = await held_place(
            session,
            tenant_id=tenant_id,
            platform=platform,
            channel_id=channel_id,
            foreign_home_id=principal.foreign_home_id,
            requester_org=requester_org,
            channel_shared=channel_shared,
        )
    if config.agent_name is None:
        return None
    agent = await find_agent_by_daimon_tag(
        anthropic, tenant_id=tenant_id, name=config.agent_name, records=sessionmaker
    )
    if agent is None:
        raise DaimonError(f"Configured agent '{config.agent_name}' not found.")
    names = (config.agent_name, *agent_pin_names(agent.name, agent.metadata))
    if is_memory_hidden(
        policy,
        agent_names=names,
        channel_id=thread_id or channel_id,
        parent_channel_id=channel_id if thread_id is not None else None,
    ):
        return None
    async with sessionmaker() as session:
        selfhosted = await runs_selfhosted(
            session,
            tenant_id=tenant_id,
            platform=platform,
            channel_id=channel_id,
            thread_id=thread_id,
            caller_id=user_id,
            ma_agent_id=str(agent.id),
        )
    return ChannelAgent(
        agent_name=config.agent_name,
        tenant_id=tenant_id,
        agent_id=derive_agent_uuid(tenant_id=tenant_id, ma_agent_id=str(agent.id)),
        account_id=principal.account_id,
        hold=hold,
        selfhosted=selfhosted,
    )


async def get_shared_memory_store(
    sessionmaker: async_sessionmaker[AsyncSession],
    anthropic: AsyncAnthropic,
    agent: ChannelAgent,
    *,
    scope: Scope | None = None,
) -> MemoryStore | None:
    """The store a `memory` command shows: the held channel's own, else the agent-wide one."""
    if agent.selfhosted:
        return await selfhosted_store(
            sessionmaker,
            tenant_id=agent.tenant_id,
            agent_id=agent.agent_id,
            scope=SHARED_SCOPE
            if agent.hold is None
            else channel_scope(agent.hold.platform, agent.hold.channel_id),
        )
    async with sessionmaker() as session:
        if agent.hold is not None:
            store_id = await get_channel_memory_store_id(
                session,
                tenant_id=agent.tenant_id,
                agent_id=agent.agent_id,
                platform=agent.hold.platform,
                channel_id=agent.hold.channel_id,
            )
        else:
            store_id = await get_memory_store_id(
                session, tenant_id=agent.tenant_id, agent_id=agent.agent_id
            )
    return None if store_id is None else AnthropicMemoryStore(anthropic, store_id, scope)


async def get_channel_memory_store(
    sessionmaker: async_sessionmaker[AsyncSession],
    anthropic: AsyncAnthropic,
    *,
    tenant_id: uuid.UUID,
    platform: Platform,
    user_id: str,
    channel_id: str,
    default: DeploymentDefault,
    requester_org: RequesterOrg,
    channel_shared: bool | None,
    thread_id: str | None = None,
) -> tuple[str, MemoryStore] | None:
    """`(agent_name, store)` of the store shown for the agent answering in `channel_id`.

    The agent-wide store, or in a held place that channel's own store.

    With `thread_id`, the agent answering in that thread under it, so a thread
    bound to another agent shows that agent's memory.
    `requester_org` and `channel_shared` are the live facts the adapter has about the
    asker and the channel (`held_place`); a place not proven unheld is held.
    None when no agent is configured there, it has no memory store yet, or its
    pin or channel isolation hides it from that place.
    Raises DaimonError when the configured agent is missing on the MA side.
    """
    agent = await resolve_channel_agent(
        sessionmaker,
        anthropic,
        tenant_id=tenant_id,
        platform=platform,
        user_id=user_id,
        channel_id=channel_id,
        default=default,
        requester_org=requester_org,
        channel_shared=channel_shared,
        thread_id=thread_id,
    )
    if agent is None:
        return None
    store = await get_shared_memory_store(sessionmaker, anthropic, agent)
    return None if store is None else (agent.agent_name, store)


async def get_own_personal_memory_store(
    sessionmaker: async_sessionmaker[AsyncSession], anthropic: AsyncAnthropic, agent: ChannelAgent
) -> MemoryStore | None:
    """The personal store of the person who asked, for this agent, or None.

    Keyed only by `agent.account_id`, the invoking principal's own account.
    None in a held place, which mounts no personal memory.
    """
    if agent.hold is not None:
        return None
    if agent.selfhosted:
        return await selfhosted_store(
            sessionmaker,
            tenant_id=agent.tenant_id,
            agent_id=agent.agent_id,
            scope=personal_scope(agent.account_id),
        )
    async with sessionmaker() as session:
        store_id = await get_personal_memory_store_id(
            session, tenant_id=agent.tenant_id, agent_id=agent.agent_id, account_id=agent.account_id
        )
    scope = resource_scope(tenant_id=str(agent.tenant_id))
    return None if store_id is None else AnthropicMemoryStore(anthropic, store_id, scope)


type MemoryRequestKind = Literal[
    "shared_list", "shared_show", "mine_list", "mine_show", "forget_ask", "forget_confirm"
]


@dataclass(frozen=True, slots=True)
class MemoryRequest:
    kind: MemoryRequestKind
    arg: str | None = None  # a path, or the confirmation code


MINE = "mine"
FORGET_MINE = "forget-mine"


def parse_memory_args(text: str | None) -> MemoryRequest:
    """Read a `memory` command's arguments (see the module docstring)."""
    words = (text or "").strip().split(maxsplit=1)
    if not words:
        return MemoryRequest("shared_list")
    head, rest = words[0], (words[1].strip() if len(words) > 1 else "")
    if head.lower() == MINE:
        return MemoryRequest("mine_show", rest) if rest else MemoryRequest("mine_list")
    if head.lower() == FORGET_MINE:
        return MemoryRequest("forget_confirm", rest) if rest else MemoryRequest("forget_ask")
    return MemoryRequest("shared_show", (text or "").strip())


def is_strict_memory_args(text: str) -> bool:
    """Whether `text` reads unambiguously as `memory` arguments, not prose.

    For a platform where the command is a plain chat word (Teams): a shared
    path, `mine` with no or a `/path`, or `forget-mine` with no or a single
    code-shaped word. Anything else is a message to the agent.
    """
    text = text.strip()
    if not text or text.startswith("/"):
        return True
    request = parse_memory_args(text)
    if request.kind in ("mine_list", "forget_ask"):
        return True
    if request.kind == "mine_show":
        return (request.arg or "").startswith("/")
    if request.kind == "forget_confirm":
        arg = request.arg or ""
        return len(arg) == 6 and all(c in "0123456789abcdefABCDEF" for c in arg)
    return False


def forget_code(store_id: str, records: list[MemoryRecord]) -> str:
    """A short code naming exactly these memories of this store, as they are now.

    Bound to each memory's id, path and content hash, so a memory written,
    renamed or changed after the preview gives another code. Stateless: the
    same contents give the same code.
    """
    lines = sorted(f"{r.id}\t{r.path}\t{r.content_sha256}" for r in records)
    digest = hashlib.sha256("\n".join([store_id, *lines]).encode()).hexdigest()
    return digest[:6]


def _files(count: int) -> str:
    return f"{count} file" if count == 1 else f"{count} files"


@dataclass(frozen=True, slots=True)
class PersonalMemoryReply:
    """What to tell the person; each adapter renders it in its own format."""

    title: str
    paths: tuple[str, ...] = ()
    content: str | None = None
    hint: str | None = None
    error: bool = False


async def personal_memory_reply(
    store: MemoryStore | None,
    *,
    agent_name: str,
    request: MemoryRequest,
    command: str,
    held: bool = False,
) -> PersonalMemoryReply:
    """Answer a `mine` or `forget-mine` request against the caller's own store.

    `store` must be the caller's own (`get_own_personal_memory_store`).
    `command` is how the platform spells the command (`/memory`, `memory`).
    `held` says the place is held: personal memory is not used there, so nothing
    is read or deleted whatever the request.
    """
    if held:
        return PersonalMemoryReply(
            "Personal memory isn't used in this channel.",
            hint=(
                f"Run {command} to see this channel's memory. Everyone in the channel "
                "sees it, so the agent keeps nothing personal there."
            ),
        )
    empty = PersonalMemoryReply(f"You have no personal memory with {agent_name}.")
    if store is None:
        return empty
    if request.kind == "mine_show":
        path = request.arg or ""
        content = await get_memory_content(store, path)
        if content is None:
            return PersonalMemoryReply(
                f"No file called {path} in your personal memory.",
                hint=f"{command} {MINE} lists them.",
                error=True,
            )
        return PersonalMemoryReply(path, content=content)
    # Listed once: a forget confirmation is checked against, and deletes only,
    # exactly this snapshot.
    records = await store.records()
    paths = [record.path for record in records]
    if request.kind == "mine_list":
        if not paths:
            return empty
        return PersonalMemoryReply(
            f"Your personal memory with {agent_name} ({_files(len(paths))}). Only you see this.",
            paths=tuple(paths),
            hint=f"{command} {MINE} <path> shows one. {command} {FORGET_MINE} clears it.",
        )
    code = forget_code(store.id, records)
    if not paths:
        return empty
    if request.kind == "forget_ask":
        return PersonalMemoryReply(
            f"This deletes {_files(len(paths))} from your personal memory with {agent_name}. "
            "Nobody else's memory, and the shared memory, stay as they are.",
            paths=tuple(paths),
            hint=f"To confirm, run {command} {FORGET_MINE} {code}",
        )
    if request.kind != "forget_confirm":
        raise ValueError(f"not a personal memory request: {request.kind}")
    if (request.arg or "").strip().lower() != code:
        return PersonalMemoryReply(
            "Nothing was deleted: that code doesn't match your personal memory as it is now.",
            hint=f"Run {command} {FORGET_MINE} to get a new code.",
            error=True,
        )
    deleted = await delete_memory_records(store, records)
    kept = len(await store.records())
    title = f"Deleted {_files(deleted)} from your personal memory with {agent_name}."
    if kept:
        title += (
            f" Kept {_files(kept)} written or changed since you were shown the list; "
            f"run {command} {FORGET_MINE} again to clear them too."
        )
    return PersonalMemoryReply(title)


async def delete_memory_records(store: MemoryStore, records: list[MemoryRecord]) -> int:
    """Delete exactly `records`, each only while its content is still what was listed.

    Never lists again: a memory written after `records` were listed is not in
    them and stays. One whose content changed since stays too. The store and
    its binding stay. Returns how many were deleted.
    """
    return sum([await store.delete(record) for record in records])


async def list_memory_paths(store: MemoryStore) -> list[str]:
    """Every memory path in the store, sorted."""
    return [record.path for record in await store.records()]


async def get_memory_content(store: MemoryStore, path: str) -> str | None:
    """The memory at exactly `path`, or None when there is none."""
    for record in await store.records():
        if record.path == path:
            return await store.read(record)
    return None
