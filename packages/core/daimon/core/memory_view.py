"""Resolve the caller's own store and clear it after a private confirmation.

No chat command reads or lists stored note paths or content.
"""

from __future__ import annotations

import hashlib
import uuid
from dataclasses import dataclass
from typing import Literal

from anthropic import AsyncAnthropic
from daimon.core.agent_pins import agent_pin_names
from daimon.core.anthropic_guard import anthropic_configured
from daimon.core.channel_audience import settled_audience
from daimon.core.defaults.ma_index import find_agent_by_daimon_tag
from daimon.core.errors import DaimonError
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.memory_store import (
    ANTHROPIC_MEMORY_UNAVAILABLE,
    AnthropicMemoryStore,
    MemoryRecord,
    MemoryStore,
    keeps_daimon_memory,
    selfhosted_store,
)
from daimon.core.mux_backend import resource_scope
from daimon.core.rule_views import is_memory_hidden
from daimon.core.scope import DeploymentDefault, ScopeContext
from daimon.core.stores.access_policy import load_access_policy
from daimon.core.stores.agent_memory_stores import (
    get_personal_memory_store_id,
)
from daimon.core.stores.domain import Platform
from daimon.core.stores.identity import get_or_create_platform_principal
from daimon.core.stores.scoped_config_read import resolve as resolve_config
from daimon.core.stores.selfhosted_memory import personal_scope
from daimon.core.turn_hold import RequesterOrg, TurnHold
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
    # It lives on self-hosted: its memory is Daimon's own store (`keeps_daimon_memory`).
    daimon_memory: bool = False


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
    return ChannelAgent(
        agent_name=config.agent_name,
        tenant_id=tenant_id,
        agent_id=derive_agent_uuid(tenant_id=tenant_id, ma_agent_id=str(agent.id)),
        account_id=principal.account_id,
        hold=hold,
        daimon_memory=keeps_daimon_memory(str(agent.id)),
    )


async def get_own_personal_memory_store(
    sessionmaker: async_sessionmaker[AsyncSession], anthropic: AsyncAnthropic, agent: ChannelAgent
) -> MemoryStore | None:
    """The personal store of the person who asked, for this agent, or None.

    Keyed only by `agent.account_id`, the invoking principal's own account.
    None in a held place, which mounts no personal memory.
    """
    if agent.hold is not None:
        return None
    if agent.daimon_memory:
        return await selfhosted_store(
            sessionmaker,
            tenant_id=agent.tenant_id,
            agent_id=agent.agent_id,
            scope=personal_scope(agent.account_id),
        )
    if not anthropic_configured(anthropic):
        raise DaimonError(ANTHROPIC_MEMORY_UNAVAILABLE)
    async with sessionmaker() as session:
        store_id = await get_personal_memory_store_id(
            session, tenant_id=agent.tenant_id, agent_id=agent.agent_id, account_id=agent.account_id
        )
    scope = resource_scope(tenant_id=str(agent.tenant_id))
    return None if store_id is None else AnthropicMemoryStore(anthropic, store_id, scope)


type MemoryRequestKind = Literal["invalid", "forget_ask", "forget_confirm"]


@dataclass(frozen=True, slots=True)
class MemoryRequest:
    kind: MemoryRequestKind
    arg: str | None = None  # the confirmation code


FORGET_MINE = "forget-mine"


def parse_memory_args(text: str | None) -> MemoryRequest:
    """Accept only the command that erases the caller's own notes."""
    words = (text or "").strip().split(maxsplit=1)
    if not words:
        return MemoryRequest("invalid")
    head, rest = words[0], (words[1].strip() if len(words) > 1 else "")
    if head.lower() == FORGET_MINE:
        return MemoryRequest("forget_confirm", rest) if rest else MemoryRequest("forget_ask")
    return MemoryRequest("invalid")


def is_strict_memory_args(text: str) -> bool:
    """Recognize erasure and old view forms so Teams can explain their removal."""
    text = text.strip()
    if not text:
        return False
    if text.lower() == "mine" or text.lower().startswith("mine /") or text.startswith("/"):
        return True
    request = parse_memory_args(text)
    if request.kind == "forget_ask":
        return True
    if request.kind == "forget_confirm":
        arg = request.arg or ""
        return len(arg) == 6 and all(c in "0123456789abcdefABCDEF" for c in arg)
    return False


def memory_views_gone(command: str) -> str:
    """The shared reply for a retired memory view command."""
    return (
        "Memory views are gone. Use "
        f"`{command} forget-mine` to clear all your notes with this agent."
    )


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
    """Erase the caller's own store after a confirmation with no note details.

    `store` must be the caller's own (`get_own_personal_memory_store`).
    `command` is how the platform spells the command (`/memory`, `memory`).
    `held` says the place is held: personal memory is not used there, so nothing
    is read or deleted whatever the request.
    """
    if held:
        return PersonalMemoryReply("Personal notes aren't used in this channel.")
    empty = PersonalMemoryReply(f"You have no personal memory with {agent_name}.")
    if store is None:
        return empty
    if request.kind == "invalid":
        return PersonalMemoryReply(
            "Only forgetting your own notes is available.",
            hint=f"Run {command} {FORGET_MINE} to clear them.",
            error=True,
        )
    # Listed once: a forget confirmation is checked against, and deletes only,
    # exactly this snapshot.
    records = await store.records()
    code = forget_code(store.id, records)
    if not records:
        return empty
    if request.kind == "forget_ask":
        return PersonalMemoryReply(
            f"This deletes all of your notes with {agent_name}. Nobody else's notes are deleted.",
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
