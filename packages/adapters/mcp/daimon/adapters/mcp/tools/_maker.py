"""Who is publishing or undoing, and where to tell them later, for the mint and the Undo tool.

A person is established by the call, never inferred from an argument, in one of three ways:
the turn the call's signed session names was started by a person; the caller signed in to the
MCP hub as a person; or the call is the approved card it carries, consumed by the host call
gate, and the person is the one who asked for it. Anything else (a routine, an agent key, a
coding key) has no maker.
"""

from __future__ import annotations

import uuid
from dataclasses import dataclass

from daimon.adapters.mcp.auth.resolver import AuthIdentity
from daimon.adapters.mcp.confirmed_call import host_confirmed_card
from daimon.adapters.mcp.runtime import McpRuntime
from daimon.core.ids import AccountId, IdentityRef, Platform, TenantId
from daimon.core.notebooks.maker import maker_identity
from daimon.core.notebooks.take_down import Place
from daimon.core.stores.accounts import get_account_with_tenant
from sqlalchemy.ext.asyncio import AsyncEngine


@dataclass(frozen=True)
class Maker:
    engine: AsyncEngine
    tenant_id: TenantId
    person: IdentityRef
    place: Place | None
    """Where the result of an Undo can be told later: the chat thread the call came from. None
    on the web app, MCP clients and the CLI."""


@dataclass(frozen=True)
class _Asker:
    platform: Platform
    account_id: AccountId
    place: tuple[str, str, str, str] | None
    """The chat's (parent channel, thread, agent id, agent name)."""


def _platform(name: str | None) -> Platform | None:
    match name:
        case "discord" | "slack" | "teams" | "web" | "cli" as platform:
            return platform
        case _:
            return None


def _found(
    platform: Platform | None, account: uuid.UUID, place: tuple[str, str, str, str] | None
) -> _Asker | None:
    return None if platform is None else _Asker(platform, AccountId(account), place)


async def _asker(runtime: McpRuntime, auth: AuthIdentity) -> _Asker | None:
    card = host_confirmed_card.get()
    if card is not None and card.id == auth.confirmed_call_id:
        where = (card.channel_id, card.thread_id, card.executing_ma_agent_id, card.agent_name)
        return _found(_platform(card.platform), card.requester_account_id, where)
    origin = await runtime.demo.session_origin(runtime, auth)
    if origin is not None and origin.started_by == "person":
        if origin.tenant_id != auth.tenant_id:
            return None
        where = (
            origin.parent_channel_id, origin.thread_id, origin.responder_ma_agent_id,
            origin.responder_name,
        )  # fmt: skip
        return _found(_platform(origin.platform), origin.account_id, where)
    if auth.signed_in_person:
        return _found(_platform(auth.platform), auth.account_id, None)
    return None


async def maker_of(runtime: McpRuntime, auth: AuthIdentity) -> Maker | None:
    """The person the call is made for, as the maker of what they publish; None when no person
    is established or there is no data store."""
    engine = runtime.data_engine
    if engine is None:
        return None
    asker = await _asker(runtime, auth)
    if asker is None:
        return None
    # The workspace and the person's id there come from their account, so the mint and every
    # Undo name one person the same way.
    async with runtime.session_factory() as session:
        account = await get_account_with_tenant(session, account_id=asker.account_id)
    if account is None or account.tenant_id != auth.tenant_id:
        return None
    tenant_id = TenantId(auth.tenant_id)
    person = maker_identity(
        platform=asker.platform, tenant_id=tenant_id, account_id=asker.account_id,
        workspace=account.external_id, platform_user_id=account.platform_user_id,
    )  # fmt: skip
    if person is None:
        return None
    return Maker(engine, tenant_id, person, _place(asker, account.platform_user_id))


def _place(asker: _Asker, user: str | None) -> Place | None:
    """The chat thread the call came from; None off a chat app or without a chat user id."""
    if asker.place is None or not user:
        return None
    channel, thread, agent_id, agent_name = asker.place
    match asker.platform:
        case "discord" | "slack" as chat:  # Teams cancels the wake that would tell it
            return Place(
                platform=chat, parent_channel_id=channel, thread_id=thread,
                account_id=asker.account_id, user_id=user, agent_ma_id=agent_id,
                agent_name=agent_name,
            )  # fmt: skip
        case _:
            return None
