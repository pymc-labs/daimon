"""Prepare one change to company data for the person's own app to confirm."""

from __future__ import annotations

import uuid
from dataclasses import replace
from datetime import UTC
from typing import Final, Protocol

from daimon.adapters.mcp.door_transport import DoorRequest
from daimon.adapters.mcp.personal_decision import (
    AgentChatDriver,
    PersonalDecision,
    PersonalRefused,
    Step,
)
from daimon.adapters.mcp.personal_relay import refusal_answer
from daimon.core.company_data_line import NotShowable, change_words
from daimon.core.config import Settings
from daimon.core.door_arguments import ExactArguments, prepare_arguments, validate_argument_text
from daimon.core.door_registration import PersonalRegistration, registration_digest
from daimon.core.door_write_face import Unshowable, shown_string
from daimon.core.mcp_identity import IdentitySigner
from daimon.core.mcp_rpc import PROTOCOL_VERSION
from daimon.core.stores import company_data_changes as store
from daimon.core.stores.company_data_changes import APP_CONFIRMATION_TOOLS_REGISTERED, Change, Kind
from daimon.core.stores.tenants import list_tenants_by_platform
from daimon.core.stores.workspace_members import list_member_tenant_ids, list_synced
from daimon_door import CardWrite, JsonValue
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

CONFIRM_TOOLS: Final[dict[Kind, str]] = {
    "everyday": "confirm_change",
    "sensitive": "confirm_sensitive_change",
}
NOTHING: Final = "Nothing changed."
OFF: Final = f"{NOTHING} Changes from your own app are switched off. Ask in a Daimon chat."
CHAT: Final = f"{NOTHING} This change can only be made in a Daimon chat."
TOOL_DENIED: Final = f"{NOTHING} This person can't use this tool here."
BAD_TEAM: Final = f"{NOTHING} Name the team exactly: it is missing, blank or has spaces around it."
EXPIRED: Final = f"{NOTHING} This request expired. Ask the Daimon to prepare the change again."
RUNNING: Final = "This is being done now."
ASK_IN_CHAT: Final = "To make this change, ask in a Daimon chat."
UNKNOWN: Final = "I don't know if this happened. Check it before asking again."


class ChangeRefused(Exception):
    """Plain words for why nothing changed."""


class _Decide(Protocol):
    async def __call__(
        self,
        *,
        entrance: AgentChatDriver,
        token: str,
        target: PersonalRegistration,
        admitted: DoorRequest,
        approved: CardWrite | None = None,
        step: Step | None = None,
    ) -> PersonalDecision: ...


def outcome(change: Change) -> str:
    """What became of a change, in the same words now and later."""
    match change.state:
        case "waiting":
            return f"Waiting for the person's confirmation: {change.change}"
        case "expired":
            return EXPIRED
        case "running":
            if APP_CONFIRMATION_TOOLS_REGISTERED:
                return f"{RUNNING} Use check_change with this request to see how it ended."
            return RUNNING
        case "changed":
            return change.result or "Done."
        case "unchanged":
            return "\n".join(filter(None, ("It was already so.", change.result)))
        case "needs_input" | "refused" | "not_sent":
            return "\n".join(filter(None, (NOTHING, change.result)))
        case "partial":
            return "\n".join(filter(None, ("Only part of this was done.", change.result)))
        case "unknown":
            return "\n".join(filter(None, (UNKNOWN, change.result)))


def _before(earlier: Change | None) -> str:
    if earlier is None:
        return ""
    at = f"{(earlier.dispatch_started_at or earlier.created_at).astimezone(UTC):%H:%M} UTC"
    if earlier.state == "unknown":
        return f"Daimon tried this at {at} and doesn't know if it worked. "
    if earlier.state == "partial":
        return f"Part of this was already done at {at}. "
    return f"You already did this at {at}. " if earlier.state == "changed" else ""


class ChangeDesk:
    def __init__(
        self,
        sessions: async_sessionmaker[AsyncSession],
        *,
        settings: Settings,
        signer: IdentitySigner,
        decide: _Decide,
    ) -> None:
        self._sessions = sessions
        self._settings = settings
        self._signer = signer
        self._decide = decide

    async def enabled(self) -> bool:
        async with self._sessions() as db:
            return (await store.read_switch(db)).enabled

    async def prepare(
        self,
        *,
        driver: AgentChatDriver,
        token: str,
        target: PersonalRegistration,
        tool: str,
        arguments: dict[str, JsonValue],
        retry_of: str | None,
    ) -> Change:
        """The stored change: a new one that waits, or an earlier one that already answers."""
        if not await self.enabled():
            raise ChangeRefused(OFF)
        server = target.registration.name
        try:
            exact = prepare_arguments(server, tool, arguments)
        except (ArithmeticError, LookupError, RecursionError, TypeError, ValueError):
            raise ChangeRefused(f"{NOTHING} These values can't be shown exactly.") from None
        change_id = uuid.uuid4()
        workspace = await self._workspace(driver)
        kept: list[Change] = []

        async def keep(db: AsyncSession, decision: PersonalDecision) -> None:
            if not (await store.read_switch(db)).enabled:
                raise ChangeRefused(OFF)
            door = decision.server.door
            card, kind = door.cards.get(tool), door.from_apps.get(tool)
            if card is None or (kind != "everyday" and kind != "sensitive"):
                raise ChangeRefused(CHAT)
            team = arguments.get("team")
            if "team" in dict(card.fields) and not (
                isinstance(team, str) and team and team == team.strip()
            ):
                raise ChangeRefused(BAD_TEAM)
            change = store.Prepared(
                id=change_id,
                tenant_id=driver.tenant_id,
                account_id=driver.account_id,
                platform_user_id=driver.platform_user_id,
                agent_id=driver.agent_id,
                conversation=driver.grant,
                server=server,
                registration=registration_digest(decision.server),
                tool=tool,
                kind=kind,
                arguments=exact.ordered,
                match_hash=exact.match_hash,
                change="",
                details=None,
            )
            earlier = await store.earlier_same(db, change, exact)
            if earlier is not None and (
                earlier.state in ("waiting", "running")
                or (earlier.state in ("unknown", "partial") and retry_of != earlier.code)
            ):
                kept.append(earlier)
                return
            if earlier is not None:
                waiting = await store.waiting_in(
                    db, conversation=driver.grant, account_id=driver.account_id
                )
                for row in waiting:
                    if (
                        row.tenant_id == change.tenant_id
                        and row.agent_id == change.agent_id
                        and row.platform_user_id == change.platform_user_id
                        and row.server == server
                        and row.tool == tool
                        and row.match_hash == exact.match_hash
                        and exact.matches(
                            prepare_arguments(row.server, row.tool, row.arguments.encode())
                        )
                    ):
                        kept.append(row)
                        return
            try:
                words = change_words(
                    card,
                    exact.ordered,
                    permanent=tool in door.cannot_undo,
                    workspace=workspace,
                    before=_before(earlier),
                )
                kept.append(
                    await store.store(
                        db, replace(change, change=words.change, details=words.details)
                    )
                )
            except NotShowable as refused:
                raise ChangeRefused(f"{NOTHING} {refused}") from None
            except store.SwitchedOff:
                raise ChangeRefused(OFF) from None
            except store.TooMany:
                raise ChangeRefused(
                    f"{NOTHING} {store.MAX_WAITING} changes already wait for this person. They "
                    "confirm those, or let them expire."
                ) from None

        await self._admit(driver, token, target, tool, arguments, change_id, exact, keep)
        return kept[0]

    async def _workspace(self, driver: AgentChatDriver) -> str | None:
        """The workspace's name, when this person has more than one."""
        tenants = {
            t.id: t for t in await list_tenants_by_platform(self._sessions, platform="discord")
        }
        tenant = tenants.get(driver.tenant_id)
        if tenant is None:
            raise ChangeRefused(f"{NOTHING} {refusal_answer('membership')[1]}")
        async with self._sessions() as db:
            mine = await list_member_tenant_ids(
                db, platform_user_id=driver.platform_user_id, tenant_ids=tenants.keys()
            )
            if len(mine | {driver.tenant_id}) < 2:
                return None
            names = await list_synced(db, tenant_ids=[driver.tenant_id])
        fallback = f"Server {tenant.external_id}"
        name = names.get(driver.tenant_id, "")
        try:
            validate_argument_text(name)
            return shown_string(name) or fallback
        except (ValueError, Unshowable):
            return fallback

    async def _admit(
        self,
        entrance: AgentChatDriver,
        token: str,
        target: PersonalRegistration,
        tool: str,
        arguments: dict[str, JsonValue],
        change_id: uuid.UUID,
        exact: ExactArguments,
        step: Step | None = None,
    ) -> PersonalDecision:
        body: dict[str, JsonValue] = {
            "jsonrpc": "2.0",
            "id": 1,
            "method": "tools/call",
            "params": {"name": tool, "arguments": arguments},
        }
        try:
            return await self._decide(
                entrance=entrance,
                token=token,
                target=target,
                admitted=DoorRequest(body, PROTOCOL_VERSION),
                approved=CardWrite(str(change_id), exact.op),
                step=step,
            )
        except PersonalRefused as refused:
            if refused.reason == "tool":
                raise ChangeRefused(TOOL_DENIED) from None
            raise ChangeRefused(f"{NOTHING} {refusal_answer(refused.reason)[1]}") from None

    async def waiting(self, *, conversation: str, account_id: uuid.UUID) -> list[Change]:
        async with self._sessions() as db:
            return await store.waiting_in(db, conversation=conversation, account_id=account_id)
